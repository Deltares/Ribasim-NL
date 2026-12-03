# %%

import logging
import math
from pathlib import Path
from typing import NotRequired, TypedDict, cast

import geopandas as gpd
import pandas as pd
import shapely
from networkx import NetworkXNoPath
from ribasim import Node
from ribasim.input_base import TableModel
from ribasim.nodes import manning_resistance, user_demand
from ribasim_nl.aquo import waterbeheercode
from ribasim_nl.coupling_level_apply import (
    ensure_doorlaat_afvoer_max_downstream_level,
    sync_static_controller_thresholds,
)
from ribasim_nl.coupling_level_common import finite_level, finite_levels
from ribasim_nl.coupling_level_network import first_non_junction
from ribasim_nl.coupling_levels import run_coupling_level_check
from ribasim_nl.flow_paths import (
    Routes,
    branch_from_route,
    merge_basin_trees,
    merge_inflows,
    merge_outflows,
    place_on_link,
    rebuild_rws_junction_trees,
    remove_flow_link,
)
from ribasim_nl.junctions import junctionify
from ribasim_nl.keys import NodeKey as K
from ribasim_nl.keys import resolve_keys
from ribasim_nl.layout import (
    Water,
    junction_areas,
    junctions_onto_water,
    move_nodes,
    resolve_overlaps,
    separate_nodes,
)
from ribasim_nl.model import find_toml
from ribasim_nl.network_snapping import line_reader, snap_to_waterways
from ribasim_nl.observations import link_observations
from ribasim_nl.rws_kunstwerken import ROUTING_AREAS, main_route
from ribasim_nl.rwzi import attach_rwzi_junctions
from ribasim_nl.seasonal_levels import PEILBEHEER, apply_seasonal_levels, remove_seasonal_levels
from ribasim_nl.settings import settings
from shapely.geometry import LineString, Point
from tqdm import tqdm

from ribasim_nl import Model, Network

logger = logging.getLogger(__name__)

# reverse lookup: prefix -> authority name
_prefix_to_authority = {v: k for k, v in waterbeheercode.items()}

# Constants
SNAP_DISTANCE = 20
# Maximum distance between a boundary node and the nearest Basin area of the authority it is coupled with [m]. A
# boundary further away lies at the coast, the border, or an area that is not modelled, such as the dunes, and
# stays a boundary: its nearest Basin is not where its water comes from or goes to, see #1079. The connections of the
# model that run through water outside the Basin areas are up to 8 km long.
MAX_COUPLING_DISTANCE = 10_000.0
MIN_LEVEL_DIFF = 0.04  # Minimum level difference for the control
MIN_BASIN_OUTLET_DIFF = 0.5
COUPLING_LEVEL_UPSTREAM_SUPPLY_OFFSET = -0.04
COUPLING_LEVEL_RWS_PROFILE_OFFSET = 0.1
COUPLING_LEVEL_APPLY_RWS_INLET_MIN_UPSTREAM = True
COUPLING_LEVEL_APPLY_MAX_DOWNSTREAM_LEVEL = True
COUPLING_LEVEL_APPLY_DIRECT_MIN_UPSTREAM_LEVEL = True
COUPLING_LEVEL_TOLERANCE = 1e-6
COUPLING_LEVEL_APPLY_AUTHORITIES = {
    "DrentsOverijsselseDelta",
    "Noorderzijlvest",
    "Vechtstromen",
    "HunzeenAas",
    "Limburg",
    "DeDommel",
    "AaenMaas",
    "BrabantseDelta",
    "ValleienVeluwe",
    "StichtseRijnlanden",
    "RijnenIJssel",
}
# Configuration
data_dir = settings.ribasim_nl_data_dir
top10nl_gpkg = data_dir / "Basisgegevens/Top10NL/top10nl_Compleet.gpkg"
fairway_gpkg = data_dir / "Basisgegevens/OSM/waterway_fairway.gpkg"
canal_gpkg = data_dir / "Basisgegevens/OSM/waterway_canal.gpkg"
# the hydro-objects of the water authorities around the lakes, of which those on the water of a lake, such as the
# channels of harbours, are waterways of the lake as well, see `rebuild_rws_junction_trees` and #1078
lake_hydro_objects = [
    data_dir / f"{authority}/verwerkt/profielen/network.gpkg"
    for authority in ("AmstelGooienVecht", "HollandsNoorderkwartier", "WetterskipFryslan", "Zuiderzeeland")
]
couple_lhm: bool = True
sub_models: list[str] = []

# The tables below refer to a node by its water authority and its key, `K("<authority>", "<key>")`, see
# docs/dev/node-keys.qmd. `resolve_keys` replaces these by the node IDs of the model that is coupled, where a table is
# used: a node of an authority that is not in the model gives None, a key that no node of its authority has an error.
remove_nodes = [
    K("Noorderzijlvest", "loc:229863,586135"),  # Dokwerd NZV
    K("Noorderzijlvest", "bnd:15"),  # Dokwerd NZV
    K("Noorderzijlvest", "bnd:16"),  # Dokwerd NZV
    K("Noorderzijlvest", "loc:229841,586106"),  # Dokwerd NZV
    K("Noorderzijlvest", "bnd:17"),  # Dokkumer Nieuwe Zijlen NZV
    K("Noorderzijlvest", "bnd:18"),  # Dokkumer Nieuwe Zijlen NZV
    K("Noorderzijlvest", "loc:206391,592712"),  # Dokkumer Nieuwe Zijlen NZV
    K("Noorderzijlvest", "loc:206483,592560"),  # Dokkumer Nieuwe Zijlen NZV
    K("WetterskipFryslan", "ow:KDU0034109"),  # Inlaat hoort bij NZV
    K("WetterskipFryslan", "bnd:ow:KDU0034109"),  # Inlaat hoort bij NZV
    K("WetterskipFryslan", "ow:OAF-F1020450"),  # "Gaarkeuken" Fryslân
    K("WetterskipFryslan", "bnd:ow:OAF-F1020450"),  # "Gaarkeuken" Fryslân
    K("Limburg", "loc:189059,384157"),  # reparatie Helenavaart Limburg
    K("Limburg", "bnd:109"),  # parallel aan AaenMaas FlowDemand-inlaat 2611054
    K("Limburg", "S_282446"),  # parallel aan AaenMaas FlowDemand-inlaat 2611054
    K("AaenMaas", "bnd:52"),  # forceren koppeling kanaal van Deurne
    K("AaenMaas", "3100004"),  # forceren koppeling kanaal van Deurne
    K("AaenMaas", "loc:148512,410583"),  # verwijderen rand binnenstad
    K("AaenMaas", "bnd:49"),  # verwijderen rand binnenstad
    K("AaenMaas", "loc:192486,378114"),  # verwijderen zijtak Helanvaart Limburg
    K("AaenMaas", "bnd:36"),  # verwijderen zijtak Helanvaart Limburg
    K("Vechtstromen", "loc:263698,528136"),  # parallele node Purit Vschtromen
    # inlaat naast ow:hydroobject.353849, dat een ManningResistance wordt, zie `outlet_to_manning_resistance`
    K("DrentsOverijsselseDelta", "loc:195924,515307"),
]

# Pumps with min_upstream_level below upstream basin bottom; reset to NA
reset_pump_min_upstream_level = [
    # min_upstream_level (2.61) below the bottom (3.3) of upstream Basin up:GM00192 of Vechtstromen
    K("DrentsOverijsselseDelta", "gemaal.11495"),
]

# Outlets with min_upstream_level below upstream basin bottom; reset to NA
reset_outlet_min_upstream_level = [
    # min_upstream_level (14.76) below the bottom (16.3) of upstream Basin up:ow:WL03774-2-0 of Vechtstromen
    K("HunzeenAas", "KIN-V-01001"),
]

# Outlets with min_upstream_level below the effective upstream Basin bottom; clamp to validation-safe level
minimum_outlet_min_upstream_level = {
    # aanvoer min_upstream_level (9.36) below the bottom (15.1) of upstream Basin up:108HOL
    K("AaenMaas", "108HOL"): 15.1,
}

# force LevelBoundary node_id to Basin node_id, overriding the automatic coupling
forced_coupling = {
    K("Noorderzijlvest", "bnd:5"): K("DrentsOverijsselseDelta", "up:duikersifonhevel.13178"),
    # ivm ontbreken Grootegaster tocht bij NZV
    K("WetterskipFryslan", "bnd:ow:OAF-F1019555"): K("WetterskipFryslan", "PBH0094352"),
    # verbind Winsemius met Brielse Meer ipv Hartelkanaal.
    K("Delfland", "bnd:6E55DFD8-873B-47E5-9DB2-84DE58B82F9B|>AHD 1"): K("HollandseDelta", "P-V21.004"),
    # verbind vdBurg met open zee ipv Nieuwe Waterweg
    K("Delfland", "bnd:CB812DC4-0F96-4BBB-9520-F001440BA7C8"): K("Rijkswaterstaat", "loc:61734,445900"),
    # LevelBoundary buiten de boezem van HDSR geplaatst
    K("Rijnland", "loc:114888,447657"): K("Rijnland", "WW-41B_dummy_id_129"),
    K("Rijnland", "loc:113301,451503"): K("StichtseRijnlanden", "up:H034561___25"),
    K("Rijnland", "loc:113648,453108"): K("StichtseRijnlanden", "up:H034561___25"),
    # inlaat vanaf bovenstroomse TRC-basin
    K("Rijnland", "loc:113762,453622"): K("StichtseRijnlanden", "bergend:up:H034560___0"),
    # pomp naar benedenstroomse TRC-basin
    K("Rijnland", "loc:113762,453619"): K("StichtseRijnlanden", "up:H034560___0"),
    K("Vechtstromen", "bnd:15"): K("DrentsOverijsselseDelta", "loc:240741,541524"),  # LB ligt op exact dezelfde locatie
    K("Vechtstromen", "bnd:15@2"): K("DrentsOverijsselseDelta", "bnd:72"),  # LB ligt op exact dezelfde locatie
    K("Limburg", "bnd:124"): K("Limburg", "loc:189487,383501"),  # Reparatie Helenavaart
    K("Limburg", "bnd:125"): K("AaenMaas", "up:261BR"),  # Forceren Kanaal van Deurne
    # Helenavaart Limburg neemt water uit het Kanaal van Deurne, niet uit de nabije De Beulen
    K("AaenMaas", "bnd:38"): K("Limburg", "loc:191446,372816"),
    K("AaenMaas", "bnd:53"): K("AaenMaas", "up:261BR"),  # Forceren Kanaal van Deurne
    K("DeDommel", "bnd:9"): K("AaenMaas", "up:1160500___3"),  # Vuchterstuw naar Binnenstad
    K("AaenMaas", "bnd:48"): K("AaenMaas", "up:1160500___3"),  # Aansluiten Drongelens kanaal op Binnenstad
    # Levelboundary takt niet aan op Verlengde Hoogeveense Vaart
    K("HunzeenAas", "bnd:9"): K("Vechtstromen", "up:GM00245"),
    K("Limburg", "bnd:3"): K("AaenMaas", "up:3200005"),  # Forceren zijtak Helanvaart Limburg
    # Defensiekanaal Limburg: voorkom koppeling via de Junction van dit Basin
    K("AaenMaas", "bnd:29"): K("Limburg", "up:S_281999"),
    # AaenMaas FlowDemand-inlaat 2611054 koppelen aan Limburg-basin
    K("AaenMaas", "up:2611054"): K("Limburg", "up:S_98244"),
    # Dokkumer Nieuwe Zijlen, zie #824: Fryslân-uitlaten en de inlaat op de NZV-junction, waarin de aan- en afvoer van
    # NZV-basin up:1246 samenkomen
    **{
        K("WetterskipFryslan", key): K("Noorderzijlvest", "junction:KGM196>iKGM128#4x5")
        for key in ("loc:206469,592738", "loc:206516,592761", "loc:206572,592599", "loc:206437,592726")
    },
}

# Connector nodes whose link with a Rijkswaterstaat Basin starts straight, to be routed over its water, see
# `route_links_between_models`, rather than from the Rijkswaterstaat waterway nearest to them, see `get_rws_link`
straight_rws_links = {
    # uit het IJmeer en niet via de Muidertrekvaart en het ARK, zie #916
    K("AmstelGooienVecht", "KGM00452"),  # Opvoergemaal Steenenbeer
    K("AmstelGooienVecht", "loc:133336,482556"),  # Zeesluis Muiden
}

# Nodes to move after coupling, by (dx, dy) in meters
node_offsets: dict[K, tuple[float, float]] = {}

# Outlets that are open water connections, converted to ManningResistance after coupling, removing their control
outlet_to_manning_resistance = {
    # open water Angstel - ARK, zie #820
    K("AmstelGooienVecht", "ow:dummy_globalid_hydroobject_7140"): {"profile_width": 10.0, "manning_n": 0.02},
    # open water van Stichtse Rijnlanden naar AmstelGooienVecht, met de breedte van het BGT-water, zie #912. OW690 en
    # vistrap OW694 blijven Outlets, zie https://github.com/Deltares/Ribasim-NL/pull/928#issuecomment-6437301792
    K("StichtseRijnlanden", "OW669"): {"profile_width": 40.0, "manning_n": 0.03},
    # open water van Drents Overijsselse Delta naar het Zwarte Meer, zonder kunstwerk in GKW-HyDAMO of de NIS, met de
    # breedte van het BGT-water, zie https://github.com/Deltares/Ribasim-NL/pull/1113#issuecomment-7382466207
    K("DrentsOverijsselseDelta", "ow:hydroobject.353849"): {"profile_width": 40.0, "manning_n": 0.03},
}


class UserDemandConfig(TypedDict):
    """A UserDemand between Basins of different models, see `add_user_demands`."""

    name: str
    geometry: Point
    from_basin_id: K
    to_basin_id: K
    demand: float
    branch_towards_id: NotRequired[K]


class RouteJunctionConfig(TypedDict):
    """Links from a Basin to nodes, merged into a Junction on a link of that Basin, see `change_routes`."""

    basin_id: K
    node_ids: list[K]
    link: tuple[K, K]  # the nodes that the link is from and to


# UserDemands across models, added after coupling with straight links (pipelines), with the location in RD
user_demands: list[UserDemandConfig] = [
    {
        "name": "Evides Industriewater DWP Maasvlakte",  # zie #857
        "geometry": Point(65911, 439586),
        "from_basin_id": K("HollandseDelta", "P-V21.004"),  # Brielse Meer
        "to_basin_id": K("Rijkswaterstaat", "Beerkanaal"),  # 2e Maasvlakte
        "demand": 0.222,  # 800 m3/uur netto capaciteit
    },
    {
        "name": "Evides Industriewater DWP Botlek",  # zie #857
        "geometry": Point(76710, 433932),
        "from_basin_id": K("HollandseDelta", "P-V21.003"),  # Scheepvaart- en Voedingskanaal, zie #871
        "branch_towards_id": K("HollandseDelta", "ow:B28504"),  # vanaf de route naar deze ManningResistance, zie #871
        "to_basin_id": K("Rijkswaterstaat", "Calandkanaal"),
        "demand": 0.388,  # 1400 m3/uur netto capaciteit
    },
]
USER_DEMAND_PRIORITY = 3  # industrie, as in pipeline/rijkswaterstaat/7_model_onttrekkingen.py
USER_DEMAND_MIN_LEVEL_OFFSET = 0.1  # above the bottom of the source Basin

# Nodes whose link from a Basin branches off the route from that Basin towards another node, see `branch_from_route`
route_branches = {
    # HHNK-uitlaat vanaf de route naar de uitlaat op OAF-CS-26166, zie #871
    K("HollandsNoorderkwartier", "KST-JL-2228|peilgebied_1000-01>peilgebied_04751-17"): (
        K("HollandsNoorderkwartier", "peilgebied_1000-01/5"),
        K("HollandsNoorderkwartier", "ow:OAF-CS-26166_12546"),
    ),
    # Gemaal Winsemius vanaf de route naar Stenen Baak, zie #871
    K("Delfland", "6E55DFD8-873B-47E5-9DB2-84DE58B82F9B|>AHD 1"): (
        K("HollandseDelta", "P-V21.004"),
        K("HollandseDelta", "09816GM"),
    ),
}

# The inlaten of the Boven Regge
BOVEN_REGGE = [K("Vechtstromen", "DK11735"), K("Vechtstromen", "ow:WL07352-1"), K("Vechtstromen", "ow:WL07353")]

# Links from a Basin to nodes, merged into a Junction on a link of that Basin, see `merge_inflows` and `place_on_link`
route_junctions_on_link: list[RouteJunctionConfig] = [
    # inlaten Boven Regge op de Schipbeek, zie #861
    {
        "basin_id": K("RijnenIJssel", "up:AF9637001"),
        "node_ids": BOVEN_REGGE,
        "link": (K("RijnenIJssel", "ST96370007"), K("RijnenIJssel", "up:AF9637001")),
    },
]

# Nodes connected directly to the first Junction downstream that their routes share, see `merge_outflows`
merged_outflows = [
    BOVEN_REGGE,  # zie #861
]

# Node names to set after coupling
node_names = {
    K("WetterskipFryslan", "loc:206421,592530"): "Dokkumer Nieuwe Zijlen schutsluis",  # zie #824
    K("WetterskipFryslan", "loc:206360,592679"): "Dokkumer Nieuwe Zijlen stuw",  # zie #824
}

# Static metadata of connector nodes to set after coupling, e.g. levels that were boundary placeholders
connector_static_meta = {
    K("WetterskipFryslan", "loc:206449,592819"): {"meta_to_level": -0.60},  # zie #824
    K("WetterskipFryslan", "loc:206508,592803"): {"meta_from_level": -2.35},  # zie #824
    K("WetterskipFryslan", "loc:206421,592530"): {"meta_to_level": -0.60},  # zie #824
    K("WetterskipFryslan", "loc:206360,592679"): {"meta_to_level": -0.60},  # zie #824
}


# %% Functions
def replace_listen_node_id(model: Model, old_node_id: int, new_node_id: int | None) -> bool:
    """Replace listen_node_id references in all control tables.

    If new_node_id is None, removes the entries instead of replacing.
    Returns True if any references were found.
    """
    has_control = False
    tables: list[TableModel] = [
        model.discrete_control.variable,
        model.continuous_control.variable,
        model.pid_control.static,
        model.pid_control.time,
    ]
    for table in tables:
        df = table.df
        if df is None:
            continue
        mask = df.listen_node_id == old_node_id
        if mask.any():
            has_control = True
            if new_node_id is not None:
                df.loc[mask, "listen_node_id"] = new_node_id
            else:
                table.df = df.drop(df.index[mask])
    return has_control


def remove_own_control_nodes(model: Model, node_id: int) -> None:
    """Remove the control nodes of `node_id` that control no other node."""
    control_df = model.link.df[model.link.df["link_type"] == "control"]
    for control_node_id in control_df.loc[control_df["to_node_id"] == node_id, "from_node_id"].unique():
        if (control_df["from_node_id"] == control_node_id).sum() == 1:
            model.remove_node(int(control_node_id), remove_links=True)


def initialize_models(toml_file: Path) -> tuple[Model, Network, gpd.GeoDataFrame]:
    """Initialize and load the model and network data.

    Parameters
    ----------
    toml_file : Path
        Path to the TOML file

    Returns
    -------
    tuple[Model, Network, gpd.GeoDataFrame]
        Tuple of (model, network, basin_areas_df)
    """
    # Load the model, with the fixed levels of the regional models, which `apply_peilbeheer` varies again after coupling
    model = Model.read(toml_file)
    remove_seasonal_levels(model)

    # Remove nodes if exists, with the control nodes that only control them, since their ids are not stable
    for i in resolve_keys(model, remove_nodes):
        if i is None:
            continue
        controlled = model.link.df.loc[model.link.df["from_node_id"] == i, "to_node_id"].tolist()
        if model.get_node_type(i) == "DiscreteControl" and controlled:
            raise ValueError(f"DiscreteControl {i} in remove_nodes still controls {controlled}, remove those first.")
        replace_listen_node_id(model, i, None)
        remove_own_control_nodes(model, i)
        model.remove_node(node_id=i, remove_links=True)

    # Load the network
    network_gpkg = data_dir / "Rijkswaterstaat/verwerkt/netwerk.gpkg"
    network = Network.from_network_gpkg(network_gpkg)

    # Prepare basin areas dataframe
    assert model.basin.area.df is not None
    basin_areas_df = model.basin.area.df.set_index("node_id")
    waterbeheerder_df = model.basin.node.df["meta_waterbeheerder"]
    basin_areas_df.loc[waterbeheerder_df.index, "meta_waterbeheerder"] = waterbeheerder_df

    return model, network, basin_areas_df


def create_link_geometry(
    couple_authority: str,
    boundary_node_authority: str,
    kwargs: dict,
    network: Network,
    couple_with_basin_id: int,
    straight_node_ids: set[int],
) -> LineString:
    """Create appropriate link geometry based on authority type.

    Parameters
    ----------
    couple_authority : str
        Authority to couple with
    boundary_node_authority : str
        Authority of the boundary node
    kwargs : dict
        Link parameters including from_node and to_node
    network : Network
        Network object for RWS links
    couple_with_basin_id : int
        Basin ID to couple with
    straight_node_ids : set[int]
        The nodes of `straight_rws_links`

    Returns
    -------
    LineString
        LineString geometry for the link
    """
    straight = {kwargs["from_node"].node_id, kwargs["to_node"].node_id} & straight_node_ids
    if couple_authority == "Rijkswaterstaat" and not straight:
        if kwargs["meta_to_authority"] != boundary_node_authority:  # uitlaat
            geometry = get_rws_link(
                network=network,
                on_network_point=kwargs["to_node"].geometry,
                to_be_projected_point=kwargs["from_node"].geometry,
                reversed=False,
            )
        else:  # inlaat
            geometry = get_rws_link(
                network=network,
                on_network_point=kwargs["from_node"].geometry,
                to_be_projected_point=kwargs["to_node"].geometry,
                reversed=True,
            )
    else:
        # For non-RWS authorities and `straight_rws_links`, use simple line geometry
        geometry = LineString([kwargs["from_node"].geometry, kwargs["to_node"].geometry])

    return geometry


def flows_into(model: Model, routes: Routes, from_node_id: int, to_node_id: int) -> bool:
    """Whether `from_node_id` flows into `to_node_id` already, directly or through Junctions, see `Routes`.

    `routes` may be older than the links of the model, but not than its Junctions.
    """
    links = model.link.df
    if ((links["from_node_id"] == from_node_id) & (links["to_node_id"] == to_node_id)).any():
        return True
    return any(to_node_id in routes.ends(link_id) for link_id in routes.links_at(from_node_id, upstream=False))


def remove_connector(model: Model, node_id: int) -> None:
    """Remove a node with its links, and prune the Junctions it was connected to, see `remove_flow_link`."""
    links = model.link.df
    for link_id in links.index[
        (links["link_type"] == "flow") & ((links["from_node_id"] == node_id) | (links["to_node_id"] == node_id))
    ].tolist():
        remove_flow_link(model, link_id)
    model.remove_node(node_id, remove_links=True)


def add_control(
    model: Model,
    couple_authority: str,
    has_control: bool,
    connector_node_id: pd.Series,
    upstream_basin: int | None,
    downstream_basin: int | None,
) -> None:
    """Add control for non-RWS boundaries when needed.

    Args:
        model: Model to add control to
        couple_authority: Authority to couple with
        has_control: Whether control already exists
        connector_node_id: Connector node series
        upstream_basin: Upstream basin ID (can be None)
        downstream_basin: Downstream basin ID (can be None)
    """
    if (
        couple_authority != "Rijkswaterstaat"
        and not has_control
        and len(connector_node_id) == 1
        and upstream_basin is not None
        and downstream_basin is not None
    ):
        ctrl_type = "DiscreteControl"  # Changed from ContinuousControl
        data = []  # Simplified for now - needs proper control data structure
        print(
            f"Adding {ctrl_type} for {connector_node_id.iloc[0]}, "
            f"while having {len(connector_node_id)} connector nodes."
        )
        # Note: The continuous_control parameters may need adjustment based on actual API
        # This is a placeholder implementation
        try:
            if data != []:
                model.add_control_node(
                    to_node_id=connector_node_id.iloc[0],
                    data=data,  # Simplified for now - needs proper control data structure
                    ctrl_type=ctrl_type,
                    node_offset=20,
                )
        except Exception as e:
            print(f"Failed to add control node: {e}")


def process_boundary_nodes(model: Model, network: Network, basin_areas_df: gpd.GeoDataFrame) -> list[dict]:
    """Process all boundary nodes to create coupling links.

    Parameters
    ----------
    model : Model
        Model to process
    network : Network
        Network for geometry creation
    basin_areas_df : gpd.GeoDataFrame
        Basin areas dataframe

    Returns
    -------
    list[dict]
        List of link table entries
    """
    unique_waterbeheerders = model.basin.node.df.meta_waterbeheerder.unique()
    boundary_node_ids = model.level_boundary.node.df[
        model.level_boundary.node.df.meta_couple_authority.isin(unique_waterbeheerders)
    ].index.to_list()

    all_link_table = []
    forced_basin_ids = resolve_keys(model, forced_coupling)
    straight_node_ids = resolve_keys(model, straight_rws_links)
    # the links added below do not change the Junctions, so the routes only change where a node is removed
    routes = Routes(model)

    for boundary_node_id in tqdm(boundary_node_ids, desc="Coupling boundary nodes"):
        # Check whether the boundary has been merged already
        if boundary_node_id not in model.level_boundary.node.df.index:
            continue

        boundary_node = model.level_boundary[boundary_node_id]
        boundary_node_authority = cast(str, model.level_boundary.node.df.at[boundary_node_id, "meta_waterbeheerder"])
        couple_authority = cast(str, model.level_boundary.node.df.at[boundary_node_id, "meta_couple_authority"])

        # Some levelboundaries don't need to be coupled
        if pd.isna(couple_authority) or couple_authority in ("Noordzee", "Buitenland"):
            continue

        if couple_authority == boundary_node_authority:
            print(f"Boundary node {boundary_node} is already coupled with {couple_authority}.")
            continue

        # we check if coupling is overruled
        if boundary_node_id in forced_basin_ids:
            couple_with_basin_id = forced_basin_ids[boundary_node_id]
            if couple_with_basin_id is None:
                logger.warning(
                    "Forced coupling target of %s is of an authority that is not in the model, skipping.",
                    boundary_node,
                )
                continue
        else:
            # Check whether there are very close LB from the other authority
            lb_neighbors = model.level_boundary.node.df[
                model.level_boundary.node.df.meta_waterbeheerder == couple_authority
            ]
            distances = lb_neighbors.distance(boundary_node.geometry)
            lb_neighbors = lb_neighbors[distances < SNAP_DISTANCE]

            if len(lb_neighbors) > 1:
                print("Multiple close LB found, please check manually.")
                continue

            if len(lb_neighbors) == 1:
                merged_outlet = merge_lb(model, lb_neighbors, boundary_node_id)
                if merged_outlet is not None:
                    # TODO: Add Continuous control for the merged outlet?
                    continue

            distances = basin_areas_df[basin_areas_df.meta_waterbeheerder == couple_authority].distance(
                boundary_node.geometry
            )

            # Can happen if we don't couple all models
            if len(distances) == 0:
                print(f"Cannot find {couple_authority} basin area for {boundary_node}.")
                continue

            if distances.min() > MAX_COUPLING_DISTANCE:
                logger.warning(
                    "Boundary node %s is %.0f km from the nearest Basin of %s, more than %.0f km: not coupled.",
                    boundary_node,
                    distances.min() / 1000,
                    couple_authority,
                    MAX_COUPLING_DISTANCE / 1000,
                )
                continue

            # Couple with closest basin area
            couple_with_basin_id = cast(int, distances.idxmin())

        # Create link table
        link_table = []

        # Upstream nodes (uitlaat)
        from_node_ids = model.upstream_node_id(boundary_node_id)
        if from_node_ids is not None:
            if not isinstance(from_node_ids, pd.Series):
                from_node_ids = pd.Series([from_node_ids])
            connector_node_id = from_node_ids
            upstream_basin = model.upstream_node_id(connector_node_id.iloc[0])
            downstream_basin = couple_with_basin_id
            link_table += [
                {
                    "from_node": model.get_node(i),
                    "to_node": model.get_node(couple_with_basin_id),
                    "meta_from_authority": boundary_node_authority,
                    "meta_to_authority": couple_authority,
                }
                for i in from_node_ids
            ]

        # Downstream nodes (inlaat)
        to_node_ids = model.downstream_node_id(boundary_node_id)
        if to_node_ids is not None:
            if not isinstance(to_node_ids, pd.Series):
                to_node_ids = pd.Series([to_node_ids])
            connector_node_id = to_node_ids
            upstream_basin = couple_with_basin_id
            downstream_basin = model.downstream_node_id(connector_node_id.iloc[0])
            link_table += [
                {
                    "from_node": model.get_node(couple_with_basin_id),
                    "to_node": model.get_node(i),
                    "meta_from_authority": couple_authority,
                    "meta_to_authority": boundary_node_authority,
                }
                for i in to_node_ids
            ]

        # Replace boundary id in all control tables with basin id
        has_control = replace_listen_node_id(model, boundary_node_id, couple_with_basin_id)
        if has_control and model.get_node_type(couple_with_basin_id) == "Junction":
            raise ValueError(f"Control listens to {boundary_node}, which cannot be coupled to a Junction.")

        # Add control node for non RWS boundaries when no control node is yet present
        # Disabled since no data is supplied yet to the control node
        add_control(model, couple_authority, has_control, connector_node_id, upstream_basin, downstream_basin)

        # Remove boundary node from model
        model.remove_node(boundary_node_id, remove_links=True)

        # Add links with geometry
        for kwargs in link_table:
            geometry = create_link_geometry(
                couple_authority, boundary_node_authority, kwargs, network, couple_with_basin_id, straight_node_ids
            )

            # Check for cycles: the connector already flows from or into the Basin it would be coupled to
            if flows_into(model, routes, kwargs["to_node"].node_id, kwargs["from_node"].node_id):
                print(f"Link {kwargs['to_node']} -> {kwargs['from_node']} already exists.")
                connector = kwargs["to_node"] if kwargs["to_node"].node_type != "Basin" else kwargs["from_node"]
                print("Removing node", connector)
                remove_connector(model, connector.node_id)
                routes = Routes(model)
                continue

            model.link.add(**kwargs, geometry=geometry)
            kwargs["geometry"] = geometry
            all_link_table.append(kwargs)

    return all_link_table


def fix_basin_profiles(model: Model) -> None:
    """Fix minimum upstream level of outlets by adjusting basin profiles.

    Args:
        model: Model to fix profiles for
    """
    assert model.pump.static.df is not None
    for pump_id in resolve_keys(model, reset_pump_min_upstream_level):
        mask = model.pump.static.df.node_id == pump_id
        if mask.any():
            model.pump.static.df.loc[mask, "min_upstream_level"] = -math.inf

    assert model.outlet.static.df is not None
    for outlet_id in resolve_keys(model, reset_outlet_min_upstream_level):
        mask = model.outlet.static.df.node_id == outlet_id
        if mask.any():
            model.outlet.static.df.loc[mask, "min_upstream_level"] = -math.inf

    for outlet_id, min_upstream_level in resolve_keys(model, minimum_outlet_min_upstream_level).items():
        mask = model.outlet.static.df.node_id == outlet_id
        if mask.any():
            current = finite_levels(model.outlet.static.df.loc[mask, "min_upstream_level"])
            lower_than_minimum = current.lt(min_upstream_level).fillna(False)
            model.outlet.static.df.loc[current.loc[lower_than_minimum].index, "min_upstream_level"] = min_upstream_level
            if lower_than_minimum.any():
                sync_static_controller_thresholds(
                    model=model,
                    target_node_ids={outlet_id},
                    tolerance=COUPLING_LEVEL_TOLERANCE,
                )

    assert model.basin.profile.df is not None
    for outlet in model.outlet.node.df.index:
        upstream_basin = model.upstream_node_id(outlet)
        if upstream_basin is None:
            continue
        if not isinstance(upstream_basin, pd.Series):
            upstream_basin = pd.Series([upstream_basin])
        for upstream_basin_id in upstream_basin:
            mask = model.basin.profile.df.node_id == upstream_basin_id
            basin = model.basin.profile.df[mask]
            # Get the current minimum level of the outlet
            min_level = model.outlet.static.df.set_index("node_id").at[outlet, "min_upstream_level"]
            if isinstance(min_level, pd.Series):
                min_level = min_level.iloc[0]
            # a missing or infinite min_upstream_level means no limit
            min_level = finite_level(min_level)
            if len(basin.level) == 0 or pd.isna(min_level):
                continue
            if min_level < basin.level.iloc[0]:
                print(f"Lowering basin {upstream_basin_id} profile {min_level}.")
                model.basin.profile.df.loc[(mask[mask]).index[0], "level"] = min_level - MIN_BASIN_OUTLET_DIFF


def node_in_model(model: Model, node_id: int | None) -> bool:
    """Check if a configured node is in the model, raising if its authority is included but the node is not.

    A node of an authority that is not in the model is None, see `resolve_keys`.
    """
    if node_id is None:
        return False
    if node_id in model.node.df.index:
        return True
    authority = _prefix_to_authority.get(node_id // 10**5)
    if authority in set(model.node.df["meta_waterbeheerder"].dropna().unique()):
        raise KeyError(f"Node {node_id} not found in model, but its authority '{authority}' is included.")
    return False


def update_node_metadata(model: Model) -> None:
    """Set the configured node names and connector static metadata."""
    for node_id, name in resolve_keys(model, node_names).items():
        if node_in_model(model, node_id):
            model.node.df.loc[node_id, "name"] = name

    for node_id, meta in resolve_keys(model, connector_static_meta).items():
        if not node_in_model(model, node_id):
            continue
        static_df = model.get_component(model.get_node_type(node_id)).static.df
        mask = static_df.node_id == node_id
        if not mask.any():
            raise KeyError(f"Node {node_id} in connector_static_meta has no static rows.")
        for column, value in meta.items():
            static_df.loc[mask, column] = value


def move_configured_nodes(model: Model) -> None:
    """Move the configured nodes by their offsets, see `node_offsets`."""
    locations = {}
    for node_id, (dx, dy) in resolve_keys(model, node_offsets).items():
        if node_in_model(model, node_id):
            point = cast(Point, model.node.df.at[node_id, "geometry"])
            locations[node_id] = Point(point.x + dx, point.y + dy)
    move_nodes(model, locations)


def convert_outlets_to_manning_resistance(model: Model) -> None:
    """Convert the configured Outlets between two Basins to ManningResistance, removing their controllers."""
    for node_id, parameters in resolve_keys(model, outlet_to_manning_resistance).items():
        if not node_in_model(model, node_id):
            continue
        node_type = model.get_node_type(node_id)
        if node_type != "Outlet":
            raise ValueError(f"Expected Outlet for node {node_id}, got {node_type}.")
        # the Basins may be behind Junctions
        routes = Routes(model)
        for upstream in (True, False):
            neighbor_id, _, _ = first_non_junction(routes, node_id, upstream)
            if neighbor_id is None or routes.node_types[neighbor_id] != "Basin":
                raise ValueError(f"Outlet {node_id} should connect two Basins to become a ManningResistance.")

        control_df = model.link.df[model.link.df["link_type"] == "control"]
        for control_node_id in control_df.loc[control_df["to_node_id"] == node_id, "from_node_id"]:
            if (control_df["from_node_id"] == control_node_id).sum() != 1:
                raise ValueError(f"Control node {control_node_id} controls more nodes than Outlet {node_id}.")
        remove_own_control_nodes(model, node_id)

        static = manning_resistance.Static(
            length=[100.0],
            manning_n=[parameters["manning_n"]],
            profile_width=[parameters["profile_width"]],
            profile_slope=[3.0],
        )
        model.update_node(node_id, "ManningResistance", [static])


def route_links_between_models(model: Model, network: Network) -> None:
    """Route the straight links between models, and in the Rijkswaterstaat model, along waterways and water.

    The connector nodes are often outside the area of the receiving Basin, so waterways up to 250 m around it are
    used, see `snap_to_waterways`.
    """
    nodes, flow = model.node.df, model.link.df[model.link.df["link_type"] == "flow"]
    assert nodes is not None
    from_authority = flow["from_node_id"].map(nodes["meta_waterbeheerder"]).to_numpy()
    to_authority = flow["to_node_id"].map(nodes["meta_waterbeheerder"]).to_numpy()
    straight = shapely.get_num_points(flow.geometry.to_numpy()) == 2
    rws = (from_authority == "Rijkswaterstaat") & (to_authority == "Rijkswaterstaat")
    link_ids = flow.index[straight & ((from_authority != to_authority) | rws)].tolist()
    snap_to_waterways(model, top10nl_gpkg, link_ids, main_route=main_route(network), tolerance=250.0)


def add_user_demands(model: Model) -> None:
    """Add the configured UserDemands between Basins of different models, see `user_demands`."""
    assert model.basin.profile.df is not None
    for config in resolve_keys(model, user_demands):
        from_basin_id, to_basin_id = config["from_basin_id"], config["to_basin_id"]
        if not (node_in_model(model, from_basin_id) and node_in_model(model, to_basin_id)):
            continue
        for basin_id in (from_basin_id, to_basin_id):
            node_type = model.get_node_type(basin_id)
            if node_type != "Basin":
                raise ValueError(f"Expected Basin for node {basin_id} of UserDemand {config['name']}, got {node_type}.")

        bottom = model.basin.profile.df.loc[model.basin.profile.df.node_id == from_basin_id, "level"].min()
        node = Node(
            model.next_node_id,
            config["geometry"],
            name=config["name"],
            meta_sector="industrie",
            meta_waterbeheerder="Rijkswaterstaat",
        )
        static = user_demand.Static(
            demand_priority=[USER_DEMAND_PRIORITY],
            demand=[config["demand"]],
            return_factor=[0.0],
            min_level=[bottom + USER_DEMAND_MIN_LEVEL_OFFSET],
        )
        demand_node = model.user_demand.add(node, [static])
        model.link.add(model.basin[from_basin_id], demand_node)
        model.link.add(demand_node, model.basin[to_basin_id])
        if "branch_towards_id" in config:
            branch_from_route(model, demand_node.node_id, from_basin_id, config["branch_towards_id"])


def change_routes(model: Model) -> None:
    """Change the configured routes, see `route_branches`, `route_junctions_on_link` and `merged_outflows`."""
    for node_id, (basin_id, towards_id) in resolve_keys(model, route_branches).items():
        if node_in_model(model, node_id) and node_in_model(model, basin_id):
            branch_from_route(model, node_id, basin_id, towards_id)

    for config in resolve_keys(model, route_junctions_on_link):
        basin_id, node_ids = config["basin_id"], config["node_ids"]
        if all(node_in_model(model, i) for i in [basin_id, *node_ids]):
            junction_id = merge_inflows(model, basin_id, node_ids)
            from_node_id, to_node_id = config["link"]
            links = model.link.df
            (link_id,) = links.index[(links["from_node_id"] == from_node_id) & (links["to_node_id"] == to_node_id)]
            place_on_link(model, junction_id, basin_id, int(link_id))

    for node_ids in resolve_keys(model, merged_outflows):
        if all(node_in_model(model, i) for i in node_ids):
            merge_outflows(model, node_ids)


def rws_basins_between_models(model: Model) -> list[int]:
    """The Rijkswaterstaat Basins that exchange water with nodes of other models, possibly through Junctions."""
    nodes, flow = model.node.df, model.link.df[model.link.df["link_type"] == "flow"]
    authority = nodes["meta_waterbeheerder"]
    between = flow["from_node_id"].map(authority).to_numpy() != flow["to_node_id"].map(authority).to_numpy()
    routes = Routes(model)
    ends = {node_id for i in flow.index[between] for upstream in (False, True) for node_id in routes.ends(i, upstream)}
    rws_basins = nodes.index[(nodes["node_type"] == "Basin") & (authority == "Rijkswaterstaat")]
    return sorted(ends & set(rws_basins))


def merge_coupling_trees(model: Model, network: Network) -> None:
    """Route the links between models through the Junction trees of their Basins, like in the models.

    The Rijkswaterstaat Basins with links from other models get the same routes as in the hws model, see
    `rebuild_rws_junction_trees`, with branches to these links. The links between the other models that share routes
    are merged into Junctions, see `junctionify`. They are routed along other lines than the links of the model of
    their Basin, so they branch off the routes of that Basin where it passes their node, and the inflows and outflows
    of each Basin share one Junction tree, see `merge_basin_trees`.
    """
    nodes, flow = model.node.df, model.link.df[model.link.df["link_type"] == "flow"]
    authority = nodes["meta_waterbeheerder"]
    between = flow.index[flow["from_node_id"].map(authority).to_numpy() != flow["to_node_id"].map(authority).to_numpy()]
    rebuilt, _ = rebuild_rws_junction_trees(
        model,
        rws_basins_between_models(model),
        top10nl_gpkg,
        fairway_gpkg,
        main_route(network),
        routing_areas=resolve_keys(model, ROUTING_AREAS),
        lake_hydro_objects=lake_hydro_objects,
        canal_path=canal_gpkg,
    )
    junctionify(model)
    merge_basin_trees(
        model, line_reader([top10nl_gpkg], main_route(network)), branch=set(between.tolist()) - set(rebuilt)
    )


def remove_invalid_topology_nodes(model: Model) -> None:
    """Remove nodes with invalid flow/control topology and clean up their control references."""
    for link_type in ["flow", "control"]:
        invalid_topology = model.invalid_topology_at_node(link_type=link_type)
        while not invalid_topology.empty:
            for node_id, row in invalid_topology.iterrows():
                node_id = cast(int, node_id)
                logger.warning(
                    "Invalid %s topology at node %d (%s): %s — removing node.",
                    link_type,
                    node_id,
                    row["node_type"],
                    row["exception"],
                )
                replace_listen_node_id(model, node_id, None)
                model.remove_node(node_id, remove_links=True)
            invalid_topology = model.invalid_topology_at_node(link_type=link_type)


def save_model_and_outputs(model: Model, all_link_table: list[dict], toml_file: Path) -> Path:
    """Save the model and create output files.

    Args:
        model: Model to save
        all_link_table: Link table data
        toml_file: Path to the input/decoupled TOML file

    Returns
    -------
        Path to the written coupled TOML file.
    """
    # Derive model path from input toml_file, adding -coupled to folder and file name
    root = toml_file.parents[1]
    decoupled_model_name = toml_file.stem
    model_name = f"{decoupled_model_name}_coupled"
    model_path = root / model_name
    output_toml_file = model_path / f"{model_name}.toml"
    ensure_doorlaat_afvoer_max_downstream_level(
        model,
        apply_authorities=COUPLING_LEVEL_APPLY_AUTHORITIES,
    )
    model.write(output_toml_file)
    model.validate_ribasim_nl()

    # Save links
    links = gpd.GeoDataFrame(all_link_table)
    links["from_node_id"] = links.from_node.apply(lambda x: x.node_id)
    links["to_node_id"] = links.to_node.apply(lambda x: x.node_id)
    links = links.drop(columns=["from_node", "to_node"])
    links.to_file(model_path / "link.gpkg")
    return output_toml_file


def run_configured_coupling_level_check(toml_file: Path) -> None:
    run_coupling_level_check(
        toml_file=toml_file,
        upstream_supply_offset=COUPLING_LEVEL_UPSTREAM_SUPPLY_OFFSET,
        rws_profile_offset=COUPLING_LEVEL_RWS_PROFILE_OFFSET,
        apply_rws_inlet_min_upstream=COUPLING_LEVEL_APPLY_RWS_INLET_MIN_UPSTREAM,
        apply_max_downstream_level=COUPLING_LEVEL_APPLY_MAX_DOWNSTREAM_LEVEL,
        apply_direct_min_upstream_level=COUPLING_LEVEL_APPLY_DIRECT_MIN_UPSTREAM_LEVEL,
        tolerance=COUPLING_LEVEL_TOLERANCE,
        apply_authorities=COUPLING_LEVEL_APPLY_AUTHORITIES,
    )
    model = Model.read(toml_file)
    if ensure_doorlaat_afvoer_max_downstream_level(
        model,
        apply_authorities=COUPLING_LEVEL_APPLY_AUTHORITIES,
    ):
        model.write(toml_file)
        model.validate_ribasim_nl()


def apply_peilbeheer(toml_file: Path) -> None:
    """Vary the target levels and their control between summer and winter, see `ribasim_nl.seasonal_levels`.

    This comes after the coupling-level check, which aligns the fixed levels of the control between the models. The
    initial levels are the final levels of the regional models, which already follow the seasons.
    """
    model = Model.read(toml_file)
    apply_seasonal_levels(model, gpd.read_file(PEILBEHEER), shift_state=False)
    model.write(toml_file)
    model.validate_ribasim_nl()


def get_rws_link(
    network: Network,
    on_network_point: Point,
    to_be_projected_point: Point,
    reversed: bool = True,
) -> LineString:
    """Get a link-geometry from a network node to another point, possibly reversed.

    Args:
        network (Network): network to get geometry from
        on_network_point (Point): point to take closest network-node from, typically a Basin
        to_be_projected_point (Point): point to project to closest network link, typically an Outlet
        reversed (bool, optional): If True LineString vertices are ordered from on_network_point to to_be_projected_point
        If false LineString will be reversed. Defaults to True.
    """
    # from_network_node is closest node in network
    # TODO: Ideally we add/snap the node to the network, now we see overlaps/reversals
    connection_nodes = network.nodes[network.nodes["type"] == "connection"]
    to_network_node = connection_nodes.distance(on_network_point).idxmin()

    # now get closest links
    link_idx = iter(network.links.distance(to_be_projected_point).sort_values().index)
    link_geometry = None
    while link_geometry is None or link_geometry.is_empty:  # links can now be empty?
        try:
            idx = next(link_idx)
            link_geom = cast(LineString, network.links.at[idx, "geometry"])
            projected_point = link_geom.interpolate(link_geom.project(to_be_projected_point))
            # If the projected point is not close to any network node, add a new node
            if network.nodes.distance(projected_point).min() > SNAP_DISTANCE:
                from_network_node = network.add_node(projected_point, max_distance=SNAP_DISTANCE - 1)
            else:
                from_network_node = network.nodes.distance(projected_point).idxmin()
            link_geometry = network.get_line(from_network_node, to_network_node)
        except NetworkXNoPath:
            continue
        except StopIteration:
            link_geometry = LineString(tuple(to_be_projected_point.coords) + tuple(on_network_point.coords))

    # If the generated link doesn't start or end with the point, add it.
    if not link_geometry.boundary.geoms[0].equals(to_be_projected_point):
        link_geometry = LineString(tuple(to_be_projected_point.coords) + tuple(link_geometry.coords))
    if not link_geometry.boundary.geoms[1].equals(on_network_point):
        link_geometry = LineString(tuple(link_geometry.coords) + tuple(on_network_point.coords))

    if reversed:
        return link_geometry.reverse()
    else:
        return link_geometry


def merge_lb(model: Model, lb_neighbors: pd.DataFrame, boundary_node_id: int):
    """Merge level boundary nodes when they are close to each other.

    Args:
        model: Model to modify
        lb_neighbors: DataFrame of neighboring level boundary nodes
        boundary_node_id: ID of the boundary node to merge
    """
    neighbor_id = lb_neighbors.index[0]
    neighbor_node = model.level_boundary[neighbor_id]
    boundary_node = model.level_boundary[boundary_node_id]
    print(f"Merging {boundary_node} => {neighbor_node}.")

    from_node_ids = model.upstream_node_id(boundary_node_id)
    to_node_ids = model.downstream_node_id(boundary_node_id)

    # Inlet
    if from_node_ids is None and to_node_ids is not None:
        from_node_ids = model.upstream_node_id(neighbor_id)
        if from_node_ids is None:
            print(f"Cannot merge {boundary_node} => {neighbor_node}: Wrong direction")
            return
        if model.downstream_node_id(neighbor_id) is not None:
            print(f"Cannot merge {neighbor_node} => {boundary_node}: {neighbor_id} has both inflows and outflows.")
            return

    # Outlet
    elif to_node_ids is None and from_node_ids is not None:
        to_node_ids = model.downstream_node_id(neighbor_id)
        if to_node_ids is None:
            print(f"Cannot merge {neighbor_node} => {boundary_node}: Wrong direction")
            return
        if model.upstream_node_id(neighbor_id) is not None:
            print(f"Cannot merge {neighbor_node} => {boundary_node}: {neighbor_id} has both inflows and outflows.")
            return

    if isinstance(from_node_ids, pd.Series) or isinstance(to_node_ids, pd.Series):
        print(f"Cannot merge {neighbor_node} => {boundary_node}: Multiple inlets/outlets, please check manually.")
        return

    # TODO Handle Pump/Pump and Outlet/Pump
    if model.get_node_type(from_node_ids) != "Outlet" or model.get_node_type(to_node_ids) != "Outlet":
        print(
            f"Cannot merge {boundary_node} => {neighbor_node}: Expected Outlet, got {model.get_node_type(from_node_ids)} and {model.get_node_type(to_node_ids)}"
        )
        return

    # only merge if both nodes are controlled
    controlled_nodes = model.link.df[model.link.df["link_type"] == "control"].to_node_id.values
    if (from_node_ids in controlled_nodes) != (to_node_ids in controlled_nodes):
        print(f"Cannot merge {boundary_node} => {neighbor_node}: One of the two is controlled, the other is not")
        return

    # Update listen references for removed boundary nodes, to the Basins behind any Junctions: the boundary
    # downstream of the upstream outlet stands for the downstream Basin, the other one for the upstream Basin
    routes = Routes(model)
    upstream_basin_id, _, _ = first_non_junction(routes, from_node_ids, upstream=True)
    downstream_basin_id, _, _ = first_non_junction(routes, to_node_ids, upstream=False)
    for lb_id in (boundary_node_id, neighbor_id):
        upstream_id = model.upstream_node_id(lb_id)
        is_downstream = not isinstance(upstream_id, pd.Series) and upstream_id == from_node_ids
        replacement_basin = downstream_basin_id if is_downstream else upstream_basin_id
        if replacement_basin is None:
            replacement_basin = upstream_basin_id if is_downstream else downstream_basin_id
        replace_listen_node_id(model, lb_id, replacement_basin)

    # Remove boundary node from model
    model.remove_node(boundary_node_id, remove_links=True)
    model.remove_node(neighbor_id, remove_links=True)

    # And merge the outlets
    merged_outlet = model.merge_outlets(from_node_ids, to_node_ids)
    return merged_outlet


def couple_model(toml_file: Path) -> None:
    """Couple the models merged in `toml_file`, and write the coupled model next to it."""
    model, network, basin_areas_df = initialize_models(toml_file)
    junctions = set(model.junction.node.df.index)
    all_link_table = process_boundary_nodes(model, network, basin_areas_df)
    update_node_metadata(model)
    move_configured_nodes(model)
    convert_outlets_to_manning_resistance(model)
    fix_basin_profiles(model)
    remove_invalid_topology_nodes(model)
    route_links_between_models(model, network)
    add_user_demands(model)
    change_routes(model)
    # series measured on links between models can only be observed in the coupled model
    link_observations(model)
    merge_coupling_trees(model, network)
    # the RWZIs of Rijkswaterstaat and those that discharge into another model, see #860 and #871. They join the trees
    # once these are rebuilt: an RWZI Junction on a link is kept as it is when the tree of its Basin is rebuilt, with
    # the links behind it, and the other routes of the Basin would run beside these links, as along the Lek.
    attach_rwzi_junctions(
        model, authorities={"Rijkswaterstaat"}, read_lines=line_reader([top10nl_gpkg], main_route(network))
    )
    # and series that combine the inflows and outflows of a Basin through its merged tree
    link_observations(model, combine=True)
    # the layout of the models is already tidy, see `tidy_layout`, so only put the Junctions of the coupling on the
    # water, move apart nodes on top of each other, and offset links that still overlap
    water = Water()
    areas = junction_areas(model)
    junctions_onto_water(model, water, node_ids=set(model.junction.node.df.index) - junctions, areas=areas)
    separate_nodes(model, water=water, areas=areas)
    resolve_overlaps(model, max_iterations=10)
    coupled_toml_file = save_model_and_outputs(model, all_link_table, toml_file)
    run_configured_coupling_level_check(coupled_toml_file)
    apply_peilbeheer(coupled_toml_file)


# %% Process lhm_parts model

# couple LHM
if couple_lhm:
    toml_file = data_dir / "Rijkswaterstaat/modellen/lhm_parts/lhm.toml"
    couple_model(toml_file)

if sub_models:
    # couple sub-models if any
    sub_models_dir = data_dir / "Rijkswaterstaat/modellen/lhm_sub_models"
    if isinstance(sub_models, bool):
        selected_model_dirs = [p for p in sub_models_dir.iterdir() if p.is_dir() and not p.name.endswith("coupled")]
    else:
        selected_model_dirs = [sub_models_dir / model_name for model_name in sub_models]

    for model_dir in selected_model_dirs:
        if not model_dir.exists() or not model_dir.is_dir():
            print(f"Submodel directory does not exist, skipping: {model_dir}")
            continue
        try:
            toml_file = find_toml(model_dir)
        except ValueError:
            print(f"Not exactly one TOML in {model_dir}, skipping.")
            continue
        couple_model(toml_file)
