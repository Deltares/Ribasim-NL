"""Parameterisation of water board: Fryslan."""

from typing import TypedDict

import pandas as pd
import ribasim_nl.ribasim_parametrization as ribasim_param
from ribasim_nl.control import (
    FlushingDemand,
    add_flushing_demands,
    set_discrete_level_control,
    set_flow_rate,
    set_node_functions,
)
from ribasim_nl.design_capacities import set_design_capacities
from ribasim_nl.parametrization.manning_resistance_table import use_water_profiles
from ribasim_nl.workflow import (
    WaterBoardPaths,
    add_controllers,
    assign_pump_and_basin_names,
    categorize_nodes,
    complete_parametrization,
    node_function_table,
    set_boundary_conditions,
    write_and_run_forcing_model,
)
from shapely.geometry import Point

from ribasim_nl import CloudStorage, Model, supply

# model settings
waterschap = "WetterskipFryslan"
base_model_versie = "2025_5_1"

# connect with the GoodCloud
cloud = CloudStorage()

paths = WaterBoardPaths(cloud, waterschap, base_model_versie)
aanvoer_path = cloud.joinpath(waterschap, "aangeleverd/Na_levering/Wateraanvoer/aanvoer.gpkg")


# recreate the feedback form for set_aanvoer_flags
# TODO, see if we can move set_aanvoer_flags to the feedback stage so we don't need this object
processor = paths.feedback_processor(work_dir=paths.model_dir("profiles"))

ribasim_model = Model.read(paths.model_dir("profiles") / "ribasim.toml")
# nodes and links are referred to by their key, see docs/dev/node-keys.qmd
n = ribasim_model.node_id

# Resolve geometry-based drain node lookups before snapping relocates these nodes, so the
# hard-coded coordinates still match the original node locations (used much further below).
_drain_points = [Point(206421, 592530), Point(206360, 592679)]
to_drain_node_ids = []
for _drain_point in _drain_points:
    _drain_candidates = ribasim_model.node.df.loc[ribasim_model.node.df.geometry.distance(_drain_point) < 1]
    if len(_drain_candidates) != 1:
        raise ValueError(
            f"Expected exactly 1 node within 1 m of drain location {_drain_point.wkt}, "
            f"but found {len(_drain_candidates)}: {_drain_candidates.index.tolist()}"
        )
    to_drain_node_ids.append(_drain_candidates.index[0])
to_drain_node_ids = tuple(to_drain_node_ids)

# Appelscha, see https://github.com/Deltares/Ribasim-NL/issues/831
# The Basins of PBH0090243 (AP-051, AP-143, GPG-F13117) and PBH0198500 (GPG-F13118) are already represented by
# Drents Overijsselse Delta, so they and the two doorlaten between them are removed.
for node_id in (n("ow:KDU0038503"), n("ow:None_281"), n("PBH0090243"), n("PBH0198500")):
    ribasim_model.remove_node(node_id, remove_links=True)
# The Basin of PBH0088673 (AP-141, AP-142) drains via two outlets into Drents Overijsselse Delta, instead of being
# supplied
APPELSCHA_OUTLETS = (n("ow:KDU0020889"), n("ow:OAF-S3065"))
# LevelBoundary -> Outlet -> Basin, by their nodes, since the feedback form numbers the links anew
for from_node_id, to_node_id in (
    (n("bnd:ow:KDU0020889"), n("ow:KDU0020889")),
    (n("ow:KDU0020889"), n("PBH0088673")),
    (n("bnd:ow:OAF-S3065"), n("ow:OAF-S3065")),
    (n("ow:OAF-S3065"), n("PBH0088673")),
):
    ribasim_model.reverse_link(from_node_id=from_node_id, to_node_id=to_node_id)

ribasim_model = set_boundary_conditions(ribasim_model, paths, level_boundary_levels=(-2.3456, 10))

# prepare 'aanvoergebieden'
aanvoergebieden = supply.special_load_geometry(
    f_geometry=str(aanvoer_path),
    method="extract",
    # layer="aanvoer",
    key="aanvoer",
    value=1,
)

# add control, based on the meta_categorie
ribasim_param.set_aanvoer_flags(ribasim_model, aanvoergebieden, processor)
categorize_nodes(ribasim_model, supply_outlets=False)


# remove non-free flowing outlets (which flow against gravity) based on the difference in streefpeil and the threshold
ribasim_model = ribasim_param.remove_non_free_flowing_outlets(
    ribasim_model=ribasim_model,
    to_exclude=[
        n("ow:OAF-W2156"),
        n("ow:KDU0013220"),
        n("ow:KDU0024902"),
        n("Code_onbekend_3084"),
        n("ow:KDU0013941"),
        n("ow:None_3249"),
        n("ow:KDU0023693"),
        n("KST0050159"),
        n("KST0006695"),
        n("ow:None_9641"),
        n("ow:OVK0128641"),
        n("ow:KDU0023693"),
    ],
    threshold=0.02,
    printing=True,
)

from_to_node_function_table = node_function_table(ribasim_model)

# manually change the function of some nodes based upon model inspection
to_supply = (
    n("ow:OVK0134991"),
    n("ow:OVK0136074"),
    n("ow:OVK0139927"),
    n("ow:OAF0183279"),
    n("ow:KDU0041885"),
    n("KST0007211"),
    n("ow:None_9641"),
    n("KST0008708"),
    n("ow:OVK0140396"),
    n("ow:OVK0194473|PBH0252717>PBH0099287"),
    n("Code_onbekend_5644"),
    n("ow:OVK0166269"),
    n("ow:OAF-F1020450"),
    n("ow:OAF-F1021304"),
    n("ow:OVK0237869"),
    n("ow:KDU0014875"),
    n("ow:KDU0015727"),
    n("ow:OAF-F1021392"),
    n("ow:KDU0012166"),
    n("Code_onbekend_4056"),
    n("ow:None_759"),
    n("ow:KDU0035574"),
    n("ow:KDU0011383"),
    n("ow:KDU0022894"),
    n("ow:KDU0014829"),
    n("ow:None_9717"),
    n("loc:128115,586097"),
    n("loc:129831,587677"),
    n("loc:207500,587902"),
    n("loc:206508,592803"),
)
to_flow_control = (n("KST0006157"), n("ow:KDU0015040"))

to_drain = (
    n("ow:OAF-F1019555"),
    n("KGM0000153"),
    n("ow:OAF-F1019650"),
    n("ow:OAF-F1021117"),
    n("ow:KDU0047366"),
    n("KGM0001380"),
    n("KGM0003006"),
    *to_drain_node_ids,
    *APPELSCHA_OUTLETS,
)

from_to_node_function_table = set_node_functions(
    from_to_node_function_table, to_supply=to_supply, to_flow_control=to_flow_control, to_drain=to_drain
)

add_controllers(ribasim_model, from_to_node_function_table, remove_duplicates=True)

assign_pump_and_basin_names(ribasim_model, paths)

assert ribasim_model.pump.static.df is not None
ribasim_model.pump.static.df.loc[ribasim_model.pump.static.df.node_id == n("KGM0003563"), "max_flow_rate"] = 172 / 60
ribasim_model.pump.static.df.loc[ribasim_model.pump.static.df.node_id == n("loc:174976,539741"), "max_flow_rate"] = (
    7340 / 60
)

# Manning resistance
# there is a MR without geometry and without links for some reason
mr_null_geom = ribasim_model.manning_resistance.node.df[ribasim_model.manning_resistance.node.df.geometry.isna()].index
ribasim_model.node.df = ribasim_model.node.df.drop(mr_null_geom)

ribasim_model = complete_parametrization(
    ribasim_model,
    paths,
    custom_nodes={
        n("bnd:ow:OAF-F1021117"): "Noordzee",
        n("loc:158166,553915"): "Rijkswaterstaat",
    },
    fill_na_authority="Noordzee",
)

assert ribasim_model.pump.static.df is not None
ribasim_model.pump.static.df.loc[
    ribasim_model.pump.static.df.node_id == n("loc:171210,558399"), "meta_known_flow_rate"
] = False  # unknown capacity, set temp value
set_flow_rate(ribasim_model.pump.static.df, [n("loc:171210,558399")], 0.1)

# set the unknown capacities of Pumps and Outlets from the area they drain or supply
set_design_capacities(ribasim_model, from_to_node_function_table)

# the North Sea and Wadden Sea boundaries stay in the LHM, so give them mean sea level instead of the
# hypothetical drainage and supply levels, see https://github.com/Deltares/Ribasim-NL/issues/660
lb_node_df = ribasim_model.level_boundary.node.df
ribasim_param.set_static_level_boundaries(
    ribasim_model, lb_node_df.index[lb_node_df["meta_couple_authority"] == "Noordzee"], level=0.0
)
# Harlingen drains under gravity at low tide, so its Waddenzee boundary gets the level of the Lauwersmeer, into which
# the Dokkumer Nieuwe Zijlen drain, see https://github.com/Deltares/Ribasim-NL/pull/1126
ribasim_param.set_static_level_boundaries(ribasim_model, [n("bnd:ow:OAF-F1021117")], level=-0.93)

# Appelscha uitlaten: no supply, and drain at most 1 m3/s, see #831. They fill the Basins downstream to 9.38 m NAP,
# above their streefpeil of 9.35 m NAP, so these drain themselves, see #879
outlet_static_df = ribasim_model.outlet.static.df
assert outlet_static_df is not None
for control_state, max_flow_rate, max_downstream_level in (("aanvoer", 0.0, None), ("afvoer", 1.0, 9.38)):
    mask = outlet_static_df.node_id.isin(APPELSCHA_OUTLETS) & (outlet_static_df.control_state == control_state)
    assert mask.sum() == len(APPELSCHA_OUTLETS), f"Expected one {control_state} row per Appelscha outlet"
    outlet_static_df.loc[mask, ["flow_rate", "max_flow_rate"]] = max_flow_rate
    if max_downstream_level is not None:
        outlet_static_df.loc[mask, "max_downstream_level"] = max_downstream_level
control_link_df = ribasim_model.link.df[ribasim_model.link.df.link_type == "control"]
appelscha_control_ids = control_link_df.loc[control_link_df.to_node_id.isin(APPELSCHA_OUTLETS), "from_node_id"]
assert len(appelscha_control_ids) == len(APPELSCHA_OUTLETS), "Expected one DiscreteControl per Appelscha outlet"
ribasim_model.node.df.loc[appelscha_control_ids, "name"] = "uitlaat: 9.40/9.38 [m+NAP]"

# The boezem in- and outlets let water through in steps of the level of the Pikmeer, deeper in the boezem than the
# Basins next to them, see https://github.com/Deltares/Ribasim-NL/issues/878.
# The Pikmeer is far from these structures in the model, so the Basins next to them get safety limits around the
# streefpeil of -0.52 m NAP, with which inlets do not overfill them and drains do not empty them.
# The Hooglandgemaal and Woudagemaal pump in steps of their pumps, of the capacity on gemalen.nl. The steps of the other
# structures follow the relations of the Landelijk Sobek Model (LSM3), tuned to the measured discharges in
# https://github.com/Deltares/Ribasim-NL/issues/1060, https://github.com/Deltares/Ribasim-NL/pull/1076 and
# https://github.com/Deltares/Ribasim-NL/pull/1126: each point of a relation holds halfway to the next. The inlets
# switch on at higher levels than their relations, so that enough water reaches Dokkumer Nieuwe Zijlen, see
# https://github.com/Deltares/Ribasim-NL/pull/1155. The lowest points of the drains at Harlingen and Dokkumer Nieuwe
# Zijlen, the flushing of the Distributiemodel, are now their flushing demands below. Makkum, Workum and Hindelopen keep
# their DiscreteControl.
PIKMEER_BASIN = n("PBH0248142/1")


class LevelLimits(TypedDict, total=False):
    """The level limits of `set_discrete_level_control` used here."""

    min_upstream_level: float
    max_downstream_level: float


INLET_LIMIT: LevelLimits = {"max_downstream_level": -0.45}
DRAIN_LIMIT: LevelLimits = {"min_upstream_level": -0.60}
LAUWERSMEER_LIMIT: LevelLimits = {"max_downstream_level": -0.60}
# (node_id, name, levels [m+NAP] at which the steps switch on, flow rates [m3/s] below and above them, limits)
BOEZEM_STEPS: tuple[tuple[int, str, list[float], list[float], LevelLimits], ...] = (
    (
        n("loc:174961,539814"),
        "inlaat: Lemmer/Teroelsterkolk",
        [-0.53, -0.5225],
        [46.0, 23.0, 0.0],
        INLET_LIMIT,
    ),
    (n("ow:OAF-F1021392"), "inlaat: Tacozijl", [-0.54, -0.53, -0.5225], [40.0, 30.0, 23.0, 0.0], INLET_LIMIT),
    (
        n("loc:153406,543502"),
        "inlaat: Stavoren",
        [-0.63, -0.595, -0.57, -0.55, -0.53],
        [33.0, 22.0, 11.0, 5.5, 3.0, 0.0],
        INLET_LIMIT,
    ),
    (n("ow:OAF-F1021117"), "uitlaat: Harlingen", [-0.4975, -0.425], [0.0, 10.0, 30.0], DRAIN_LIMIT),
    # The stuw drains before the schutsluis, which only takes the peaks
    (
        n("loc:206421,592530"),
        "uitlaat: Dokkumer Nieuwe Zijlen schutsluis",
        [-0.46],
        [0.0, 40.0],
        DRAIN_LIMIT | LAUWERSMEER_LIMIT,
    ),
    (
        n("loc:206360,592679"),
        "uitlaat: Dokkumer Nieuwe Zijlen stuw",
        [-0.515, -0.495, -0.46],
        [0.0, 22.0, 40.0, 60.0],
        DRAIN_LIMIT | LAUWERSMEER_LIMIT,
    ),
    (
        n("loc:153456,543428"),
        "uitlaat: Hooglandgemaal",
        [-0.505, -0.50, -0.49, -0.44],
        [0.0, 30.583, 61.165, 91.75, 122.35],
        DRAIN_LIMIT,
    ),
    # The Woudagemaal, a steam pumping station, only pumps in emergencies, when the other gemalen fall short, with all
    # its pumps
    (n("KGM0000014"), "uitlaat: Woudagemaal", [-0.40], [0.0, 66.66], DRAIN_LIMIT),
)
for node_id, name, levels, flow_rates, limits in BOEZEM_STEPS:
    set_discrete_level_control(
        ribasim_model, node_id, PIKMEER_BASIN, level=levels, flow_rate=flow_rates, name=name, **limits
    )

# The net flushing of 10.3 m3/s of the Bestuursovereenkomst regio IJsselmeergebied (2022), in its watervraagtabellen,
# Bijlage 2, flows out at the exits of the Distributiemodel (DM), all year (links 10551 and 10481 of its lnks.txt).
# It stops at the safety limit of the drains, so the boezem stays above it when the inlets fall short.
WATERVRAAGTABELLEN = "Toelichting actualisatie watervraagtabellen IJsselmeergebied (2021)"
FLUSHING = (
    FlushingDemand(
        "ow:OAF-F1021117",
        summer=4.5,
        winter=4.5,
        category="4.2",
        stop_level=DRAIN_LIMIT["min_upstream_level"],
        source=f"{WATERVRAAGTABELLEN}, Tabel 4; exit and all year from DM",
    ),
    # for the cooling water of the power station at Bergum
    FlushingDemand(
        "loc:206360,592679",
        summer=5.8,
        winter=5.8,
        category="4.5",
        stop_level=DRAIN_LIMIT["min_upstream_level"],
        source=f"{WATERVRAAGTABELLEN}, Tabel 5; exit and all year from DM",
    ),
)
add_flushing_demands(ribasim_model, FLUSHING)

# The inlets from the IJsselmeer have no name in the source data, see https://github.com/Deltares/Ribasim-NL/issues/1010,
# nor the drains at the Dokkumer Nieuwe Zijlen added by the feedback, see #824
STRUCTURE_NAMES = {
    n("ow:OAF-F1021304"): "Hindeloopen",
    n("ow:OAF-F1021392"): "Inlaat Tacozijl",
    n("ow:KDU0011599"): "Makkum-inlaat Suderseewei",
    n("loc:156038,563082"): "Sluis Makkum",
    n("loc:174961,539814"): "Inlaat Teroelsterkolk",
    n("loc:153406,543502"): "Inlaat Johan Friso sluis",
    n("loc:206421,592530"): "Dokkumer Nieuwe Zijlen schutsluis",
    n("loc:206360,592679"): "Dokkumer Nieuwe Zijlen stuw",
}
for node_id, name in STRUCTURE_NAMES.items():
    node_type = ribasim_model.get_node_type(node_id)
    assert node_type == "Outlet", f"Expected Outlet {node_id} for {name}, got {node_type}"
    ribasim_model.node.df.loc[node_id, "name"] = name

# The ManningResistances between boezem Basins of the input model have a placeholder profile, 2 m wide, with which the
# boezem cannot carry the water to the Hooglandgemaal and Dokkumer Nieuwe Zijlen.
# They get the width of the BGT water along their links, see https://github.com/Deltares/Ribasim-NL/pull/1076.
basin_node_df = ribasim_model.filter_nodes("Basin")
boezem_ids = basin_node_df.index[basin_node_df["meta_categorie"] == "hoofdwater"]
flow_link_df = ribasim_model.link.df[ribasim_model.link.df["link_type"] == "flow"]
neighbours = pd.concat(
    [flow_link_df.set_index("to_node_id")["from_node_id"], flow_link_df.set_index("from_node_id")["to_node_id"]]
)
neighbours = neighbours[neighbours.index.isin(ribasim_model.filter_nodes("ManningResistance").index)]
between_boezem = neighbours.isin(boezem_ids).groupby(level=0).all()
assert between_boezem.any(), "Expected ManningResistances between boezem Basins"
use_water_profiles(ribasim_model, between_boezem.index[between_boezem])

write_and_run_forcing_model(ribasim_model, paths)
