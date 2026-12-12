# %%

from typing import cast

import geopandas as gpd
from ribasim_nl.control import (
    FlushingDemand,
    add_controllers_to_supply_area,
    add_controllers_to_uncontrolled_connector_nodes,
    set_continuous_level_control,
)
from ribasim_nl.junctions import junctionify
from ribasim_nl.run_model import write_steady_state_scenarios
from shapely.geometry import MultiPolygon, Polygon

from ribasim_nl import CloudStorage, Model

# %%
# Globale settings

MODEL_EXEC: bool = False  # execute model run
AUTHORITY: str = "Noorderzijlvest"  # authority
SHORT_NAME: str = "nzv"  # short_name used in toml-file
CONTROL_NODE_TYPES = ["Outlet", "Pump"]
IS_SUPPLY_NODE_COLUMN: str = "meta_supply_node"

# %%
# Definieren paden en syncen met cloud
cloud = CloudStorage()
ribasim_model_dir = cloud.joinpath(AUTHORITY, "modellen", f"{AUTHORITY}_parameterized_model")
ribasim_toml = ribasim_model_dir / f"{SHORT_NAME}.toml"
qlr_path = cloud.joinpath("Basisgegevens/QGIS_qlr/output_controle_vaw_aanvoer.qlr")
aanvoergebieden_gpkg = cloud.joinpath(r"Noorderzijlvest/verwerkt/sturing/aanvoergebieden.gpkg")

# %%
# Read data
model = Model.read(ribasim_toml)
# nodes and links are referred to by their key, see docs/dev/node-keys.qmd
n = model.node_id
lk = model.link_id

SCHUTVERLIES_FLOW_RATE_BY_NODE_ID = {}
OUTLET_FLOW_RATE_AFVOER_OVERRIDE_BY_NODE_ID = {
    n("KSL011"): 400.0,
    n("KSL999"): 50.0,
    n("loc:229841,586106"): 5.0,
}


# Sluizen die geen rol hebben in de waterverdeling (aanvoer/afvoer), maar wel in het model zitten
# INL499: opgeheven
# KSL001: Waterkering Westerwijtwerdermaar
# KSL014: Beijumersluis
# loc:233144,581396: Westerhavensluis
# loc:239038,584076: Jan B. Bronssluis
# loc:216796,585120: Gaarkeukensluis
# loc:252330,592176: Groevesluis Noord
# loc:256891,593879: Roggenkampsluis
# loc:229863,586135: Dokwerdersluis
# loc:235444,583009: Oostersluis
EXCLUDE_NODES = {
    n("INL499"),
    n("KSL001"),
    n("KSL014"),
    n("loc:233144,581396"),
    n("loc:239038,584076"),
    n("loc:216796,585120"),
    n("loc:252330,592176"),
    n("loc:256891,593879"),
    n("loc:229863,586135"),
    n("loc:235444,583009"),
}


# %%
assert model.level_boundary.static.df is not None
model.level_boundary.static.df.loc[model.level_boundary.static.df.node_id == n("bnd:16"), "level"] = -1.0

assert model.outlet.static.df is not None
outlet_flow_rate_afvoer_by_node_id = (
    model.outlet.static.df.dropna(subset=["flow_rate"]).set_index("node_id")["flow_rate"].astype(float).to_dict()
)
outlet_flow_rate_afvoer_by_node_id = {
    int(cast(int, node_id)): flow_rate for node_id, flow_rate in outlet_flow_rate_afvoer_by_node_id.items()
}
outlet_flow_rate_afvoer_by_node_id.update(OUTLET_FLOW_RATE_AFVOER_OVERRIDE_BY_NODE_ID)
outlet_max_flow_rate_aanvoer_by_node_id: dict[int, float] = {}
for outlet_static in model.outlet.static.df.itertuples():
    max_flow_rate = cast(float, outlet_static.max_flow_rate)
    if max_flow_rate != max_flow_rate:
        max_flow_rate = cast(float, outlet_static.flow_rate)
    outlet_max_flow_rate_aanvoer_by_node_id[int(cast(int, outlet_static.node_id))] = (
        0.0 if max_flow_rate != max_flow_rate else float(max_flow_rate)
    )
# Sluis Lammerburen, next to De Waterwolf, is a lock, which passes only a few m3/s, like the locks of Hollands
# Noorderkwartier, see #1156. With more it drains the Electraboezem instead of De Waterwolf, which flushes, see #1161.
outlet_flow_rate_afvoer_by_node_id[n("KSL027")] = outlet_max_flow_rate_aanvoer_by_node_id[n("KSL027")] = 2.0

# Oostersluis maken we een pomp voor schutverlies als uitlaat, nog testen

# Flushing demands at the exits of flushed areas, see https://github.com/Deltares/Ribasim-NL/issues/1151. Noorderzijlvest
# asks 3.4 m3/s of net flushing in category 4.2, in Tabel 4 of the Toelichting actualisatie watervraagtabellen
# IJsselmeergebied (2021), without locations. These are the exits that have a demand in a source: those of the water
# board, and the exit of the Electraboezem in the Distributiemodel (DM). All in category 4.2, all year.
NZV_446 = "Noorderzijlvest, mail of 8 December 2025, https://github.com/Deltares/Ribasim-NL/issues/446"
FLUSHING = [
    # The Electraboezem into the Lauwersmeer, De Waterwolf and H.D. Louwes in DM
    FlushingDemand("KGM001", summer=1.0, winter=1.0, category="4.2", source="DM, link 1063 of lnks.txt"),
    # The northern coastal polders, against salt, from HKV, Waterbeschikbaarheid Waterschap Noorderzijlvest (2025)
    FlushingDemand("KGM015", summer=0.4, winter=0.4, category="4.2", source=NZV_446),  # Spijksterpompen
    FlushingDemand("KST0169", summer=0.2, winter=0.2, category="4.2", source=NZV_446),  # Grote Herculesstuw
    # The Dwarsdiep, from the Jonkersvaart, with a few centimetres over the most downstream weirs
    FlushingDemand("KST0069", summer=0.02, winter=0.02, category="4.2", source=NZV_446),  # Trambaanstuw
    FlushingDemand("KST0135", summer=0.012, winter=0.012, category="4.2", source=NZV_446),  # Ackerenstuw
    FlushingDemand("KST0053", summer=0.015, winter=0.015, category="4.2", source=NZV_446),  # Lage Hamrikstuw
    FlushingDemand("KST0148", summer=0.017, winter=0.017, category="4.2", source=NZV_446),  # Mastuw
    FlushingDemand("KST0379", summer=0.034, winter=0.034, category="4.2", source=NZV_446),  # Ooster Lietsstuw
    FlushingDemand("KST0113", summer=0.013, winter=0.013, category="4.2", source=NZV_446),  # Lage Rietstuw
]

aanvoergebieden_df = gpd.read_file(aanvoergebieden_gpkg, fid_as_index=True).dissolve(by="aanvoergebied")

# %%
# Identificeren aanvoerknopen en voorzien van afvoercapaciteit

# aanmaken node_df en specificeren supply_nodes
# knopen die beginnen met INL, i of eindigen op i, maar niet op fictief
for node_type in CONTROL_NODE_TYPES:
    # set is supply
    node_df = model.get_component(node_type).node.df
    model.node.df.loc[node_df.index, IS_SUPPLY_NODE_COLUMN] = (
        node_df["meta_code_waterbeheerder"].str.startswith("INL")
        | node_df["meta_code_waterbeheerder"].str.startswith("i")
        | node_df["meta_code_waterbeheerder"].str.endswith("i")
    ) & ~(node_df.node_type.isin(CONTROL_NODE_TYPES) & node_df["meta_code_waterbeheerder"].str.endswith("fictief"))

# %% [markdown]
# # Aanpak sturing per aanvoergebied
#
# ## verplichte invoer
# - `polygon`: Polygoon van het aanvoergebied
# ## optionele invoer:
# - `flushing_nodes`: uitlaten met doorspoeldebiet, `FLUSHING`. Deze worden nooit automatisch gedetecteerd (!)
# - `ignore_intersecting_links`: links die het aanvoergebied snijden, geen control-nodes bevatten en waarbij dat geaccepteerd moet worden
# - `supply_nodes`: inlaten die niet automatisch worden gedetecteerd
# - `drain_nodes`: uitlaten die niet automatisch worden gedetecteerd
#
# ## In 1x, wanneer alles goed gaat
# `node_functions_df` kun je gebruiken om e.e.a. te plotten
# ```
# node_functions_df = add_controllers_to_supply_area(
#     model=model,
#     polygon=polygon,
#     ignore_intersecting_links= ignore_intersecting_links,
#     drain_nodes=drain_nodes,
#     flushing_nodes=flushing_nodes,
#     supply_nodes=supply_nodes,
#     control_node_types=CONTROL_NODE_TYPES
# )
# ```
# ## Debuggen: in stappen
# 1. bepalen positie van alle knopen relatief tot aanvoergebied (inflow, outflow, internal)
# ```
# node_positions_df = get_control_nodes_position_from_supply_area(
#     model=model,
#     polygon=polygon,
#     control_node_types=CONTROL_NODE_TYPES,


# )
# ```
# 2. bepalen functie van alle knopen (drain, supply, flow_control and flushing)
# ```
# node_functions_df = add_control_functions_to_connector_nodes(
#     model=model,
#     node_positions=node_positions_df["position"],
#     supply_nodes=supply_nodes,
#     drain_nodes=drain_nodes,
#     flushing_nodes=flushing_nodes,
#     is_supply_node_column=IS_SUPPLY_NODE_COLUMN,
# )
# ```
#
# 3. toevoegen van controllers aan alle knopen
# ```
# add_controllers_to_connector_nodes(
#     model=model,
#     node_functions_df=node_functions_df,
# )
# ```


polygon = aanvoergebieden_df.loc[
    ["Marnerwaard", "Noordpolder", "Spijksterpompen", "Fivelingoboezem"], "geometry"
].union_all()

# links die intersecten die we kunnen negeren
# link_id: beschrijving
ignore_intersecting_links: list[int] = []

# handmatig opgegeven drain nodes (uitlaten) definieren
# KGM014: Noordpolder
# KST0243: Marnerwaard
# KST0120
# 1331: Spijksterpompen
drain_nodes = [n("KGM014"), n("KST0243"), n("KST0120"), n("1331")]

# handmatig opgegeven supply nodes (inlaten)
# KGM140: Nieuwstad
# KGM144: Spijk
# 2433: Inlaat Spijksterpompen
# KGM126: Zwarte Pier
# KGM107: Bokumerklief
# KGM112: Kluten
# KGM116
# KGM121: Slikken
# KGM307: Buiten

supply_nodes = [
    n("KGM140"),
    n("KGM144"),
    n("2433"),
    n("KGM126"),
    n("KGM107"),
    n("KGM112"),
    n("KGM116"),
    n("KGM121"),
    n("KGM307"),
]

# toevoegen sturing
add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=FLUSHING,
    supply_nodes=supply_nodes,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=10.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_flow_rate_afvoer_by_node_id,
)

# %%
# Toevoegen Jonkersvaart

polygon = cast(Polygon | MultiPolygon, aanvoergebieden_df.at["Jonkersvaart", "geometry"])

# links die intersecten die we kunnen negeren
# up:175 > 175: sloot naast prallelweg (A7) die vrij afwatert op Oude Diep
ignore_intersecting_links: list[int] = [lk("up:175", "175")]

# handmatig opgegeven drain nodes (uitlaten) definieren
# KST0566
# KST1072
drain_nodes = [n("KST0566"), n("KST1072")]

# handmatig opgegeven supply nodes (inlaten)
# KGM010: Diepswal
# KGM011: Jonkersvaart
supply_nodes = [n("KGM010"), n("KGM011")]

# toevoegen sturing
add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=FLUSHING,
    supply_nodes=supply_nodes,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=10.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_flow_rate_afvoer_by_node_id,
)

# %%
# %%
# Toevoegen Peizerdiep

polygon = cast(Polygon | MultiPolygon, aanvoergebieden_df.at["Peizerdiep", "geometry"])

# links die intersecten die we kunnen negeren
# link_id: beschrijving
ignore_intersecting_links: list[int] = []

# Peizerdiep: geen doorspoelvraag, alleen verdeling over doorlaten.
flow_control_nodes = [n("KST0130"), n("KST0183")]
supply_flow_rate = {n("KST0130"): 0.043 * 0.75, n("KST0183"): 0.043 * 0.25}
drain_flow_rate = {n("KST0130"): 100.0, n("KST0183"): 0.0}

# handmatig opgegeven drain nodes (uitlaten) definieren
# node_id: Naam
drain_nodes = []

# handmatig opgegeven supply nodes (inlaten)
supply_nodes = []

# toevoegen sturing
add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=FLUSHING,
    flow_control_nodes=flow_control_nodes,
    supply_nodes=supply_nodes,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=supply_flow_rate,
    max_flow_rate_aanvoer=supply_flow_rate,
    flow_rate_afvoer=drain_flow_rate,
    max_flow_rate_afvoer=drain_flow_rate,
)

# %%
# EXCLUDE NODES op 0 m3/s zetten
mask = model.outlet.static.df.node_id.isin(EXCLUDE_NODES)
model.outlet.static.df.loc[mask, "flow_rate"] = 0.0
model.outlet.static.df.loc[mask, "min_flow_rate"] = 0.0
model.outlet.static.df.loc[mask, "max_flow_rate"] = 0.0


# %% add all remaining inlets/outlets


# KSL027: Lamerburen Schutsluis (bij complex De Waterwolf)
# KST1027
# KST1030
flow_control_nodes = [n("KSL027"), n("KST1027"), n("KST1030")]

# KGM013: Zuidhornder Zuidertocht
# KGM230: Harssensbosch
# KST9970
# loc:216814,585025: Gaarkeuken
# loc:229841,586106: Gemaal Dorkwerd
supply_nodes = [n("KGM013"), n("KST9970"), n("KGM230"), n("loc:216814,585025"), n("loc:229841,586106")]

drain_nodes = []

add_controllers_to_uncontrolled_connector_nodes(
    model=model,
    supply_nodes=supply_nodes,
    flow_control_nodes=flow_control_nodes,
    drain_nodes=drain_nodes,
    flushing_nodes=FLUSHING,
    exclude_nodes=list(EXCLUDE_NODES),
    flow_rate_aanvoer=10.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_flow_rate_afvoer_by_node_id,
)

# every flushing demand has its exit
assert (model.node.df.loc[model.node_ids(demand.key for demand in FLUSHING), "meta_function"] == "flushing").all()

# %%
# Model run


assert model.discrete_control.condition.df is not None
model.discrete_control.condition.df.loc[model.discrete_control.condition.df.time.isna(), ["time"]] = model.starttime

# Schutverliezen als vaste ondergrens; na EXCLUDE_NODES/defaultcapaciteiten zodat dit niet wordt overschreven.
for node_id, flow_rate in SCHUTVERLIES_FLOW_RATE_BY_NODE_ID.items():
    for static_df in (model.outlet.static.df, model.pump.static.df):
        assert static_df is not None
        mask = static_df.node_id == node_id
        if not mask.any():
            continue
        columns = [column for column in ["flow_rate", "min_flow_rate", "max_flow_rate"] if column in static_df.columns]
        static_df.loc[mask, columns] = flow_rate

# NZV: max_flow_rate in aanvoer blijft exact leidend vanuit de parameterized xlsx/static.
aanvoer_outlet_mask = model.outlet.static.df.control_state == "aanvoer"
aanvoer_max_flow_rate = model.outlet.static.df.loc[aanvoer_outlet_mask, "node_id"].map(
    outlet_max_flow_rate_aanvoer_by_node_id
)
model.outlet.static.df.loc[aanvoer_outlet_mask, "max_flow_rate"] = aanvoer_max_flow_rate

# Gaarkeuken supplies on the level of the Van Starkenborghkanaal with the relation of the Landelijk Sobek Model (LSM3),
# and keeps its source limit on the Fryslân boezem, see https://github.com/Deltares/Ribasim-NL/issues/878
set_continuous_level_control(
    model,
    n("loc:216814,585025"),
    n("up:1460"),  # Van Starkenborghkanaal
    level=[-2.0, -1.0, -0.95, -0.94, -0.93],
    flow_rate=[24.0, 24.0, 10.0, 8.7, 0.0],
    min_upstream_level=-0.93,
    name="inlaat: Gaarkeuken",
)
# and the Gaarkeukensluis passes its schutverlies
gaarkeukensluis = model.outlet.static.df["node_id"].eq(n("loc:216796,585120"))
assert gaarkeukensluis.sum() == 1, "Expected one static row for the Gaarkeukensluis"
model.outlet.static.df.loc[gaarkeukensluis, ["flow_rate", "min_flow_rate", "max_flow_rate"]] = [0.1, 0.0, 0.2]

# %% Junctionify(!)
junctionify(model)

# write the dry and wet steady state scenarios and the full control model
model = write_steady_state_scenarios(
    model,
    AUTHORITY,
    SHORT_NAME,
    dry_evaporation_mm_per_day=0.1,
    model_exec=MODEL_EXEC,
    qlr_path=qlr_path,
)
