# %%
import geopandas as gpd
from ribasim_nl.control import (
    add_controllers_to_supply_area,
    add_controllers_to_uncontrolled_connector_nodes,
    mark_level_update_protected,
    mark_threshold_update_protected,
)
from ribasim_nl.junctions import junctionify
from ribasim_nl.run_model import write_steady_state_scenarios

from ribasim_nl import CloudStorage, Model

# %%
# Globale settings

MODEL_EXEC: bool = False  # execute model run
AUTHORITY: str = "HunzeenAas"  # authority
SHORT_NAME: str = "hea"  # short_name used in toml-file
CONTROL_NODE_TYPES = ["Outlet", "Pump"]
IS_SUPPLY_NODE_COLUMN: str = "meta_supply_node"
LEVEL_THRESHOLD_RANGE: float = 0.05

# %%
# Definieren paden en syncen met cloud
cloud = CloudStorage()
ribasim_model_dir = cloud.joinpath(AUTHORITY, "modellen", f"{AUTHORITY}_parameterized_model")
ribasim_toml = ribasim_model_dir / f"{SHORT_NAME}.toml"
qlr_path = cloud.joinpath("Basisgegevens/QGIS_qlr/output_controle_vaw_aanvoer.qlr")
aanvoergebieden_gpkg = cloud.joinpath(rf"{AUTHORITY}/verwerkt/sturing/aanvoergebieden.gpkg")

# %%
# Read data
model = Model.read(ribasim_toml)
# nodes and links are referred to by their key, see docs/dev/node-keys.qmd
n = model.node_id
lk = model.link_id

MIN_FLOW_RATE_BY_NODE_ID = {}
outlet_max_flow_rate_by_node_id = {
    n("KST-E-12800"): 7.5,  # De Bult
    n("KIN-V-10001"): 3.6,  # Inlaat Purit
    n("Zuidervaart"): 0.3,  # Inlaat Verl. Hoogeveense Vaart
    n("loc:266621,527441"): 0.3,  # Inlaat Verl. Hoogeveense Vaart
    n("KIN-V-10421"): 0.3,  # Inlaat Barriereweg
    n("KIN-D-15020"): 0.0,  # Geen aanvoer vanuit de Eems (i.v.m. zout)
    n("KIN-D-15010"): 0.0,
    n("KIN-D-15100"): 0.0,
    n("KSL-D-00001"): 0.0,
    n("KSL-D-00002"): 0.0,
}
outlet_max_flow_rate_coupled_by_node_id = {
    n("KSL-W-10002"): 2,  # gekoppeld max=0.92, huidige max=0.00
    n("KST-A-01089"): 66,  # Vispassage; gekoppeld max=43.20, parameterized=36.20
    n("KST-A-10110"): 9,  # gekoppeld max=5.82, huidige max=1.39
    n("KST-A-12710"): 84,  # KST-A-12710; gekoppeld max=55.19, parameterized=30.80
    n("KST-A-01013"): 9,  # Vispassage de Hemmen; gekoppeld max=5.76, parameterized=3.16
    n("KST-W-20270"): 51,  # gekoppeld max=33.40, huidige max=33.10
    n("KST-W-11247"): 3,  # gekoppeld max=1.87, huidige max=0.00
    n("KST-A-12310"): 9,  # stuw De Hemmen; gekoppeld max=5.76, parameterized=3.16
    n("KST-A-13340"): 66,  # KST-A-13340; gekoppeld max=43.20, parameterized=36.20
    n("KST-W-10508"): 3,  # Lange Runde; gekoppeld max=1.38, parameterized=0.34
    n("KST-A-00027"): 24,  # KST-A-00027; gekoppeld max=15.13, parameterized=11.70
    n("KST-A-14901"): 24,  # TT Assen; gekoppeld max=15.13, parameterized=11.70
    n("KST-A-01090"): 84,  # Vispassage; gekoppeld max=55.19, parameterized=30.80
    n("KST-A-11930"): 9,  # KST-A-11930; gekoppeld max=5.71, parameterized=1.40
    n("KST-W-20110"): 20,  # gekoppeld max=12.00, huidige max=0.225
    n("KIN-W-10023"): 6,  # gekoppeld max=3.07, huidige max=0.00
    n("KIN-V-01001"): 2,  # parameterized nul; gekoppeld max=0.84
    n("KIN-W-10164"): 3,  # gekoppeld max=1.19, huidige max=0.00
    n("KIN-W-10008"): 2,  # gekoppeld max=0.92, huidige max=0.00
    n("KIN-V-11001"): 2,  # gekoppeld max=0.86, huidige max=0.00
    n("KIN-V-11602"): 2,  # gekoppeld max=0.71, huidige max=0.00
    n("KIN-V-10298"): 2,  # gekoppeld max=0.51, huidige max=0.00
    n("ow:OAF-A-00830"): 44,  # gekoppeld max=28.69, parameterized=3.25
    n("ow:OAF-A-01420"): 6,  # gekoppeld max=3.11, huidige max=0.00
    n("loc:230145,551112"): 2,  # parameterized nul; gekoppeld max=0.32
    n("loc:232371,553202"): 9,  # gekoppeld max=5.73, parameterized=4.37
    n("loc:265474,528755"): 3,  # gekoppeld max=1.34, parameterized=0.10
}
outlet_max_flow_rate_afvoer_by_node_id = {}
for max_flow_rates in (outlet_max_flow_rate_coupled_by_node_id,):
    for node_id, max_flow_rate in max_flow_rates.items():
        outlet_max_flow_rate_afvoer_by_node_id[node_id] = max(
            outlet_max_flow_rate_afvoer_by_node_id.get(node_id, 0.0),
            max_flow_rate,
        )
outlet_max_flow_rate_afvoer_by_node_id.update(outlet_max_flow_rate_by_node_id)
pump_max_flow_rate_by_node_id = {
    n("KGM-E-11350"): 20.0,  # Aanvoergemaal Dorkwerd
    n("KGM-V-13440"): 7.5,  # Aanvoergemaal Kupers
    n("KGM-V-13200"): 4.2,  # Aanvoergemaal Vennix
    n("KGM-V-13140"): 1.92,  # Aanvoergemaal Ter Apelkanaal
}
ALWAYS_ON_PUMP_MIN_FLOW_RATE_BY_NODE_ID: dict[int, float] = {}
ALWAYS_ON_PUMP_MAX_DOWNSTREAM_LEVEL: float = 99999.0
ALWAYS_ON_PUMP_MIN_UPSTREAM_LEVEL_OFFSET: float = -1.0
DORKWERD_PUMP_NODE_ID = n("KGM-E-11350")
# Dorkwerd pumps on the level at the intake of Aanvoergemaal H. Küpers, which lies on its supply route to the
# Veenkoloniën, joined to the Basin it pumps into by ManningResistances. On that Basin it stopped too soon. The boezem
# south of Groningen, up:ow:OAF-E-00569, feeds the route instead: it stays above the switch-on level, which starved the
# supply. See https://github.com/Deltares/Ribasim-NL/issues/1060 and https://github.com/Deltares/Ribasim-NL/pull/1076
DORKWERD_LISTEN_KEY = "up:KGM-V-13440"
DORKWERD_LISTEN_NODE_ID = n(DORKWERD_LISTEN_KEY)
DORKWERD_THRESHOLD_LOW = 0.533 - LEVEL_THRESHOLD_RANGE / 2
DORKWERD_THRESHOLD_HIGH = 0.533 + LEVEL_THRESHOLD_RANGE / 2
DORKWERD_MIN_UPSTREAM_LEVEL = -0.97
DORKWERD_MAX_DOWNSTREAM_LEVEL = 0.63

# Sluizen die geen rol hebben in de waterverdeling (aanvoer/afvoer), maar wel in het model zitten
EXCLUDE_NODES = {
    n("KSL-E-00007"),  # Dorkswerdersluis (Scheepvaart)
    n("KSL-A-10003"),  # Sluis Peelo
    n("KSL-W-00004"),  # Vriescheloostersluis (Veelerveen)
    n("KSL-E-12800"),  # Bulsterverlaat (Scheepvaart)
    n("KSL-V-13430"),  # 2e verlaat Stadskanaal
    n("KSL-V-14005"),  # Koppelsluis Pekelerhoofddiep
    n("KSL-V-00002"),  # Koppelsluis (Scheepvaart)
    n("KSL-D-00003"),  # Haansluis (scheepvaart)
    n("KSL-V-13845"),
    n("KIN-V-00018"),  # Springersverlaat 1e verlaat
    n("KIN-E-00001"),
    n("KIN-V-13845"),
}


def upstream_basin_target_level(model: Model, node_id: int) -> float | None:
    upstream_node_ids = model.link.df.loc[model.link.df.to_node_id == node_id, "from_node_id"].unique()
    assert model.basin.area.df is not None
    basin_levels = model.basin.area.df.dropna(subset=["meta_streefpeil"]).groupby("node_id")["meta_streefpeil"].first()
    target_levels = basin_levels[basin_levels.index.isin(upstream_node_ids)]
    if target_levels.empty:
        return None
    return float(target_levels.iloc[0])


def configure_always_on_pumps(model: Model) -> None:
    assert model.pump.static.df is not None
    for node_id, min_flow_rate in ALWAYS_ON_PUMP_MIN_FLOW_RATE_BY_NODE_ID.items():
        mask = model.pump.static.df.node_id == node_id
        if not mask.any():
            raise KeyError(f"Pump node_id={node_id} not found in pump static table")

        flow_rate = model.pump.static.df.loc[mask, "flow_rate"].max()
        max_flow_rate = model.pump.static.df.loc[mask, "max_flow_rate"].max()
        current_min_upstream_level = model.pump.static.df.loc[mask, "min_upstream_level"].dropna().max()
        target_level = upstream_basin_target_level(model=model, node_id=node_id)
        if target_level is None:
            if current_min_upstream_level is None:
                raise KeyError(
                    f"No upstream basin with meta_streefpeil and no existing min_upstream_level found for node_id={node_id}"
                )
            target_level = float(current_min_upstream_level)

        model.pump.static.df.loc[mask, "flow_rate"] = flow_rate
        model.pump.static.df.loc[mask, "max_flow_rate"] = max_flow_rate
        model.pump.static.df.loc[mask, "min_flow_rate"] = min_flow_rate
        model.pump.static.df.loc[mask, "min_upstream_level"] = target_level + ALWAYS_ON_PUMP_MIN_UPSTREAM_LEVEL_OFFSET
        model.pump.static.df.loc[mask, "max_downstream_level"] = ALWAYS_ON_PUMP_MAX_DOWNSTREAM_LEVEL
        mark_level_update_protected(model.pump.static.df, mask, model=model)


def configure_dorkwerd_control(model: Model) -> None:
    control_links = model.link.df[
        model.link.df["link_type"].eq("control") & model.link.df["to_node_id"].eq(DORKWERD_PUMP_NODE_ID)
    ]
    if len(control_links) != 1:
        raise ValueError(
            f"Expected exactly one control link for Dorkwerd pump {DORKWERD_PUMP_NODE_ID}, found {len(control_links)}"
        )

    control_node_id = int(control_links.iloc[0].from_node_id)
    assert model.discrete_control.variable.df is not None
    variable_mask = model.discrete_control.variable.df["node_id"].eq(control_node_id)
    assert model.discrete_control.condition.df is not None
    condition_mask = model.discrete_control.condition.df["node_id"].eq(control_node_id)
    if variable_mask.sum() != 1:
        raise ValueError(f"Expected one discrete control variable row for Dorkwerd control {control_node_id}")
    if condition_mask.sum() != 1:
        raise ValueError(f"Expected one discrete control condition row for Dorkwerd control {control_node_id}")

    model.discrete_control.variable.df.loc[variable_mask, "listen_node_id"] = DORKWERD_LISTEN_NODE_ID
    # Ribasim does not update the listen link with the variable
    links = model.link.df
    model.link.df = links[~(links["link_type"].eq("listen") & links["to_node_id"].eq(control_node_id))]
    model.link.add(model.get_node(DORKWERD_LISTEN_NODE_ID), model.get_node(control_node_id))
    model.discrete_control.condition.df.loc[condition_mask, "threshold_low"] = DORKWERD_THRESHOLD_LOW
    model.discrete_control.condition.df.loc[condition_mask, "threshold_high"] = DORKWERD_THRESHOLD_HIGH
    mark_threshold_update_protected(model.discrete_control.condition.df, condition_mask)

    assert model.pump.static.df is not None
    pump_mask = model.pump.static.df["node_id"].eq(DORKWERD_PUMP_NODE_ID) & model.pump.static.df["control_state"].eq(
        "aanvoer"
    )
    if pump_mask.sum() != 1:
        raise ValueError(f"Expected one aanvoer row for Dorkwerd pump {DORKWERD_PUMP_NODE_ID}")
    model.pump.static.df.loc[pump_mask, "min_upstream_level"] = DORKWERD_MIN_UPSTREAM_LEVEL
    model.pump.static.df.loc[pump_mask, "max_downstream_level"] = DORKWERD_MAX_DOWNSTREAM_LEVEL
    mark_level_update_protected(model.pump.static.df, pump_mask)

    if DORKWERD_LISTEN_NODE_ID in model.node.df.index:
        model.node.df.loc[control_node_id, "name"] = (
            f"inlaat: {DORKWERD_THRESHOLD_HIGH:.3f}/{DORKWERD_MAX_DOWNSTREAM_LEVEL:.2f} via {DORKWERD_LISTEN_KEY}"
        )


# %%
assert model.outlet.static.df is not None
outlet_max_flow_rate_aanvoer_by_node_id = dict.fromkeys(model.outlet.static.df.node_id.astype(int), 10.0)

# Handmatige inlaatcapaciteiten gelden ook in aanvoer; niet terugvallen op de default van 10 m3/s.
outlet_max_flow_rate_aanvoer_by_node_id.update(outlet_max_flow_rate_by_node_id)

# fixes (zo snel mogelijk)
assert model.level_boundary.static.df is not None
model.level_boundary.static.df.loc[model.level_boundary.static.df.node_id == n("bnd:6"), "level"] = 0.0  # Noordzee
remove_nodes = [n("KSL-E-00007"), n("KST-E-00089"), n("KIN-E-00006")]
# KSL-E-00007: Dorkwerdersluis (scheepvaart)
# KST-E-00089: Vispassage "de Bult"
# KIN-E-00006: Koker bij gemaal westerpolder

model.redirect_link(link_id=lk("KSL-A-10003", "bnd:12"), to_node_id=n("loc:232284,558753"))
for node_id in remove_nodes:
    model.remove_node(node_id=node_id, remove_links=True)

model.merge_basins(node_id=n("up:KST-W-11365"), to_node_id=n("up:KST-W-00021"), are_connected=True)
model.merge_basins(node_id=n("up:KIN-W-13405"), to_node_id=n("up:KST-W-11070"), are_connected=True)
model.merge_basins(node_id=n("up:KIN-H-@2"), to_node_id=n("up:KGM-H-18600"), are_connected=True)
model.merge_basins(node_id=n("up:KIN-V-13852"), to_node_id=n("up:KIN-V-10019"), are_connected=False)
model.reverse_direction_at_node(node_id=n("KIN-W-10493"))  # inlaat stond verkeerde kant op
model.reverse_direction_at_node(node_id=n("KIN-H-16795"))  # inlaat stond verkeerde kant op
model.update_node(
    node_id=n("KSL-E-19000"), node_type="ManningResistance"
)  # Grote Slapersluis; hier wordt ook water ingelaten; hopelijk lukt dit met ManningResistance
model.update_node(node_id=n("KIN-A-11644"), node_type="Pump")  # Inlaat Vestdijklaan lijkt een pomp(je) te zijn
model.update_node(
    node_id=n("ow:OAF-H-00248"), node_type="Outlet"
)  # Manning tussen basins met verschillende streefpeilen gaat niet
model.update_node(
    node_id=n("ow:OAF-A-01420"), node_type="Outlet"
)  # Manning tussen basins met verschillende streefpeilen gaat niet
model.update_node(node_id=n("KIN-A-19160"), node_type="Pump")  # Inlaat Vestdijklaan lijkt een pomp(je) te zijn
model.update_node(node_id=n("KIN-A-19160"), node_type="Outlet")  # Uitlaat Nijlandsloop naar Anreperdiep
for node_id in [n("KSL-E-11000"), n("KSL-E-16000")]:
    model.update_node(node_id=node_id, node_type="Outlet")
for node_id in ALWAYS_ON_PUMP_MIN_FLOW_RATE_BY_NODE_ID:
    model.update_node(node_id=node_id, node_type="Pump", node_properties={"meta_function": "pump"})

model.outlet.static.df.loc[model.outlet.static.df.node_id.isin(list(EXCLUDE_NODES)), "flow_rate"] = 0.0
assert model.pump.static.df is not None
model.pump.static.df.loc[model.pump.static.df.node_id.isin(list(EXCLUDE_NODES)), "flow_rate"] = 0.0


# capaciteit inlaten/doorlaten
model.pump.static.df.loc[model.pump.static.df.node_id == n("KGM-E-11350"), "flow_rate"] = 20  # Aanvoergemaal Dorkwerd
model.pump.static.df.loc[model.pump.static.df.node_id == n("KGM-V-13440"), "flow_rate"] = 7.5  # Aanvoergemaal Küpers
model.pump.static.df.loc[model.pump.static.df.node_id == n("KGM-V-13200"), "flow_rate"] = 4.2  # Aanvoergemaal Vennix
model.pump.static.df.loc[model.pump.static.df.node_id == n("KGM-V-13140"), "flow_rate"] = (
    1.92  # Aanvoergemaal Ter Apelkanaal
)
model.outlet.static.df.loc[model.outlet.static.df.node_id == n("KST-E-12800"), "flow_rate"] = (
    7.5  # De Bult (Afvoer-capaciteit gelijk aan Küpers!)
)
model.outlet.static.df.loc[model.outlet.static.df.node_id == n("KIN-V-10001"), "flow_rate"] = 3.6  # Inlaat Purit
model.outlet.static.df.loc[model.outlet.static.df.node_id == n("Zuidervaart"), "flow_rate"] = (
    0.3  # Inlaat Verl. Hoogeveense Vaart
)
model.outlet.static.df.loc[model.outlet.static.df.node_id == n("loc:266621,527441"), "flow_rate"] = (
    0.3  # Inlaat Verl. Hoogeveense Vaart
)
model.outlet.static.df.loc[model.outlet.static.df.node_id == n("KIN-V-10421"), "flow_rate"] = 0.3  # Inlaat Barriereweg

model.node.df[IS_SUPPLY_NODE_COLUMN] = False
mask = model.node.df["meta_code_waterbeheerder"].str.contains("KIN-", case=False, na=False)
model.node.df.loc[mask, IS_SUPPLY_NODE_COLUMN] = True

# user-defined drain_nodes
drain_nodes = [
    n("KGM-W-11661"),
    n("KGM-H-16645"),
    n("KGM-H-18430"),
    n("KGM-W-21635"),
    n("KGM-H-10407"),
    n("KGM-W-11685"),
    n("KGM-A-19550"),
    n("KGM-V-00010"),
    n("KGM-V-14270"),
    n("KGM-W-11350"),
    n("KGM-H-10180"),
    n("KGM-W-11635"),
    n("KGM-F-12610"),
    n("KSL-V-00006"),
    n("KST-H-18260"),
    n("KST-W-13375"),
    n("KST-W-10490"),
    n("KST-H-10033"),
    n("KST-W-11610"),
    n("KST-H-01061"),
    n("KST-O-17425"),
    n("KST-W-10214"),
    n("KST-W-11575"),
    n("KST-H-18180"),
    n("KST-W-11520"),
    n("KST-H-10111"),
    n("KST-H-16900"),
    n("KST-V-13407"),
    n("KST-W-00069"),
    n("KST-W-00021"),
    n("KST-W-11600"),
    n("KST-W-11110"),
    n("KST-H-18160"),
    n("KST-H-16610"),
    n("KST-W-11585"),
    n("KST-W-21350"),
    n("KST-W-10204"),
    n("KIN-H-10062"),
    n("KIN-V-13425"),
    n("KIN-B-12701"),
    n("KIN-D-15800"),
    n("KIN-V-11835"),
    n("KST-H-18270"),
    n("KST-V-14240"),
    n("ASM-KSY-H-00012"),
    n("KDU-H-01405"),
    n("KDU-H-00602"),
    n("ow:OAF-H-00654"),
    n("KGM-O-17495"),
    n("KST-O-17535"),
    n("KGM-O-11900"),
    n("KST-O-17485"),
]
# user-defined supply_nodes
supply_nodes = [
    n("KGM-E-11350"),
    n("KGM-W-21635"),
    n("KGM-V-13200"),
    n("KGM-V-13140"),
    n("KSL-V-00006"),
    n("KIN-H-16105"),
    n("KSL-A-00004"),
    n("KGM-V-13440"),
    n("ow:OAF-A-01420"),
]
# user-defined flow_control_nodes
flow_control_nodes = [
    n("KSL-V-13320"),
    n("KST-E-12800"),
    n("KIN-H-20775"),
    n("KIN-H-16105"),
    n("KIN-H-10430"),
    n("KIN-W-13362"),
    n("KSL-V-13430"),
    n("KST-W-10831"),
    n("KDU-W-03360"),
    n("ow:OAF-H-00248"),
]
# user-defined flushing_nodes voor de overige connectoren
uncontrolled_flushing_nodes = {n("KSL-E-16000"): 1.65}


# markeer inlaten
model.node.df[IS_SUPPLY_NODE_COLUMN] = False
mask = model.node.df["meta_code_waterbeheerder"].str.contains("KIN-", case=False, na=False)
model.node.df.loc[mask, IS_SUPPLY_NODE_COLUMN] = True
model.node.df.loc[drain_nodes + flow_control_nodes, IS_SUPPLY_NODE_COLUMN] = False

# %%
aanvoergebieden_df = gpd.read_file(aanvoergebieden_gpkg, fid_as_index=True)
conflicting_node_ids = aanvoergebieden_df.groupby("node_id")["aanvoergebied"].nunique()
conflicting_node_ids = conflicting_node_ids[conflicting_node_ids > 1].index
if len(conflicting_node_ids) > 0:
    conflicts = aanvoergebieden_df.loc[
        aanvoergebieden_df["node_id"].isin(conflicting_node_ids), ["node_id", "aanvoergebied"]
    ].sort_values(["node_id", "aanvoergebied"])
    raise ValueError(f"node_id values linked to multiple aanvoergebieden found:\n{conflicts.to_string(index=True)}")
aanvoergebieden_df = gpd.read_file(aanvoergebieden_gpkg, fid_as_index=True).dissolve(by="aanvoergebied")


# %%
# Hoogeveense Vaart

polygon = aanvoergebieden_df.loc[["Verl. Hoogeveense Vaart"], "geometry"].union_all().buffer(1).buffer(-1)
# links die intersecten die we kunnen negeren
# link_id: beschrijving
ignore_intersecting_links: list[int] = []

# doorspoeling (op uitlaten)
flushing_nodes = {}

# toevoegen sturing
node_functions_df = add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=flushing_nodes,
    flow_control_nodes=flow_control_nodes,
    supply_nodes=supply_nodes,
    is_supply_node_column=IS_SUPPLY_NODE_COLUMN,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
    level_threshold_range=LEVEL_THRESHOLD_RANGE,
)


# %%
# Borgerzijtak

polygon = aanvoergebieden_df.loc[["Borgerzijtak"], "geometry"].union_all().buffer(1).buffer(-1)
# links die intersecten die we kunnen negeren
# link_id: beschrijving
ignore_intersecting_links: list[int] = [lk("up:ow:OAF-H-01530", "ow:OAF-H-01530")]

# doorspoeling (op uitlaten)
flushing_nodes = {}

# toevoegen sturing
node_functions_df = add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=flushing_nodes,
    flow_control_nodes=flow_control_nodes,
    supply_nodes=supply_nodes,
    is_supply_node_column=IS_SUPPLY_NODE_COLUMN,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
    level_threshold_range=LEVEL_THRESHOLD_RANGE,
)


# %%
# Oldambt

polygon = aanvoergebieden_df.loc[["Oldambt"], "geometry"].union_all().buffer(1).buffer(-1)
# links die intersecten die we kunnen negeren
# link_id: beschrijving
ignore_intersecting_links: list[int] = [lk("up:KIN-O-18170", "ow:OAF-O-00807")]
# up:KIN-O-18170 > ow:OAF-O-00807: Sifon onder Winschoterdiep

# doorspoeling (op uitlaten)
flushing_nodes = {}

# toevoegen sturing
node_functions_df = add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=flushing_nodes,
    flow_control_nodes=flow_control_nodes,
    supply_nodes=supply_nodes,
    is_supply_node_column=IS_SUPPLY_NODE_COLUMN,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
    level_threshold_range=LEVEL_THRESHOLD_RANGE,
)

# %%
# TAK

polygon = aanvoergebieden_df.loc[["TAK"], "geometry"].union_all().buffer(1).buffer(-1)
# links die intersecten die we kunnen negeren
# link_id: beschrijving
ignore_intersecting_links: list[int] = []

# doorspoeling (op uitlaten)
flushing_nodes = {}

# toevoegen sturing
node_functions_df = add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=flushing_nodes,
    flow_control_nodes=flow_control_nodes,
    supply_nodes=supply_nodes,
    is_supply_node_column=IS_SUPPLY_NODE_COLUMN,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
    level_threshold_range=LEVEL_THRESHOLD_RANGE,
)

# %%
# Fiemel/Westerwolde

polygon = aanvoergebieden_df.loc[["Fiemel/Westerwolde"], "geometry"].union_all().buffer(1).buffer(-1)
# links die intersecten die we kunnen negeren
# link_id: beschrijving
ignore_intersecting_links: list[int] = [lk("ow:OAF-O-02682", "up:KAF-W-12346"), lk("up:KST-O-17530", "ow:OAF-O-02682")]

# doorspoeling (op uitlaten)
flushing_nodes = {n("KSL-E-11000"): 1.0}

# toevoegen sturing
node_functions_df = add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=flushing_nodes,
    flow_control_nodes=flow_control_nodes,
    supply_nodes=supply_nodes,
    is_supply_node_column=IS_SUPPLY_NODE_COLUMN,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
    level_threshold_range=LEVEL_THRESHOLD_RANGE,
)


# %%
# Küpers

polygon = aanvoergebieden_df.loc[["Küpers"], "geometry"].union_all().buffer(1).buffer(-1)
# links die intersecten die we kunnen negeren
# link_id: beschrijving
ignore_intersecting_links: list[int] = [
    lk("ow:OAF-E-00812", "up:KIN-D-15060"),
    lk("up:ow:OAF-V-01499", "ow:OAF-V-01499"),
    lk("up:KDU-V-02117", "ow:OAF-V-01998"),
]
# ow:OAF-E-00812 > up:KIN-D-15060: Manning richting Winschoterdiep
# up:ow:OAF-V-01499 > ow:OAF-V-01499: Manning richting Wildervanckkanaal
# up:KDU-V-02117 > ow:OAF-V-01998: Manning richting Pekel Aa

# doorspoeling (op uitlaten)
flushing_nodes = {}

# toevoegen sturing
node_functions_df = add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=flushing_nodes,
    flow_control_nodes=flow_control_nodes,
    supply_nodes=supply_nodes,
    is_supply_node_column=IS_SUPPLY_NODE_COLUMN,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
    level_threshold_range=LEVEL_THRESHOLD_RANGE,
)

# %%
# Vennix

polygon = aanvoergebieden_df.loc[["Vennix"], "geometry"].union_all().buffer(1).buffer(-1)
# links die intersecten die we kunnen negeren
# link_id: beschrijving
ignore_intersecting_links: list[int] = []

# doorspoeling (op uitlaten)
flushing_nodes = {}

# toevoegen sturing
node_functions_df = add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=flushing_nodes,
    flow_control_nodes=flow_control_nodes,
    supply_nodes=supply_nodes,
    is_supply_node_column=IS_SUPPLY_NODE_COLUMN,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
    level_threshold_range=LEVEL_THRESHOLD_RANGE,
)

# %%
# Drentse Aa

polygon = aanvoergebieden_df.loc[["Drentse Aa"], "geometry"].union_all().buffer(1).buffer(-1)
# links die intersecten die we kunnen negeren
# link_id: beschrijving
ignore_intersecting_links: list[int] = [lk("up:ow:OAF-A-01252", "ow:OAF-A-01252")]
# ###: beschrijving

# doorspoeling (op uitlaten)
flushing_nodes = {}

# toevoegen sturing
node_functions_df = add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=flushing_nodes,
    flow_control_nodes=flow_control_nodes,
    supply_nodes=supply_nodes,
    is_supply_node_column=IS_SUPPLY_NODE_COLUMN,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
    level_threshold_range=LEVEL_THRESHOLD_RANGE,
)

# %%
# Zuidlaardermeer/Winschoterdiep

polygon = aanvoergebieden_df.loc[["Zuidlaardermeer/Winschoterdiep"], "geometry"].union_all().buffer(1).buffer(-1)
# links die intersecten die we kunnen negeren
# link_id: beschrijving
ignore_intersecting_links: list[int] = [
    lk("up:KIN-H-10014", "ow:OAF-E-00326"),
    lk("up:KIN-H-10006", "ow:OAF-E-00064"),
    lk("up:KDU-E-00514", "ow:OAF-E-00443"),
]
# up:KIN-H-10014 > ow:OAF-E-00326: Manning Drentsche Diep
# up:KIN-H-10006 > ow:OAF-E-00064: Manning Winschoterdiep
# up:KDU-E-00514 > ow:OAF-E-00443: Manning Winschoterdiep

# doorspoeling (op uitlaten)
flushing_nodes = {}

# toevoegen sturing
node_functions_df = add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=flushing_nodes,
    flow_control_nodes=flow_control_nodes,
    supply_nodes=supply_nodes,
    is_supply_node_column=IS_SUPPLY_NODE_COLUMN,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
    level_threshold_range=LEVEL_THRESHOLD_RANGE,
)

# %%
# Duurswold

node_ids = [n("KIN-D-15020"), n("KIN-D-15010"), n("KIN-D-15100"), n("KSL-D-00001"), n("KSL-D-00002")]
model.outlet.static.df.loc[model.outlet.static.df.node_id.isin(node_ids), "flow_rate"] = (
    0  # geen aanvoer vanuit de Eems (i.v.m. zout)
)

polygon = aanvoergebieden_df.loc[["Duurswold"], "geometry"].union_all().buffer(1).buffer(-1)
# links die intersecten die we kunnen negeren
# link_id: beschrijving
ignore_intersecting_links: list[int] = [lk("ow:OAF-D-05075", "up:KGM-D-11400")]
# ow:OAF-D-05075 > up:KGM-D-11400: sifon onder Eemskanaal, dus helemaal prima

# doorspoeling (op uitlaten)
flushing_nodes = {}

# toevoegen sturing
node_functions_df = add_controllers_to_supply_area(
    model=model,
    polygon=polygon,
    exclude_nodes=EXCLUDE_NODES,
    ignore_intersecting_links=ignore_intersecting_links,
    drain_nodes=drain_nodes,
    flushing_nodes=flushing_nodes,
    flow_control_nodes=flow_control_nodes,
    supply_nodes=supply_nodes,
    is_supply_node_column=IS_SUPPLY_NODE_COLUMN,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
    level_threshold_range=LEVEL_THRESHOLD_RANGE,
)


# %%
# En de rest toevoegen


add_controllers_to_uncontrolled_connector_nodes(
    model=model,
    exclude_nodes=list(EXCLUDE_NODES),
    supply_nodes=supply_nodes,
    flushing_nodes=uncontrolled_flushing_nodes,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
    level_threshold_range=LEVEL_THRESHOLD_RANGE,
)

# Pomp-capaciteiten op basis van hoogste berekende dynamic debiet, afgerond naar boven.
# Bestaande handmatige pompwaarden blijven leidend.
pump_max_flow_rate_from_results = {
    n("KGM-B-12710"): 2,  # Gemaal Breebaart; oude static flow_rate=0.00233
    n("KGM-V-13889"): 1,  # Gemaal Wildervank; oude static flow_rate=0.383
    n("KGM-V-11293"): 2,  # Gemaal Valthermond; oude static flow_rate=0.0917
    n("KGM-H-10628"): 20,  # Gemaal Holtkamp; oude static flow_rate=0.267
    n("KGM-D-11430"): 5,  # gekoppeld max=4.67, huidige max=2.67
    n("KGM-V-11455"): 20,  # Aanvoergemaal Alteveer; oude static flow_rate=0.192
    n("KGM-D-11490"): 1,  # gekoppeld max=0.92, huidige max=0.667
    n("KGM-D-11610"): 2,  # Gemaal Haansvaart; oude static flow_rate=0.0833
    n("KGM-O-11750"): 1,  # Gemaal Herleving; oude static flow_rate=0.3
    n("KGM-V-13880"): 1,  # Gemaal Wildervank Sportterrein; oude static flow_rate=0.333
    n("KGM-V-13476"): 1,  # Aanvoergemaal Veenhuizerstukken; oude static flow_rate=0.117
    n("KGM-V-11535"): 1,  # Aanvoergemaal Nieuw Buinen-Hospers; oude static flow_rate=0.0267
    n("KGM-V-11346"): 1,  # Aanvoergemaal Tweede Exloermond; oude static flow_rate=0.2
}
mask = (
    model.pump.static.df.node_id.isin(pump_max_flow_rate_from_results)
    & model.pump.static.df.flow_rate.notna()
    & (model.pump.static.df.flow_rate > 0)
)
model.pump.static.df.loc[mask, "max_flow_rate"] = model.pump.static.df.loc[mask, "node_id"].map(
    pump_max_flow_rate_from_results
)

# %% Junctionfy!
junctionify(model)

# Minimale afvoer naar buitenwater op specifieke kunstwerken, voor alle control_states.
for node_id, min_flow_rate in MIN_FLOW_RATE_BY_NODE_ID.items():
    for static_df in (model.outlet.static.df, model.pump.static.df):
        assert static_df is not None
        if "min_flow_rate" not in static_df.columns:
            continue
        mask = static_df.node_id == node_id
        static_df.loc[mask, "min_flow_rate"] = min_flow_rate

configure_always_on_pumps(model)

aanvoer_only_node_ids = set(supply_nodes) - set(drain_nodes) - set(flow_control_nodes)

# Aanvoer-cap: doorlaten/inlaten mogen in aanvoer niet de hoge afvoercapaciteit gebruiken.
aanvoer_outlet_mask = model.outlet.static.df.control_state == "aanvoer"
model.outlet.static.df.loc[aanvoer_outlet_mask, ["flow_rate", "max_flow_rate"]] = model.outlet.static.df.loc[
    aanvoer_outlet_mask, ["flow_rate", "max_flow_rate"]
].clip(upper=10.0)
zero_aanvoer_node_ids = {
    node_id for node_id, max_flow_rate in outlet_max_flow_rate_aanvoer_by_node_id.items() if max_flow_rate == 0
}
zero_aanvoer_mask = aanvoer_outlet_mask & model.outlet.static.df.node_id.isin(zero_aanvoer_node_ids)
model.outlet.static.df.loc[zero_aanvoer_mask, ["flow_rate", "max_flow_rate"]] = 0.0

for static_df, max_flow_rate_by_node_id in (
    (model.outlet.static.df, outlet_max_flow_rate_by_node_id),
    (model.pump.static.df, pump_max_flow_rate_by_node_id),
):
    assert static_df is not None
    max_flow_rate = static_df["node_id"].map(max_flow_rate_by_node_id)
    aanvoer_mask = (
        static_df["control_state"].eq("aanvoer")
        & static_df["node_id"].isin(aanvoer_only_node_ids)
        & max_flow_rate.notna()
    )
    static_df.loc[aanvoer_mask, "flow_rate"] = max_flow_rate[aanvoer_mask]
    static_df.loc[aanvoer_mask, "max_flow_rate"] = max_flow_rate[aanvoer_mask]

# Afvoer-cap: voorkom blokkades door te lage max_flow_rate in afvoer.
node_type_by_id = model.node.df["node_type"].to_dict()
flow_demand_controlled_node_ids = set(
    model.link.df.loc[
        model.link.df["from_node_id"].map(node_type_by_id).eq("FlowDemand"),
        "to_node_id",
    ]
    .dropna()
    .astype(int)
)
manual_max_flow_rate_node_ids = set(outlet_max_flow_rate_by_node_id)
manual_max_flow_rate_node_ids.update(pump_max_flow_rate_by_node_id)
manual_max_flow_rate_node_ids.update(pump_max_flow_rate_from_results)
protected_max_flow_rate_node_ids = set(EXCLUDE_NODES) | flow_demand_controlled_node_ids | manual_max_flow_rate_node_ids
for static_df in (model.outlet.static.df, model.pump.static.df):
    assert static_df is not None
    afvoer_mask = (
        static_df["control_state"].eq("afvoer")
        & static_df["flow_rate"].fillna(0).gt(0)
        & ~static_df["node_id"].isin(protected_max_flow_rate_node_ids)
    )
    static_df.loc[afvoer_mask, "max_flow_rate"] = static_df.loc[afvoer_mask, "max_flow_rate"].fillna(10).clip(lower=10)

for static_df in (model.outlet.static.df, model.pump.static.df):
    afvoer_mask = static_df["control_state"].eq("afvoer") & static_df["node_id"].isin(aanvoer_only_node_ids)
    static_df.loc[afvoer_mask, ["flow_rate", "max_flow_rate"]] = 0.0

# %%
# Dorkwerd apart overrulen: stuur op de Manning-keten, begrens lokaal op 0.63 m.
configure_dorkwerd_control(model)

assert model.node.df.at[n("bnd:13"), "node_type"] == "LevelBoundary"
boundary_mask = model.level_boundary.static.df.node_id.eq(n("bnd:13"))
assert boundary_mask.sum() == 1
model.level_boundary.static.df.loc[boundary_mask, "level"] = 6.62

# %%
# Model run


assert model.discrete_control.condition.df is not None
model.discrete_control.condition.df.loc[model.discrete_control.condition.df.time.isna(), ["time"]] = model.starttime

# write the dry and wet steady state scenarios and the full control model
model = write_steady_state_scenarios(
    model,
    AUTHORITY,
    SHORT_NAME,
    dry_evaporation_mm_per_day=4.0,
    model_exec=MODEL_EXEC,
    qlr_path=qlr_path,
)

# %%
