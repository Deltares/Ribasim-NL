# %%
import geopandas as gpd
from ribasim_nl.control import (
    add_controllers_to_supply_areas,
    add_controllers_to_uncontrolled_connector_nodes,
    cap_supply_and_drain_flow_rates,
    mark_level_update_protected,
    set_max_flow_rate,
    set_static_values,
)
from ribasim_nl.control_layout import level_threshold_pair
from ribasim_nl.junctions import junctionify
from ribasim_nl.run_model import write_steady_state_scenarios

from ribasim_nl import CloudStorage, Model

# %%
# Globale settings

MODEL_EXEC: bool = False  # execute model run
AUTHORITY: str = "RijnenIJssel"  # authority
SHORT_NAME: str = "wrij"  # short_name used in toml-file
CONTROL_NODE_TYPES = ["Outlet", "Pump"]
IS_SUPPLY_NODE_COLUMN: str = "meta_supply_node"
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

drain_nodes = [n("ST96410001")]
supply_nodes = [
    n("GM96370013"),
    n("AF96440002"),
    n("AF54670001"),
    n("AF54440002"),
    n("DR80220104"),
    n("DR84460109"),
    n("AF84250001"),
    n("DR80810021"),
]
flushing_nodes = {
    n("ST80620025"): 3,
    n("ST80830001"): 0.9,
    n("ST80810015"): 0.1,
    n("ST74510001"): 0.2,  # 0.1-0.3 m3/s volgens waterschap
}
flow_control_nodes = [n("ST96410003")]

pump_max_flow_rate_by_node_id = {
    n("GM96370013"): 1.4,  # Schipbeek
}

# Sluizen die geen rol hebben in de waterverdeling (aanvoer/afvoer), maar wel in het model zitten
EXCLUDE_NODES = {n("AF54330002"), n("AF54110001")}

# %%
# Definieren paden en syncen met cloud

# set flow_rate of excluded nodes to 0 m3/s
assert model.outlet.static.df is not None
model.outlet.static.df.loc[model.outlet.static.df.node_id.isin(list(EXCLUDE_NODES)), "flow_rate"] = 0

outlet_max_flow_rate_by_node_id = {
    n("GM96370013"): 1.4,  # Schipbeek
    n("ST80740031"): 1.3,  # Lochem
    n("ST84620011"): 0.6,  # Herkel
    n("AF54670001"): 0.05,  # Sifon Boven-Slinge
    n("AF54440002"): 0.05,  # Sifon Boven-Slinge
    n("ST80210009"): 48,  # Haarlo -> Bolksbeek (Capaciteit uit DM, 40% van totaal)
    n("ST80210011"): 72,  # Haarlo -> Berkel (60% van totaal)
    n("ST80620020"): 88,  # Aflaatwerk Lochem
    n("ST80620025"): 22,  # Verdeelwerk Lochem Berkel
    n("ST80830001"): 0.9,  # Warken Berkel (Zutphen)
    n("ST80810015"): 0.1,  # Warken Brummeler Laak (Gemaal Helbergen)
    n("ST80770033"): 110,  # Eefde aflaatwerk
    n("ST96410001"): 8,  # Noodoverloop Schipbeek Twentekanaal (uit waterakkoord Twentekanalen)
    n("ST84260024"): 8.87,  # Capaciteit volgens DM rapportage
    n("GM80950124"): 5.3,  # Capaciteit volgens DM rapportage
    n("GM66550061"): 10.3,  # Capaciteit volgens DM rapportage
    n("GM74730001"): 5.2,  # Capaciteit volgens DM rapportage
    n("GM54990016"): 1.0,  # Capaciteit volgens DM rapportage
    n("LV80320076___1"): 1.5,  # Verdeelwerk Koppelleiding, culvert Dottenkrö 2 of 0.8 m to the Ratumse beek, see #1188
}
# Capacities in afvoer [m3/s] of Outlets that `set_drain_design_capacities` cannot give from the area they drain
outlet_max_flow_rate_afvoer_by_node_id: dict[int, float] = {
    **outlet_max_flow_rate_by_node_id,
    # fed by water from outside the area they drain, from abroad or a neighbouring authority: at most twice their
    # largest flow in the coupled run of 2017-2018, which is above their design capacity
    n("SL54530005"): 114,  # Sluis De Pol, up to 57 m3/s
    n("ST80210003"): 56,  # Stokkersbrug, up to 35 m3/s
    n("ST80160035"): 29,  # up to 18 m3/s
    n("ST80110036"): 26,  # Kuipersbrug, up to 16 m3/s
    n("St96110095"): 26,  # up to 16 m3/s
    n("ST80160105"): 26,  # up to 16 m3/s
    n("ST80180034"): 29,  # up to 18 m3/s
    n("ST54180005"): 54,  # Voorst, up to 35 m3/s
    n("ST96230089"): 20,  # up to 13 m3/s
    n("ST96210074"): 27,  # up to 19 m3/s
}
outlet_max_flow_rate_aanvoer_by_node_id = dict.fromkeys(model.outlet.static.df.node_id.astype(int), 10.0)

# Handmatige inlaatcapaciteiten gelden ook in aanvoer; niet terugvallen op de default van 10 m3/s.
outlet_max_flow_rate_aanvoer_by_node_id.update(outlet_max_flow_rate_by_node_id)
max_flow_rate_aanvoer_by_node_id = {
    **outlet_max_flow_rate_aanvoer_by_node_id,
    **pump_max_flow_rate_by_node_id,
}

# capaciteit inlaten
set_max_flow_rate(model.outlet.static.df, outlet_max_flow_rate_by_node_id)

# markeer inlaten
model.node.df[IS_SUPPLY_NODE_COLUMN] = False
mask = model.node.df["name"].str.contains("inlaat", case=False, na=False)
model.node.df.loc[mask, IS_SUPPLY_NODE_COLUMN] = True


aanvoergebieden_df = gpd.read_file(aanvoergebieden_gpkg, fid_as_index=True).dissolve(by="aanvoergebied")
# sluit kieren smaller dan 2 m tussen de delen van een aanvoergebied
aanvoergebieden_df.geometry = aanvoergebieden_df.buffer(1).buffer(-1)


# %%
# Toevoegen aanvoergebieden, met per gebied de links die de grens kruisen en die we kunnen negeren

SUPPLY_AREA_IGNORE_LINKS = {
    "Schipbeek": [],
    "Herkel": [],
    "Lochem": [],
}

add_controllers_to_supply_areas(
    model,
    aanvoergebieden_df,
    SUPPLY_AREA_IGNORE_LINKS,
    largest_part=False,
    exclude_nodes=EXCLUDE_NODES,
    drain_nodes=drain_nodes,
    flushing_nodes=flushing_nodes,
    flow_control_nodes=flow_control_nodes,
    supply_nodes=supply_nodes,
    is_supply_node_column=IS_SUPPLY_NODE_COLUMN,
    control_node_types=CONTROL_NODE_TYPES,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
)

# %%
# En de rest toevoegen


add_controllers_to_uncontrolled_connector_nodes(
    model=model,
    exclude_nodes=list(EXCLUDE_NODES),
    supply_nodes=supply_nodes,
    flushing_nodes=flushing_nodes,
    flow_control_nodes=flow_control_nodes,
    flow_rate_aanvoer=20.0,
    max_flow_rate_aanvoer=max_flow_rate_aanvoer_by_node_id,
    flow_rate_afvoer=100.0,
    max_flow_rate_afvoer=outlet_max_flow_rate_afvoer_by_node_id,
)

# %%

# Lochem aflaatwerk limiteren tot 32 m3/s
mask = (model.outlet.static.df.node_id == n("ST80620020")) & (model.outlet.static.df.control_state == "afvoer")
model.outlet.static.df.loc[mask, "max_flow_rate"] = 32

# Verdeelwerk Lochem Berkel limiteren tot 3 m3/s in aanvoerstand.
mask = (model.outlet.static.df.node_id == n("ST80620025")) & (model.outlet.static.df.control_state == "aanvoer")
model.outlet.static.df.loc[mask, "max_flow_rate"] = 3.1

# Controller discrete_control:ST80620025: ook bij truth_state FF naar aanvoer, een verdeelwerk op het peil bovenstrooms.
# Met de band van 5 cm rond 2 cm boven streefpeil, als andere knopen, deelt het de hoge afvoeren met het aflaatwerk tot
# onder streefpeil. De smallere band van doorspoelknopen zou die naar het aflaatwerk sturen.
lochem_control_id = n("discrete_control:ST80620025")
logic_df = model.discrete_control.logic.df
variable_df = model.discrete_control.variable.df
condition_df = model.discrete_control.condition.df
basin_area_df = model.basin.area.df
assert logic_df is not None and variable_df is not None and condition_df is not None and basin_area_df is not None
logic_df.loc[(logic_df.node_id == lochem_control_id) & (logic_df.truth_state == "FF"), "control_state"] = "aanvoer"
level_variable = variable_df[(variable_df.node_id == lochem_control_id) & (variable_df.variable == "level")]
assert len(level_variable) == 1
lochem_target_levels = basin_area_df.loc[
    basin_area_df.node_id == level_variable["listen_node_id"].iloc[0], "meta_streefpeil"
].unique()
assert len(lochem_target_levels) == 1
mask = (condition_df.node_id == lochem_control_id) & (
    condition_df.compound_variable_id == level_variable["compound_variable_id"].iloc[0]
)
assert mask.sum() == 1
condition_df.loc[mask, ["threshold_low", "threshold_high"]] = level_threshold_pair(
    float(lochem_target_levels[0]) + 0.02
)


# Verdeelwerk Hackfort limiteren tot 0.2 m3/s in aanvoerstand.
mask = model.outlet.static.df.node_id == n("ST74510001")
model.outlet.static.df.loc[mask, "max_flow_rate"] = 0.2
model.outlet.static.df.loc[mask, "flow_rate"] = 0.2

# Noodoverloop Twentekanaal pas bij onvoldoende door sifon (ST96410003)
mask = model.outlet.static.df.node_id == n("ST96410001")
model.outlet.static.df.loc[mask, "min_upstream_level"] += 0.1
mark_level_update_protected(model.outlet.static.df, mask, model=model)

# Verdeelwerk Koppelleiding: the culvert of Dottenkrö 2 (LV80320076___1) passes the Ratumse beek, the Koppelleiding
# (ST80380125) what rises above its regelpeil in RegelmiddelZpWp.csv, see #1188
mask = model.outlet.static.df.node_id == n("ST80380125")
model.outlet.static.df.loc[mask, "min_upstream_level"] = 32.71
mark_level_update_protected(model.outlet.static.df, mask, model=model)

# doorlaten
min_flow_rates = {
    n("ST80620025"): 3,
    n("ST80810015"): 0.1,
    n("ST80830001"): 0.9,
}

set_static_values(model, model.outlet.static.df, min_flow_rates, "min_flow_rate")

# %% Junctionfy!
junctionify(model)

cap_supply_and_drain_flow_rates(
    model,
    supply_nodes,
    drain_nodes,
    flow_control_nodes,
    max_flow_rate_aanvoer=outlet_max_flow_rate_aanvoer_by_node_id,
    max_flow_rate_by_node_type={"Outlet": outlet_max_flow_rate_by_node_id, "Pump": pump_max_flow_rate_by_node_id},
    protected_node_ids=EXCLUDE_NODES,
    known_node_ids=outlet_max_flow_rate_afvoer_by_node_id,
)

# %%
# Model run


assert model.discrete_control.condition.df is not None
model.discrete_control.condition.df.loc[model.discrete_control.condition.df.time.isna(), ["time"]] = model.starttime

# write the dry and wet steady state scenarios and the full control model
model = write_steady_state_scenarios(
    model,
    AUTHORITY,
    SHORT_NAME,
    dry_evaporation_mm_per_day=0.1,
    model_exec=MODEL_EXEC,
    qlr_path=qlr_path,
)
