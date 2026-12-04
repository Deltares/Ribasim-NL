# %%
import time

import geopandas as gpd
from ribasim_nl.check_basin_level import add_check_basin_level
from ribasim_nl.controle_output import AFVOER_METRICS, Control
from ribasim_nl.lumping.gkw_hydamo import pump_flow_rates
from ribasim_nl.parametrization.basin_tables import (
    clear_ungated_outlet_levels,
    sync_min_upstream_levels_with_profile_bottoms,
)
from ribasim_nl.parametrization.manning_level import sync_parameterized_manning_basin_levels

from ribasim_nl import CloudStorage, Model

cloud = CloudStorage()
authority = "RijnenIJssel"
short_name = "wrij"

run_model = False

parameters_dir = cloud.joinpath(authority, "verwerkt/parameters")
static_data_xlsx = parameters_dir / "static_data.xlsx"
profiles_gpkg = parameters_dir / "profiles.gpkg"
aanvoergebieden_gpkg = cloud.joinpath(authority, "verwerkt", "sturing", "aanvoergebieden.gpkg")

ribasim_dir = cloud.joinpath(authority, "modellen", f"{authority}_prepare_model")
ribasim_toml = ribasim_dir / f"{short_name}.toml"

# # you need the excel, but the model should be local-only by running 01_fix_model.py
qlr_path = cloud.joinpath("Basisgegevens/QGIS_qlr/output_controle_vaw_afvoer.qlr")


# %%

# read
model = Model.read(ribasim_toml)
# nodes and links are referred to by their key, see docs/dev/node-keys.qmd
n = model.node_id
aanvoergebieden_df = gpd.read_file(aanvoergebieden_gpkg, fid_as_index=True).dissolve(by="aanvoergebied")

start_time = time.time()
# %%
# %% wat basin-peilen zetten n.a.v. full control-checks
manual_basin_level_node_ids = [
    n("up:AF96910003"),
    n("up:LV80350043"),
    n("up:ST80830069"),
    n("up:ST96420004"),
    n("up:LV54390021"),
]
assert model.basin.area.df is not None
model.basin.area.df.loc[model.basin.area.df.node_id == n("up:AF96910003"), "meta_streefpeil"] = 8.55
model.basin.area.df.loc[model.basin.area.df.node_id == n("up:LV80350043"), "meta_streefpeil"] = 26.406666666666666
model.basin.area.df.loc[model.basin.area.df.node_id == n("up:ST80830069"), "meta_streefpeil"] = 5.5
model.basin.area.df.loc[model.basin.area.df.node_id == n("up:ST96420004"), "meta_streefpeil"] = 10.7
model.basin.area.df.loc[model.basin.area.df.node_id == n("up:LV54390021"), "meta_streefpeil"] = 11.60
model.basin.area.df.loc[model.basin.area.df.node_id == n("up:ST80830014"), "meta_streefpeil"] = 6.5


# parameterize
# the capacities of the pumping stations in the GKW-HyDAMO package come before those of static_data.xlsx
model.parameterize(
    static_data_xlsx=static_data_xlsx,
    precipitation_mm_per_day=5,
    profiles_gpkg=profiles_gpkg,
    pump_flow_rate=pump_flow_rates(model.pump.node.df["meta_code_waterbeheerder"], authority),
)
print("Elapsed Time:", time.time() - start_time, "seconds")
assert model.manning_resistance.static.df is not None
model.manning_resistance.static.df.loc[:, "manning_n"] = 0.03
sync_parameterized_manning_basin_levels(
    model=model,
    aanvoergebieden_df=aanvoergebieden_df,
    output_gpkg=cloud.joinpath(
        authority,
        "modellen",
        f"{authority}_parameterized_model",
        "manning_level_basin_updates.gpkg",
    ),
    protected_basin_node_ids=manual_basin_level_node_ids,
)

# %% fixes

assert model.outlet.static.df is not None
model.outlet.static.df.loc[model.outlet.static.df.node_id == n("DR80740011"), "flow_rate"] = 0.0
model.outlet.static.df.loc[model.outlet.static.df.node_id == n("AF80740003"), "flow_rate"] = 0.0
model.outlet.static.df.loc[model.outlet.static.df.node_id == n("ST80740036"), "min_upstream_level"] = 11.0

# %%

clear_ungated_outlet_levels(model)

# %%
# Write model
ribasim_toml = cloud.joinpath(authority, "modellen", f"{authority}_parameterized_model", f"{short_name}.toml")
sync_min_upstream_levels_with_profile_bottoms(model=model)
add_check_basin_level(model=model)
model.write(ribasim_toml)

# %%
# run model
if run_model:
    result = model.run()
    assert result.exit_code == 0

    # # %%
    controle_output = Control(ribasim_toml=ribasim_toml, qlr_path=qlr_path)
    indicators = controle_output.run(metrics=AFVOER_METRICS)
# %%
