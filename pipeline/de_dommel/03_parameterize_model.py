# %%
import time

from ribasim_nl.check_basin_level import add_check_basin_level
from ribasim_nl.controle_output import AFVOER_METRICS, Control
from ribasim_nl.lumping.gkw_hydamo import pump_flow_rates
from ribasim_nl.parametrization.basin_tables import (
    apply_basin_level_overrides,
    sync_min_upstream_levels_with_profile_bottoms,
)

from ribasim_nl import CloudStorage, Model

cloud = CloudStorage()
authority = "DeDommel"
short_name = "dommel"

run_model = False

parameters_dir = cloud.joinpath(authority, "verwerkt/parameters")
static_data_xlsx = parameters_dir / "static_data.xlsx"
profiles_gpkg = parameters_dir / "profiles.gpkg"
qlr_path = cloud.joinpath("Basisgegevens/QGIS_qlr/output_controle_vaw_afvoer.qlr")

ribasim_dir = cloud.joinpath(authority, "modellen", f"{authority}_prepare_model")
ribasim_toml = ribasim_dir / f"{short_name}.toml"


# %%

# read
model = Model.read(ribasim_toml)
# nodes are referred to by their key, see docs/dev/node-keys.qmd
n = model.node_id

start_time = time.time()

# %%
# parameterize
# the capacities of the pumping stations in the GKW-HyDAMO package come before those of static_data.xlsx
model.parameterize(
    static_data_xlsx=static_data_xlsx,
    precipitation_mm_per_day=5,
    profiles_gpkg=profiles_gpkg,
    pump_flow_rate=pump_flow_rates(model.pump.node.df["meta_code_waterbeheerder"], authority),
)
print("Elapsed Time:", time.time() - start_time, "seconds")

# %%

# Fix basin_levels
basin_level_overrides = [
    ([n("up:DL1-7-gm2")], 12.38),
]

apply_basin_level_overrides(model=model, basin_level_overrides=basin_level_overrides)

# %%

assert model.manning_resistance.static.df is not None
model.manning_resistance.static.df.loc[:, "manning_n"] = 0.03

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
