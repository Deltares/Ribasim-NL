"""Build the hws_plus model from the run of the coupled LHM model, see `ribasim_nl.hws_plus`."""

from ribasim_nl.hws_plus import build_hws_plus
from ribasim_nl.settings import DATA_DIR

build_hws_plus(
    run_toml=DATA_DIR / "Rijkswaterstaat/runs/lhm_coupled/lhm_coupled.toml",
    output_toml=DATA_DIR / "Rijkswaterstaat/modellen/hws_plus/hws_plus.toml",
)
