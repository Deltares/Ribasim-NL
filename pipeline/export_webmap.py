"""Export the coupled LHM model for the documentation model viewer, see `ribasim_nl.webmap`.

The run with Delwaq is a copy of the run of the coupled model, with the emissions and the concentrations of
Delwaq added, so the viewer shows the concentrations of both the core and Delwaq.
"""

from ribasim_nl.settings import DATA_DIR
from ribasim_nl.webmap import export_webmap

export_webmap(
    toml_path=DATA_DIR / "Rijkswaterstaat/runs/lhm_coupled_delwaq/lhm_coupled.toml",
    waterboards_path=DATA_DIR / "Basisgegevens/RWS_waterschaps_grenzen/waterschap.gpkg",
    output_dir=DATA_DIR / "Rijkswaterstaat/webmap/lhm_coupled",
)
