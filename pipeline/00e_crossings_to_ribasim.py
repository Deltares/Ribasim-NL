# %%
"""Convert the crossings of a level controlled water authority into its input model, `modellen/<authority>_boezemmodel_<version>`.

The peilgebieden or aggregation areas of `verwerkt/postprocessed.gpkg` become Basins, the crossings of
`verwerkt/crossings.gpkg` connector nodes, and the links to the boezems follow the paths of `verwerkt/shortest_path.gpkg`.
The feedback forms and scripts refer to its nodes by their key, see `ribasim_nl.crossings.model.crossing_keys`.
Writes the model and `database_checks.gpkg`, see `ribasim_nl.crossings.model`.

Usage: pixi run python pipeline/00e_crossings_to_ribasim.py <authority>
"""

import sys

from ribasim_nl.crossings.model import Options, boezem_model

from ribasim_nl import CloudStorage

cloud = CloudStorage()

# the version of the input model of each authority, and how it was made, see `Options`
MODELS = {
    "AmstelGooienVecht": ("2024_12_0", Options()),
    "Delfland": ("2024_12_0", Options()),
    "HollandseDelta": ("2024_12_3", Options()),
    "HollandsNoorderkwartier": (
        "2024_12_0",
        Options(
            link_changes=(
                (("KST-JF-121", "peilgebied_1000-01"), ("peilgebied_2766 D", "KST-JF-121")),
                (("KST-Q-24478", "peilgebied_1000-01"), ("peilgebied_2767 B", "KST-Q-24478")),
                (("KST-Q-23399", "peilgebied_1000-01"), ("peilgebied_2763 B", "KST-Q-23399")),
                (("KST-Q-19427", "peilgebied_1000-01"), ("peilgebied_03703-05", "KST-Q-19427")),
                (("KST-A-8179", "peilgebied_1000-01"), ("peilgebied_5010-12", "KST-A-8179")),
                (("KST-JH-83075", "peilgebied_1000-01"), ("peilgebied_04851-70", "KST-JH-83075")),
                (("KST-Q-28799", "peilgebied_1000-01"), ("peilgebied_5360-2", "KST-Q-28799")),
                (
                    ("KST-C-4363|peilgebied_5803-48>peilgebied_1000-01", "peilgebied_1000-01"),
                    ("peilgebied_5803-48", "KST-C-4363|peilgebied_5803-48>peilgebied_1000-01"),
                ),
                (("KST-Q-30920", "peilgebied_1000-01"), ("peilgebied_04170-11", "KST-Q-30920")),
                (
                    ("KST-JL-2228|peilgebied_04751-17>peilgebied_1000-01", "peilgebied_1000-01"),
                    ("peilgebied_04751-17", "KST-JL-2228|peilgebied_04751-17>peilgebied_1000-01"),
                ),
                (("KST-Q-30962", "peilgebied_1000-01"), ("peilgebied_04260-01", "KST-Q-30962")),
                (("KST-Q-30963", "peilgebied_1000-01"), ("peilgebied_04270-02", "KST-Q-30963")),
            )
        ),
    ),
    "Rijnland": ("2024_12_3", Options()),
    "Rivierenland": ("2024_12_0", Options()),
    "Scheldestromen": ("2024_12_0", Options()),
    "SchielandendeKrimpenerwaard": ("2024_12_1", Options(refill_streefpeil=True)),
    # made in May 2025, with the code of then
    "WetterskipFryslan": (
        "2025_5_1",
        Options(all_layers=True, unknown_pump_function="afvoer", add_names=True, endtime="2025-01-01"),
    ),
    "Zuiderzeeland": ("2024_12_0", Options()),
}

authorities = sys.argv[1:]
assert authorities, "pass the authorities as arguments"

for authority in authorities:
    print(authority)
    version, options = MODELS[authority]
    verwerkt = cloud.joinpath(authority, "verwerkt")
    model, checks = boezem_model(
        verwerkt / "postprocessed.gpkg", verwerkt / "crossings.gpkg", verwerkt / "shortest_path.gpkg", options
    )
    model_dir = cloud.model_dir(authority, f"boezemmodel_{version}")
    model.write(model_dir / "ribasim.toml")
    for name, layer in checks.items():
        layer.to_file(model_dir / "database_checks.gpkg", layer=name)
