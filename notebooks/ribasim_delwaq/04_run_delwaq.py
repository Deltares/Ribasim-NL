"""Run the DELWAQ input of `03_generate_delwaq.py`, with any changes made to it, and parse the results."""

# %%
from pathlib import Path

from config import load_delwaq_config
from ribasim_nl.delwaq import run_and_parse_delwaq

# %%
delwaq_config = load_delwaq_config(Path(__file__).resolve().parent / "config.toml")

# %% Run and parse DELWAQ, with the Delft3D installation of D3D_HOME.
# The substances that only DELWAQ has, the nutrients, are added to the concentrations of the core.
nmodel = run_and_parse_delwaq(delwaq_config.model_toml, delwaq_config.delwaq_path, to_input=True)
