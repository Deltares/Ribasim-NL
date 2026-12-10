"""Generate the DELWAQ input, to change before running it with `04_run_delwaq.py`."""

# %%
from pathlib import Path

from config import load_delwaq_config
from ribasim_nl.delwaq import generate_delwaq

# %%
delwaq_config = load_delwaq_config(Path(__file__).resolve().parent / "config.toml")

# %% Write the DELWAQ input. This overwrites all files of an earlier generate, including changes made to them.
generate_delwaq(delwaq_config.model_toml, output_path=delwaq_config.delwaq_path)
