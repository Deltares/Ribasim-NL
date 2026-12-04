from typing import Any, cast

from ribasim_nl.model import Model


def fill_missing_level_boundary_static_levels(model: Model, default_level: float = 0.0) -> None:
    """Fill missing LevelBoundary static levels before validating/writing a model."""
    assert model.level_boundary.static.df is not None
    level_boundary_static_df = cast(Any, model.level_boundary.static.df)

    missing_level_mask = level_boundary_static_df["level"].isna()
    level_boundary_static_df.loc[missing_level_mask, "level"] = default_level
