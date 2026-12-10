from pathlib import Path
from typing import Literal

import pandas as pd

from ribasim_nl.model import Model
from ribasim_nl.parametrization.static_data_xlsx import SHEET_FUNCTIONS, read_node_sheet, sheet_names


def populate_function_column(model: Model, node_type: Literal["Pump", "Outlet"], static_data_xlsx: Path) -> Model:
    """Add function-column 'meta_function' to Model node table using an Excel spreadsheet with data.

    The function of a category in the defaults sheet, inlet or outlet, becomes supply or drain, see `SHEET_FUNCTIONS`.

    Args:
        model (Model): Ribasim model
        node_type (Literal["Pump", "Outlet"]): Either "Pump" or "Outlet".
        static_data_xlsx (Path): Excel spreadsheet with node_types

    Returns
    -------
        Model: updated model
    """
    static_data_sheets = sheet_names(static_data_xlsx)
    # update function - column
    if node_type in static_data_sheets:
        table = model.get_component(node_type).node
        # add node_id to static_data
        static_data = read_node_sheet(model, static_data_xlsx, node_type)
        if "node_id" not in static_data.columns:
            static_data = static_data.set_index("code")
            static_data = static_data[static_data.index.isin(table.df["meta_code_waterbeheerder"])]
            static_data.loc[:, "node_id"] = (
                table.df.reset_index().set_index("meta_code_waterbeheerder").loc[static_data.index].node_id
            )
            static_data = static_data.set_index("node_id")
        else:
            static_data = static_data.set_index("node_id")
            static_data = static_data[static_data.index.isin(table.df.index.to_numpy())]

        # add function to node via categorie
        defaults_df = pd.read_excel(static_data_xlsx, sheet_name="defaults", index_col=0, engine="calamine")
        unknown = set(defaults_df["function"].dropna()) - set(SHEET_FUNCTIONS)
        assert not unknown, f"Unknown functions {unknown} in the defaults sheet, expected {set(SHEET_FUNCTIONS)}"
        static_data["meta_function"] = static_data["categorie"].map(defaults_df["function"].map(SHEET_FUNCTIONS))

        model.node.df.loc[static_data.index, "meta_function"] = static_data["meta_function"]

    return model
