# %%
# ruff: noqa: E402

import json
import logging
import sys
from pathlib import Path
from typing import Any

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config.toml"
ROOT = CONFIG_PATH.resolve().parents[2]
sys.path.insert(0, str(CONFIG_PATH.parent))
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from config import load_delwaq_config

from ribasim_nl import Model

logger = logging.getLogger(__name__)


def setup_logging():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        force=True,
    )


setup_logging()

# %% Set directories
delwaq_config = load_delwaq_config(CONFIG_PATH)
DELWAQ_DATA_DIR = delwaq_config.delwaq_data

IM_DATA_DIR = delwaq_config.im_data
IM_INPUT_DIR = IM_DATA_DIR / "aangeleverd"
# For checking the interpolated data by hand, not in DVC: its workbooks record when they were written
IM_INTERIM_DIR = IM_DATA_DIR / "interim"
IM_FIGURES_DIR = IM_DATA_DIR / "figures"  # replaces figures_path for IM derived boundaries
IM_OUTPUT_DIR = IM_DATA_DIR / "output"  # replaces boundwq_path for IM derived boundaries

ZINFO_DATA_DIR = delwaq_config.zinfo_data
ZINFO_INPUT_DIR = ZINFO_DATA_DIR / "aangeleverd"
ZINFO_INTERIM_DIR = ZINFO_DATA_DIR / "interim"
ZINFO_FIGURES_DIR = ZINFO_DATA_DIR / "figures"  # replaces figures_path for Zinfo derived boundaries
ZINFO_OUTPUT_DIR = ZINFO_DATA_DIR / "output"  # replaces boundwq_path for IM derived boundaries

# %% define file paths

IM_metingen_excel_path = IM_INPUT_DIR / "combined_IM_Metingen_2016_2022.xlsx"
meetlocaties_IM_path = IM_INPUT_DIR / "IM_ribasim_mapping_v1.geojson"

zinfo_file_path = ZINFO_INPUT_DIR / "zinfo_20160101_20231231_waterkwaliteit.csv"


# %% Hard coded parameter settings
make_plots = False
interpolate_data = False

NO3_Ntot_fractie = 0.8
NH4_Ntot_fractie = 0.1
PON1_Ntot_fractie = 0.1

NH4_Nkj_fractie = 0.8
PON1_Nkj_fractie = 0.2

PO4_Ptot_fractie = 0.5
AAP_Ptot_fractie = 0.4
POP1_Ptot_fractie = 0.1

AAP_notPO4_fractie = 0.75
POP1_notPO4_fractie = 0.25

# The substances that only the processes use; without them they would only be carried along with the water
if delwaq_config.parameters["wq_processes"]:
    CONSTANT_CONCENTRATIONS_IM = {"POC1": 4.0, "Green": 0.1, "OXY": 6.0}
    CONSTANT_CONCENTRATIONS_ZINFO = {"POC1": 20.0, "Green": 0.0, "OXY": 6.0}
else:
    CONSTANT_CONCENTRATIONS_IM = {}
    CONSTANT_CONCENTRATIONS_ZINFO = {}

parameters_IM = ["NKj", "NO3", "NOx", "sNO3NO2", "Ntot", "PO4", "Ptot"]
parameters_Zinfo = ["NKj", "NO3", "NOx", "sNO3NO2", "Ntot", "PO4", "Ptot"]


# %% Log hard coded parameters
hardcoded_settings = {
    "Create plots": make_plots,
    "Interpolate/extrapolate the input data": interpolate_data,
    "NO3_Ntot_fractie": NO3_Ntot_fractie,
    "NH4_Ntot_fractie": NH4_Ntot_fractie,
    "PON1_Ntot_fractie": PON1_Ntot_fractie,
    "NH4_Nkj_fractie": NH4_Nkj_fractie,
    "PON1_Nkj_fractie": PON1_Nkj_fractie,
    "PO4_Ptot_fractie": PO4_Ptot_fractie,
    "AAP_Ptot_fractie": AAP_Ptot_fractie,
    "POP1_Ptot_fractie": POP1_Ptot_fractie,
    "AAP_notPO4_fractie": AAP_notPO4_fractie,
    "POP1_notPO4_fractie": POP1_notPO4_fractie,
    "Constant concentrations buitenlandse aanvoer": CONSTANT_CONCENTRATIONS_IM,
    "Constant concentrations RWZIs": CONSTANT_CONCENTRATIONS_ZINFO,
    "Included parameters buitenlandse aanvoer": parameters_IM,
    "Included parameters RWZIs": parameters_Zinfo,
}

logger.warning(
    "Hard coded parameter settings in use:\n" + "\n".join(f"  {k} = {v}" for k, v in hardcoded_settings.items())
)


# %%
def load_model_from_spec(model_spec):
    """Locate and load a model TOML file based on a specified model version."""
    logger.info(
        f"Checking model: {model_spec['authority']} - {model_spec['model']} (version {model_spec['model_version']})"
    )

    # Build full model path
    model_path = (
        ROOT / "data" / model_spec["authority"] / "modellen" / (model_spec["model"] + "_" + model_spec["model_version"])
    )

    tomls = list(model_path.glob("*.toml"))
    if not tomls:
        logger.error(f"No TOML file found in: {model_path}")
        return None
    elif len(tomls) > 1:
        logger.error(f"Multiple TOML files found in {model_path}. Please keep only one.")
        return None

    toml_file = tomls[0]
    logger.info(f"Found TOML file: {toml_file}")

    model = Model.read(toml_file)
    logger.info(f"Loaded model {toml_file}")

    return model


# %%
model_path = delwaq_config.model_path
toml_path = delwaq_config.model_toml
assert toml_path.is_file()
logger.info(f"reading model from hard-coded path: {toml_path}")

model = Model.read(toml_path)

# %%

logger.info("Ribasim model ingeladen")
df_model_nodes = model.flow_boundary.node.df
logger.info(f"{len(df_model_nodes)} FlowBoundaries in het model")

if "meta_rwzi_codeist" not in df_model_nodes.columns:
    logger.error("De RWZI's zijn niet gekoppeld aan dit model — kolom 'meta_rwzi_codeist' ontbreekt.")

else:
    df_model_nodes_rwzi = df_model_nodes[df_model_nodes["meta_rwzi_codeist"].notna()]
    df_rwzi_mapping_table = df_model_nodes_rwzi[["meta_rwzi_codeist", "name"]].reset_index()
    df_rwzi_mapping_table["meta_rwzi_codeist"] = (
        df_rwzi_mapping_table["meta_rwzi_codeist"]
        .str.replace("NL.", "NL", regex=False)
        .str.replace(".", "_", regex=False)
    )
    logger.info(f"Waarvan {len(df_rwzi_mapping_table)} RWZIs")


# %% Meetlocaties IM-metingen inladen en linken aan de modeldata
def load_geojson(meetlocaties_path):
    with meetlocaties_path.open(encoding="utf-8") as geojson_file:
        geojson_data = json.load(geojson_file)
    logger.info(f"IM meetlocaties ingeladen: {meetlocaties_path}")
    return geojson_data


meetlocaties_IM_data = load_geojson(meetlocaties_IM_path)
df_IM_meetlocaties = pd.DataFrame([feature["properties"] for feature in meetlocaties_IM_data["features"]])


def extract_and_add_node_ids(features_df: pd.DataFrame, df_model_nodes: pd.DataFrame) -> pd.DataFrame:
    required_columns = ["Grenspunt", "ribasim_id"]
    missing_columns = [col for col in required_columns if col not in features_df.columns]

    if missing_columns:
        logger.warning(
            "De volgende vereiste kolommen ontbreken in de geojson file: %s",
            ", ".join(missing_columns),
        )
        return pd.DataFrame(columns=["Meetobject.code", "ribasim_id", "node_id"])

    # Valid ribasim_id = not NaN, not empty
    ribasim_valid = ~features_df["ribasim_id"].isna() & (features_df["ribasim_id"].astype(str).str.strip() != "")
    grenspunt_normalized = features_df["Grenspunt"].astype(str).str.strip().str.lower()
    mask_valid = (grenspunt_normalized == "true") & ribasim_valid

    # Filter de grenspunten die in het model zitten
    filtered_df = features_df.loc[mask_valid, ["Meetobject.code", "ribasim_id"]].drop_duplicates().copy()

    logger.info(
        "Aantal meetlocaties die gebruikt worden als randvoorwaarde: %d",
        len(filtered_df),
    )
    if not filtered_df.empty:
        logger.info("Deze unieke locaties zijn:\n%s", filtered_df.to_string(index=False))

    # Check for missing ribasim_id
    mask_missing = (grenspunt_normalized == "true") & (~ribasim_valid)
    missing_ribasim = features_df.loc[mask_missing, "Meetobject.code"].unique()
    if len(missing_ribasim) > 0:
        logger.warning(
            "Voor de volgende meetobjecten is geen ribasim_id opgegeven:\n%s",
            ", ".join(missing_ribasim),
        )
    else:
        logger.info("Alle grenspunten hebben een geldige ribasim_id.")

    # Merge with node_id
    nodes_lookup = df_model_nodes.reset_index()[["node_id", "name"]]
    merged_df = filtered_df.merge(nodes_lookup, left_on="ribasim_id", right_on="name", how="left").drop(
        columns=["name"]
    )

    # Log missing node_id matches
    missing_nodes = merged_df[merged_df["node_id"].isna()]
    if not missing_nodes.empty:
        logger.warning(
            "%d ribasim_id(s) konden niet worden gekoppeld aan een node_id: %s",
            len(missing_nodes),
            ", ".join(missing_nodes["ribasim_id"].astype(str).unique()),
        )
    else:
        logger.info("Alle ribasim_id's zijn succesvol gekoppeld aan node_id's.")

    return merged_df.reset_index(drop=True)


grenspunt_meetobject_df = extract_and_add_node_ids(df_IM_meetlocaties, df_model_nodes)


# %% Lezen excel sheet IM-metingen (langzaam)
def read_excel_file(file_path: str) -> pd.DataFrame:
    """Reads an Excel file and returns its contents as a pandas DataFrame."""
    if not Path(file_path).exists():
        logger.error(f"Bestand bestaat niet: {file_path}")
        raise FileNotFoundError(f"Het Excel-bestand bestaat niet: {file_path}")

    logger.info(f"Begin met inlezen van Excel-bestand met IM-metingen: {file_path}")
    # The calamine engine reads the sheets in under a minute, where openpyxl takes more than 4 minutes
    return pd.read_excel(file_path, sheet_name=None, engine="calamine")


sheets_dict = read_excel_file(IM_metingen_excel_path)
logger.info("Excel bestand met IM-metingen ingeladen.")


# %%
def filter_grenspunt_locations(sheets_dict, grenspunt_meetobject_codes) -> dict:
    """Filters de nodes met buitenlandse aanvoeren"""
    return {
        sheet_name: df[df["Meetobject.code"].isin(grenspunt_meetobject_codes)] for sheet_name, df in sheets_dict.items()
    }


filtered_sheets_dict = filter_grenspunt_locations(sheets_dict, grenspunt_meetobject_df["Meetobject.code"])


def filter_units(sheets_dict_mgpl: dict[str, pd.DataFrame]) -> dict[str, list[str]]:
    """Filters all sheets to include only rows with 'Eenheid.code' equal to 'mg/l'.

    Logs which units were deleted per parameter.
    """
    deleted_units = {}
    for par in sheets_dict_mgpl:
        before_filtering = set(sheets_dict_mgpl[par]["Eenheid.code"].unique())
        sheets_dict_mgpl[par] = sheets_dict_mgpl[par][sheets_dict_mgpl[par]["Eenheid.code"] == "mg/l"]
        after_filtering = set(sheets_dict_mgpl[par]["Eenheid.code"].unique())
        deleted = before_filtering - after_filtering
        if deleted:
            deleted_units[par] = list(deleted)
    return deleted_units


deleted_units = filter_units(filtered_sheets_dict)


def log_unique_codes(sheets_dict_mgpl: dict[str, pd.DataFrame]) -> None:
    """Logs all unique 'Eenheid.code' values for each parameter in the measurement sheets."""
    parameters = []
    unique_codes = []
    for par in sheets_dict_mgpl:
        parameters.append(par)
        unique_codes.append(list(sheets_dict_mgpl[par]["Eenheid.code"].unique()))
    df_unique_codes = pd.DataFrame({"Parameter": parameters, "Unique Eenheid.code": unique_codes})
    logger.info(f"Geselecteerde parameters uit de IM-metingen: \n{df_unique_codes.to_string(index=False)}")


log_unique_codes(filtered_sheets_dict)

for par, units in deleted_units.items():
    logger.info(f'From parameter "{par}", deleted units: {units}')


def combine_measurement_data(sheets_dict_mgpl: dict[str, pd.DataFrame]) -> tuple[pd.DataFrame, list[Any]]:
    """Combines all measurement data into a single DataFrame and extracts unique measurement locations."""
    combined_df = pd.concat(sheets_dict_mgpl.values(), ignore_index=True)
    locations = combined_df["Meetobject.code"].unique()
    logger.info(f"Unieke meetlocaties uit de IM-metingen: {locations}")
    return combined_df, locations


df_IM_metingen, locations_IM = combine_measurement_data(filtered_sheets_dict)


# %% Read Zinfo data
def read_zinfo_data(file_path: str) -> pd.DataFrame:
    """Reads Z-info measurement data from a CSV file."""
    logger.info(f"Begin met inlezen van Excel-bestand met Z-info metingen: {file_path}")
    df = pd.read_csv(file_path, sep=",")
    return df


def filter_zinfo_data(df: pd.DataFrame) -> pd.DataFrame:
    """Filters Z-info data to include only measurements with unit 'mg/l'."""
    combined_df = df[df["ehd"] == "mg/l"].copy()
    return combined_df


def process_zinfo_data(zinfo_file_path: str) -> pd.DataFrame:
    """
    Reads, filters, and processes Z-info measurement data.

    Steps:
        1. Reads the CSV file into a DataFrame.
        2. Filters only rows with unit 'mg/l'.
        3. Logs unique parameter codes.
        4. Renames columns for consistency.
        5. Formats 'Meetobject.code' and converts dates.

    Args:
        zinfo_file_path (str): Path to the Z-info CSV file.

    Returns
    -------
        pd.DataFrame: Processed DataFrame with zinfo data.
    """
    df = read_zinfo_data(zinfo_file_path)
    combined_df = filter_zinfo_data(df)
    unique_values = combined_df["par"].unique()
    logger.info(f"Unieke parameters beschikbaar in de Zinfo data zijn: : {unique_values}")

    combined_df = combined_df.rename(
        columns={
            "d": "Begindatum",
            "ist": "Meetobject.code",
            "par": "Parameter.code",
            "Waarde": "Numeriekewaarde",
        },
    )
    combined_df["Meetobject.code"] = combined_df["Meetobject.code"].str.replace(
        r"\.([^.]*)\.(.*)", r"\1_\2", regex=True
    )

    # Convert 'Begindatum' to datetime
    combined_df["Begindatum"] = pd.to_datetime(combined_df["Begindatum"]).dt.date
    combined_df["Begintijd"] = "00:00:00"

    return combined_df


df_Zinfo_full = process_zinfo_data(zinfo_file_path)
logger.info(f"Z-info data ingelezen. Aantal RWZIs in dataset: {len(df_Zinfo_full['Meetobject.code'].unique())}")

df_Zinfo = df_Zinfo_full[df_Zinfo_full["Meetobject.code"].isin(df_rwzi_mapping_table["meta_rwzi_codeist"])]
locations_zinfo = df_Zinfo["Meetobject.code"].unique()
logger.info(
    f"Z-info data gefilterd op aanwezige RWZI's in Ribasim: {len(df_Zinfo_full['Meetobject.code'].unique()) - len(df_Zinfo['Meetobject.code'].unique())} RWZIs niet in het model"
)


# %% Converteer de meetdata naar gewenste Delwaq parameters
def process_measurement_data(
    combined_df: pd.DataFrame,
    locations: list[str],
    parameters: list[str],
    constant_concentrations: dict[str, float],
) -> tuple[dict[str, pd.DataFrame], dict[str, pd.DataFrame]]:
    """
    Process measurement data and derive desired parameters for each location.

    For each location:
        1. Pivot the data by 'Begindatum' and 'Begintijd' with 'Parameter.code' as columns.
        2. Compute derived parameters using fractions and existing measurements.
        3. Create a binary DataFrame indicating which measurements are present.
        4. Select the preferred method for each parameter to generate Delwaq input.

    Args:
        combined_df (pd.DataFrame): Combined measurement data with columns including
            'Meetobject.code', 'Begindatum', 'Begintijd', 'Parameter.code', 'Numeriekewaarde'.
        locations (list[str]): List of unique measurement locations to process.
        parameters (list[str]): List of parameters to consider (used for validation).
        constant_concentrations (dict[str, float]): Concentrations to assign to each location.

    Returns
    -------
        tuple:
            dict_choosen_method (dict[str, pd.DataFrame]): Binary DataFrames indicating
                available measurement methods for each location.
            dict_delwaq_input (dict[str, pd.DataFrame]): Delwaq-ready DataFrames for each location.
    """
    dict_choosen_method = {}
    dict_delwaq_input = {}

    for loc in locations:
        df_loc = combined_df[combined_df["Meetobject.code"] == loc]
        df_pivot = df_loc.pivot_table(
            index=["Begindatum", "Begintijd"],
            columns="Parameter.code",
            values="Numeriekewaarde",
        ).reset_index()

        df_pivot["NO3_0"] = df_pivot.get("NO3", -999)
        df_pivot["NO3_1"] = df_pivot.get("sNO3NO2", -999)
        df_pivot["NO3_2"] = df_pivot.get("NOx", -999)
        df_pivot["NO3_3"] = (NO3_Ntot_fractie * df_pivot["Ntot"]) if "Ntot" in df_pivot else -999

        df_pivot["NH4_0"] = df_pivot.get("NH4", -999)
        df_pivot["NH4_1"] = (NH4_Nkj_fractie * df_pivot["NKj"]) if "NKj" in df_pivot else -999
        df_pivot["NH4_2"] = (NH4_Ntot_fractie * df_pivot["Ntot"]) if "Ntot" in df_pivot else -999

        df_pivot["PON1_0"] = (
            (df_pivot["NKj"] - df_pivot["NH4"]) if all(col in df_pivot for col in ["NKj", "NH4"]) else -999
        )
        df_pivot["PON1_1"] = (PON1_Nkj_fractie * df_pivot["NKj"]) if "NKj" in df_pivot else -999
        df_pivot["PON1_2"] = (PON1_Ntot_fractie * df_pivot["Ntot"]) if "Ntot" in df_pivot else -999

        # Include only if we decide to include Ntot after all
        # df_pivot['Ntot_0'] = df_pivot['Ntot'] if 'Ntot' in df_pivot else -999
        # Now this part works only if NO3 is directly measured, do we want to include computed N03 values as well?
        # df_pivot['Ntot_1'] = (df_pivot['NO3'] + df_pivot['NH4'] + df_pivot['PON1']) if all(col in df_pivot for col in ['NO3', 'NH4', 'PON1']) else -999

        df_pivot["PO4_0"] = df_pivot.get("PO4", -999)
        df_pivot["PO4_1"] = (PO4_Ptot_fractie * df_pivot["Ptot"]) if all(col in df_pivot for col in ["Ptot"]) else -999

        df_pivot["AAP_0"] = (
            AAP_notPO4_fractie * (df_pivot["Ptot"] - df_pivot["PO4"])
            if all(col in df_pivot for col in ["Ptot", "PO4"])
            else -999
        )

        df_pivot["AAP_1"] = (AAP_Ptot_fractie * df_pivot["Ptot"]) if all(col in df_pivot for col in ["Ptot"]) else -999

        df_pivot["POP1_0"] = (
            POP1_notPO4_fractie * (df_pivot["Ptot"] - df_pivot["PO4"])
            if all(col in df_pivot for col in ["Ptot", "PO4"])
            else -999
        )

        df_pivot["POP1_1"] = (
            (POP1_Ptot_fractie * df_pivot["Ptot"]) if all(col in df_pivot for col in ["Ptot"]) else -999
        )

        # Include only if we decide to include Ptpt after all
        # TO DO: ONLY DO THIS IF AAP AND POP1 ARE NOT -999
        # df_pivot['Ptot_0'] = df_pivot['Ptot'] if 'Ptot' in df_pivot else -999
        # df_pivot['Ptot_1'] = (df_pivot['PO4'] + df_pivot['AAP'] + df_pivot['POP1']) if all(col in df_pivot for col in ['PO4', 'AAP', 'POP1']) else -999

        df_pivot_binary = df_pivot.copy()
        df_pivot_binary = df_pivot_binary.map(lambda x: 0 if x == -999 else 1)
        dict_choosen_method[loc] = df_pivot_binary

        # Kies de methode waarbij we data hebben
        df_delwaq_input = df_pivot[["Begindatum", "Begintijd"]].copy()
        df_delwaq_input["NO3"] = np.where(
            df_pivot["NO3_0"] != -999,
            df_pivot["NO3_0"],
            np.where(
                df_pivot["NO3_1"] != -999,
                df_pivot["NO3_1"],
                np.where(
                    df_pivot["NO3_2"] != -999,
                    df_pivot["NO3_2"],
                    np.where(df_pivot["NO3_3"] != -999, df_pivot["NO3_3"], -999),
                ),
            ),
        )

        df_delwaq_input["NH4"] = np.where(
            df_pivot["NH4_0"] != -999,
            df_pivot["NH4_0"],
            np.where(
                df_pivot["NH4_1"] != -999,
                df_pivot["NH4_1"],
                np.where(df_pivot["NH4_2"] != -999, df_pivot["NH4_2"], -999),
            ),
        )

        df_delwaq_input["PON1"] = np.where(
            df_pivot["PON1_0"] != -999,
            df_pivot["PON1_0"],
            np.where(
                df_pivot["PON1_1"] != -999,
                df_pivot["PON1_1"],
                np.where(df_pivot["PON1_2"] != -999, df_pivot["PON1_2"], -999),
            ),
        )

        df_delwaq_input["PO4"] = np.where(
            df_pivot["PO4_0"] != -999,
            df_pivot["PO4_0"],
            np.where(df_pivot["PO4_1"] != -999, df_pivot["PO4_1"], -999),
        )

        df_delwaq_input["AAP"] = np.where(
            df_pivot["AAP_0"] != -999,
            df_pivot["AAP_0"],
            np.where(df_pivot["AAP_1"] != -999, df_pivot["AAP_1"], -999),
        )

        df_delwaq_input["POP1"] = np.where(
            df_pivot["POP1_0"] != -999,
            df_pivot["POP1_0"],
            np.where(df_pivot["POP1_1"] != -999, df_pivot["POP1_1"], -999),
        )

        # Only include if we decided to include Ntot and Ptot and CHLFa
        # df_delwaq_input['Ntot'] = np.where(df_pivot['Ntot_0'] != -999, df_pivot['Ntot_0'],
        # np.where(df_pivot['Ntot_1'] != -999, df_pivot['Ntot_1'], -999))
        # df_delwaq_input['Ptot'] = np.where(df_pivot['Ptot_0'] != -999, df_pivot['Ptot_0'],
        #                         np.where(df_pivot['Ptot_1'] != -999, df_pivot['Ptot_1'], -999))
        # df_delwaq_input['CHLFa'] = df_pivot['CHLFa'] if 'CHLFa' in df_pivot else -999

        for substance, concentration in constant_concentrations.items():
            df_delwaq_input[substance] = concentration

        dict_delwaq_input[loc] = df_delwaq_input
    return dict_choosen_method, dict_delwaq_input


# Converteer de IM-data voor buitenlandse aanvoeren
dict_choosen_method_IM, dict_delwaq_input_IM_v0 = process_measurement_data(
    df_IM_metingen, locations_IM, parameters_IM, CONSTANT_CONCENTRATIONS_IM
)

# Converteer de Z-info data voor RWZIs
dict_choosen_method_Zinfo, dict_delwaq_input_Zinfo_v0 = process_measurement_data(
    df_Zinfo, locations_zinfo, parameters_Zinfo, CONSTANT_CONCENTRATIONS_ZINFO
)

# Log the parameters
parameter_delwaq_input_IM = next(iter(dict_delwaq_input_IM_v0.values())).columns[2:]
parameter_delwaq_input_Zinfo = next(iter(dict_delwaq_input_Zinfo_v0.values())).columns[2:]

logger.info(
    f"Delwaq input parameters uit IM-metingen (buitenlandse aanvoeren): \n {list(parameter_delwaq_input_IM[:])} \n voor {len(dict_delwaq_input_IM_v0.keys())} locaties"
)
logger.info(
    f"Delwaq input parameters uit Z-Info (rwzis): \n {list(parameter_delwaq_input_Zinfo[:])} \n voor {len(dict_delwaq_input_Zinfo_v0.keys())} locaties"
)


# %%
def interpolate_dict(dict_delwaq_input: dict) -> dict:
    """
    Reindexes each DataFrame in the dictionary to daily timesteps and

    linearly interpolates between measurements.
    Keeps the original Begindatum and Begintijd columns.

    Args:
        dict_delwaq_input: Dictionary mapping location codes to wide-format DataFrames.

    Returns
    -------
        Dictionary with same keys and same column structure but daily interpolated DataFrames.
    """
    dict_delwaq_input_interpolated = {}

    for loc, df in dict_delwaq_input.items():
        df = df.copy()

        # Temporarily create datetime index for interpolation
        df["time"] = pd.to_datetime(df["Begindatum"].astype(str) + " " + df["Begintijd"].astype(str))
        df = df.set_index("time").drop(columns=["Begindatum", "Begintijd"])

        # Reindex to daily timesteps and linearly interpolate
        daily_index = pd.date_range(start=df.index.min(), end=df.index.max(), freq="D")
        df = (
            df.reindex(df.index.union(daily_index))
            .replace(-999, np.nan)
            .interpolate(method="time")
            .fillna(df.replace(-999, np.nan).mean())  # fill boundaries with column mean
            .reindex(df.index)
            .fillna(-999)  # TODO: check if -999 is the correct nan value
        )

        # Restore original Begindatum and Begintijd columns
        df["Begindatum"] = df.index.date
        df["Begintijd"] = df.index.strftime("%H:%M:%S")
        df = df.reset_index(drop=True)[["Begindatum", "Begintijd", *df.columns[:-2]]]

        dict_delwaq_input_interpolated[loc] = df

    return dict_delwaq_input_interpolated


# Interpoleer beide datasets
# dict_delwaq_input_IM_interpolated = interpolate_dict(dict_delwaq_input_IM_v0)
# dict_delwaq_input_Zinfo_interpolated = interpolate_dict(dict_delwaq_input_Zinfo_v0)

# %% chose for interpolated or non interpolated dataset
if interpolate_data:
    dict_delwaq_input_IM = interpolate_dict(dict_delwaq_input_IM_v0)
    # TODO: do we want to extrapolate the RWZI data as well, or do we assume that when data is missing, there was no RWZI in place?
    dict_delwaq_input_Zinfo = interpolate_dict(dict_delwaq_input_Zinfo_v0)
else:
    dict_delwaq_input_IM = dict_delwaq_input_IM_v0
    dict_delwaq_input_Zinfo = dict_delwaq_input_Zinfo_v0

# %% Sla de geinterpoleerde dataset op voor check in het model
IM_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
ZINFO_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
IM_INTERIM_DIR.mkdir(parents=True, exist_ok=True)
ZINFO_INTERIM_DIR.mkdir(parents=True, exist_ok=True)

with pd.ExcelWriter(IM_INTERIM_DIR / "delwaq_input_IM.xlsx") as writer:
    for name, df in dict_delwaq_input_IM.items():
        df.to_excel(writer, sheet_name=name, index=False)

with pd.ExcelWriter(ZINFO_INTERIM_DIR / "delwaq_input_Zinfo.xlsx") as writer:
    for name, df in dict_delwaq_input_Zinfo.items():
        df.to_excel(writer, sheet_name=name, index=False)

# %% Convert dataset from wide to long format Buitenlanse Aanvoer
loc_to_node = dict(
    zip(
        grenspunt_meetobject_df["Meetobject.code"],
        grenspunt_meetobject_df["node_id"],
        strict=True,
    )
)

# Combine all dataframes, adding 'meta_Name' column for waterboard code (to quickly check them later)
combined_df = pd.concat([df.assign(meta_Name=name) for name, df in dict_delwaq_input_IM.items()], ignore_index=True)

# Combine Begindatum and Begintijd into a single datetime column
combined_df["time"] = pd.to_datetime(combined_df["Begindatum"].astype(str) + " " + combined_df["Begintijd"].astype(str))

combined_df = combined_df.drop(columns=["Begindatum", "Begintijd"])

# Wide to long format
df_long_delwaq_input_IM = combined_df.melt(
    id_vars=["time", "meta_Name"],
    value_vars=parameter_delwaq_input_IM,
    var_name="substance",
    value_name="concentration",
)

# Add node_id column by mapping meta_Name (waterboard code) to node_id
df_long_delwaq_input_IM["node_id"] = df_long_delwaq_input_IM["meta_Name"].map(loc_to_node).astype("Int32")

# Set column order and types
df_long_delwaq_input_IM = df_long_delwaq_input_IM[["node_id", "time", "substance", "concentration"]].astype(
    {"substance": "string", "concentration": "Float64"}
)

# %% Long Dataframe RWZI data
loc_to_node_zinfo = dict(
    zip(
        df_rwzi_mapping_table["meta_rwzi_codeist"],
        df_rwzi_mapping_table["node_id"],
        strict=True,
    )
)

# Combine all dataframes, adding 'meta_Name' column for waterboard code
combined_df = pd.concat([df.assign(meta_Name=name) for name, df in dict_delwaq_input_Zinfo.items()], ignore_index=True)

# Combine Begindatum and Begintijd into a single datetime column
combined_df["time"] = pd.to_datetime(combined_df["Begindatum"].astype(str) + " " + combined_df["Begintijd"].astype(str))
combined_df = combined_df.drop(columns=["Begindatum", "Begintijd"])

# Wide to long format
df_long_delwaq_input_Zinfo = combined_df.melt(
    id_vars=["time", "meta_Name"],
    value_vars=parameter_delwaq_input_Zinfo,
    var_name="substance",
    value_name="concentration",
)

# Add node_id column by mapping meta_Name (waterboard code) to node_id
df_long_delwaq_input_Zinfo["node_id"] = df_long_delwaq_input_Zinfo["meta_Name"].map(loc_to_node_zinfo).astype("Int32")

# Set column order and types
df_long_delwaq_input_Zinfo = df_long_delwaq_input_Zinfo[["node_id", "time", "substance", "concentration"]].astype(
    {"substance": "string", "concentration": "Float64"}
)

# %% write parquet files
df_long_delwaq_input_IM.to_parquet(IM_OUTPUT_DIR / "IM_boundaries_mg_L_df.parquet")

df_long_delwaq_input_Zinfo.to_parquet(ZINFO_OUTPUT_DIR / "Zinfo_boundaries_mg_L_df.parquet")
# %% Keuze voor parameter methode IM metingen
# The rest of the code consists of analyzing how often certain methods are chosen to determine a parameter.


if make_plots:
    plot_colors = ["#83C5BE", "#3A86FF", "#006D77", "#6D9A3D", "#BC6C25", "#E29578"]
    parameters = {
        "NO3": (
            ["NO3_0", "NO3_1", "NO3_2", "NO3_3"],
            ["NO3", "sNO3NO2", "NOx", f"{NO3_Ntot_fractie}*Ntot", "-999"],
        ),
        "NH4": (
            ["NH4_0", "NH4_1", "NH4_2"],
            ["NH4", f"{NH4_Nkj_fractie}*NKj", f"{NH4_Ntot_fractie}*Ntot", "-999"],
        ),
        "PON1": (
            ["PON1_0", "PON1_1", "PON1_2"],
            ["NKj-NH4", f"{PON1_Nkj_fractie}*NKj", f"{PON1_Ntot_fractie}*Ntot", "-999"],
        ),
        "PO4": (["PO4_0", "PO4_1"], ["PO4", f"{PO4_Ptot_fractie}*Ptot", "-999"]),
        "AAP": (
            ["AAP_0", "AAP_1"],
            [f"{AAP_notPO4_fractie}*(Ptot-PO4)", f"{AAP_Ptot_fractie}*Ptot", "-999"],
        ),
        "POP1": (
            ["POP1_0", "POP1_1"],
            [f"{POP1_notPO4_fractie}*(Ptot-PO4)", f"{POP1_Ptot_fractie}*Ptot", "-999"],
        ),
    }

    for group, parameter_keys in zip(
        ["N Parameters", "P Parameters"], [["NO3", "NH4", "PON1"], ["PO4", "AAP", "POP1"]], strict=True
    ):
        fig, axes = plt.subplots(len(parameter_keys), 1, figsize=(20, 10), dpi=1000)
        print()
        for parameter_key, ax in zip(parameter_keys, axes, strict=True):
            parsset, parslab = parameters[parameter_key]
            locations = dict_choosen_method_IM.keys()
            location_percentages = {loc: dict.fromkeys([*parsset, "-999"], 0) for loc in locations}

            # Calculate percentages for each parameter and location
            for loc in locations:
                df_loc = dict_choosen_method_IM[loc][parsset]
                total_timesteps = len(df_loc)

                for timestep in df_loc.index:
                    chosen = "-999"  # Default to -999 if none are chosen
                    for par in parsset:
                        if df_loc.loc[timestep, par] == 1:
                            chosen = par
                            break
                    location_percentages[loc][chosen] += 1

                for par in [*parsset, "-999"]:
                    location_percentages[loc][par] = (location_percentages[loc][par] / total_timesteps) * 100

            # Bar chart
            parameters_with_fallback = [*parsset, "-999"]
            bar_width = 0.5
            locations_list = list(locations)
            bottom = np.zeros(len(locations_list))

            for i, par in enumerate(parameters_with_fallback):
                c = plot_colors[i]
                if par == "-999":
                    c = "#E29578"
                heights = [location_percentages[loc][par] for loc in locations_list]
                ax.bar(
                    locations_list,
                    heights,
                    bottom=bottom,
                    label=parslab[i],
                    width=bar_width,
                    color=c,
                )
                bottom += heights

            ax.set_title(f"{parameter_key}")
            ax.set_ylabel("Percentage")
            ax.legend(title="Parameters", bbox_to_anchor=(1.05, 1), loc="upper left")

        for i in range(len(parameter_keys) - 1):
            axes[i].set_xticks([])
            axes[i].set_xlabel("")

        axes[-1].set_xlabel("Meetlocatie")
        plt.xticks(rotation=90)
        plt.tight_layout()
        plt.suptitle(group, fontsize=16, y=1.02)

        file_name = f"{'_'.join(parameter_keys)}_percentage_plot.png"  # Specify a file name
        plt.suptitle(
            f"Procentuele verdeling van gebruikte methodes per locatie voor de bepaling van {', '.join(parameter_keys[:-1]) + ' en ' + parameter_keys[-1]} binnen de IM-Metingen",
            fontsize=16,
            y=1.02,
        )

        file_name = "gecombineerde_plot_percentages.png"
        IM_FIGURES_DIR.mkdir(parents=True, exist_ok=True)
        file_path = IM_FIGURES_DIR / file_name

        plt.savefig(file_path, dpi=500, bbox_inches="tight")
        plt.show()


# %%
if make_plots:

    def split_into_chunks(data, num_chunks):
        """Split data (list) into `num_chunks`, with the first chunks potentially having one more item."""
        n = len(data)
        q, r = divmod(n, num_chunks)  # q = quotient, r = remainder
        sizes = [q + (1 if i < r else 0) for i in range(num_chunks)]  # Distribute remainder to the first chunks
        chunks = []
        start = 0
        for size in sizes:
            chunks.append(data[start : start + size])
            start += size
        return chunks

    # Example for 4 subplots:
    for _group, parameter_keys in zip(
        ["N Parameters", "P Parameters"], [["NO3", "NH4", "PON1"], ["PO4", "AAP", "POP1"]], strict=True
    ):
        for parameter_key in parameter_keys:
            parsset, parslab = parameters[parameter_key]
            locations = list(dict_choosen_method_Zinfo.keys())  # Convert to a list to allow slicing
            location_chunks = split_into_chunks(locations, 4)  # Divide locations into 4 chunks
            num_subplots = len(location_chunks)

            fig, axes = plt.subplots(num_subplots, 1, figsize=(20, 12), dpi=1000)
            if num_subplots == 1:
                axes = [axes]  # Ensure axes is always a list for consistent iteration

            for idx, (loc_chunk, ax) in enumerate(zip(location_chunks, axes, strict=True)):
                location_percentages = {loc: dict.fromkeys([*parsset, "-999"], 0) for loc in loc_chunk}

                # Calculate percentages for each parameter and location
                for loc in loc_chunk:
                    df_loc = dict_choosen_method_Zinfo[loc][parsset]
                    total_timesteps = len(df_loc)

                    for timestep in df_loc.index:
                        chosen = "-999"  # Default to -999 if none are chosen
                        for par in parsset:
                            if df_loc.loc[timestep, par] == 1:
                                chosen = par
                                break
                        location_percentages[loc][chosen] += 1

                    for par in [*parsset, "-999"]:
                        location_percentages[loc][par] = (location_percentages[loc][par] / total_timesteps) * 100

                # Bar chart
                parameters_with_fallback = [*parsset, "-999"]
                bar_width = 0.5
                locations_list = loc_chunk
                bottom = np.zeros(len(locations_list))

                for i, par in enumerate(parameters_with_fallback):
                    c = plot_colors[i]
                    if par == "-999":
                        c = "#E29578"
                    heights = [location_percentages[loc][par] for loc in locations_list]
                    ax.bar(
                        locations_list,
                        heights,
                        bottom=bottom,
                        label=parslab[i],
                        width=bar_width,
                        color=c,
                    )
                    bottom += heights

                # Add labels and x-tick rotation
                ax.set_ylabel("Percentage")
                ax.set_xticks(range(len(locations_list)))
                ax.set_xticklabels(locations_list, rotation=90)
                if idx == num_subplots - 1:
                    ax.set_xlabel("Meetlocatie")  # Only add x-label for the last subplot

            # Add legend only next to the first subplot
            axes[0].legend(title="Parameters", bbox_to_anchor=(1.05, 1), loc="upper left")

            plt.tight_layout()
            # file_name = f"{parameter_key}_percentage_plot.png"  # Specify a file name

            plt.suptitle(
                f"Procentuele verdeling van gebruikte methodes per locatie voor de bepaling van {parameter_key} binnen de Zinfo-metingen",
                fontsize=16,
                y=1.02,
            )  # Add parameter key as a group title
            file_name = f"procentuele_verdeling_gebruikte_methode_{parameter_key}.png"
            ZINFO_FIGURES_DIR.mkdir(parents=True, exist_ok=True)
            file_path = ZINFO_FIGURES_DIR / file_name

            plt.savefig(file_path, dpi=500, bbox_inches="tight")
            plt.show()


# %% Plot a summery of the plots above
if make_plots:
    first_methods = {key: values[0][0] for key, values in parameters.items()}

    # Function to calculate percentages for the first method across parameters
    def calculate_percentages(dataset, parameters, first_methods):
        location_percentages = {}
        for parameter_key, first_method in first_methods.items():
            locations = dataset.keys()
            percentage_first_method = []

            for loc in locations:
                df_loc = dataset[loc][parameters[parameter_key][0]]
                total_timesteps = len(df_loc)

                # Count timesteps where the first method is chosen
                first_method_count = (df_loc[first_method] == 1).sum()
                percentage_first_method.append((first_method_count / total_timesteps) * 100)

            # Average percentage across locations for the parameter
            location_percentages[parameter_key] = np.mean(percentage_first_method)
        return location_percentages

    # Calculate percentages for IM dataset
    location_percentages_IM = calculate_percentages(dict_choosen_method_IM, parameters, first_methods)

    # Prepare data for IM plotting
    parameters_list_IM = list(location_percentages_IM.keys())
    percentages_IM = list(location_percentages_IM.values())

    # Calculate percentages for Zinfo dataset
    location_percentages_Zinfo = calculate_percentages(dict_choosen_method_Zinfo, parameters, first_methods)

    # Prepare data for Zinfo plotting
    parameters_list_Zinfo = list(location_percentages_Zinfo.keys())
    percentages_Zinfo = list(location_percentages_Zinfo.values())

    # Create subplots with 2 rows and 1 column (stacked vertically)
    fig, (ax1, ax2) = plt.subplots(nrows=2, ncols=1, figsize=(12, 9), dpi=300)

    # Plotting for IM dataset on the first subplot (ax1)
    bar_colors_IM = plot_colors[: len(parameters_list_IM)]
    bars_IM = ax1.bar(parameters_list_IM, percentages_IM, color=bar_colors_IM, width=0.6)
    ax1.set_xlabel("Parameters")
    ax1.set_ylabel("Percentage")
    ax1.set_title(
        "Percentage van de locaties waar altijd de eerste methode wordt gebruikt om de parameter te bepalen (IM-metingen)"
    )

    ax1.set_xticklabels(parameters_list_IM, rotation=45, ha="right")

    # Annotating percentages on top of the bars for IM
    for bar in bars_IM:
        height = bar.get_height()
        if height == 0:
            # When the bar height is 0, put the text above the bar
            ax1.text(
                bar.get_x() + bar.get_width() / 2,
                height + 1,
                f"{height:.1f}%",
                ha="center",
                va="bottom",
                fontsize=10,
                color="black",
                fontweight="bold",
            )
        else:
            # When the bar height is greater than 0, place the text inside the bar
            ax1.text(
                bar.get_x() + bar.get_width() / 2,
                height / 2,
                f"{height:.1f}%",
                ha="center",
                va="center",
                fontsize=10,
                color="black",
                fontweight="bold",
            )

    # Plotting for Zinfo dataset on the second subplot (ax2)
    bar_colors_Zinfo = plot_colors[: len(parameters_list_Zinfo)]
    bars_Zinfo = ax2.bar(parameters_list_Zinfo, percentages_Zinfo, color=bar_colors_Zinfo, width=0.6)
    ax2.set_xlabel("Parameters")
    ax2.set_ylabel("Percentage")
    ax2.set_title(
        "Percentage van de locaties waar altijd de eerste methode wordt gebruikt om de parameter te bepalen (Z-info)"
    )
    ax2.set_xticklabels(parameters_list_Zinfo, rotation=45, ha="right")

    # Annotating percentages on top of the bars for Zinfo
    for bar in bars_Zinfo:
        height = bar.get_height()
        if height == 0:
            # When the bar height is 0, put the text above the bar
            ax2.text(
                bar.get_x() + bar.get_width() / 2,
                height + 1,
                f"{height:.1f}%",
                ha="center",
                va="bottom",
                fontsize=10,
                color="black",
                fontweight="bold",
            )
        else:
            # When the bar height is greater than 0, place the text inside the bar
            ax2.text(
                bar.get_x() + bar.get_width() / 2,
                height / 2,
                f"{height:.1f}%",
                ha="center",
                va="center",
                fontsize=10,
                color="black",
                fontweight="bold",
            )

    # Adjust layout to make sure labels and titles fit
    plt.tight_layout()
    file_name = "percentage_locaties_eerste_methode.png"
    IM_FIGURES_DIR.mkdir(parents=True, exist_ok=True)
    file_path = IM_FIGURES_DIR / file_name

    plt.savefig(file_path, dpi=500, bbox_inches="tight")
    plt.show()

# %%
