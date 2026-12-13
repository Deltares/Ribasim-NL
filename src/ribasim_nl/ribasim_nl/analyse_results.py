# %%
"""Functions for comparing Ribasim model output against measurement series (koppeltabel workflow).

Overview
--------
The module is split into two main blocks:

**Block 1 — Standard validation (CompareOutputMeasurements)**
  Reads a koppeltabel (Excel) that maps measurement series to Ribasim link IDs, loads
  model output and measurement CSVs, and produces per-water-authority GeoPackages, PNG
  figures, decade time series Excel files, and a statistics/assessment Excel file.

  Key public functions:
    ReadOutputFile              Read Ribasim .arrow or .nc output; resample to daily.
    LaadKoppeltabel             Load and parse the koppeltabel Excel (link_id, geometry).
    LaadSpecifiekeBewerking     Load the specific-operations table.
    LoadMeasurements            Load aanvoer/afvoer daily measurement CSVs.
    ApplySpecificOperation      Apply sum / negate / formula to model output for a link.
    ConvertToDecade             Aggregate daily data to decade (10-day) averages.
    AddCumulative               Add cumulative columns to a combined daily/decade DataFrame.
    GetStatisticsComparison     NSE, RMSE, MAE, RelBias, KGE, P10/P25/P75/P90.
    GetStatisticsPerPeriod      Statistics per year + total period.
    BeoordeelCriteria           Assessment per criterion ('Goed'/'Onvoldoende'/'n.v.t.');
                                supports abs_drempel_min_dynamica gate so the absolute
                                deviation floor only activates when NSE or KGE is
                                sufficiently high (prevents flat-zero series from passing).
    PlotAndSave                 Time series + cumulative + statistics panel figure.
    PlotAndSaveFractie          Stacked LHM fraction figure combined with discharge.
    SaveTimeseries              Write daily + decade time series to Excel (two sheets).
    ExportToExcel               Write per-water-authority statistics sheet to Excel.
    BerekenModelEindbeoordeling Read Validatie_criteria.xlsx and compute final model score;
                                groups where ALL criteria are 'n.v.t.' are excluded from
                                the denominator; min_groepen_fractie (default 0.5) controls
                                what fraction of evaluable groups must be 'Goed'.
    ExtraInfoToevoegenAllData   Add P95/P05 discharge-magnitude classification to GeoPackages.
    CompareOutputMeasurements   Main entry point for the standard validation workflow;
                                accepts abs_drempel_min_dynamica, criteria_groepen, and
                                min_groepen_fractie; writes Voldoet_dag / Voldoet_dec
                                pass/fail columns to the output GeoPackages.

  Key private helpers:
    _sanitize_filename          Strip/replace characters invalid in filenames.
    _resample_to_daily          Auto-resample sub-daily output to daily averages.
    _safe_eval_formula          AST-safe evaluation of arithmetic formula strings.
    _KleurBeoordelingen         Colour assessment columns in an openpyxl worksheet.
    _build_model_graph          Build upstream/downstream lookup dicts for a model once.
    _find_basin_for_link        Traverse model graph to find the Basin for a link.

**Block 2 — LHM 4.1 comparison (AnalyseLHM41Vergelijking)**
  Loads a GeoPackage coupling layer, groups measurement series by LHM 4.1 CSV, sums
  Ribasim and measurement series per group, and compares both against LHM 4.1 on
  decade resolution. Produces comparison figures, a statistics Excel, and a GeoPackage.

  Key public function:
    AnalyseLHM41Vergelijking    Main entry point for the LHM 4.1 comparison workflow.

  Key private helpers (prefix _lhm41_):
    _lhm41_laad_decade_tijdreeks   Load decade Excel written by SaveTimeseries.
    _lhm41_laad_csv                Load an LHM 4.1 CSV with optional sign correction.
    _lhm41_bereken_p95_klasse      Classify a single series by P05/P95 magnitude.
    _lhm41_bereken_p95_klasse_som  Classify a group (summed series) by P05/P95 magnitude.
    _lhm41_cum_afwijking_jaarlijks Cumulative deviation per year (full year + summer).
    _lhm41_bereken_statistieken    Full statistics set including NSE/cumulative metrics.
    _lhm41_toets_locaties          Evaluate statistics against criteria per category/class.
    _lhm41_stats_regels            Build text lines for the statistics panel in a figure.
    _lhm41_plot_vergelijking       Decade + cumulative comparison figure (3 series).
    _lhm41_kleur_toetsing          Colour the 'Beoordeling' column in an openpyxl sheet.

Data flow (Block 1)
-------------------
koppeltabel.xlsx + Specifiek_bewerking.xlsx
    → LaadKoppeltabel / LaadSpecifiekeBewerking
    → CompareOutputMeasurements
        ├─ ReadOutputFile          (model .arrow / .nc)
        ├─ LoadMeasurements        (measurement CSVs)
        ├─ ApplySpecificOperation  (per link)
        ├─ ConvertToDecade + AddCumulative
        ├─ GetStatisticsPerPeriod → BeoordeelCriteria
        ├─ PlotAndSave (+ PlotAndSaveFractie)
        ├─ SaveTimeseries
        └─ ExportToExcel → Validatie_criteria.xlsx
                         → Validatie_resultaten[_dec].gpkg
"""

# %%
import ast
import operator
from collections import defaultdict
from pathlib import Path
from typing import Any, cast

import geopandas as gpd
import matplotlib.patches as mpatches
import matplotlib.patheffects as pe
import matplotlib.pyplot as plt
import numpy as np
import openpyxl
import pandas as pd
import tqdm
import xarray as xr
from openpyxl.styles import PatternFill
from shapely import wkt
from shapely.affinity import translate as shapely_translate

from ribasim_nl import CloudStorage
from ribasim_nl.aquo import waterbeheercode
from ribasim_nl.assign_lhm_fractions import get_lhm_fractions
from ribasim_nl.html_viewer import CreateHTMLViewer
from ribasim_nl.model import Model


def _sanitize_filename(name: str) -> str:
    r"""Remove or replace characters that are invalid in filenames on Windows/Linux.

    Spaces become underscores; all other invalid characters (/ \\ : * ? " < > | ( ) , )
    are stripped.
    """
    name = name.replace(" ", "_").replace("/", "_")
    invalid = r'\:*?"<>|()'
    for ch in invalid:
        name = name.replace(ch, "")
    # Verwijder komma's en eventuele opeenvolgende underscores die achterblijven
    name = name.replace(",", "")
    while "__" in name:
        name = name.replace("__", "_")
    return name.strip("_")


def _parse_to_local(int_val: int, prefix_code: int) -> int:
    """The function `parse_to_local` removes a specified prefix code from an integer value."""
    str_val = str(int_val)
    if not str_val.startswith(f"{prefix_code}"):
        return int_val

    return int(str_val[len(str(prefix_code)) :])


def ParseList(val: str, prefix_code: int | None) -> list[int] | int:
    """The function `ParseList` checks if a given string represents a list and returns the list or the original value accordingly.

    Parameters
    ----------
    val: str
        The `ParseList` function takes a single parameter `val`, which is expected to be a string. The
    function checks if the string starts and ends with square brackets `[ ]`, indicating a list-like
    structure. If the string meets these conditions, it attempts to parse the string using
    `ast.literal_eval
    prefix_code : int | None
        The `prefix_code`, AQUO prefix. If specified it is to be removed from the integer values in the list.

    Returns
    -------
        The `ParseList` function is designed to parse a string representation of a list. If the input `val`
    is a string that starts with '[' and ends with ']', it attempts to evaluate the string using
    `ast.literal_eval` to convert it into a Python list. If the evaluation is successful and the result
    is a list, it returns the first element of the list if the list has only one element in it.

    """
    parsed = ast.literal_eval(val)

    if prefix_code is not None:
        parsed = [_parse_to_local(v, prefix_code) for v in parsed]

    # val = first item in list
    if len(parsed) == 1:
        return parsed[0]
    else:
        return parsed


def ReadOutputFile(
    model_folder,
    filetype,
    output_is_feather: bool = True,
    output_is_nc: bool = False,
    resample_to_daily: bool = True,
) -> pd.DataFrame:
    """Read a Ribasim output file and return a DataFrame with daily averages.

    Parameters
    ----------
    model_folder
        Root directory of the Ribasim model; output files are read from ``{model_folder}/results/``.
    filetype
        Output file type. Supported values: ``'basin'``, ``'flow'``, ``'control'``,
        ``'solver_stats'``, ``'basin_state'``, ``'concentration'``.
    output_is_feather
        Read the file as Arrow/Feather (``.arrow``). Default ``True``.
    output_is_nc
        Read the file as NetCDF (``.nc``). Default ``False``.
    resample_to_daily
        When ``True`` (default) the time step is detected automatically and sub-daily
        data is resampled to daily averages. Set to ``False`` when data is already at
        daily resolution to skip the resampling step.

    Returns
    -------
    pd.DataFrame
        DataFrame with columns ``time``, ``link_id`` (or similar) and values,
        always at daily resolution when ``resample_to_daily=True``.
    """
    possible_filetypes = ["basin", "flow", "control", "solver_stats", "basin_state", "concentration"]
    if filetype.lower() not in possible_filetypes:
        raise ValueError(f"{filetype} not available. Choose one of the following: {possible_filetypes}")

    if filetype.lower() == "concentration" and output_is_feather:
        raise ValueError("'concentration' is alleen beschikbaar als NetCDF. Gebruik output_is_nc=True.")

    if output_is_feather and output_is_nc:
        raise ValueError("Both output_is_feather and output_is_nc are True. Choose only one.")
    if not output_is_feather and not output_is_nc:
        raise ValueError("Both output_is_feather and output_is_nc are False. Choose one format.")

    results_folder = Path(model_folder, "results")

    if output_is_feather:
        data = pd.read_feather(Path(results_folder, filetype.lower() + ".arrow"))
    else:
        ds = xr.open_dataset(Path(results_folder, filetype.lower() + ".nc"))
        # to_dataframe() builds a full Cartesian MultiIndex (time x links) which fails
        # for large models (63k links x 1095 timesteps = 69M rows). Instead convert
        # only the highest-dimensional variable (flow_rate) to avoid the allocation.
        # from_node_id / to_node_id are 1-D and not used downstream.
        all_vars = list(ds.data_vars)
        if not all_vars:
            raise ValueError(f"Geen data-variabelen gevonden in {filetype.lower()}.nc")
        primary_dims = max((set(ds[v].dims) for v in all_vars), key=len)
        frames = [ds[var].to_series().rename(cast(str, var)) for var in all_vars if set(ds[var].dims) == primary_dims]
        data = pd.concat(frames, axis=1).reset_index()
        ds.close()

    # Optional: fix timing if needed
    # data['time'] = data['time'] - pd.DateOffset(years=12)

    if resample_to_daily:
        data = _resample_to_daily(data)

    return data


def _resample_to_daily(data: pd.DataFrame) -> pd.DataFrame:
    """Resample a long-format DataFrame to daily averages when the time step is sub-daily.

    Detects the median time step and returns the data unchanged when it is already at daily
    or coarser resolution. Works for any long-format output file: groups on all non-time/
    non-value columns and averages the numeric value columns per day.
    """
    if "time" not in data.columns:
        return data

    data["time"] = pd.to_datetime(data["time"])
    unique_times = data["time"].drop_duplicates().sort_values()
    if len(unique_times) < 2:
        return data

    median_step = cast(pd.Timedelta, (unique_times.diff().dropna()).median())
    one_day = pd.Timedelta(days=1)

    if median_step >= one_day:
        # Al dagelijks of grover — niets te doen
        return data

    print(f"  Tijdstap gedetecteerd: {median_step}. Resampling naar daggemiddelden.")

    # Bepaal welke kolommen groepeersleutels zijn (niet-numeriek of identifier) en welke waarden
    id_cols = [
        c for c in data.columns if c != "time" and (data[c].dtype == object or not pd.api.types.is_float_dtype(data[c]))
    ]
    val_cols = [c for c in data.columns if c != "time" and c not in id_cols]

    data = data.groupby([*id_cols, pd.Grouper(key="time", freq="D")])[val_cols].mean().reset_index()

    return data


def LaadKoppeltabel(loc_koppeltabel, apply_for_water_authority: str | list[str] | None = None) -> pd.DataFrame:
    """The function `LaadKoppeltabel` reads an Excel file, parses lists in the 'link_id' column, and converts the 'geometry' column to a geometry object.

    Parameters
    ----------
    loc_koppeltabel
        The `loc_koppeltabel` parameter in the `LaadKoppeltabel` function is expected to be a file location
    pointing to an Excel file that contains data for a koppeltabel (linking table).
    apply_for_water_authority
        Optional specification to filter the koppeltabel to one or more water authorities.
        Pass a single string or a list of strings. Defaults to None (all authorities).

    Returns
    -------
        The function returns the updated koppeltabel dataframe with the
    parsed columns 'link_id_parsed' and 'geometry_parsed'.

    """
    koppeltabel = pd.read_excel(loc_koppeltabel, engine="calamine")

    # filter for water authority if specified
    if apply_for_water_authority is not None:
        authorities = (
            [apply_for_water_authority] if isinstance(apply_for_water_authority, str) else apply_for_water_authority
        )
        koppeltabel = koppeltabel[koppeltabel["Waterschap"].isin(authorities)]
        koppeltabel["link_id_parsed"] = koppeltabel.apply(
            lambda row: ParseList(row["new_link_id"], waterbeheercode[row["Waterschap"]]),
            axis=1,
        )
    else:
        # Convert the lists in link_id to lists if possible
        koppeltabel["link_id_parsed"] = koppeltabel["new_link_id"].apply(ParseList, args=(None,))

    # Parse the geometry
    koppeltabel["geometry_parsed"] = koppeltabel["geometry"].apply(  # ty: ignore[no-matching-overload]
        lambda x: wkt.loads(x)
    )

    return koppeltabel


def LaadSpecifiekeBewerking(loc_specifics) -> pd.DataFrame:
    """
    The function `LaadSpecifiekeBewerking` reads specific modifications from an Excel file and returns it.

    Parameters
    ----------
    loc_specifics:
        The `loc_specifics` parameter in the `LaadSpecifiekeBewerking` function is
        expected to be a file location pointing to an Excel file that contains specific modifications.

    Returns
    -------
    The function `LaadSpecifiekeBewerking` is returning the data read from an Excel file
    located at the path specified by the `loc_specifics` parameter as a pd.DataFrame
    """
    specifics = pd.read_excel(loc_specifics, header=0, engine="calamine")

    return specifics


def get_unique(items):
    """Return unique elements in their original order of first occurrence.

    Unlike ``set()``, the insertion order is preserved. Elements are compared
    with ``==`` so the function also works for lists and numpy arrays.

    Parameters
    ----------
    items
        Iterable of comparable elements.

    Returns
    -------
    list
        List of unique elements in order of first occurrence.
    """
    seen = []
    for item in items:
        if not any(item == s for s in seen):
            seen.append(item)
    return seen


def _safe_eval_formula(formula: str, env: dict) -> pd.Series:
    """Evaluate a simple arithmetic formula string safely using AST.

    Only allows numeric constants, variables present in `env`, and +/-/* / operators.
    """
    _bin_ops = {
        ast.Add: operator.add,
        ast.Sub: operator.sub,
        ast.Mult: operator.mul,
        ast.Div: operator.truediv,
    }
    _unary_ops = {
        ast.USub: operator.neg,
    }

    def _eval(node):
        if isinstance(node, ast.Expression):
            return _eval(node.body)
        if isinstance(node, ast.Constant):
            if not isinstance(node.value, (int, float)):
                raise ValueError(f"Only numeric constants allowed: {node.value}")
            return node.value
        if isinstance(node, ast.Name):
            if node.id not in env:
                raise ValueError(f"Unknown variable: {node.id}")
            return env[node.id]
        if isinstance(node, ast.BinOp):
            op = _bin_ops.get(type(node.op))
            if op is None:
                raise ValueError(f"Unsupported operator: {type(node.op)}")
            return op(_eval(node.left), _eval(node.right))
        if isinstance(node, ast.UnaryOp):
            op = _unary_ops.get(type(node.op))
            if op is None:
                raise ValueError(f"Unsupported operator: {type(node.op)}")
            return op(_eval(node.operand))
        raise ValueError(f"Unsupported expression type: {type(node)}")

    return _eval(ast.parse(formula, mode="eval"))


def ApplySpecificOperation(data_by_link: dict[int, pd.DataFrame], link: list | int, spec_op: str):
    """
    The function `ApplySpecificOperation`  performs specific operations on the input data.

    Parameters
    ----------
    data_by_link : dict[int, pd.DataFrame]
        Pre-grouped model output keyed by link_id. Use ``{int(lid): df for lid, df in data.groupby("link_id")}``
        to build this once before the loop so each call is an O(1) dict lookup instead of an O(n) scan.
    link : list | int
        The `link` parameter in the function `ApplySpecificOperation` is used to specify the link or links
    for which the specific operation will be applied. It can be either an integer or a list of integers
    representing the link IDs. If it is an integer, it will be converted to a list containing
    spec_op : str
        The `spec_op` parameter in the `ApplySpecificOperation` function represents a specific operation
    that can be performed on the data based on the provided conditions. The function uses a `match`
    statement to determine the specific operation to be applied. The possible values for `spec_op` and
    their corresponding operations are 'optellen','optellen_en_negatief_maken','negatief_maken', np.nan, or a
    custom formula. A custom formula needs to refer to the specific links as link1, link2 etc.

    Returns
    -------
    A subset of the data with a special operation applied (if any)
    """
    # Make sure the link is a list
    if isinstance(link, int):
        link = [link]

    # There are four options for the specific operation
    match spec_op:
        case "optellen":
            # Tel de links bij elkaar op wanneer de specifieke bewerking hierom vraagt
            subset_links = pd.concat([data_by_link[lid] for lid in link])
            subset_output = cast(pd.DataFrame, subset_links.groupby("time", as_index=False)["flow_rate"].sum())

        case "negatief_maken":
            # Maak de meetreeks negatief
            subset_output = pd.concat([data_by_link[lid] for lid in link]).copy()
            subset_output["flow_rate"] = subset_output["flow_rate"] * -1

        case "optellen_en_negatief_maken":
            # Tel op en maak de reeks negatief
            subset_links = pd.concat([data_by_link[lid] for lid in link])
            subset_output = subset_links.groupby("time", as_index=False)["flow_rate"].sum().copy()
            subset_output["flow_rate"] = subset_output["flow_rate"] * -1

        case _ if pd.isna(spec_op):
            # Als er geen specifieke bewerking nodig is, selecteer de link
            subset_output = pd.concat([data_by_link[lid] for lid in link])

        case _:
            # Handel de specifieke formule af
            link_mapping = {f"link{i + 1}": ID for i, ID in enumerate(link)}
            subset_links = pd.concat([data_by_link[lid] for lid in link])
            subset_pivot = subset_links.pivot(index="time", columns="link_id", values="flow_rate")
            env = {placeholder: subset_pivot[link_id] for placeholder, link_id in link_mapping.items()}
            subset_pivot["result"] = _safe_eval_formula(spec_op, env)
            subset_output = subset_pivot["result"].reset_index().rename(columns={"result": "flow_rate"})

    return subset_output


def AddCumulative(data, decade=False):
    """
    Calculates cumulative flow rates and sums for model output and measurements, respectively, with an option to adjust for decadal data.

    Parameters
    ----------
    data
        The `data` parameter is a pd.DataFrame containing the measurement data (column 'sum') and model data (column 'flow_rate')
    decade, optional
        The `decade` parameter is a boolean parameter that determines whether the data should be treated as decadal data. If `decade` is set to `True`, the function will
    multiply the cumulative values by 10 to represent decadal data.

    Returns
    -------
        The function `AddCumulative` returns a new dataset with two additional columns: "flow_rate_cum" and
    "sum_cum". The "flow_rate_cum" column contains the cumulative sum of the "flow_rate" data multiplied
    by a multiplier (which is 86400 by default, or 864000 if the `decade` parameter is set to True). The
    "sum_cum" column contains the cumulative sum of the measurements in the column 'sum'

    """
    # If decadal data is given, multiply by 10 to get the cumulative graph
    multiplier_s_to_d = 86400
    if decade:
        multiplier_s_to_d *= 10

    # Get the cumulative data for both the model output and the measurements
    new_data = data.copy()

    # Get cumulative of model output in
    new_data["flow_rate_cum"] = np.cumsum(new_data["flow_rate"]) * multiplier_s_to_d

    # Get cumulative data of measurements by filling the gaps
    new_data["sum_cum"] = new_data["sum"].fillna(0).cumsum() * multiplier_s_to_d

    return new_data


def GetStatisticsComparison(combined_df: pd.DataFrame) -> dict:
    """Calculate NSE, RMSE, MAE, relative bias, KGE and percentiles (P10/P25/P75/P90).

    Computed from the combined model-output and measurement DataFrame.

    Parameters
    ----------
    combined_df
        DataFrame with columns 'flow_rate' (model) and 'sum' (measurement).
        Rows with NaN in 'sum' are excluded from the calculation.

    Returns
    -------
    dict
        Dictionary with all statistics.
    """
    stats: dict[str, float | int] = {}

    # Verwijder tijdstappen zonder meting
    valid = combined_df.dropna(subset=["sum"])
    targets = np.asarray(valid["sum"], dtype=float)
    model_output = np.asarray(valid["flow_rate"], dtype=float)

    if len(targets) == 0:
        return dict.fromkeys(
            [
                "n_obs",
                "NSE",
                "RMSE",
                "MAE",
                "RelBias",
                "mean_sim",
                "mean_obs",
                "KGE",
                "P10_obs",
                "P10_sim",
                "P10_reldev",
                "P25_obs",
                "P25_sim",
                "P25_reldev",
                "P75_obs",
                "P75_sim",
                "P75_reldev",
                "P90_obs",
                "P90_sim",
                "P90_reldev",
            ],
            np.nan,
        )

    # --- Aantal geldige observaties ---
    stats["n_obs"] = len(targets)

    # --- NSE ---
    denom = np.sum((targets - np.mean(targets)) ** 2)
    stats["NSE"] = float(1 - np.sum((targets - model_output) ** 2) / denom) if denom != 0 else -999.0

    # --- RMSE ---
    stats["RMSE"] = float(np.sqrt(np.mean((model_output - targets) ** 2)))

    # --- MAE ---
    stats["MAE"] = float(np.mean(np.abs(model_output - targets)))

    # --- Relatieve bias op het gemiddeld debiet [%] ---
    mean_obs = np.mean(targets)
    if mean_obs != 0:
        stats["RelBias"] = float((np.mean(model_output) - mean_obs) / mean_obs * 100)
    else:
        stats["RelBias"] = np.nan
    stats["mean_sim"] = float(np.mean(model_output))
    stats["mean_obs"] = float(mean_obs)

    # --- KGE (Kling-Gupta Efficiency) ---
    r = float(np.corrcoef(targets, model_output)[0, 1]) if np.std(targets) > 0 and np.std(model_output) > 0 else np.nan
    alpha = float(np.std(model_output) / np.std(targets)) if np.std(targets) != 0 else np.nan
    beta = float(np.mean(model_output) / mean_obs) if mean_obs != 0 else np.nan
    if any(np.isnan(v) for v in [r, alpha, beta]):
        stats["KGE"] = np.nan
    else:
        stats["KGE"] = float(1 - np.sqrt((r - 1) ** 2 + (alpha - 1) ** 2 + (beta - 1) ** 2))

    # --- Percentielen P10, P25, P75, P90 ---
    for p in [10, 25, 75, 90]:
        obs_p = float(np.nanpercentile(targets, p))
        sim_p = float(np.nanpercentile(model_output, p))
        stats[f"P{p}_obs"] = obs_p
        stats[f"P{p}_sim"] = sim_p
        stats[f"P{p}_reldev"] = float((sim_p - obs_p) / abs(obs_p) * 100) if obs_p != 0 else np.nan

    return stats


def BeoordeelCriteria(
    stats: dict,
    criteria_grenzen: dict | None = None,
    abs_drempel: float | None = None,
    abs_drempel_min_dynamica: float | None = None,
) -> dict:
    """Evaluate statistics against WFD (KRW) assessment criteria.

    Parameters
    ----------
    stats
        Dictionary of statistics as returned by GetStatisticsComparison.
    criteria_grenzen
        Threshold values per criterion. Default WFD threshold values are used when None.
    abs_drempel
        Absolute deviation threshold in m³/s for Bias and percentiles. When the absolute
        deviation (sim - obs) is smaller than this value the criterion is always 'Goed'
        regardless of the relative deviation. Use this to handle near-zero discharges.
        Default None (no absolute check).
    abs_drempel_min_dynamica
        Minimum NSE or KGE required before abs_drempel is allowed. When set, the absolute
        floor is only applied when the model reproduces the measurement dynamics reasonably
        well (NSE >= threshold OR KGE >= threshold). This prevents flat-zero model outputs
        from being classified as 'Goed' purely because the absolute deviation is small.
        Default None (abs_drempel always applied when set).

    Returns
    -------
    dict
        Assessment per criterion: 'Goed', 'Matig', 'Onvoldoende' or 'n.v.t.'
    """
    if criteria_grenzen is None:
        criteria_grenzen = {
            "Bias": {"Goed": 10.0, "Matig": 15.0},
            "NSE": {"Goed": 0.5},
            "KGE": {"Goed": 0.6},
            "P10": {"Goed": 25.0, "Matig": 30.0},
            "P25": {"Goed": 10.0, "Matig": 15.0},
            "P75": {"Goed": 10.0, "Matig": 15.0},
            "P90": {"Goed": 25.0, "Matig": 30.0},
        }

    beoordeling = {}

    def _abs_dev(sim_key: str, obs_key: str) -> float | None:
        s = stats.get(sim_key)
        o = stats.get(obs_key)
        if s is None or o is None or np.isnan(float(s)) or np.isnan(float(o)):
            return None
        return abs(float(s) - float(o))

    # Determine whether the absolute floor may be applied: only when the model
    # reproduces the measurement dynamics well enough (NSE or KGE above threshold).
    if abs_drempel is not None and abs_drempel_min_dynamica is not None:
        nse = stats.get("NSE")
        kge = stats.get("KGE")
        nse_ok = nse is not None and not np.isnan(float(nse)) and float(nse) >= abs_drempel_min_dynamica
        kge_ok = kge is not None and not np.isnan(float(kge)) and float(kge) >= abs_drempel_min_dynamica
        _eff_abs_drempel = abs_drempel if (nse_ok or kge_ok) else None
    else:
        _eff_abs_drempel = abs_drempel

    def _beoordeel(waarde, criterium, hoger_is_beter=False, abs_dev=None):
        if waarde is None or np.isnan(waarde):
            return "n.v.t."
        grenzen = criteria_grenzen[criterium]
        if hoger_is_beter:
            return "Goed" if waarde > grenzen["Goed"] else "Onvoldoende"
        # Absolute vloer: als absolute afwijking in m³/s <= _eff_abs_drempel → altijd Goed
        if _eff_abs_drempel is not None and abs_dev is not None and abs_dev <= _eff_abs_drempel:
            return "Goed"
        abs_val = abs(waarde)
        if "Matig" in grenzen:
            return "Goed" if abs_val < grenzen["Goed"] else ("Matig" if abs_val < grenzen["Matig"] else "Onvoldoende")
        return "Goed" if abs_val < grenzen["Goed"] else "Onvoldoende"

    beoordeling["Bias"] = _beoordeel(stats.get("RelBias"), "Bias", abs_dev=_abs_dev("mean_sim", "mean_obs"))
    beoordeling["NSE"] = _beoordeel(stats.get("NSE"), "NSE", hoger_is_beter=True)
    beoordeling["KGE"] = _beoordeel(stats.get("KGE"), "KGE", hoger_is_beter=True)
    beoordeling["P10"] = _beoordeel(stats.get("P10_reldev"), "P10", abs_dev=_abs_dev("P10_sim", "P10_obs"))
    beoordeling["P25"] = _beoordeel(stats.get("P25_reldev"), "P25", abs_dev=_abs_dev("P25_sim", "P25_obs"))
    beoordeling["P75"] = _beoordeel(stats.get("P75_reldev"), "P75", abs_dev=_abs_dev("P75_sim", "P75_obs"))
    beoordeling["P90"] = _beoordeel(stats.get("P90_reldev"), "P90", abs_dev=_abs_dev("P90_sim", "P90_obs"))

    return beoordeling


def GetStatisticsPerPeriod(combined_df: pd.DataFrame) -> dict:
    """Calculate statistics for each unique year in the data and for the total period.

    Years are derived from the Ribasim model output itself, so the function works
    automatically for any simulation period.

    Parameters
    ----------
    combined_df
        DataFrame with columns 'time', 'flow_rate' and 'sum'.

    Returns
    -------
    dict
        Statistics per year (as string key) and under 'totaal' for the full period.
    """
    results: dict[str, dict | None] = {}
    unique_years = sorted(combined_df["time"].dt.year.unique())

    for year in unique_years:
        df_year = combined_df[combined_df["time"].dt.year == year]
        if df_year.dropna(subset=["sum"]).shape[0] >= 5:
            results[str(year)] = GetStatisticsComparison(df_year)
        else:
            results[str(year)] = None  # te weinig geldige metingen

    results["totaal"] = GetStatisticsComparison(combined_df)
    return results


def SaveTimeseries(
    combined_df: pd.DataFrame,
    combined_df_decade: pd.DataFrame,
    fig_name_clean: str,
    meetreeks_naam: str,
    output_folder: str,
) -> None:
    """Write time series (daily and decade) to an Excel file with two sheets.

    Parameters
    ----------
    combined_df
        DataFrame with daily values (columns: time, flow_rate, sum).
    combined_df_decade
        DataFrame with decade values (columns: time, flow_rate, sum).
    fig_name_clean
        Filename (without extension) derived from the measurement series name.
    meetreeks_naam
        Name of the measurement series, used as column header in the output.
    output_folder
        Directory where the Excel file will be saved.
    """
    Path(output_folder).mkdir(parents=True, exist_ok=True)
    filepath = Path(output_folder) / f"{fig_name_clean}.xlsx"

    # Dag sheet: datum | meetreeks | Ribasim
    dag_df = combined_df[["time", "sum", "flow_rate"]].copy()
    dag_df.columns = ["Datum", meetreeks_naam, "Ribasim [m3/s]"]

    # Decade sheet: datum | meetreeks | Ribasim
    dec_df = combined_df_decade[["time", "sum", "flow_rate"]].copy()
    dec_df.columns = ["Datum", meetreeks_naam, "Ribasim [m3/s]"]

    with pd.ExcelWriter(filepath, engine="openpyxl") as writer:
        dag_df.to_excel(writer, sheet_name="Dag", index=False)
        dec_df.to_excel(writer, sheet_name="Decade", index=False)


def _KleurBeoordelingen(ws, df: pd.DataFrame, beoor_kleuren: dict | None = None) -> None:
    """Colour assessment columns (columns whose name starts with 'Beoor_') in a worksheet.

    Parameters
    ----------
    ws
        openpyxl worksheet object.
    df
        DataFrame from which the worksheet was created (used for column indices).
    beoor_kleuren
        Colour table for Excel formatting. Default: internal ``_BEOOR_KLEUREN``.
    """
    if beoor_kleuren is None:
        _BEOOR_KLEUREN = {
            "Goed": PatternFill(start_color="C6EFCE", end_color="C6EFCE", fill_type="solid"),
            "Matig": PatternFill(start_color="FFEB9C", end_color="FFEB9C", fill_type="solid"),
            "Onvoldoende": PatternFill(start_color="FFC7CE", end_color="FFC7CE", fill_type="solid"),
            "n.v.t.": PatternFill(start_color="D9D9D9", end_color="D9D9D9", fill_type="solid"),
        }

        beoor_kleuren = _BEOOR_KLEUREN

    beoor_cols = [i + 1 for i, col in enumerate(df.columns) if col.startswith("Beoor_")]
    for row_idx in range(2, ws.max_row + 1):  # rij 1 = header
        for col_idx in beoor_cols:
            cell = ws.cell(row=row_idx, column=col_idx)
            kleur = beoor_kleuren.get(cell.value, beoor_kleuren["n.v.t."])
            cell.fill = kleur


def BerekenModelEindbeoordeling(
    validatie_xlsx: str | Path,
    output_xlsx: str | Path | None = None,
    periode: str = "totaal",
    criteria_groepen: dict | None = None,
    min_groepen_fractie: float = 0.5,
    drempel_hws: float = 75.0,
    drempel_regionaal: float = 50.0,
    hws_waterschap: str = "Rijkswaterstaat",
    beoor_kleuren: dict | None = None,
) -> pd.DataFrame:
    """Read the saved Validatie_criteria.xlsx and compute the final model assessment.

    Operates on the decade assessment columns (Beoor_*_dec) present in each water
    authority sheet. Criteria are grouped into overarching groups (``criteria_groepen``).

    A group is 'Goed' when the required minimum number of its criteria are 'Goed'.
    A group is 'n.v.t.' when ALL of its criteria are 'n.v.t.' (e.g. low-flow percentiles
    that cannot be evaluated). These n.v.t. groups are excluded from the denominator.

    A location 'passes' when at least ``min_groepen_fractie`` (default 0.5 = 50%) of the
    evaluable groups are 'Goed'. This means the required count adapts dynamically: if 2 out
    of 6 groups are n.v.t., only 4 remain evaluable and 2 of those must be 'Goed'.

    The model is 'Geschikt' (suitable) when the percentage of passing locations meets the threshold:
    - ``drempel_hws`` for the sheet named ``hws_waterschap`` (main water system)
    - ``drempel_regionaal`` for all other sheets

    Parameters
    ----------
    validatie_xlsx
        Path to the saved Validatie_criteria.xlsx.
    output_xlsx
        Optional output path for a new Excel file with the final assessment.
    periode
        Row filter on the 'Periode' column; default 'totaal'.
    criteria_groepen
        Group definitions with column names and min_goed per group.
    min_groepen_fractie
        Fraction of evaluable groups that must be 'Goed' for a location to pass.
        Default 0.5 (50%). Groups where all criteria are 'n.v.t.' are excluded from
        the denominator so the threshold adapts to what can actually be evaluated.
    drempel_hws
        Minimum percentage of passing locations for the main water system.
    drempel_regionaal
        Minimum percentage of passing locations for regional water authorities.
    hws_waterschap
        Name of the HWS sheet (receives the stricter threshold).
    beoor_kleuren
        Colour table for Excel formatting. Default: internal ``_BEOOR_KLEUREN``.

    Returns
    -------
    pd.DataFrame
        Final assessment per water authority plus summary rows.
    """
    if criteria_groepen is None:
        criteria_groepen = {
            "Bias": {"kolommen": ["Beoor_Bias_dec"], "min_goed": 1},
            "NSE_KGE": {"kolommen": ["Beoor_NSE_dec", "Beoor_KGE_dec"], "min_goed": 1},
            "Percentielen": {
                "kolommen": ["Beoor_P10_dec", "Beoor_P25_dec", "Beoor_P75_dec", "Beoor_P90_dec"],
                "min_goed": 4,
            },
        }

    if beoor_kleuren is None:
        _BEOOR_KLEUREN = {
            "Goed": PatternFill(start_color="C6EFCE", end_color="C6EFCE", fill_type="solid"),
            "Matig": PatternFill(start_color="FFEB9C", end_color="FFEB9C", fill_type="solid"),
            "Onvoldoende": PatternFill(start_color="FFC7CE", end_color="FFC7CE", fill_type="solid"),
            "n.v.t.": PatternFill(start_color="D9D9D9", end_color="D9D9D9", fill_type="solid"),
        }

        beoor_kleuren = _BEOOR_KLEUREN

    # Lees de sheets van de validatie-Excel een voor een, zonder alle sheets tegelijk in geheugen te laden
    with pd.ExcelFile(validatie_xlsx, engine="calamine") as xl:
        sheets = xl.sheet_names
    detail_rijen: list[dict] = []
    samenvatting_rijen: list[dict] = []

    # Vertaaltabel van beoordelingswaarden naar Excel-opvulkleuren
    _kleur_map = {
        "Geschikt": beoor_kleuren["Goed"],
        "Ongeschikt": beoor_kleuren["Onvoldoende"],
        "Ja": beoor_kleuren["Goed"],
        "Nee": beoor_kleuren["Onvoldoende"],
        "Goed": beoor_kleuren["Goed"],
        "Onvoldoende": beoor_kleuren["Onvoldoende"],
    }

    # ── Stap 1: doorloop elke waterschap-sheet ────────────────────────────────
    for sheet in sheets:
        df = pd.read_excel(validatie_xlsx, sheet_name=sheet, engine="calamine")
        # Sla sheets over die geen statistieken-structuur hebben (bijv. extra info-sheets)
        if "Periode" not in df.columns:
            continue
        # Filter op de gewenste periode (standaard "totaal" = statistieken over de gehele simulatieperiode)
        df_p = df[df["Periode"] == periode].copy()
        if df_p.empty:
            continue

        # Rijkswaterstaat krijgt een strengere drempel dan regionale waterschappen
        is_hws = sheet == hws_waterschap
        drempel = drempel_hws if is_hws else drempel_regionaal
        n_voldoet = 0

        # ── Stap 2: beoordeel elke locatie ───────────────────────────────────
        for rij in df_p.to_dict("records"):
            groep_beoor: dict[str, str] = {}
            for groep, cfg in criteria_groepen.items():
                # Alleen kolommen meenemen die ook echt in de sheet aanwezig zijn
                aanwezig = [k for k in cfg["kolommen"] if k in df_p.columns]
                # Groep is n.v.t. als alle aanwezige criteria n.v.t. zijn
                if not aanwezig or all(rij.get(k, "n.v.t.") == "n.v.t." for k in aanwezig):
                    groep_beoor[groep] = "n.v.t."
                    continue
                n_goed = sum(rij.get(k, "n.v.t.") == "Goed" for k in aanwezig)
                groep_beoor[groep] = "Goed" if n_goed >= cfg["min_goed"] else "Onvoldoende"

            # Groepen die n.v.t. zijn tellen niet mee in de noemer (dynamische drempel)
            n_evalueerbaar = sum(v != "n.v.t." for v in groep_beoor.values())
            n_groepen_goed = sum(v == "Goed" for v in groep_beoor.values())
            voldoet = False if n_evalueerbaar == 0 else (n_groepen_goed / n_evalueerbaar) >= min_groepen_fractie
            if voldoet:
                n_voldoet += 1

            # Sla het locatie-detailresultaat op voor de Details_per_locatie-sheet
            detail_rijen.append(
                {
                    "Waterschap": sheet,
                    "Locatie": rij.get("Locatie", "onbekend"),
                    **{f"Groep_{g}": v for g, v in groep_beoor.items()},
                    "N_groepen_Goed": n_groepen_goed,
                    "N_groepen_Evalueerbaar": n_evalueerbaar,
                    "Voldoet": "Ja" if voldoet else "Nee",
                }
            )

        # ── Stap 3: samenvatting per waterschap ──────────────────────────────
        n_totaal = len(df_p)
        pct = round(n_voldoet / n_totaal * 100, 1) if n_totaal > 0 else np.nan
        samenvatting_rijen.append(
            {
                "Waterschap": sheet,
                "Type": "HWS" if is_hws else "Regionaal",
                "N_locaties": n_totaal,
                "N_voldoen": n_voldoet,
                "Pct_voldoen": pct,
                "Drempel [%]": drempel,
                # Model "Geschikt" als het percentage voldoende locaties de drempel haalt
                "Beoordeling": "Geschikt" if (not np.isnan(pct) and pct >= drempel) else "Ongeschikt",
            }
        )

    if not samenvatting_rijen:
        print("Geen bruikbare sheets gevonden in de validatie-Excel.")
        return pd.DataFrame()

    df_sam = pd.DataFrame(samenvatting_rijen)
    df_det = pd.DataFrame(detail_rijen)

    # ── Stap 4: voeg totaalrijen toe voor HWS en Regionaal als geheel ────────
    for type_naam, type_drempel in [("HWS", drempel_hws), ("Regionaal", drempel_regionaal)]:
        sub = df_sam[df_sam["Type"] == type_naam]
        if sub.empty:
            continue
        n_tot = int(sub["N_locaties"].sum())
        n_vol = int(sub["N_voldoen"].sum())
        pct = round(n_vol / n_tot * 100, 1) if n_tot > 0 else np.nan
        df_sam = pd.concat(
            [
                df_sam,
                pd.DataFrame(
                    [
                        {
                            "Waterschap": f"── Totaal {type_naam}",
                            "Type": type_naam,
                            "N_locaties": n_tot,
                            "N_voldoen": n_vol,
                            "Pct_voldoen": pct,
                            "Drempel [%]": type_drempel,
                            "Beoordeling": "Geschikt" if (not np.isnan(pct) and pct >= type_drempel) else "Ongeschikt",
                        }
                    ]
                ),
            ],
            ignore_index=True,
        )

    # ── Stap 5: wegschrijven naar Excel (optioneel) ───────────────────────────
    if output_xlsx is not None:
        Path(output_xlsx).resolve().parent.mkdir(parents=True, exist_ok=True)
        with pd.ExcelWriter(output_xlsx, engine="openpyxl") as writer:
            # Sheet 1: samenvatting per waterschap met eindbeoordeling
            df_sam.to_excel(writer, sheet_name="Eindbeoordeling", index=False)
            ws = writer.sheets["Eindbeoordeling"]
            # Kleur de Beoordeling-kolom (Geschikt = groen, Ongeschikt = rood)
            beoor_col = df_sam.columns.tolist().index("Beoordeling") + 1
            for row_idx in range(2, ws.max_row + 1):
                cell = ws.cell(row=row_idx, column=beoor_col)
                if cell.value in _kleur_map:
                    cell.fill = _kleur_map[cell.value]
            # Notitieregel met de gebruikte instellingen voor reproduceerbaarheid
            ws.cell(row=ws.max_row + 2, column=1).value = (
                f"Instellingen: periode={periode}  |  tijdreeks=decade  |  "
                f"min. groepen voldoen={min_groepen_fractie * 100:.0f}% van evalueerbare groepen  |  "
                f"drempel HWS={drempel_hws}%  |  drempel regionaal={drempel_regionaal}%"
            )

            # Sheet 2: per locatie de drie groepsbeoordelingen en of de locatie voldoet
            if not df_det.empty:
                df_det.to_excel(writer, sheet_name="Details_per_locatie", index=False)
                ws_det = writer.sheets["Details_per_locatie"]
                # Kleur de Groep_*- en Voldoet-kolommen
                kleur_cols = [i + 1 for i, c in enumerate(df_det.columns) if c.startswith("Groep_") or c == "Voldoet"]
                for row_idx in range(2, ws_det.max_row + 1):
                    for col_idx in kleur_cols:
                        cell = ws_det.cell(row=row_idx, column=col_idx)
                        if cell.value in _kleur_map:
                            cell.fill = _kleur_map[cell.value]

        print(f"Eindbeoordeling opgeslagen: {output_xlsx}")

    return df_sam


def ExportToExcel(
    results_excel: dict,
    output_path: str | Path,
    criteria_grenzen: dict | None,
    beoor_kleuren: dict | None = None,
    abs_drempel: float | None = None,
    abs_drempel_min_dynamica: float | None = None,
) -> None:
    """Write one sheet per water authority to an Excel file.

    Each sheet contains all statistics and assessments for daily and decade values,
    broken down by period.

    Parameters
    ----------
    results_excel
        Dict with structure:
        {water_authority: [{"locatie": str,
                            "stats_dag":  {period: stats_dict | None},
                            "stats_dec":  {period: stats_dict | None}}, ...]}
    output_path
        Path to the Excel file to write.
    criteria_grenzen
        Threshold values per criterion passed to BeoordeelCriteria.
        Uses default WFD thresholds when None.
    beoor_kleuren
        Colour table for Excel assessment-column formatting.
        Uses internal defaults when None.
    abs_drempel
        Absolute deviation threshold in m³/s passed to BeoordeelCriteria.
        Locations with an absolute deviation below this value are always 'Goed'.
        Default None (no absolute check).
    abs_drempel_min_dynamica
        Minimum NSE or KGE required before abs_drempel is applied. Passed to BeoordeelCriteria.
        Default None (abs_drempel always applied when set).
    """
    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        for waterschap, records in results_excel.items():
            rijen = []
            for record in records:
                perioden = [*sorted(p for p in record["stats_dag"] if p != "totaal"), "totaal"]

                for periode in perioden:
                    stats_d = record["stats_dag"].get(periode)
                    stats_dc = record["stats_dec"].get(periode)

                    def _fmt(stats, key):
                        if stats is None or stats.get(key) is None:
                            return np.nan
                        val = stats[key]
                        return round(float(val), 3) if not np.isnan(val) else np.nan

                    beoor_d = (
                        BeoordeelCriteria(stats_d, criteria_grenzen, abs_drempel, abs_drempel_min_dynamica)
                        if stats_d is not None
                        else dict.fromkeys(["NSE", "KGE", "Bias", "P10", "P25", "P75", "P90"], "n.v.t.")
                    )
                    beoor_dc = (
                        BeoordeelCriteria(stats_dc, criteria_grenzen, abs_drempel, abs_drempel_min_dynamica)
                        if stats_dc is not None
                        else dict.fromkeys(["NSE", "KGE", "Bias", "P10", "P25", "P75", "P90"], "n.v.t.")
                    )

                    rij = {
                        "Locatie": record["locatie"],
                        "Periode": periode,
                        # --- Dagwaarden: statistieken ---
                        "n_obs_dag": _fmt(stats_d, "n_obs"),
                        "NSE_dag": _fmt(stats_d, "NSE"),
                        "KGE_dag": _fmt(stats_d, "KGE"),
                        "RelBias_dag [%]": _fmt(stats_d, "RelBias"),
                        "P10_reldev_dag [%]": _fmt(stats_d, "P10_reldev"),
                        "P25_reldev_dag [%]": _fmt(stats_d, "P25_reldev"),
                        "P75_reldev_dag [%]": _fmt(stats_d, "P75_reldev"),
                        "P90_reldev_dag [%]": _fmt(stats_d, "P90_reldev"),
                        # --- Dagwaarden: beoordelingen ---
                        "Beoor_NSE_dag": beoor_d["NSE"],
                        "Beoor_KGE_dag": beoor_d["KGE"],
                        "Beoor_Bias_dag": beoor_d["Bias"],
                        "Beoor_P10_dag": beoor_d["P10"],
                        "Beoor_P25_dag": beoor_d["P25"],
                        "Beoor_P75_dag": beoor_d["P75"],
                        "Beoor_P90_dag": beoor_d["P90"],
                        # --- Decadewaarden: statistieken ---
                        "n_obs_dec": _fmt(stats_dc, "n_obs"),
                        "NSE_dec": _fmt(stats_dc, "NSE"),
                        "KGE_dec": _fmt(stats_dc, "KGE"),
                        "RelBias_dec [%]": _fmt(stats_dc, "RelBias"),
                        "P10_reldev_dec [%]": _fmt(stats_dc, "P10_reldev"),
                        "P25_reldev_dec [%]": _fmt(stats_dc, "P25_reldev"),
                        "P75_reldev_dec [%]": _fmt(stats_dc, "P75_reldev"),
                        "P90_reldev_dec [%]": _fmt(stats_dc, "P90_reldev"),
                        # --- Decadewaarden: beoordelingen ---
                        "Beoor_NSE_dec": beoor_dc["NSE"],
                        "Beoor_KGE_dec": beoor_dc["KGE"],
                        "Beoor_Bias_dec": beoor_dc["Bias"],
                        "Beoor_P10_dec": beoor_dc["P10"],
                        "Beoor_P25_dec": beoor_dc["P25"],
                        "Beoor_P75_dec": beoor_dc["P75"],
                        "Beoor_P90_dec": beoor_dc["P90"],
                        # --- Decadewaarden: absolute waarden voor narekenen ---
                        "mean_obs_dec_m3s": _fmt(stats_dc, "mean_obs"),
                        "mean_model_dec_m3s": _fmt(stats_dc, "mean_sim"),
                        "P10_obs_dec_m3s": _fmt(stats_dc, "P10_obs"),
                        "P10_model_dec_m3s": _fmt(stats_dc, "P10_sim"),
                        "P25_obs_dec_m3s": _fmt(stats_dc, "P25_obs"),
                        "P25_model_dec_m3s": _fmt(stats_dc, "P25_sim"),
                        "P75_obs_dec_m3s": _fmt(stats_dc, "P75_obs"),
                        "P75_model_dec_m3s": _fmt(stats_dc, "P75_sim"),
                        "P90_obs_dec_m3s": _fmt(stats_dc, "P90_obs"),
                        "P90_model_dec_m3s": _fmt(stats_dc, "P90_sim"),
                    }
                    rijen.append(rij)

            if not rijen:
                continue

            df_sheet = pd.DataFrame(rijen)
            sheet_name = waterschap[:31]  # Excel beperkt sheetnamen tot 31 tekens
            df_sheet.to_excel(writer, sheet_name=sheet_name, index=False)

            # Kleurcodering op beoordelingskolommen
            ws = writer.sheets[sheet_name]
            _KleurBeoordelingen(ws, df_sheet, beoor_kleuren=beoor_kleuren)

            # Kolombreedte automatisch aanpassen
            for col_idx, col_name in enumerate(df_sheet.columns, start=1):
                max_len = max(len(str(col_name)), df_sheet[col_name].astype(str).str.len().max())
                ws.column_dimensions[openpyxl.utils.get_column_letter(col_idx)].width = min(max_len + 2, 30)


def PlotAndSaveFractie(
    combined_df: pd.DataFrame,
    concentration_df: pd.DataFrame | None,
    basin_node_id: int,
    basin_richting: str,
    tracers: list[str] | None,
    fig_name: str,
    waterschap: str,
    output_folder: Path,
) -> str | None:
    """Combined figure: stacked fractions (top panel) + Ribasim and measurement time series (bottom panel).

    The two panels share the x-axis so that discharge peaks can be directly correlated with
    the contributing fractions. Saved to {output_folder}/{waterschap}/{fig_name}_fractie.png.

    Parameters
    ----------
    combined_df
        DataFrame with columns 'time', 'flow_rate' and optionally 'sum'.
    concentration_df
        Pre-loaded concentration DataFrame (from concentration.nc). Returns None immediately when None.
    basin_node_id
        Node ID of the basin for which fractions are plotted.
    basin_richting
        Direction label used in the plot title ('bovenstroomse' or 'benedenstroomse').
    tracers
        List of tracer/substance names to include. All available substances are used when None.
    fig_name
        Base name used for the plot title and output filename.
    waterschap
        Name of the water authority, used as subfolder name.
    output_folder
        Root folder under which {waterschap}/ is created.

    Returns
    -------
    str or None
        HTML ``<img>`` tag string for use in a popup, or None when no fraction data
        is available for this basin.
    """
    if concentration_df is None:
        return None

    table = concentration_df[concentration_df["node_id"] == basin_node_id]
    if tracers is not None:
        table = table[table["substance"].isin(tracers)]

    if len(table) == 0:
        return None

    groups = table.groupby("substance")
    available = [t for t in (tracers or sorted(table["substance"].unique())) if t in groups.groups]
    stack = {k: groups.get_group(k)["concentration"].to_numpy() for k in available}
    key = next(iter(stack))
    frac_time = groups.get_group(key)["time"]

    font = "Arial"
    _halo = [pe.withStroke(linewidth=3, foreground="black")]
    fig, ax = plt.subplots(figsize=(11, 6))

    # Gestapelde fracties op linker y-as
    ax.stackplot(frac_time, list(stack.values()), labels=list(stack.keys()), alpha=0.75)
    ax.plot(frac_time, np.sum(list(stack.values()), axis=0), c="black", lw=1.8, label="_totaal")
    ax.set_ylabel("Fractie [-]", fontdict={"fontsize": 13, "fontname": font, "fontweight": "bold"})
    ax.set_ylim(0, 1.05)
    ax.grid(True, color="#555555", alpha=0.5, linewidth=0.7)
    ax.set_title(
        f"{fig_name} — Basin {basin_node_id} ({basin_richting} bakje)", fontsize=11, fontweight="bold", wrap=True
    )
    ax.tick_params(axis="both", labelsize=11)
    for lbl in ax.get_xticklabels() + ax.get_yticklabels():
        lbl.set_fontweight("bold")
    plt.setp(ax.get_xticklabels(), rotation=30, ha="right")

    # Debiet lijnen op rechter y-as; witte halo voorkomt verwarring met fractie-kleuren
    ax2 = ax.twinx()
    ax2.plot(
        combined_df["time"],
        combined_df["flow_rate"],
        label="Ribasim",
        color="tab:blue",
        linewidth=1.6,
        zorder=5,
        path_effects=_halo,
    )
    if "sum" in combined_df.columns and not combined_df["sum"].isna().all():
        ax2.plot(
            combined_df["time"],
            combined_df["sum"],
            label="Meting",
            color="tab:orange",
            linewidth=1.6,
            linestyle="--",
            zorder=5,
            path_effects=_halo,
        )
    ax2.set_ylabel("Debiet [m$^3$/s]", fontdict={"fontsize": 13, "fontname": font, "fontweight": "bold"})
    ax2.tick_params(axis="y", labelsize=11)
    for lbl in ax2.get_yticklabels():
        lbl.set_fontweight("bold")

    # Gecombineerde legenda buiten de plotruimte (onder), zodat overlap met data
    # structureel onmogelijk is — twinx-lijnen worden niet meegenomen door loc="best"
    handles1, labels1 = ax.get_legend_handles_labels()
    handles2, labels2 = ax2.get_legend_handles_labels()
    ax.legend(
        handles1 + handles2,
        labels1 + labels2,
        loc="upper center",
        bbox_to_anchor=(0.5, -0.20),
        ncol=8,
        prop={"family": font, "weight": "bold", "size": 10},
        frameon=True,
    )
    fig.subplots_adjust(bottom=0.20)

    fig_name_clean = _sanitize_filename(fig_name)
    fig_folder = output_folder / waterschap
    fig_folder.mkdir(parents=True, exist_ok=True)
    fname = fig_name_clean + "_fractie.png"
    fig.savefig(fig_folder / fname, bbox_inches="tight", dpi=150)
    plt.close(fig)

    return f'<img src="../figures_fracties/{waterschap}/{fname}" width=400 height=300>'


def _patch_meting(combined_df: pd.DataFrame, meetreeks_namen: list[str]) -> pd.DataFrame:
    """Pas hardcoded correcties toe op de meting-kolom (sum) van combined_df.

    Patches worden geïdentificeerd op basis van de MeetreeksC-naam.
    Geeft True terug als de coverage-check overgeslagen moet worden.
    """
    df = combined_df.copy()
    times = pd.to_datetime(df["time"])

    for naam in meetreeks_namen:
        if naam in ("KGM16 Scheldestromen", "KGM92 Scheldestromen", "C Mantel_uit"):
            # 2017 meting onrealistisch (nul of onjuist) — alleen 2018/2019 gebruiken
            df.loc[times.dt.year == 2017, "sum"] = np.nan
            print(f"  Patch: {naam} — meting 2017 op NaN gezet (onrealistisch)")

        elif naam == "Dorpse Beek Oenerweg":
            # Alleen 2017 realistisch voor validatie
            df.loc[times.dt.year != 2017, "sum"] = np.nan
            print(f"  Patch: {naam} — alleen meting 2017 behouden")

        elif naam == "Schalsum, WF afvoer":
            # Laatste waarde (30-12-2019) onrealistisch — alles vanaf die datum verwijderen
            df.loc[times >= pd.Timestamp("2019-12-30"), "sum"] = np.nan
            print(f"  Patch: {naam} — meting vanaf 2019-12-30 op NaN gezet")

        elif naam == "Schaalsmeer":
            # Uitbijter op 21-08-2019 onrealistisch hoog
            df.loc[times == pd.Timestamp("2019-08-21"), "sum"] = np.nan
            print(f"  Patch: {naam} — meting 2019-08-21 op NaN gezet (uitbijter)")

        elif naam == "Westerkogge (hoog peil)":
            # 2019 volledig 0 (station offline); ook vanaf 2020 geen geldige data
            df.loc[times.dt.year >= 2019, "sum"] = np.nan
            df.loc[times.isin([pd.Timestamp("2018-01-03"), pd.Timestamp("2018-01-04")]), "sum"] = np.nan
            print(f"  Patch: {naam} — meting vanaf 2019 op NaN, uitschieters 03/04-01-2018 verwijderd")

    return df


def _bypass_coverage(meetreeks_namen: list[str]) -> bool:
    """Geeft True terug als de coverage-drempel overgeslagen moet worden voor deze locatie."""
    return any("Ericasluis" in naam for naam in meetreeks_namen)


def CompareOutputMeasurements(
    loc_koppeltabel,
    loc_specifics,
    meas_folder,
    model_folder,
    toml_file: str,
    filetype="flow",
    criteria_grenzen: dict | None = None,
    beoor_kleuren: dict | None = None,
    abs_drempel: float | None = None,
    abs_drempel_min_dynamica: float | None = None,
    criteria_groepen: dict | None = None,
    min_groepen_fractie: float = 0.5,
    apply_for_water_authority: str | list[str] | None = None,
    exclude_meetreeks: list[str] | None = None,
    min_coverage: float | None = None,
    save_results_combined: bool = False,
    output_is_feather: bool = True,
    output_is_nc: bool = False,
    resample_to_daily: bool = True,
) -> None:
    """Compare model output with measurements, calculate statistics, and save results.

    Produces PNG figures, a GeoPackage per water authority, time series Excel files per
    measurement location, and an Excel file with criteria and assessments.
    When concentration.nc is present, a Fractie_locaties.gpkg is also written.

    Parameters
    ----------
    loc_koppeltabel
        Path to the koppeltabel Excel file linking measurement series to model links.
    loc_specifics
        Path to the Excel file with specific operations per measurement series.
    meas_folder
        Folder containing the measurement CSV files.
    model_folder
        Root directory of the Ribasim model.
    toml_file
        Name of the model TOML file (relative to model_folder), used to load the model
        for fraction plots.
    filetype
        Output file type to read from model_folder. Default ``'flow'``.
    criteria_grenzen
        Threshold values per criterion for BeoordeelCriteria. Uses WFD defaults when None.
    beoor_kleuren
        Colour table for Excel assessment-column formatting. Uses internal defaults when None.
    abs_drempel
        Absolute deviation threshold in m³/s; locations below this value are always 'Goed'.
        Default None.
    criteria_groepen
        Group definitions used to compute Voldoet_dec for the GeoPackage and HTML viewer.
        Same structure as passed to BerekenModelEindbeoordeling. Default None (uses the
        same internal default: Bias, NSE_KGE, P10, P25, P75, P90 as separate groups).
    min_groepen_fractie
        Fraction of evaluable groups that must be 'Goed' for Voldoet_dec to be 'Ja'.
        Default 0.5.
    apply_for_water_authority
        Restrict the koppeltabel to one or more water authorities (str or list of str). Default None (all authorities).
    exclude_meetreeks
        List of MeetreeksC names to skip entirely. Matching rows are removed from both the
        koppeltabel and the specific-operations table before any processing starts.
        Default None (nothing excluded).
    min_coverage
        Minimum required measurement coverage over the full simulation period as a percentage
        (0-100). Locations where fewer than this fraction of timesteps have a non-NaN
        measurement are skipped. Default None (no coverage filter).
    save_results_combined
        When True, also write a single combined GeoPackage with all water authorities.
        Default False.
    output_is_feather
        Read model output as Arrow/Feather. Default True.
    output_is_nc
        Read model output as NetCDF. Default False.
    resample_to_daily
        Resample sub-daily model output to daily averages. Default True.
    """
    koppeltabel = LaadKoppeltabel(loc_koppeltabel, apply_for_water_authority=apply_for_water_authority)
    specifics = LaadSpecifiekeBewerking(loc_specifics)

    if exclude_meetreeks:
        mask_koppel = koppeltabel["MeetreeksC"].isin(exclude_meetreeks)
        mask_specs = specifics["MeetreeksC"].isin(exclude_meetreeks)
        print(f"Uitgesloten meetreeksen ({len(exclude_meetreeks)}): {exclude_meetreeks}")
        if mask_koppel.any():
            print(f"  {mask_koppel.sum()} rijen verwijderd uit de koppeltabel.")
        if mask_specs.any():
            print(f"  {mask_specs.sum()} rijen verwijderd uit de specifieke bewerkingen.")
        koppeltabel = koppeltabel[~mask_koppel].reset_index(drop=True)
        specifics = specifics[~mask_specs].reset_index(drop=True)
    data = ReadOutputFile(
        model_folder,
        filetype,
        output_is_feather=output_is_feather,
        output_is_nc=output_is_nc,
        resample_to_daily=resample_to_daily,
    )

    measurements = LoadMeasurements(meas_folder)

    # ── Fractie plots setup (optioneel, vereist model met concentration.nc) ──────
    print("Inlezen model...")
    model = Model.read(Path(model_folder) / toml_file)

    _frac_available = False
    _concentration_path = None
    _tracers = None
    _frac_fig_folder = Path(model_folder) / "results" / "figures_fracties"
    if model is not None:
        try:
            _concentration_path = Path(model.results_path) / "concentration.nc"
            _frac_available = _concentration_path.exists()
            if not _frac_available:
                print(f"concentration.nc niet gevonden: {_concentration_path}. Fractie plots overgeslagen.")
        except AttributeError:
            print("model.results_path niet beschikbaar. Fractie plots overgeslagen.")
        if _frac_available and get_lhm_fractions is not None:
            try:
                _tracers = get_lhm_fractions(model)
                print(f"LHM tracers geladen ({len(_tracers)}): {_tracers}")
            except Exception as exc:
                print(f"get_lhm_fractions mislukt ({exc}). Standaard tracers worden gebruikt.")

    _concentration_df: pd.DataFrame | None = None
    if _frac_available and _concentration_path is not None:
        print("Inlezen concentration.nc...")
        ds = xr.open_dataset(_concentration_path)
        _concentration_df = ds.to_dataframe().reset_index()
        ds.close()
        print(f"  concentration.nc ingelezen ({len(_concentration_df)} rijen).")

    results_measurements: dict[str, dict[str, list[object]]] = {}
    results_measurements_decade: dict[str, dict[str, list[object]]] = {}
    results_excel = {}  # voor het Excel-criteriabestand

    # Aparte lijst voor fractie locaties (los van de validatie geopackages)
    _fractie_records: list[dict] = []

    # Pre-bouw graph voor O(1) basin-traversal in de loop hieronder
    _model_graph: dict | None = _build_model_graph(model) if model is not None else None

    # Detect MeetreeksC names that appear with multiple Aan/Af values — these would produce duplicate
    # filenames and overlapping points in the geopackage without special handling.
    _aanaf_per_meetreeks = koppeltabel.groupby("MeetreeksC")["Aan/Af"].nunique()
    _duplicate_meetreeks = set(_aanaf_per_meetreeks[_aanaf_per_meetreeks > 1].index)
    if _duplicate_meetreeks:
        print(f"Dubbele MeetreeksC namen met meerdere Aan/Af waarden gevonden: {sorted(_duplicate_meetreeks)}")
        print("  Aan/Af wordt toegevoegd aan bestandsnaam; locaties worden 5 m verschoven in de geopackage.")
    # Tracks which (meetreeks, aanaf) combinations have been seen for assigning geometry offsets.
    _meetreeks_aanaf_idx: dict[tuple[str, str], int] = {}

    # Pre-groepeer modeloutput op link_id zodat elke iteratie een O(1) dict-lookup is
    # in plaats van een O(n) scan over het volledige data DataFrame.
    data_by_link: dict[int, pd.DataFrame] = {int(cast(int, lid)): df for lid, df in data.groupby("link_id")}

    # AmstelGooienVecht: group by link_id_parsed so multiple measurement series per link are summed.
    # All other water authorities: each row is its own group so measurement series stay individual.
    _agv_mask = koppeltabel["Waterschap"] == "AmstelGooienVecht"
    _agv_links = get_unique(koppeltabel.loc[_agv_mask, "link_id_parsed"])
    _agv_groups = [
        (lnk, koppeltabel[_agv_mask & koppeltabel["link_id_parsed"].apply(lambda x, _l=lnk: x == _l)])
        for lnk in _agv_links
    ]
    _other_groups = [(lnk, koppeltabel.loc[[i]]) for i, lnk in koppeltabel.loc[~_agv_mask, "link_id_parsed"].items()]
    _all_groups = _agv_groups + _other_groups

    for link, meetlocaties_link in tqdm.tqdm(_all_groups, total=len(_all_groups), desc="Verwerken metingen"):
        try:
            if np.isnan(link):
                print("A link with type NaN has been found. Skipped.")
                continue
        except:  # noqa: E722 S110 TODO: do not use bare except
            pass

        waterschap = meetlocaties_link.iloc[0]["Waterschap"]

        # Create a result dictionary per waterschap
        if waterschap not in results_measurements:

            def _leeg_results():
                return {
                    "koppelinfo": [],
                    "waterschap": [],
                    "link_id": [],
                    "MeetreeksC": [],
                    "Aan/Af": [],
                    "NSE": [],
                    "RMSE": [],
                    "MAE": [],
                    "RelBias": [],
                    "KGE": [],
                    "P10_reldev": [],
                    "P25_reldev": [],
                    "P75_reldev": [],
                    "P90_reldev": [],
                    "coverage_pct": [],
                    "geometry": [],
                    "figure_path": [],
                    "QGIS_map_tip": [],
                }

            results_measurements[waterschap] = _leeg_results()
            results_measurements[waterschap]["Voldoet_dag"] = []
            results_measurements_decade[waterschap] = _leeg_results()
            results_measurements_decade[waterschap]["Voldoet_dec"] = []
            results_excel[waterschap] = []

        # Loop over the locations in case two need to be summed
        # Two locs cannot be summed if the type of discharge differs
        unieke_aanaf = np.unique(meetlocaties_link["Aan/Af"])
        if len(unieke_aanaf) > 1:
            # HARDCODED uitzondering: AmstelGooienVecht mag metingen met hetzelfde
            # Aan/Af-type optellen ook als de link meerdere Aan/Af-waarden heeft.
            # Rijen met een afwijkend Aan/Af worden weggelaten; de rest wordt gesommeerd.
            if waterschap == "AmstelGooienVecht":
                meest_voorkomend = meetlocaties_link["Aan/Af"].mode()[0]
                meetlocaties_link = meetlocaties_link[meetlocaties_link["Aan/Af"] == meest_voorkomend]
                print(
                    f"[HARDCODED] Link {link} ({waterschap}): meerdere Aan/Af-waarden gevonden "
                    f"({list(unieke_aanaf)}). Rijen met Aan/Af='{meest_voorkomend}' worden opgeteld, "
                    f"overige rijen weggelaten."
                )
            else:
                dominant_aanaf = meetlocaties_link.iloc[0]["Aan/Af"]
                details = ", ".join(
                    f"{row['MeetreeksC']} ({row['Aan/Af']})"
                    for _, row in meetlocaties_link[["MeetreeksC", "Aan/Af"]].iterrows()
                )
                weggelaten = [
                    row["MeetreeksC"] for _, row in meetlocaties_link.iterrows() if row["Aan/Af"] != dominant_aanaf
                ]
                print(
                    f"Link {link} ({waterschap}): meerdere Aan/Af-waarden gevonden "
                    f"({list(unieke_aanaf)}). Doorgaan met Aan/Af='{dominant_aanaf}'. "
                    f"Meetreeksen: {details}." + (f" Weggelaten (andere Aan/Af): {weggelaten}." if weggelaten else "")
                )
                meetlocaties_link = meetlocaties_link[meetlocaties_link["Aan/Af"] == dominant_aanaf]

        if meetlocaties_link.iloc[0]["Aan/Af"] == "Aanvoer":
            dagmetingen = measurements["aanvoer_dag"]
        elif (meetlocaties_link.iloc[0]["Aan/Af"] == "Afvoer") or (meetlocaties_link.iloc[0]["Aan/Af"] == "Aan&Af"):
            dagmetingen = measurements["afvoer_dag"]
        else:
            print(f"Onbekend Aan/Af-type '{meetlocaties_link.iloc[0]['Aan/Af']}' voor link {link}, overgeslagen.")
            continue

        existing_measurements = [col for col in meetlocaties_link["MeetreeksC"] if col in dagmetingen.columns]
        missing_measurements = [col for col in meetlocaties_link["MeetreeksC"] if col not in dagmetingen.columns]
        if len(missing_measurements) > 0:
            for col in missing_measurements:
                print(f"Cannot find the daily measurements for {col}")

        subset_measurements = dagmetingen[["time", *existing_measurements]].copy()

        # If multiple measurements series refer to the same link, take the sum of the measurements
        subset_measurements["sum"] = subset_measurements[existing_measurements].sum(
            axis=1, min_count=len(existing_measurements)
        )

        # Get the specific operations for the measurements
        subset_specs = specifics[
            (specifics["MeetreeksC"].isin(existing_measurements))
            & (specifics["Aan/Af"] == meetlocaties_link.iloc[0]["Aan/Af"])
        ]

        if len(pd.Series.unique(subset_specs["Specifiek"])) > 1:
            print(
                f"Two different operations found for the same set of links. A.o. in measurements {existing_measurements}"
            )
            continue

        # Set the specific operation
        spec_op = subset_specs["Specifiek"].iloc[0]

        # If a list of links is present, a specific operation is required.
        if isinstance(link, list) & pd.isna(spec_op):
            print(f"No specific operation found for measurements {existing_measurements}, around link {link}")
            continue

        # Check whether all link IDs are present in the model output; skip if not
        links_as_list = [link] if isinstance(link, int) else link
        missing_links = [lid for lid in links_as_list if lid not in data_by_link]
        if missing_links:
            print(f"Overgeslagen ({existing_measurements}): link_id(s) {missing_links} ontbreken in de modeloutput.")
            continue

        # Apply the special operation to get the subset of model output
        subset_modeloutput = ApplySpecificOperation(data_by_link, link, spec_op)

        # Combine the measurements with the modeloutput in one dataframe
        combined_df = subset_modeloutput.merge(subset_measurements[["time", "sum"]], on=["time"], how="left")

        # Check whether there are any measurements at all during the period
        if combined_df["sum"].isna().all().all():
            print(
                f"No measured data available for the requested time period for link {link}, a.o. location {meetlocaties_link.iloc[0]['MeetreeksC']}"
            )
            continue

        # Coverage: fraction of simulated timesteps that have a non-NaN measurement
        coverage_pct = round(combined_df["sum"].notna().sum() / len(combined_df) * 100, 1)
        if min_coverage is not None and coverage_pct < min_coverage and not _bypass_coverage(existing_measurements):
            print(
                f"Overgeslagen ({existing_measurements[0]}): dekking {coverage_pct:.1f}% < minimum {min_coverage:.1f}%"
            )
            continue

        # Hardcoded patches voor specifieke meetreeksen (onrealistische periodes verwijderen).
        # Na de coverage check zodat het op NaN zetten van periodes de drempel niet beïnvloedt.
        combined_df = _patch_meting(combined_df, existing_measurements)

        combined_df_decade = ConvertToDecade(combined_df)

        # Bereken statistieken voor totale periode en per jaar (afgeleid uit de data)
        stats_dag_per_periode = GetStatisticsPerPeriod(combined_df)
        stats_dec_per_periode = GetStatisticsPerPeriod(combined_df_decade)

        # Totaalstatistieken voor gebruik in de plot en het geopackage
        stats = stats_dag_per_periode["totaal"]
        stats_dec = stats_dec_per_periode["totaal"]

        # Add the cumulative discharges to the dataframe
        combined_df_cum = AddCumulative(combined_df)
        combined_df_decade_cum = AddCumulative(combined_df_decade, decade=True)

        # --- Deal with the daily values ---
        full_title = " - ".join(existing_measurements)
        fig_name = existing_measurements[0]
        meetreeks_naam = fig_name  # kolomnaam in tijdsreeks-Excel

        # Duplicate MeetreeksC: append Aan/Af to prevent filename collisions.
        _meetreeks_orig = fig_name
        _aanaf_this = meetlocaties_link.iloc[0]["Aan/Af"]
        if _meetreeks_orig in _duplicate_meetreeks:
            fig_name = f"{fig_name}_{_aanaf_this}"
            meetreeks_naam = fig_name
            full_title = f"{full_title} ({_aanaf_this})"

        # Shift geometry for duplicates so points are separately visible in map/HTML viewer.
        _geom = meetlocaties_link.iloc[0]["geometry_parsed"]
        if _meetreeks_orig in _duplicate_meetreeks:
            _offset_key = (_meetreeks_orig, _aanaf_this)
            if _offset_key not in _meetreeks_aanaf_idx:
                _meetreeks_aanaf_idx[_offset_key] = len(_meetreeks_aanaf_idx)
            _occ = _meetreeks_aanaf_idx[_offset_key]
            _SHIFT_M = 5  # meters in RD New (EPSG:28992)
            _geom = shapely_translate(_geom, xoff=_occ * _SHIFT_M, yoff=_occ * _SHIFT_M)

        bron_meting = waterschap
        PlotAndSave(
            combined_df=combined_df_cum,
            stats=stats,
            koppelinfo=full_title,
            fig_name=fig_name,
            bron_meting=bron_meting,
            output_folder=Path(model_folder, "results", "figures"),
            criteria_grenzen=criteria_grenzen,
            abs_drempel=abs_drempel,
            abs_drempel_min_dynamica=abs_drempel_min_dynamica,
        )
        fig_name_clean = _sanitize_filename(fig_name)
        pop_up_figure = f'<img src="../figures/{waterschap}/{fig_name_clean}.png" width=400 height=300>'

        # Fractie plot (optioneel — enkelvoudige link + model vereist)
        if _frac_available and isinstance(link, int):
            _fractie_result = _find_basin_for_link(model, link, _graph=_model_graph)
            if _fractie_result is not None:
                fractie_basin_node_id, basin_richting = _fractie_result
                pop_up_fractie = PlotAndSaveFractie(
                    combined_df=combined_df,
                    concentration_df=_concentration_df,
                    basin_node_id=fractie_basin_node_id,
                    basin_richting=basin_richting,
                    tracers=_tracers,
                    fig_name=fig_name,
                    waterschap=waterschap,
                    output_folder=_frac_fig_folder,
                )
                if pop_up_fractie is not None:
                    _fractie_records.append(
                        {
                            "MeetreeksC": existing_measurements[0],
                            "Waterschap": waterschap,
                            "Aan/Af": meetlocaties_link.iloc[0]["Aan/Af"],
                            "link_id": link,
                            "basin_node_id": fractie_basin_node_id,
                            "figure_path": pop_up_fractie,
                            "QGIS_map_tip": f"figures_fracties/{waterschap}/{fig_name_clean}_fractie.png",
                            "geometry": _geom,
                        }
                    )
            else:
                print(f"    Geen Basin bereikbaar voor link {link} — fractieplot overgeslagen")

        # Compute Voldoet_dag using the same group logic as BerekenModelEindbeoordeling.
        # criteria_groepen uses Excel column names (e.g. "Beoor_Bias_dec"); strip prefix/suffix
        # to get the plain BeoordeelCriteria keys (e.g. "Bias", "NSE", "KGE").
        def _to_beoor_key(col: str) -> str:
            col = col.removeprefix("Beoor_")
            col = col.removesuffix("_dec")
            col = col.removesuffix("_dag")
            return col

        _beoor_dag = BeoordeelCriteria(stats, criteria_grenzen, abs_drempel, abs_drempel_min_dynamica)
        _cg_dag: dict[str, dict[str, Any]] = (
            {
                g: {"kolommen": [_to_beoor_key(c) for c in cfg["kolommen"]], "min_goed": cfg["min_goed"]}
                for g, cfg in criteria_groepen.items()
            }
            if criteria_groepen
            else {
                "Bias": {"kolommen": ["Bias"], "min_goed": 1},
                "NSE_KGE": {"kolommen": ["NSE", "KGE"], "min_goed": 1},
                "P10": {"kolommen": ["P10"], "min_goed": 1},
                "P25": {"kolommen": ["P25"], "min_goed": 1},
                "P75": {"kolommen": ["P75"], "min_goed": 1},
                "P90": {"kolommen": ["P90"], "min_goed": 1},
            }
        )
        _groep_beoor_dag: dict[str, str] = {}
        for _groep, _cfg in _cg_dag.items():
            _cols = _cfg["kolommen"]
            if all(_beoor_dag.get(c, "n.v.t.") == "n.v.t." for c in _cols):
                _groep_beoor_dag[_groep] = "n.v.t."
            else:
                _n_g = sum(_beoor_dag.get(c, "n.v.t.") == "Goed" for c in _cols)
                _groep_beoor_dag[_groep] = "Goed" if _n_g >= _cfg["min_goed"] else "Onvoldoende"
        _n_eval_dag = sum(v != "n.v.t." for v in _groep_beoor_dag.values())
        _n_goed_dag = sum(v == "Goed" for v in _groep_beoor_dag.values())
        _voldoet_dag = (
            "n.v.t." if _n_eval_dag == 0 else ("Ja" if _n_goed_dag / _n_eval_dag >= min_groepen_fractie else "Nee")
        )

        # Save the resulting statistics per measurement
        for key, val in [
            ("koppelinfo", fig_name_clean),
            ("link_id", link),
            ("MeetreeksC", existing_measurements[0]),
            ("Aan/Af", meetlocaties_link.iloc[0]["Aan/Af"]),
            ("NSE", stats["NSE"]),
            ("RMSE", stats["RMSE"]),
            ("MAE", stats["MAE"]),
            ("RelBias", stats["RelBias"]),
            ("KGE", stats["KGE"]),
            ("P10_reldev", stats["P10_reldev"]),
            ("P25_reldev", stats["P25_reldev"]),
            ("P75_reldev", stats["P75_reldev"]),
            ("P90_reldev", stats["P90_reldev"]),
            ("coverage_pct", coverage_pct),
            ("Voldoet_dag", _voldoet_dag),
            ("geometry", _geom),
            ("waterschap", waterschap),
            ("figure_path", pop_up_figure),
            ("QGIS_map_tip", f"figures/{waterschap}/{fig_name_clean}.png"),
        ]:
            results_measurements[waterschap][key].append(val)

        # --- Save the results per decade ---
        fig_name_dec = fig_name + "_decade"
        PlotAndSave(
            combined_df=combined_df_decade_cum,
            stats=stats_dec,
            koppelinfo=full_title,
            fig_name=fig_name_dec,
            bron_meting=bron_meting,
            output_folder=Path(model_folder) / "results" / "figures",
            criteria_grenzen=criteria_grenzen,
            abs_drempel=abs_drempel,
            abs_drempel_min_dynamica=abs_drempel_min_dynamica,
        )
        fig_name_dec_clean = _sanitize_filename(fig_name) + "_decade"
        pop_up_figure_dec = f'<img src="../figures/{waterschap}/{fig_name_dec_clean}.png" width=400 height=300>'

        # Compute Voldoet_dec using the same group logic as BerekenModelEindbeoordeling
        _beoor_dec = BeoordeelCriteria(stats_dec, criteria_grenzen, abs_drempel, abs_drempel_min_dynamica)
        _cg: dict[str, dict[str, Any]] = (
            {
                g: {"kolommen": [_to_beoor_key(c) for c in cfg["kolommen"]], "min_goed": cfg["min_goed"]}
                for g, cfg in criteria_groepen.items()
            }
            if criteria_groepen
            else {
                "Bias": {"kolommen": ["Bias"], "min_goed": 1},
                "NSE_KGE": {"kolommen": ["NSE", "KGE"], "min_goed": 1},
                "P10": {"kolommen": ["P10"], "min_goed": 1},
                "P25": {"kolommen": ["P25"], "min_goed": 1},
                "P75": {"kolommen": ["P75"], "min_goed": 1},
                "P90": {"kolommen": ["P90"], "min_goed": 1},
            }
        )
        _groep_beoor: dict[str, str] = {}
        for _groep, _cfg in _cg.items():
            _cols = _cfg["kolommen"]
            if all(_beoor_dec.get(c, "n.v.t.") == "n.v.t." for c in _cols):
                _groep_beoor[_groep] = "n.v.t."
            else:
                _n_g = sum(_beoor_dec.get(c, "n.v.t.") == "Goed" for c in _cols)
                _groep_beoor[_groep] = "Goed" if _n_g >= _cfg["min_goed"] else "Onvoldoende"
        _n_eval = sum(v != "n.v.t." for v in _groep_beoor.values())
        _n_goed = sum(v == "Goed" for v in _groep_beoor.values())
        _voldoet_dec = "n.v.t." if _n_eval == 0 else ("Ja" if _n_goed / _n_eval >= min_groepen_fractie else "Nee")

        for key, val in [
            ("koppelinfo", fig_name_dec_clean),
            ("link_id", link),
            ("MeetreeksC", existing_measurements[0]),
            ("Aan/Af", meetlocaties_link.iloc[0]["Aan/Af"]),
            ("NSE", stats_dec["NSE"]),
            ("RMSE", stats_dec["RMSE"]),
            ("MAE", stats_dec["MAE"]),
            ("RelBias", stats_dec["RelBias"]),
            ("KGE", stats_dec["KGE"]),
            ("P10_reldev", stats_dec["P10_reldev"]),
            ("P25_reldev", stats_dec["P25_reldev"]),
            ("P75_reldev", stats_dec["P75_reldev"]),
            ("P90_reldev", stats_dec["P90_reldev"]),
            ("coverage_pct", coverage_pct),
            ("Voldoet_dec", _voldoet_dec),
            ("geometry", _geom),
            ("waterschap", waterschap),
            ("figure_path", pop_up_figure_dec),
            ("QGIS_map_tip", f"figures/{waterschap}/{fig_name_dec_clean}.png"),
        ]:
            results_measurements_decade[waterschap][key].append(val)

        # --- Tijdsreeksen wegschrijven per meetlocatie ---
        ts_folder = Path(model_folder) / "results" / "tijdreeksen" / waterschap
        SaveTimeseries(
            combined_df=combined_df,
            combined_df_decade=combined_df_decade,
            fig_name_clean=fig_name_clean,
            meetreeks_naam=meetreeks_naam,
            output_folder=ts_folder,
        )

        # --- Sla record op voor het Excel-criteriabestand ---
        results_excel[waterschap].append(
            {
                "locatie": fig_name_clean,
                "stats_dag": stats_dag_per_periode,
                "stats_dec": stats_dec_per_periode,
            }
        )

    results_combined = []
    results_dec_combined = []

    # Save the results in a geopackage per waterboard
    for waterschap, results in results_measurements.items():
        results_gdf = gpd.GeoDataFrame(results, geometry="geometry")
        results_gdf.set_crs(epsg=28992, inplace=True)
        results_combined.append(results_gdf)
        results_gdf.to_file(Path(model_folder) / "results" / "Validatie_resultaten.gpkg", layer=waterschap)

    for waterschap, results in results_measurements_decade.items():
        results_gdf = gpd.GeoDataFrame(results, geometry="geometry")
        results_gdf.set_crs(epsg=28992, inplace=True)
        results_dec_combined.append(results_gdf)
        results_gdf.to_file(Path(model_folder) / "results" / "Validatie_resultaten_dec.gpkg", layer=waterschap)

    # Save all the results in one geopackage to make handling in QGIS or HTML easier
    if save_results_combined:
        final_gdf = pd.concat(results_combined, ignore_index=True)
        final_dec_gdf = pd.concat(results_dec_combined, ignore_index=True)

        final_gdf.to_file(Path(model_folder) / "results" / "Validatie_resultaten_all.gpkg", layer="Compleet")
        final_dec_gdf.to_file(Path(model_folder) / "results" / "Validatie_resultaten_dec_all.gpkg", layer="Compleet")

    # Schrijf het Excel-criteriabestand weg
    excel_path = Path(model_folder) / "results" / "Validatie_criteria.xlsx"
    ExportToExcel(
        results_excel,
        excel_path,
        criteria_grenzen=criteria_grenzen,
        beoor_kleuren=beoor_kleuren,
        abs_drempel=abs_drempel,
        abs_drempel_min_dynamica=abs_drempel_min_dynamica,
    )
    print(f"Criteria Excel opgeslagen: {excel_path}")

    # ── Schrijf Fractie_locaties.gpkg met alleen locaties waarvoor een fractieplot is gemaakt ──
    if _frac_available and _fractie_records:
        frac_gdf = gpd.GeoDataFrame(_fractie_records, geometry="geometry")
        frac_gdf.set_crs(epsg=28992, inplace=True)
        frac_gpkg = Path(model_folder) / "results" / "Fractie_locaties.gpkg"
        frac_gdf.to_file(frac_gpkg, layer="fractie_locaties")
        print(f"Fractie locaties geopackage opgeslagen: {frac_gpkg} ({len(_fractie_records)} locaties)")


def ConvertToDecade(combined_df_results):
    """Aggregate a daily DataFrame to decade (10-day period) averages.

    Each month is split into three decades: days 1-10, days 11-20, and days 21-end.
    The resulting time stamp is set to the first day of each decade (1, 11, or 21).

    Parameters
    ----------
    combined_df_results
        DataFrame with columns 'time', 'flow_rate' and 'sum' at daily resolution.

    Returns
    -------
    pd.DataFrame
        DataFrame with columns 'time', 'flow_rate' and 'sum' aggregated to decade averages.
    """

    def get_decade(ts) -> int:
        day = ts.day
        if day <= 10:
            return 1
        elif day <= 20:
            return 2
        else:
            return 3

    combined_df_results["Time"] = pd.to_datetime(combined_df_results["time"])  # ensure Time is datetime

    combined_df_results["year"] = combined_df_results["time"].dt.year
    combined_df_results["month"] = combined_df_results["time"].dt.month
    combined_df_results["decade"] = combined_df_results["time"].apply(get_decade)

    # Group by year-month-decade
    grouped = combined_df_results.groupby(["year", "month", "decade"], as_index=False).agg(
        {
            "flow_rate": "mean",  # or 'sum', depending on what you want
            "sum": "mean",  # adjust aggregation as needed
        }
    )

    # Optional: combine into a proper timestamp (e.g. midpoint of the decade)
    def build_decade_date(row) -> pd.Timestamp:
        day = {1: 1, 2: 11, 3: 21}[row["decade"]]
        return pd.Timestamp(year=int(row["year"]), month=int(row["month"]), day=day)

    grouped["time"] = grouped.apply(build_decade_date, axis=1)

    # Reorder and set dtypes to match original
    result = grouped[["time", "flow_rate", "sum"]].copy()
    result["time"] = pd.to_datetime(result["time"])
    result["flow_rate"] = result["flow_rate"].astype("float64")
    result["sum"] = result["sum"].astype("float64")

    return result


def LoadMeasurements(meas_folder) -> dict[str, pd.DataFrame]:
    """The function `LoadMeasurements` reads measurement files from a specified folder, parses date columns, and returns a dictionary of measurements.

    Parameters
    ----------
    meas_folder
        The `meas_folder` is a string that represents the folder path where the measurement files are located.

    Returns
    -------
        The function `LoadMeasurements` returns a dictionary `measurements` containing different types of
    measurements loaded from CSV files located in the specified `meas_folder`. The keys in the
    dictionary correspond to the types of measurements (e.g., 'aanvoer_dag', 'aanvoer_decade',
    'afvoer_dag', 'afvoer_decade'), and the values are pandas DataFrames.

    """
    # Define the different measurement files
    meas_files = {
        "aanvoer_dag": "Metingen_aanvoer_dag_totaal.csv",
        #'aanvoer_decade': 'Metingen_aanvoer_decade.csv',
        "afvoer_dag": "Metingen_afvoer_dag_totaal.csv",
        #'afvoer_decade':  'Metingen_afvoer_decade.csv'
    }

    measurements = {}
    for key, file in meas_files.items():
        df = pd.read_csv(Path(meas_folder) / file)
        if "Unnamed: 0" in df.columns:
            df = df.rename(columns={"Unnamed: 0": "time"})
        elif "Datum" in df.columns:
            df = df.rename(columns={"Datum": "time"})
        else:
            print(f"Cannot identify date/time column in {file}. Expected 'Unnamed: 0' or 'Datum'.")
            continue
        df["time"] = pd.to_datetime(df["time"], format="mixed")
        measurements[key] = df

    return measurements


def PlotAndSave(
    combined_df,
    stats,
    koppelinfo,
    fig_name,
    bron_meting,
    output_folder,
    criteria_grenzen,
    abs_drempel: float | None = None,
    abs_drempel_min_dynamica: float | None = None,
):
    """Plot model output and measurements and save the figure as a PNG.

    The figure consists of a time series panel (left) with daily discharge and cumulative
    discharge on a twin y-axis, and a statistics panel (right) with colour-coded criteria.

    Parameters
    ----------
    combined_df
        DataFrame with columns 'time', 'flow_rate', 'sum', 'flow_rate_cum' and 'sum_cum'.
    stats
        Statistics dictionary as returned by GetStatisticsComparison (NSE, KGE, RelBias,
        RMSE, MAE, percentiles).
    koppelinfo
        Full measurement location label, used as the plot title.
    fig_name
        Base filename (without extension) for the saved PNG.
    bron_meting
        Water authority name used as subfolder under output_folder.
        When None the figure is saved directly in output_folder.
    output_folder
        Directory under which the PNG is saved.
    criteria_grenzen
        Threshold values per criterion passed to BeoordeelCriteria. Uses WFD defaults when None.
    abs_drempel
        Absolute deviation threshold in m³/s passed to BeoordeelCriteria. Default None.
    abs_drempel_min_dynamica
        Minimum NSE or KGE required before abs_drempel is applied. Passed to BeoordeelCriteria.
        Default None (abs_drempel always applied when set).
    """
    if bron_meting is None:
        Path(output_folder).mkdir(parents=True, exist_ok=True)
    else:
        (Path(output_folder) / bron_meting).mkdir(parents=True, exist_ok=True)

    font = "Arial"

    _BEOOR_KLEUR = {
        "Goed": "#2a7a2a",
        "Matig": "#b8860b",
        "Onvoldoende": "#c0392b",
        "n.v.t.": "gray",
    }

    def _fmt(val, decimals=3):
        return f"{round(val, decimals)}" if val is not None and not np.isnan(val) else "n.v.t."

    beoordeling = BeoordeelCriteria(stats, criteria_grenzen, abs_drempel, abs_drempel_min_dynamica)

    fig = plt.figure(figsize=(11, 5))
    gs = fig.add_gridspec(1, 2, width_ratios=[4, 1.1], wspace=0.20)
    ax = fig.add_subplot(gs[0])
    ax_leg = fig.add_subplot(gs[1])
    ax_leg.axis("off")

    (model_line,) = ax.plot(
        combined_df["time"], combined_df["flow_rate"], label="Ribasim", color="tab:blue", linewidth=2.0
    )
    (meas_line,) = ax.plot(combined_df["time"], combined_df["sum"], label="Meting", color="tab:orange", linewidth=2.0)
    ax.grid()
    ax.set_xticks(
        ticks=ax.get_xticks(),
        labels=ax.get_xticklabels(),  # ty: ignore[invalid-argument-type]
        rotation=45,
        fontname=font,
    )
    ax.tick_params(axis="both", labelsize=11)
    for lbl in ax.get_xticklabels() + ax.get_yticklabels():
        lbl.set_fontweight("bold")
    ax.set_ylabel("Debiet [m$^3$/s]", fontdict={"fontsize": 13, "fontname": font, "fontweight": "bold"})
    ax.set_title(koppelinfo, fontname=font, wrap=True, fontsize=11)

    ax2 = ax.twinx()
    (model_cum_line,) = ax2.plot(
        combined_df["time"],
        combined_df["flow_rate_cum"] / 1_000_000,
        linestyle="--",
        color="#0047b3",
        label="Rib. cum.",
        linewidth=2.0,
    )
    (meas_cum_line,) = ax2.plot(
        combined_df["time"],
        combined_df["sum_cum"] / 1_000_000,
        linestyle="--",
        color="#cc6600",
        label="Meting cum.",
        linewidth=2.0,
    )
    ax2.set_ylabel("Cum. debiet [Mm$^3$]", fontsize=13, fontweight="bold")
    ax2.tick_params(axis="y", labelsize=11)
    for lbl in ax2.get_yticklabels():
        lbl.set_fontweight("bold")
    lines = [model_line, meas_line, model_cum_line, meas_cum_line]
    labels = [cast(str, line.get_label()) for line in lines]
    ax.legend(lines, labels, prop={"family": font}, fontsize=13, loc="best")

    # ── Statistieken-panel rechts ─────────────────────────────────────────────
    ax_leg.add_patch(
        mpatches.FancyBboxPatch(
            (0.02, 0.02),
            0.96,
            0.96,
            transform=ax_leg.transAxes,
            boxstyle="round,pad=0.02",
            facecolor="whitesmoke",
            edgecolor="lightgray",
            linewidth=0.8,
            zorder=0,
        )
    )

    LINE_HEIGHT = 0.050  # regelafstand voor score-tekst
    VERDICT_STEP = 0.020  # beoordeling dicht onder de score
    GAP_AFTER = 0.030  # ruimte na beoordeling, vóór de volgende criteria
    SEP = 0.028  # sectie-scheiding
    y = 0.96

    def _regel(tekst, kleur="black", bold=False, suffix=None, suffix_kleur="black"):
        """Score-tekst op huidige y; beoordeling direct daarna (VERDICT_STEP).

        Gevolgd door GAP_AFTER als witruimte vóór de volgende criteria.
        """
        nonlocal y
        gewicht = "bold" if bold else "normal"
        ax_leg.text(
            0.06,
            y,
            tekst,
            transform=ax_leg.transAxes,
            fontsize=10,
            fontfamily=font,
            color=kleur,
            fontweight=gewicht,
            verticalalignment="top",
            clip_on=True,
        )
        y -= LINE_HEIGHT
        if suffix:
            ax_leg.text(
                0.12,
                y,
                suffix,
                transform=ax_leg.transAxes,
                fontsize=9.5,
                fontfamily=font,
                color=suffix_kleur,
                fontweight="bold",
                verticalalignment="top",
                clip_on=True,
            )
            y -= VERDICT_STEP
            y -= GAP_AFTER

    _regel("Statistieken (totaal)", bold=True)

    # Criteria met kleurcode
    for sleutel, label, fmt in [
        ("NSE", "NSE", ".2f"),
        ("KGE", "KGE", ".2f"),
    ]:
        val = stats.get(sleutel)
        val_str = f"{val:{fmt}}" if val is not None and not np.isnan(val) else "n.v.t."
        beoor = beoordeling.get(sleutel, "n.v.t.")
        kleur = _BEOOR_KLEUR.get(beoor, "gray")
        _regel(f"{label}: {val_str}", suffix=beoor, suffix_kleur=kleur)

    bias_val = stats.get("RelBias")
    bias_str = f"{bias_val:.1f}" if bias_val is not None and not np.isnan(bias_val) else "n.v.t."
    mean_sim_val = stats.get("mean_sim")
    mean_obs_val = stats.get("mean_obs")
    mean_sim_str = f"{mean_sim_val:.2f}" if mean_sim_val is not None and not np.isnan(mean_sim_val) else "n.v.t."
    mean_obs_str = f"{mean_obs_val:.2f}" if mean_obs_val is not None and not np.isnan(mean_obs_val) else "n.v.t."
    beoor_bias = beoordeling.get("Bias", "n.v.t.")
    kleur_bias = _BEOOR_KLEUR.get(beoor_bias, "gray")
    _regel(f"Bias: {bias_str} % ({mean_sim_str}/{mean_obs_str})", suffix=beoor_bias, suffix_kleur=kleur_bias)

    y -= SEP

    _regel("Percentielen (sim / obs)", bold=True)
    for p, sleutel in [("P10", "P10"), ("P25", "P25"), ("P75", "P75"), ("P90", "P90")]:
        sim_str = _fmt(stats.get(f"{sleutel}_sim"), 2)
        obs_str = _fmt(stats.get(f"{sleutel}_obs"), 2)
        beoor = beoordeling.get(sleutel, "n.v.t.")
        kleur = _BEOOR_KLEUR.get(beoor, "gray")
        _regel(f"{p}: {sim_str} / {obs_str}", suffix=beoor, suffix_kleur=kleur)

    fig_name_clean = _sanitize_filename(fig_name)
    if bron_meting is None:
        fig_path = Path(output_folder) / (fig_name_clean + ".png")
    else:
        fig_path = Path(output_folder) / bron_meting / (fig_name_clean + ".png")
    fig.savefig(fig_path, bbox_inches="tight", dpi=300)
    plt.close()


def ExtraInfoToevoegenAllData(
    loc_koppeltabel,
    meas_folder,
    model_folder,
    apply_for_water_authority=None,
    stat_cols=("abs_q95", "abs_q05"),
    threshold=5,
    new_col="P95_P05_alle_beschikbare_data",
    mode="any",
    above_operator=">=",
):
    """Add a discharge-magnitude classification column to existing validation GeoPackages.

    Step 1 — classify each (MeetreeksC, Aan/Af) combination based on the full measurement series:
      - '{above_operator}{threshold}' when the condition holds (mode='any'/'all')
      - '<{threshold}' otherwise
      - 'geen_data' when the series is not present in the CSV
    Step 2 — merge the classification into the koppeltabel and into all validation GeoPackages.

    Parameters
    ----------
    loc_koppeltabel
        Path to the koppeltabel Excel file.
    meas_folder
        Folder containing the measurement CSV files.
    model_folder
        Root directory of the Ribasim model (GeoPackages are read from results/).
    apply_for_water_authority
        Restrict the koppeltabel to one or more water authorities (str or list of str). Default None (all authorities).
    stat_cols
        Quantile-based statistic columns used for classification (e.g. 'abs_q95', 'abs_q05').
    threshold
        Numeric threshold in m³/s for the classification.
    new_col
        Name of the new classification column added to the GeoPackages.
    mode
        'any' — classify as above-threshold when at least one stat_col exceeds the threshold.
        'all' — classify as above-threshold only when all stat_cols exceed the threshold.
    above_operator
        Comparison operator string used in labels: '>=' or '>'.
    """
    if isinstance(stat_cols, str):
        stat_cols = list(stat_cols)

    label_above = f"{above_operator}{threshold}"
    label_below = f"<{threshold}" if above_operator == ">=" else f"<={threshold}"

    koppeltabel = LaadKoppeltabel(loc_koppeltabel, apply_for_water_authority)
    measurements = LoadMeasurements(meas_folder)

    # --- Bereken q05 / q95 per MeetreeksC over de volledige meetreeks ---
    def _calc_stats(df):
        cols = [c for c in df.columns if c != "time"]
        q = df[cols].quantile([0.05, 0.95]).T
        q.columns = ["q05", "q95"]
        q["abs_q05"] = q["q05"].abs()
        q["abs_q95"] = q["q95"].abs()
        return q

    stats_aanvoer = _calc_stats(measurements["aanvoer_dag"])
    stats_afvoer = _calc_stats(measurements["afvoer_dag"])

    # --- Stap 1: voeg classificatie toe aan koppeltabel op (MeetreeksC, Aan/Af) ---
    def _classify(row):
        mc, aan_af = row["MeetreeksC"], row["Aan/Af"]
        stats = stats_afvoer if aan_af in ("Afvoer", "Aan&Af") else stats_aanvoer
        if mc not in stats.index:
            return "geen_data"
        available = [c for c in stat_cols if c in stats.columns]
        if not available:
            return "geen_data"
        vals = stats.loc[mc, available]
        hits = vals >= threshold if above_operator == ">=" else vals > threshold
        return label_above if (hits.any() if mode == "any" else hits.all()) else label_below

    koppeltabel[new_col] = koppeltabel.apply(_classify, axis=1)

    # --- Stap 2: merge koppeltabel (met classificatie) naar geopackages op (MeetreeksC, Aan/Af) ---
    merge_cols = koppeltabel[["MeetreeksC", "Aan/Af", new_col]]

    results_path = Path(model_folder) / "results"

    def _update_gpkg(gpkg_path: Path):
        if not gpkg_path.exists():
            print(f"Geopackage niet gevonden, overgeslagen: {gpkg_path}")
            return
        layers = gpd.list_layers(gpkg_path)["name"].tolist()
        for layer in layers:
            gdf = gpd.read_file(gpkg_path, layer=layer)
            if new_col in gdf.columns:
                gdf = gdf.drop(columns=[new_col])
            gdf = gdf.merge(merge_cols, on=["MeetreeksC", "Aan/Af"], how="left")
            gdf[new_col] = gdf[new_col].fillna("geen_data")
            gdf.to_file(gpkg_path, layer=layer)
        print(f"Bijgewerkt: {gpkg_path.name} ({len(layers)} lagen)")

    for gpkg_name in [
        "Validatie_resultaten.gpkg",
        "Validatie_resultaten_dec.gpkg",
        "Validatie_resultaten_all.gpkg",
        "Validatie_resultaten_dec_all.gpkg",
    ]:
        _update_gpkg(results_path / gpkg_name)

    print("ExtraInfoToevoegenAllData voltooid.")


def _build_model_graph(model) -> dict:
    """Build lookup structures for link/node traversal once before a loop.

    Call this once before iterating over multiple links so that each call to
    _find_basin_for_link uses dictionary lookups instead of DataFrame scans.

    Parameters
    ----------
    model
        Loaded Ribasim Model object with link and node DataFrames.

    Returns
    -------
    dict
        Dict with keys:
            node_type_map  - node_id  → node_type (str)
            inflow_count   - node_id  → number of inflows (int)
            outflow_count  - node_id  → number of outflows (int)
            upstream_map   - to_node_id   → list of from_node_ids
            downstream_map - from_node_id → list of to_node_ids
            link_endpoints - link_id  → (from_node_id, to_node_id)
    """
    from collections import Counter, defaultdict

    links_df = model.link.df
    if links_df.index.name == "link_id":
        links_df = links_df.reset_index()

    from_ids = links_df["from_node_id"].astype(int).tolist()
    to_ids = links_df["to_node_id"].astype(int).tolist()
    link_ids = links_df["link_id"].astype(int).tolist()

    node_type_map: dict[int, str] = {}
    try:
        nodes_df = model.node.df
        if "node_type" in nodes_df.columns:
            if nodes_df.index.name == "node_id":
                node_type_map = nodes_df["node_type"].astype(str).to_dict()
            elif "node_id" in nodes_df.columns:
                node_type_map = dict(
                    zip(nodes_df["node_id"].astype(int), nodes_df["node_type"].astype(str), strict=False)
                )
    except AttributeError:
        pass

    upstream_map: dict[int, list[int]] = defaultdict(list)
    downstream_map: dict[int, list[int]] = defaultdict(list)
    for from_id, to_id in zip(from_ids, to_ids, strict=False):
        upstream_map[to_id].append(from_id)
        downstream_map[from_id].append(to_id)

    return {
        "node_type_map": node_type_map,
        "inflow_count": dict(Counter(to_ids)),
        "outflow_count": dict(Counter(from_ids)),
        "upstream_map": dict(upstream_map),
        "downstream_map": dict(downstream_map),
        "link_endpoints": dict(zip(link_ids, zip(from_ids, to_ids, strict=False), strict=False)),
    }


def _find_basin_for_link(model, link_id: int, max_hops: int = 20, _graph: dict | None = None) -> tuple[int, str] | None:
    """Find the Basin node associated with a given link_id.

    First traverses upstream (via from_node_id) until a Basin is found or a Junction is
    encountered. On failure, traverses downstream (via to_node_id of the original link).
    A Junction encountered downstream means no Basin is reachable → returns None.

    Parameters
    ----------
    model
        Loaded Ribasim Model object.
    link_id
        ID of the link for which the associated Basin is searched.
    max_hops
        Maximum number of traversal steps in each direction. Default 20.
    _graph
        Pre-built lookup structures from _build_model_graph. When None, the graph is
        built internally (convenient for standalone calls, but use _build_model_graph
        before a loop for performance).

    Returns
    -------
    tuple[int, str] or None
        Tuple (basin_node_id, direction) where direction is 'bovenstroomse' or
        'benedenstroomse', or None when no Basin is reachable.
    """
    if _graph is None:
        _graph = _build_model_graph(model)

    node_type_map = _graph["node_type_map"]
    inflow_count = _graph["inflow_count"]
    upstream_map = _graph["upstream_map"]
    downstream_map = _graph["downstream_map"]
    link_endpoints = _graph["link_endpoints"]

    if link_id not in link_endpoints:
        return None
    orig_from, orig_to = link_endpoints[link_id]

    # Stroomopwaarts: begin bij from_node_id
    node_id = orig_from
    visited: set[int] = set()
    for _ in range(max_hops):
        if node_id in visited:
            break
        visited.add(node_id)
        node_type = node_type_map.get(node_id)
        if node_type is None:
            break
        if node_type == "Basin":
            return (node_id, "bovenstroomse")
        if node_type == "Junction" and inflow_count.get(node_id, 0) > 1:
            break
        next_nodes = upstream_map.get(node_id, [])
        if len(next_nodes) != 1:
            break
        node_id = next_nodes[0]

    # Stroomafwaarts: begin bij to_node_id van originele link
    node_id = orig_to
    visited = set()
    for _ in range(max_hops):
        if node_id in visited:
            break
        visited.add(node_id)
        node_type = node_type_map.get(node_id)
        if node_type is None:
            break
        if node_type == "Basin":
            return (node_id, "benedenstroomse")
        if node_type == "Junction":
            return None
        next_nodes = downstream_map.get(node_id, [])
        if len(next_nodes) != 1:
            return None
        node_id = next_nodes[0]

    return None


# %%
###################################################################################
###################################################################################
###################################################################################
###################################################################################
#                   LHM 4.1-vergelijking
#    Codes voor aparte analyse van Ribasim uitvoer en LHM 4.1 vergelijking
#    Hiervoor draaien we eerst de standaard nabewerking.
###################################################################################
###################################################################################
###################################################################################


def _lhm41_laad_decade_tijdreeks(ts_root: str | Path, waterschap: str, fig_name_clean: str) -> pd.DataFrame | None:
    """Load the decade time series for a single measurement location from its Excel file.

    Reads the 'Decade' sheet of the time series Excel written by SaveTimeseries and
    returns the first three columns renamed to ['Datum', 'meting', 'Ribasim'].

    Parameters
    ----------
    ts_root
        Root folder containing per-water-authority sub-folders with time series Excel files.
    waterschap
        Name of the water authority; used as a sub-folder name under ts_root.
    fig_name_clean
        Sanitised filename (without extension) of the measurement location.

    Returns
    -------
    pd.DataFrame or None
        DataFrame with columns ['Datum', 'meting', 'Ribasim'] at decade resolution,
        or None when the file does not exist.
    """
    path = Path(ts_root) / waterschap / f"{fig_name_clean}.xlsx"
    if not path.exists():
        print(f"  Tijdreeks niet gevonden: {path}")
        return None
    df = pd.read_excel(path, sheet_name="Decade", engine="calamine")
    df = df.iloc[:, :3].copy()
    df.columns = ["Datum", "meting", "Ribasim"]
    df["Datum"] = pd.to_datetime(df["Datum"])
    df["meting"] = pd.to_numeric(df["meting"], errors="coerce")
    df["Ribasim"] = pd.to_numeric(df["Ribasim"], errors="coerce")
    return df


def _lhm41_laad_csv(lhm41_folder: str | Path, csv_naam: str, LHM41_TEKEN_CORRECTIE: dict | None) -> pd.DataFrame | None:
    """Load an LHM 4.1 decade CSV file and optionally apply a sign correction.

    The CSV is expected to have two columns: a date column and a discharge column.
    The result is renamed to ['Datum', 'LHM41'].

    Parameters
    ----------
    lhm41_folder
        Folder containing the LHM 4.1 CSV files.
    csv_naam
        Filename (including extension) of the CSV to load.
    LHM41_TEKEN_CORRECTIE
        Optional dict mapping CSV filenames to a multiplication factor (e.g. -1 to
        flip the sign). No correction is applied when None or when the filename is
        not present in the dict.

    Returns
    -------
    pd.DataFrame or None
        DataFrame with columns ['Datum', 'LHM41'], or None when the file does not exist.
    """
    path = Path(lhm41_folder) / csv_naam
    if not path.exists():
        print(f"  LHM 4.1 CSV niet gevonden: {path}")
        return None
    df = pd.read_csv(path, sep=None, engine="python")
    df = df.iloc[:, :2].copy()
    df.columns = ["Datum", "LHM41"]
    df["Datum"] = pd.to_datetime(df["Datum"])
    df["LHM41"] = pd.to_numeric(df["LHM41"], errors="coerce")
    if LHM41_TEKEN_CORRECTIE is not None:
        factor = LHM41_TEKEN_CORRECTIE.get(csv_naam)
        if factor is not None:
            df["LHM41"] *= factor
            print(f"  Tekencorrectie toegepast op {csv_naam} (factor: {factor})")
    return df


# Ericasluis vechtstromen was split in the koppellaag into direction-suffixed names
# but the measurement CSVs still use the original unsuffixed column name.
_MEETREEKS_KOLOM_UITZONDERINGEN: dict[tuple[str, str], str] = {
    ("Ericasluis_vechtstromen_Aanvoer", "Aanvoer"): "Ericasluis vechtstromen",
    ("Ericasluis_vechtstromen_Afvoer", "Afvoer"): "Ericasluis vechtstromen",
    ("Ericasluis_vechtstromen_Afvoer", "Aan&Af"): "Ericasluis vechtstromen",
}


def _lhm41_bereken_p95_klasse(
    measurements: dict,
    meetreeks_c: str,
    aan_af: str,
    threshold: float = 5.0,
) -> str:
    """Classify a single measurement series by its P05/P95 discharge magnitude.

    Returns '>=5' when the absolute value of either the 5th or 95th percentile of the
    full measurement series exceeds the threshold, '<5' otherwise, and 'geen_data' when
    the series cannot be found or is empty.

    Parameters
    ----------
    measurements
        Dict as returned by LoadMeasurements with keys 'aanvoer_dag' and 'afvoer_dag'.
    meetreeks_c
        Column name (measurement series ID) to look up in the measurement DataFrame.
    aan_af
        Flow direction ('Afvoer', 'Aanvoer', or 'Aan&Af'); determines which DataFrame to use.
    threshold
        Discharge magnitude threshold in m³/s. Default 5.0.

    Returns
    -------
    str
        '>=5', '<5', or 'geen_data'.
    """
    meas_df = measurements["afvoer_dag"] if aan_af in ("Afvoer", "Aan&Af") else measurements["aanvoer_dag"]
    lookup_col = _MEETREEKS_KOLOM_UITZONDERINGEN.get((meetreeks_c, aan_af), meetreeks_c)
    if lookup_col not in meas_df.columns:
        return "geen_data"
    serie = meas_df[lookup_col].dropna()
    if len(serie) == 0:
        return "geen_data"
    q05 = serie.quantile(0.05)
    q95 = serie.quantile(0.95)
    return ">=5" if (abs(q05) >= threshold or abs(q95) >= threshold) else "<5"


def _lhm41_bereken_p95_klasse_som(
    measurements: dict,
    locs: list,
    threshold: float = 5.0,
) -> str:
    """Classify a group of measurement series by the P05/P95 of their combined (summed) discharge.

    Sums the daily measurements of all locations in the group, then applies the same
    P05/P95 threshold logic as _lhm41_bereken_p95_klasse.

    Parameters
    ----------
    measurements
        Dict as returned by LoadMeasurements with keys 'aanvoer_dag' and 'afvoer_dag'.
    locs
        List of location dicts, each with at least 'MeetreeksC' and 'Aan/Af'.
        The flow direction of the first entry is used for all locations in the group.
    threshold
        Discharge magnitude threshold in m³/s. Default 5.0.

    Returns
    -------
    str
        '>=5', '<5', or 'geen_data'.
    """
    series_list = []
    for loc in locs:
        loc_aan_af = loc["Aan/Af"]
        loc_meas_df = measurements["afvoer_dag"] if loc_aan_af in ("Afvoer", "Aan&Af") else measurements["aanvoer_dag"]
        col = _MEETREEKS_KOLOM_UITZONDERINGEN.get((loc["MeetreeksC"], loc_aan_af), loc["MeetreeksC"])
        if col in loc_meas_df.columns:
            series_list.append(loc_meas_df[col].rename(col))

    if not series_list:
        return "geen_data"

    combined = pd.concat(series_list, axis=1).dropna()
    if combined.empty:
        return "geen_data"

    som = combined.sum(axis=1)
    q05 = som.quantile(0.05)
    q95 = som.quantile(0.95)
    return ">=5" if (abs(q05) >= threshold or abs(q95) >= threshold) else "<5"


def _lhm41_cum_afwijking_jaarlijks(
    df: pd.DataFrame,
    col_model: str,
    col_obs: str,
    zomer: bool = False,
) -> dict:
    """Calculate the cumulative discharge deviation between model and observations per year.

    For each year the cumulative deviation is defined as:
    ``abs(1 - cum_model / cum_obs) * 100`` [%], computed up to the last date that has a
    valid observation. The mean over all years and the deviation over the full period are
    also returned.

    Parameters
    ----------
    df
        DataFrame with at least a 'Datum' column and the two discharge columns.
    col_model
        Column name for the model discharge series.
    col_obs
        Column name for the observed discharge series.
    zomer
        When True only the summer months (April-September) are included. Default False.

    Returns
    -------
    dict
        Dict with keys:
            'per_jaar'  - {year (int): deviation [%]}
            'gemiddeld' - mean deviation over all years [%]
            'totaal'    - deviation over the full period [%]
    """
    _MM3 = 864000 / 1e6  # m3/s per decade -> Mm3 (10 dagen x 86400 s/dag / 1e6)
    leeg = {
        "per_jaar": {},
        "gemiddeld": np.nan,
        "totaal": np.nan,
        "obs_per_jaar_Mm3": {},
        "mod_per_jaar_Mm3": {},
        "obs_gem_Mm3": np.nan,
        "mod_gem_Mm3": np.nan,
    }

    d = df.copy()
    if zomer:
        d = d[d["Datum"].dt.month.between(4, 9)]
    if d.empty:
        return leeg

    d["jaar"] = d["Datum"].dt.year
    afwijkingen_per_jaar = {}
    obs_per_jaar_Mm3: dict[int, float] = {}
    mod_per_jaar_Mm3: dict[int, float] = {}

    for jaar, grp in d.groupby("jaar"):
        grp_geldig = grp.dropna(subset=[col_obs])
        if grp_geldig.empty:
            continue
        laatste_datum = grp_geldig["Datum"].max()
        grp_tot_einde = grp[grp["Datum"] <= laatste_datum]

        cum_obs = grp_tot_einde[col_obs].fillna(0).sum()
        cum_mod = grp_tot_einde[col_model].fillna(0).sum()

        obs_per_jaar_Mm3[int(str(jaar))] = round(cum_obs * _MM3, 3)
        mod_per_jaar_Mm3[int(str(jaar))] = round(cum_mod * _MM3, 3)

        if abs(cum_obs) > 0:
            afwijkingen_per_jaar[int(str(jaar))] = round(abs(1 - cum_mod / cum_obs) * 100, 1)

    waarden = list(afwijkingen_per_jaar.values())
    gemiddeld = float(np.nanmean(waarden)) if waarden else np.nan
    obs_gem_Mm3 = float(np.nanmean(list(obs_per_jaar_Mm3.values()))) if obs_per_jaar_Mm3 else np.nan
    mod_gem_Mm3 = float(np.nanmean(list(mod_per_jaar_Mm3.values()))) if mod_per_jaar_Mm3 else np.nan

    d_geldig = d.dropna(subset=[col_obs])
    if not d_geldig.empty:
        laatste_datum_totaal = d_geldig["Datum"].max()
        d_tot_einde = d[d["Datum"] <= laatste_datum_totaal]
        cum_obs_tot = d_tot_einde[col_obs].fillna(0).sum()
        cum_mod_tot = d_tot_einde[col_model].fillna(0).sum()
        totaal = round(abs(1 - cum_mod_tot / cum_obs_tot) * 100, 1) if abs(cum_obs_tot) > 0 else np.nan
    else:
        totaal = np.nan

    return {
        "per_jaar": afwijkingen_per_jaar,
        "gemiddeld": gemiddeld,
        "totaal": totaal,
        "obs_per_jaar_Mm3": obs_per_jaar_Mm3,
        "mod_per_jaar_Mm3": mod_per_jaar_Mm3,
        "obs_gem_Mm3": round(obs_gem_Mm3, 3) if not np.isnan(obs_gem_Mm3) else np.nan,
        "mod_gem_Mm3": round(mod_gem_Mm3, 3) if not np.isnan(mod_gem_Mm3) else np.nan,
    }


def _lhm41_bereken_statistieken(
    df: pd.DataFrame,
    col_model: str,
    col_obs: str,
) -> dict:
    """Calculate the full set of LHM 4.1 comparison statistics for a model vs. observation pair.

    Extends the standard statistics from GetStatisticsPerPeriod with NSE per year,
    cumulative annual deviation (full year), and cumulative summer deviation (Apr-Sep).

    Parameters
    ----------
    df
        DataFrame with columns 'Datum', col_model, and col_obs at decade resolution.
    col_model
        Column name for the model discharge series.
    col_obs
        Column name for the observed discharge series.

    Returns
    -------
    dict
        Standard statistics dict (NSE, KGE, RelBias, …) extended with:
            'NSE_per_jaar'      - {year: NSE}
            'CumJaar'           - mean annual cumulative deviation [%]
            'CumJaar_totaal'    - total-period cumulative deviation [%]
            'CumJaar_per_jaar'  - {year: cumulative deviation [%]}
            'CumZomer'          - mean summer cumulative deviation [%]
            'CumZomer_totaal'   - total-period summer cumulative deviation [%]
            'CumZomer_per_jaar' - {year: summer cumulative deviation [%]}
    """
    df_stats = df.rename(columns={col_model: "flow_rate", col_obs: "sum", "Datum": "time"})

    stats_per_periode = GetStatisticsPerPeriod(df_stats)
    stats = dict(stats_per_periode["totaal"])

    nse_per_jaar = {
        jaar: s["NSE"]
        for jaar, s in stats_per_periode.items()
        if jaar != "totaal" and s is not None and not np.isnan(s.get("NSE", np.nan))
    }
    stats["NSE_per_jaar"] = nse_per_jaar

    cum_jaar = _lhm41_cum_afwijking_jaarlijks(df, col_model, col_obs, zomer=False)
    cum_zomer = _lhm41_cum_afwijking_jaarlijks(df, col_model, col_obs, zomer=True)

    stats["CumJaar"] = cum_jaar["gemiddeld"]
    stats["CumJaar_totaal"] = cum_jaar["totaal"]
    stats["CumJaar_per_jaar"] = cum_jaar["per_jaar"]
    stats["CumZomer"] = cum_zomer["gemiddeld"]
    stats["CumZomer_totaal"] = cum_zomer["totaal"]
    stats["CumZomer_per_jaar"] = cum_zomer["per_jaar"]

    # Absolute volumes voor narekenen [Mm³]
    stats["CumJaar_obs_gem_Mm3"] = cum_jaar["obs_gem_Mm3"]
    stats["CumJaar_mod_gem_Mm3"] = cum_jaar["mod_gem_Mm3"]
    stats["CumZomer_obs_gem_Mm3"] = cum_zomer["obs_gem_Mm3"]
    stats["CumZomer_mod_gem_Mm3"] = cum_zomer["mod_gem_Mm3"]

    # Worst-case jaar
    if cum_jaar["per_jaar"]:
        worst_jaar = max(cum_jaar["per_jaar"], key=cum_jaar["per_jaar"].get)
        stats["CumJaar_max_pct"] = cum_jaar["per_jaar"][worst_jaar]
        stats["CumJaar_max_jaar"] = worst_jaar
    else:
        stats["CumJaar_max_pct"] = np.nan
        stats["CumJaar_max_jaar"] = np.nan

    if cum_zomer["per_jaar"]:
        worst_zomer = max(cum_zomer["per_jaar"], key=cum_zomer["per_jaar"].get)
        stats["CumZomer_max_pct"] = cum_zomer["per_jaar"][worst_zomer]
        stats["CumZomer_max_jaar"] = worst_zomer
    else:
        stats["CumZomer_max_pct"] = np.nan
        stats["CumZomer_max_jaar"] = np.nan

    return stats


def _lhm41_toets_locaties(
    stats_lijst: list[dict],
    categorie: str,
    p95_klasse: str,
    criteria_lhm41: dict,
) -> list[dict]:
    """Evaluate a list of location statistics against the LHM 4.1 criteria for one category/class.

    For each criterion the fraction of locations that meets the threshold is computed and
    compared against the required percentage.

    Parameters
    ----------
    stats_lijst
        List of statistics dicts (as returned by _lhm41_bereken_statistieken) — one per location.
    categorie
        Flow category, e.g. 'Afvoer' or 'Aanvoer'.
    p95_klasse
        Discharge magnitude class, e.g. '>=5' or '<5'.
    criteria_lhm41
        Dict mapping (categorie, p95_klasse) to a list of criterion tuples:
        (stat_key, threshold, pct_required, label).

    Returns
    -------
    list[dict]
        One row-dict per criterion with keys:
        'Criterium', 'N', 'N_voldoet', 'Pct_voldoet', 'Pct_vereist', 'Beoordeling'.
    """
    criteria = criteria_lhm41.get((categorie, p95_klasse), [])
    rijen = []
    for type_stat, drempel, pct_vereist, label in criteria:
        waarden = [s[type_stat] for s in stats_lijst if not np.isnan(s.get(type_stat, np.nan))]
        n_totaal = len(waarden)
        if n_totaal == 0:
            rijen.append(
                {
                    "Criterium": label,
                    "N": 0,
                    "N_voldoet": 0,
                    "Pct_voldoet": np.nan,
                    "Pct_vereist": pct_vereist,
                    "Beoordeling": "n.v.t.",
                }
            )
            continue
        n_voldoet = sum(v > drempel for v in waarden) if type_stat == "NSE" else sum(v < drempel for v in waarden)
        pct = n_voldoet / n_totaal * 100
        rijen.append(
            {
                "Criterium": label,
                "N": n_totaal,
                "N_voldoet": n_voldoet,
                "Pct_voldoet": round(pct, 1),
                "Pct_vereist": pct_vereist,
                "Beoordeling": "Goed" if pct >= pct_vereist else "Onvoldoende",
            }
        )
    return rijen


def _lhm41_stats_regels(
    stats_rib: dict, stats_lhm: dict, categorie: str, p95_klasse: str, criteria_lhm41: dict
) -> list[dict]:
    """Build a list of text lines for the statistics panel in the LHM 4.1 comparison figure.

    Each line is a dict with keys 'text', 'color', 'bold', 'indent', and optionally
    'suffix' and 'suffix_color'. These are rendered by _lhm41_plot_vergelijking.

    Parameters
    ----------
    stats_rib
        Statistics dict for the Ribasim model (from _lhm41_bereken_statistieken).
    stats_lhm
        Statistics dict for the LHM 4.1 model (from _lhm41_bereken_statistieken).
    categorie
        Flow category, e.g. 'Afvoer' or 'Aanvoer'.
    p95_klasse
        Discharge magnitude class, e.g. '>=5' or '<5'.
    criteria_lhm41
        Dict mapping (categorie, p95_klasse) to criterion tuples used to determine
        whether each statistic value meets the norm.

    Returns
    -------
    list[dict]
        Ordered list of line-descriptor dicts ready for rendering.
    """
    criteria = criteria_lhm41.get((categorie, p95_klasse), [])

    def _beoordeling(waarde: float, type_stat: str, drempel: float) -> tuple[str, str]:
        if np.isnan(waarde):
            return "n.b.", "gray"
        voldoet = waarde > drempel if type_stat == "NSE" else waarde < drempel
        return ("Voldoet", "#2a7a2a") if voldoet else ("Voldoet niet", "#c0392b")

    regels = []
    regels.append(
        {"text": f"Categorie: {categorie}  |  P95: {p95_klasse} m³/s", "color": None, "bold": True, "indent": False}
    )
    regels.append({"text": "", "color": None, "bold": False, "indent": False})

    for type_stat, drempel, pct_vereist, label in criteria:
        rib_val = stats_rib.get(type_stat, np.nan)
        lhm_val = stats_lhm.get(type_stat, np.nan)
        rib_str = f"{rib_val:.1f}" if not np.isnan(rib_val) else "n.b."
        lhm_str = f"{lhm_val:.1f}" if not np.isnan(lhm_val) else "n.b."
        rib_label, rib_kleur = _beoordeling(rib_val, type_stat, drempel)
        lhm_label, lhm_kleur = _beoordeling(lhm_val, type_stat, drempel)

        regels.append({"text": f"{label}  (norm ≥{pct_vereist}% loc.)", "color": None, "bold": False, "indent": False})
        regels.append(
            {
                "text": f"  Ribasim:  {rib_str}",
                "color": None,
                "bold": False,
                "indent": True,
                "suffix": rib_label,
                "suffix_color": rib_kleur,
            }
        )
        regels.append(
            {
                "text": f"  LHM 4.1:  {lhm_str}",
                "color": None,
                "bold": False,
                "indent": True,
                "suffix": lhm_label,
                "suffix_color": lhm_kleur,
            }
        )
        regels.append({"text": "", "color": None, "bold": False, "indent": False})

    for sleutel, label in [("NSE", "NSE totaal")]:
        if not any(c[0] == sleutel for c in criteria):
            rib_val = stats_rib.get(sleutel, np.nan)
            lhm_val = stats_lhm.get(sleutel, np.nan)
            rib_str = f"{rib_val:.2f}" if not np.isnan(rib_val) else "n.b."
            lhm_str = f"{lhm_val:.2f}" if not np.isnan(lhm_val) else "n.b."
            regels.append({"text": label, "color": None, "bold": False, "indent": False})
            regels.append(
                {
                    "text": f"  Ribasim: {rib_str}   LHM 4.1: {lhm_str}",
                    "color": "dimgray",
                    "bold": False,
                    "indent": True,
                }
            )
            regels.append({"text": "", "color": None, "bold": False, "indent": False})

    return regels


def _lhm41_plot_vergelijking(
    df_merged: pd.DataFrame,
    titel: str,
    output_folder: str | Path,
    fig_naam: str,
    stats_rib: dict | None = None,
    stats_lhm: dict | None = None,
    categorie: str = "",
    p95_klasse: str = "",
    criteria_lhm41: dict | None = None,
) -> None:
    """Create and save an LHM 4.1 comparison figure (decade discharge + cumulative discharge).

    The figure has two rows: decade discharge (top) and cumulative discharge (bottom).
    When statistics are provided a right-hand panel is added showing the criteria scores
    for both Ribasim and LHM 4.1.

    Parameters
    ----------
    df_merged
        DataFrame with columns 'Datum', 'meting_som', 'Ribasim_som', and 'LHM41'.
    titel
        Figure title (usually the measurement series names joined with a comma).
    output_folder
        Directory where the PNG is saved.
    fig_naam
        Base filename (without extension) for the saved PNG.
    stats_rib
        Statistics dict for Ribasim (from _lhm41_bereken_statistieken). When None the
        statistics panel is omitted.
    stats_lhm
        Statistics dict for LHM 4.1 (from _lhm41_bereken_statistieken). When None the
        statistics panel is omitted.
    categorie
        Flow category passed to _lhm41_stats_regels, e.g. 'Afvoer'.
    p95_klasse
        Discharge magnitude class passed to _lhm41_stats_regels, e.g. '>=5'.
    criteria_lhm41
        Dict mapping (categorie, p95_klasse) to criterion tuples. Default empty dict.
    """
    if criteria_lhm41 is None:
        criteria_lhm41 = {}
    Path(output_folder).mkdir(parents=True, exist_ok=True)

    MULTIPLIER = 10 * 86400
    font = "Arial"

    datum = df_merged["Datum"]
    meting = df_merged["meting_som"]
    ribasim = df_merged["Ribasim_som"]
    lhm41 = df_merged["LHM41"]

    cum_meting = meting.fillna(0).cumsum() * MULTIPLIER / 1_000_000
    cum_ribasim = ribasim.fillna(0).cumsum() * MULTIPLIER / 1_000_000
    cum_lhm41 = lhm41.fillna(0).cumsum() * MULTIPLIER / 1_000_000

    heeft_stats = stats_rib is not None and stats_lhm is not None
    fig_breedte = 12 if heeft_stats else 8

    fig = plt.figure(figsize=(fig_breedte, 7))
    if heeft_stats:
        gs = fig.add_gridspec(2, 2, width_ratios=[3, 1.8], hspace=0.15, wspace=0.12)
        ax_dec = fig.add_subplot(gs[0, 0])
        ax_cum = fig.add_subplot(gs[1, 0], sharex=ax_dec)
        ax_leg = fig.add_subplot(gs[:, 1])
        ax_leg.axis("off")
    else:
        gs = fig.add_gridspec(2, 1, hspace=0.15)
        ax_dec = fig.add_subplot(gs[0])
        ax_cum = fig.add_subplot(gs[1], sharex=ax_dec)

    fig.suptitle(titel, fontname=font, fontsize=12, fontweight="bold", wrap=True)

    ax_dec.plot(datum, meting, label="Meting", color="tab:orange", linewidth=2.0)
    ax_dec.plot(datum, ribasim, label="Ribasim", color="tab:blue", linewidth=2.0)
    ax_dec.plot(datum, lhm41, label="LHM 4.1", color="tab:green", linewidth=2.0, linestyle="--")
    ax_dec.set_ylabel("Debiet [m³/s]", fontdict={"fontsize": 12, "fontname": font, "fontweight": "bold"})
    ax_dec.legend(fontsize=10, loc="upper right")
    ax_dec.grid(True, linewidth=0.5)
    ax_dec.tick_params(axis="x", labelbottom=False)
    ax_dec.tick_params(axis="y", labelsize=11)
    for lbl in ax_dec.get_yticklabels():
        lbl.set_fontweight("bold")

    ax_cum.plot(datum, cum_meting, label="Meting cum.", color="tab:orange", linewidth=2.0)
    ax_cum.plot(datum, cum_ribasim, label="Ribasim cum.", color="tab:blue", linewidth=2.0)
    ax_cum.plot(datum, cum_lhm41, label="LHM 4.1 cum.", color="tab:green", linewidth=2.0, linestyle="--")
    ax_cum.set_ylabel("Cum. debiet [Mm³]", fontdict={"fontsize": 12, "fontname": font, "fontweight": "bold"})
    ax_cum.legend(fontsize=10, loc="upper left")
    ax_cum.grid(True, linewidth=0.5)
    ax_cum.tick_params(axis="x", rotation=45, labelsize=11)
    ax_cum.tick_params(axis="y", labelsize=11)
    for lbl in ax_cum.get_xticklabels() + ax_cum.get_yticklabels():
        lbl.set_fontweight("bold")

    if heeft_stats:
        regels = _lhm41_stats_regels(stats_rib, stats_lhm, categorie, p95_klasse, criteria_lhm41)
        ax_leg.add_patch(
            mpatches.FancyBboxPatch(
                (0.02, 0.02),
                0.96,
                0.96,
                transform=ax_leg.transAxes,
                boxstyle="round,pad=0.02",
                facecolor="whitesmoke",
                edgecolor="lightgray",
                linewidth=0.8,
                zorder=0,
            )
        )
        LINE_HEIGHT = 0.050
        VERDICT_STEP = 0.020
        GAP_AFTER = 0.030
        y = 0.96

        for regel in regels:
            tekst = regel["text"]
            kleur = regel["color"] or "black"
            suffix = regel.get("suffix")
            suffix_kleur = regel.get("suffix_color", "black")
            ax_leg.text(
                0.06,
                y,
                tekst,
                transform=ax_leg.transAxes,
                fontsize=10.5,
                fontfamily=font,
                color=kleur,
                fontweight="bold",
                verticalalignment="top",
                clip_on=True,
            )
            y -= LINE_HEIGHT
            if suffix:
                ax_leg.text(
                    0.08,
                    y,
                    suffix,
                    transform=ax_leg.transAxes,
                    fontsize=10.5,
                    fontfamily=font,
                    color=suffix_kleur,
                    fontweight="bold",
                    verticalalignment="top",
                    clip_on=True,
                )
                y -= VERDICT_STEP
                y -= GAP_AFTER

    fig.savefig(Path(output_folder) / f"{fig_naam}.png", dpi=300, bbox_inches="tight")
    plt.close(fig)


def _lhm41_kleur_toetsing(ws, df: pd.DataFrame) -> None:
    """Apply colour fills to the 'Beoordeling' column of an openpyxl worksheet.

    Colours: 'Goed' → green, 'Matig' → yellow, 'Onvoldoende' → red, other → grey.

    Parameters
    ----------
    ws
        openpyxl worksheet object to colour.
    df
        DataFrame that was written to the worksheet (used to locate the column index).
    """
    if "Beoordeling" not in df.columns:
        return
    col_idx = df.columns.tolist().index("Beoordeling") + 1
    for row_idx in range(2, ws.max_row + 1):
        cell = ws.cell(row=row_idx, column=col_idx)

        _BEOOR_KLEUREN = {
            "Goed": PatternFill(start_color="C6EFCE", end_color="C6EFCE", fill_type="solid"),
            "Matig": PatternFill(start_color="FFEB9C", end_color="FFEB9C", fill_type="solid"),
            "Onvoldoende": PatternFill(start_color="FFC7CE", end_color="FFC7CE", fill_type="solid"),
            "n.v.t.": PatternFill(start_color="D9D9D9", end_color="D9D9D9", fill_type="solid"),
        }

        cell.fill = _BEOOR_KLEUREN.get(cell.value, _BEOOR_KLEUREN["n.v.t."])


def AnalyseLHM41Vergelijking(
    gpkg_koppellaag: str | Path,
    layer_naam: str,
    model_folder: str | Path,
    meas_folder: str | Path,
    lhm41_folder: str | Path,
    criteria_lhm41: dict | None = None,
    output_path: str | Path | None = None,
    LHM41_TEKEN_CORRECTIE: dict | None = None,
) -> None:
    """Run the LHM 4.1 comparison analysis and write the results to an Excel file and GeoPackage.

    Steps:
    1. Load the coupling layer (GeoPackage) linking measurement series to LHM 4.1 CSVs.
    2. Load measurement CSV files for P05/P95 classification.
    3. Per location: load the decade time series and calculate Ribasim vs. measurement statistics.
    4. Group locations by LHM 4.1 CSV, sum the series, and compare with LHM 4.1.
    5. Evaluate the LHM 4.1 assessment criteria per (category, P95 class).
    6. Write an Excel file with statistics and assessments.
    7. Write a GeoPackage for use in the HTML viewer.

    Parameters
    ----------
    gpkg_koppellaag
        Path to the GeoPackage containing the coupling layer.
    layer_naam
        Layer name in the GeoPackage, e.g. ``'koppeling_lhm4_1_reeksen'``.
    model_folder
        Root directory of the Ribasim model; decade time series are read from
        ``{model_folder}/results/tijdreeksen/``.
    meas_folder
        Folder with measurement CSV files (Metingen_aanvoer/afvoer_dag_totaal.csv).
    lhm41_folder
        Folder containing the LHM 4.1 decade CSV files.
    criteria_lhm41
        Assessment criteria per (category, P95 class). Default: internal
        ``_CRITERIA_LHM41_DEFAULT``.
    output_path
        Output path for the Excel file. Default:
        ``{model_folder}/results/Validatie_criteria_lhm4_1.xlsx``.
    LHM41_TEKEN_CORRECTIE
        Optional sign correction per CSV filename (dict mapping filename to factor).
        Default None (no corrections applied).
    """
    _CRITERIA_LHM41_DEFAULT = {
        ("Afvoer", ">=5"): [
            ("NSE", 0.2, 80, "NSE > 0.2"),
            ("NSE", 0.5, 60, "NSE > 0.5"),
            ("CumJaar", 25, 80, "Cum. jaarafvoer dif. < 25%"),
        ],
        ("Afvoer", "<5"): [
            ("NSE", 0.2, 80, "NSE > 0.2"),
            ("NSE", 0.5, 60, "NSE > 0.5"),
            ("CumJaar", 33, 80, "Cum. jaarafvoer dif. < 33%"),
        ],
        ("Aanvoer", ">=5"): [
            ("NSE", 0.2, 80, "NSE > 0.2"),
            ("NSE", 0.5, 60, "NSE > 0.5"),
            ("CumZomer", 25, 80, "Cum. zomer aanvoer dif. < 25%"),
        ],
        ("Aanvoer", "<5"): [
            ("NSE", 0.2, 80, "NSE > 0.2"),
            ("NSE", 0.5, 60, "NSE > 0.5"),
            ("CumZomer", 50, 80, "Cum. zomer aanvoer dif. < 50%"),
        ],
    }

    if criteria_lhm41 is None:
        criteria_lhm41 = _CRITERIA_LHM41_DEFAULT
    if output_path is None:
        output_path = Path(model_folder) / "results" / "Validatie_criteria_lhm4_1.xlsx"

    ts_root = Path(model_folder) / "results" / "tijdreeksen"

    # ── 1. Laad koppellaag ────────────────────────────────────────────────────
    print("Laden koppellaag...")
    gdf = gpd.read_file(gpkg_koppellaag, layer=layer_naam)
    ontbrekend = {"MeetreeksC", "Aan/Af", "Waterschap", "LHM_4_1_csv"} - set(gdf.columns)
    if ontbrekend:
        raise ValueError(f"Kolommen ontbreken in koppellaag: {ontbrekend}")
    print(f"  {len(gdf)} rijen geladen.")

    # ── 2. Laad metingen voor P95-classificatie ───────────────────────────────
    print("Laden metingen...")
    measurements = LoadMeasurements(meas_folder)

    # ── 3. Per locatie: decade-tijdreeks + statistieken Ribasim vs. meting ───
    print("Berekenen statistieken per locatie (Ribasim vs. meting)...")
    locatie_resultaten = []

    # Mapping
    _LHM41_AANAF_NAAR_CATEGORIE = {
        "Afvoer": "Afvoer",
        "Aanvoer": "Aanvoer",
        "Aan&Af": "Afvoer",
    }

    for rij in gdf.to_dict("records"):
        meetreeks_c = rij["MeetreeksC"]
        aan_af = rij["Aan/Af"]
        waterschap = rij["Waterschap"]
        lhm41_csv = rij["LHM_4_1_csv"]
        categorie = _LHM41_AANAF_NAAR_CATEGORIE.get(aan_af, "Afvoer")
        p95_klasse = _lhm41_bereken_p95_klasse(measurements, meetreeks_c, aan_af)
        fig_name = _sanitize_filename(meetreeks_c)

        df_dec = _lhm41_laad_decade_tijdreeks(ts_root, waterschap, fig_name)
        if df_dec is None or df_dec.dropna(subset=["meting", "Ribasim"]).empty:
            print(f"  Geen bruikbare decade-data voor {meetreeks_c}, overgeslagen.")
            continue

        stats_rib = _lhm41_bereken_statistieken(df_dec, "Ribasim", "meting")

        locatie_resultaten.append(
            {
                "MeetreeksC": meetreeks_c,
                "Waterschap": waterschap,
                "Aan/Af": aan_af,
                "Categorie": categorie,
                "P95_klasse": p95_klasse,
                "LHM_4_1_csv": lhm41_csv,
                "df_dec": df_dec,
                "stats_rib": stats_rib,
            }
        )

    print(f"  {len(locatie_resultaten)} locaties verwerkt.")

    # ── 4. Groepeer op LHM_4_1_csv: sommeer + vergelijk met LHM 4.1 ─────────
    print("Berekenen statistieken per groep (LHM 4.1 vs. meting)...")
    groep_resultaten: list[dict[str, Any]] = []

    groepen: dict[str, list] = defaultdict(list)
    for loc in locatie_resultaten:
        csv_naam = str(loc["LHM_4_1_csv"]).strip()
        if csv_naam and csv_naam.lower() != "nan":
            groepen[csv_naam].append(loc)

    # Meetreeksen waarvoor NaN in de meting "geen stroming in deze richting" betekent
    # (aanvoer/afvoer gesplitst) en dus als 0 mag worden meegeteld in de som.
    _FILLNA_ZERO_MEETREEKSEN = {"Ericasluis_vechtstromen_Aanvoer", "Ericasluis_vechtstromen_Afvoer"}

    for csv_naam, locs in groepen.items():
        datum_index = locs[0]["df_dec"]["Datum"].values
        n = len(locs)
        rib_df = pd.concat(
            [loc["df_dec"].set_index("Datum")["Ribasim"].reindex(datum_index) for loc in locs],
            axis=1,
        )
        met_df = pd.concat(
            [loc["df_dec"].set_index("Datum")["meting"].reindex(datum_index) for loc in locs],
            axis=1,
        )

        meetreeksen_in_groep = {loc["MeetreeksC"] for loc in locs}
        fillna_zero = bool(meetreeksen_in_groep & _FILLNA_ZERO_MEETREEKSEN)

        if fillna_zero:
            # NaN = geen stroming in deze richting → behandel als 0
            ribasim_som = rib_df.fillna(0).sum(axis=1, min_count=1).values
            meting_som = met_df.fillna(0).sum(axis=1, min_count=1).values
        else:
            # NaN = ontbrekende data → som alleen als alle locaties data hebben
            ribasim_som = rib_df.sum(axis=1, min_count=n).values
            meting_som = met_df.sum(axis=1, min_count=n).values

        df_som = pd.DataFrame(
            {
                "Datum": datum_index,
                "Ribasim_som": ribasim_som,
                "meting_som": meting_som,
            }
        )

        df_lhm = _lhm41_laad_csv(lhm41_folder, csv_naam, LHM41_TEKEN_CORRECTIE)
        if df_lhm is None:
            continue
        df_merged = df_som.merge(df_lhm, on="Datum", how="left")

        categorie = locs[0]["Categorie"]
        p95_klasse = _lhm41_bereken_p95_klasse_som(measurements, locs)
        if len(locs) > 1:
            individueel = [loc_["P95_klasse"] for loc_ in locs]
            if any(k != p95_klasse for k in individueel):
                namen = [loc_["MeetreeksC"] for loc_ in locs]
                print(
                    f"  P95-klasse gewijzigd na optelling voor {csv_naam}: "
                    f"individueel {individueel} → gecombineerd '{p95_klasse}' "
                    f"({', '.join(namen)})"
                )
        stats_lhm = _lhm41_bereken_statistieken(df_merged, "LHM41", "meting_som")
        stats_rib_groep = _lhm41_bereken_statistieken(df_merged, "Ribasim_som", "meting_som")

        fig_naam = _sanitize_filename(Path(csv_naam).stem)
        titel = ", ".join(loc_["MeetreeksC"] for loc_ in locs)
        fig_folder = Path(model_folder) / "results" / "figures_lhm4_1_vergelijking"
        _lhm41_plot_vergelijking(
            df_merged,
            titel,
            fig_folder,
            fig_naam,
            stats_rib=stats_rib_groep,
            stats_lhm=stats_lhm,
            categorie=categorie,
            p95_klasse=p95_klasse,
            criteria_lhm41=criteria_lhm41,
        )

        groep_resultaten.append(
            {
                "LHM_4_1_csv": csv_naam,
                "MeetreeksC": ", ".join(loc_["MeetreeksC"] for loc_ in locs),
                "Waterschap": locs[0]["Waterschap"],
                "Categorie": categorie,
                "P95_klasse": p95_klasse,
                "fig_naam": fig_naam,
                "locs": locs,
                "stats_rib": stats_rib_groep,
                "stats_lhm": stats_lhm,
            }
        )

    print(f"  {len(groep_resultaten)} groepen verwerkt.")

    # ── 5. Toetsing per (Categorie, P95_klasse) ───────────────────────────────
    print("Evalueren toetsingscriteria...")

    def _maak_toetsing_df(resultaten: list, stats_sleutel: str, criteria_lhm41: dict) -> pd.DataFrame:
        per_cat: dict[tuple, list] = defaultdict(list)
        for res in resultaten:
            per_cat[(res["Categorie"], res["P95_klasse"])].append(res[stats_sleutel])
        rijen = []
        for (cat, klasse), stats_lijst in sorted(per_cat.items()):
            rijen.extend(
                {"Categorie": cat, "P95_klasse": klasse, **tr}
                for tr in _lhm41_toets_locaties(stats_lijst, cat, klasse, criteria_lhm41)
            )
        return pd.DataFrame(rijen) if rijen else pd.DataFrame()

    df_toets_rib = _maak_toetsing_df(groep_resultaten, "stats_rib", criteria_lhm41)
    df_toets_lhm = _maak_toetsing_df(groep_resultaten, "stats_lhm", criteria_lhm41)

    # ── 6. Statistieken-overzicht ─────────────────────────────────────────────
    def _stats_rij(s: dict, prefix: str) -> dict:
        rij = {
            f"{prefix}_NSE": round(s.get("NSE", np.nan), 3),
            f"{prefix}_RelBias": round(s.get("RelBias", np.nan), 1),
            f"{prefix}_mean_obs_m3s": round(s.get("mean_obs", np.nan), 4),
            f"{prefix}_mean_mod_m3s": round(s.get("mean_sim", np.nan), 4),
            f"{prefix}_CumJaar_gem": round(s.get("CumJaar", np.nan), 1),
            f"{prefix}_CumJaar_totaal": round(s.get("CumJaar_totaal", np.nan), 1),
            f"{prefix}_CumJaar_obs_gem_Mm3": round(s.get("CumJaar_obs_gem_Mm3", np.nan), 3),
            f"{prefix}_CumJaar_mod_gem_Mm3": round(s.get("CumJaar_mod_gem_Mm3", np.nan), 3),
            f"{prefix}_CumJaar_max_pct": round(s.get("CumJaar_max_pct", np.nan), 1),
            f"{prefix}_CumJaar_max_jaar": s.get("CumJaar_max_jaar", np.nan),
            f"{prefix}_CumZomer_gem": round(s.get("CumZomer", np.nan), 1),
            f"{prefix}_CumZomer_totaal": round(s.get("CumZomer_totaal", np.nan), 1),
            f"{prefix}_CumZomer_obs_gem_Mm3": round(s.get("CumZomer_obs_gem_Mm3", np.nan), 3),
            f"{prefix}_CumZomer_mod_gem_Mm3": round(s.get("CumZomer_mod_gem_Mm3", np.nan), 3),
            f"{prefix}_CumZomer_max_pct": round(s.get("CumZomer_max_pct", np.nan), 1),
            f"{prefix}_CumZomer_max_jaar": s.get("CumZomer_max_jaar", np.nan),
        }
        for jaar, nse in sorted(s.get("NSE_per_jaar", {}).items()):
            rij[f"{prefix}_NSE_{jaar}"] = round(nse, 3)
        for jaar, afwijk in sorted(s.get("CumJaar_per_jaar", {}).items()):
            rij[f"{prefix}_CumJaar_{jaar}"] = round(afwijk, 1)
        for jaar, afwijk in sorted(s.get("CumZomer_per_jaar", {}).items()):
            rij[f"{prefix}_CumZomer_{jaar}"] = round(afwijk, 1)
        return rij

    df_locaties = pd.DataFrame(
        [
            {
                "LHM_4_1_csv": g["LHM_4_1_csv"],
                "MeetreeksC": g["MeetreeksC"],
                "Waterschap": g["Waterschap"],
                "Categorie": g["Categorie"],
                "P95_klasse": g["P95_klasse"],
                **_stats_rij(g["stats_rib"], "Rib"),
            }
            for g in groep_resultaten
        ]
    )

    df_groepen = pd.DataFrame(
        [
            {
                "LHM_4_1_csv": g["LHM_4_1_csv"],
                "MeetreeksC": g["MeetreeksC"],
                "Categorie": g["Categorie"],
                "P95_klasse": g["P95_klasse"],
                **_stats_rij(g["stats_lhm"], "LHM41"),
            }
            for g in groep_resultaten
        ]
    )

    # ── 7. Schrijf Excel ──────────────────────────────────────────────────────
    print(f"Schrijven Excel: {output_path}")
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)

    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        if not df_locaties.empty:
            df_locaties.to_excel(writer, sheet_name="Statistieken_Ribasim", index=False)
        if not df_groepen.empty:
            df_groepen.to_excel(writer, sheet_name="Statistieken_LHM41", index=False)
        if not df_toets_rib.empty:
            df_toets_rib.to_excel(writer, sheet_name="Toetsing_Ribasim", index=False)
            _lhm41_kleur_toetsing(writer.sheets["Toetsing_Ribasim"], df_toets_rib)
        if not df_toets_lhm.empty:
            df_toets_lhm.to_excel(writer, sheet_name="Toetsing_LHM41", index=False)
            _lhm41_kleur_toetsing(writer.sheets["Toetsing_LHM41"], df_toets_lhm)

    # ── 8. GeoPackage wegschrijven voor HTML-viewer ───────────────────────────
    print("GeoPackage wegschrijven voor HTML-viewer...")
    geom_lookup = {
        meetreeks: geometry
        for meetreeks, geometry in zip(gdf["MeetreeksC"], gdf["geometry"], strict=True)
        if geometry is not None
    }

    gpkg_records = []
    for res in groep_resultaten:
        geom = None
        for loc in res["locs"]:
            geom = geom_lookup.get(loc["MeetreeksC"])
            if geom is not None:
                break
        if geom is None:
            continue

        fig_naam = res["fig_naam"]
        s_rib = res["stats_rib"]
        s_lhm = res["stats_lhm"]

        def _r(val, dec=2):
            return round(float(val), dec) if val is not None and not np.isnan(float(val)) else None

        gpkg_records.append(
            {
                "koppelinfo": res["MeetreeksC"],
                "MeetreeksC": res["MeetreeksC"],
                "Waterschap": res["Waterschap"],
                "Categorie": res["Categorie"],
                "P95_klasse": res["P95_klasse"],
                "LHM_4_1_csv": res["LHM_4_1_csv"],
                "NSE_rib": _r(s_rib.get("NSE")),
                "CumJaar_rib": _r(s_rib.get("CumJaar"), 1),
                "CumZomer_rib": _r(s_rib.get("CumZomer"), 1),
                "RelBias_rib": _r(s_rib.get("RelBias"), 1),
                "NSE_lhm": _r(s_lhm.get("NSE")),
                "CumJaar_lhm": _r(s_lhm.get("CumJaar"), 1),
                "CumZomer_lhm": _r(s_lhm.get("CumZomer"), 1),
                "RelBias_lhm": _r(s_lhm.get("RelBias"), 1),
                "figure_path": f'<img src="../figures_lhm4_1_vergelijking/{fig_naam}.png" width=400 height=300>',
                "QGIS_map_tip": f"figures_lhm4_1_vergelijking/{fig_naam}.png",
                "geometry": geom,
            }
        )

    if gpkg_records:
        gdf_out = gpd.GeoDataFrame(gpkg_records, geometry="geometry", crs=gdf.crs)
        gpkg_out = Path(model_folder) / "results" / "Validatie_resultaten_lhm41.gpkg"
        gdf_out.to_file(gpkg_out, driver="GPKG", layer="lhm41_vergelijking")
        print(f"  GeoPackage opgeslagen: {gpkg_out} ({len(gdf_out)} groepen)")
    else:
        print("  Geen groepen met geometrie gevonden, GeoPackage niet weggeschreven.")

    print("Klaar.")


# %%

if __name__ == "__main__":
    ########################################################################################################################################
    # Implementatie lokaal voor testen
    cloud = CloudStorage()
    base_koppeltabel = cloud.joinpath("Basisgegevens/resultaatvergelijking/koppeltabel_2026")
    loc_koppeltabel = (
        base_koppeltabel / "Transformed_koppeltabel_versie_rapportage_26062026_Feedback_Verwerkt_HydroLogic.xlsx"
    )
    loc_specifieke_bewerking = base_koppeltabel / "Specifiek_bewerking_versierapportage_26062026.xlsx"

    # waterboard = "RijnenIJssel"
    # waterboard_model_versions = cloud.uploaded_models(authority=waterboard)

    # latest_model_version = sorted(
    #     [i for i in waterboard_model_versions if i.model == waterboard], key=lambda x: getattr(x, "sorter", "")
    # )[-1]

    # model_folder = cloud.joinpath(f"{waterboard}/modellen", latest_model_version.path_string)
    # # toml_naam = "lhm-coupled.toml"
    # toml_naam = "wrij.toml"

    meas_folder = cloud.joinpath("Basisgegevens/resultaatvergelijking/meetreeksen_2026")

    # The run of the coupled model of the pipeline; the tables and figures are written to its results
    model_folder = cloud.joinpath("Rijkswaterstaat/runs/lhm_coupled")
    toml_naam = "lhm_coupled.toml"

    # synchronize paths
    # cloud.synchronize([loc_koppeltabel, loc_specifieke_bewerking, meas_folder, model_folder])

    # validatie_lhm4_1 = os.path.join(base, "Toetsing LHM 4.1", )
    ########################################################################################################################################

    # ── Toetsingscriteria en drempelwaarden ──────────────────────────────────
    # Richtwaarden: Goed = enige klasse (geen Matig); anders Onvoldoende.
    # NSE > 0.4, KGE > 0.5, |Bias| < 15%, P10/P90 binnen ±30%, P25/P75 binnen ±15%.
    CRITERIA_GRENZEN = {
        "Bias": {"Goed": 15.0},
        "NSE": {"Goed": 0.4},
        "KGE": {"Goed": 0.5},
        "P10": {"Goed": 30.0},
        "P25": {"Goed": 15.0},
        "P75": {"Goed": 15.0},
        "P90": {"Goed": 30.0},
    }
    BEOOR_KLEUREN = {
        "Goed": PatternFill(start_color="C6EFCE", end_color="C6EFCE", fill_type="solid"),
        "Matig": PatternFill(start_color="FFEB9C", end_color="FFEB9C", fill_type="solid"),
        "Onvoldoende": PatternFill(start_color="FFC7CE", end_color="FFC7CE", fill_type="solid"),
        "n.v.t.": PatternFill(start_color="D9D9D9", end_color="D9D9D9", fill_type="solid"),
    }
    # 6 kwantitatieve criteria; model voldoet als ≥ MIN_GROEPEN_FRACTIE van de evalueerbare
    # groepen "Goed" is. Groepen waarbij alle criteria "n.v.t." zijn (bijv. lage percentielen
    # bij nul-meting) tellen niet mee in de noemer — de drempel past zich dynamisch aan.
    # NSE én KGE tellen samen als één criterium (tenminste één moet voldoen).
    CRITERIA_GROEPEN = {
        "Bias": {"kolommen": ["Beoor_Bias_dec"], "min_goed": 1},
        "NSE_KGE": {"kolommen": ["Beoor_NSE_dec", "Beoor_KGE_dec"], "min_goed": 1},
        "P10": {"kolommen": ["Beoor_P10_dec"], "min_goed": 1},
        "P25": {"kolommen": ["Beoor_P25_dec"], "min_goed": 1},
        "P75": {"kolommen": ["Beoor_P75_dec"], "min_goed": 1},
        "P90": {"kolommen": ["Beoor_P90_dec"], "min_goed": 1},
    }

    # Dit is dynamische, metingen die P10 of P25 van 0 m3/s hebben kun je geen
    # relatieve afwijking voor bereken, deze critaria worden niet gebruikt maar dan
    # in de beoordeling wil je ook werken met 50% van de te toetsen criteria moet voldoen
    # ipv altijd 3/6 moet voldoen.
    MIN_GROEPEN_FRACTIE = 0.5  # ≥ 50% van de evalueerbare groepen moet Goed zijn

    DREMPEL_HWS = 75.0  # HWS: 75% van locaties moet voldoen

    DREMPEL_REGIONAAL = 50.0  # Regionaal: 50% van locaties moet voldoen

    HWS_WATERSCHAP = "Rijkswaterstaat"

    # Absolute toegestane afwijking voor Bias en percentielen: bij |sim - obs| < drempel altijd Goed
    ABS_DREMPEL_M3S = 0.15

    # Minimale NSE of KGE voordat een toegestane absolute afwijking wordt gehanteerd.
    #  Voorkomt dat locaties met een volledig verkeerde dynamiek (bijv. vlakke nul-meting) toch als Goed worden
    # beoordeeld op basis van een kleine toegestane absolute afwijking.
    ABS_DREMPEL_MIN_DYNAMICA = 0.1

    # ── LHM 4.1-toetsingscriteria ────────────────────────────────────────────
    CRITERIA_LHM41 = {
        ("Afvoer", ">=5"): [
            ("NSE", 0.2, 80, "NSE > 0.2"),
            ("NSE", 0.5, 60, "NSE > 0.5"),
            ("CumJaar", 25, 80, "Cum. jaarafvoer dif. < 25%"),
        ],
        ("Afvoer", "<5"): [
            ("NSE", 0.2, 80, "NSE > 0.2"),
            ("NSE", 0.5, 60, "NSE > 0.5"),
            ("CumJaar", 33, 80, "Cum. jaarafvoer dif. < 33%"),
        ],
        ("Aanvoer", ">=5"): [
            ("NSE", 0.2, 80, "NSE > 0.2"),
            ("NSE", 0.5, 60, "NSE > 0.5"),
            ("CumZomer", 25, 80, "Cum. zomer aanvoer dif. < 25%"),
        ],
        ("Aanvoer", "<5"): [
            ("NSE", 0.2, 80, "NSE > 0.2"),
            ("NSE", 0.5, 60, "NSE > 0.5"),
            ("CumZomer", 50, 80, "Cum. zomer aanvoer dif. < 50%"),
        ],
    }

    # Tekencorrectie per LHM 4.1 CSV-bestand (-1 als tekenconventie verschilt van Ribasim/meting)
    # LHM41_TEKEN_CORRECTIE: dict[str, float] = {
    #     "Aanvoer Gemaal Winsemius_LHM_reeks.csv": -1.0,
    #     "KW218243_unknown": -1.0,
    #     "Stuvers": -1.0,
    #     "Hedel": -1.0,
    #     "Blauwesluis": -1.0,
    #     "Rijcksche Sluis": -1.0,
    #     "Pannerling": -1.0,
    #     "Landweijer": -1.0,
    #     "Teersesluis": -1.0,
    #     "Weurt": -1.0,
    # }

    LHM41_TEKEN_CORRECTIE: dict[str, float] = {
        "Aanvoer Gemaal Winsemius_LHM_reeks.csv": -1.0,
        "Districts aanvoer de BaanBreker_LHM_reeks.csv": -1.0,
        "Districts aanvoer Bloemers en Quarles van Ufford_LHM_reeks.csv": -1.0,
        "Aanvoer Doornenburg_LHM_reeks.csv": -1.0,
        "Aanvoer Gemaal Dolk_LHM_reeks.csv": -1.0,
    }

    RUN_COMPARE = True
    RUN_EXTRA_INFO = True
    RUN_EINDBEOORDELING = True
    RUN_LHM41 = True

    RUN_HTML_VIEWER = True
    # Dit gaat nog niet ivm hoeveelheid links, polygons en nodes in modellen
    model_gpkg_in_html = None
    # Als we ook resultaten vanuit LHM4.1 kunnen we deze laag wel of niet tonen in html viewer
    #!!!TODO: Draai hiervoor eerst notebooks/observations/analyse_lhm41_vergelijking
    include_lhm41_html = RUN_LHM41
    # Als we ook fracties kunnen plotten en tonen in html viewer
    include_fractie_html = True

    RUN_UPLOAD = False

    # Dubbele locaties niet meenemen in de validatie anders ga je locaties
    # dubbel mee nemen in de beoordeling
    EXCLUDE_MEETREEKS = [
        "Dorkwerd HenA",  # Zelfde meting beschikbaar als Dorkwerd Noorderzijlvest
        "Inlaatwerk Blokzijl. totaal debiet",  # Zelfde meting beschikbaar als Inlaatwerk Blokzijl. debiet (schuif 1 + schuif 2)
        "Gaarkeuken wetterskip",  # Zelfde meting beschikbaar als Gaarkeuken Noorderzijlvest,
        # gemaal dolk als MeetreeksC: "gem Dolk" en "Dolk HRR". Beschikbare meetreeksen
        # Verschillen dus we behouden beide.
        "Beuningen, H.A. van",  # reeks lijkt niet te kloppen volgens WSRL
        "Jongh, H.C. de",  # meetreeks is onjuist, de gemaaldebieten ontbreken in de som van de kanalen. Alleen de vrije uitlaten zitten in de reeks.
        "HD Louwes Noorderzijlvest",  # Voor validatieperiode onrealistische reeks
        "Volenbeek",  # Voor validatieperiode onrealistische reeks
        "Barneveldse Beek",  # Voor validatieperiode onrealistische reeks
        "Hierdense Beek ValleiEnVeluwe",  # Voor wat betreft de Hierdense Beek is het systeem een aantal jaar geleden flink op de schop gegaan.
        # Hierdoor is de afvoer uit het gebied wezenlijk veranderd, dus het zou goed zijn om een
        #  recentere periode door te rekenen om daar een vergelijking van te kunnen maken.
        "Linde, WF afvoer/aanvoer",  # Niet gebruiken omdat niet specifiek aan een punt in het model is te koppelen (feedback formulier Wetterskip)
        "KGM00597_P001",  # ligt over validatie periode continue op 0
        "KGM00597_P002",  # ligt over validatie periode continue op 0
        "Zandkes",  # ligt over validatie periode continue op 0
        "KW1043_stuw",  # Meting kent over validatieperiode meerdere uitschieters, niet beschouwen
        "Vliegveld Bergen",  # Meting ligt vrijwel over hele validatie periode op 0
        "Hevel Kadoelen. totaal debiet",  # ligt over validatie periode continue op 0 kan geen NSE worden berekend
    ]

    # Over de validatieperiode willen we dat er minimaal 50% coverage is van de meetreeksC
    # In de criteria wordt wel rekening gehouden met dat de criteria worden bereken alleen op niet nan waarden
    # alleen metingen waarvoor heel veel data mist willen we liever niet beschouwen. In de post-processing
    # worden uitegesloten metingen geprint dus er kan gecontroleert worden welke worden uitgesloten.
    MIN_COVERAGE = 50

    # ── Verwerk meetreeksen, bereken statistieken, schrijf figuren/geopackages/Excel ──
    if RUN_COMPARE:
        CompareOutputMeasurements(
            loc_koppeltabel=loc_koppeltabel,
            loc_specifics=loc_specifieke_bewerking,
            meas_folder=meas_folder,
            model_folder=model_folder,
            toml_file=toml_naam,
            filetype="flow",
            criteria_grenzen=CRITERIA_GRENZEN,
            beoor_kleuren=BEOOR_KLEUREN,
            abs_drempel=ABS_DREMPEL_M3S,
            abs_drempel_min_dynamica=ABS_DREMPEL_MIN_DYNAMICA,
            criteria_groepen=CRITERIA_GROEPEN,
            min_groepen_fractie=MIN_GROEPEN_FRACTIE,
            exclude_meetreeks=EXCLUDE_MEETREEKS,
            min_coverage=MIN_COVERAGE,
            save_results_combined=True,
            output_is_feather=False,
            output_is_nc=True,
            resample_to_daily=True,
        )
    else:
        print(
            "LET OP: RUN_COMPARE is uitgeschakeld. De overige stappen (RUN_EXTRA_INFO, "
            "RUN_EINDBEOORDELING, RUN_LHM41, RUN_HTML_VIEWER) vereisen dat "
            "CompareOutputMeasurements al eerder succesvol is gedraaid."
        )

    # ── Voeg debiet_klasse_extreem toe aan bestaande geopackages ──
    if RUN_EXTRA_INFO:
        ExtraInfoToevoegenAllData(
            loc_koppeltabel=loc_koppeltabel,
            meas_folder=meas_folder,
            model_folder=model_folder,
            stat_cols=("abs_q95", "abs_q05"),
            threshold=5,
            new_col="P95_P05_alle_beschikbare_data",
            mode="any",
            above_operator=">=",
        )

    # ── Eindbeoordeling op basis van weggeschreven Validatie_criteria.xlsx ──
    if RUN_EINDBEOORDELING:
        validatie_xlsx = Path(model_folder) / "results" / "Validatie_criteria.xlsx"
        eindbeoordeling_xlsx = Path(model_folder) / "results" / "Eindbeoordeling_model.xlsx"
        BerekenModelEindbeoordeling(
            validatie_xlsx=validatie_xlsx,
            output_xlsx=eindbeoordeling_xlsx,
            criteria_groepen=CRITERIA_GROEPEN,
            min_groepen_fractie=MIN_GROEPEN_FRACTIE,
            drempel_hws=DREMPEL_HWS,
            drempel_regionaal=DREMPEL_REGIONAAL,
            hws_waterschap=HWS_WATERSCHAP,
            beoor_kleuren=BEOOR_KLEUREN,
        )

    # ── LHM 4.1-paden ────────────────────────────────────────────────────────
    lhm41_folder = cloud.joinpath("Basisgegevens/resultaatvergelijking/LHM4_1_reeksen")
    gpkg_koppellaag = cloud.joinpath(
        "Basisgegevens/resultaatvergelijking/Koppeltabel_LHM4_1/Koppeltabel_met_toegevoegde_data_v28_04_2026.gpkg"
    )
    lhm41_layer_naam = "koppeling_lhm4_1_reeksen"
    if RUN_LHM41:
        cloud.synchronize([gpkg_koppellaag])
        # cloud.synchronize([lhm41_folder, gpkg_koppellaag])
        AnalyseLHM41Vergelijking(
            gpkg_koppellaag=gpkg_koppellaag,
            layer_naam=lhm41_layer_naam,
            model_folder=model_folder,
            meas_folder=meas_folder,
            lhm41_folder=lhm41_folder,
            criteria_lhm41=CRITERIA_LHM41,
            LHM41_TEKEN_CORRECTIE=LHM41_TEKEN_CORRECTIE,
        )

    # ── HTML-viewer genereren op basis van weggeschreven geopackages ──
    if RUN_HTML_VIEWER:
        CreateHTMLViewer(
            model_folder=model_folder,
            model_gpkg=model_gpkg_in_html,
            include_lhm41=include_lhm41_html,
            include_fractie=include_fractie_html,
        )
        # CreateHTMLViewer(model_folder=model_folder, model_gpkg=None, include_lhm41=True)

    # ── Upload resultaten naar de cloud ──
    #!TODO: nog niet getest
    # if RUN_UPLOAD:
    #     results = Path(model_folder) / "results"
    #     for gpkg in [
    #         "Validatie_resultaten_all.gpkg",
    #         "Validatie_resultaten_dec_all.gpkg",
    #         "Validatie_resultaten.gpkg",
    #         "Validatie_resultaten_dec.gpkg",
    #     ]:
    #         gpkg_path = results / gpkg
    #         if gpkg_path.exists():
    #             cloud.upload_file(gpkg_path)
    #     for xlsx in ["Validatie_criteria.xlsx", "Eindbeoordeling_model.xlsx"]:
    #         xlsx_path = results / xlsx
    #         if xlsx_path.exists():
    #             cloud.upload_file(xlsx_path)
    #     figures_path = results / "figures"
    #     if figures_path.exists():
    #         cloud.upload_content(figures_path)
    #     html_path = results / "Validatieresultaten_HTML"
    #     if html_path.exists():
    #         cloud.upload_content(html_path)

# %%
