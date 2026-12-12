"""Compare runs of the coupled model with the LHM, at the locations of the validation of its surface water.

    pixi run compare-lhm [--base <commit>] [--head <commit>] [--output <csv>] > comparison.md

In the LHM the surface water is computed by Mozart and the distribution model DM, which Ribasim replaces. The
validation of LHM 4.1 (HKV, Validatie LHM 4.1 oppervlaktewater, 2021) compares its discharge and water supply per
decade with measurements. `compare_lhm` repeats that test on the same measurements, for the LHM and for a model run,
so that it shows where the run is better than the LHM and where it is behind. The command writes it as Markdown, for
the run in the working tree or that of `--head`, and with `--base` also how that run differs from an earlier one.
Runs at a commit are read like `ribasim_nl.run_comparison` does.

The locations, their measurement series and their series of the LHM come from the koppeltabel of that validation.
The measurement series are those of the Observation nodes with the same name and direction, see
`ribasim_nl.observations`, with the simulated flow rate of `ribasim_nl.goodness_of_fit.observed_and_simulated`.

The koppeltabel and the series of the LHM are not part of the pipeline: they are downloaded from the cloud storage
when missing. Only series of `LHM_VERSION` are available. For a later version, put its series per decade in a folder
like `LHM_SERIES_DIR`, with the file names of the koppeltabel, and change these constants.
"""

import argparse
import sqlite3
from contextlib import closing
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd

from ribasim_nl.cloud import CloudStorage
from ribasim_nl.goodness_of_fit import observed_and_simulated, read_table
from ribasim_nl.observations import RESULTAATVERGELIJKING
from ribasim_nl.run_comparison import BASIN_RESULTS, DATABASE, FLOW_RESULTS, fetch, markdown_table
from ribasim_nl.settings import settings
from ribasim_nl.webmap_local import resolve_commit

LHM_VERSION = "4.3"
LHM_DIR = settings.ribasim_nl_data_dir / "Basisgegevens/LHM/4.3"
# The locations of the validation of LHM 4.1, with the file name of the series of the LHM of each
LHM_COUPLING = RESULTAATVERGELIJKING / "Koppeltabel_LHM4_1/Koppeltabel_met_toegevoegde_data_v28_04_2026.gpkg"
LHM_COUPLING_LAYER = "koppeling_lhm4_1_reeksen"
LHM_SERIES_DIR = RESULTAATVERGELIJKING / "LHM4_3_reeksen"
LHM_SERIES_SUFFIX = "_LHM_reeks.csv"
# The water balance of Mozart per district and decade, see `scripts/lhm_surface_water_results.py`
MOZART_DISTRICT_BALANCE = LHM_DIR / "mozart/results/district_balance.parquet"

# The direction of a location that is water supply, which is tested over the summer half year
SUPPLY = "Aanvoer"
SUMMER_MONTHS = (4, 9)  # April through September
# Locations with a larger mean measured flow [m3/s] are tested as large
LARGE_FLOW = 5.0
# The largest deviation of the total flow [%] that passes the test, by (supply, large)
DEVIATION_LIMITS = {(False, True): 25.0, (False, False): 33.0, (True, True): 25.0, (True, False): 50.0}
# The scores of a year are limited to these, so that one year does not dominate the mean of a location
MIN_NSE = -1.0
MAX_DEVIATION = 500.0  # %
# A year is scored if it has at least this fraction of its 36 decades, or of the 18 of its summer
MIN_DECADE_FRACTION = 0.75


def decade_means(series: pd.Series) -> pd.Series:
    """The mean of a series per decade, by its first day: the 1st, 11th and 21st of each month."""
    time = pd.DatetimeIndex(series.index)
    day = np.minimum((time.day - 1) // 10, 2) * 10 + 1
    decade = pd.to_datetime(pd.DataFrame({"year": time.year, "month": time.month, "day": day}))
    return series.groupby(decade.to_numpy()).mean()


def validation_scores(observed: pd.Series, modelled: pd.Series, supply: bool) -> dict[str, float]:
    """Score modelled against observed flows per decade, as in the validation of LHM 4.1.

    The Nash-Sutcliffe efficiency and the deviation of the total flow [%] are computed per year and averaged over
    the years, with an efficiency of at least `MIN_NSE` and a deviation of at most `MAX_DEVIATION`. Supply is scored
    over the summer half year. Years with too few decades, see `MIN_DECADE_FRACTION`, with a constant observed flow or
    without a total observed flow are left out; without any year the scores are NaN.
    """
    both = pd.concat({"observed": observed, "modelled": modelled}, axis=1, join="inner").dropna()
    time = pd.DatetimeIndex(both.index)
    decades = 36
    if supply:
        first, last = SUMMER_MONTHS
        both = both[(time.month >= first) & (time.month <= last)]
        time = pd.DatetimeIndex(both.index)
        decades = 3 * (last - first + 1)
    nse, deviation = [], []
    for _, year in both.groupby(time.year):
        o, m = year["observed"], year["modelled"]
        if len(year) < MIN_DECADE_FRACTION * decades or o.std() == 0 or o.sum() == 0:
            continue
        nse.append(max(MIN_NSE, 1 - ((m - o) ** 2).sum() / ((o - o.mean()) ** 2).sum()))
        deviation.append(min(MAX_DEVIATION, abs(m.sum() - o.sum()) / abs(o.sum()) * 100))
    if not nse:
        return {"years": 0.0, "nse": np.nan, "deviation": np.nan}
    return {"years": float(len(nse)), "nse": float(np.mean(nse)), "deviation": float(np.mean(deviation))}


def read_lhm_series(path: Path) -> pd.Series:
    """Read a series of the LHM [m3/s] per decade, by the first day of the decade."""
    table = pd.read_csv(path, header=0, names=["time", "flow_rate"], parse_dates=["time"])
    series = pd.to_numeric(table.set_index("time")["flow_rate"], errors="coerce")
    assert series.index.is_unique, f"Duplicate decades in {path.name}"
    return series


def location_flow(flows: list[pd.Series], supply: list[bool]) -> pd.Series:
    """The flow of a location, on the days that all its series have a value.

    It is the sum of the series, but for a location with both supply and discharge series the net flow, discharge
    minus supply.
    """
    assert len(flows) == len(supply) > 0, "A location has one or more series"
    net = len(set(supply)) > 1
    signed = [-flow if net and is_supply else flow for flow, is_supply in zip(flows, supply, strict=True)]
    return pd.concat(signed, axis=1, sort=True).sum(axis=1, min_count=len(flows)).dropna()


def compare_lhm(
    database: Path,
    results_dir: Path,
    coupling_path: Path = LHM_COUPLING,
    series_dir: Path = LHM_SERIES_DIR,
) -> pd.DataFrame:
    """Score the LHM and a model run at the locations of the validation of the LHM, see `validation_scores`.

    The flow of a location with multiple measurement series is that of `location_flow`; a net flow is tested like
    discharge. Both models are scored on the decades with a measurement and a value of both. Some series of the LHM
    have the opposite sign of the measurement, mainly for supply; a series of the LHM with a mean of the opposite
    sign is negated, which favours the LHM where its flow is in the wrong direction. Locations of which a measurement
    series is not that of a linked Observation node are not scored, `missing` names these series. At a location
    without a series of the LHM only the model run is scored.

    :return: a table by location, with the mean flows [m3/s] over the scored months, and the scores of both models
    """
    coupling = gpd.read_file(coupling_path, layer=LHM_COUPLING_LAYER, ignore_geometry=True)
    with closing(sqlite3.connect(database)) as con:
        direction = read_table(con, "Node", "node_id, meta_aan_af").set_index("node_id")["meta_aan_af"].to_dict()
    series = {}
    for s in observed_and_simulated(database, results_dir):
        if s.variable == "flow_rate":
            key = (s.name, direction[s.node_id])
            assert key not in series, f"Multiple Observation nodes of {key}"
            series[key] = s

    rows = []
    for csv_name, group in coupling.groupby("LHM_4_1_csv"):
        members = list(zip(group["MeetreeksC"], group["Aan/Af"], strict=True))
        supply = all(direction_ == SUPPLY for _, direction_ in members)
        missing = [name for name, direction_ in members if (name, direction_) not in series]
        row: dict[str, object] = {
            "location": str(csv_name).removesuffix(LHM_SERIES_SUFFIX),
            "authority": group["Waterschap"].iloc[0],
            "supply": supply,
            "missing": "; ".join(missing),
        }
        rows.append(row)
        if missing:
            continue
        found = [series[member] for member in members]
        supplies = [direction_ == SUPPLY for _, direction_ in members]
        observed = location_flow([s.observed for s in found], supplies)
        simulated = location_flow([s.simulated for s in found], supplies)
        flows = {"observed": decade_means(observed), "simulated": decade_means(simulated)}
        lhm_path = series_dir / str(csv_name)
        has_lhm = lhm_path.exists()
        if has_lhm:
            flows["lhm"] = read_lhm_series(lhm_path)
        decade = pd.concat(flows, axis=1, join="inner").dropna()
        if supply:
            month = pd.DatetimeIndex(decade.index).month
            decade = decade[(month >= SUMMER_MONTHS[0]) & (month <= SUMMER_MONTHS[1])]
        if decade.empty:
            continue
        if not has_lhm:
            decade["lhm"] = np.nan
        elif decade["lhm"].mean() * decade["observed"].mean() < 0:
            decade["lhm"] = -decade["lhm"]
        scores_lhm = validation_scores(decade["observed"], decade["lhm"], supply)
        scores = validation_scores(decade["observed"], decade["simulated"], supply)
        row |= {
            "large": bool(abs(decade["observed"].mean()) > LARGE_FLOW),
            "years": scores["years"],
            "observed": decade["observed"].mean(),
            "lhm": decade["lhm"].mean(),
            "simulated": decade["simulated"].mean(),
            "nse_lhm": scores_lhm["nse"],
            "nse": scores["nse"],
            "deviation_lhm": scores_lhm["deviation"],
            "deviation": scores["deviation"],
        }
    columns = ["authority", "supply", "missing", "large", "years", "observed", "lhm", "simulated"]
    columns += ["nse_lhm", "nse", "deviation_lhm", "deviation"]
    return pd.DataFrame(rows, columns=["location", *columns]).set_index("location")


def summarize(comparison: pd.DataFrame, supply: bool) -> dict[str, float]:
    """Summarize `compare_lhm` for the supply or the discharge locations.

    The fractions of the scored locations that pass the three tests of the validation of LHM 4.1, an efficiency above
    0.2 and above 0.5 and a deviation within `DEVIATION_LIMITS`, for the model run and for the LHM, and the number of
    locations at which the model run has the better efficiency and the smaller deviation. The validation asks for
    0.8, 0.6 and 0.8 of the locations.
    """
    scored = comparison[comparison["supply"] == supply].dropna(subset=["nse", "nse_lhm"])
    limit = scored["large"].map(lambda large: DEVIATION_LIMITS[supply, bool(large)])
    summary = {"locations": float(len(scored))}
    for suffix in ("", "_lhm"):
        summary[f"nse_above_02{suffix}"] = float((scored[f"nse{suffix}"] > 0.2).mean())
        summary[f"nse_above_05{suffix}"] = float((scored[f"nse{suffix}"] > 0.5).mean())
        summary[f"deviation_within_limit{suffix}"] = float((scored[f"deviation{suffix}"] < limit).mean())
    summary["better_nse"] = float((scored["nse"] > scored["nse_lhm"]).sum())
    summary["better_deviation"] = float((scored["deviation"] < scored["deviation_lhm"]).sum())
    return summary


def download_lhm_series() -> None:
    """Download the koppeltabel and the series of the LHM from the cloud storage, if they are missing."""
    missing = [path for path in (LHM_COUPLING, LHM_SERIES_DIR) if not path.exists()]
    if missing:
        CloudStorage().synchronize(missing)


def compare_run(commit: str | None) -> pd.DataFrame:
    """`compare_lhm` of the run of the coupled model at a commit, or if that is None in the working tree."""
    database = fetch(DATABASE, commit)
    results_dir = fetch(FLOW_RESULTS, commit).parent
    assert fetch(BASIN_RESULTS, commit).parent == results_dir, "The results are in one directory"
    return compare_lhm(database, results_dir)


def summary_table(comparisons: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """The summaries of the runs by label, see `summarize`, with the LHM as the last row of a direction."""
    rows = {}
    for supply, direction in ((False, "discharge"), (True, "supply")):
        summary = {}
        for label, comparison in comparisons.items():
            summary = summarize(comparison, supply)
            rows[direction, label] = {name: value for name, value in summary.items() if not name.endswith("_lhm")}
        # the LHM is scored on the locations of the last run
        rows[direction, f"LHM {LHM_VERSION}"] = {"locations": summary["locations"]} | {
            name.removesuffix("_lhm"): value for name, value in summary.items() if name.endswith("_lhm")
        }
    table = pd.DataFrame.from_dict(rows, orient="index")
    for column in ("locations", "better_nse", "better_deviation"):
        counts = [None if np.isnan(count) else int(count) for count in table[column]]
        table[column] = pd.Series(counts, index=table.index, dtype=object)
    table.index = pd.Index([f"{direction}, {label}" for direction, label in table.index], name="test")
    return table


def report(head: pd.DataFrame, base: pd.DataFrame | None, labels: tuple[str, str]) -> str:
    """Describe `compare_lhm` of a run as Markdown, and how it differs from that of a base run if there is one."""
    base_label, head_label = labels
    comparisons = {head_label: head} if base is None else {base_label: base, head_label: head}
    scored = head.dropna(subset=["nse"]).drop(columns=["missing", "years"])
    scored = scored.sort_values(["supply", "observed"], ascending=False, key=lambda s: s.abs(), kind="stable")
    unlinked = head.loc[head["missing"] != "", ["authority", "missing"]]
    lines = [
        f"## Comparison with LHM {LHM_VERSION}",
        "",
        "Fractions of the locations that pass the tests, and the number at which the run is better than the LHM.",
        "",
        markdown_table(summary_table(comparisons), digits=2),
    ]
    if base is not None:
        columns = ["simulated", "nse", "deviation"]
        both = base[columns].add_suffix("_base").join(head[["authority", "supply", "observed", "lhm", *columns]])
        both = both.dropna(subset=["nse", "nse_base"])
        both["change"] = both["simulated"] - both["simulated_base"]
        changed = both[(both["nse"] - both["nse_base"]).abs().ge(0.01) | both["change"].abs().ge(0.01)]
        changed = changed.sort_values("change", ascending=False, key=lambda s: s.abs(), kind="stable")
        order = ["authority", "supply", "observed", "lhm", "simulated_base", "simulated", "nse_base", "nse"]
        lines += [
            f"### Locations that changed from {base_label} to {head_label}",
            "",
            markdown_table(changed[[*order, "deviation_base", "deviation"]], digits=2),
        ]
    lines += [
        "### Locations",
        "",
        "Mean flows in m3/s over the scored months, the efficiency and the deviation of the total flow in %.",
        "",
        markdown_table(scored, digits=2),
        "### Locations without a linked Observation",
        "",
        markdown_table(unlinked),
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> None:
    """Command line entry point, see the module docstring."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base", help="git revision of a run to compare the run with")
    parser.add_argument("--head", help="git revision of the run, instead of the working tree")
    parser.add_argument("--output", type=Path, help="write the table per location of the run to this CSV file")
    args = parser.parse_args(argv)

    commits = []
    for revision in (args.base, args.head):
        commit = None if revision is None else resolve_commit(revision)
        assert revision is None or commit is not None, f"Unknown git revision {revision}"
        commits.append(commit)
    base_commit, head_commit = commits

    download_lhm_series()
    head = compare_run(head_commit)
    base = None if base_commit is None else compare_run(base_commit)
    if args.output is not None:
        head.to_csv(args.output)
    labels = (
        "" if base_commit is None else base_commit[:7],
        "working tree" if head_commit is None else head_commit[:7],
    )
    print(report(head, base, labels))


if __name__ == "__main__":
    main()
