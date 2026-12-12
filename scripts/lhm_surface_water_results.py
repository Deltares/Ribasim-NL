"""
Prepare the surface water results of an LHM run for `ribasim_nl.lhm_comparison`, and upload them to the cloud storage.

    pixi run python scripts/lhm_surface_water_results.py <dm> <mozart> [--upload]

`<dm>` and `<mozart>` are the run directories of the distribution model DM and of Mozart, as delivered from the LHM
server: `<dm>/output` has the `.mpx` tables of DM and `<mozart>/lswwaterbalans.out` the water balance of Mozart.
The run of LHM 4.3.3 over 2010 through 2019 is in `dm.zip` and `mozart.zip`. This writes, below the data directory:

- `Basisgegevens/LHM/4.3/dm/results`: the `.mpx` tables of DM, as they are.
- `Basisgegevens/LHM/4.3/mozart/results/district_balance.parquet`: the water balance per district and decade in
  m3/s, the sum of that of its LSWs.
- `Basisgegevens/resultaatvergelijking/LHM4_3_reeksen`: the series of the locations of the validation of LHM 4.1,
  with the file names of its koppeltabel, and `sources.csv` with where each series comes from.

The validation has a series of LHM 4.1 per location, but not how it was made. The header of a series is the ID of a
link of DM, the number of a district, or neither. This finds the source of a series by its header and by the fit to
the series of LHM 4.1: the flow of the link, the discharge, supply or net discharge of the district, or else the
discharge of one LSW if that fits very well. Series without a source are left out. Each series has the sign of that
of LHM 4.1.
"""

import argparse
import shutil
from pathlib import Path

import pandas as pd
from ribasim_nl.dm_mozart import read_lsw_balance, read_mpx
from ribasim_nl.lhm_comparison import (
    LHM_DIR,
    LHM_SERIES_DIR,
    LHM_SERIES_SUFFIX,
    MOZART_DISTRICT_BALANCE,
    read_lhm_series,
)
from ribasim_nl.observations import RESULTAATVERGELIJKING

from ribasim_nl import CloudStorage

RUN_START = "2010-01-01"
DM_RESULTS_DIR = LHM_DIR / "dm/results"
DM_LINK_FLOW = "Debieten in het netwerk.mpx"
# The series of LHM 4.1, of which the sources are found
PREVIOUS_SERIES_DIR = RESULTAATVERGELIJKING / "LHM4_1_reeksen"
# One LSW is the source of a series if its discharge has this correlation with it, and a mean within this fraction
MIN_LSW_CORRELATION = 0.995
MAX_LSW_DEVIATION = 0.1
# A source needs this many decades in common with the series of LHM 4.1
MIN_DECADES = 36


def district_flows(balance: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """The discharge, supply and net discharge [m3/s] of each district per decade, from the balance per district."""
    discharge = (-balance["to_dw"]).unstack("district")
    supply = balance["from_dw"].unstack("district")
    return {"district discharge": discharge, "district supply": supply, "district net discharge": discharge - supply}


def correlation(candidate: pd.Series, previous: pd.Series) -> float:
    """The correlation of a candidate series with that of the previous LHM, 0 if it cannot be computed."""
    both = pd.concat([candidate, previous], axis=1, join="inner").dropna()
    if len(both) < MIN_DECADES or (both.std() == 0).any():
        return 0.0
    return float(both.corr().iloc[0, 1])


def find_source(
    header: str,
    previous: pd.Series,
    link_flow: pd.DataFrame,
    districts: dict[str, pd.DataFrame],
    lsw_discharge: pd.DataFrame,
) -> tuple[str, int, pd.Series] | None:
    """The source of a series of the previous LHM, see the module docstring: its kind, its ID and its series."""
    number = int(header) if header.isdigit() else 0
    if number in link_flow.columns:
        return "DM link", number, link_flow[number]
    candidates = {kind: flows[number] for kind, flows in districts.items() if number in flows.columns}
    if candidates:
        kind = max(candidates, key=lambda kind: abs(correlation(candidates[kind], previous)))
        return kind, number, candidates[kind]
    common = lsw_discharge.reindex(previous.dropna().index).dropna(how="all")
    if len(common) < MIN_DECADES:
        return None
    lsw = common.corrwith(previous.reindex(common.index)).idxmax()
    deviation = abs(common[lsw].mean() / previous.reindex(common.index).mean() - 1)
    if correlation(lsw_discharge[lsw], previous) >= MIN_LSW_CORRELATION and deviation <= MAX_LSW_DEVIATION:
        return "LSW discharge", int(lsw), lsw_discharge[lsw]
    return None


def write_series(link_flow: pd.DataFrame, lsw_balance: pd.DataFrame, district_balance: pd.DataFrame) -> pd.DataFrame:
    """Write the series of the locations of the validation, and return the table of their sources."""
    districts = district_flows(district_balance)
    lsw_discharge = (-lsw_balance["to_dw"] - lsw_balance["todownstream"]).unstack("lsw")
    LHM_SERIES_DIR.mkdir(parents=True, exist_ok=True)
    rows = []
    for path in sorted(PREVIOUS_SERIES_DIR.glob(f"*{LHM_SERIES_SUFFIX}")):
        header = str(pd.read_csv(path, nrows=0).columns[1])
        previous = read_lhm_series(path)
        source = find_source(header, previous, link_flow, districts, lsw_discharge)
        row: dict[str, object] = {"series": path.name, "header": header}
        if source is not None:
            kind, number, series = source
            r = correlation(series, previous)
            if r < 0:
                series = -series
            series.rename_axis("Startdate").rename(header).to_csv(LHM_SERIES_DIR / path.name)
            row |= {"source": kind, "id": number, "negated": r < 0, "correlation_previous": round(abs(r), 3)}
        rows.append(row)
    sources = pd.DataFrame(rows).set_index("series")
    sources.to_csv(LHM_SERIES_DIR / "sources.csv")
    return sources


def main() -> None:
    """Command line entry point, see the module docstring."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("dm", type=Path, help="run directory of DM")
    parser.add_argument("mozart", type=Path, help="run directory of Mozart")
    parser.add_argument("--upload", action="store_true", help="upload the results to the cloud storage")
    args = parser.parse_args()

    cloud = CloudStorage()
    cloud.synchronize([PREVIOUS_SERIES_DIR], overwrite=False)

    DM_RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    tables = sorted((args.dm / "output").glob("*.mpx"))
    assert tables, f"No .mpx tables in {args.dm / 'output'}"
    for table in tables:
        shutil.copyfile(table, DM_RESULTS_DIR / table.name)
    link_flow = read_mpx(DM_RESULTS_DIR / DM_LINK_FLOW, RUN_START)

    lsw_balance = read_lsw_balance(args.mozart / "lswwaterbalans.out")
    district_balance = lsw_balance.drop(columns="type").groupby(["time", "district"]).sum()
    MOZART_DISTRICT_BALANCE.parent.mkdir(parents=True, exist_ok=True)
    district_balance.to_parquet(MOZART_DISTRICT_BALANCE)

    sources = write_series(link_flow, lsw_balance, district_balance)
    print(sources["source"].value_counts(dropna=False).to_string())

    if args.upload:
        for directory in (DM_RESULTS_DIR, MOZART_DISTRICT_BALANCE.parent, LHM_SERIES_DIR):
            relative = cloud.relative_path(directory)
            for depth in range(1, len(relative.parts) + 1):
                cloud.create_dir(*relative.parts[:depth])
            cloud.upload_content(directory, overwrite=True)


if __name__ == "__main__":
    main()
