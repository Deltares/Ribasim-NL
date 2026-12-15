"""Download the daily mean discharge [m3/s] of Rijkswaterstaat gauges from Waterinfo, with ddlpy.

Writes one CSV with a `Datum` column and one column per gauge, a foreign inflow of
`ribasim_nl.transboundary_inflow`. The Meuse at Monsin, upstream of the Albert Canal, is not measured by Rijkswaterstaat,
see `scripts/download_waterinfo_vlaanderen.py`.

Not a DVC stage: run it to update the measurements, then `pipeline/_preprocess_buitenlandse_aanvoer.py`, and commit the
updated `data/Basisgegevens/BuitenlandseAanvoer.dvc` after `dvc add data/Basisgegevens/BuitenlandseAanvoer`.

Usage: pixi run python scripts/download_waterinfo.py
"""

import dateutil.rrule
import ddlpy
import pandas as pd
from ribasim_nl.transboundary_inflow import INFLOW_DIR

# the first day, and the day after the last
START, END = "2000-01-01", "2026-12-01"
# the time zone of the stamps of the daily means
TIME_ZONE = "Etc/GMT-1"
OUTPUT = INFLOW_DIR / "download" / "Waterinfo.csv"

# column name: code of the location in the Waterinfo catalog
SERIES = {"Lobith": "lobith.bovenrijn.tolkamer"}


def daily_mean_location(locations: pd.DataFrame, code: str) -> pd.Series:
    """The location of the measured daily mean discharge at a gauge, a row of `ddlpy.locations()`.

    :param locations: the catalog of Waterinfo
    :param code: code of the location
    :return: the location of the series
    """
    location = locations.loc[[code]]
    location = location.loc[
        (location["Grootheid.Code"] == "Q")
        & (location["ProcesType"] == "meting")
        & (location["WaardeBewerkingsMethode.Code"] == "GEM24H")
    ]
    assert len(location) == 1, f"Expected one daily mean discharge at {code}, found {len(location)}"
    return location.iloc[0]


def daily_means(measurements: pd.DataFrame) -> pd.Series:
    """The daily mean discharges of `ddlpy.measurements`, by day, without the days without a value.

    A daily mean is stamped at the start of its day in UTC+1, or at noon in later years: both are stamps of that day.
    Equal means of the day where the two meet are counted once.

    :param measurements: daily means of one location
    :return: daily mean discharges [m3/s]
    """
    values = measurements["Meetwaarde.Waarde_Numeriek"].astype(float)
    time = pd.DatetimeIndex(values.index).tz_convert(TIME_ZONE).tz_localize(None)
    return values.groupby(time.floor("D")).mean().dropna()


def download(locations: pd.DataFrame, code: str, start: str = START, end: str = END) -> pd.Series:
    """Download the daily mean discharges of a gauge, from the start day until the end day.

    :param locations: the catalog of Waterinfo
    :param code: code of the location
    :param start: the first day
    :param end: the day after the last
    :return: daily mean discharges [m3/s]
    """
    location = daily_mean_location(locations, code)
    # ddlpy takes dates without time zone as UTC, and includes the end
    first, after = pd.Timestamp(start, tz=TIME_ZONE), pd.Timestamp(end, tz=TIME_ZONE)
    measurements = ddlpy.measurements(location, first, after - pd.Timedelta(seconds=1), freq=dateutil.rrule.YEARLY)
    return daily_means(measurements)


if __name__ == "__main__":
    locations = ddlpy.locations()
    df = pd.DataFrame({name: download(locations, code) for name, code in SERIES.items()})
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    df.sort_index().to_csv(OUTPUT, index_label="Datum", date_format="%Y-%m-%d %H:%M:%S")
