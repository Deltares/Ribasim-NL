"""Download the daily mean discharge [m3/s] of Flemish gauges from Waterinfo Vlaanderen, with its KiWIS services.

Writes one CSV with a `Datum` column and one column per gauge, a foreign inflow of
`ribasim_nl.transboundary_inflow`. The services need no token. Licence: Modellicentie gratis hergebruik v1.0.

Not a DVC stage: run it to update the measurements, then `pipeline/_preprocess_buitenlandse_aanvoer.py`, and commit the
updated `data/Basisgegevens/BuitenlandseAanvoer.dvc` after `dvc add data/Basisgegevens/BuitenlandseAanvoer`.

Usage: pixi run python scripts/download_waterinfo_vlaanderen.py
"""

import pandas as pd
import requests
from ribasim_nl.transboundary_inflow import INFLOW_DIR

# the first day, and the day after the last, as in scripts/download_waterinfo.py
START, END = "2000-01-01", "2026-12-01"
OUTPUT = INFLOW_DIR / "download" / "WaterinfoVlaanderen.csv"

# the service and its datasource: VMM for the unnavigable streams, HIC for the canals, the Schelde and the Meuse
URLS = {
    "vmm": ("https://download.waterinfo.be/tsmdownload/KiWIS/KiWIS", 1),
    "hic": ("https://waterinfo.vlaanderen.be/tsmhic/KiWIS/KiWIS", 4),
}

# column name: service and ts_id of the series of daily means (DagGem), with the station in the comment. Where a Dutch
# gauge measures a stream at the border, as at Borkel en Schaft, Nekum and Mesch, that series is used instead.
SERIES = {
    "Bovenmark 1 Belgie": ("vmm", "70024042"),  # Minderhout/Mark
    "Kanaal Gent-Terneuzen": ("hic", "119039010"),  # Zelzate Grens B-NL calc/Kl Gent-Terneuzen
    "Schelde": ("hic", "83735010"),  # Schelle calc/Zeeschelde
    "Monsin": ("hic", "92926010"),  # Liege Afwaarts Onverdeeld calc/Meuse, upstream of the Albert Canal
}


def download(source: str, ts_id: str, start: str = START, end: str = END) -> pd.Series:
    """Download the daily mean discharges of a series, from the start day until the end day.

    :param source: the service, a key of URLS
    :param ts_id: the ID of the series in the service
    :param start: the first day
    :param end: the day after the last
    :return: daily mean discharges [m3/s], without the days without a value
    """
    url, datasource = URLS[source]
    params = {
        "service": "kisters",
        "type": "queryServices",
        "request": "getTimeseriesValues",
        "format": "json",
        "datasource": datasource,
        "ts_id": ts_id,
        "from": start,
        "to": (pd.Timestamp(end) - pd.Timedelta(days=1)).strftime("%Y-%m-%d"),
        "returnfields": "Timestamp,Value",
    }
    response = requests.get(url, params=params, timeout=300)
    response.raise_for_status()
    # the stamp of a daily mean is local midnight, so its first 10 characters are the day
    values = {timestamp[:10]: value for timestamp, value in response.json()[0]["data"]}
    discharge = pd.Series(values, dtype=float)
    discharge.index = pd.to_datetime(discharge.index)
    assert discharge.index.is_unique, f"Days with more than one daily mean in series {ts_id}"
    return discharge.dropna()


if __name__ == "__main__":
    df = pd.DataFrame({name: download(source, ts_id) for name, (source, ts_id) in SERIES.items()})
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    df.sort_index().to_csv(OUTPUT, index_label="Datum", date_format="%Y-%m-%d %H:%M:%S")
