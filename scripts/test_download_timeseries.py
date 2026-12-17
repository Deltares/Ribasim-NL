"""Connection tests of the downloads of measured timeseries in scripts/"""

import sys
from pathlib import Path

import ddlpy
import pandas as pd

sys.path.insert(0, str(Path(__file__).parent))
import download_waterinfo
import download_waterinfo_vlaanderen


def test_waterinfo():
    """With ddlpy, find the daily mean discharge at Lobith in Waterinfo, and download a week of it."""
    code = download_waterinfo.SERIES["Lobith"]
    discharge = download_waterinfo.download(ddlpy.locations(), code, "2018-01-01", "2018-01-08")
    assert discharge.index.equals(pd.date_range("2018-01-01", "2018-01-07", freq="D"))
    # the flood of January 2018, in m3/s
    assert ((discharge > 3000) & (discharge < 8000)).all()


def test_waterinfo_vlaanderen():
    """With KiWIS, download a week of the daily mean discharge of the Meuse at Monsin from Waterinfo Vlaanderen."""
    source, ts_id = download_waterinfo_vlaanderen.SERIES["Monsin"]
    discharge = download_waterinfo_vlaanderen.download(source, ts_id, "2018-01-01", "2018-01-08")
    assert discharge.index.equals(pd.date_range("2018-01-01", "2018-01-07", freq="D"))
    # the flood of January 2018, in m3/s
    assert ((discharge > 800) & (discharge < 2000)).all()
