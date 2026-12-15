"""Tests for the download of Rijkswaterstaat discharges with ddlpy in scripts/download_waterinfo.py"""

import sys
from pathlib import Path

import ddlpy
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).parent))
from download_waterinfo import SERIES, daily_means, download


def test_daily_means():
    # stamped at the start of the day, then at noon, with the same mean twice on the day where they meet
    time = pd.DatetimeIndex(
        ["2024-12-30 00:00", "2024-12-31 00:00", "2025-01-01 00:00", "2025-01-01 12:00", "2025-01-02 12:00"]
    ).tz_localize("Etc/GMT-1")
    values = [1.0, np.nan, 3.0, 3.0, 4.0]
    measurements = pd.DataFrame({"Meetwaarde.Waarde_Numeriek": values}, index=time)
    expected = pd.Series([1.0, 3.0, 4.0], index=pd.to_datetime(["2024-12-30", "2025-01-01", "2025-01-02"]))
    pd.testing.assert_series_equal(daily_means(measurements), expected, check_names=False, check_index_type=False)


def test_ddlpy():
    """With ddlpy, find the daily mean discharge at Lobith in Waterinfo, and download a week of it."""
    discharge = download(ddlpy.locations(), SERIES["Lobith"], "2018-01-01", "2018-01-08")
    assert discharge.index.equals(pd.date_range("2018-01-01", "2018-01-07", freq="D"))
    # the flood of January 2018, in m3/s
    assert ((discharge > 3000) & (discharge < 8000)).all()
