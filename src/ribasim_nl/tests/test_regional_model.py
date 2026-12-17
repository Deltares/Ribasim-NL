import numpy as np
import pandas as pd
import pytest
import xarray as xr
from ribasim_nl.regional_model import ENDTIME, LHM_DAY_START, STARTTIME, check_lhm_budgets, read_lhm_budgets


def test_read_lhm_budgets(tmp_path):
    """The LHM days start at LHM_DAY_START, and the day before the start time covers its first hours."""
    time = pd.date_range("2016-12-01", "2020-02-01", freq="D", name="time")
    budgets = xr.Dataset({"precipitation_mmd": ("time", np.arange(len(time), dtype=float))}, coords={"time": time})
    budgets.to_zarr(tmp_path / "budgets.zarr", zarr_format=2)  # like the LHM budgets, with consolidated metadata

    shifted = read_lhm_budgets(tmp_path / "budgets.zarr")
    start = pd.Timestamp(STARTTIME)
    shifted_time = shifted.indexes["time"]
    assert shifted_time[0] == start - pd.Timedelta(days=1) + LHM_DAY_START
    assert shifted_time[0] < start
    assert shifted_time[-1] < pd.Timestamp(ENDTIME)
    # the values stay with their LHM day
    assert shifted["precipitation_mmd"].sel(time=start + LHM_DAY_START).values == time.get_loc(start)


def test_read_lhm_budgets_checks_period(tmp_path):
    """The budgets cover the simulation period, with a value of each budget somewhere on every day."""
    time = pd.date_range(STARTTIME - pd.Timedelta(days=1), ENDTIME - pd.Timedelta(days=1), freq="D", name="time")
    values = np.ones((len(time), 2))
    values[:, 0] = np.nan  # a cell without precipitation counts as dry
    runoff = values.copy()
    runoff[-3:, :] = np.nan  # like the surface runoff of 2022
    budgets = xr.Dataset(
        {"precipitation_mmd": (("time", "x"), values), "bdgqrun_m3d": (("time", "x"), runoff)},
        coords={"time": time, "x": [0.0, 1.0]},
    )
    budgets.to_zarr(tmp_path / "missing.zarr", zarr_format=2)
    missing_day = f"{time[-3]:%Y-%m-%d}"
    with pytest.raises(AssertionError, match=f"without any value on a day.*'bdgqrun_m3d': '{missing_day}'"):
        check_lhm_budgets(read_lhm_budgets(tmp_path / "missing.zarr"))

    budgets[["precipitation_mmd"]].isel(time=slice(None, -1)).to_zarr(tmp_path / "short.zarr", zarr_format=2)
    with pytest.raises(AssertionError, match="No LHM budgets for the last day"):
        read_lhm_budgets(tmp_path / "short.zarr")
