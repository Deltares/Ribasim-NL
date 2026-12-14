"""Read results of the distribution model DM and of Mozart, the surface water models of the LHM.

Both compute per decade: the days 1 to 10, 11 to 20 and 21 to the end of each month. DM writes a table per quantity
to a `.mpx` file, with a column per link, node or district. Mozart writes the water balance of each local surface
water (LSW) to `lswwaterbalans.out`; the LSWs of a district exchange water with one or more nodes of DM.
"""

from pathlib import Path

import numpy as np
import pandas as pd

# The columns of the water balance of Mozart that are not a volume per time step
LSW_BALANCE_KEYS = ["LSWNR", "DW", "T", "TIMESTART", "TIMEEND"]


def decade_starts(start: str | pd.Timestamp, periods: int) -> pd.DatetimeIndex:
    """The first days of `periods` decades from `start`, which is the 1st, 11th or 21st of a month."""
    start = pd.Timestamp(start)
    assert start.day in (1, 11, 21), f"{start} is not the first day of a decade"
    months = pd.date_range(start.replace(day=1), periods=periods // 3 + 2, freq="MS")
    days = pd.DatetimeIndex([month.replace(day=day) for month in months for day in (1, 11, 21)])
    return days[days >= start][:periods]


def read_mpx(path: Path, start: str | pd.Timestamp) -> pd.DataFrame:
    """Read a table of DM, with a row per decade from `start` and a column per ID of a link, node or district.

    The file has records of a 16-bit counter and a 32-bit value per column. The header takes the first records: it
    has the number of columns and of decades at byte 24, and the IDs of the columns in its last record.
    """
    content = Path(path).read_bytes()
    n_column, n_time = (int(n) for n in np.frombuffer(content[24:28], dtype="<u2"))
    record = np.dtype([("counter", "<u2"), ("values", "<f4", (n_column,))])
    first = len(content) - n_time * record.itemsize
    assert first >= record.itemsize and first % record.itemsize == 0, f"Unexpected size of {path}"
    ids = np.frombuffer(content[first - record.itemsize : first], dtype="<u2", count=n_column).astype(int)
    assert len(set(ids)) == n_column, f"Duplicate IDs in {path}"
    table = np.frombuffer(content[first:], dtype=record)
    assert (table["counter"] == np.arange(1, n_time + 1)).all(), f"Unexpected records in {path}"
    return pd.DataFrame(table["values"], index=decade_starts(start, n_time), columns=ids)


def read_lsw_balance(path: Path) -> pd.DataFrame:
    """Read the water balance of Mozart per LSW and decade, with its terms in m3/s.

    The index is the first day of the decade and the LSW. A term is positive when it adds water to the LSW; the file
    has them in m3 per time step. `district` is the district of the LSW and `type` whether it has a controlled
    level (P), drains freely (V) or is other water (O).
    """
    with Path(path).open() as file:
        file.readline()
        columns = file.readline().split()
    assert columns[: len(LSW_BALANCE_KEYS)] == LSW_BALANCE_KEYS, f"Unexpected columns in {path}"
    dtype = {"LSWNR": int, "DW": int, "T": str, "TIMESTART": str, "TIMEEND": str}
    balance = pd.read_csv(path, sep=r"\s+", skiprows=2, names=columns, dtype=dtype)
    start, end = (pd.to_datetime(balance[column].str[:8], format="%Y%m%d") for column in ("TIMESTART", "TIMEEND"))
    seconds = (end - start).dt.total_seconds()
    assert (seconds > 0).all(), f"Empty time steps in {path}"
    terms = balance.drop(columns=LSW_BALANCE_KEYS).div(seconds, axis=0)
    terms.columns = terms.columns.str.lower()
    terms.insert(0, "district", balance["DW"])
    terms.insert(1, "type", balance["T"])
    terms.index = pd.MultiIndex.from_arrays([start, balance["LSWNR"]], names=["time", "lsw"])
    assert terms.index.is_unique, f"Duplicate rows in {path}"
    return terms
