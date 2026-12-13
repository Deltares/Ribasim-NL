from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from ribasim_nl.dm_mozart import decade_starts, read_lsw_balance, read_mpx


def write_mpx(path: Path, ids: list[int], values: np.ndarray) -> None:
    """Write a table of DM, with two header records like DM does for a table with many columns."""
    n_time, n_column = values.shape
    record = np.dtype([("counter", "<u2"), ("values", "<f4", (n_column,))])
    header = bytearray(2 * record.itemsize)
    header[:24] = b"REAL    lnks    decade  "
    header[24:28] = np.array([n_column, n_time], dtype="<u2").tobytes()
    header[record.itemsize : record.itemsize + 2 * n_column] = np.array(ids, dtype="<u2").tobytes()
    table = np.zeros(n_time, dtype=record)
    table["counter"] = np.arange(1, n_time + 1)
    table["values"] = values
    path.write_bytes(bytes(header) + table.tobytes())


def test_decade_starts():
    decades = decade_starts("2010-01-21", 4)
    assert list(decades) == list(pd.to_datetime(["2010-01-21", "2010-02-01", "2010-02-11", "2010-02-21"]))
    assert len(decade_starts("2010-01-01", 360)) == 360
    assert decade_starts("2010-01-01", 360)[-1] == pd.Timestamp("2019-12-21")
    with pytest.raises(AssertionError, match="first day of a decade"):
        decade_starts("2010-01-02", 3)


def test_read_mpx(tmp_path):
    path = tmp_path / "Debieten in het netwerk.mpx"
    ids = [6050, 60581, 1001, 17, 23, 29, 31, 37, 41, 43, 47, 53]
    values = np.arange(36, dtype="float32").reshape(3, 12) / 4
    write_mpx(path, ids, values)
    table = read_mpx(path, "2010-12-11")
    assert table.columns.to_list() == ids
    assert list(table.index) == list(pd.to_datetime(["2010-12-11", "2010-12-21", "2011-01-01"]))
    np.testing.assert_array_equal(table.to_numpy(), values)

    path.write_bytes(path.read_bytes()[:-1])
    with pytest.raises(AssertionError, match="Unexpected size"):
        read_mpx(path, "2010-12-11")


def test_read_lsw_balance(tmp_path):
    path = tmp_path / "lswwaterbalans.out"
    path.write_text(
        "Waterbalance per Local Surfacewater. All items in m3 per timestep.\n"
        "LSWNR  DW  T TIMESTART       TIMEEND         PRECIP       FROM_DW      TO_DW\n"
        "110116 003 P 20100101.000000 20100111.000000 864000.00000 0.0000000000 -1728000.000\n"
        "110117 003 V 20100101.000000 20100111.000000 0.0000000000 86400.000000 0.0000000000\n"
        "110116 003 P 20100221.000000 20100301.000000 691200.00000 0.0000000000 0.0000000000\n"
    )
    balance = read_lsw_balance(path)
    assert balance.columns.to_list() == ["district", "type", "precip", "from_dw", "to_dw"]
    first = balance.loc[(pd.Timestamp("2010-01-01"), 110116)]
    assert first["district"] == 3 and first["type"] == "P"
    # m3 per time step of ten days, and of the eight days of the last decade of February, as m3/s
    assert first["precip"] == pytest.approx(1.0) and first["to_dw"] == pytest.approx(-2.0)
    assert balance.at[(pd.Timestamp("2010-01-01"), 110117), "from_dw"] == pytest.approx(0.1)
    assert balance.at[(pd.Timestamp("2010-02-21"), 110116), "precip"] == pytest.approx(1.0)
