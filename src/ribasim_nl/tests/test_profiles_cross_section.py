import geopandas as gpd
import pandas as pd
import pytest
from ribasim_nl.profiles.cross_section import full_bgt_coverage
from shapely.geometry import box


def profiles(areas: dict[int, tuple[float, float]]) -> pd.DataFrame:
    """Profile table with a top and a bottom row per basin, from their areas."""
    rows = [
        (node_id, level, area) for node_id, (top, bottom) in areas.items() for level, area in ((0, top), (-2, bottom))
    ]
    return pd.DataFrame(rows, columns=["node_id", "level", "area"])


def test_full_bgt_coverage():
    basins = gpd.GeoDataFrame(
        {"node_id": [1, 2, 3, 4]}, geometry=[box(i * 1000, 0, (i + 1) * 1000, 1000) for i in range(4)]
    )
    bgt = gpd.GeoDataFrame(
        geometry=[
            box(0, 0, 1000, 500),  # 50 ha in basin 1
            box(1000, 0, 1010, 100),  # 0.1 ha in basin 2
            box(3000, 0, 3500, 1000),  # 50 ha in basin 4
        ]
    )
    flowing = profiles({1: (100_000, 60_000), 2: (10_000, 5_000)})
    storing = profiles({1: (2_500, 1_000), 2: (2_000, 1_000), 3: (500, 200), 4: (1_000, 500)})

    result = full_bgt_coverage(flowing, storing, basins, bgt).set_index(["node_id", "level"])["area"]

    # basin 1, as boezem PBH0093906 of #1153: the storing profile gets all BGT water the flowing profile lacks
    assert result[1, 0] == pytest.approx(500_000 - 100_000)
    assert result[1, -2] == pytest.approx(1_000 * (500_000 - 100_000) / 2_500)
    # basin 2 holds more than its BGT water, basin 3 has none: left as they are
    assert result[2].tolist() == [2_000, 1_000]
    assert result[3].tolist() == [500, 200]
    # basin 4 has no flowing profile: the storing profile gets all BGT water
    assert result[4, 0] == pytest.approx(500_000)
    # the input is not modified
    assert storing["area"].max() == 2_500
