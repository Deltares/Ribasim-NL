from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import pyogrio
import pytest
import xarray as xr
from ribasim import Node
from ribasim.nodes import basin, flow_boundary, level_boundary, outlet
from ribasim_nl.lhm_comparison import (
    DISTRICT_NAME,
    DISTRICT_NUMBER,
    LHM_COUPLING_LAYER,
    basin_districts,
    compare_districts,
    compare_lhm,
    decade_means,
    district_report,
    location_flow,
    mozart_district_flows,
    report,
    summarize,
    validation_scores,
)
from shapely.geometry import Point, box

from ribasim_nl import Model


@pytest.fixture
def district_run(tmp_path: Path) -> tuple[Path, Path]:
    """The database and results directory of a model over April and May 2018 with a main water and two districts.

    Basin 1 (main water) -> Outlet 2 (supply) -> Junction 3 -> Basin 4 (district 7) -> Outlet 5 (supply) and
    Outlet 6 (drain) -> Basin 7 (district 8) -> Outlet 8 (drain) -> LevelBoundary 9, and RWZI 10 -> Junction 3.
    The supply Outlets carry 2 and 0.5 m3/s, the first one only in April, the drain Outlets 0.25 and 1 m3/s, and
    the RWZI 0.1 m3/s.
    """
    time = pd.date_range("2018-04-01", "2018-05-31", name="time")
    model = Model(starttime=time[0], endtime=time[-1], crs="EPSG:28992")
    profile = [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]), basin.State(level=[0.5])]
    for node_id, x in ((1, 0), (4, 30), (7, 60)):
        model.basin.add(Node(node_id, Point(x, 0)), profile)
    for node_id, x, y, function in (
        (2, 10, 0, "supply"),
        (5, 45, 5, "supply"),
        (6, 45, -5, "drain"),
        (8, 70, 0, "drain"),
    ):
        model.outlet.add(Node(node_id, Point(x, y), meta_function=function), [outlet.Static(flow_rate=[1.0])])
    model.junction.add(Node(3, Point(20, 0)))
    model.flow_boundary.add(Node(10, Point(20, 5), meta_categorie="RWZI"), [flow_boundary.Static(flow_rate=[0.1])])
    model.level_boundary.add(Node(9, Point(80, 0)), [level_boundary.Static(level=[0.0])])
    connections = [(1, 2), (2, 3), (10, 3), (3, 4), (4, 5), (5, 7), (4, 6), (6, 7), (7, 8), (8, 9)]
    for from_node_id, to_node_id in connections:
        model.link.add(model.get_node(from_node_id), model.get_node(to_node_id))
    model.write(tmp_path / "model.toml")

    results_dir = tmp_path / "results"
    results_dir.mkdir()
    april = (time.month == 4).astype(float)
    ones = np.ones(len(time))
    flow_of_outlet = {2: 2 * april, 5: 0.5 * ones, 6: 0.25 * ones, 8: ones, 10: 0.1 * ones}
    link = model.link.df
    xr.Dataset(
        {
            "from_node_id": ("link_id", link["from_node_id"].to_numpy()),
            "to_node_id": ("link_id", link["to_node_id"].to_numpy()),
            "flow_rate": (
                ("time", "link_id"),
                np.column_stack(
                    [
                        flow_of_outlet.get(from_node_id, flow_of_outlet.get(to_node_id, 2 * april))
                        for from_node_id, to_node_id in zip(link["from_node_id"], link["to_node_id"], strict=True)
                    ]
                ),
            ),
        },
        coords={"time": time, "link_id": link.index.to_numpy()},
    ).to_netcdf(results_dir / "flow.nc")
    # per Basin 1, 4 and 7
    rates = {
        "inflow_rate": [0 * ones, 2 * april + 0.1, 0.75 * ones],
        "outflow_rate": [2 * april, 0.75 * ones, ones],
        "drainage": [0 * ones, 0.5 * ones, 0.25 * ones],
        "surface_runoff": [0 * ones, 0.25 * ones, 0 * ones],
        "infiltration": [0 * ones, 0.125 * ones, 0 * ones],
        "evaporation": [0 * ones, 0.0625 * ones, 0 * ones],
        "precipitation": [0 * ones, 0 * ones, 0.03125 * ones],
    }
    xr.Dataset(
        {name: (("time", "node_id"), np.column_stack(values)) for name, values in rates.items()},
        coords={"time": time, "node_id": [1, 4, 7]},
    ).to_netcdf(results_dir / "basin.nc")
    return tmp_path / "input/database.gpkg", results_dir


@pytest.fixture
def district_data(tmp_path: Path) -> tuple[Path, Path, Path]:
    """The districts and water bodies of the LHM around the Basins of `district_run`, and the balance of Mozart.

    District 7 is around Basins 1 and 4, of which Basin 1 is in a water body, district 8 is around Basin 7 and
    district 9 has no Basin. Mozart computes districts 7 and 8, over 2018.
    """
    districts = gpd.GeoDataFrame(
        {DISTRICT_NUMBER: [7.0, 8.0, 9.0], DISTRICT_NAME: ["Zeven", "Acht", "Negen"]},
        geometry=[box(-5, -10, 40, 10), box(40, -10, 65, 10), box(100, 0, 110, 10)],
        crs="EPSG:28992",
    )
    districts_path = tmp_path / "districten.shp"
    districts.to_file(districts_path)
    # like that of the LHM, the file of the water bodies has no coordinate reference system
    water_bodies_path = tmp_path / "water_bodies.shp"
    with pytest.warns(UserWarning, match="'crs' was not provided"):
        gpd.GeoDataFrame({"DMID_CODE": ["6001"]}, geometry=[box(-2, -2, 2, 2)]).to_file(water_bodies_path)

    time = pd.date_range("2018-01-01", "2018-12-31")
    decades = time[time.day.isin([1, 11, 21])]
    index = pd.MultiIndex.from_product([decades, [7, 8]], names=["time", "district"])
    columns = ["precip", "drainage_sh", "drainage_dp", "urban_runoff", "upstream", "from_dw", "alloc_agric"]
    columns += ["alloc_flush", "evaporation", "infiltr_sh", "infiltr_dp", "todownstream", "to_dw", "dem_agric"]
    columns += ["dem_flush", "dem_wm_todw", "alloc_wm_dw"]
    balance = pd.DataFrame(0.0, index=index, columns=columns)
    balance["from_dw"] = 1.5
    balance["to_dw"] = -0.5
    balance["drainage_sh"] = 0.5
    balance["urban_runoff"] = 0.25
    balance["infiltr_sh"] = -1.0
    balance["dem_agric"], balance["alloc_agric"] = -0.5, -0.25
    balance["dem_flush"], balance["alloc_flush"] = -1.0, -1.0
    balance["dem_wm_todw"], balance["alloc_wm_dw"] = 1.0, 0.5
    balance_path = tmp_path / "district_balance.parquet"
    balance.to_parquet(balance_path)
    return districts_path, water_bodies_path, balance_path


def test_decade_means():
    time = pd.date_range("2020-01-01", "2020-02-29")
    means = decade_means(pd.Series(np.arange(len(time), dtype=float), index=time))
    decades = ["2020-01-01", "2020-01-11", "2020-01-21", "2020-02-01", "2020-02-11", "2020-02-21"]
    assert list(means.index) == list(pd.to_datetime(decades))
    # the last decade of a month has its remaining days, 11 in January
    assert means.iloc[2] == np.arange(20, 31).mean()


def test_validation_scores(observed):
    decade = decade_means(observed)
    assert validation_scores(decade, decade, supply=False) == {"years": 1.0, "nse": 1.0, "deviation": 0.0}
    # the scores of a year are limited
    assert validation_scores(decade, 10 * decade, supply=False) == {"years": 1.0, "nse": -1.0, "deviation": 500.0}
    # supply is scored over the summer half year only
    summer = pd.DatetimeIndex(decade.index).month.isin(range(4, 10))
    dry_winter = decade.where(summer, 0.0)
    assert validation_scores(decade, dry_winter, supply=True)["nse"] == 1.0
    assert validation_scores(decade, dry_winter, supply=False)["nse"] < 0.5
    # a year with too few decades is not scored
    assert np.isnan(validation_scores(decade.iloc[:20], decade.iloc[:20], supply=False)["nse"])


def test_location_flow():
    time = pd.date_range("2020-01-01", periods=3)
    discharge = pd.Series([3.0, 4.0, np.nan], index=time)
    supply = pd.Series([1.0, 1.0, 1.0], index=time)
    # the sum, on the days that all series have a value
    assert location_flow([discharge, supply], [False, False]).to_list() == [4.0, 5.0]
    assert location_flow([supply, supply], [True, True]).to_list() == [2.0, 2.0, 2.0]
    # the net flow of a location with both
    assert location_flow([discharge, supply], [False, True]).to_list() == [2.0, 3.0]


def test_compare_lhm(observation_run, observed, tmp_path):
    coupling = pd.DataFrame(
        {
            "Waterschap": ["Rijkswaterstaat", "Rijkswaterstaat"],
            "MeetreeksC": ["afvoer", "los"],
            "Aan/Af": ["Afvoer", "Afvoer"],
            "LHM_4_1_csv": ["Stuw_LHM_reeks.csv", "Los_LHM_reeks.csv"],
        }
    )
    coupling_path = tmp_path / "koppeltabel.gpkg"
    pyogrio.write_dataframe(coupling, coupling_path, layer=LHM_COUPLING_LAYER)
    # the LHM has half the flow, with the opposite sign
    lhm = -0.5 * decade_means(observed)
    lhm.rename_axis("Startdate").rename("6015").to_csv(tmp_path / "Stuw_LHM_reeks.csv")

    comparison = compare_lhm(*observation_run, coupling_path=coupling_path, series_dir=tmp_path)
    assert comparison.index.to_list() == ["Los", "Stuw"]
    # the Observation of the series is not linked
    assert comparison.at["Los", "missing"] == "los"
    assert np.isnan(comparison.at["Los", "nse"])
    stuw = comparison.loc["Stuw"]
    assert not stuw["supply"] and not stuw["large"] and stuw["missing"] == ""
    assert stuw["observed"] == pytest.approx(observed.mean(), rel=0.01)
    # the simulated flow rate is the observed one, and the series of the LHM got the sign of the measurement
    assert stuw["nse"] == pytest.approx(1.0) and stuw["deviation"] == pytest.approx(0.0, abs=1e-9)
    assert stuw["lhm"] == pytest.approx(0.5 * stuw["observed"])
    assert stuw["nse_lhm"] < 0 and stuw["deviation_lhm"] == pytest.approx(50.0)

    assert summarize(comparison, supply=False) == {
        "locations": 1.0,
        "nse_above_02": 1.0,
        "nse_above_05": 1.0,
        "deviation_within_limit": 1.0,
        "nse_above_02_lhm": 0.0,
        "nse_above_05_lhm": 0.0,
        "deviation_within_limit_lhm": 0.0,
        "better_nse": 1.0,
        "better_deviation": 1.0,
    }
    assert summarize(comparison, supply=True)["locations"] == 0

    # the same run as its own base has no changed locations
    text = report(comparison, comparison, ("base", "head"))
    assert "| discharge, head | 1 | 1.00 | 1.00 | 1.00 | 1 | 1 |" in text
    assert "| discharge, LHM 4.3 | 1 | 0.00 | 0.00 | 0.00 |  |  |" in text
    assert "### Locations that changed from base to head\n\nNone." in text
    assert "| Los | Rijkswaterstaat | los |" in text
    # a run with twice the flow differs from its base
    doubled = comparison.assign(simulated=2 * comparison["simulated"])
    assert (
        "| Stuw | Rijkswaterstaat | False |"
        in report(doubled, comparison, ("base", "head")).split("### Locations\n")[0]
    )


def test_compare_lhm_without_series(observation_run, tmp_path):
    coupling = pd.DataFrame(
        {
            "Waterschap": ["Rijkswaterstaat"],
            "MeetreeksC": ["afvoer"],
            "Aan/Af": ["Afvoer"],
            "LHM_4_1_csv": ["Stuw_LHM_reeks.csv"],
        }
    )
    coupling_path = tmp_path / "koppeltabel.gpkg"
    pyogrio.write_dataframe(coupling, coupling_path, layer=LHM_COUPLING_LAYER)
    # without a series of the LHM only the run is scored, and the location does not count in the summary
    comparison = compare_lhm(*observation_run, coupling_path=coupling_path, series_dir=tmp_path)
    stuw = comparison.loc["Stuw"]
    assert stuw["nse"] == pytest.approx(1.0) and np.isnan(stuw["lhm"]) and np.isnan(stuw["nse_lhm"])
    assert summarize(comparison, supply=False)["locations"] == 0
    assert "| Stuw | Rijkswaterstaat | False |" in report(comparison, None, ("", "head"))


def test_basin_districts(district_run, district_data):
    database, _ = district_run
    districts_path, water_bodies_path, _ = district_data
    nodes = gpd.read_file(database, layer="Node", fid_as_index=True)
    basins = nodes[nodes["node_type"] == "Basin"]
    district = basin_districts(basins, gpd.read_file(districts_path), gpd.read_file(water_bodies_path).set_crs(28992))
    # Basin 1 is in a water body of DM
    assert district.to_dict() == {4: 7, 7: 8}


def test_mozart_district_flows(district_data):
    flows = mozart_district_flows(pd.read_parquet(district_data[2]))
    first = flows.iloc[0]
    assert first["supply"] == 1.5 and first["net_discharge"] == -1.0
    # the exchange with the groundwater leaves out the urban runoff
    assert first["exchange"] == -0.5 and first["urban_runoff"] == 0.25
    assert first["sprinkling"] == 0.25 and first["flushing"] == 1.0
    # of sprinkling 0.25 and of level management 0.5 is not met
    assert first["shortage"] == 0.75


def test_compare_districts(district_run, district_data):
    comparison = compare_districts(*district_run, *district_data)
    assert comparison.index.to_list() == [7, 8]
    seven, eight = comparison.loc[7], comparison.loc[8]
    assert seven["name"] == "Zeven" and seven["basins"] == 1
    # the supply of 2 m3/s in April, through a Junction, is half of the two months that the run has
    assert seven["supply"] == pytest.approx(1.0, abs=0.01)
    # the RWZI, through a Junction, is a source within the district
    assert seven["rwzi"] == pytest.approx(0.1) and eight["rwzi"] == 0
    assert seven["net_discharge"] == pytest.approx(0.75 - 1.0, abs=0.01)
    # drainage and surface runoff minus infiltration
    assert seven["exchange"] == pytest.approx(0.625) and eight["exchange"] == pytest.approx(0.25)
    assert seven["evaporation"] == pytest.approx(0.0625) and seven["precipitation"] == 0
    # only the supply Outlet from district 7 supplies district 8, not the drain Outlet
    assert eight["supply"] == pytest.approx(0.5) and eight["net_discharge"] == pytest.approx(0.25)
    assert eight["precipitation"] == pytest.approx(0.03125)
    assert seven["supply_lhm"] == 1.5 and seven["net_discharge_lhm"] == -1.0 and seven["shortage_lhm"] == 0.75
    assert seven["discharge"] == seven["net_discharge"] and seven["discharge_lhm"] == -1.0

    text = district_report(comparison, comparison, ("base", "head"))
    assert "| total | 2 | 1.5 | 3.0 |" in text
    assert "### Districts that changed from base to head\n\nThe 0 of 0 districts" in text
    # with twice the supply both districts changed, the one with the largest change first
    doubled = comparison.assign(supply=2 * comparison["supply"])
    changed = district_report(doubled, comparison, ("base", "head")).split("### Districts that changed")[1]
    assert changed.index("| 7 | Zeven |") < changed.index("| 8 | Acht |")
