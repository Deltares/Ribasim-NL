import numpy as np
import pandas as pd
import pyogrio
import pytest
from ribasim_nl.lhm_comparison import (
    LHM_COUPLING_LAYER,
    compare_lhm,
    decade_means,
    location_flow,
    report,
    summarize,
    validation_scores,
)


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
    assert "| discharge, LHM 4.1 | 1 | 0.00 | 0.00 | 0.00 |  |  |" in text
    assert "### Locations that changed from base to head\n\nNone." in text
    assert "| Los | Rijkswaterstaat | los |" in text
    # a run with twice the flow differs from its base
    doubled = comparison.assign(simulated=2 * comparison["simulated"])
    assert (
        "| Stuw | Rijkswaterstaat | False |"
        in report(doubled, comparison, ("base", "head")).split("### Locations\n")[0]
    )
