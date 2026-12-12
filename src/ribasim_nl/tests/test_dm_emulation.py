"""Tests of the emulation of DM in Ribasim, on small tables like those of `ribasim_nl.dm_schematization`."""

import numpy as np
import pandas as pd
import pytest
from ribasim_nl.dm_emulation import (
    LARGE_FLOW,
    compare_link_flows,
    decade_of,
    evaluate,
    flow_tiers,
    fractions,
    main_rule,
    yearly_rows,
)

DATES = pd.DatetimeIndex(["2017-03-21", "2017-04-01", "2017-10-11"])


def rule(criterion: str, rows: list[tuple[float, list[float | str]]]) -> pd.DataFrame:
    """A rule as a table, from its rows with their threshold and the fraction or formula of each route."""
    records = [
        {
            "owner": 1,
            "kind": "d",
            "criterion": criterion,
            "reference_node": 0,
            "row": row,
            "threshold": threshold,
            "route": route,
            "fraction": float("nan") if isinstance(value, str) else value,
            "formula": value if isinstance(value, str) else "",
        }
        for row, (threshold, values) in enumerate(rows)
        for route, value in enumerate(values)
    ]
    return pd.DataFrame(records)


def test_evaluate_formulas_of_dm():
    assert evaluate("80*0.025/Qn+(Qn-80)/Qn", 100.0) == pytest.approx(0.22)
    assert evaluate("(Qdw - min(Qdw * 0.25 ,0.4))/max(Qdw,0.001)", 1.0) == pytest.approx(0.75)
    with pytest.raises(ValueError, match="more than arithmetic"):
        evaluate("__import__('os').getcwd()", 1.0)


def test_yearly_rows_ignore_the_year():
    # before the first date of the year the last row holds
    assert yearly_rows(np.array([19760401.0, 19761001.0]), DATES).tolist() == [1, 0, 1]


def test_fractions_by_date_flow_and_without_rule():
    by_date = rule("t", [(19760101.0, [1.0, 0.0]), (19760401.0, [0.25, 0.75])])
    assert fractions(by_date, 2, DATES, None).tolist() == [[1.0, 0.0], [0.25, 0.75], [0.25, 0.75]]
    # the first row with a threshold that the flow does not exceed, and the last row above all thresholds
    by_flow = rule("q", [(10.0, [1.0, 0.0]), (99.0, ["10/Qn", "(Qn-10)/Qn"])])
    assert fractions(by_flow, 2, DATES, np.array([10.0, 40.0, 200.0])).tolist() == [
        [1.0, 0.0],
        [0.25, 0.75],
        [0.05, 0.95],
    ]
    assert fractions(by_date.iloc[:0], 2, DATES, None).tolist() == [[0.5, 0.5]] * 3


def test_main_rule_leaves_out_the_quality_test():
    rules = pd.concat([rule("c", [(19760101.0, [1.0])]), rule("t", [(19760101.0, [1.0])])])
    assert main_rule(rules)["criterion"].tolist() == ["t"]


def test_flow_tiers_of_fractions_keep_within_the_capacities():
    by_date = rule("t", [(19760101.0, [0.5, 0.5, 0.0])])
    capacity = np.tile([10.0, 9999.0, 30.0], (len(DATES), 1))
    first, rest = flow_tiers(by_date, capacity, DATES, None)
    # the first route is full at a discharge of 20 m3/s; what is left of the capacities comes after that
    assert first[0].tolist() == [10.0, 10.0, 0.0]
    assert rest[0].tolist() == [0.0, LARGE_FLOW - 10.0, 30.0]
    # without a limit there is one tier, with the fractions
    (only,) = flow_tiers(by_date, np.full((len(DATES), 3), 9999.0), DATES, None)
    assert (only[0] / only[0].sum()).tolist() == [0.5, 0.5, 0.0]


def test_flow_tiers_of_a_rule_by_flow_fill_up_in_the_order_of_its_rows():
    by_flow = rule("q", [(10.0, [1.0, 0.0]), (9999.0, ["10/Qn", "(Qn-10)/Qn"])])
    first, second = flow_tiers(by_flow, np.tile([9999.0, 50.0], (len(DATES), 1)), DATES, None)
    assert first[0].tolist() == [10.0, 0.0]
    assert second[0].tolist() == [0.0, 50.0]


def test_decade_of():
    times = pd.DatetimeIndex(["2017-01-01", "2017-01-10", "2017-01-11", "2017-01-31", "2017-02-28"])
    assert decade_of(times).strftime("%m-%d").tolist() == ["01-01", "01-01", "01-11", "01-21", "02-21"]


def test_compare_link_flows():
    dates = pd.DatetimeIndex(["2017-01-01", "2017-01-11"])
    dm = pd.DataFrame({1: [100.0, 200.0], 2: [-5.0, -5.0], 3: [0.0, 0.0], 4: [1.0, 1.0]}, index=dates)
    simulated = pd.DataFrame({1: [105.0, 190.0], 2: [5.0, 5.0], 3: [0.05, 0.0]}, index=dates)
    links = pd.DataFrame({"name": ["a", "b", "c", "d"]}, index=pd.Index([1, 2, 3, 4], name="link_id"))
    comparison = compare_link_flows(simulated, dm, links)
    assert comparison["difference"].tolist() == [7.5, 10.0, 0.025, 1.0]
    # within a tenth of the flow of DM, the wrong direction, within the absolute tolerance, and a link without Pump
    assert comparison["agrees"].tolist() == [True, False, True, False]
    assert comparison["modelled"].tolist() == [True, True, True, False]
