"""Tests of the emulation of DM in Ribasim, on small tables like those of `ribasim_nl.dm_schematization`."""

import numpy as np
import pandas as pd
import pytest
from ribasim_nl.dm_emulation import (
    FIXED_LEVEL_PRIORITY,
    FIXED_SHORTAGES,
    FLUSHING,
    LARGE_FLOW,
    RULE_PRIORITY,
    allocated_links,
    compare_link_flows,
    compare_shortages,
    decade_of,
    desired_flows,
    evaluate,
    flow_priority,
    flow_tiers,
    fractions,
    level_priority,
    main_rule,
    per_priority,
    read_district_exchanges,
    summarize_shortages,
    yearly_rows,
)
from ribasim_nl.dm_schematization import Schematization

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


def schematization(**tables: pd.DataFrame) -> Schematization:
    """A schematization of DM with the given tables; the others are empty."""
    names = Schematization.__dataclass_fields__
    return Schematization(**{name: tables.get(name, pd.DataFrame()) for name in names})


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


def test_priorities_keep_the_order_of_dm():
    # a level comes before the flows of its priority, and the fixed levels before all
    assert FIXED_LEVEL_PRIORITY < level_priority(0) < flow_priority(0) < level_priority(1) < flow_priority(1)
    # the rules by the flow of a river have a priority of their own, which is not that of a level
    assert flow_priority(9) < flow_priority(RULE_PRIORITY) < flow_priority(10)
    assert flow_priority(RULE_PRIORITY) not in [level_priority(priority) for priority in (1, 5, 7, 11)]


def test_read_district_exchanges(tmp_path):
    record = (
        'UEX gid "{}" gn "DwCode" nid "1125" uc "{}" ty "{}" tb "{}.000000" te "20170111.000000" pri   {} qd {} qa {}'
    )
    lines = [
        record.format(502, "oth", "d", 20170101, 1, "    4.813", "    4.813") + " lv ********* cl    37. uex",
        record.format(13, "wf_#", "e", 20170101, 3, "    1.500", "    0.750") + " uex",
        record.format(13, "oth", "e", 20161221, 3, "    9.000", "    9.000") + " uex",
    ]
    path = tmp_path / "NwDwExD_DwSim.txt"
    path.write_text("\n".join(lines), encoding="latin-1")
    exchanges = read_district_exchanges(path, pd.DatetimeIndex(["2017-01-01"]))
    assert exchanges["district"].tolist() == [502, 13]
    assert exchanges["use"].tolist() == ["oth", "wf_#"]
    assert exchanges["kind"].tolist() == ["d", "e"]
    assert exchanges["priority"].tolist() == [1, 3]
    assert exchanges["desired"].tolist() == [4.813, 1.5]
    assert exchanges["allocated"].tolist() == [4.813, 0.75]


def test_desired_flows_add_what_a_priority_asks_more():
    records = [
        (1, "19760101", 3, 7.0),
        (1, "19760101", 5, 10.0),
        # less than an earlier priority asks adds nothing
        (1, "19760101", 9, 5.0),
        (2, "19760101", 2, 0.0),
        (2, "19760401", 2, 4.0),
    ]
    table = pd.DataFrame(records, columns=["link_id", "start", "priority", "flow_rate"])
    added = desired_flows(schematization(desired_flows=table), DATES)
    assert {link_id: sorted(of_link) for link_id, of_link in added.items()} == {1: [3, 5], 2: [2]}
    assert added[1][3].tolist() == [7.0, 7.0, 7.0]
    assert added[1][5].tolist() == [3.0, 3.0, 3.0]
    assert added[2][2].tolist() == [0.0, 4.0, 4.0]


def test_per_priority():
    columns = per_priority({5: np.array([1.0, 2.0, 3.0]), 0: np.array([4.0, 5.0, 6.0])}, DATES)
    assert columns["time"] == [*DATES, *DATES]
    assert columns["demand"] == [4.0, 5.0, 6.0, 1.0, 2.0, 3.0]
    assert columns["demand_priority"] == [flow_priority(0)] * 3 + [flow_priority(5)] * 3


def test_allocated_links_have_the_directions_that_routes_use():
    nodes = pd.DataFrame(
        {"type": ["river", "standard", "standard", "boundary"], "reference_node": [0, 0, 0, 0]},
        index=pd.Index([1, 2, 3, 4], name="node_id"),
    )
    links = pd.DataFrame(
        {
            "from_node_id": [1, 2, 3],
            "to_node_id": [2, 3, 4],
            "capacity_down": [9999.0, 50.0, 9999.0],
            "capacity_up": [0.0, 20.0, 0.0],
        },
        index=pd.Index([10, 11, 12], name="link_id"),
    )
    # the river discharges to node 2, which supplies node 3; node 3 supplies node 2 only if its other route falls
    # short, and discharges to the boundary, of which the key is left out
    keys = pd.DataFrame(
        [(1, "d", 0, 2), (3, "e", 0, 2), (2, "e", 0, 1), (2, "e", 1, 3), (3, "d", 0, 4), (4, "e", 0, 3)],
        columns=["owner", "kind", "route", "node_id"],
    )
    rules = rule("t", [(19760101.0, [1.0, 0.0])]).assign(owner=2, kind="e")
    of_links = allocated_links(schematization(nodes=nodes, links=links, keys=keys, rules=rules), DATES)
    assert of_links.index.tolist() == [(10, 1), (11, -1), (11, 1), (12, 1)]
    assert of_links["source"].tolist() == [1, 3, 2, 3]
    assert of_links["target"].tolist() == [2, 2, 3, 4]
    assert of_links["capacity"].tolist() == [9999.0, 20.0, 50.0, 9999.0]
    assert of_links["used"].tolist() == [True, False, True, True]


def test_compare_and_summarize_shortages():
    dates = pd.DatetimeIndex(["2018-05-21", "2018-06-01"])
    keys = ["district:5:1", "district:5:2", "fixed:diw:1", "link:9:flushing"]
    simulated = {
        "demand": pd.DataFrame([[1.0, 2.0, 4.0, 10.0], [1.0, 2.0, 4.0, 10.0]], index=dates, columns=keys),
        "unallocated": pd.DataFrame([[0.0, 0.0, 0.0, 0.0], [0.5, 0.5, 0.0, 2.0]], index=dates, columns=keys),
        "shortage": pd.DataFrame([[0.0, 0.0, 0.0, 0.0], [0.5, 1.0, 0.0, 3.0]], index=dates, columns=keys),
    }
    zero = pd.DataFrame(0.0, index=dates, columns=[1])
    results = {name: zero for names in FIXED_SHORTAGES.values() for name in names}
    results[FIXED_SHORTAGES["diw"][0]] = pd.DataFrame({1: [4.0, 4.0]}, index=dates)
    results[FLUSHING[0]] = pd.DataFrame({9: [10.0, 10.0]}, index=dates)
    results[FLUSHING[1]] = pd.DataFrame({9: [0.0, 4.0]}, index=dates)
    district_exchanges = pd.DataFrame(
        {
            "district": [5, 5, 5],
            "node_id": [1, 2, 1],
            "kind": ["e", "e", "d"],
            "date": [dates[1]] * 3,
            "desired": [1.0, 2.0, 7.0],
            "allocated": [1.0, 1.0, 7.0],
        }
    )
    shortages = compare_shortages(simulated, results, district_exchanges)
    # a row per decade of the district, the node with a fixed extraction and the link; not of what has no demand
    assert shortages[["kind", "id"]].drop_duplicates().to_numpy().tolist() == [
        ["district", 5],
        ["diw", 1],
        ["flushing", 9],
    ]
    dry = shortages[shortages["date"] == dates[1]].set_index("kind")
    assert dry["demand"].tolist() == [3.0, 4.0, 10.0]
    assert dry["shortage"].tolist() == [1.5, 0.0, 3.0]
    assert dry["dm_demand"].tolist() == [3.0, 4.0, 10.0]
    assert dry["dm_shortage"].tolist() == [1.0, 0.0, 4.0]
    summary = summarize_shortages(shortages)
    assert summary.loc[("all", "district"), "shortage"] == 0.75
    assert summary.loc[("dry", "district"), "shortage"] == 1.5
    dry = summary.reset_index().set_index("kind")
    dry = dry[dry["period"] == "dry"]
    assert dry.loc[["flushing", "diw"], ["dm_short", "short", "both_short"]].to_numpy().tolist() == [
        [1, 1, 1],
        [0, 0, 0],
    ]
