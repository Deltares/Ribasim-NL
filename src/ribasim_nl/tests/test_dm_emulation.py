"""Tests of the emulation of DM in Ribasim, on small tables like those of `ribasim_nl.dm_schematization`."""

from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
import ribasim
from ribasim_nl.dm_emulation import (
    BELOW_WEIR_LEVEL,
    FIXED_LEVEL_PRIORITY,
    FIXED_SHORTAGES,
    FLUSHING,
    LARGE_FLOW,
    NODE_EXCHANGES,
    WEIR_RANGE,
    allocation_routes,
    build_model,
    compare_link_flows,
    compare_shortages,
    decade_of,
    desired_flows,
    evaluate,
    fixed_fractions,
    flow_priority,
    flow_tiers,
    fractions,
    level_priority,
    main_rule,
    node_extractions,
    per_priority,
    read_district_exchanges,
    river_limits,
    share_curves,
    summarize_shortages,
    supply_priority,
    supply_shares,
    weir_nodes,
    yearly_rows,
)
from ribasim_nl.dm_schematization import Schematization, read_schematization
from shapely.geometry import Point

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
    # the share of a supply route in a demand comes after the demand, and before the levels of the next priority
    assert flow_priority(9) < flow_priority(supply_priority(9)) < level_priority(10)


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


def test_desired_flows_of_a_later_priority_end_at_the_next_record():
    # as link 4006 of DM: 2 m3/s at priority 3 all year, 10 m3/s at priority 10 from April to October
    records = [
        (1, "19750101", 3, 2.0),
        (1, "19750401", 10, 10.0),
        (1, "19751001", 3, 2.0),
        # one that starts after the first of the year holds from its day on, and the record of the next year that
        # ends the table is read only after the record before it
        (2, "19760401", 5, 3.0),
        (2, "19761011", 5, 0.0),
        (2, "19770101", 5, 0.0),
    ]
    table = pd.DataFrame(records, columns=["link_id", "start", "priority", "flow_rate"])
    added = desired_flows(schematization(desired_flows=table), DATES)
    assert added[1][3].tolist() == [2.0, 2.0, 2.0]
    assert added[1][10].tolist() == [0.0, 8.0, 0.0]
    assert added[2][5].tolist() == [0.0, 3.0, 0.0]


def test_per_priority():
    columns = per_priority({5: np.array([1.0, 2.0, 3.0]), 0: np.array([4.0, 5.0, 6.0])}, DATES)
    assert columns["time"] == [*DATES, *DATES]
    assert columns["demand"] == [4.0, 5.0, 6.0, 1.0, 2.0, 3.0]
    assert columns["demand_priority"] == [flow_priority(0)] * 3 + [flow_priority(5)] * 3


def network(capacity_down: float, fractions_of_supply: list[float]) -> Schematization:
    """A river (1) that discharges to node 2, which node 3 supplies as well, and a boundary (4) below node 3."""
    nodes = pd.DataFrame(
        {"type": ["river", "standard", "standard", "boundary"], "reference_node": [0, 0, 0, 0]},
        index=pd.Index([1, 2, 3, 4], name="node_id"),
    )
    links = pd.DataFrame(
        {
            "from_node_id": [1, 2, 3],
            "to_node_id": [2, 3, 4],
            "capacity_down": [capacity_down, 50.0, 9999.0],
            "capacity_up": [0.0, 20.0, 0.0],
        },
        index=pd.Index([10, 11, 12], name="link_id"),
    )
    keys = pd.DataFrame(
        [(1, "d", 0, 2), (3, "e", 0, 2), (2, "e", 0, 1), (2, "e", 1, 3), (3, "d", 0, 4), (4, "e", 0, 3)],
        columns=["owner", "kind", "route", "node_id"],
    )
    rules = rule("t", [(19760101.0, fractions_of_supply)]).assign(owner=2, kind="e")
    return schematization(nodes=nodes, links=links, keys=keys, rules=rules)


def test_allocation_routes_have_the_directions_that_routes_use():
    # node 3 supplies node 2 only if its other route falls short of capacity; the key of the boundary is left out
    routes = allocation_routes(network(100.0, [1.0, 0.0]), DATES).sort_values(["link_id", "sign", "kind"])
    assert routes[["link_id", "sign", "kind"]].to_numpy().tolist() == [
        [10, 1, "d"],
        [10, 1, "e"],
        [11, -1, "e"],
        [11, 1, "e"],
        [12, 1, "d"],
    ]
    assert routes["source"].tolist() == [1, 1, 3, 2, 3]
    assert routes["target"].tolist() == [2, 2, 2, 3, 4]
    assert routes["capacity"].tolist() == [100.0, 100.0, 20.0, 50.0, 9999.0]
    assert routes["used"].tolist() == [True, True, False, True, True]
    assert set(routes["role"]) == {"pump"}


def test_allocation_routes_leave_out_what_allocation_would_use_too_much():
    # the other route of a key is left out if the first has no limit
    routes = allocation_routes(network(9999.0, [1.0, 0.0]), DATES)
    assert sorted(zip(routes["link_id"], routes["sign"], routes["kind"], strict=True)) == [
        (10, 1, "d"),
        (10, 1, "e"),
        (11, 1, "e"),
        (12, 1, "d"),
    ]
    # and so is a supply route with a small fraction of the supply, also if the other has a limit
    routes = allocation_routes(network(100.0, [0.9, 0.1]), DATES)
    assert (11, -1) not in set(zip(routes["link_id"], routes["sign"], strict=True))
    routes = allocation_routes(network(100.0, [0.6, 0.4]), DATES)
    assert (11, -1) in set(zip(routes["link_id"], routes["sign"], strict=True))


def test_allocation_routes_of_a_supply_rule_by_flow_fill_up_in_the_order_of_its_rows():
    # node 2 takes its first 10 m3/s from the river, and the rest from node 3
    network_by_flow = network(9999.0, [1.0, 0.0])
    network_by_flow.rules = rule("q", [(10.0, [1.0, 0.0]), (9999.0, ["10/Qn", "(Qn-10)/Qn"])]).assign(owner=2, kind="e")
    routes = allocation_routes(network_by_flow, DATES)
    supply = routes[(routes["kind"] == "e") & (routes["target"] == 2)].set_index("link_id")
    assert supply["capacity"].to_dict() == {10: 10.0, 11: 20.0}
    # node 3 supplies when the river is full, at the cost of a route for when the others fall short
    assert supply["used"].to_dict() == {10: True, 11: False}


def test_share_curves_divide_by_fractions_and_fill_up_by_flow():
    totals, curves = share_curves(rule("t", [(19760101.0, [0.6, 0.4])]), 2, DATES, None)
    assert totals.tolist() == [0.0, LARGE_FLOW]
    assert curves.shape == (len(DATES), 2, 2)
    assert curves[0].tolist() == [[0.0, 0.0], [0.6 * LARGE_FLOW, 0.4 * LARGE_FLOW]]
    # the fractions of a rule by the flow of a river are shares of what arrives, also if they do not add up to one
    by_river = rule("r", [(50.0, [0.5, 0.0]), (9999.0, [0.5, 0.25])])
    totals, curves = share_curves(by_river, 2, DATES, np.array([10.0, 100.0, 100.0]))
    assert (curves[:, 1, :] / LARGE_FLOW).tolist() == [[1.0, 0.0], [2 / 3, 1 / 3], [2 / 3, 1 / 3]]
    # a rule by the flow of the node has a point per threshold
    by_flow = rule("q", [(10.0, [1.0, 0.0]), (99.0, ["10/Qn", "(Qn-10)/Qn"])])
    totals, curves = share_curves(by_flow, 2, DATES, None)
    assert totals.tolist() == [0.0, 10.0, 99.0]
    assert curves[0].tolist() == pytest.approx(np.array([[0.0, 0.0], [10.0, 0.0], [10.0, 89.0]]))


def test_fixed_fractions_hold_all_year():
    assert fixed_fractions(rule("t", [(19760101.0, [0.6, 0.4])]), 2, DATES).tolist() == [0.6, 0.4]
    # also when they do not add up to one, or a rule by date repeats them
    repeated = rule("t", [(19760101.0, [0.3, 0.1]), (19760401.0, [0.3, 0.1])])
    assert fixed_fractions(repeated, 2, DATES).tolist() == pytest.approx([0.75, 0.25])
    assert fixed_fractions(rule("", []), 2, DATES).tolist() == [0.5, 0.5]
    assert fixed_fractions(rule("t", [(19760101.0, [0.6, 0.4]), (19760401.0, [0.5, 0.5])]), 2, DATES) is None
    assert fixed_fractions(rule("r", [(9999.0, [0.6, 0.4])]), 2, DATES) is None
    assert fixed_fractions(rule("q", [(9999.0, [0.6, 0.4])]), 2, DATES) is None


def test_river_limits_share_what_the_extraction_of_the_node_leaves():
    by_river = rule("r", [(9999.0, [0.5, 0.25])])
    limits = river_limits(by_river, 2, DATES, np.array([100.0, 100.0, 4.0]), np.array([0.0, 15.0, 15.0]))
    assert limits.tolist() == pytest.approx(np.array([[50.0, 25.0], [40.0, 20.0], [0.0, 0.0]]))


def test_supply_shares_follow_the_fractions_of_the_supply_key():
    nodes = pd.DataFrame(
        {"type": ["standard"] * 4, "reference_node": [0] * 4}, index=pd.Index([1, 2, 3, 4], name="node_id")
    )
    links = pd.DataFrame(
        {
            "from_node_id": [1, 2, 3],
            "to_node_id": [3, 3, 4],
            "capacity_down": [9999.0] * 3,
            "capacity_up": [0.0] * 3,
        },
        index=pd.Index([10, 11, 12], name="link_id"),
    )
    keys = pd.DataFrame([(3, "e", 0, 1), (3, "e", 1, 2), (4, "e", 0, 3)], columns=["owner", "kind", "route", "node_id"])
    rules = pd.concat(
        [
            rule("t", [(19760101.0, [0.55, 0.45])]).assign(owner=3, kind="e"),
            rule("t", [(19760101.0, [1.0])]).assign(owner=4, kind="e"),
        ]
    )
    of_network = schematization(nodes=nodes, links=links, keys=keys, rules=rules)
    # link 12 starts from node 3, which two routes supply; link 10 starts from a node without supply key
    demands = {12: {10: np.array([100.0, 200.0, 0.0])}, 10: {2: np.ones(3)}}
    shares = supply_shares(of_network, demands, DATES)
    assert sorted(shares) == [(10, 1), (11, 1)]
    assert shares[10, 1][10].tolist() == pytest.approx([55.0, 110.0, 0.0])
    assert shares[11, 1][10].tolist() == pytest.approx([45.0, 90.0, 0.0])


def test_node_extractions_sum_districts_and_fixed_extractions():
    nodes = pd.DataFrame(
        {"type": ["standard", "standard", "boundary"], "reference_node": [0, 0, 1]},
        index=pd.Index([1, 2, 3], name="node_id"),
    )
    exchanges = pd.DataFrame(
        {
            "node_id": [1, 1, 99],
            "kind": ["e", "d", "e"],
            "flow_rate": [2.0, 7.0, 3.0],
            "start": ["19000101"] * 3,
            "end": ["20980101"] * 3,
        }
    )
    district_exchanges = pd.DataFrame(
        {
            "node_id": [1, 2, 3, 2],
            "kind": ["e", "e", "e", "d"],
            "date": [DATES[0], DATES[0], DATES[1], DATES[1]],
            "desired": [1.0, 4.0, 0.5, 9.0],
        }
    )
    extracted = node_extractions(schematization(nodes=nodes, exchanges=exchanges), district_exchanges, DATES)
    # the boundary that refers to node 1 is that node in the model
    assert extracted.columns.tolist() == [1, 2]
    assert extracted[1].tolist() == [3.0, 2.5, 2.0]
    assert extracted[2].tolist() == [4.0, 0.0, 0.0]


def test_weir_nodes_have_one_target_level():
    level_control = pd.DataFrame({"min_level": [9.0, -0.4]}, index=pd.Index([1, 2], name="node_id"))
    # node 2 has a target level for the summer, and node 3 has no level control
    level_tables = pd.DataFrame(
        {
            "node_id": [1, 1, 1, 2, 2, 3],
            "table": ["dl", "dl", "cl1", "dl", "dl", "dl"],
            "key": [19760101.0, 19760401.0, 19760101.0, 19760101.0, 19760401.0, 19760101.0],
            "value": [10.0, 10.0, 9.5, -0.4, -0.2, 0.0],
        }
    )
    assert weir_nodes(schematization(level_control=level_control, level_tables=level_tables)) == {1}


NODES = """
NODE rid 6 id 1 nm "Rivier" ty 1
KEY oid 1 kty "d" nid 2 key
node
NODE rid 6 id 2 nm "Stuwpand" ty 52 ar 2.0
KEY oid 2 kty "e" nid 1 key
KEY oid 2 kty "d" nid 3 key
KEY oid 2 kty "d" nid 4 key
RULE rid 6 idr 2 rty "d" rn 1 crit "r" tbl TBLE
9999. v 0.75 0.25 <
tble rule
LVLC idl 2 sl 10.0 mnl 9.0 mxl 10.0 pm 1
dl tbl TBLE
19760101 11 10.0 <
tble
la tbl TBLE
9.0 2. <
tble
lvlc
node
NODE rid 6 id 3 nm "Rivier beneden" ty 52 ar 1. sp -0.5
KEY oid 3 kty "e" nid 2 key
KEY oid 3 kty "d" nid 9 key
node
NODE rid 6 id 4 nm "Kanaal" ty 52 ar 1.
KEY oid 4 kty "e" nid 2 key
KEY oid 4 kty "d" nid 9 key
node
NODE rid 6 id 9 nm "Zee" ty 51 node
"""

LINKS = """
LINK id 10 nm "Rivier" nu 1 cu v 0. nd 2 cd v 9999. link
LINK id 11 nm "Stuw" nu 2 cu v 0. nd 3 cd v 9999. link
LINK id 12 nm "Kanaal" nu 2 cu v 0. nd 4 cd v 9999.
DSF idd "12" tb "19760101.000000" pri 3 q 5. dsf
link
LINK id 13 nm "Monding" nu 3 cu v 0. nd 9 cd v 9999. link
DSF idd 13 tb "19760101" pri 2 q 1. dsf
LINK id 14 nm "Kanaalmonding" nu 4 cu v 0. nd 9 cd v 9999. link
"""

DISTRICTS = """
DW id 5 nm "District"
KEY oid 5 kty "e" rid 1 nid 3 ds "Inlaat" cp "v" 7. fr 1. key
dw
"""

EXCHANGES = """
UEX gid "3" gn "DIW" nid "3" tb "19000101" te "20980101" uc "Fabriek" pri 5 ty "e" qd 2.0 cl 147.0 uex
"""


def model_with_allocation(directory: Path, nodes_text: str = NODES, districts_text: str = DISTRICTS) -> ribasim.Model:
    """The model with allocation of the small network of `nodes_text`, `LINKS` and `districts_text`."""
    for name, content in (("nds", nodes_text), ("lnks", LINKS), ("dwkeys", districts_text), ("fixed", EXCHANGES)):
        (directory / f"{name}.txt").write_text(content, encoding="latin-1")
    of_network = read_schematization(directory)
    dates = pd.DatetimeIndex(["2017-01-01", "2017-01-11"])
    nodes = of_network.nodes.index
    results = {NODE_EXCHANGES[0]: pd.DataFrame(0.0, index=dates, columns=nodes)}
    river_discharges = pd.DataFrame({1: [8.0, 40.0]}, index=dates)
    points = gpd.GeoSeries([Point(10_000.0 * position, 0.0) for position in range(len(nodes))], index=nodes)
    district_exchanges = pd.DataFrame(
        {
            "district": [5, 5],
            "node_id": [3, 3],
            "use": ["oth", "wf_#"],
            "kind": ["e", "e"],
            "date": [dates[0], dates[1]],
            "priority": [3, 4],
            "desired": [1.0, 2.0],
            "allocated": [1.0, 2.0],
        }
    )
    return build_model(
        of_network, results, river_discharges, points, dates, pd.Timestamp("2017-01-21"), district_exchanges
    )


def test_build_model_with_allocation(tmp_path: Path):
    model = model_with_allocation(tmp_path)
    node = model.node.df
    assert node["meta_key"].is_unique
    types = node.set_index("meta_key")["node_type"]
    link = model.link.df
    connected = set(
        zip(node.loc[link["from_node_id"], "meta_key"], node.loc[link["to_node_id"], "meta_key"], strict=True)
    )

    # each node of DM has a Basin for its water and one for what it discharges; the boundary is a Terminal
    assert types["dm:9"] == "Terminal"
    basins = set(types.index[types == "Basin"])
    assert {f"dm:{node_id}{part}" for node_id in (1, 2, 3, 4) for part in ("", ":discharge")} <= basins
    # allocation sets what a node without level control discharges, and a node with it has a weir at its target level
    assert types[["node:1:release", "node:2:release"]].tolist() == ["Pump", "TabulatedRatingCurve"]
    weir = model.tabulated_rating_curve.static.df
    weir = weir[weir["node_id"] == node.index[node["meta_key"] == "node:2:release"][0]]
    assert weir["level"].tolist() == [10.0, 10.0 + WEIR_RANGE]
    assert weir["flow_rate"].tolist() == [0.0, LARGE_FLOW]
    profile = model.basin.profile.df
    below = profile[profile["node_id"] == node.index[node["meta_key"] == "dm:2:discharge"][0]]
    assert below["level"].max() < 9.0 and below["level"].mean() == BELOW_WEIR_LEVEL
    # the river discharges into the storage of the node with level control
    assert ("dm:1:discharge", "link:10:discharge:down") in connected
    assert ("link:10:discharge:down", "dm:2") in connected

    # the rule by the flow of the river divides the discharge of node 2 with a rating curve per route
    assert ("dm:2:discharge", "node:2:divide") in connected
    assert ("node:2:divide", "node:2:divided") in connected
    assert types[["link:11:share", "link:12:share"]].tolist() == ["TabulatedRatingCurve"] * 2
    # these links have no supply Pump: what flows over them supplies the node below, and the rest is its discharge
    assert "link:11:supply:down" not in types.index
    assert ("link:11:share", "link:11:below") in connected
    assert ("link:11:take", "dm:3") in connected
    assert ("link:11:pass", "dm:3:discharge") in connected
    assert ("link:10:supply:down", "dm:2") in connected

    # the desired flow of a link of the rule is a FlowDemand up to the share of the link in the flow of the river
    assert ("flushing:12", "link:12:share") in connected
    demand = model.flow_demand.time.df
    assert demand["demand"].tolist() == [2.0, 5.0]
    assert demand["demand_priority"].tolist() == [flow_priority(3)] * 2
    # that of another link is a UserDemand that returns to the node the link goes to
    assert {("dm:3", "flushing:13"), ("flushing:13", "dm:9")} <= connected
    # the seepage of node 3 is its infiltration
    forcing = model.basin.time.df
    assert forcing.loc[forcing["node_id"] == node.index[node["meta_key"] == "dm:3"][0], "infiltration"].tolist() == [
        0.5,
        0.5,
    ]
    # the extractions of the district and the fixed extraction
    assert {("dm:3", "district:5:3"), ("district:5:3", "dm:3"), ("dm:3", "fixed:diw:3")} <= connected
    users = model.user_demand.time.df
    of_district = users[users["node_id"] == node.index[node["meta_key"] == "district:5:3"][0]]
    assert of_district["demand_priority"].tolist() == [flow_priority(3)] * 2 + [flow_priority(4)] * 2
    assert of_district["demand"].tolist() == [1.0, 0.0, 0.0, 2.0]
    # what is for flushing returns
    assert of_district["return_factor"].tolist() == [0.0, 1.0, 0.0, 1.0]
    # the district desires less than the capacity of its key
    assert "district:5:3:intake" not in types.index

    # the levels: fixed for the Basins without level control, low below the weir, and that of the level control
    assert set(types.index[types == "LevelDemand"]) == {"level:fixed", "level:weir", "level:2"}
    assert ("level:weir", "dm:2:discharge") in connected
    assert ("level:2", "dm:2") in connected
    assert ("level:fixed", "dm:3") in connected and ("level:fixed", "dm:3:discharge") in connected
    assert not any(target == "node:2:divided" for source, target in connected if source.startswith("level:"))
    of_pool = model.level_demand.time.df
    assert sorted(set(of_pool["demand_priority"])) == [level_priority(1), level_priority(11)]
    assert of_pool["min_level"].tolist() == [9.0, 9.0, 10.0, 10.0]

    model.write(tmp_path / "model" / "dm_emulation.toml")
    assert isinstance(ribasim.Model.read(tmp_path / "model" / "dm_emulation.toml"), ribasim.Model)


def test_build_model_with_allocation_divides_by_fixed_fractions(tmp_path: Path):
    fixed = NODES.replace('crit "r" tbl TBLE\n9999. v 0.75 0.25 <', 'crit "t" tbl TBLE\n19760101 v 0.75 0.25 <')
    assert fixed != NODES
    model = model_with_allocation(tmp_path, fixed)
    node, link = model.node.df, model.link.df
    key = node["meta_key"]
    types = node.set_index("meta_key")["node_type"]

    # a Junction divides the discharge of node 2 by the fractions of its key, without rating curves
    assert types["node:2:divided"] == "Junction"
    assert "link:11:share" not in types.index and "link:12:share" not in types.index
    static = model.junction.static.df
    assert key[static["to_node_id"]].tolist() == ["dm:3:discharge", "dm:4:discharge"]
    assert static["fraction"].tolist() == [0.75, 0.25]
    # its links out are the links of DM, and these are supply routes as well
    out = link[link["from_node_id"] == node.index[key == "node:2:divided"][0]]
    assert out["meta_dm_link"].tolist() == [11, 12] and out["meta_dm_sign"].tolist() == [1, 1]
    assert {"link:11:supply:down", "link:12:supply:down"} <= set(types.index)

    model.write(tmp_path / "model" / "dm_emulation.toml")
    assert isinstance(ribasim.Model.read(tmp_path / "model" / "dm_emulation.toml"), ribasim.Model)


def test_build_model_with_allocation_limits_districts_to_the_capacity_of_their_key(tmp_path: Path):
    limited = DISTRICTS.replace('cp "v" 7.', 'cp "v" 1.5')
    assert limited != DISTRICTS
    model = model_with_allocation(tmp_path, districts_text=limited)
    node = model.node.df
    key = node["meta_key"]
    types = node.set_index("meta_key")["node_type"]
    link = model.link.df
    connected = set(zip(key[link["from_node_id"]], key[link["to_node_id"]], strict=True))

    # the district desires 2 m3/s on the second date: it extracts from a Basin that a Pump of 1.5 m3/s fills
    assert types[["district:5:3:capacity", "district:5:3:intake"]].tolist() == ["Pump", "Basin"]
    assert {
        ("dm:3", "district:5:3:capacity"),
        ("district:5:3:capacity", "district:5:3:intake"),
        ("district:5:3:intake", "district:5:3"),
        ("district:5:3", "dm:3"),
        ("level:fixed", "district:5:3:intake"),
    } <= connected
    assert ("dm:3", "district:5:3") not in connected
    static = model.pump.static.df
    capacity = static[static["node_id"] == node.index[key == "district:5:3:capacity"][0]]
    assert capacity["max_flow_rate"].tolist() == [1.5]
    assert capacity["allocation_controlled"].tolist() == [True]
    # the UserDemand keeps the desired extraction of DM, so that what the capacity holds back is a shortage
    users = model.user_demand.time.df
    assert users.loc[users["node_id"] == node.index[key == "district:5:3"][0], "demand"].max() == 2.0

    model.write(tmp_path / "model" / "dm_emulation.toml")
    assert isinstance(ribasim.Model.read(tmp_path / "model" / "dm_emulation.toml"), ribasim.Model)


def test_compare_and_summarize_shortages():
    dates = pd.DatetimeIndex(["2018-05-21", "2018-06-01"])
    # the last two are the desired flow of link 9: its UserDemand, and its rating curve of a rule by a river
    keys = ["district:5:1", "district:5:2", "fixed:diw:1", "flushing:9", "link:9:share"]
    simulated = {
        "demand": pd.DataFrame([[1.0, 2.0, 4.0, 6.0, 4.0], [1.0, 2.0, 4.0, 6.0, 4.0]], index=dates, columns=keys),
        "unallocated": pd.DataFrame([[0.0] * 5, [0.5, 0.5, 0.0, 2.0, 0.0]], index=dates, columns=keys),
        "shortage": pd.DataFrame([[0.0] * 5, [0.5, 1.0, 0.0, 2.0, 1.0]], index=dates, columns=keys),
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
