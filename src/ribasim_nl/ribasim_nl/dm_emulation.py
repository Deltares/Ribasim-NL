"""Emulate the distribution model DM of the LHM with a Ribasim model, and compare its flows per decade with DM.

DM, see `ribasim_nl.dm_schematization`, is the national surface water network of the LHM. This prototype turns its
schematization into a small Ribasim model that runs in seconds, as a test bed that can be verified against the results
of DM itself. It is not part of the pipeline. `pixi run python -m ribasim_nl.dm_emulation` builds the model, runs it
and writes the comparison.

The model has no allocation yet: the extractions and discharges that DM realized are imposed, so that the comparison
tests the translation of the network and its distribution rules.

- A standard node and a river node are a Basin, a river with a FlowBoundary. A boundary node that refers to a node of
  another subnetwork is that node; the others are a Terminal.
- The extractions and discharges of a node are the drainage and infiltration of its Basin: of the districts of Mozart,
  divided over the nodes with the district keys, the net precipitation and the other exchanges, all as DM realized.
- A route of a distribution key is a Pump on its link. A discharge route pumps when its Basin is above its target
  level, a supply route when the Basin it supplies is below it. The fraction of a route is the share of its Pump in
  the capacity of the routes, which works since a Pump goes from no flow to its flow rate over a small level range.
  Routes that DM uses when the others fall short, and the steps of a rule by flow, are Pumps that start one such range
  further from the target level.
- A desired flow of a link, for flushing, is a Pump that always runs, at the flow that DM realized.

See `NOT_TRANSLATED` for what DM does and this model does not.
"""

import argparse
import ast
import operator
from collections.abc import Callable
from pathlib import Path

import geopandas as gpd
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import ribasim
import xarray as xr
from ribasim.input_base import NodeData
from ribasim.nodes import basin, flow_boundary, pump
from shapely.geometry import Point

from ribasim_nl.cloud import CloudStorage
from ribasim_nl.dm_mozart import read_mpx
from ribasim_nl.dm_schematization import Schematization, read_exchanges, read_schematization
from ribasim_nl.lhm_comparison import LHM_DIR
from ribasim_nl.run_model import run
from ribasim_nl.settings import settings

DM_INPUT_DIR = LHM_DIR / "dm/txtfiles_git"
DM_RESULTS_DIR = LHM_DIR / "dm/results"
DM_POLYGONS = LHM_DIR / "coupling/DMnetwerk_V8_201602.shp"
MODEL_DIR = settings.ribasim_nl_data_dir / "Rijkswaterstaat/modellen/dm_emulation"
RIVER_DISCHARGES = "DMdecadeafvoeren.txt"
INPUT_FILES = ("nds.txt", "lnks.txt", "dwkeys.txt", "fixed.txt", RIVER_DISCHARGES)
# The first decade of the results of DM
DM_START = "2010-01-01"
LINK_FLOW = "Debieten in het netwerk"
FLUSHING = ("Vraag doorspoeling netwerk", "Tekort doorspoeling netwerk")
# The tables with what a node receives, in m3/s
NODE_EXCHANGES = ("Netto neerslag", "Overige netto lozingen")
# The desired flow of the districts and its reduction, of their discharges and of their extractions
DISTRICT_EXCHANGES = {
    "d": ("Gewenste Lozingen DW (D)", "Reductie lozingen DW"),
    "e": ("Gewenste Onttrekkingen DW (D)", "Reductie onttrekkingen DW"),
}
RESULT_TABLES = (
    LINK_FLOW,
    *FLUSHING,
    *NODE_EXCHANGES,
    *(name for names in DISTRICT_EXCHANGES.values() for name in names),
)

CRS = "EPSG:28992"
# A capacity from this value on [m3/s] stands for no limit in DM
UNLIMITED = 9000.0
# The flow rate of the Pumps of a node without a limit [m3/s], more than any flow in the network
LARGE_FLOW = 20000.0
# The level range over which a Pump goes from no flow to its flow rate [m], the default of Ribasim
LEVEL_RANGE = 0.02
# The area of a Basin is at least this [m2], and its bottom is this far below its lowest level [m]
MIN_AREA = 1e6
DEPTH = 5.0
# Nodes without a polygon are placed this far from their neighbours [m]
OFFSET = 4000.0
# Flows agree when their mean absolute difference per decade is within this fraction of the mean flow of DM, or
# within this flow [m3/s]
RELATIVE_TOLERANCE = 0.1
ABSOLUTE_TOLERANCE = 0.1

# The colours of the pictures: DM and what agrees with it, the simulation and what differs, and what recedes
COLORS = {"dm": "#257de0", "simulated": "#f47230", "neutral": "#b8b8b8", "grid": "#e6e6e6", "text": "#191919"}

NOT_TRANSLATED = (
    "Priorities: the demands are not reduced by the model in order of their priority; it gets what DM realized.",
    "Level control by priority: a Basin below its target level takes water at the capacity of its supply routes, "
    "where DM fills it with the lowest priority, and uses its storage down to critical levels for higher priorities.",
    "Rules by chloride concentration (criteria k and c): the first row of the rule holds, the norm is not tested.",
    "Rules by the flow of a river (criterion r): its fractions divide the discharge of the node, and its limit of "
    "the capacity holds for the supply routes only.",
    "Rules by the flow of the node (criterion q): the routes fill up in the order of the rows, each row with what "
    "it adds; fractions that step with the flow are followed at the margin only.",
    "Capacities by level of a link and of a district key: the largest capacity of the table holds.",
    "Desired flows: a flushing Pump adds its flow to the discharge that already uses the link, where DM raises "
    "the flow of the link to the desired flow.",
    "Supply fractions that DM adjusts by the ratio of the capacities when a route falls short.",
    "Fixed levels: every node has storage, also those that DM gives a fixed level.",
    "The reduction of discharges in proportion to their priority, the coupled discharges and the chloride "
    "concentrations.",
)

FUNCTIONS: dict[str, Callable[..., float]] = {"min": min, "max": max}
# The flow of a node and of a district in the formula of a rule
FLOW_NAMES = ("qn", "qdw")
BINARY_OPERATORS: dict[type[ast.operator], Callable[[float, float], float]] = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
}
UNARY_OPERATORS: dict[type[ast.unaryop], Callable[[float], float]] = {ast.USub: operator.neg, ast.UAdd: operator.pos}


def download_dm() -> None:
    """Download the input and the result tables of DM and its polygons from the cloud storage, if they are missing."""
    paths = [DM_INPUT_DIR / name for name in INPUT_FILES]
    paths += [DM_RESULTS_DIR / f"{name}.mpx" for name in RESULT_TABLES]
    missing = [path for path in [*paths, DM_POLYGONS] if not path.exists()]
    if missing:
        CloudStorage().synchronize(missing)


def read_results(directory: Path) -> dict[str, pd.DataFrame]:
    """The result tables of DM that the emulation uses, each with a row per decade and a column per ID."""
    return {name: read_mpx(Path(directory) / f"{name}.mpx", DM_START) for name in RESULT_TABLES}


def read_river_discharges(path: Path, dates: pd.DatetimeIndex) -> pd.DataFrame:
    """The discharge [m3/s] of the river nodes of DM on the first days of decades, with a column per node."""
    exchanges = read_exchanges(path)
    exchanges["start"] = pd.to_datetime(exchanges["start"], format="%Y%m%d")
    discharges = exchanges.pivot_table(index="start", columns="node_id", values="flow_rate", aggfunc="sum")
    missing = dates.difference(discharges.index)
    assert missing.empty, f"No river discharges on {list(missing[:3])}"
    return discharges.loc[dates]


def evaluate(formula: str, flow: float) -> float:
    """The value of the formula of a rule: arithmetic, `min` and `max` with numbers and the flow [m3/s]."""

    def value(node: ast.expr) -> float:
        if isinstance(node, ast.Constant) and isinstance(node.value, int | float):
            return float(node.value)
        if isinstance(node, ast.Name) and node.id.lower() in FLOW_NAMES:
            return flow
        if isinstance(node, ast.BinOp) and type(node.op) in BINARY_OPERATORS:
            return BINARY_OPERATORS[type(node.op)](value(node.left), value(node.right))
        if isinstance(node, ast.UnaryOp) and type(node.op) in UNARY_OPERATORS:
            return UNARY_OPERATORS[type(node.op)](value(node.operand))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id.lower() in FUNCTIONS:
            assert not node.keywords, f"The formula {formula!r} has a call with keywords"
            return FUNCTIONS[node.func.id.lower()](*(value(argument) for argument in node.args))
        raise ValueError(f"The formula {formula!r} has more than arithmetic with the flow")

    return value(ast.parse(formula.strip(), mode="eval").body)


def day_of_year(dates: pd.DatetimeIndex) -> np.ndarray:
    """Month and day of dates as the number MMDD, which is how DM compares dates when it ignores the year."""
    return np.asarray(dates.month * 100 + dates.day)


def yearly_rows(starts: np.ndarray, dates: pd.DatetimeIndex) -> np.ndarray:
    """The row that holds on each date, of rows that start on dates YYYYMMDD of which the year is ignored."""
    days = np.asarray(starts, dtype=int) % 10000
    assert (np.diff(days) > 0).all(), f"The dates of the rows do not increase within a year: {starts}"
    rows = np.searchsorted(days, day_of_year(dates), side="right") - 1
    # before the first date of the year the last row of the year before holds
    rows[rows < 0] = len(days) - 1
    return rows


def main_rule(rules: pd.DataFrame) -> pd.DataFrame:
    """The rule that sets the fractions among the rules of the routes of a node or district.

    A rule with criterion `c` only tests the quality of the water of another rule and is left out.
    """
    rules = rules[rules["criterion"] != "c"]
    return rules[rules["criterion"] == rules["criterion"].iloc[0]] if len(rules) else rules


def route_flows(rule: pd.DataFrame, row: int, n_route: int, flow: float) -> np.ndarray:
    """The flow [m3/s] of each route by a row of a rule, at a flow of the node or district."""
    flows = np.zeros(n_route)
    selected = rule[rule["row"] == row]
    for route, fraction, formula in zip(selected["route"], selected["fraction"], selected["formula"], strict=True):
        if route < n_route:
            flows[route] = flow * (evaluate(formula, flow) if formula else fraction)
    return flows


def fractions(rule: pd.DataFrame, n_route: int, dates: pd.DatetimeIndex, flows: np.ndarray | None) -> np.ndarray:
    """The fraction of each route on each date by a rule, as dates by routes.

    The row of the rule follows from the date (criterion `t`) or from `flows` (`q` and `r`): of the node, the district
    or the reference node. Of other rules the first row holds. Without a rule the routes share equally.
    """
    if rule.empty:
        return np.full((len(dates), n_route), 1 / n_route)
    criterion = rule["criterion"].iloc[0]
    thresholds = rule.drop_duplicates("row").sort_values("row")["threshold"].to_numpy()
    if criterion == "t":
        rows = yearly_rows(thresholds, dates)
    elif criterion in ("q", "r"):
        assert flows is not None, f"A rule with criterion {criterion} needs flows"
        # the first row with a threshold that the flow does not exceed
        rows = np.minimum(np.searchsorted(thresholds, flows, side="left"), len(thresholds) - 1)
    else:
        rows = np.zeros(len(dates), dtype=int)
    if rule["formula"].eq("").all():
        table = np.zeros((len(thresholds), n_route))
        known = rule[rule["route"] < n_route]
        table[known["row"], known["route"]] = known["fraction"]
        return table[rows]
    assert flows is not None, "A rule with a formula needs flows"
    small = 1e-6
    return np.array(
        [
            route_flows(rule, row, n_route, max(flow, small)) / max(flow, small)
            for row, flow in zip(rows, flows, strict=True)
        ]
    )


def flow_tiers(rule: pd.DataFrame, capacity: np.ndarray, dates: pd.DatetimeIndex, flows: np.ndarray | None):
    """The flow rates [m3/s] of the Pumps of the routes of a node, as a list of tiers of dates by routes.

    The Pumps of a tier start when those of the tier before run at their flow rate. `capacity` is that of the link of
    each route on each date. For a rule by fractions the first tier has the fractions of the largest flow that fits
    in the capacities, and the second what is left of the capacities: the routes that DM uses when the others fall
    short. For a rule by the flow of the node (`q`) each row is a tier, with what it adds to the flow of each route.
    """
    n_route = capacity.shape[1]
    capacity = np.where(capacity >= UNLIMITED, LARGE_FLOW, capacity)
    if len(rule) and rule["criterion"].iloc[0] == "q":
        tiers = []
        lower = 0.0
        used = np.zeros_like(capacity)
        thresholds = rule.drop_duplicates("row").sort_values("row")
        for row, threshold in zip(thresholds["row"], thresholds["threshold"], strict=True):
            upper = min(threshold, LARGE_FLOW)
            if upper <= lower:
                continue
            start = route_flows(rule, row, n_route, lower) if lower > 0 else np.zeros(n_route)
            added = np.maximum(route_flows(rule, row, n_route, upper) - start, 0.0)
            tier = np.minimum(np.broadcast_to(added, capacity.shape), capacity - used)
            used = used + tier
            tiers.append(tier)
            lower = upper
    else:
        share = fractions(rule, n_route, dates, flows)
        total = share.sum(axis=1, keepdims=True)
        share = np.divide(share, total, out=np.zeros_like(share), where=total > 0)
        with np.errstate(divide="ignore", invalid="ignore"):
            limit = np.where(share > 0, capacity / share, np.inf).min(axis=1, keepdims=True)
        first = share * np.where(np.isfinite(limit), limit, 0.0)
        rest = np.where(limit >= LARGE_FLOW, 0.0, capacity - first)
        tiers = [first, rest]
    return [tier for tier in tiers if tier.max() > 0]


def node_routes(schematization: Schematization) -> pd.DataFrame:
    """The routes of the keys of the nodes, with their link, direction and capacity.

    A route goes from `source` to `target`: for a discharge key from the node to the node of the key, for a supply key
    the other way. Its link is the one between the two nodes with the largest capacity [m3/s] in that direction;
    `sign` is 1 if the route follows the link and -1 if it goes against it.
    """
    links = schematization.links
    rows = []
    for key in schematization.keys.to_dict("records"):
        owner, other = key["owner"], key["node_id"]
        source, target = (owner, other) if key["kind"] == "d" else (other, owner)
        along = links[(links["from_node_id"] == source) & (links["to_node_id"] == target)]
        against = links[(links["from_node_id"] == target) & (links["to_node_id"] == source)]
        options = [(capacity, link_id, 1) for link_id, capacity in along["capacity_down"].items()]
        options += [(capacity, link_id, -1) for link_id, capacity in against["capacity_up"].items()]
        assert options, f"No link between the nodes {owner} and {other} of a key"
        capacity, link_id, sign = max(options, key=lambda option: option[0])
        rows.append(
            {
                "owner": owner,
                "kind": key["kind"],
                "route": key["route"],
                "source": source,
                "target": target,
                "link_id": link_id,
                "sign": sign,
                "capacity": capacity,
            }
        )
    return pd.DataFrame(rows)


def model_nodes(schematization: Schematization) -> pd.Series:
    """The node of the model of each node of DM: a boundary that refers to a node of another subnetwork is that node."""
    nodes = schematization.nodes
    refers = (nodes["type"] == "boundary") & (nodes["reference_node"] > 0)
    merged = pd.Series(np.where(refers, nodes["reference_node"], nodes.index), index=nodes.index)
    assert (nodes["type"].reindex(merged[refers]) == "standard").all(), "Boundary nodes refer to standard nodes"
    return merged


def node_points(schematization: Schematization, polygons: gpd.GeoDataFrame) -> gpd.GeoSeries:
    """A point per node of DM: in its polygon, or else near the nodes it has links with."""
    codes = polygons["DMID_CODE"].astype(str).str.extract(r"(\d+)")[0]
    known = polygons[codes.notna()].assign(node_id=codes.dropna().astype(int)).dissolve("node_id")
    in_polygon = known.representative_point()
    nodes = schematization.nodes.index
    points = {node: in_polygon[node] for node in nodes if node in in_polygon.index}
    assert points, "No node of DM has a polygon"
    links = schematization.links
    neighbours: dict[int, list[int]] = {node: [] for node in nodes}
    for a, b in zip(links["from_node_id"], links["to_node_id"], strict=True):
        neighbours[a].append(b)
        neighbours[b].append(a)
    missing = [node for node in nodes if node not in points]
    while missing:
        placed = {}
        for node in missing:
            near = [points[other] for other in neighbours[node] if other in points]
            if near:
                # in a direction that differs between the nodes without a polygon of the same neighbours
                angle = (node % 12) * np.pi / 6
                x = np.mean([point.x for point in near]) + OFFSET * np.cos(angle)
                y = np.mean([point.y for point in near]) + OFFSET * np.sin(angle)
                placed[node] = Point(x, y)
        if not placed:
            # a part of the network without any polygon: in a row to the east of the rest
            x = max(point.x for point in points.values()) + 2 * OFFSET
            y = np.mean([point.y for point in points.values()])
            placed = {node: Point(x, y + position * OFFSET) for position, node in enumerate(missing)}
        points.update(placed)
        missing = [node for node in missing if node not in points]
    return gpd.GeoSeries(pd.Series(points).reindex(nodes), crs=CRS)


def node_exchanges(
    schematization: Schematization, results: dict[str, pd.DataFrame], dates: pd.DatetimeIndex
) -> pd.DataFrame:
    """What each node of the model receives [m3/s] per decade as DM realized it, negative for a net extraction.

    The sum of the net precipitation, the other exchanges, and the discharges less the extractions of the districts,
    which are divided over the nodes with the keys and rules of the districts.
    """
    nodes = schematization.nodes.index
    exchanges = pd.DataFrame(0.0, index=dates, columns=nodes)
    for name in NODE_EXCHANGES:
        exchanges += results[name].loc[dates].reindex(columns=nodes, fill_value=0.0)
    keys = dict(tuple(schematization.district_keys.groupby(["owner", "kind"])))
    rules = dict(tuple(schematization.district_rules.groupby(["owner", "kind"])))
    for kind, (desired, reduction) in DISTRICT_EXCHANGES.items():
        realized = (results[desired] - results[reduction]).loc[dates]
        for district in realized.columns[(realized != 0).any()]:
            if (district, kind) not in keys:
                # DM has no route for this flow either
                continue
            targets = keys[district, kind].sort_values("route")["node_id"].to_numpy()
            flows = realized[district].to_numpy()
            rule = main_rule(rules.get((district, kind), schematization.district_rules.iloc[:0]))
            share = fractions(rule, len(targets), dates, flows)
            for route, node in enumerate(targets):
                exchanges[node] += (1 if kind == "d" else -1) * share[:, route] * flows
    return exchanges.T.groupby(model_nodes(schematization)).sum().T


def target_levels(schematization: Schematization, dates: pd.DatetimeIndex) -> pd.DataFrame:
    """The target level [m NAP] of each node per decade: that of its level control, and 0 without it."""
    levels = pd.DataFrame(0.0, index=dates, columns=schematization.nodes.index)
    tables = schematization.level_tables
    for node, table in tables[tables["table"] == "dl"].groupby("node_id"):
        levels[node] = table["value"].to_numpy()[yearly_rows(table["key"].to_numpy(), dates)]
    return levels


def varies(values: np.ndarray | None) -> bool:
    """Whether values differ between the dates."""
    return values is not None and bool((values != values[0]).any())


def add_pump(
    model: ribasim.Model,
    point: Point,
    key: str,
    link_id: int,
    sign: int,
    dates: pd.DatetimeIndex,
    flow_rate: np.ndarray,
    min_upstream_level: np.ndarray | None = None,
    max_downstream_level: np.ndarray | None = None,
) -> NodeData:
    """Add the Pump of a route or desired flow of a link of DM, with a static table if it is the same on all dates."""
    node = ribasim.Node(geometry=point, name=key, meta_key=key, meta_dm_link=link_id, meta_dm_sign=sign)
    n_row = len(dates) if any(varies(values) for values in (flow_rate, min_upstream_level, max_downstream_level)) else 1
    minimum = [None] * n_row if min_upstream_level is None else min_upstream_level[:n_row].tolist()
    maximum = [None] * n_row if max_downstream_level is None else max_downstream_level[:n_row].tolist()
    flow_rates = flow_rate[:n_row].tolist()
    if n_row == 1:
        return model.pump.add(
            node, [pump.Static(flow_rate=flow_rates, min_upstream_level=minimum, max_downstream_level=maximum)]
        )
    table = pump.Time(time=dates, flow_rate=flow_rates, min_upstream_level=minimum, max_downstream_level=maximum)
    return model.pump.add(node, [table])


def between(a: Point, b: Point, position: int) -> Point:
    """A point between two points, at a distance from their middle that differs per position."""
    step = 0.5 + 0.08 * ((position + 1) // 2) * (-1 if position % 2 else 1)
    return Point(a.x + step * (b.x - a.x), a.y + step * (b.y - a.y))


def build_model(
    schematization: Schematization,
    results: dict[str, pd.DataFrame],
    river_discharges: pd.DataFrame,
    points: gpd.GeoSeries,
    dates: pd.DatetimeIndex,
    endtime: pd.Timestamp,
) -> ribasim.Model:
    """The Ribasim model of the DM schematization for the decades `dates`, see the module for how it is translated."""
    nodes = schematization.nodes
    merged = model_nodes(schematization)
    targets = target_levels(schematization, dates)
    exchanges = node_exchanges(schematization, results, dates)
    model = ribasim.Model(starttime=dates[0], endtime=endtime, crs=CRS)

    # Basins, and Terminals for the boundaries of the network
    model_node: dict[int, NodeData] = {}
    level_tables = schematization.level_tables
    for node_id, node in zip(nodes.index.tolist(), nodes.to_dict("records"), strict=True):
        key = f"dm:{node_id}"
        if node["type"] == "boundary":
            if merged[node_id] == node_id:
                model_node[node_id] = model.terminal.add(
                    ribasim.Node(geometry=points[node_id], name=node["name"], meta_key=key)
                )
            continue
        table = level_tables[(level_tables["node_id"] == node_id) & (level_tables["table"] == "la")]
        if len(table):
            level = [table["key"].iloc[0] - DEPTH, *table["key"]]
            area = [table["value"].iloc[0] * 1e6, *(table["value"] * 1e6)]
        else:
            level = [-DEPTH, DEPTH]
            area = [max(node["area"], MIN_AREA)] * 2
        exchange = exchanges[node_id].to_numpy()
        model_node[node_id] = model.basin.add(
            ribasim.Node(geometry=points[node_id], name=node["name"], meta_key=key, meta_dm_type=node["type"]),
            [
                basin.Profile(level=level, area=area),
                basin.State(level=[targets[node_id].iloc[0]]),
                basin.Time(time=dates, drainage=np.maximum(exchange, 0.0), infiltration=np.maximum(-exchange, 0.0)),
            ],
        )
    for node_id in merged.index[merged != merged.index]:
        model_node[node_id] = model_node[merged[node_id]]

    # the discharge of the rivers
    for node_id in nodes.index[nodes["type"] == "river"]:
        point = Point(points[node_id].x - OFFSET / 2, points[node_id].y)
        key = f"river:{node_id}"
        boundary = model.flow_boundary.add(
            ribasim.Node(geometry=point, name=nodes.at[node_id, "name"], meta_key=key),
            [flow_boundary.Time(time=dates, flow_rate=river_discharges[node_id].to_numpy())],
        )
        model.link.add(boundary, model_node[node_id])

    # the routes of the keys
    routes = node_routes(schematization)
    rules = {key: main_rule(group) for key, group in schematization.rules.groupby(["owner", "kind"])}
    no_rule = schematization.rules.iloc[:0]
    # a rule by the flow of a river limits the capacity of the links of its routes to its fraction of that flow
    limits: dict[tuple[int, int], np.ndarray] = {}
    for (owner, kind), rule in rules.items():
        if len(rule) and rule["criterion"].iloc[0] == "r":
            of_owner = routes[(routes["owner"] == owner) & (routes["kind"] == kind)].sort_values("route")
            flows = river_discharges[rule["reference_node"].iloc[0]].to_numpy()
            share = fractions(rule, len(of_owner), dates, flows)
            for route, link_id, sign in zip(of_owner["route"], of_owner["link_id"], of_owner["sign"], strict=True):
                limits[link_id, sign] = share[:, route] * flows
    n_pump: dict[int, int] = {}
    level_control = schematization.level_control
    for (owner, kind), of_owner in routes.groupby(["owner", "kind"]):
        of_owner = of_owner.sort_values("route")
        if nodes.at[owner, "type"] == "boundary":
            continue
        rule = rules.get((owner, kind), no_rule)
        capacity = np.tile(of_owner["capacity"].to_numpy(dtype=float), (len(dates), 1))
        flows = None
        if len(rule) and rule["criterion"].iloc[0] == "r":
            flows = river_discharges[rule["reference_node"].iloc[0]].to_numpy()
        if kind == "e":
            for route, (link_id, sign) in enumerate(zip(of_owner["link_id"], of_owner["sign"], strict=True)):
                if (link_id, sign) in limits:
                    capacity[:, route] = np.minimum(capacity[:, route], limits[link_id, sign])
        target = targets[owner].to_numpy()
        for tier, flow_rates in enumerate(flow_tiers(rule, capacity, dates, flows)):
            for route, record in enumerate(of_owner.to_dict("records")):
                source, sink = merged[record["source"]], merged[record["target"]]
                if flow_rates[:, route].max() <= 0 or source == sink:
                    continue
                minimum = maximum = None
                if kind == "d":
                    minimum = target + tier * LEVEL_RANGE
                else:
                    maximum = target - tier * LEVEL_RANGE
                    if source in level_control.index:
                        minimum = np.full(len(dates), level_control.at[source, "min_level"])
                link_id = record["link_id"]
                position = n_pump[link_id] = n_pump.get(link_id, -1) + 1
                node = add_pump(
                    model,
                    between(points[record["source"]], points[record["target"]], position),
                    f"link:{link_id}:{kind}:{owner}:{tier}",
                    link_id,
                    record["sign"],
                    dates,
                    flow_rates[:, route],
                    minimum,
                    maximum,
                )
                model.link.add(model_node[source], node)
                model.link.add(node, model_node[sink])

    # a river without a discharge route loses the water that is not extracted from it
    for node_id in nodes.index[nodes["type"] == "river"]:
        if not ((routes["owner"] == node_id) & (routes["kind"] == "d")).any():
            point = Point(points[node_id].x + OFFSET / 2, points[node_id].y)
            spill = model.terminal.add(
                ribasim.Node(geometry=Point(point.x + OFFSET / 2, point.y), meta_key=f"spill:{node_id}")
            )
            node = add_pump(
                model,
                point,
                f"spill:{node_id}:pump",
                0,
                0,
                dates,
                np.full(len(dates), LARGE_FLOW),
                min_upstream_level=targets[node_id].to_numpy(),
            )
            model.link.add(model_node[node_id], node)
            model.link.add(node, spill)

    # the desired flows, as far as DM realized them
    flushing = (results[FLUSHING[0]] - results[FLUSHING[1]]).loc[dates]
    links = schematization.links
    ends: dict[int, tuple[int, int]] = {
        link_id: (source, sink)
        for link_id, source, sink in zip(links.index, links["from_node_id"], links["to_node_id"], strict=True)
    }
    for link_id in (int(link_id) for link_id in flushing.columns[(flushing > 0).any()]):
        if link_id not in ends:
            continue
        source, sink = ends[link_id]
        if merged[source] == merged[sink] or nodes.at[merged[source], "type"] == "boundary":
            continue
        position = n_pump[link_id] = n_pump.get(link_id, -1) + 1
        node = add_pump(
            model,
            between(points[source], points[sink], position),
            f"link:{link_id}:flushing",
            link_id,
            1,
            dates,
            np.maximum(flushing[link_id].to_numpy(), 0.0),
        )
        model.link.add(model_node[source], node)
        model.link.add(node, model_node[sink])
    return model


def decade_of(times: pd.DatetimeIndex) -> pd.DatetimeIndex:
    """The first day of the decade of each time: the 1st, 11th or 21st of the month."""
    days = np.select([times.day <= 10, times.day <= 20], [1, 11], 21)
    return pd.DatetimeIndex(pd.to_datetime({"year": times.year, "month": times.month, "day": days}))


def simulated_link_flows(model: ribasim.Model, results_dir: Path) -> pd.DataFrame:
    """The simulated flow [m3/s] per decade of each link of DM: the sum of the flows of its Pumps, by their direction."""
    pumps = model.node.df[model.node.df["node_type"] == "Pump"]
    pumps = pumps[pumps["meta_dm_sign"] != 0]
    link = model.link.df
    outflow_link = pd.Series(link.index, index=link["from_node_id"])[pumps.index]
    with xr.open_dataset(results_dir / "flow.nc") as dataset:
        flow = pd.DataFrame(dataset["flow_rate"].transpose("time", "link_id").to_pandas())
    signed = flow[outflow_link.to_numpy()] * pumps["meta_dm_sign"].to_numpy()
    signed.columns = pumps["meta_dm_link"].to_numpy().astype(int)
    per_link = signed.T.groupby(level=0).sum().T
    return per_link.groupby(decade_of(pd.DatetimeIndex(per_link.index))).mean()


def compare_link_flows(simulated: pd.DataFrame, dm: pd.DataFrame, links: pd.DataFrame) -> pd.DataFrame:
    """Compare the simulated flow per decade of each link of DM with that of DM itself.

    Per link the mean flows [m3/s], the mean absolute difference per decade, and whether they agree: the difference
    is within `RELATIVE_TOLERANCE` of the mean absolute flow of DM, or within `ABSOLUTE_TOLERANCE`. Links without a
    Pump have no simulated flow.
    """
    dates = simulated.index.intersection(dm.index)
    assert len(dates), "The simulation and the results of DM have no decades in common"
    link_ids = links.index.intersection(dm.columns)
    dm = dm.loc[dates, link_ids]
    modelled = link_ids.isin(simulated.columns)
    simulated = simulated.loc[dates].reindex(columns=link_ids, fill_value=0.0)
    difference = (simulated - dm).abs().mean()
    comparison = pd.DataFrame(
        {
            "name": links.loc[link_ids, "name"],
            "dm": dm.mean(),
            "simulated": simulated.mean(),
            "dm_absolute": dm.abs().mean(),
            "difference": difference,
            "modelled": modelled,
        }
    )
    tolerance = np.maximum(RELATIVE_TOLERANCE * comparison["dm_absolute"], ABSOLUTE_TOLERANCE)
    comparison["agrees"] = comparison["difference"] <= tolerance
    return comparison.rename_axis("link_id")


def plot_network(schematization: Schematization, points: gpd.GeoSeries, comparison: pd.DataFrame, path: Path) -> None:
    """Draw the network of DM, with per link whether the simulated flow agrees with DM, as a picture."""
    links = schematization.links.join(comparison[["dm_absolute", "difference", "agrees"]])
    has_flow = links["dm_absolute"] > ABSOLUTE_TOLERANCE
    groups = {
        "no flow in DM": (links[~has_flow], COLORS["neutral"]),
        "flow agrees with DM": (links[has_flow & (links["agrees"] == True)], COLORS["dm"]),  # noqa: E712
        "flow differs from DM": (links[has_flow & (links["agrees"] != True)], COLORS["simulated"]),  # noqa: E712
    }
    figure, axes = plt.subplots(figsize=(9, 10))
    for label, (group, color) in groups.items():
        width = 0.8 + 0.6 * np.log10(group["dm_absolute"].fillna(0.0).clip(lower=1.0))
        for from_node, to_node, line_width in zip(group["from_node_id"], group["to_node_id"], width, strict=True):
            a, b = points[from_node], points[to_node]
            axes.plot([a.x, b.x], [a.y, b.y], color=color, linewidth=line_width, solid_capstyle="round", zorder=2)
        axes.plot([], [], color=color, linewidth=2, label=f"{label} ({len(group)} links)")
    node_types = schematization.nodes["type"]
    markers = {"standard": ("o", 9), "river": ("^", 45), "boundary": ("s", 16)}
    for node_type, (marker, size) in markers.items():
        selected = points[node_types == node_type]
        axes.scatter(
            selected.x, selected.y, s=size, marker=marker, color=COLORS["text"], edgecolor="white", linewidth=0.5,
            zorder=3, label=f"{node_type} node ({len(selected)})",
        )  # fmt: skip
    worst = links[has_flow].nlargest(6, "difference")
    for from_node, to_node, name in zip(worst["from_node_id"], worst["to_node_id"], worst["name"], strict=True):
        a, b = points[from_node], points[to_node]
        axes.annotate(name[:30], ((a.x + b.x) / 2, (a.y + b.y) / 2), fontsize=7, color=COLORS["text"], zorder=4)
    axes.set_aspect("equal")
    axes.set_axis_off()
    axes.legend(loc="upper left", frameon=False, fontsize=8)
    axes.set_title("The network of DM in Ribasim: flow per link against DM", loc="left", fontsize=11)
    figure.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(figure)


def plot_link_flows(simulated: pd.DataFrame, dm: pd.DataFrame, comparison: pd.DataFrame, path: Path) -> None:
    """Draw the mean flow per link against that of DM, and the flow per decade of three links, as a picture."""
    used = comparison[comparison["dm_absolute"] > ABSOLUTE_TOLERANCE]
    figure = plt.figure(figsize=(12, 6.5))
    grid = figure.add_gridspec(3, 2, width_ratios=[1, 1.1], hspace=0.5, wspace=0.2)
    axes = figure.add_subplot(grid[:, 0])
    lowest = ABSOLUTE_TOLERANCE / 2
    highest = 2 * used["dm_absolute"].max()
    axes.plot([lowest, highest], [lowest, highest], color=COLORS["neutral"], linewidth=1, zorder=1)
    for label, agrees, color in (("agrees", True, COLORS["dm"]), ("differs", False, COLORS["simulated"])):
        group = used[used["agrees"] == agrees]
        axes.scatter(
            group["dm"].abs().clip(lower=lowest), group["simulated"].abs().clip(lower=lowest), s=22, color=color,
            edgecolor="white", linewidth=0.5, zorder=2, label=f"{label} ({len(group)} links)",
        )  # fmt: skip
    axes.set_xscale("log")
    axes.set_yscale("log")
    axes.set_xlabel("mean flow of DM (m³/s)")
    axes.set_ylabel("mean flow of Ribasim (m³/s)")
    axes.set_title("Mean flow per link, size of the flow", loc="left", fontsize=10)
    axes.legend(frameon=False, fontsize=8)
    # the link with the most flow, the one that differs most, and the largest that agrees among the smaller links
    small = used[used["agrees"] & (used["dm_absolute"] < 100)]
    chosen = [used["dm_absolute"].idxmax(), used["difference"].idxmax(), small["dm_absolute"].idxmax()]
    for position, link_id in enumerate(chosen):
        axes = figure.add_subplot(grid[position, 1])
        axes.plot(dm.index, dm[link_id], color=COLORS["dm"], linewidth=2, label="DM")
        axes.plot(simulated.index, simulated[link_id], color=COLORS["simulated"], linewidth=2, label="Ribasim")
        axes.set_title(f"{str(comparison.at[link_id, 'name'])[:60]} (link {link_id}), m³/s", loc="left", fontsize=9)
        axes.set_xlim(simulated.index[0], simulated.index[-1])
        if position == 0:
            axes.legend(frameon=False, fontsize=8, ncols=2)
    for axes in figure.axes:
        axes.grid(color=COLORS["grid"], linewidth=0.6)
        axes.set_axisbelow(True)
        axes.spines[["top", "right"]].set_visible(False)
        axes.tick_params(labelsize=8)
    figure.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(figure)


def main() -> None:
    """Build the Ribasim model of the DM schematization, run it and compare its flows with DM."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", default="2017-01-01", help="first day of the simulation, the start of a decade")
    parser.add_argument("--end", default="2019-01-01", help="the day after the simulation, the start of a decade")
    parser.add_argument("--directory", type=Path, default=MODEL_DIR, help="where the model and comparison are written")
    args = parser.parse_args()

    download_dm()
    schematization = read_schematization(DM_INPUT_DIR)
    results = read_results(DM_RESULTS_DIR)
    decades = results[LINK_FLOW].index
    dates = pd.DatetimeIndex(decades[(decades >= pd.Timestamp(args.start)) & (decades < pd.Timestamp(args.end))])
    assert len(dates), f"DM has no results between {args.start} and {args.end}"
    polygons = gpd.read_file(DM_POLYGONS)
    points = node_points(schematization, polygons)
    river_discharges = read_river_discharges(DM_INPUT_DIR / RIVER_DISCHARGES, dates)
    model = build_model(schematization, results, river_discharges, points, dates, pd.Timestamp(args.end))
    toml_path = args.directory / "dm_emulation.toml"
    model.write(toml_path)
    run(toml_path)

    simulated = simulated_link_flows(model, toml_path.parent / "results")
    comparison = compare_link_flows(simulated, results[LINK_FLOW], schematization.links)
    comparison.to_csv(args.directory / "link_flows.csv")
    plot_network(schematization, points, comparison, args.directory / "network.png")
    plot_link_flows(simulated, results[LINK_FLOW].loc[simulated.index], comparison, args.directory / "link_flows.png")
    used = comparison[comparison["dm_absolute"] > ABSOLUTE_TOLERANCE]
    print(f"{len(model.node.df)} nodes, {len(dates)} decades from {dates[0].date()}")
    print(
        f"{comparison['agrees'].sum()} of {len(comparison)} links of DM agree, {used['agrees'].sum()} of {len(used)} with flow"
    )
    print(used[~used["agrees"]].sort_values("difference", ascending=False).head(20).round(2).to_string())


if __name__ == "__main__":
    main()
