"""Emulate the distribution model DM of the LHM with a Ribasim model, and compare it per decade with DM.

DM, see `ribasim_nl.dm_schematization`, is the national surface water network of the LHM. This prototype turns its
schematization into a small Ribasim model, as a test bed that can be verified against the results of DM itself. It is
not part of the pipeline. `pixi run python -m ribasim_nl.dm_emulation` builds the model, runs it and writes the
comparison. In both models a standard node and a river node are a Basin, a river with a FlowBoundary. A boundary node
that refers to a node of another subnetwork is that node; the others are a Terminal.

Without allocation the model follows the distribution rules of DM. The extractions and discharges that DM realized
are imposed, so that the comparison of the flows tests the translation of the network and its rules.

- The extractions and discharges of a node are the drainage and infiltration of its Basin: of the districts of Mozart,
  divided over the nodes with the district keys, the net precipitation and the other exchanges.
- A route of a distribution key is a Pump on its link. A discharge route pumps when its Basin is above its target
  level, a supply route when the Basin it supplies is below it. The fraction of a route is the share of its Pump in
  the capacity of the routes, which works since a Pump goes from no flow to its flow rate over a small level range.
  Routes that DM uses when the others fall short, and the steps of a rule by flow, are Pumps that start one such range
  further from the target level.
- A desired flow of a link, for flushing, is a Pump that always runs, at the flow that DM realized.

With `--allocation` the model has the demands and priorities of DM instead, and Ribasim allocates the water. The
comparison is then also of the shortages. DM supplies a demand over the supply keys, from the rivers, the discharges
on the nodes it passes and the storage of level control. What is left it discharges afterwards over the discharge
keys, and that water supplies no demand further on. Allocation has one flow per link and would supply a demand over
any of them, so a node is two Basins: one that has its water and its demands, and one for what it discharges. Water
goes from the first to the second, and not back. What is discharged to a node with level control fills its storage.

- A route of a supply key is a Pump between the Basins with the demands, and a route of a discharge key one between
  the Basins of the discharge. Allocation sets their flow, up to the capacity of the link. A route that DM only uses
  when the others fall short of capacity is there if another route of its key has a capacity, at a higher cost.
  A rule of a supply key by the flow of the node fills its routes in the order of its rows: a route of the first row
  is used up to the most that the rule gives it, like 10 m3/s of the Nederrijn at Wijk bij Duurstede, and the
  others, like the Amsterdam-Rijnkanaal from Tiel, only when these are full.
- Allocation also sets what a node discharges, with a Pump between its two Basins. A node with level control and
  one target level all year, like a weir pool of the Maas, has a weir at that level there instead, a rating curve:
  its storage below the target level is only for the demands that its supply routes reach, as in DM.
- A discharge key with fractions for several routes divides the discharge without regard to priorities. With fractions
  that hold all year, like the 60% of the IJsselmeer to Den Oever and 40% to Kornwerderzand, it flows to a Junction
  that divides it by these fractions, also in the allocation. Fractions that change with the date, with the flow of
  the node or with that of a river, like the distribution of the Rhine over its branches, a Junction cannot hold: the
  discharge flows to a small Basin with a rating curve per route instead, in the ratio of the fractions. The links of
  such a rule of a river have no supply route: below them a Pump lets the flow of the link to the demands.
- The desired extraction of a district from a node is a UserDemand with the priorities of DM, and so are the fixed
  extractions of a node. Where a district desires more than the capacity of its key, its UserDemand extracts from a
  small Basin that a Pump with that capacity fills. What a district extracts for flushing returns to the node that it
  discharges to. The discharges are the drainage of the Basin, as DM realized them, with the seepage of the node.
- A desired flow of a link is a UserDemand at the node it starts from, that returns all it gets to the node it goes
  to. What the node discharges over the link does not count: DM discharges after all priorities, so it supplies the
  desired flow of the Vecht at the first weir while the Vecht from Germany passes. If the node it starts from has
  several supply routes, each has its fraction of the desired flow as a demand too, right after the desired flow
  itself. On a link of a rule by the flow of a river it is a FlowDemand of the rating curve instead, up to the flow
  that the rule gives the link.
- A node with level control has a LevelDemand with its minimum, critical and target level at their priorities. In the
  input of DM the minimum level has priority 1, the critical levels 5 and 7, and the target level 11: after all
  extractions and desired flows. The other nodes keep their level before all demands.

See `NOT_TRANSLATED` and `NOT_TRANSLATED_ALLOCATION` for what DM does and these models do not.
"""

import argparse
import ast
import operator
import re
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import geopandas as gpd
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import ribasim
import xarray as xr
from ribasim.input_base import NodeData
from ribasim.nodes import (
    basin,
    flow_boundary,
    flow_demand,
    junction,
    level_demand,
    pump,
    tabulated_rating_curve,
    user_demand,
)
from shapely.geometry import Point

from ribasim_nl.cloud import CloudStorage
from ribasim_nl.dm_mozart import read_mpx
from ribasim_nl.dm_schematization import ENCODING, Schematization, read_exchanges, read_schematization
from ribasim_nl.lhm_comparison import LHM_DIR
from ribasim_nl.run_model import run
from ribasim_nl.settings import DATA_DIR

DM_INPUT_DIR = LHM_DIR / "dm/dm_update"
DM_RESULTS_DIR = LHM_DIR / "dm/results"
DM_POLYGONS = LHM_DIR / "coupling/DMnetwerk_V8_201602.shp"
MODEL_DIR = DATA_DIR / "Rijkswaterstaat/modellen/dm_emulation"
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
# The demand and shortage of the fixed extractions per node, by the group of their UserDemands
FIXED_SHORTAGES = {
    "diw": ("Vraag onttrekkingen DIW", "Tekort onttrekkingen DIW"),
    "lock": ("Vraag Schut-lekverlies knp", "Tekort Schut-lekverlies knp"),
}
NODE_LEVEL = "Peil knopen"
# The dry summer that the shortages are also given for
DRY_PERIOD = ("2018-06-01", "2018-08-21")
RESULT_TABLES = (
    NODE_LEVEL,
    *(name for names in FIXED_SHORTAGES.values() for name in names),
    LINK_FLOW,
    *FLUSHING,
    *NODE_EXCHANGES,
    *(name for names in DISTRICT_EXCHANGES.values() for name in names),
)

# The exchanges of the districts per priority: a file of the run directory of DM
DISTRICT_EXCHANGES_FILE = DM_RESULTS_DIR / "NwDwExD_DwSim.txt"
DISTRICT_EXCHANGE = re.compile(
    r'UEX gid "(\d+)" gn "DwCode" nid "(\d+)" uc "([^"]*)" ty "([ed])" tb "(\d{8})[^"]*" te "[^"]*" '
    r"pri\s*(\d+) qd\s*(\S+) qa\s*(\S+)"
)
# The use of the extractions and discharges of a district for flushing, which DM couples
FLUSHING_USE = "wf_#"
# The groups of the fixed exchanges in the keys of their UserDemands
FIXED_GROUPS = {"DIW": "diw", "Schut-/lekverlies": "lock"}
# The cost of the flow over a route in the allocation: of a discharge key, of a supply key, and of a route that DM
# only uses when the others fall short. A supply route costs more than any chain of discharge routes, so that water
# that no demand needs leaves over the discharge keys.
DISCHARGE_COST = 1
SUPPLY_COST = 100
ALTERNATIVE_COST = 1000
# A supply route that DM gives a smaller fraction of the supply of a node than this is left out with allocation
MINOR_FRACTION = 0.25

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
# The level [m] of a node of DM without level control, see `target_levels`
FIXED_LEVEL = 0.0
# The demand priority of the fixed levels: before the priorities of DM
FIXED_LEVEL_PRIORITY = 1
# The crest of the rating curves that divide the discharge of a node is this far [m] above the highest level of the
# Basins they flow to, and they pass `LARGE_FLOW` together at this level above their crest [m]
CREST_HEIGHT = 1.0
SHARE_RANGE = 4.0
# The level range [m] over which the weir of a node with level control passes `LARGE_FLOW`
WEIR_RANGE = 0.2
# The fixed level [m] of the Basin below such a weir: below the levels of all nodes with level control
BELOW_WEIR_LEVEL = -20.0
# The model starts this long before the first day that is compared, if DM has results for it
SPIN_UP = pd.Timedelta(days=31)
# Nodes without a polygon are placed this far from their neighbours [m]
OFFSET = 4000.0
# Flows agree when their mean absolute difference per decade is within this fraction of the mean flow of DM, or
# within this flow [m3/s]
RELATIVE_TOLERANCE = 0.1
ABSOLUTE_TOLERANCE = 0.1
# A district, node or link is short of water from this mean shortage on [m3/s]
SHORTAGE_TOLERANCE = 0.01

# The colours of the pictures: DM and what agrees with it, the simulation and what differs, and what recedes
COLORS = {"dm": "#257de0", "simulated": "#f47230", "neutral": "#b8b8b8", "grid": "#e6e6e6", "text": "#191919"}

# What DM does and the model without allocation does not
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
# What DM does and the model with allocation does not
NOT_TRANSLATED_ALLOCATION = (
    "Fractions of supply keys: a demand is supplied over any supply route of its node, where DM gives each its "
    "fraction; only a desired flow has its fractions as demands. A supply route with a fraction below a quarter is "
    "left out. The rules of supply keys by the flow of a river and by chloride concentration are left out as well, "
    "and those by the flow of the node only order the routes: the fractions that step with the flow are not held, "
    "and the most that DM gives the first routes at each priority is their limit for all priorities together: "
    "the Amsterdam-Rijnkanaal takes 27 m3/s from the Waal at Tiel in 2017-2018, where DM takes 13.",
    "Rules by the flow of a river (criterion r): DM limits the flow of a link to a fraction of the flow of the "
    "river, at every priority. Here the links of the rule share what arrives at the node in the ratio of these "
    "fractions, so a link also gets its share of what the storage of the node releases, and a desired flow of such "
    "a link draws its share and that of the other links.",
    "Shortages within a priority: allocation first minimizes the total shortage, so water that serves several "
    "desired flows in a row goes before water that serves one; DM divides by its keys.",
    "The discharges of the districts, the net precipitation and the other discharges: imposed as DM realized them, "
    "so the reduction of discharges is not allocated.",
    "Flushing of districts: what a district extracts for it returns to one node, the one it discharges most to.",
    "Capacities by level of a link and of a district key: the largest capacity of the table holds. In the run of "
    "DM of 2010 to 2019 the flows over these links and keys stay below the capacity of the table at its levels.",
    "Storage of level control: of a node with a target level that changes over the year, like the IJsselmeer, "
    "the storage above a minimum or critical level also supplies the demands of an earlier priority that its "
    "discharge reaches, where DM supplies over the supply routes only. A node with one target level has a weir, "
    "which passes its discharge over a small range of levels above the target level.",
    "The chloride concentrations.",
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


def download_dm(allocation: bool = False) -> None:
    """Download the input and the result tables of DM and its polygons from the cloud storage, if they are missing.

    For a model with allocation also the exchanges of the districts per priority.
    """
    paths = [DM_INPUT_DIR / name for name in INPUT_FILES]
    paths += [DM_RESULTS_DIR / f"{name}.mpx" for name in RESULT_TABLES]
    paths += [DM_POLYGONS, *([DISTRICT_EXCHANGES_FILE] if allocation else [])]
    missing = [path for path in paths if not path.exists()]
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
    levels = pd.DataFrame(FIXED_LEVEL, index=dates, columns=schematization.nodes.index)
    tables = schematization.level_tables
    for node, table in tables[tables["table"] == "dl"].groupby("node_id"):
        levels[node] = table["value"].to_numpy()[yearly_rows(table["key"].to_numpy(), dates)]
    return levels


def weir_nodes(schematization: Schematization) -> set[int]:
    """The nodes with level control that discharge over a weir in a model with allocation, see `add_weir`.

    Those with the same target level all year. A weir of which the crest changes makes allocation unstable: it counts
    on a flow over the weir that the new crest does not give. The other nodes discharge what allocation sets.
    """
    tables = schematization.level_tables
    targets = tables[tables["table"] == "dl"].groupby("node_id")["value"].nunique()
    return set(targets.index[targets == 1].tolist()) & set(schematization.level_control.index.tolist())


def read_district_exchanges(path: Path, dates: pd.DatetimeIndex) -> pd.DataFrame:
    """The extractions and discharges of the districts on dates, as DwSim passed them to DM and DM allocated them.

    A row per district, node, use, kind (`e` or `d`), date and priority of DM, with the desired and the allocated
    flow [m3/s]. This is the file `NwDwExD_DwSim.txt` of the run directory of DM.
    """
    records = DISTRICT_EXCHANGE.findall(Path(path).read_text(encoding=ENCODING))
    assert records, f"No exchanges of districts in {path}"
    columns = ["district", "node_id", "use", "kind", "date", "priority", "desired", "allocated"]
    table = pd.DataFrame(records, columns=columns)
    table = table.astype({"district": int, "node_id": int, "priority": int, "desired": float, "allocated": float})
    table["date"] = pd.to_datetime(table["date"], format="%Y%m%d")
    return table[table["date"].isin(dates)].reset_index(drop=True)


def fixed_exchanges(schematization: Schematization, dates: pd.DatetimeIndex) -> pd.DataFrame:
    """The fixed exchanges of the nodes of the network, which must hold on all dates."""
    fixed = schematization.exchanges
    fixed = fixed[fixed["node_id"].isin(schematization.nodes.index)]
    holds = (fixed["start"] <= dates[0].strftime("%Y%m%d")) & (fixed["end"] > dates[-1].strftime("%Y%m%d"))
    assert holds.all(), "The fixed exchanges do not hold on all dates"
    return fixed


def node_discharges(
    schematization: Schematization,
    results: dict[str, pd.DataFrame],
    district_exchanges: pd.DataFrame,
    dates: pd.DatetimeIndex,
) -> pd.DataFrame:
    """What each node of the model receives [m3/s] per decade apart from its demands, for a model with allocation.

    The net precipitation, the seepage, the fixed discharges, and the discharges of the districts as DM realized
    them. Those of flushing are left out: they return from the demands of flushing.
    """
    nodes = schematization.nodes.index
    received = results[NODE_EXCHANGES[0]].loc[dates].reindex(columns=nodes, fill_value=0.0)
    received += schematization.nodes["seepage"]
    fixed = fixed_exchanges(schematization, dates)
    received += fixed[fixed["kind"] == "d"].groupby("node_id")["flow_rate"].sum().reindex(nodes, fill_value=0.0)
    realized = district_exchanges[(district_exchanges["kind"] == "d") & (district_exchanges["use"] != FLUSHING_USE)]
    per_node = realized.pivot_table(index="date", columns="node_id", values="allocated", aggfunc="sum")
    received += per_node.reindex(index=dates, columns=nodes, fill_value=0.0)
    return received.T.groupby(model_nodes(schematization)).sum().T


def node_extractions(
    schematization: Schematization, district_exchanges: pd.DataFrame, dates: pd.DatetimeIndex
) -> pd.DataFrame:
    """What the districts and the fixed extractions desire to extract from each node of the model [m3/s] per decade."""
    nodes = schematization.nodes.index
    desired = district_exchanges[district_exchanges["kind"] == "e"]
    per_node = desired.pivot_table(index="date", columns="node_id", values="desired", aggfunc="sum")
    extracted = per_node.reindex(index=dates, columns=nodes, fill_value=0.0).fillna(0.0)
    fixed = fixed_exchanges(schematization, dates)
    extracted += fixed[fixed["kind"] == "e"].groupby("node_id")["flow_rate"].sum().reindex(nodes, fill_value=0.0)
    return extracted.T.groupby(model_nodes(schematization)).sum().T


def flow_priority(priority: float) -> int:
    """The demand priority in Ribasim of an extraction or desired flow with a priority of DM, which starts at 0."""
    return round(3 * priority + 4)


def level_priority(priority: int) -> int:
    """The demand priority in Ribasim of a level with a priority of DM: before the flows of that priority.

    Ribasim does not allow a level and a flow demand with the same priority.
    """
    return 3 * priority + 3


def supply_priority(priority: float) -> float:
    """The priority, as one of DM, of the share of a supply route in a demand with a priority of DM.

    It comes after the demand itself and before the levels of the next priority. At the priority of the demand, the
    water of the demand would count twice in the allocation, which then prefers it over other demands.
    """
    return priority + 1 / 3


def desired_flows(schematization: Schematization, dates: pd.DatetimeIndex) -> dict[int, dict[float, np.ndarray]]:
    """The desired flow [m3/s] of the links of DM on dates, per link and priority what the priority adds.

    As in DM, which reads the records of a link in their order up to the first that starts after the day of the year,
    the desired flow of a link at a priority is that of the last of these records of that priority or an earlier one,
    and zero without one. A record of a later priority thus ends the one before it for its own priority and those
    after, but not for the earlier ones. The desired flow of a link up to a priority is the largest of the flows of
    its priorities up to that one.
    """
    added: dict[int, dict[float, np.ndarray]] = {}
    days = day_of_year(dates)
    table = schematization.desired_flows
    for link_id in sorted(set(table["link_id"].tolist())):
        of_link = table[table["link_id"] == link_id]
        record_days = of_link["start"].astype(int).to_numpy() % 10000
        record_priorities = of_link["priority"].to_numpy()
        record_flows = of_link["flow_rate"].to_numpy(dtype=float)
        later = record_days[None, :] > days[:, None]
        n_read = np.where(later.any(axis=1), later.argmax(axis=1), len(record_days))
        reached = np.zeros(len(dates))
        for priority in sorted(set(record_priorities.tolist())):
            selected = np.flatnonzero(record_priorities <= priority)
            n_selected = np.searchsorted(selected, n_read, side="left")
            row = selected[np.maximum(n_selected - 1, 0)]
            flow = np.where(n_selected > 0, record_flows[row], 0.0)
            if (flow > reached).any():
                added.setdefault(link_id, {})[priority] = np.maximum(flow - reached, 0.0)
                reached = np.maximum(reached, flow)
    return added


def varies(values: np.ndarray | None) -> bool:
    """Whether values differ between the dates."""
    return values is not None and bool((values != values[0]).any())


def new_node(point: Point, key: str, name: str = "", **meta: Any) -> ribasim.Node:
    """A node of the model with its key, in the one subnetwork of the allocation."""
    return ribasim.Node(geometry=point, name=name or key, meta_key=key, subnetwork_id=1, **meta)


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
    node = new_node(point, key, meta_dm_link=link_id, meta_dm_sign=sign)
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


def add_allocated_pump(
    model: ribasim.Model, point: Point, key: str, link_id: int, sign: int, capacity: float, route_priority: int
) -> NodeData:
    """Add a Pump of a link of DM of which allocation sets the flow, up to a capacity [m3/s]."""
    node = new_node(point, key, meta_dm_link=link_id, meta_dm_sign=sign, route_priority=route_priority)
    table = pump.Static(flow_rate=[0.0], max_flow_rate=[capacity], allocation_controlled=[True])
    return model.pump.add(node, [table])


def per_priority(demands: Mapping[float, np.ndarray], dates: pd.DatetimeIndex) -> dict[str, list]:
    """The columns of a table of demands per date and priority of DM, for a flow demand in Ribasim."""
    priorities = sorted(demands)
    return {
        "time": [date for _ in priorities for date in dates],
        "demand": np.concatenate([demands[priority] for priority in priorities]).tolist(),
        "demand_priority": [flow_priority(priority) for priority in priorities for _ in dates],
    }


def add_user_demand(
    model: ribasim.Model,
    point: Point,
    key: str,
    source: NodeData,
    sink: NodeData,
    dates: pd.DatetimeIndex,
    demands: Mapping[float, np.ndarray],
    return_factor: np.ndarray,
    **meta: Any,
) -> None:
    """Add a UserDemand with a demand [m3/s] per date and priority of DM, that returns a part of what it gets."""
    columns = per_priority(demands, dates)
    table = user_demand.Time(
        time=columns["time"],
        demand=columns["demand"],
        demand_priority=columns["demand_priority"],
        return_factor=return_factor.tolist() * len(demands),
    )
    node = model.user_demand.add(new_node(point, key, **meta), [table])
    model.link.add(source, node)
    model.link.add(node, sink)


def add_small_basin(model: ribasim.Model, point: Point, key: str) -> NodeData:
    """Add a Basin of `MIN_AREA` at the fixed level, which passes water between nodes of the model."""
    return model.basin.add(
        new_node(point, key),
        [
            basin.Profile(level=[FIXED_LEVEL - DEPTH, FIXED_LEVEL + DEPTH], area=[MIN_AREA, MIN_AREA]),
            basin.State(level=[FIXED_LEVEL]),
        ],
    )


def add_intake(
    model: ribasim.Model, source_point: Point, point: Point, key: str, source: NodeData, capacity: float
) -> NodeData:
    """Add the intake of the UserDemand of a district at a point, from a node, up to the capacity of its key [m3/s].

    A Pump with the capacity, of which allocation sets the flow, fills a small Basin that the UserDemand extracts
    from. Returns that Basin. DM fills the capacity in the order of the priorities, as allocation does.
    """
    intake = add_small_basin(model, along(source_point, point, 0.7), f"{key}:intake")
    node = add_allocated_pump(
        model, along(source_point, point, 0.35), f"{key}:capacity", 0, 0, capacity, DISCHARGE_COST
    )
    model.link.add(source, node)
    model.link.add(node, intake)
    return intake


def beside(point: Point, position: int) -> Point:
    """A point near a point, in a direction that differs per position."""
    angle = 0.7 + position * 2 * np.pi / 7
    return Point(point.x + OFFSET / 3 * np.cos(angle), point.y + OFFSET / 3 * np.sin(angle))


def add_demands(
    model: ribasim.Model,
    schematization: Schematization,
    district_exchanges: pd.DataFrame,
    model_node: dict[int, NodeData],
    points: gpd.GeoSeries,
    dates: pd.DatetimeIndex,
) -> None:
    """Add the extractions of the districts and the fixed extractions of DM as UserDemands, and its level control.

    A district has a UserDemand per node it extracts from, with its desired extraction per priority, and an intake if
    that exceeds the capacity of its key, see `add_intake`. The share of it that is for flushing returns to the node
    that the district discharges most of its flushing to. A node has a UserDemand per group of its fixed extractions.
    A node with level control has a LevelDemand with its minimum level, critical levels and target level, each at its
    priority.
    """
    nodes = schematization.nodes
    merged = model_nodes(schematization)
    is_basin = (nodes["type"] != "boundary").reindex(merged).to_numpy()
    basins = set(nodes.index[is_basin])
    n_user: dict[int, int] = {}

    def next_point(node_id: int) -> Point:
        position = n_user[node_id] = n_user.get(node_id, -1) + 1
        return beside(points[node_id], position)

    extractions = district_exchanges[district_exchanges["kind"] == "e"]
    keys = schematization.district_keys
    keys = keys[keys["kind"] == "e"]
    assert not keys.duplicated(["owner", "node_id"]).any(), "A district has several keys to a node"
    assert keys["capacity"].notna().all(), "A district key has a capacity by formula"
    capacities = keys.set_index(["owner", "node_id"])["capacity"].to_dict()
    returned = district_exchanges[(district_exchanges["kind"] == "d") & (district_exchanges["use"] == FLUSHING_USE)]
    largest = returned.groupby(["district", "node_id"])["desired"].sum().groupby("district").idxmax()
    return_node: dict[int, int] = dict(largest.tolist())
    pairs = zip(extractions["district"].tolist(), extractions["node_id"].tolist(), strict=True)
    for district, node_id in sorted(set(pairs)):
        group = extractions[(extractions["district"] == district) & (extractions["node_id"] == node_id)]
        per_date = group.pivot_table(index="date", columns="priority", values="desired", aggfunc="sum")
        per_date = per_date.reindex(dates, fill_value=0.0).fillna(0.0)
        total = per_date.sum(axis=1).to_numpy()
        if node_id not in basins or total.max() <= 0:
            continue
        flushing = group[group["use"] == FLUSHING_USE].groupby("date")["desired"].sum().reindex(dates, fill_value=0.0)
        return_factor = np.divide(flushing.to_numpy(), total, out=np.zeros(len(dates)), where=total > 0)
        sink = model_node[node_id]
        if district in return_node and return_factor.max() > 0:
            sink = model_node[return_node[district]]
        demands: dict[float, np.ndarray] = {
            int(priority): per_date[priority].to_numpy() for priority in per_date.columns.tolist()
        }
        key = f"district:{district}:{node_id}"
        point = next_point(node_id)
        source = model_node[node_id]
        capacity = capacities[district, node_id]
        if total.max() > capacity:
            source = add_intake(model, points[node_id], point, key, source, capacity)
        add_user_demand(model, point, key, source, sink, dates, demands, return_factor)

    fixed = fixed_exchanges(schematization, dates)
    fixed = fixed[(fixed["kind"] == "e") & fixed["node_id"].isin(basins)]
    for node_id, group in sorted(set(zip(fixed["node_id"].tolist(), fixed["group"].tolist(), strict=True))):
        of_group = fixed[(fixed["node_id"] == node_id) & (fixed["group"] == group)]
        flows = of_group.groupby("priority")["flow_rate"].sum()
        demands = {
            priority: np.full(len(dates), flow)
            for priority, flow in zip(flows.index.tolist(), flows.tolist(), strict=True)
        }
        key = f"fixed:{FIXED_GROUPS.get(group, group)}:{node_id}"
        basin_node = model_node[node_id]
        add_user_demand(model, next_point(node_id), key, basin_node, basin_node, dates, demands, np.zeros(len(dates)))

    # A Basin without level control keeps its level before all demands, and loses what it has above it. Its
    # LevelDemand also connects the parts of the network of DM, which allocation needs. A Basin with rating curves
    # that divide a discharge has the level that passes it.
    level_control = schematization.level_control
    corner = Point(points.x.min(), points.y.max())
    fixed, below_weir = (
        model.level_demand.add(
            new_node(Point(corner.x + position * OFFSET, corner.y), key),
            [level_demand.Static(min_level=[level], max_level=[level], demand_priority=[FIXED_LEVEL_PRIORITY])],
        )
        for position, (key, level) in enumerate({"level:fixed": FIXED_LEVEL, "level:weir": BELOW_WEIR_LEVEL}.items())
    )
    assert model.basin.node.df is not None
    controlled = {f"dm:{node_id}" for node_id in level_control.index}
    with_weir = weir_nodes(schematization)
    below_weirs = {f"dm:{node_id}:discharge" for node_id in with_weir}
    basin_keys = model.basin.node.df["meta_key"]
    for basin_id, key in zip(basin_keys.index.tolist(), basin_keys.tolist(), strict=True):
        if key in below_weirs:
            model.link.add(below_weir, model.basin[basin_id])
        elif key not in controlled and not key.endswith(":divided"):
            model.link.add(fixed, model.basin[basin_id])
    tables = schematization.level_tables
    targets = target_levels(schematization, dates)
    for node_id, control in zip(level_control.index.tolist(), level_control.to_dict("records"), strict=True):
        levels = {int(control["min_priority"]): np.full(len(dates), control["min_level"])}
        of_node = tables[(tables["node_id"] == node_id) & tables["table"].isin(["cl1", "cl2", "dl"])]
        for name, priority in sorted(set(zip(of_node["table"].tolist(), of_node["priority"].tolist(), strict=True))):
            table = of_node[(of_node["table"] == name) & (of_node["priority"] == priority)]
            level = table["value"].to_numpy()[yearly_rows(table["key"].to_numpy(), dates)]
            levels[priority] = np.maximum(levels.get(priority, level), level)
        priorities = sorted(levels)
        # a level of a later priority is not below that of an earlier one
        minimum = np.maximum.accumulate(np.array([levels[priority] for priority in priorities]), axis=0)
        table = level_demand.Time(
            time=[date for _ in priorities for date in dates],
            min_level=minimum.ravel().tolist(),
            # what is above the target level is discharged, by a weir over a range of levels, see `add_weir`
            max_level=np.tile(
                np.maximum(targets[node_id].to_numpy(), minimum[-1]) + WEIR_RANGE * (node_id in with_weir),
                len(priorities),
            ),
            demand_priority=[level_priority(priority) for priority in priorities for _ in dates],
        )
        node = model.level_demand.add(new_node(beside(points[node_id], -1), f"level:{node_id}"), [table])
        model.link.add(node, model_node[node_id])


def along(a: Point, b: Point, fraction: float) -> Point:
    """The point at a fraction of the way from a point to another."""
    return Point(a.x + fraction * (b.x - a.x), a.y + fraction * (b.y - a.y))


def between(a: Point, b: Point, position: int) -> Point:
    """A point between two points, at a distance from their middle that differs per position."""
    return along(a, b, 0.5 + 0.08 * ((position + 1) // 2) * (-1 if position % 2 else 1))


def share_curves(
    rule: pd.DataFrame, n_route: int, dates: pd.DatetimeIndex, flows: np.ndarray | None
) -> tuple[np.ndarray, np.ndarray]:
    """The flow [m3/s] of each route of a discharge key by the total flow, as the points of rating curves.

    Returns the total flows of the points, and the flow of each route at them as dates by points by routes. A rule by
    fractions, or by the flow of a river (`r`, with `flows`), gives each route its share of the fractions, see
    `fractions`. Of a rule by the flow of the node (`q`) the points are the thresholds of its rows: fractions that step
    with the flow change between two thresholds, and a route does not lose flow when the total grows.
    """
    criterion = rule["criterion"].iloc[0] if len(rule) else ""
    if criterion == "q":
        thresholds = rule.drop_duplicates("row").sort_values("row")
        totals = [0.0]
        per_route = [np.zeros(n_route)]
        for row, threshold in zip(thresholds["row"], thresholds["threshold"], strict=True):
            total = min(threshold, LARGE_FLOW)
            if total > totals[-1]:
                totals.append(total)
                per_route.append(route_flows(rule, row, n_route, total))
        curve = np.maximum.accumulate(np.array(per_route), axis=0)
        return np.array(totals), np.broadcast_to(curve, (len(dates), *curve.shape))
    share = fractions(rule, n_route, dates, flows)
    total = share.sum(axis=1, keepdims=True)
    share = np.divide(share, total, out=np.zeros_like(share), where=total > 0)
    totals = np.array([0.0, LARGE_FLOW])
    return totals, share[:, None, :] * totals[None, :, None]


def fixed_fractions(rule: pd.DataFrame, n_route: int, dates: pd.DatetimeIndex) -> np.ndarray | None:
    """The share of each route in the discharge of a key with fractions that hold on all `dates`, else None.

    The fractions of a rule by the flow of the node or of a river (`q` and `r`) change with that flow, and those of a
    rule by date (`t`) may change with the date. The shares add up to one.
    """
    criterion = rule["criterion"].iloc[0] if len(rule) else ""
    if criterion in ("q", "r"):
        return None
    share = fractions(rule, n_route, dates, None)
    if not (share == share[0]).all():
        return None
    total = share[0].sum()
    assert total > 0, "A key divides its discharge without fractions"
    return share[0] / total


def river_limits(
    rule: pd.DataFrame, n_route: int, dates: pd.DatetimeIndex, flows: np.ndarray, extraction: np.ndarray
) -> np.ndarray:
    """The flow [m3/s] that a rule by the flow of a river gives each of its routes, as dates by routes.

    DM limits each route to its fraction of the flow of the river, `flows`. The routes share what is left after the
    `extraction` that the node itself desires on each date, so that is taken off in proportion.
    """
    share = fractions(rule, n_route, dates, flows)
    total = share.sum(axis=1, keepdims=True)
    left = np.maximum(total * flows[:, None] - extraction[:, None], 0.0)
    return np.divide(share, total, out=np.zeros_like(share), where=total > 0) * left


def add_share(
    model: ribasim.Model,
    point: Point,
    key: str,
    link_id: int,
    sign: int,
    dates: pd.DatetimeIndex,
    crest: float,
    totals: np.ndarray,
    flow_rates: np.ndarray,
) -> NodeData:
    """Add the rating curve of a route of a discharge key: its flow [m3/s], as dates by points, by the total flow.

    The curve starts at the level `crest` [m].
    """
    node = new_node(point, key, meta_dm_link=link_id, meta_dm_sign=sign)
    levels = crest + SHARE_RANGE * totals / LARGE_FLOW
    # a rating curve needs some flow
    flow_rates = np.maximum(flow_rates, 1e-6 * totals)
    if (flow_rates == flow_rates[0]).all():
        table = tabulated_rating_curve.Static(level=levels.tolist(), flow_rate=flow_rates[0].tolist())
    else:
        table = tabulated_rating_curve.Time(
            time=np.repeat(dates, len(totals)), level=np.tile(levels, len(dates)), flow_rate=flow_rates.ravel()
        )
    return model.tabulated_rating_curve.add(node, [table])


def add_weir(model: ribasim.Model, point: Point, key: str, crest: float) -> NodeData:
    """Add a rating curve that passes what is above the level `crest` [m], up to `LARGE_FLOW` over `WEIR_RANGE`."""
    table = tabulated_rating_curve.Static(level=[crest, crest + WEIR_RANGE], flow_rate=[0.0, LARGE_FLOW])
    return model.tabulated_rating_curve.add(new_node(point, key), [table])


def link_ends(links: pd.DataFrame) -> dict[int, tuple[int, int]]:
    """The nodes that each link of DM goes from and to."""
    ends = zip(links["from_node_id"].tolist(), links["to_node_id"].tolist(), strict=True)
    return dict(zip(links.index.tolist(), ends, strict=True))


def route_rules(schematization: Schematization) -> dict[tuple[int, str], pd.DataFrame]:
    """The rule of each key of DM that has one, by its node and kind."""
    table = schematization.rules
    rules: dict[tuple[int, str], pd.DataFrame] = {}
    for owner, kind in sorted(set(zip(table["owner"].tolist(), table["kind"].tolist(), strict=True))):
        rules[owner, kind] = main_rule(table[(table["owner"] == owner) & (table["kind"] == kind)])
    return rules


def river_shares(
    routes: pd.DataFrame,
    rules: dict[tuple[int, str], pd.DataFrame],
    river_discharges: pd.DataFrame,
    dates: pd.DatetimeIndex,
    kinds: tuple[str, ...] = ("d", "e"),
) -> dict[tuple[int, int], np.ndarray]:
    """The flow [m3/s] on dates that the rules by the flow of a river give a link in a direction: a fraction of it.

    Of the rules of discharge keys (`d`), supply keys (`e`) or both.
    """
    shares: dict[tuple[int, int], np.ndarray] = {}
    for (owner, kind), rule in rules.items():
        if kind in kinds and len(rule) and rule["criterion"].iloc[0] == "r":
            of_owner = routes[(routes["owner"] == owner) & (routes["kind"] == kind)].sort_values("route")
            flows = river_discharges[rule["reference_node"].iloc[0]].to_numpy()
            share = fractions(rule, len(of_owner), dates, flows)
            for route, link_id, sign in zip(of_owner["route"], of_owner["link_id"], of_owner["sign"], strict=True):
                shares[link_id, sign] = share[:, route] * flows
    return shares


def add_routes(
    model: ribasim.Model,
    schematization: Schematization,
    results: dict[str, pd.DataFrame],
    river_discharges: pd.DataFrame,
    model_node: dict[int, NodeData],
    points: gpd.GeoSeries,
    dates: pd.DatetimeIndex,
) -> None:
    """Add the routes of the keys of DM as Pumps that follow its rules, and its desired flows as DM realized them."""
    nodes = schematization.nodes
    merged = model_nodes(schematization)
    targets = target_levels(schematization, dates)
    routes = node_routes(schematization)
    rules = route_rules(schematization)
    no_rule = schematization.rules.iloc[:0]
    # a rule by the flow of a river limits the capacity of the links of its routes to its fraction of that flow
    limits = river_shares(routes, rules, river_discharges, dates)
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
            spill = model.terminal.add(new_node(Point(point.x + OFFSET / 2, point.y), f"spill:{node_id}"))
            flow_rate = np.full(len(dates), LARGE_FLOW)
            node = add_pump(model, point, f"spill:{node_id}:pump", 0, 0, dates, flow_rate, targets[node_id].to_numpy())
            model.link.add(model_node[node_id], node)
            model.link.add(node, spill)

    # the desired flows, as far as DM realized them
    flushing = (results[FLUSHING[0]] - results[FLUSHING[1]]).loc[dates]
    flushed = set(flushing.columns[(flushing > 0).any()].tolist())
    for link_id, (source, sink) in link_ends(schematization.links).items():
        if link_id not in flushed or merged[source] == merged[sink] or nodes.at[merged[source], "type"] == "boundary":
            continue
        position = n_pump[link_id] = n_pump.get(link_id, -1) + 1
        point = between(points[source], points[sink], position)
        flow_rate = np.maximum(flushing[link_id].to_numpy(), 0.0)
        node = add_pump(model, point, f"link:{link_id}:flushing", link_id, 1, dates, flow_rate)
        model.link.add(model_node[source], node)
        model.link.add(node, model_node[sink])


def allocation_routes(schematization: Schematization, dates: pd.DatetimeIndex) -> pd.DataFrame:
    """The routes of the keys of DM that a model with allocation has, see `node_routes`, with how each is modelled.

    `role` is `share` for a route of a discharge key that divides the discharge over several routes, `none` for a
    supply route over the link of such a route of a rule by the flow of a river, and `pump` for the other routes.
    `used` tells whether DM uses the route before the others fall short, `criterion` is that of the rule of the key
    and `n_route` the number of routes of the key. Left out are the routes of boundary nodes, within a node of the
    model and without capacity, and those for when the others fall short if no other route of the key has a limit.
    Also left out are the supply routes with a fraction below `MINOR_FRACTION`: allocation cannot hold a route to its
    fraction of the supply, and would supply all of it over such a route when that leaves more water elsewhere.
    """
    nodes = schematization.nodes
    merged = model_nodes(schematization)
    routes = node_routes(schematization)
    rules = route_rules(schematization)
    no_rule = schematization.rules.iloc[:0]
    routes["used"] = False
    routes["minor"] = False
    routes["criterion"] = ""
    routes["n_route"] = 0
    for (owner, kind), of_owner in routes.groupby(["owner", "kind"]):
        of_owner = of_owner.sort_values("route")
        rule = rules.get((owner, kind), no_rule)
        criterion = rule["criterion"].iloc[0] if len(rule) else ""
        # a rule by flow fills up its routes, and a rule by the flow of a river has fractions for all its routes
        used = np.ones(len(of_owner), dtype=bool)
        if kind == "e" and criterion == "q":
            # of a supply key it fills up its routes in the order of its rows: those of the first row are used up to
            # the most that the rule gives them, the others when these are full, as when they fall short
            capacity = of_owner["capacity"].to_numpy(dtype=float)
            tiers = flow_tiers(rule, capacity[None, :], dates[:1], None)
            assert tiers, f"The rule of the supply key of node {owner} gives no flow"
            used = tiers[0][0] > 0
            most = np.sum(tiers, axis=0)[0]
            limited = (most > 0) & (most < np.minimum(capacity, UNLIMITED))
            routes.loc[of_owner.index, "capacity"] = np.where(limited, most, capacity)
        elif criterion not in ("q", "r"):
            largest = fractions(rule, len(of_owner), dates, None).max(axis=0)
            used = largest > 0
            routes.loc[of_owner.index, "minor"] = (kind == "e") & used & (largest < MINOR_FRACTION)
        routes.loc[of_owner.index, "used"] = used
        routes.loc[of_owner.index, "criterion"] = criterion
        routes.loc[of_owner.index, "n_route"] = len(of_owner)
    is_boundary = (nodes["type"] == "boundary").reindex(routes["owner"]).to_numpy()
    same_node = merged[routes["source"]].to_numpy() == merged[routes["target"]].to_numpy()
    routes = routes[~is_boundary & ~same_node & (routes["capacity"] > 0) & ~routes["minor"]]
    # DM turns to its other routes when one falls short of capacity, not when it falls short of water
    limited = routes[routes["used"] & (routes["capacity"] < UNLIMITED)]
    has_limit = set(zip(limited["owner"].tolist(), limited["kind"].tolist(), strict=True))
    of_key = zip(routes["owner"].tolist(), routes["kind"].tolist(), strict=True)
    routes = routes[routes["used"] | np.array([key in has_limit for key in of_key], dtype=bool)]

    discharged = routes[(routes["kind"] == "d") & routes["used"]]
    n_used = discharged.groupby("owner").size()
    divides = (routes["kind"] == "d") & routes["used"] & routes["owner"].isin(n_used.index[n_used > 1])
    of_river = routes[divides & (routes["criterion"] == "r")]
    river_links = set(zip(of_river["link_id"].tolist(), of_river["sign"].tolist(), strict=True))
    of_link = zip(routes["link_id"].tolist(), routes["sign"].tolist(), strict=True)
    ruled = (routes["kind"] == "e") & np.array([link in river_links for link in of_link], dtype=bool)
    return routes.assign(role=np.select([divides, ruled], ["share", "none"], "pump"))


def add_discharge_basins(
    model: ribasim.Model,
    schematization: Schematization,
    model_node: dict[int, NodeData],
    points: gpd.GeoSeries,
    dates: pd.DatetimeIndex,
) -> dict[int, NodeData]:
    """Add the Basin of what each node of DM discharges, with the Pump that lets the water of the node to it.

    Allocation sets the flow of the Pump. A node of `weir_nodes` has a weir at its target level instead, see
    `add_weir`: its storage is not for the demands that the discharge reaches. Returns the node of the model that each
    node of DM discharges from: this Basin, or the Terminal of a boundary.
    """
    nodes = schematization.nodes
    merged = model_nodes(schematization)
    targets = target_levels(schematization, dates)
    assert (schematization.level_control["min_level"] > BELOW_WEIR_LEVEL + DEPTH).all(), "A weir is drowned"
    with_weir = weir_nodes(schematization)
    discharge: dict[int, NodeData] = {}
    for node_id in merged.index[merged == merged.index].tolist():
        if nodes.at[node_id, "type"] == "boundary":
            discharge[node_id] = model_node[node_id]
            continue
        point = Point(points[node_id].x + OFFSET / 4, points[node_id].y - OFFSET / 4)
        has_weir = node_id in with_weir
        # a weir flows freely
        level = BELOW_WEIR_LEVEL if has_weir else FIXED_LEVEL
        discharge[node_id] = model.basin.add(
            new_node(point, f"dm:{node_id}:discharge"),
            [
                basin.Profile(level=[level - DEPTH, level + DEPTH], area=[MIN_AREA, MIN_AREA]),
                basin.State(level=[level]),
            ],
        )
        key = f"node:{node_id}:release"
        place = along(points[node_id], point, 0.5)
        if has_weir:
            release = add_weir(model, place, key, float(targets[node_id].iloc[0]))
        else:
            release = add_allocated_pump(model, place, key, 0, 0, LARGE_FLOW, DISCHARGE_COST)
        model.link.add(model_node[node_id], release)
        model.link.add(release, discharge[node_id])
    for node_id in merged.index[merged != merged.index].tolist():
        discharge[node_id] = discharge[merged[node_id]]
    return discharge


def add_allocated_routes(
    model: ribasim.Model,
    schematization: Schematization,
    river_discharges: pd.DataFrame,
    extractions: pd.DataFrame,
    model_node: dict[int, NodeData],
    discharge: dict[int, NodeData],
    points: gpd.GeoSeries,
    dates: pd.DatetimeIndex,
) -> dict[tuple[int, int], tuple[NodeData, np.ndarray]]:
    """Add the routes of the keys of DM for a model with allocation, see `allocation_routes`.

    A supply route is a Pump between the Basins of the nodes, a discharge route one between the Basins of what they
    discharge; allocation sets their flow. The discharge of a key that divides it flows to a Junction with the
    fractions of its routes if they hold all year, see `fixed_fractions`, and else to a Basin with a rating curve per
    route, see `share_curves`. Returns the rating curves of the rules by the flow of a river with the flow [m3/s]
    that the rule gives them on each date, see `river_limits` with the `extractions` of `node_extractions`, by link
    and direction.
    """
    nodes, level_control = schematization.nodes, schematization.level_control
    merged = model_nodes(schematization)
    # what is discharged to a node with level control fills its storage
    receiving = {
        node_id: model_node[node_id] if merged[node_id] in level_control.index else discharge[node_id]
        for node_id in merged.index.tolist()
    }
    routes = allocation_routes(schematization, dates)
    rules = route_rules(schematization)
    no_rule = schematization.rules.iloc[:0]

    pumps = routes[routes["role"] == "pump"].groupby(["kind", "link_id", "sign"])
    pumps = pumps.agg(
        source=("source", "first"), target=("target", "first"), capacity=("capacity", "max"), used=("used", "any")
    )
    pumps = pumps.sort_index(kind="stable")
    for (kind, link_id, sign), route in zip(pumps.index.tolist(), pumps.to_dict("records"), strict=True):
        layer, name, cost = (
            (discharge, "discharge", DISCHARGE_COST) if kind == "d" else (model_node, "supply", SUPPLY_COST)
        )
        node = add_allocated_pump(
            model,
            between(points[route["source"]], points[route["target"]], 2 * int(kind == "e") + int(sign == -1)),
            f"link:{link_id}:{name}:{'down' if sign == 1 else 'up'}",
            link_id,
            sign,
            LARGE_FLOW if route["capacity"] >= UNLIMITED else route["capacity"],
            cost if route["used"] else ALTERNATIVE_COST,
        )
        model.link.add(layer[route["source"]], node)
        model.link.add(node, receiving[route["target"]] if kind == "d" else model_node[route["target"]])

    of_rivers: dict[tuple[int, int], tuple[NodeData, np.ndarray]] = {}
    ruled = routes[routes["role"] == "none"]
    # the links of a rule by the flow of a river that are a supply route as well
    supplying = set(zip(ruled["link_id"].tolist(), ruled["sign"].tolist(), strict=True))
    shares = routes[routes["role"] == "share"]
    for owner in sorted(set(shares["owner"].tolist())):
        of_owner = shares[shares["owner"] == owner].sort_values("route")
        rule = rules.get((owner, "d"), no_rule)
        n_route = int(of_owner["n_route"].iloc[0])
        point = Point(points[owner].x + OFFSET / 4, points[owner].y - OFFSET / 2)
        key = f"node:{owner}:divide"
        divide = add_allocated_pump(model, along(points[owner], point, 0.8), key, 0, 0, LARGE_FLOW, DISCHARGE_COST)
        model.link.add(discharge[owner], divide)
        share = fixed_fractions(rule, n_route, dates)
        if share is not None:
            # the routes that are left out have no share in the discharge
            fraction = share[of_owner["route"].to_numpy()]
            fraction = fraction / fraction.sum()
            targets = [receiving[target] for target in of_owner["target"].tolist()]
            assert len({target.node_id for target in targets}) == len(targets), f"Routes of {owner} join"
            divided = model.junction.add(
                new_node(point, f"node:{owner}:divided"),
                [junction.Static(to_node_id=[target.node_id for target in targets], fraction=fraction.tolist())],
            )
            model.link.add(divide, divided)
            for route, target in zip(of_owner.to_dict("records"), targets, strict=True):
                model.link.add(divided, target, meta_dm_link=route["link_id"], meta_dm_sign=route["sign"])
            continue
        of_river = of_owner["criterion"].iloc[0] == "r"
        flows = river_discharges[rule["reference_node"].iloc[0]].to_numpy() if of_river else None
        totals, curves = share_curves(rule, n_route, dates, flows)
        if flows is not None:
            limits = river_limits(rule, n_route, dates, flows, extractions[merged[owner]].to_numpy())
        # the curves flow freely: their crest is above the levels of the Basins they flow to
        controlled = merged[of_owner["target"]]
        controlled = controlled[controlled.isin(level_control.index)]
        crest = max([FIXED_LEVEL, *level_control.loc[controlled, "max_level"].tolist()]) + CREST_HEIGHT
        levels = [crest - 1.0, crest + 2 * SHARE_RANGE]
        divided = model.basin.add(
            new_node(point, f"node:{owner}:divided"),
            [basin.Profile(level=levels, area=[MIN_AREA, MIN_AREA]), basin.State(level=[crest])],
        )
        model.link.add(divide, divided)
        for route in of_owner.to_dict("records"):
            link_id, sign = route["link_id"], route["sign"]
            share = add_share(
                model,
                along(point, points[route["target"]], 0.3),
                f"link:{link_id}:share",
                link_id,
                sign,
                dates,
                crest,
                totals,
                curves[:, :, route["route"]],
            )
            model.link.add(divided, share)
            target = route["target"]
            if of_river:
                of_rivers[link_id, sign] = share, limits[:, route["route"]]
            if (link_id, sign) not in supplying or receiving[target] is model_node[target]:
                model.link.add(share, receiving[target])
                continue
            # the flow of the link supplies the demands below it, and the rest is discharge
            below = add_small_basin(model, along(point, points[target], 0.6), f"link:{link_id}:below")
            model.link.add(share, below)
            for name, sink in (("take", model_node[target]), ("pass", receiving[target])):
                place = along(point, points[target], 0.8 if name == "take" else 0.7)
                pump_node = add_allocated_pump(model, place, f"link:{link_id}:{name}", 0, 0, LARGE_FLOW, DISCHARGE_COST)
                model.link.add(below, pump_node)
                model.link.add(pump_node, sink)

    # a river without a discharge route loses the water that is not extracted from it
    discharging = set(schematization.keys.loc[schematization.keys["kind"] == "d", "owner"])
    for node_id in nodes.index[nodes["type"] == "river"]:
        if node_id not in discharging:
            point = Point(points[node_id].x + OFFSET / 2, points[node_id].y)
            spill = model.terminal.add(new_node(Point(point.x + OFFSET / 2, point.y), f"spill:{node_id}"))
            node = add_allocated_pump(model, point, f"spill:{node_id}:pump", 0, 0, LARGE_FLOW, DISCHARGE_COST)
            model.link.add(discharge[node_id], node)
            model.link.add(node, spill)
    return of_rivers


def supply_shares(
    schematization: Schematization, demands: Mapping[int, Mapping[float, np.ndarray]], dates: pd.DatetimeIndex
) -> dict[tuple[int, int], dict[float, np.ndarray]]:
    """The part of the desired flows [m3/s] that DM supplies over a supply route, by link, direction and priority.

    For the desired flows of the links that start from a node with a supply key with fractions for several routes:
    each of these routes supplies its fraction, on the dates in `dates`.
    """
    merged = model_nodes(schematization)
    routes = node_routes(schematization)
    rules = route_rules(schematization)
    ends = link_ends(schematization.links)
    shares: dict[tuple[int, int], dict[float, np.ndarray]] = {}
    for link_id in sorted(demands):
        owner = ends[link_id][0]
        of_owner = routes[(routes["owner"] == owner) & (routes["kind"] == "e")].sort_values("route")
        rule = rules.get((owner, "e"))
        if rule is None or rule.empty or rule["criterion"].iloc[0] != "t":
            continue
        share = fractions(rule, len(of_owner), dates, None)
        if ((share > 0).sum(axis=1) < 2).all():
            continue
        for route, record in enumerate(of_owner.to_dict("records")):
            if share[:, route].max() > 0 and merged[record["source"]] != merged[record["target"]]:
                of_route = shares.setdefault((record["link_id"], record["sign"]), {})
                for priority, flow in demands[link_id].items():
                    of_route[priority] = of_route.get(priority, 0.0) + share[:, route] * flow
    return shares


def add_desired_flows(
    model: ribasim.Model,
    schematization: Schematization,
    model_node: dict[int, NodeData],
    share_nodes: dict[tuple[int, int], tuple[NodeData, np.ndarray]],
    points: gpd.GeoSeries,
    dates: pd.DatetimeIndex,
) -> None:
    """Add the desired flows of the links of DM as demands with their priorities.

    DM asks the desired flow of the node that the link starts from, and the node it goes to has it as its water: a
    UserDemand that returns all it gets. Where the first node has several supply routes with a fraction, each gets its
    fraction of the desired flow as a demand as well. On a link of a rule by the flow of a river the desired flow is a
    FlowDemand of the rating curve of the link, up to the flow that the curve passes, see `add_allocated_routes`.
    """
    nodes, links = schematization.nodes, schematization.links
    merged = model_nodes(schematization)
    ends = link_ends(links)
    demands = desired_flows(schematization, dates)
    for link_id in sorted(demands):
        source, sink = ends[link_id]
        if merged[source] == merged[sink] or nodes.at[merged[source], "type"] == "boundary":
            del demands[link_id]
    all_returned = np.ones(len(dates))
    for link_id in sorted(demands):
        source, sink = ends[link_id]
        point = along(points[source], points[sink], 0.4)
        if (link_id, 1) in share_nodes:
            # DM limits a desired flow to the capacity that the rule gives the link
            share, limit = share_nodes[link_id, 1]
            reached = np.zeros(len(dates))
            limited: dict[float, np.ndarray] = {}
            for priority in sorted(demands[link_id]):
                desired = np.minimum(reached + demands[link_id][priority], limit)
                limited[priority] = np.maximum(desired - reached, 0.0)
                reached = reached + limited[priority]
            columns = per_priority(limited, dates)
            table = flow_demand.Time(
                time=columns["time"], demand=columns["demand"], demand_priority=columns["demand_priority"]
            )
            node = model.flow_demand.add(new_node(point, f"flushing:{link_id}"), [table])
            model.link.add(node, share)
        else:
            add_user_demand(
                model, point, f"flushing:{link_id}", model_node[source], model_node[sink], dates, demands[link_id],
                all_returned, meta_dm_link=link_id, meta_dm_sign=1,
            )  # fmt: skip
    for (link_id, sign), of_route in sorted(supply_shares(schematization, demands, dates).items()):
        source, sink = ends[link_id] if sign == 1 else ends[link_id][::-1]
        add_user_demand(
            model, along(points[source], points[sink], 0.6), f"supply:{link_id}:{'down' if sign == 1 else 'up'}",
            model_node[source], model_node[sink], dates,
            {supply_priority(priority): flow for priority, flow in of_route.items()},
            all_returned, meta_dm_link=link_id, meta_dm_sign=sign,
        )  # fmt: skip


def build_model(
    schematization: Schematization,
    results: dict[str, pd.DataFrame],
    river_discharges: pd.DataFrame,
    points: gpd.GeoSeries,
    dates: pd.DatetimeIndex,
    endtime: pd.Timestamp,
    district_exchanges: pd.DataFrame | None = None,
) -> ribasim.Model:
    """The Ribasim model of the DM schematization for the decades `dates`, see the module for how it is translated.

    With the exchanges of the districts per priority it is a model with allocation, and else one with the exchanges
    that DM realized.
    """
    nodes = schematization.nodes
    merged = model_nodes(schematization)
    targets = target_levels(schematization, dates)
    if district_exchanges is None:
        exchanges = node_exchanges(schematization, results, dates)
    else:
        exchanges = node_discharges(schematization, results, district_exchanges, dates)
    model = ribasim.Model(starttime=dates[0], endtime=endtime, crs=CRS)
    model.experimental.allocation = district_exchanges is not None

    # Basins, and Terminals for the boundaries of the network
    model_node: dict[int, NodeData] = {}
    level_tables = schematization.level_tables
    for node_id, node in zip(nodes.index.tolist(), nodes.to_dict("records"), strict=True):
        key = f"dm:{node_id}"
        if node["type"] == "boundary":
            if merged[node_id] == node_id:
                model_node[node_id] = model.terminal.add(new_node(points[node_id], key, node["name"]))
            continue
        table = level_tables[(level_tables["node_id"] == node_id) & (level_tables["table"] == "la")]
        if len(table):
            level = [table["key"].iloc[0] - DEPTH, *table["key"]]
            area = [table["value"].iloc[0] * 1e6, *(table["value"] * 1e6)]
        else:
            level = [FIXED_LEVEL - DEPTH, FIXED_LEVEL + DEPTH]
            area = [max(node["area"], MIN_AREA)] * 2
        exchange = exchanges[node_id].to_numpy()
        model_node[node_id] = model.basin.add(
            new_node(points[node_id], key, node["name"], meta_dm_type=node["type"]),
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
        boundary = model.flow_boundary.add(
            new_node(point, f"river:{node_id}", str(nodes.at[node_id, "name"])),
            [flow_boundary.Time(time=dates, flow_rate=river_discharges[node_id].to_numpy())],
        )
        model.link.add(boundary, model_node[node_id])

    if district_exchanges is None:
        add_routes(model, schematization, results, river_discharges, model_node, points, dates)
    else:
        discharge = add_discharge_basins(model, schematization, model_node, points, dates)
        extractions = node_extractions(schematization, district_exchanges, dates)
        shares = add_allocated_routes(
            model, schematization, river_discharges, extractions, model_node, discharge, points, dates
        )
        add_desired_flows(model, schematization, model_node, shares, points, dates)
        add_demands(model, schematization, district_exchanges, model_node, points, dates)
    return model


def decade_of(times: pd.DatetimeIndex) -> pd.DatetimeIndex:
    """The first day of the decade of each time: the 1st, 11th or 21st of the month."""
    days = np.select([times.day <= 10, times.day <= 20], [1, 11], 21)
    return pd.DatetimeIndex(pd.to_datetime({"year": times.year, "month": times.month, "day": days}))


def simulated_link_flows(model: ribasim.Model, results_dir: Path) -> pd.DataFrame:
    """The simulated flow [m3/s] per decade of each link of DM: the sum of the flows of its parts, by their direction.

    The parts of a link are its Pumps, and with allocation also its rating curve or the link from the Junction that
    divides the discharge, and the UserDemands of its desired flow. A node has one flow link out, which has its flow.
    """
    node, link = model.node.df, model.link.df
    nodes = node[node["meta_dm_sign"].fillna(0) != 0]
    outflow_link = pd.Series(link.index, index=link["from_node_id"])[nodes.index]
    parts = pd.DataFrame(
        {"sign": nodes["meta_dm_sign"].to_numpy(), "dm_link": nodes["meta_dm_link"].to_numpy()},
        index=outflow_link.to_numpy(),
    )
    if "meta_dm_sign" in link.columns:
        links = link[link["meta_dm_sign"].fillna(0) != 0]
        parts = pd.concat([parts, links[["meta_dm_sign", "meta_dm_link"]].set_axis(["sign", "dm_link"], axis=1)])
    assert parts.index.is_unique, "A link of the model is part of several links of DM"
    with xr.open_dataset(results_dir / "flow.nc") as dataset:
        flow = pd.DataFrame(dataset["flow_rate"].transpose("time", "link_id").to_pandas())
    signed = flow[parts.index.to_numpy()] * parts["sign"].to_numpy()
    signed.columns = parts["dm_link"].to_numpy().astype(int)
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


def demand_results(model: ribasim.Model, results_dir: Path) -> dict[str, pd.DataFrame]:
    """The demands of flow in a run with allocation [m3/s] per decade, summed over the priorities.

    The `demand`, the part of it that is `unallocated`, and the `shortage`: the part that did not flow. Each with a
    column per UserDemand and per node with a FlowDemand, by its key. A flow above the demand is not a shortage. The
    fractions of desired flows over supply routes are left out, since they are part of those desired flows.
    """
    node, link = model.node.df, model.link.df
    with xr.open_dataset(results_dir / "allocation.nc") as dataset:
        is_flow = dataset["node_type"].to_numpy() != "Basin"
        demand, allocated = (
            pd.DataFrame(dataset[name].sum("demand_priority").transpose("time", "node_id").to_pandas()).loc[:, is_flow]
            for name in ("demand", "allocated")
        )
    with xr.open_dataset(results_dir / "flow.nc") as dataset:
        flow = pd.DataFrame(dataset["flow_rate"].transpose("time", "link_id").to_pandas())
    inflow_link = pd.Series(link.index, index=link["to_node_id"])[link["link_type"].to_numpy() == "flow"]
    realized = flow[inflow_link[demand.columns].to_numpy()].reindex(demand.index)
    realized.columns = demand.columns
    tables = {
        "demand": demand,
        "unallocated": (demand - allocated).clip(lower=0.0),
        "shortage": (demand - realized).clip(lower=0.0),
    }
    decades = decade_of(pd.DatetimeIndex(demand.index))
    keys = node.loc[demand.columns, "meta_key"]
    is_demand = ~keys.str.startswith("supply:").to_numpy()
    per_decade: dict[str, pd.DataFrame] = {}
    for name, table in tables.items():
        table = table.loc[:, is_demand].set_axis(keys.to_numpy()[is_demand], axis=1)
        per_decade[name] = pd.DataFrame(table.groupby(decades).mean())
    return per_decade


def tidy(table: pd.DataFrame, kind: str, value: str) -> pd.DataFrame:
    """A table of dates by IDs as rows of a kind of demand, with a column for its values."""
    table = table.rename_axis(index="date")
    return table.melt(var_name="id", value_name=value, ignore_index=False).reset_index().assign(kind=kind)


def compare_shortages(
    simulated: dict[str, pd.DataFrame], results: dict[str, pd.DataFrame], district_exchanges: pd.DataFrame
) -> pd.DataFrame:
    """The demands and shortages [m3/s] per decade of DM and of the run with allocation, see `demand_results`.

    A row per decade and district (kind `district`), node with fixed extractions (`diw`, `lock`) or link with a
    desired flow (`flushing`).
    """
    demand = simulated["demand"]
    dates = demand.index
    # the kind and ID in the key of a node, like `district:502:1125`, `fixed:diw:6001`, `flushing:6011` and, of a
    # rating curve with a desired flow, `link:6075:share`
    parts = [key.split(":") for key in demand.columns]
    kinds = [
        {"district": "district", "flushing": "flushing", "link": "flushing"}.get(part[0], part[1]) for part in parts
    ]
    ids = [int(part[2] if part[0] == "fixed" else part[1]) for part in parts]
    tables = []
    for name, table in simulated.items():
        per_id = table.T.groupby([kinds, ids]).sum().T
        tables.append(pd.concat([tidy(pd.DataFrame(per_id[kind]), kind, name) for kind in sorted(set(kinds))]))
    extractions = district_exchanges[district_exchanges["kind"] == "e"]
    extractions = extractions.assign(shortage=extractions["desired"] - extractions["allocated"])
    of_dm = {
        "district": [
            extractions.pivot_table(index="date", columns="district", values=value, aggfunc="sum")
            for value in ("desired", "shortage")
        ]
    }
    names = FIXED_SHORTAGES | {"flushing": FLUSHING}
    of_dm |= {kind: [results[name].loc[dates] for name in names[kind]] for kind in names}
    modelled = []
    for position, name in enumerate(("dm_demand", "dm_shortage")):
        modelled.append(
            pd.concat([tidy(of_dm[kind][position].reindex(dates).fillna(0.0), kind, name) for kind in of_dm])
        )
    comparison = tables[0]
    for table in (*tables[1:], *modelled):
        comparison = comparison.merge(table, on=["kind", "id", "date"], how="outer")
    comparison = comparison.fillna(0.0)
    has_demand = comparison.groupby(["kind", "id"])[["demand", "dm_demand"]].transform("max").max(axis=1) > 0
    return comparison[has_demand].sort_values(["kind", "id", "date"], kind="stable").reset_index(drop=True)


def summarize_shortages(shortages: pd.DataFrame) -> pd.DataFrame:
    """The mean demand and shortage [m3/s] of DM and Ribasim per kind of demand, in total and in the dry period."""
    rows = []
    in_dry_period = shortages["date"].between(*DRY_PERIOD)
    for period, selected in (("all", shortages), ("dry", shortages[in_dry_period])):
        columns = ["dm_demand", "dm_shortage", "demand", "unallocated", "shortage"]
        per_date = selected.groupby(["kind", "date"])[columns].sum()
        mean = per_date.groupby("kind").mean()
        per_id = selected.groupby(["kind", "id"])[["dm_shortage", "shortage"]].mean() > SHORTAGE_TOLERANCE
        mean["dm_short"] = per_id["dm_shortage"].groupby("kind").sum()
        mean["short"] = per_id["shortage"].groupby("kind").sum()
        mean["both_short"] = (per_id["dm_shortage"] & per_id["shortage"]).groupby("kind").sum()
        rows.append(mean.assign(period=period))
    return pd.concat(rows).reset_index().set_index(["period", "kind"])


def compare_levels(model: ribasim.Model, results_dir: Path, dm: pd.DataFrame, start: pd.Timestamp) -> pd.DataFrame:
    """The level [m NAP] of the nodes with level control in DM and in Ribasim: the mean, and the lowest in the dry period."""
    with xr.open_dataset(results_dir / "basin.nc") as dataset:
        level = pd.DataFrame(dataset["level"].transpose("time", "node_id").to_pandas())
    keys = model.node.df.loc[level.columns, "meta_key"]
    level = level.loc[:, keys.str.fullmatch(r"dm:\d+").to_numpy()]
    level.columns = keys[level.columns].str.removeprefix("dm:").astype(int).to_numpy()
    level = level.groupby(decade_of(pd.DatetimeIndex(level.index))).mean()
    level = level.loc[level.index >= start, level.columns.isin(dm.columns)]
    dm = dm.loc[level.index, level.columns]
    dry = slice(*DRY_PERIOD)
    return pd.DataFrame(
        {
            "dm": dm.mean(),
            "simulated": level.mean(),
            "difference": (level - dm).abs().mean(),
            "dm_dry_lowest": dm.loc[dry].min(),
            "simulated_dry_lowest": level.loc[dry].min(),
        }
    ).rename_axis("node_id")


def plot_shortages(shortages: pd.DataFrame, path: Path) -> None:
    """Draw the total shortage per decade of DM and Ribasim per kind of demand, as a picture."""
    titles = {
        "district": "Extractions of districts",
        "diw": "Fixed extractions",
        "lock": "Losses of locks",
        "flushing": "Desired flows of links",
    }
    per_date = shortages.groupby(["kind", "date"])[["dm_demand", "dm_shortage", "shortage"]].sum()
    figure, panels = plt.subplots(len(titles), 1, figsize=(9, 9), sharex=True, layout="constrained")
    for axes, (kind, title) in zip(panels, titles.items(), strict=True):
        of_kind = per_date.loc[kind]
        axes.plot(of_kind.index, of_kind["dm_shortage"], color=COLORS["dm"], linewidth=2, label="DM")
        axes.plot(of_kind.index, of_kind["shortage"], color=COLORS["simulated"], linewidth=2, label="Ribasim")
        demand = of_kind["dm_demand"].mean()
        axes.set_title(f"{title}: shortage, m³/s (mean demand of DM {demand:.1f} m³/s)", loc="left", fontsize=9)
        # shortages that are noise of the solver do not set the scale
        axes.set_ylim(bottom=0.0, top=max(axes.get_ylim()[1], 10 * SHORTAGE_TOLERANCE))
        axes.grid(color=COLORS["grid"], linewidth=0.6)
        axes.set_axisbelow(True)
        axes.spines[["top", "right"]].set_visible(False)
        axes.tick_params(labelsize=8)
    panels[0].legend(frameon=False, fontsize=8, ncols=2)
    figure.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(figure)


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
    """Build the Ribasim model of the DM schematization, run it and compare its flows and shortages with DM."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", default="2017-01-01", help="first day of the simulation, the start of a decade")
    parser.add_argument("--end", default="2019-01-01", help="the day after the simulation, the start of a decade")
    parser.add_argument("--directory", type=Path, help="where the model and comparison are written")
    parser.add_argument("--allocation", action="store_true", help="let Ribasim allocate the demands of DM")
    args = parser.parse_args()
    directory = args.directory or MODEL_DIR / ("allocation" if args.allocation else "routing")

    download_dm(args.allocation)
    schematization = read_schematization(DM_INPUT_DIR)
    results = read_results(DM_RESULTS_DIR)
    decades = results[LINK_FLOW].index
    start = pd.Timestamp(args.start)
    # the model starts earlier, since its first days depend on its initial state
    dates = pd.DatetimeIndex(decades[(decades >= start - SPIN_UP) & (decades < pd.Timestamp(args.end))])
    assert len(dates), f"DM has no results between {args.start} and {args.end}"
    polygons = gpd.read_file(DM_POLYGONS)
    points = node_points(schematization, polygons)
    river_discharges = read_river_discharges(DM_INPUT_DIR / RIVER_DISCHARGES, dates)
    district_exchanges = None
    if args.allocation:
        district_exchanges = read_district_exchanges(DISTRICT_EXCHANGES_FILE, dates)
    endtime = pd.Timestamp(args.end)
    model = build_model(schematization, results, river_discharges, points, dates, endtime, district_exchanges)
    toml_path = directory / "dm_emulation.toml"
    model.write(toml_path)
    exit_code = run(toml_path).exit_code
    assert exit_code == 0, f"The run of {toml_path} failed with exit code {exit_code}"

    simulated = simulated_link_flows(model, toml_path.parent / "results")
    simulated = simulated[simulated.index >= start]
    comparison = compare_link_flows(simulated, results[LINK_FLOW], schematization.links)
    comparison.to_csv(directory / "link_flows.csv")
    plot_network(schematization, points, comparison, directory / "network.png")
    plot_link_flows(simulated, results[LINK_FLOW].loc[simulated.index], comparison, directory / "link_flows.png")
    used = comparison[comparison["dm_absolute"] > ABSOLUTE_TOLERANCE]
    print(f"{len(model.node.df)} nodes, {len(simulated)} decades from {simulated.index[0].date()}")
    print(
        f"{comparison['agrees'].sum()} of {len(comparison)} links of DM agree, "
        f"{used['agrees'].sum()} of {len(used)} with flow"
    )
    print(used[~used["agrees"]].sort_values("difference", ascending=False).head(20).round(2).to_string())
    if district_exchanges is not None:
        results_dir = toml_path.parent / "results"
        demands = {name: table[table.index >= start] for name, table in demand_results(model, results_dir).items()}
        shortages = compare_shortages(demands, results, district_exchanges)
        shortages.to_csv(directory / "shortages.csv", index=False)
        plot_shortages(shortages, directory / "shortages.png")
        levels = compare_levels(model, results_dir, results[NODE_LEVEL], start)
        levels.to_csv(directory / "levels.csv")
        print(summarize_shortages(shortages).round(2).to_string())
        print(levels.round(2).to_string())


if __name__ == "__main__":
    main()
