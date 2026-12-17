# %%
import logging
import math
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, cast

import geopandas as gpd
import pandas as pd
from ribasim import Node, nodes
from ribasim.input_base import TableModel
from ribasim.nodes import continuous_control, discrete_control, flow_demand, outlet, pump
from shapely.geometry import MultiPolygon, Point, Polygon
from shapely.ops import unary_union

import ribasim_nl
from ribasim_nl import Model
from ribasim_nl.case_conversions import pascal_to_snake_case
from ribasim_nl.control_layout import (
    DEFAULT_FLOW_RATE_THRESHOLD_MARGIN,
    DEFAULT_LEVEL_THRESHOLD_RANGE,
    MAALSTOP_LEVEL_OFFSET,
    control_condition_thresholds,
    control_logic,
    flow_control_threshold_ranges,
    flow_rate_threshold_pair,
    level_threshold_pair,
)
from ribasim_nl.coupling_level_common import (
    LEVEL_UPDATE_PROTECTION_COLUMN,
    THRESHOLD_UPDATE_PROTECTION_COLUMN,
    truthy,
)
from ribasim_nl.coupling_level_network import first_non_junction
from ribasim_nl.downstream import downstream_nodes
from ribasim_nl.flow_paths import Routes
from ribasim_nl.keys import KEY_COLUMN
from ribasim_nl.lumping.gkw_hydamo import FLOW_RATE_COLUMN

LOG = logging.getLogger(__name__)

# The functions of a Pump or Outlet, in the node column `meta_function`, see `add_controllers_to_connector_nodes`
NodeFunction = Literal["supply", "drain", "flow_control", "flushing"]


def _normalize_protection_column(df: pd.DataFrame, column: str) -> None:
    if column not in df.columns:
        df[column] = False
        return
    df[column] = df[column].map(truthy)


def mark_level_update_protected(static_df: pd.DataFrame, mask: pd.Series, model: Model | None = None) -> None:
    """Protect manually configured control levels from coupling-level updates.

    When a model is provided, the DiscreteControl thresholds of the selected nodes
    are synced with the current static levels.
    """
    _normalize_protection_column(static_df, LEVEL_UPDATE_PROTECTION_COLUMN)
    static_df.loc[mask, LEVEL_UPDATE_PROTECTION_COLUMN] = True
    if model is not None:
        from ribasim_nl.coupling_level_apply import sync_static_controller_thresholds

        sync_static_controller_thresholds(
            model=model,
            target_node_ids=set(static_df.loc[mask, "node_id"].dropna().astype(int)),
            tolerance=1e-6,
        )


def mark_threshold_update_protected(condition_df: pd.DataFrame, mask: pd.Series) -> None:
    """Protect DiscreteControl condition thresholds from later syncs."""
    _normalize_protection_column(condition_df, THRESHOLD_UPDATE_PROTECTION_COLUMN)
    condition_df.loc[mask, THRESHOLD_UPDATE_PROTECTION_COLUMN] = True


def off_state_mask(static_df: pd.DataFrame) -> pd.Series:
    """Return the rows of control states that switch their node off.

    DiscreteControl switches supply and drain nodes off with a `flow_rate` of 0 in one
    control state. A row is an off state if its `flow_rate` is 0 while another row of the
    same node has a positive `flow_rate`.
    """
    flow_rate = static_df["flow_rate"].fillna(0.0)
    assert (flow_rate >= 0.0).all(), "flow_rate must be non-negative"
    node_flows = flow_rate.gt(0.0).groupby(static_df["node_id"]).transform("any")
    return flow_rate.eq(0.0) & node_flows


def off_states(static_df: pd.DataFrame) -> pd.MultiIndex:
    """Return the (node_id, control_state) pairs of control states that switch their node off.

    Unlike the row mask of `off_state_mask`, these keys stay valid when the table is reordered or re-indexed,
    for instance by writing the model.
    """
    off = static_df.loc[off_state_mask(static_df), ["node_id", "control_state"]]
    return pd.MultiIndex.from_frame(off)


def is_off_state(static_df: pd.DataFrame, keys: pd.MultiIndex) -> pd.Series:
    """Return the rows of `static_df` whose (node_id, control_state) is in `keys` from `off_states`."""
    rows = pd.MultiIndex.from_frame(static_df[["node_id", "control_state"]])
    return pd.Series(rows.isin(keys), index=static_df.index)


def set_flow_rate(static_df: pd.DataFrame, node_ids: list[int], flow_rate: float) -> None:
    """Set the flow_rate of nodes, except in control states that switch them off (see `off_state_mask`)."""
    mask = static_df["node_id"].isin(node_ids)
    assert mask.any(), f"None of the node IDs {node_ids} are in the static table"
    static_df.loc[mask & ~off_state_mask(static_df), "flow_rate"] = flow_rate


def _node_flow_rate(flow_rate: float | dict[int, float] | None, node_id: int, default: float = 20.0) -> float:
    if flow_rate is None:
        return default
    if isinstance(flow_rate, dict):
        return float(flow_rate.get(node_id, default))
    return float(flow_rate)


def _node_max_flow_rate(flow_rate: float | dict[int, float] | None, node_id: int, default: float) -> float:
    if flow_rate is None:
        return default
    if isinstance(flow_rate, dict):
        return float(flow_rate.get(node_id, default))
    return float(flow_rate)


def _read_link_table(model: Model, link_type: Literal["flow", "control"] = "flow") -> gpd.GeoDataFrame:
    """Read link_table model from model."""
    df = model.link.df
    return df[df.link_type == link_type]


def _offset_new_node(node: Node, offset: float = 10, angle: int = 90, **kwargs) -> Node:
    """Create a new Ribasim.Node with from offset (distance) and angle (degrees, North = 0)"""
    theta = math.radians(angle)

    x_offset = offset * math.sin(theta)
    y_offset = offset * math.cos(theta)

    return Node(geometry=Point(node.geometry.x + x_offset, node.geometry.y + y_offset), **kwargs)


def _recursive_search_over_junctions(
    model: Model,
    node_id: int,
    direction: Literal["upstream", "downstream"],
    connector_node_id: int | None = None,
):
    """Recursive downstream basin search over Junctions"""
    # define connector_node_id so we can raise Exception on connector-Node
    if connector_node_id is None:
        connector_node_id = node_id
    dir_node_id = getattr(model, f"{direction}_node_id")(node_id=node_id)

    # raise missing downstream basin
    if dir_node_id is None:
        raise ValueError(f"Connector-Node {connector_node_id} does not have a {direction} Node")

    dir_node_type = model.get_node_type(node_id=dir_node_id)
    if dir_node_type != "Junction":
        return dir_node_id, dir_node_type

    # recursieve stap
    return _recursive_search_over_junctions(
        model=model, node_id=dir_node_id, direction=direction, connector_node_id=connector_node_id
    )


def _target_level(
    model: Model, node_types: pd.Series, node_id: int, target_level_column: str, allow_missing: bool = False
) -> float | None:
    """Get target-level of a Basin Node"""
    node_type = node_types[node_id]

    # Find a target level if node is a Basin. Raise Exception if not found and not allowed
    if node_type not in ["Basin", "LevelBoundary"]:
        if allow_missing:
            return None
        else:
            msg = f"Listen node: {node_id} ({node_type}) not of type Basin or LevelBoundary"
            raise ValueError(msg)
    else:
        if node_type == "Basin":
            assert model.basin.area.df is not None
            if node_id not in model.basin.area.df["node_id"].values:  # node_id missing in Basin.Area table
                if allow_missing:
                    return None
                else:
                    msg = f"Listen node: {node_id} not found in Basin.Area table"
                    raise ValueError(msg)
            else:
                target_level = model.basin.area.df.set_index("node_id").at[node_id, target_level_column]
        else:  # node type is LevelBoundary. We get the min-value from time-table or static-table if available
            target_level = None

            # read from time-table table exist and node_id is in it
            if model.level_boundary.time.df is not None and node_id in model.level_boundary.time.df["node_id"].values:
                target_level = model.level_boundary.time.df.set_index("node_id").loc[[node_id], "level"].min()

            # read from static-table if no time value exists for this node_id
            if (
                target_level is None
                and model.level_boundary.static.df is not None
                and node_id in model.level_boundary.static.df["node_id"].values
            ):
                target_level = model.level_boundary.static.df.set_index("node_id").loc[[node_id], "level"].min()

            if (not allow_missing) and (target_level is None):
                msg = f"Listen node: {node_id} not found in LevelBoundary.Time or LevelBoundary.Static table"
                raise ValueError(msg)

    # Return target_level or raise Exception if missing and not allowed
    if target_level is None:
        if allow_missing:
            return None
        else:
            msg = f"Target level missing in Basin.Area table for node_id={node_id} in column '{target_level_column}'"
            raise ValueError(msg)
    else:
        return cast(float, target_level)


def _maalstop_level(
    model: Model, node_types: pd.Series, node_type: str, ds_node_id: int, target_level_column: str
) -> float:
    """Return the max_downstream_level of a state that drains without a downstream target.

    Pumps stop pumping into a Basin above its target level plus MAALSTOP_LEVEL_OFFSET. Outlets are
    limited by gravity, and a LevelBoundary cannot overflow, so these are not limited.
    """
    if node_type != "Pump" or node_types[ds_node_id] != "Basin":
        return math.inf
    ds_target_level = _target_level(
        model=model,
        node_types=node_types,
        node_id=ds_node_id,
        target_level_column=target_level_column,
        allow_missing=True,
    )
    if ds_target_level is None:
        return math.inf
    return ds_target_level + MAALSTOP_LEVEL_OFFSET


def _set_function(model: Model, node_ids: Iterable[int], function: NodeFunction) -> None:
    """Set the node column `meta_function` of `node_ids` to the function that their control applies."""
    node_ids = list(node_ids)
    nodes_df = model.node.df
    assert pd.Index(node_ids).isin(nodes_df.index).all(), "Function of nodes that are not in the model"
    if "meta_function" not in nodes_df.columns or not pd.api.types.is_string_dtype(nodes_df["meta_function"].dtype):
        nodes_df["meta_function"] = nodes_df.get("meta_function", pd.Series(index=nodes_df.index)).astype(object)
    nodes_df.loc[node_ids, "meta_function"] = function


def _mark_supplied_basins(model: Model, nodes_df: gpd.GeoDataFrame) -> None:
    """Set `meta_aanvoer` of the Basin areas downstream of the supplying nodes `nodes_df`."""
    assert model.basin.area.df is not None
    if "meta_aanvoer" not in model.basin.area.df.columns:
        model.basin.area.df["meta_aanvoer"] = False
    model.basin.area.df.loc[model.basin.area.df.node_id.isin(nodes_df.to_node_id.values), "meta_aanvoer"] = True


def _replace_static(model: Model, node_id: int, node_type: str, static: TableModel) -> None:
    """Replace the static rows of `node_id` by those of `static`, as a `node_type`, keeping the metadata of its first row.

    The metadata are the `meta_` columns, but for the protection of its levels from coupling-level updates, see
    `mark_level_update_protected`, as the new rows have new levels.
    """
    static_df = model.get_component(model.get_node_type(node_id)).static.df
    meta = {}
    if static_df is not None:
        rows = static_df[static_df.node_id == node_id]
        if not rows.empty:
            columns = [c for c in rows.columns if c.startswith("meta_") and c != LEVEL_UPDATE_PROTECTION_COLUMN]
            meta = rows.iloc[0][columns].dropna().to_dict()
    model.update_node(node_id, node_type, data=[static])
    static_df = model.get_component(node_type).static.df
    assert static_df is not None
    mask = static_df.node_id == node_id
    for column, value in meta.items():
        static_df.loc[mask, column] = value


def validate_nodes_on_reversed_direction(
    nodes_df: gpd.GeoDataFrame, node_function: Literal["flushing", "drain", "supply", "flow_control"] = "drain"
) -> None:
    """Check if nodes_df has connector-nodes has nodes in reversed-direction

    Parameters
    ----------
    nodes_df : gpd.GeoDataFrame
        Node table with from_node_id and to_node_id. Can be generated with `get_node_table_with_from_to_node_ids`
    node_function : Literal["flushing", "drain", "supply", "flow_control"], optional
        Node category that is analyzed, used in generating the VallueError only, by default "drain"
    """

    def reversed_node(nodes_df, row):
        mask = (nodes_df[nodes_df.index != row.Index].from_node_id == row.to_node_id) & (
            nodes_df[nodes_df.index != row.Index].to_node_id == row.from_node_id
        )
        if mask.any():
            return {row.Index: int(nodes_df[nodes_df.index != row.Index][mask].index[0])}

    reversed_nodes = [i for i in [reversed_node(nodes_df, row) for row in nodes_df.itertuples()] if i is not None]

    if len(reversed_nodes) > 0:
        """remove reverses and order on key"""
        seen = set()
        result = []

        for d in reversed_nodes:
            ((k, v),) = d.items()
            pair = tuple(sorted((k, v)))
            if pair not in seen:
                seen.add(pair)
                result.append({pair[0]: pair[1]})  # genormaliseerd opslaan

        raise ValueError(
            f"Found {len(result)} unique connector-node pairs with reversed flow-directions: "
            f"{result} in set marked as category {node_function}"
        )


def discrete_control_tables_single_basin(
    listen_node_id: int,
    control_state: list[str],
    threshold_high: float,
    threshold_low: float | None = None,
    level_threshold_range: float = DEFAULT_LEVEL_THRESHOLD_RANGE,
) -> list[TableModel]:
    """Create discrete_control tables for a single-basin (upstream or downstream) control-node: drain and supply.

    Parameters
    ----------
    listen_node_id : int
        listen_node_id voor discrete_control.Variable
    control_state : list[str]
        control_state voor discrete_control.Logic
    threshold_high : float
        Required nominal high threshold. It is centered in the default range when threshold_low is omitted.
    threshold_low : float, optional
        Explicit low threshold. Providing it preserves the exact low/high pair.
    level_threshold_range : float, optional
        Total range around the nominal threshold, defaults to DEFAULT_LEVEL_THRESHOLD_RANGE.

    Returns
    -------
    list
        tables for discrete_control.add() function
    """
    thresholds = control_condition_thresholds(
        layout_key="inlaat",
        compound_variable_id=1,
        variable_name="level",
        level_value=float(threshold_high),
        weight=1.0,
    )
    threshold_low, threshold_high = level_threshold_pair(
        thresholds[0],
        threshold_low=threshold_low,
        threshold_range=level_threshold_range,
    )
    truth_state, logic_control_state = zip(*control_logic("inlaat"), strict=True)
    return [
        discrete_control.Variable(
            compound_variable_id=1,
            listen_node_id=listen_node_id,
            variable=["level"],
            weight=[1],
        ),
        discrete_control.Condition(
            compound_variable_id=[1],
            condition_id=[1],
            threshold_high=[threshold_high],
            threshold_low=[threshold_low],
        ),
        discrete_control.Logic(truth_state=list(truth_state), control_state=control_state or list(logic_control_state)),
    ]


def add_and_connect_discrete_control_node(
    model: Model, node_id: int, offset: float, angle: int, tables: Sequence[TableModel], **kwargs
) -> None:
    """Add and connect a DiscreteControl Node to an existing node.

    Parameters
    ----------
    model : Model
        Ribasim Model
    node_id : int
        model node_id to add node to
    offset : float
        Offset control-node with respect to connector-node.
    angle : int
        Clock-wise (0 degrees is North) angle control-node with respect to connector-node
    tables : list
        Control-tables, e.g. generated by `discrete_control_tables_single_basin`
    **kwargs:
        keyword:arguments added to ribasim.Node
    """
    connector_node = model.get_node(node_id)
    control_node = model.discrete_control.add(
        _offset_new_node(connector_node, offset=offset, angle=angle, **kwargs),
        tables,
    )
    model.link.add(control_node, connector_node)


def get_node_table_with_from_to_node_ids(
    model: Model,
    node_ids: list[int] | None = None,
    node_types: list[Literal["Pump", "Outlet", "ManningResistance", "TabulatedRatingCurve", "LinearResistance"]]
    | None = None,
    max_iter=20,
) -> gpd.GeoDataFrame:
    """Get a node_df from selected connector-nodes, including upstream and downstream non-Junction type node_ids.

    `Connector-nodes` are "flow-type" connecting a Basin with another Basin, LevelBoundary or FlowBoundary

    Upstream/downstream search works recursively, skipping Junction nodes.

    Parameters
    ----------
    model : Model
        Ribasim Model
    node_ids : list[int] | None, optional
        List with connector-nodes ids to select. If None, all nodes of type in `node_types` are selected, by default None
    node_types : list[Literal["Pump", "Outlet", "ManningResistance", "TabulatedRatingCurve", "LinearResistance"]], optional
        Node_types considered to be control nodes, by default ["Outlet", "Pump"]
    max_iter : int, optional
        Max iters to search upstream/downstream over junctions, by default 20

    Returns
    -------
    pd.GeoDataFrame
        GeoDataFrame with node info including from_node_id and to_node_id
    """
    # add from_node_id and to_node_id to node_select_df
    if node_types is None:
        node_types = ["Outlet", "Pump"]
    _df = _read_link_table(model=model, link_type="flow")
    _from_node_id = _df.set_index("to_node_id")["from_node_id"]
    _to_node_id = _df.set_index("from_node_id")["to_node_id"]

    # select nodes from model node_table
    node_df = model.node.df
    _node_type = node_df["node_type"]
    selected_node_df = node_df.loc[node_df.node_type.isin(node_types)]

    # filter on node_ids if provided
    if node_ids is not None:
        missing_node_ids = [i for i in node_ids if i not in selected_node_df.index]
        if missing_node_ids:
            raise ValueError(f"Node_ids not in model or of type {node_types}: {missing_node_ids}")
        selected_node_df = selected_node_df.loc[node_ids]

    # find from node_id over junctions
    selected_node_df.loc[:, ["from_node_id"]] = [_from_node_id[i] for i in selected_node_df.index]
    unresolved_node_idx = selected_node_df[
        [_node_type[i] == "Junction" for i in selected_node_df["from_node_id"]]
    ].index

    for _ in range(max_iter):
        selected_node_df.loc[unresolved_node_idx, ["from_node_id"]] = [
            _from_node_id[i] for i in selected_node_df.loc[unresolved_node_idx].from_node_id
        ]
        unresolved_node_idx = selected_node_df.loc[unresolved_node_idx][
            [_node_type[i] == "Junction" for i in selected_node_df.loc[unresolved_node_idx, "from_node_id"]]
        ].index
        if unresolved_node_idx.empty:
            break

    if not unresolved_node_idx.empty:
        raise ValueError(
            f"Max iterations reached ({max_iter}) when searching upstream nodes over junctions for nodes: {unresolved_node_idx.to_list()}"
        )

    # find to_node_id over junctions
    selected_node_df.loc[:, ["to_node_id"]] = [_to_node_id[i] for i in selected_node_df.index]
    unresolved_node_idx = selected_node_df[[_node_type[i] == "Junction" for i in selected_node_df["to_node_id"]]].index

    for _ in range(max_iter):
        selected_node_df.loc[unresolved_node_idx, ["to_node_id"]] = [
            _to_node_id[i] for i in selected_node_df.loc[unresolved_node_idx].to_node_id
        ]
        unresolved_node_idx = selected_node_df.loc[unresolved_node_idx][
            [_node_type[i] == "Junction" for i in selected_node_df.loc[unresolved_node_idx, "to_node_id"]]
        ].index
        if unresolved_node_idx.empty:
            break

    if not unresolved_node_idx.empty:
        raise ValueError(
            f"Max iterations reached ({max_iter}) when searching downstream nodes over junctions for nodes: {unresolved_node_idx.to_list()}"
        )

    return selected_node_df


def _reversed_node_ids(node_df: pd.DataFrame, node_ids: Iterable[int], other_ids: Iterable[int]) -> set[int]:
    """Get the nodes of `node_ids` that connect the same nodes as a node of `other_ids`, in the opposite direction.

    `node_df` has the `from_node_id` and `to_node_id` of each node, see `get_node_table_with_from_to_node_ids`.
    """
    others = node_df.loc[list(other_ids)]
    pairs = set(zip(others["from_node_id"], others["to_node_id"], strict=True))
    return {i for i in node_ids if (node_df.at[i, "to_node_id"], node_df.at[i, "from_node_id"]) in pairs}


def add_control_functions_to_connector_nodes(
    model: Model,
    node_positions: pd.Series,
    drain_nodes: list[int],
    supply_nodes: list[int],
    flow_control_nodes: list[int],
    flushing_nodes: "FlushingNodes",
    is_supply_node_column: str = "meta_supply_node",
) -> gpd.GeoDataFrame:
    """Add control functions `drain`, `supply`, `flusing` or `flow_control` to nodes

    Parameters
    ----------
    model : Model
        Ribasim Nodes
    node_positions : pd.Series
        Series with node_ids (index) and functions (value). Where functions can be `outflow`, `inflow` or `internal`
    drain_nodes : list[int]
        List of node_ids that is forced to the function `drain`
    supply_nodes : list[int]
        List of node_ids that is forced to the function `supply`
    flow_control_nodes: list[int]
        List of node_ids that will be forced to the function `flow_control`
    flushing_nodes : FlushingNodes
        Flushing nodes with their demands, see `flushing_demand_table`. Those outside the supply area are left out.
    is_supply_node_column : str, optional
        Column in model.pump.node.df and model.outlet.node.df indicates if node is a supply-node, by default "meta_supply_node"

    Returns
    -------
    gpd.GeoDataFrame
        Table with columns `node_id`, `from_node_id`, `to_node_id`, `function` and the demand columns of
        `flushing_demand_table` that can be used in `add_controllers_to_connector_nodes` function
    """
    flushing_df = flushing_demand_table(model, flushing_nodes)

    # get a node_table with node_type, from_node_id, to_node_id, function (drain, supply, flow_control or flushing) and demand_flow_rate (if flushing)

    # Step: check if we miss any user-defined supply, drain or flow control nodes; the flushing demands are those
    # of the whole authority, so the scripts check that each exit gets the function `flushing`
    all_nodes = node_positions.index.to_list()
    all_node_ids = set(all_nodes)

    inflow_nodes = node_positions[node_positions == "inflow"].index.to_list()
    outflow_nodes = node_positions[node_positions == "outflow"].index.to_list()

    removed_supply_nodes = sorted(set(supply_nodes) - all_node_ids)
    removed_drain_nodes = sorted(set(drain_nodes) - all_node_ids)
    removed_flow_control_nodes = sorted(set(flow_control_nodes) - all_node_ids)

    if removed_supply_nodes:
        print(f"WARNING removed supply_nodes not in node_positions: {removed_supply_nodes}")
    if removed_drain_nodes:
        print(f"WARNING removed drain_nodes not in node_positions: {removed_drain_nodes}")
    if removed_flow_control_nodes:
        print(f"WARNING removed flow_control_nodes not in node_positions: {removed_flow_control_nodes}")

    supply_nodes = sorted(set(supply_nodes) & all_node_ids)
    drain_nodes = sorted(set(drain_nodes) & all_node_ids)
    flow_control_nodes = sorted(set(flow_control_nodes) & all_node_ids)
    flushing_df = flushing_df[flushing_df.index.isin(all_node_ids)]
    flushing_node_ids = flushing_df.index.to_list()

    # step: selected_nodes_df with `from_node_id` and `to_node_id` columns
    selected_nodes_df = get_node_table_with_from_to_node_ids(model, node_ids=all_nodes, max_iter=20)

    # Step: determine function of each node: supply, drain, flow_control or flushing

    # expand user_defined supply_nodes with specified in node_table, and inflow_nodes
    if is_supply_node_column not in selected_nodes_df.columns:
        selected_nodes_df[is_supply_node_column] = False
    selected_nodes_df.loc[supply_nodes, is_supply_node_column] = True
    inflow_nodes = [i for i in inflow_nodes if i not in drain_nodes + flushing_node_ids + flow_control_nodes]
    supply_nodes = sorted(
        set(selected_nodes_df[selected_nodes_df[is_supply_node_column]].index.to_list() + inflow_nodes)
    )

    # expand user_defined drain_nodes with outflow_nodes
    drain_nodes = sorted(set(drain_nodes + outflow_nodes))

    # expand drain_nodes based on reverse connections to supply and flow_control nodes, which pass water the other way
    candidates = [i for i in all_nodes if i not in supply_nodes + drain_nodes + flow_control_nodes]
    drain_nodes = sorted(
        _reversed_node_ids(selected_nodes_df, candidates, supply_nodes + flow_control_nodes) | set(drain_nodes)
    )

    # list all flow_control_nodes
    graph = model.graph
    skip_nodes = drain_nodes + supply_nodes + flushing_node_ids
    _all_downstream_nodes: list[int] = []
    for node_id in supply_nodes:
        _downstream_nodes = downstream_nodes(graph=graph, node_id=node_id, stop_at_node_ids=drain_nodes)
        _all_downstream_nodes += _downstream_nodes
        flow_control_nodes += [i for i in _downstream_nodes if (i in all_nodes) and (i not in skip_nodes)]

    flow_control_nodes = sorted(set(flow_control_nodes))

    # list all drain_nodes again. The other nodes drain by default, except the reverse of a drain node, which supplies
    skip_nodes = flow_control_nodes + supply_nodes + flushing_node_ids
    default_nodes = [i for i in all_nodes if i not in skip_nodes + drain_nodes]
    supply_nodes = sorted(_reversed_node_ids(selected_nodes_df, default_nodes, drain_nodes) | set(supply_nodes))
    drain_nodes = sorted(i for i in all_nodes if i not in skip_nodes and i not in supply_nodes)

    # Step: populate function column
    selected_nodes_df["function"] = pd.Series(dtype="string")
    for node_ids, function in [
        (supply_nodes, "supply"),
        (drain_nodes, "drain"),
        (flow_control_nodes, "flow_control"),
        (flushing_node_ids, "flushing"),
    ]:
        selected_nodes_df.loc[node_ids, "function"] = function

    # Step: add the demands of the flushing nodes
    selected_nodes_df = selected_nodes_df.join(flushing_df)

    # Last check
    if len(all_nodes) != len(selected_nodes_df):
        raise ValueError(f"len(node_position) != len(node_functions): {len(all_nodes)} != {len(selected_nodes_df)}")

    return selected_nodes_df


def supply_area_polygon(
    supply_areas_df: gpd.GeoDataFrame, area_name: str, largest_part: bool = True
) -> Polygon | MultiPolygon:
    """Polygon of a supply area (aanvoergebied), the largest part if it consists of multiple parts.

    `supply_areas_df` is indexed by area name, possibly with multiple rows per area. With `largest_part` False, the
    supply area is the union of all its rows, as it is.
    """
    polygon = supply_areas_df.loc[[area_name], "geometry"].union_all()
    if not largest_part:
        return polygon
    polygon = polygon.buffer(0).buffer(0)

    if isinstance(polygon, MultiPolygon):
        polygon = max(polygon.geoms, key=lambda g: g.area)

    return polygon


def print_node_list_diff(label: str, before_nodes: list[int], after_nodes: list[int]) -> None:
    """Print the node_ids added to and removed from a list of nodes."""
    before, after = set(before_nodes), set(after_nodes)
    added_nodes = sorted(after - before)
    removed_nodes = sorted(before - after)

    print(f"{label}: {len(added_nodes)} toegevoegd, {len(removed_nodes)} verwijderd t.o.v. handmatig")
    print(f"{label} toegevoegd: {added_nodes}")
    print(f"{label} verwijderd: {removed_nodes}")


def get_control_nodes_position_from_supply_area(
    model: Model,
    polygon: Polygon | MultiPolygon,
    exclude_nodes: Collection[int] | None = None,
    control_node_types: Sequence[str] | None = None,
    ignore_intersecting_links: list[int] | None = None,
) -> gpd.GeoDataFrame:
    """Get control nodes with nodes position relative to a supply area defined by a polygon.

    Column `position` indicates 'inflow', 'outflow' or `internal` relative to the supply area:
    - outflow: control node with a link directed out of the supply area
    - inflow: control node with a link directed into the supply area
    - internal: control node within the supply area

    Position is determined by GIS topology of links intersecting, or within, the supply area polygon.

    Parameters
    ----------
    model : Model
        Ribasim Model
    polygon : Polygon | MultiPolygon
        Polygon containing supply area
    exclude_nodes: list[int], optional
        Nodes to exclude from final result
    control_node_types : list[str], optional
        Node_types considered to be control nodes , by default ["Outlet", "Pump"]
    ignore_intersecting_links : list[int], optional
        Optional list of links that can be ignored in producing outflow or inflow control nodes.
        Be cautious (!), only add id's to this list if you are sure it won't affect supply, by default []

    Returns
    -------
    gpd.GeoDataFrame
        node_table with control nodes with a column `position` indicating 'inflow', 'outflow' or `internal` relative to the supply area

    Raises
    ------
    ValueError
        In case intersecting links are found that are not managed by a node_type defined in `control_node_types`
    """
    # fix polygon, get exterior and polygonize so we won't miss anythin within area
    if ignore_intersecting_links is None:
        ignore_intersecting_links = []
    if control_node_types is None:
        control_node_types = ["Outlet", "Pump"]
    if exclude_nodes is None:
        exclude_nodes = []
    # Fix geometry and support Polygon + MultiPolygon.
    # We only use exterior boundaries, so holes do not create false boundary crossings.
    polygon = polygon.buffer(0)

    if isinstance(polygon, Polygon):
        boundary = polygon.exterior
        polygon = Polygon(polygon.exterior)
    elif isinstance(polygon, MultiPolygon):
        parts = [Polygon(part.exterior) for part in polygon.geoms]
        polygon = unary_union(parts)
        boundary = unary_union([part.exterior for part in parts])
    else:
        raise TypeError(f"`polygon` must be Polygon or MultiPolygon, got {type(polygon).__name__}")

    # read node_table for further use
    node_df = model.node.df

    # links that cross the boundary, with one node inside and one outside, and their direction (if not outflow,
    # then inward). Links follow watercourses, so a link can pass through the area with both nodes outside it.
    link_df = _read_link_table(model=model, link_type="flow")
    link_intersect_df = link_df[link_df.intersects(boundary)].copy()
    from_inside = node_df.loc[link_intersect_df["from_node_id"]].within(polygon).to_numpy()
    to_inside = node_df.loc[link_intersect_df["to_node_id"]].within(polygon).to_numpy()
    link_intersect_df = link_intersect_df[from_inside != to_inside].copy()
    link_intersect_df.loc[:, ["outflow"]] = from_inside[from_inside != to_inside]
    link_intersect_df.loc[:, ["from_node_type"]] = node_df.loc[
        link_intersect_df["from_node_id"], "node_type"
    ].to_numpy()
    link_intersect_df.loc[:, ["to_node_type"]] = node_df.loc[link_intersect_df["to_node_id"], "node_type"].to_numpy()
    link_intersect_df = link_intersect_df[~link_intersect_df.index.isin(ignore_intersecting_links)]

    # check if all intersections have control nodes
    link_with_control_node = link_intersect_df.from_node_type.isin(
        control_node_types
    ) | link_intersect_df.to_node_type.isin(control_node_types)
    links_without_control = link_intersect_df[~link_with_control_node].index.to_list()

    if links_without_control:
        raise ValueError(
            f"Found intersecting links without node of type {control_node_types} (!): {links_without_control}. Fix supply area or specify these links in `ignore_intersecting_links` list"
        )

    # finding outflow nodes (outbound the supply area)
    outflow_links = link_intersect_df[link_intersect_df.outflow]
    outflow_nodes = sorted(
        set(
            outflow_links.loc[outflow_links.from_node_type.isin(control_node_types), "from_node_id"].to_list()
            + outflow_links.loc[outflow_links.to_node_type.isin(control_node_types), "to_node_id"].to_list()
        )
    )

    # finding inflow nodes (inbound the supply area)
    inflow_links = link_intersect_df[~link_intersect_df.outflow]
    inflow_nodes = sorted(
        set(
            inflow_links.loc[inflow_links.from_node_type.isin(control_node_types), "from_node_id"].to_list()
            + inflow_links.loc[inflow_links.to_node_type.isin(control_node_types), "to_node_id"].to_list()
        )
    )

    internal_nodes = node_df[node_df.node_type.isin(control_node_types) & node_df.within(polygon)]
    internal_nodes = sorted(i for i in internal_nodes.index if i not in inflow_nodes + outflow_nodes)

    # making a node_table with position relative to supply area
    all_nodes = outflow_nodes + inflow_nodes + internal_nodes
    node_df = node_df.loc[all_nodes]
    node_df["position"] = pd.Series(dtype="string")
    node_df.loc[outflow_nodes, "position"] = "outflow"
    node_df.loc[inflow_nodes, "position"] = "inflow"
    node_df.loc[internal_nodes, "position"] = "internal_nodes"

    # exclude manually excluded nodes
    node_df = node_df[~node_df.index.isin(exclude_nodes)]

    # warn for duplicated node ids (having multiple positions)
    if node_df.index.duplicated().any():
        duplicated_node_ids = node_df[node_df.index.duplicated()].index.to_list()
        print(
            f"WARNING: ambiguous position of nodes {duplicated_node_ids}. Define function manually in `supply_nodes` or `drain_nodes`"
        )
    node_df = node_df[~node_df.index.duplicated()]

    # check if nodes al ready have control
    control_link_df = _read_link_table(model=model, link_type="control")
    controlled_nodes = control_link_df.to_node_id.values
    has_control = [i for i in node_df.index.values if i in controlled_nodes]
    if has_control:
        print(f"WARNING connector-nodes {has_control} in supply-area are already controlled. Nodes will be skipped")
    node_df = node_df[~node_df.index.isin(has_control)]

    return node_df


def add_controllers_to_drain_nodes(
    model: Model,
    drain_nodes_df: gpd.GeoDataFrame,
    target_level_column: str = "meta_streefpeil",
    control_node_offset: float = 10,
    control_node_angle: int = 90,
    max_flow_capacity: float = 100,
    name: str = "uitlaat",
    flow_rate_afvoer: float | dict[int, float] | None = None,
    max_flow_rate_afvoer: float | dict[int, float] | None = None,
    drain_flow_rate: float | dict[int, float] | None = None,
    level_threshold_range: float = DEFAULT_LEVEL_THRESHOLD_RANGE,
) -> None:
    """Add control nodes to connector nodes draining a system/supply-area

    Control-nodes draining a system only maintain upstream water-levels and reduce to 0 m3/s if control-state is aanvoer

    Parameters
    ----------
    model : Model
        Ribasim Model
    drain_nodes_df : gpd.GeoDataFrame
        GeoDataFrame of connector nodes having a drain function, including from_node_id and to_node_id
    target_level_column : str, optional
        Column in Basin.Area table that contains target level, by default "meta_streefpeil"
    control_node_offset : float, optional
        Offset control-node with respect to connector-node, by default 10
    control_node_angle : int, optional
        Clock-wise (0 degrees is North) angle control-node with respect to connector-node, by default 90
    max_flow_capacity : float, optional
        Maximum drain capacity [m3/s] applied in drain-state, by default 100
    name : str, optional
        Name assigned to control-nodes, by default "uitlaat"
    flow_rate_afvoer: float | dict[int, float], optional
        Explicit flow_rate for the `afvoer` control state. A mapping can override this per node_id.
        If omitted, drain_flow_rate or the old default is used.
    max_flow_rate_afvoer: float | dict[int, float], optional
        Explicit max_flow_rate for the `afvoer` control state. A mapping can override this per node_id.
        If omitted, drain_flow_rate or the old default is used.
    drain_flow_rate: float | dict[int, float], optional
        Flow rate and max_flow_rate for the `afvoer` control state. A mapping can override
        this per node_id. By default, old behavior is preserved.

    Raises
    ------
    ValueError
        Target level in upstream basin cannot be found
    """
    # validate if drain_nodes_df does not contain reversed flow directions
    validate_nodes_on_reversed_direction(drain_nodes_df, node_function="drain")

    node_types = model.node.df["node_type"]

    for connector_node in drain_nodes_df.itertuples():
        node_id = cast(int, connector_node.Index)
        node_type = str(connector_node.node_type)
        # get targed_level and define min_upstream_level; [target_level, target_level]
        us_node_id = cast(int, connector_node.from_node_id)
        us_target_level = _target_level(
            model=model,
            node_types=node_types,
            node_id=us_node_id,
            target_level_column=target_level_column,
            allow_missing=True,
        )
        if us_target_level is None:
            raise ValueError(f"Drain node {node_id}: target_level missing in upstream node: {us_node_id}")
        min_upstream_level = [us_target_level] * 2

        # Print so we can see what happens
        print(f"Adding drain node {node_id}: us_basin={us_node_id} | us_target_level={us_target_level}")

        # update static table
        control_state = ["aanvoer", "afvoer"]
        static_df = model.get_component(node_type).static.df.set_index("node_id").loc[[node_id]]
        original_max_flow_rate = static_df["flow_rate"].max()
        if "max_flow_rate" in static_df.columns and pd.notna(static_df["max_flow_rate"].max()):
            original_max_flow_rate = static_df["max_flow_rate"].max()
        if pd.isna(original_max_flow_rate):
            original_max_flow_rate = 0.0
        original_max_flow_rate = float(original_max_flow_rate)

        afvoer_flow_rate_source = flow_rate_afvoer if flow_rate_afvoer is not None else drain_flow_rate
        afvoer_max_flow_rate_source = max_flow_rate_afvoer if max_flow_rate_afvoer is not None else drain_flow_rate
        if afvoer_flow_rate_source is None:
            afvoer_flow_rate = max_flow_capacity
        else:
            afvoer_flow_rate = _node_flow_rate(afvoer_flow_rate_source, node_id=node_id, default=max_flow_capacity)
        if afvoer_max_flow_rate_source is None:
            afvoer_max_flow_rate = original_max_flow_rate
        elif node_type == "Pump" and not isinstance(afvoer_max_flow_rate_source, dict):
            # Pumps keep their own capacity; override a pump explicitly with a dict.
            afvoer_max_flow_rate = original_max_flow_rate
        else:
            afvoer_max_flow_rate = _node_max_flow_rate(
                afvoer_max_flow_rate_source, node_id=node_id, default=original_max_flow_rate
            )
        if not isinstance(afvoer_flow_rate_source, dict) and isinstance(afvoer_max_flow_rate_source, dict):
            afvoer_flow_rate = max(afvoer_flow_rate, afvoer_max_flow_rate)
        max_downstream_level = [
            math.inf,
            _maalstop_level(model, node_types, node_type, cast(int, connector_node.to_node_id), target_level_column),
        ]
        static_table = getattr(nodes, pascal_to_snake_case(node_type)).Static
        _replace_static(
            model,
            node_id,
            node_type,
            static_table(
                min_upstream_level=min_upstream_level,
                max_downstream_level=max_downstream_level,
                flow_rate=[0, afvoer_flow_rate],
                max_flow_rate=[0, afvoer_max_flow_rate],
                control_state=control_state,
            ),
        )

        # add control_node
        tables = discrete_control_tables_single_basin(
            listen_node_id=us_node_id,
            control_state=control_state,
            threshold_high=us_target_level,
            level_threshold_range=level_threshold_range,
        )

        add_and_connect_discrete_control_node(
            model=model,
            node_id=node_id,
            offset=control_node_offset,
            angle=control_node_angle,
            tables=tables,
            name=f"{name}: {us_target_level:.2f} [m+NAP]",
        )
    _set_function(model, drain_nodes_df.index, "drain")


def add_controllers_to_supply_nodes(
    model: Model,
    supply_nodes_df: gpd.GeoDataFrame,
    us_target_level_offset_supply: float = -0.04,
    target_level_column: str = "meta_streefpeil",
    control_node_offset: float = 10,
    control_node_angle: int = 90,
    name: str = "inlaat",
    flow_rate_aanvoer: float | dict[int, float] | None = None,
    max_flow_rate_aanvoer: float | dict[int, float] | None = None,
    supply_flow_rate: float | dict[int, float] | None = None,
    level_threshold_range: float = DEFAULT_LEVEL_THRESHOLD_RANGE,
) -> None:
    """Add control nodes to connector nodes supplying a system/supply-area

    Parameters
    ----------
    model : Model
        Ribasim Model
    supply_nodes_df : gpd.GeoDataFrame
        GeoDataFrame of connector nodes having a supply function, including from_node_id and to_node_id
    us_target_level_offset_supply : float, optional
        Lowering upstream target levels in supply situation, by default -0.04
    target_level_column : str, optional
        Column in Basin.Area table that contains target level, by default "meta_streefpeil"
    control_node_offset : float, optional
        Offset control-node with respect to connector-node, by default 10
    control_node_angle : int, optional
        Clock-wise (0 degrees is North) angle control-node with respect to connector-node, by default 90
    name : str, optional
        Name assigned to control-nodes, by default "inlaat"
        Default is True
    flow_rate_aanvoer: float | dict[int, float], optional
        Explicit flow_rate for the `aanvoer` control state. A mapping can override this per node_id.
        If omitted, supply_flow_rate or the old default is used.
    max_flow_rate_aanvoer: float | dict[int, float], optional
        Explicit max_flow_rate for the `aanvoer` control state. A mapping can override this per node_id.
        If omitted, supply_flow_rate or the old default is used.
    supply_flow_rate: float | dict[int, float], optional
        Flow rate for the `aanvoer` control state. A mapping can override this per node_id.
        By default, the flow_rate remains 20.0 and max_flow_rate uses the existing static max_flow_rate.
    """
    _mark_supplied_basins(model, supply_nodes_df)

    node_types = model.node.df["node_type"]
    for connector_node in supply_nodes_df.itertuples():
        node_id = cast(int, connector_node.Index)
        node_type = str(connector_node.node_type)
        # get downstream target level, cannot be None (!)
        ds_node_id = cast(int, connector_node.to_node_id)
        ds_target_level = _target_level(
            model=model,
            node_types=node_types,
            node_id=ds_node_id,
            target_level_column=target_level_column,
            allow_missing=False,
        )

        max_downstream_level = [ds_target_level, math.inf]

        # get upstream target_level and define min_upstream_level;
        us_node_id = cast(int, connector_node.from_node_id)
        us_target_level = _target_level(
            model=model,
            node_types=node_types,
            node_id=us_node_id,
            target_level_column=target_level_column,
            allow_missing=True,
        )
        min_upstream_level = (
            [-math.inf, -math.inf]
            if us_target_level is None
            else [us_target_level + us_target_level_offset_supply, us_target_level]
        )

        # Print so we can see what happens
        print(
            f"Adding supply Node {node_id}: ds_basin={ds_node_id} | ds_target_level={ds_target_level} | us_basin={us_node_id} | us_target_level={us_target_level}"
        )

        # update static table
        node_id = cast(int, connector_node.Index)
        node_type = str(connector_node.node_type)
        control_state = ["aanvoer", "afvoer"]
        static_df = model.get_component(node_type).static.df.set_index("node_id").loc[[node_id]]
        original_max_flow_rate = static_df["flow_rate"].max()
        if "max_flow_rate" in static_df.columns and pd.notna(static_df["max_flow_rate"].max()):
            original_max_flow_rate = static_df["max_flow_rate"].max()
        if pd.isna(original_max_flow_rate):
            original_max_flow_rate = 0.0
        original_max_flow_rate = float(original_max_flow_rate)

        aanvoer_flow_rate_source = flow_rate_aanvoer if flow_rate_aanvoer is not None else supply_flow_rate
        aanvoer_max_flow_rate_source = max_flow_rate_aanvoer if max_flow_rate_aanvoer is not None else supply_flow_rate
        aanvoer_flow_rate = _node_flow_rate(aanvoer_flow_rate_source, node_id=node_id)
        if aanvoer_max_flow_rate_source is None:
            aanvoer_max_flow_rate = original_max_flow_rate
        elif node_type == "Pump" and not isinstance(aanvoer_max_flow_rate_source, dict):
            # Pumps keep their own capacity; override a pump explicitly with a dict.
            aanvoer_max_flow_rate = original_max_flow_rate
        else:
            aanvoer_max_flow_rate = _node_max_flow_rate(
                aanvoer_max_flow_rate_source, node_id=node_id, default=original_max_flow_rate
            )
        static_table = getattr(nodes, pascal_to_snake_case(node_type)).Static
        _replace_static(
            model,
            node_id,
            node_type,
            static_table(
                min_upstream_level=min_upstream_level,
                max_downstream_level=max_downstream_level,
                flow_rate=[aanvoer_flow_rate, 0],
                max_flow_rate=[aanvoer_max_flow_rate, 0],
                control_state=control_state,
            ),
        )

        # add control_node
        assert ds_target_level is not None
        tables = discrete_control_tables_single_basin(
            listen_node_id=ds_node_id,
            control_state=control_state,
            threshold_high=ds_target_level,
            level_threshold_range=level_threshold_range,
        )
        if us_target_level is None:
            label = f"{name}: {ds_target_level:.2f} [m+NAP]"
        else:
            label = f"{name}: {us_target_level:.2f}/{ds_target_level:.2f} [m+NAP]"
        add_and_connect_discrete_control_node(
            model=model,
            node_id=node_id,
            offset=control_node_offset,
            angle=control_node_angle,
            tables=tables,
            name=label,
        )
    _set_function(model, supply_nodes_df.index, "supply")


def add_controllers_to_flow_control_nodes(
    model: Model,
    flow_control_nodes_df: gpd.GeoDataFrame,
    us_threshold_offset: float = 0.02,
    us_target_level_offset_supply: float = -0.04,
    target_level_column: str = "meta_streefpeil",
    control_node_offset: float = 10,
    control_node_angle: int = 90,
    name: str = "doorlaat",
    flow_rate_aanvoer: float | dict[int, float] | None = None,
    max_flow_rate_aanvoer: float | dict[int, float] | None = None,
    flow_rate_afvoer: float | dict[int, float] | None = None,
    max_flow_rate_afvoer: float | dict[int, float] | None = None,
    supply_flow_rate: float | dict[int, float] | None = None,
    drain_flow_rate: float | dict[int, float] | None = None,
    level_threshold_range: float = DEFAULT_LEVEL_THRESHOLD_RANGE,
) -> None:
    """Add control nodes to connector nodes controlling flows and water-levels in a system/supply-area

    Parameters
    ----------
    model : Model
        Ribasim Model
    flow_control_nodes_df : gpd.GeoDataFrame
        GeoDataFrame of connector nodes having a flow_control function, including from_node_id and to_node_id
    us_threshold_offset : float
        Level offset of discrete-control to trigger flow. Should be => model.solver.level_difference_threshold.
        Default is 0.02.
    us_target_level_offset_supply : float, optional
        Lowering upstream target levels in supply situation, by default -0.04
    target_level_column : str, optional
        Column in Basin.Area table that contains target level, by default "meta_streefpeil"
    control_node_offset : float, optional
        Offset control-node with respect to connector-node, by default 10
    control_node_angle : int, optional
        Clock-wise (0 degrees is North) angle control-node with respect to connector-node, by default 90
    name : str, optional
        Name assigned to control-nodes, by default "doorlaat"
        Default is True
    flow_rate_aanvoer: float | dict[int, float], optional
        Explicit flow_rate for the `aanvoer` control state. A mapping can override this per node_id.
        If omitted, supply_flow_rate or the old default is used.
    max_flow_rate_aanvoer: float | dict[int, float], optional
        Explicit max_flow_rate for the `aanvoer` control state. A mapping can override this per node_id.
        If omitted, supply_flow_rate or the old default is used.
    flow_rate_afvoer: float | dict[int, float], optional
        Explicit flow_rate for the `afvoer` control state. A mapping can override this per node_id.
        If omitted, drain_flow_rate or the old default is used.
    max_flow_rate_afvoer: float | dict[int, float], optional
        Explicit max_flow_rate for the `afvoer` control state. A mapping can override this per node_id.
        If omitted, drain_flow_rate or the old default is used.
    supply_flow_rate: float | dict[int, float], optional
        Flow rate for the `aanvoer` control state. A mapping can override this per node_id.
        By default, the flow_rate remains 20.0 and max_flow_rate uses the existing static max_flow_rate.
    drain_flow_rate: float | dict[int, float], optional
        Flow rate and max_flow_rate for the `afvoer` control state. A mapping can override
        this per node_id. By default, old behavior is preserved.
    """
    _mark_supplied_basins(model, flow_control_nodes_df)

    solver_threshold = model.solver.level_difference_threshold
    assert us_threshold_offset >= solver_threshold, "incompatible thresholds"
    # the bands follow the ramps of the levels of the states, see `control_condition_thresholds`
    assert level_threshold_range == DEFAULT_LEVEL_THRESHOLD_RANGE, "flow_control nodes need the default band"
    assert us_threshold_offset < -us_target_level_offset_supply, "a low level downstream must lie above the supply"

    # validate if drain_nodes_df does not contain reversed flow directions
    validate_nodes_on_reversed_direction(flow_control_nodes_df, node_function="flow_control")

    node_types = model.node.df["node_type"]
    for connector_node in flow_control_nodes_df.itertuples():
        node_id = cast(int, connector_node.Index)
        node_type = str(connector_node.node_type)
        # get downstream target level, cannot be None (!)
        ds_node_id = cast(int, connector_node.to_node_id)
        ds_target_level = _target_level(
            model=model,
            node_types=node_types,
            node_id=ds_node_id,
            target_level_column=target_level_column,
            allow_missing=False,
        )
        max_downstream_level = [
            ds_target_level,
            _maalstop_level(model, node_types, node_type, ds_node_id, target_level_column),
        ]

        # get upstream target_level and define min_upstream_level;
        # None if LevelBoundary, else [us_target_level + target_level_offset_supply, us_target_level]
        us_node_id = cast(int, connector_node.from_node_id)
        us_target_level = _target_level(
            model=model,
            node_types=node_types,
            node_id=us_node_id,
            target_level_column=target_level_column,
            allow_missing=False,
        )
        assert us_target_level is not None
        min_upstream_level = [us_target_level + us_target_level_offset_supply, us_target_level]

        print(
            f"Adding control Node {node_id}: ds_basin={ds_node_id} | ds_target_level={ds_target_level} | us_basin={us_node_id} | us_target_level={us_target_level}"
        )

        # update static table
        control_state = ["aanvoer", "afvoer"]
        static_df = model.get_component(node_type).static.df.set_index("node_id").loc[[node_id]]
        original_max_flow_rate = static_df["flow_rate"].max()
        if "max_flow_rate" in static_df.columns and pd.notna(static_df["max_flow_rate"].max()):
            original_max_flow_rate = static_df["max_flow_rate"].max()
        if pd.isna(original_max_flow_rate):
            original_max_flow_rate = 0.0
        original_max_flow_rate = float(original_max_flow_rate)

        aanvoer_flow_rate_source = flow_rate_aanvoer if flow_rate_aanvoer is not None else supply_flow_rate
        aanvoer_max_flow_rate_source = max_flow_rate_aanvoer if max_flow_rate_aanvoer is not None else supply_flow_rate
        afvoer_flow_rate_source = flow_rate_afvoer if flow_rate_afvoer is not None else drain_flow_rate
        afvoer_max_flow_rate_source = max_flow_rate_afvoer if max_flow_rate_afvoer is not None else drain_flow_rate
        aanvoer_flow_rate = _node_flow_rate(aanvoer_flow_rate_source, node_id=node_id)
        if aanvoer_max_flow_rate_source is None:
            aanvoer_max_flow_rate = original_max_flow_rate
        elif node_type == "Pump" and not isinstance(aanvoer_max_flow_rate_source, dict):
            # Pumps keep their own capacity; override a pump explicitly with a dict.
            aanvoer_max_flow_rate = original_max_flow_rate
        else:
            aanvoer_max_flow_rate = _node_max_flow_rate(
                aanvoer_max_flow_rate_source, node_id=node_id, default=original_max_flow_rate
            )
        if afvoer_flow_rate_source is None:
            afvoer_flow_rate = 20
        else:
            afvoer_flow_rate = _node_flow_rate(afvoer_flow_rate_source, node_id=node_id, default=100)
        if afvoer_max_flow_rate_source is None:
            afvoer_max_flow_rate = original_max_flow_rate
        elif node_type == "Pump" and not isinstance(afvoer_max_flow_rate_source, dict):
            # Pumps keep their own capacity; override a pump explicitly with a dict.
            afvoer_max_flow_rate = original_max_flow_rate
        else:
            afvoer_max_flow_rate = _node_max_flow_rate(
                afvoer_max_flow_rate_source, node_id=node_id, default=original_max_flow_rate
            )
        if not isinstance(afvoer_flow_rate_source, dict) and isinstance(afvoer_max_flow_rate_source, dict):
            afvoer_flow_rate = max(afvoer_flow_rate, afvoer_max_flow_rate)
        static_table = getattr(nodes, pascal_to_snake_case(node_type)).Static
        _replace_static(
            model,
            node_id,
            node_type,
            static_table(
                min_upstream_level=min_upstream_level,
                max_downstream_level=max_downstream_level,
                flow_rate=[aanvoer_flow_rate, afvoer_flow_rate],
                max_flow_rate=[aanvoer_max_flow_rate, afvoer_max_flow_rate],
                control_state=control_state,
            ),
        )

        # add control_node
        assert ds_target_level is not None
        thresholds = [
            *control_condition_thresholds(
                layout_key="doorlaat",
                compound_variable_id=1,
                variable_name="level",
                level_value=float(us_target_level),
                weight=1.0,
                level_difference_threshold=float(us_threshold_offset),
            ),
            *control_condition_thresholds(
                layout_key="doorlaat",
                compound_variable_id=2,
                variable_name="level",
                level_value=float(ds_target_level),
                weight=-1.0,
                level_difference_threshold=float(us_threshold_offset),
            ),
        ]
        truth_state, logic_control_state = zip(*control_logic("doorlaat"), strict=True)
        threshold_pairs = [
            level_threshold_pair(threshold, threshold_range=threshold_range)
            for threshold, threshold_range in zip(
                thresholds, flow_control_threshold_ranges(float(us_threshold_offset)), strict=True
            )
        ]
        threshold_low, threshold_high = zip(*threshold_pairs, strict=True)
        tables = [
            discrete_control.Variable(
                compound_variable_id=[1, 2],
                listen_node_id=[us_node_id, ds_node_id],
                variable=["level", "level"],
                weight=[1, -1],
            ),
            discrete_control.Condition(
                compound_variable_id=[1, 1, 2],
                condition_id=[1, 2, 3],
                threshold_high=list(threshold_high),
                threshold_low=list(threshold_low),
            ),
            discrete_control.Logic(
                truth_state=list(truth_state),
                control_state=list(logic_control_state),
            ),
        ]

        add_and_connect_discrete_control_node(
            model=model,
            node_id=node_id,
            offset=control_node_offset,
            angle=control_node_angle,
            tables=tables,
            name=f"{name}: {us_target_level:.2f}/{ds_target_level:.2f} [m+NAP]",
        )
    _set_function(model, flow_control_nodes_df.index, "flow_control")


# The times of a FlowDemand that differs between summer, from April to September, and winter: a year from the start of
# the summer, which the cyclic time of the node repeats
SEASONAL_DEMAND_TIME = [datetime(2020, 4, 1), datetime(2020, 10, 1), datetime(2021, 4, 1)]


def seasonal_flow_demand(
    summer: float, winter: float, demand_priority: int
) -> tuple[list[flow_demand.Static | flow_demand.Time], bool]:
    """The tables of a FlowDemand node with a demand [m3/s] in summer and in winter, and whether its time is cyclic.

    The demand is static when it is the same in both seasons, else it follows `SEASONAL_DEMAND_TIME`.
    """
    summer, winter = float(summer), float(winter)
    if not (math.isfinite(summer) and math.isfinite(winter) and summer >= 0 and winter >= 0):
        raise ValueError(f"Expected finite, non-negative demands, got summer {summer} and winter {winter}")
    if summer == winter:
        return [flow_demand.Static(demand=[summer], demand_priority=[demand_priority])], False
    demand = [summer, winter, summer]
    return [flow_demand.Time(time=SEASONAL_DEMAND_TIME, demand=demand, demand_priority=[demand_priority] * 3)], True


# The demand_priority of a category of the verdringingsreeks, lower being more important. It follows the priorities of
# the Distributiemodel (DM) of the LHM, see the headers of its `lnks.txt` and `fixed.txt`, which the FlowDemands of the
# main water system also follow. A category that is not in the table has that of its main category.
DEMAND_PRIORITY = {
    "1.3": 2,  # vulnerable wet nature
    "2.1": 3,  # drinking water
    "2.2": 4,  # cooling water of power stations
    "3.1": 5,  # process water, in the numbering of the IJsselmeergebied of 2021
    "4": 10,  # the other interests, such as most flushing
}


def demand_priority(category: str) -> int:
    """The demand_priority of a category of the verdringingsreeks, such as "4.2", see `DEMAND_PRIORITY`."""
    main, _, sub = category.partition(".")
    if not (main.isdigit() and sub.isdigit()):
        raise ValueError(f"Expected a category of the verdringingsreeks such as '4.2', got {category!r}")
    for key in (category, main):
        if key in DEMAND_PRIORITY:
            return DEMAND_PRIORITY[key]
    raise ValueError(f"No demand_priority for category {category!r} in DEMAND_PRIORITY")


@dataclass(frozen=True)
class FlushingDemand:
    """The flushing demand of an area: a minimum flow rate [m3/s] at its exit.

    The level controlled models add it with `add_flushing_demands`, the gravity controlled models with their control,
    see `flushing_demand_table`.
    """

    key: str  # meta_key of the Outlet or Pump where the water leaves the area
    summer: float  # from April to September
    winter: float  # from October to March
    category: str  # of the verdringingsreeks, which gives its priority, see `demand_priority`
    source: str  # where the demand comes from
    # level [m+NAP] upstream below which the flushing stops, in the level controlled models. The gravity controlled
    # models stop below the target level upstream, which follows the seasons, see
    # `add_controllers_and_demand_to_flushing_nodes`.
    stop_level: float | None = None

    def __post_init__(self) -> None:
        """Check the demand, its category and its stop level."""
        seasonal_flow_demand(self.summer, self.winter, demand_priority(self.category))
        if max(self.summer, self.winter) <= 0:
            raise ValueError(f"Expected a positive flushing demand at {self.key}")
        if self.stop_level is not None and not math.isfinite(self.stop_level):
            raise ValueError(f"Expected a finite stop level at {self.key}, got {self.stop_level}")


def _hand_over_to_flushing(model: Model, node_id: int, demand: FlushingDemand, open_stop: float) -> None:
    """Let the drain control of exit `node_id` switch it to its closed state, which flushes, below the demand.

    The drain holds the level at `open_stop`, its `min_upstream_level`, where it drains less than the demand. This
    gives its DiscreteControl, on the level of one Basin, the layout of the flushing nodes of the gravity models, see
    `add_controllers_and_demand_to_flushing_nodes`: a second condition on the flow rate of the node, below the demand
    of the season. The node closes when its flow rate falls below the demand while the level is low, that is below
    the end of the ramp of `open_stop`, and opens again when the level rises. Without a demand, in a season, it does
    not close on its flow rate and opens when it was closed, so it drains as before.
    """
    static_df = model.get_component(model.get_node_type(node_id)).static.df
    assert static_df is not None
    rows = static_df["node_id"] == node_id
    closed_states = static_df.loc[rows & off_state_mask(static_df), "control_state"].tolist()
    open_states = static_df.loc[rows & ~off_state_mask(static_df), "control_state"].tolist()
    link_df = model.link.df
    control_ids = link_df.loc[(link_df.link_type == "control") & (link_df.to_node_id == node_id), "from_node_id"]
    variable_df = model.discrete_control.variable.df
    logic_df = model.discrete_control.logic.df
    if len(control_ids) != 1 or variable_df is None or logic_df is None:
        raise ValueError(f"Expected one DiscreteControl of the drain {demand.key}, got {control_ids.tolist()}")
    control_id = int(control_ids.iloc[0])
    variables = variable_df[variable_df.node_id == control_id]
    logic = logic_df[logic_df.node_id == control_id]
    if not (
        len(closed_states) == len(open_states) == 1
        and len(variables) == 1
        and variables["variable"].iloc[0] == "level"
        and model.get_node_type(int(variables["listen_node_id"].iloc[0])) == "Basin"
        and set(zip(logic.truth_state, logic.control_state, strict=True))
        == {("F", closed_states[0]), ("T", open_states[0])}
    ):
        raise ValueError(
            f"{demand.key} stops draining at {open_stop}, above its flushing stop level {demand.stop_level}, and its "
            "control is not one on the level of a Basin, which closes it when the level is low"
        )
    basin_id = int(variables["listen_node_id"].iloc[0])
    name = model.node.df.at[control_id, "name"]
    name = None if pd.isna(name) else str(name)

    threshold_offset = model.solver.level_difference_threshold
    (level_high,) = control_condition_thresholds(
        layout_key="flow_demand",
        compound_variable_id=1,
        variable_name="level",
        level_value=open_stop + 2 * threshold_offset,
        weight=1.0,
    )
    level_low, level_high = level_threshold_pair(level_high, threshold_low=open_stop + threshold_offset)
    flow_thresholds = []
    for season_demand in (demand.summer, demand.winter):
        if season_demand > 0:
            (flow_rate_threshold,) = control_condition_thresholds(
                layout_key="flow_demand",
                compound_variable_id=2,
                variable_name="flow_rate",
                level_value=season_demand + DEFAULT_FLOW_RATE_THRESHOLD_MARGIN,
                weight=-1.0,
            )
        else:
            # above zero flow, so the condition turns false also in the closed state, and never true
            flow_rate_threshold = 2 * DEFAULT_FLOW_RATE_THRESHOLD_MARGIN
        flow_thresholds.append(flow_rate_threshold_pair(flow_rate_threshold))
    seasonal = demand.summer != demand.winter
    # summer, winter and summer again, see `SEASONAL_DEMAND_TIME`
    flow_thresholds = [flow_thresholds[0], flow_thresholds[1], flow_thresholds[0]] if seasonal else flow_thresholds[:1]
    n_times = len(flow_thresholds)
    columns: dict[str, Any] = {
        "compound_variable_id": [1] * n_times + [2] * n_times,
        "condition_id": [1] * n_times + [2] * n_times,
        "threshold_low": [level_low] * n_times + [low for low, _ in flow_thresholds],
        "threshold_high": [level_high] * n_times + [high for _, high in flow_thresholds],
    }
    if seasonal:
        columns["time"] = SEASONAL_DEMAND_TIME * 2
    condition = discrete_control.Condition(**columns)
    state = {"aanvoer": closed_states[0], "afvoer": open_states[0]}
    truth_state, control_state = zip(*control_logic("flow_demand"), strict=True)
    data = [
        discrete_control.Variable(
            compound_variable_id=[1, 2],
            listen_node_id=[basin_id, node_id],
            variable=["level", "flow_rate"],
            weight=[1.0, -1.0],
        ),
        condition,
        discrete_control.Logic(truth_state=list(truth_state), control_state=[state[i] for i in control_state]),
    ]
    reuse = _remove_discrete_control(model, node_id)
    control_id = _add_replacing_control_node(model, node_id, data, "DiscreteControl", reuse, name)
    model.node.df.at[control_id, "cyclic_time"] = seasonal
    condition_df = model.discrete_control.condition.df
    assert condition_df is not None
    mark_threshold_update_protected(condition_df, condition_df.node_id == control_id)


def add_flushing_demands(model: Model, demands: Iterable[FlushingDemand]) -> list[int]:
    """Give the Outlet or Pump at the exit of each flushed area a FlowDemand node with its flushing demand.

    A demand at the exit leaves out the evaporation and use within the area, which the model computes itself, and
    demands in series do not add up, see https://github.com/Deltares/Ribasim-NL/issues/1151. Without allocation, the
    demand is the minimum flow rate of the node under any control, which the inlets that hold the level of the area
    supply. The node flushes in the control states that close it, see `off_state_mask`, which let through at least the
    demand, down to the stop level, their `min_upstream_level`, so it cannot empty the area when the inlets fall short. Ribasim stops the demand with the flow,
    so a drain that holds the level at its `min_upstream_level` above the stop level would hold back the flushing too.
    Control in steps on the level of the area, see `set_discrete_level_control`, leaves the level to the inlets. A
    drain on the level of one Basin, which holds it, switches to its closed state when it drains less than the demand,
    see `_hand_over_to_flushing`. The levels of the node are protected from coupling-level updates, and it gets the
    function `flushing`.

    :return: the node IDs of the FlowDemand nodes, in the order of `demands`
    """
    demands = list(demands)
    keys = [demand.key for demand in demands]
    if len(set(keys)) != len(keys):
        raise ValueError(f"Expected one flushing demand per node, got the keys {keys}")
    node_ids = model.node_ids(keys)
    demand_node_ids = []
    for demand, node_id in zip(demands, node_ids, strict=True):
        if demand.stop_level is None:
            raise ValueError(f"The flushing demand at {demand.key} needs a stop level in a level controlled model")
        node_type = model.get_node_type(node_id)
        if node_type not in ("Outlet", "Pump"):
            raise ValueError(f"Flushing demand at {demand.key}, a {node_type}, expected an Outlet or Pump")
        static_df = model.get_component(node_type).static.df
        assert static_df is not None
        rows = static_df["node_id"] == node_id
        closed = rows & off_state_mask(static_df)
        if not closed.any():
            raise ValueError(f"{node_type} {demand.key} needs a control state that closes it, in which it flushes")
        open_stop = static_df.loc[rows & ~closed, "min_upstream_level"].astype(float).fillna(-math.inf).max()
        if open_stop > demand.stop_level:
            _hand_over_to_flushing(model, node_id, demand, open_stop)
        largest_demand = max(demand.summer, demand.winter)
        capacity = static_df.loc[rows, "max_flow_rate"].astype(float).fillna(math.inf).max()
        if capacity < largest_demand:
            raise ValueError(f"The flushing demand at {demand.key} exceeds its max_flow_rate {capacity}")
        # the closed states flush, which a max_flow_rate of 0 would stop
        static_df.loc[closed, "max_flow_rate"] = static_df.loc[closed, "max_flow_rate"].clip(lower=largest_demand)
        static_df.loc[closed, "min_upstream_level"] = demand.stop_level
        mark_level_update_protected(static_df, rows)

        tables, cyclic = seasonal_flow_demand(demand.summer, demand.winter, demand_priority(demand.category))
        rates = f"{demand.summer:g}" if not cyclic else f"{demand.summer:g}/{demand.winter:g}"
        node = model.get_node(node_id)
        demand_node = model.flow_demand.add(
            _offset_new_node(node, offset=10, angle=45, name=f"doorspoeling {rates} [m3/s]", cyclic_time=cyclic),
            tables=tables,
        )
        model.link.add(demand_node, node)
        demand_node_ids.append(demand_node.node_id)
    _set_function(model, node_ids, "flushing")
    return demand_node_ids


# The demand_priority of the flushing demands of the gravity controlled models that are a rate without the category of
# a source, which https://github.com/Deltares/Ribasim-NL/issues/1151 replaces by a `FlushingDemand` area by area
UNSOURCED_FLUSHING_PRIORITY = 1

# The flushing demands of a gravity controlled model: `FlushingDemand` records, or rates [m3/s] by node ID
FlushingNodes = Mapping[int, float] | Sequence[FlushingDemand]


def flushing_demand_table(model: Model, flushing_nodes: FlushingNodes) -> pd.DataFrame:
    """The flushing demands of a gravity controlled model, by node ID.

    A rate [m3/s] holds all year, with `UNSOURCED_FLUSHING_PRIORITY`. A `FlushingDemand` has no stop level here: the
    gravity controlled models flush down to below the target level upstream, see
    `add_controllers_and_demand_to_flushing_nodes`.

    :return: the columns `demand_flow_rate_summer`, `demand_flow_rate_winter` and `demand_priority`
    """
    columns = ["demand_flow_rate_summer", "demand_flow_rate_winter", "demand_priority"]
    if isinstance(flushing_nodes, Mapping):
        rows = {int(node_id): (rate, rate, UNSOURCED_FLUSHING_PRIORITY) for node_id, rate in flushing_nodes.items()}
    else:
        demands = list(flushing_nodes)
        keys = [demand.key for demand in demands]
        if len(set(keys)) != len(keys):
            raise ValueError(f"Expected one flushing demand per node, got the keys {keys}")
        for demand in demands:
            if demand.stop_level is not None:
                raise ValueError(
                    f"The flushing demand at {demand.key} has a stop level, but a gravity controlled model stops "
                    "below the target level upstream"
                )
        rows = {
            node_id: (demand.summer, demand.winter, demand_priority(demand.category))
            for node_id, demand in zip(model.node_ids(keys), demands, strict=True)
        }
    table = pd.DataFrame.from_dict(rows, orient="index", columns=columns).astype(
        {"demand_flow_rate_summer": float, "demand_flow_rate_winter": float, "demand_priority": int}
    )
    for summer, winter, priority in table.itertuples(index=False):
        seasonal_flow_demand(summer, winter, priority)
    return table


# The depth [m] below the target level of a flushed area at which its flushing stops, by default below the level at
# which its inlets open: with the summer and winter levels the lower bound, 10 cm below the target level in most
# peilgebieden, see `ribasim_nl.seasonal_levels`
FLUSHING_STOP_DEPTH = 0.15


def area_flushing_demands(
    model: Model,
    areas: gpd.GeoDataFrame,
    *,
    id_column: str,
    volume_column: str,
    category: str,
    source: str,
    stop_depth: float = FLUSHING_STOP_DEPTH,
) -> list[FlushingDemand]:
    """The flushing demands of the delivered flushed areas of an authority, at the largest drain where each area leaves.

    An area gives its yearly flushing [mm/year] in `volume_column`. It is flushed in summer, from April to September,
    as in Mozart, the surface water model of the LHM. Rows with the same `id_column` are one area. A Basin belongs to
    the area that holds more than half of its area. The exit of an area is the Outlet or Pump with the function
    `drain` from one of its Basins to a node outside it, with the largest `max_flow_rate`, ties by key. An area without
    such a drain passes its water on to other areas, in series, so it has no demand of its own, see
    https://github.com/Deltares/Ribasim-NL/issues/1151. The flushing stops `stop_depth` below the target level of the
    Basin upstream of the exit.

    :return: the demands, by the ID of their area, for `add_flushing_demands`
    """
    area_df = model.basin.area.df
    assert area_df is not None
    if not (areas[volume_column].notna() & (areas[volume_column] >= 0)).all():
        raise ValueError(f"Expected yearly flushing volumes of at least 0 in {volume_column}")
    assert area_df.crs is not None
    summer = (SEASONAL_DEMAND_TIME[1] - SEASONAL_DEMAND_TIME[0]).total_seconds()
    areas = areas.to_crs(crs=area_df.crs)
    areas = areas.assign(demand=areas.area * areas[volume_column] / 1000 / summer)
    demand_of = areas.groupby(id_column)["demand"].sum().round(4).to_dict()
    areas = areas[[id_column, "geometry"]].dissolve(id_column).reset_index()

    basins = area_df[["node_id", "geometry"]].dissolve("node_id")
    overlap = gpd.overlay(basins.reset_index(), areas, keep_geom_type=True)
    overlap = overlap[overlap.area / overlap["node_id"].map(basins.area) > 0.5]
    area_of = dict(zip(overlap["node_id"], overlap[id_column], strict=True))

    # per area its exit: the capacity, key and Basin upstream of its largest drain
    exits: dict[Any, tuple[float, str, int]] = {}
    node_df = model.node.df
    routes = Routes(model)
    for node_type in ("Outlet", "Pump"):
        static_df = model.get_component(node_type).static.df
        if static_df is None:
            continue
        capacity = static_df.groupby("node_id")["max_flow_rate"].max().to_dict()
        drains = node_df.index[(node_df["node_type"] == node_type) & (node_df["meta_function"] == "drain")]
        for node_id in drains:
            upstream, _, _ = first_non_junction(routes, node_id, upstream=True)
            downstream, _, _ = first_non_junction(routes, node_id, upstream=False)
            if upstream is None or upstream not in area_of or area_of.get(downstream) == area_of[upstream]:
                continue
            area = area_of[upstream]
            exit_ = (float(capacity[node_id]), str(node_df.at[node_id, KEY_COLUMN]), upstream)
            if area not in exits or (-exit_[0], exit_[1]) < (-exits[area][0], exits[area][1]):
                exits[area] = exit_

    passed_on = sorted((area for area, demand in demand_of.items() if demand > 0 and area not in exits), key=str)
    LOG.info(
        "%d areas, %.2f m3/s in summer, have no drain of their own and are flushed in series: %s",
        len(passed_on),
        sum(demand_of[area] for area in passed_on),
        ", ".join(map(str, passed_on)),
    )
    target_level = dict(zip(area_df["node_id"], area_df["meta_streefpeil"], strict=True))
    return [
        FlushingDemand(
            key=key,
            summer=demand_of[area],
            winter=0.0,
            category=category,
            stop_level=round(float(target_level[upstream]) - stop_depth, 4),
            source=f"{source}, area {area}",
        )
        for area, (_, key, upstream) in sorted(exits.items(), key=lambda item: str(item[0]))
        if demand_of[area] > 0
    ]


def add_controllers_and_demand_to_flushing_nodes(
    model: Model,
    flushing_nodes_df: gpd.GeoDataFrame,
    us_threshold_offset: float = 0.02,
    demand_threshold_offset: float = 0.001,
    us_target_level_offset_supply: float = -0.04,
    target_level_column: str = "meta_streefpeil",
    new_nodes_offset: float = 10,
    control_node_angle: int = 90,
    demand_node_angle: int = 45,
    name: str = "uitlaat",
    demand_name_prefix: str = "doorspoeling",
) -> None:
    """Add control nodes to connector nodes draining a system/supply-area having a certain flow-demand (flushing_nodes)

    A flushing node has two control states. In `afvoer` it drains with its capacity down to the target level
    upstream; in `aanvoer` it passes only its FlowDemand, down to `us_target_level_offset_supply` below the target
    level. Its DiscreteControl switches to `afvoer` when the level rises `2 * us_threshold_offset` above the target
    level, and back to `aanvoer` when it falls below `us_threshold_offset` above the target level, where the drain still
    passes its capacity, while the node passes less than its demand. So the level never stays where the drain stops and
    holds back the flushing too, see https://github.com/Deltares/Ribasim-NL/issues/1151.

    Parameters
    ----------
    model : Model
        Ribasim Model
    flushing_nodes_df : gpd.GeoDataFrame
        GeoDataFrame of connector nodes having a flusing function, including from_node_id and to_node_id, and the
        demand columns of `flushing_demand_table`.
    us_threshold_offset : float
        Level offset of discrete-control to trigger flow. Should be => model.solver.level_difference_threshold.
        Default is 0.02.
    demand_threshold_offset : float, optional
        Flow offset of discrete-control to trigger flow., by default 0.001
    us_target_level_offset_supply : float, optional
        Lowering upstream target levels in supply situation, by default -0.04
    target_level_column : str, optional
        Column in Basin.Area table that contains target level, by default "meta_streefpeil"
    new_nodes_offset : float, optional
        Offset control-node and demand-node with respect to connector-node, by default 10
    control_node_angle : int, optional
        Clock-wise (0 degrees is North) angle control-node with respect to connector-node, by default 90
    demand_node_angle : int, optional
        Clock-wise (0 degrees is North) angle demand-node with respect to connector-node, by default 45
    name : str, optional
        Name assigned to control-node, by default "uitlaat"
    demand_name_prefix: str, optional
        Prefix assigned to name in demand-node, by default "doorspoeling
    """
    solver_threshold = model.solver.level_difference_threshold
    assert us_threshold_offset >= solver_threshold, "incompatible thresholds"

    node_types = model.node.df["node_type"]
    missing = {"demand_flow_rate_summer", "demand_flow_rate_winter", "demand_priority"} - set(flushing_nodes_df.columns)
    if missing:
        raise ValueError(f"The flushing nodes need the demand columns of `flushing_demand_table`, missing {missing}")

    for connector_node in flushing_nodes_df.itertuples():
        node_id = cast(int, connector_node.Index)
        node_type = str(connector_node.node_type)
        demand_flow_rate_summer = float(cast(float, connector_node.demand_flow_rate_summer))
        demand_flow_rate_winter = float(cast(float, connector_node.demand_flow_rate_winter))
        demand_priority = int(cast(int, connector_node.demand_priority))
        # get upstream target_level and define min_upstream_level;
        us_node_id = cast(int, connector_node.from_node_id)
        us_target_level = _target_level(
            model=model,
            node_id=us_node_id,
            target_level_column=target_level_column,
            node_types=node_types,
            allow_missing=False,
        )
        assert us_target_level is not None
        min_upstream_level = [us_target_level + us_target_level_offset_supply, us_target_level]

        # Print so we can see what happens
        demand_flow_str = (
            str(demand_flow_rate_summer)
            if demand_flow_rate_summer == demand_flow_rate_winter
            else f"{demand_flow_rate_summer}/{demand_flow_rate_winter}"
        )
        print(
            f"Adding flusing Node {node_id}: us_basin={us_node_id} | us_target_level={us_target_level} | demand={demand_flow_str}"
        )

        # update static table
        control_state = ["aanvoer", "afvoer"]
        static_df = model.get_component(node_type).static.df.set_index("node_id").loc[[node_id]]
        original_max_flow_rate = static_df["flow_rate"].max()
        if "max_flow_rate" in static_df.columns and pd.notna(static_df["max_flow_rate"].max()):
            original_max_flow_rate = static_df["max_flow_rate"].max()
        if pd.isna(original_max_flow_rate):
            original_max_flow_rate = 0.0
        original_max_flow_rate = float(original_max_flow_rate)
        static_table = getattr(nodes, pascal_to_snake_case(node_type)).Static
        _replace_static(
            model,
            node_id,
            node_type,
            static_table(
                min_upstream_level=min_upstream_level,
                max_downstream_level=[
                    _maalstop_level(
                        model, node_types, node_type, cast(int, connector_node.to_node_id), target_level_column
                    )
                ]
                * 2,
                flow_rate=[0, original_max_flow_rate],
                max_flow_rate=[original_max_flow_rate, original_max_flow_rate],
                control_state=control_state,
            ),
        )

        # add discrete control
        demand_threshold_flow_rate = max(float(demand_flow_rate_summer), float(demand_flow_rate_winter))
        thresholds = [
            *control_condition_thresholds(
                layout_key="flow_demand",
                compound_variable_id=1,
                variable_name="level",
                level_value=float(us_target_level) + 2 * float(us_threshold_offset),
                weight=1.0,
                level_difference_threshold=float(us_threshold_offset),
            ),
            *control_condition_thresholds(
                layout_key="flow_demand",
                compound_variable_id=2,
                variable_name="flow_rate",
                level_value=float(demand_threshold_flow_rate) + float(demand_threshold_offset),
                weight=-1.0,
                level_difference_threshold=float(us_threshold_offset),
            ),
        ]
        truth_state, logic_control_state = zip(*control_logic("flow_demand"), strict=True)
        level_threshold_low, level_threshold_high = level_threshold_pair(
            thresholds[0], threshold_low=float(us_target_level) + float(us_threshold_offset)
        )
        flow_rate_threshold_low, flow_rate_threshold_high = flow_rate_threshold_pair(thresholds[1])

        tables = [
            discrete_control.Variable(
                compound_variable_id=[1, 2],
                listen_node_id=[us_node_id, node_id],
                variable=["level", "flow_rate"],
                weight=[1, -1],
            ),
            discrete_control.Condition(
                compound_variable_id=[1, 2],
                condition_id=[1, 2],
                threshold_high=[level_threshold_high, flow_rate_threshold_high],
                threshold_low=[level_threshold_low, flow_rate_threshold_low],
            ),
            discrete_control.Logic(
                truth_state=list(truth_state),
                control_state=list(logic_control_state),
            ),
        ]

        add_and_connect_discrete_control_node(
            model=model,
            node_id=node_id,
            offset=new_nodes_offset,
            angle=control_node_angle,
            tables=tables,
            name=f"{name}: {us_target_level:.2f} [m+NAP]",
        )

        if demand_flow_rate_summer != demand_flow_rate_winter:
            demand_node_name = f"{demand_name_prefix} {demand_flow_str} [m3/s]"
        else:
            demand_node_name = f"{demand_name_prefix} {connector_node.demand_flow_rate_summer} [m3/s]"
        demand_tables, cyclic = seasonal_flow_demand(demand_flow_rate_summer, demand_flow_rate_winter, demand_priority)

        node = model.get_node(node_id=node_id)

        demand_node = model.flow_demand.add(
            _offset_new_node(
                node=node,
                offset=new_nodes_offset,
                angle=demand_node_angle,
                name=demand_node_name,
                cyclic_time=cyclic,
            ),
            tables=demand_tables,
        )
        model.link.add(demand_node, node)
    _set_function(model, flushing_nodes_df.index, "flushing")


def add_controllers_to_connector_nodes(
    model: Model,
    node_functions_df: gpd.GeoDataFrame,
    level_difference_threshold: float = 0.02,
    us_target_level_offset_supply: float = -0.04,
    target_level_column: str = "meta_streefpeil",
    drain_capacity: float = 100,
    add_supply_nodes: bool = True,
    flow_rate_aanvoer: float | dict[int, float] | None = None,
    max_flow_rate_aanvoer: float | dict[int, float] | None = None,
    flow_rate_afvoer: float | dict[int, float] | None = None,
    max_flow_rate_afvoer: float | dict[int, float] | None = None,
    supply_flow_rate: float | dict[int, float] | None = None,
    drain_flow_rate: float | dict[int, float] | None = None,
    level_threshold_range: float = DEFAULT_LEVEL_THRESHOLD_RANGE,
) -> None:
    """Add controllers to connector nodes per function

    The `function` column in `node_functions_df` can have 4 values with Dutch explanations:
    - `drain`: uitlaat
    - `supply`: inlet
    - `flow_control`: doorlaat
    - `flushing`: doorspoeling (uitlaat waarbij een minimale afvoer wordt gerealiseerd)

    The demand columns of `flushing_demand_table` in `node_functions_df` are only needed at nodes of type `flushing`.

    Each node gets its function in the node column `meta_function`.

    Explanation of a node's `function` in terms of upstream/downstream levels, supply (aanvoer) or drain (afvoer) state:

    | function      | state determined by               | flow_rate @ supply-state | flow_rate @ drain-state | Nodes added                  |
    |---------------|-----------------------------------|--------------------------|-------------------------|------------------------------|
    | supply        | downstream level                  | capacity [m3/s]          | 0 [m3/s]                | DiscreteControl              |
    | drain         | upstream level                    | 0 [m3/s]                 | capacity [m3/s]         | DiscreteControl              |
    | flow control  | upstream & downstream level       | capacity [m3/s]          | capacity [m3/s]         | DiscreteControl              |
    | flushing      | upstream level & node flow_rate   | demand [m3/s]            | capacity [m3/s]         | DiscreteControl + FlowDemand |

    Parameters
    ----------
    model : Model
        Ribasim model
    node_functions_df : gpd.GeoDataFrame
        Table with columns `node_id`, `from_node_id`, `to_node_id`, `function` and `demand`
    level_difference_threshold : float, optional
        Level offset of discrete-control to trigger flow. Should be => model.solver.level_difference_threshold.
        Default is 0.02.
    us_target_level_offset_supply : float, optional
        Lowering upstream target levels in supply situation, by default -0.04.
    target_level_column : str, optional
        Column in Basin.Area table to read target_level, by default "meta_streefpeil"
    drain_capacity : float, optional
        Maximum drain capacity [m3/s] for drain nodes, by default 100
    add_supply_nodes: bool, optional
        Dirty flag to toggle adding supply nodes. Use this flag to identify flushing nodes between supply-nodes and drain nodes, but avoid adding the control itself
        This is usefull if you want to add a different type of supply-node later. Default is True
    flow_rate_aanvoer: float | dict[int, float], optional
        Explicit flow_rate for the `aanvoer` control state. A mapping can override this per node_id.
    max_flow_rate_aanvoer: float | dict[int, float], optional
        Explicit max_flow_rate for the `aanvoer` control state. A mapping can override this per node_id.
    flow_rate_afvoer: float | dict[int, float], optional
        Explicit flow_rate for the `afvoer` control state. A mapping can override this per node_id.
    max_flow_rate_afvoer: float | dict[int, float], optional
        Explicit max_flow_rate for the `afvoer` control state. A mapping can override this per node_id.
    supply_flow_rate: float | dict[int, float], optional
        Flow rate for the `aanvoer` control state of supply and flow-control nodes.
        A mapping can override this per node_id. By default, old behavior is preserved.
    drain_flow_rate: float | dict[int, float], optional
        Flow rate for the `afvoer` control state of drain and flow-control nodes.
        A mapping can override this per node_id. By default, old behavior is preserved.
    """
    # make sure add-api will not duplicate node-ids
    model.update_used_ids()
    assert level_difference_threshold >= model.solver.level_difference_threshold, "incompatible threshold"

    # add supply nodes
    supply_nodes_df = node_functions_df[node_functions_df["function"] == "supply"]
    if (not supply_nodes_df.empty) and add_supply_nodes:
        add_controllers_to_supply_nodes(
            model=model,
            us_target_level_offset_supply=us_target_level_offset_supply,
            supply_nodes_df=supply_nodes_df,
            flow_rate_aanvoer=flow_rate_aanvoer,
            max_flow_rate_aanvoer=max_flow_rate_aanvoer,
            supply_flow_rate=supply_flow_rate,
            level_threshold_range=level_threshold_range,
        )

    # add drain nodes
    drain_nodes_df = node_functions_df[node_functions_df["function"] == "drain"]
    if not drain_nodes_df.empty:
        add_controllers_to_drain_nodes(
            model=model,
            drain_nodes_df=drain_nodes_df,
            max_flow_capacity=drain_capacity,
            flow_rate_afvoer=flow_rate_afvoer,
            max_flow_rate_afvoer=max_flow_rate_afvoer,
            drain_flow_rate=drain_flow_rate,
            level_threshold_range=level_threshold_range,
        )

    # add flow control nodes
    flow_control_nodes_df = node_functions_df[node_functions_df["function"] == "flow_control"]
    if not flow_control_nodes_df.empty:
        add_controllers_to_flow_control_nodes(
            model=model,
            flow_control_nodes_df=flow_control_nodes_df,
            us_threshold_offset=level_difference_threshold,
            us_target_level_offset_supply=us_target_level_offset_supply,
            flow_rate_aanvoer=flow_rate_aanvoer,
            max_flow_rate_aanvoer=max_flow_rate_aanvoer,
            flow_rate_afvoer=flow_rate_afvoer,
            max_flow_rate_afvoer=max_flow_rate_afvoer,
            supply_flow_rate=supply_flow_rate,
            drain_flow_rate=drain_flow_rate,
            level_threshold_range=level_threshold_range,
        )

    # add flusing_nodes_df
    flushing_nodes_df = node_functions_df[node_functions_df["function"] == "flushing"]
    if not flushing_nodes_df.empty:
        add_controllers_and_demand_to_flushing_nodes(
            model=model,
            flushing_nodes_df=flushing_nodes_df,
            us_threshold_offset=level_difference_threshold,
            target_level_column=target_level_column,
        )


def add_controllers_to_supply_area(
    model: Model,
    polygon: Polygon | MultiPolygon,
    ignore_intersecting_links: list[int],
    drain_nodes: list[int],
    flushing_nodes: "FlushingNodes",
    supply_nodes: list[int],
    level_difference_threshold: float = 0.02,
    flow_control_nodes: list[int] | None = None,
    exclude_nodes: Collection[int] | None = None,
    control_node_types: Sequence[str] | None = None,
    is_supply_node_column: str = "meta_supply_node",
    target_level_column: str = "meta_streefpeil",
    add_supply_nodes: bool = True,
    us_target_level_offset_supply: float = -0.04,
    flow_rate_aanvoer: float | dict[int, float] | None = None,
    max_flow_rate_aanvoer: float | dict[int, float] | None = None,
    flow_rate_afvoer: float | dict[int, float] | None = None,
    max_flow_rate_afvoer: float | dict[int, float] | None = None,
    supply_flow_rate: float | dict[int, float] | None = None,
    drain_flow_rate: float | dict[int, float] | None = None,
    level_threshold_range: float = DEFAULT_LEVEL_THRESHOLD_RANGE,
) -> gpd.GeoDataFrame:
    """Add all controllers to supply area

    The resulting `function` column can have 4 values with Dutch explanations:
    - `drain`: uitlaat
    - `supply`: inlet
    - `flow_control`: doorlaat
    - `flushing`: doorspoeling (uitlaat waarbij een minimale afvoer wordt gerealiseerd)

    The demand columns of `flushing_demand_table` are only needed at nodes of type `flushing`.

    Explanation of a node's `function` in terms of upstream/downstream levels, supply (aanvoer) or drain (afvoer) state:
    | function      | state determined by               | flow_rate @ supply-state | flow_rate @ drain-state | Nodes added                  |
    |---------------|-----------------------------------|--------------------------|-------------------------|------------------------------|
    | supply        | downstream level                  | capacity [m3/s]          | 0 [m3/s]                | DiscreteControl              |
    | drain         | upstream level                    | 0 [m3/s]                 | capacity [m3/s]         | DiscreteControl              |
    | flow control  | upstream & downstream level       | capacity [m3/s]          | capacity [m3/s]         | DiscreteControl              |
    | flushing      | upstream level & node flow_rate   | demand [m3/s]            | capacity [m3/s]         | DiscreteControl + FlowDemand |

    Parameters
    ----------
    model : Model
        Ribasim Model
    polygon : Polygon | MultiPolygon
        Polygon of supply area
    ignore_intersecting_links : list[int]
        Optional list of links that can be ignored in producing outflow or inflow control nodes.
        Be cautious (!), only add id's to this list if you are sure it won't affect supply, by default []
    drain_nodes : list[int]
        List of node_ids that will be forced to drain
    flushing_nodes : FlushingNodes
        Flushing nodes with their demands, see `flushing_demand_table`. Those outside the supply area are left out.
    supply_nodes : list[int]
        List of node_ids that will be forced to supply
    flow_control_nodes: list[int], optional
        List of node_ids that will be forced to flow_control. By default None
    level_difference_threshold : float
        Level offset of discrete-control to trigger flow. Should be => model.solver.level_difference_threshold
    exclude_nodes : list[int], optional
        List of node_ids that are within the supply area, but will be ignored, by default None
    control_node_types : list[str], optional
        Node_types considered to be control nodes , by default ["Outlet", "Pump"]
    is_supply_node_column : str, optional
        Column in model.pump.node.df and model.outlet.node.df indicates if node is a supply-node, by default "meta_supply_node"
    target_level_column : str, optional
        Column in Basin.Area table to read target_level, by default "meta_streefpeil"
    add_supply_nodes: bool, optional
        Dirty flag to toggle adding supply nodes. Use this flag to identify flushing nodes between supply-nodes and drain nodes, but avoid adding the control itself
        This is usefull if you want to add a different type of supply-node later. Default is True
    us_target_level_offset_supply : float, optional
        Lowering upstream target levels in supply situation, by default -0.04.
    flow_rate_aanvoer: float | dict[int, float], optional
        Explicit flow_rate for the `aanvoer` control state. A mapping can override this per node_id.
    max_flow_rate_aanvoer: float | dict[int, float], optional
        Explicit max_flow_rate for the `aanvoer` control state. A mapping can override this per node_id.
    flow_rate_afvoer: float | dict[int, float], optional
        Explicit flow_rate for the `afvoer` control state. A mapping can override this per node_id.
    max_flow_rate_afvoer: float | dict[int, float], optional
        Explicit max_flow_rate for the `afvoer` control state. A mapping can override this per node_id.
    supply_flow_rate: float | dict[int, float], optional
        Flow rate for the `aanvoer` control state of supply and flow-control nodes.
        A mapping can override this per node_id. By default, old behavior is preserved.
    drain_flow_rate: float | dict[int, float], optional
        Flow rate for the `afvoer` control state of drain and flow-control nodes.
        A mapping can override this per node_id. By default, old behavior is preserved.

    Returns
    -------
    gpd.GeoDataFrame
        Table with columns `node_id`, `from_node_id`, `to_node_id`, `function` and `demand` for verification
    """
    if control_node_types is None:
        control_node_types = ["Pump", "Outlet"]
    flow_control_nodes = flow_control_nodes or []
    exclude_nodes = exclude_nodes or []

    solver_threshold = model.solver.level_difference_threshold
    assert level_difference_threshold == solver_threshold, "incompatible threshold"

    node_positions_df = get_control_nodes_position_from_supply_area(
        model=model,
        polygon=polygon,
        exclude_nodes=exclude_nodes,
        control_node_types=control_node_types,
        ignore_intersecting_links=ignore_intersecting_links,
    )

    # 2. determine node functions (drain, supply, flow_control and flushing)
    node_functions_df = add_control_functions_to_connector_nodes(
        model=model,
        node_positions=node_positions_df["position"],
        supply_nodes=supply_nodes,
        drain_nodes=drain_nodes,
        flushing_nodes=flushing_nodes,
        flow_control_nodes=flow_control_nodes,
        is_supply_node_column=is_supply_node_column,
    )

    # 3. add controllers to all nodes
    add_controllers_to_connector_nodes(
        model=model,
        node_functions_df=node_functions_df,
        level_difference_threshold=level_difference_threshold,
        us_target_level_offset_supply=us_target_level_offset_supply,
        target_level_column=target_level_column,
        add_supply_nodes=add_supply_nodes,
        flow_rate_aanvoer=flow_rate_aanvoer,
        max_flow_rate_aanvoer=max_flow_rate_aanvoer,
        flow_rate_afvoer=flow_rate_afvoer,
        max_flow_rate_afvoer=max_flow_rate_afvoer,
        supply_flow_rate=supply_flow_rate,
        drain_flow_rate=drain_flow_rate,
        level_threshold_range=level_threshold_range,
    )

    return node_functions_df


def add_controllers_to_supply_areas(
    model: Model,
    supply_areas_df: gpd.GeoDataFrame,
    ignore_intersecting_links: Mapping[str, list[int]],
    largest_part: bool = True,
    **kwargs,
) -> dict[str, gpd.GeoDataFrame]:
    """Add the controllers of supply areas (aanvoergebieden), one area after another.

    :param supply_areas_df: the supply areas, indexed by their name
    :param ignore_intersecting_links: per supply area, in the order in which they are added, the links crossing its
        boundary that can be ignored, see `add_controllers_to_supply_area`
    :param largest_part: take the largest part of a supply area of several parts, see `supply_area_polygon`
    :param kwargs: the other arguments of `add_controllers_to_supply_area`, the same for all supply areas
    :return: the node functions per supply area, see `add_controllers_to_supply_area`
    """
    missing = set(ignore_intersecting_links) - set(supply_areas_df.index)
    assert not missing, f"Supply areas not in the supply areas file: {sorted(missing)}"
    node_functions = {}
    for area_name, links in ignore_intersecting_links.items():
        print(f"Toevoegen {area_name}")
        node_functions[area_name] = add_controllers_to_supply_area(
            model=model,
            polygon=supply_area_polygon(supply_areas_df, area_name, largest_part=largest_part),
            ignore_intersecting_links=links,
            **kwargs,
        )
    return node_functions


# Outlets supply (aanvoer) at most this flow rate, and Outlets and Pumps that drain (afvoer) can pass at least this
AANVOER_MAX_FLOW_RATE = 10.0  # m3/s
AFVOER_MIN_MAX_FLOW_RATE = 10.0  # m3/s


def flow_demand_controlled_node_ids(model: Model) -> set[int]:
    """The nodes that a FlowDemand node controls."""
    node_types = model.node.df["node_type"]
    links = model.link.df
    return set(links.loc[links["from_node_id"].map(node_types).eq("FlowDemand"), "to_node_id"].dropna().astype(int))


def cap_supply_and_drain_flow_rates(
    model: Model,
    supply_nodes: Collection[int],
    drain_nodes: Collection[int],
    flow_control_nodes: Collection[int],
    max_flow_rate_aanvoer: Mapping[int, float],
    max_flow_rate_by_node_type: Mapping[str, Mapping[int, float]] | None = None,
    protected_node_ids: Collection[int] = (),
    known_node_ids: Collection[int] = (),
    keep_pumps: bool = True,
) -> None:
    """Cap the flow rates of the control states `aanvoer` (supply) and `afvoer` (drainage) of Outlets and Pumps.

    1. In supply, Outlets pass at most `AANVOER_MAX_FLOW_RATE` instead of their drainage capacity, and none where
       `max_flow_rate_aanvoer` is 0.
    2. The nodes that only supply, which are no drain or flow control nodes, get their flow rate of
       `max_flow_rate_by_node_type` in supply.
    3. The Outlets that drain get the capacity of the area they drain, see
       `ribasim_nl.design_capacities.set_drain_design_capacities`. The protected nodes, see 4, the Outlets of
       `known_node_ids` and the Pumps keep their capacity. Without `keep_pumps`, for a model where the Pumps have a
       placeholder, the Pumps that are not protected get their design capacity too, and keep it in 4.
    4. In drainage, Outlets and Pumps with a flow rate can pass at least `AFVOER_MIN_MAX_FLOW_RATE`, so that a low
       `max_flow_rate` does not block the drainage. This leaves alone the protected nodes: the `protected_node_ids`,
       the nodes that a FlowDemand controls, the nodes of `max_flow_rate_by_node_type` and the Pumps with the capacity
       of their pumping station in the GKW-HyDAMO package, see `ribasim_nl.lumping.gkw_hydamo`.
    5. The nodes that only supply are closed in drainage.

    :param supply_nodes: the supply nodes (inlaten)
    :param drain_nodes: the drain nodes (uitlaten)
    :param flow_control_nodes: the flow control nodes (doorlaten)
    :param max_flow_rate_aanvoer: the maximum flow rate in supply by Outlet node ID, of which only 0 is used here
    :param max_flow_rate_by_node_type: per node type, `Outlet` or `Pump`, the flow rates of nodes set by hand
    :param protected_node_ids: other nodes of which the maximum flow rate in drainage is kept
    :param known_node_ids: Outlets with a drainage capacity set by hand, which keep it in 3, but not in 4
    :param keep_pumps: whether the Pumps keep their capacity in 3
    """
    # design_capacities imports this module
    from ribasim_nl.design_capacities import set_drain_design_capacities

    max_flow_rate_by_node_type = max_flow_rate_by_node_type or {}
    tables = {"Outlet": model.outlet.static.df, "Pump": model.pump.static.df}
    assert set(max_flow_rate_by_node_type) <= set(tables), f"Unknown node types {set(max_flow_rate_by_node_type)}"
    static_dfs = {node_type: df for node_type, df in tables.items() if df is not None}
    supply_only = set(supply_nodes) - set(drain_nodes) - set(flow_control_nodes)
    columns = ["flow_rate", "max_flow_rate"]

    if (outlet_df := static_dfs.get("Outlet")) is not None:
        aanvoer = outlet_df["control_state"] == "aanvoer"
        outlet_df.loc[aanvoer, columns] = outlet_df.loc[aanvoer, columns].clip(upper=AANVOER_MAX_FLOW_RATE)
        closed = {node_id for node_id, max_flow_rate in max_flow_rate_aanvoer.items() if max_flow_rate == 0}
        outlet_df.loc[aanvoer & outlet_df["node_id"].isin(closed), columns] = 0.0

    for node_type, max_flow_rate_by_node_id in max_flow_rate_by_node_type.items():
        if (static_df := static_dfs.get(node_type)) is None:
            continue
        max_flow_rate = static_df["node_id"].map(max_flow_rate_by_node_id)
        mask = static_df["control_state"].eq("aanvoer") & static_df["node_id"].isin(supply_only) & max_flow_rate.notna()
        static_df.loc[mask, "flow_rate"] = max_flow_rate[mask]
        static_df.loc[mask, "max_flow_rate"] = max_flow_rate[mask]

    protected = set(protected_node_ids) | flow_demand_controlled_node_ids(model)
    for max_flow_rate_by_node_id in max_flow_rate_by_node_type.values():
        protected.update(max_flow_rate_by_node_id)
    pump_node_df = model.pump.node.df
    if pump_node_df is not None and not pump_node_df.empty:
        assert FLOW_RATE_COLUMN in pump_node_df, f"The Pumps have no {FLOW_RATE_COLUMN}, see 03_parameterize_model.py"
        protected.update(pump_node_df.index[pump_node_df[FLOW_RATE_COLUMN].notna()])
    set_drain_design_capacities(
        model, known_node_ids=protected | set(known_node_ids), supply_node_ids=supply_only, keep_pumps=keep_pumps
    )
    if not keep_pumps and (pump_df := static_dfs.get("Pump")) is not None:
        protected.update(pump_df["node_id"])

    for static_df in static_dfs.values():
        mask = (
            static_df["control_state"].eq("afvoer")
            & static_df["flow_rate"].fillna(0).gt(0)
            & ~static_df["node_id"].isin(protected)
        )
        static_df.loc[mask, "max_flow_rate"] = (
            static_df.loc[mask, "max_flow_rate"].fillna(AFVOER_MIN_MAX_FLOW_RATE).clip(lower=AFVOER_MIN_MAX_FLOW_RATE)
        )

    for static_df in static_dfs.values():
        mask = static_df["control_state"].eq("afvoer") & static_df["node_id"].isin(supply_only)
        static_df.loc[mask, columns] = 0.0


def set_static_values(
    model: Model, static_df: pd.DataFrame | None, node_values: Mapping[int, float | str], column: str
) -> None:
    """Set a column of a static table for nodes, in all their control states.

    Levels set this way are protected from the coupling, see `mark_level_update_protected`.
    """
    assert static_df is not None
    for node_id, value in node_values.items():
        mask = static_df["node_id"] == node_id
        static_df.loc[mask, column] = value
        if column in ("min_upstream_level", "max_downstream_level"):
            mark_level_update_protected(static_df, mask, model=model)


def set_max_flow_rate(static_df: pd.DataFrame | None, max_flow_rate_by_node_id: Mapping[int, float]) -> None:
    """Set the flow_rate and max_flow_rate of nodes in all their control states."""
    assert static_df is not None
    max_flow_rate = static_df["node_id"].map(max_flow_rate_by_node_id)
    mask = max_flow_rate.notna()
    static_df.loc[mask, "max_flow_rate"] = max_flow_rate[mask]
    static_df.loc[mask, "flow_rate"] = max_flow_rate[mask]


def combine_control_node_roles(
    manual_supply_nodes: Iterable[int],
    manual_drain_nodes: Iterable[int],
    manual_flow_control_nodes: Iterable[int],
    source_supply_nodes: Iterable[int] = (),
    source_drain_nodes: Iterable[int] = (),
    label: str = "bron",
) -> tuple[list[int], list[int], list[int]]:
    """Combine the roles of Outlets and Pumps given by hand with those of a source, such as a file of inlets.

    A node has one role. Those given by hand come first: flow control, then supply, then drain. The source fills in the
    nodes without a role given by hand: supply, then drain. The nodes of the source that have another role by hand are
    printed.

    :param label: the name of the source, for the print
    :return: the supply, drain and flow control nodes
    """
    flow_control_nodes = list(dict.fromkeys(manual_flow_control_nodes))
    supply_nodes = list(dict.fromkeys(i for i in manual_supply_nodes if i not in flow_control_nodes))
    drain_nodes = list(dict.fromkeys(i for i in manual_drain_nodes if i not in flow_control_nodes + supply_nodes))
    manual = set(flow_control_nodes + supply_nodes + drain_nodes)

    source_supply_nodes = list(dict.fromkeys(source_supply_nodes))
    source_drain_nodes = list(dict.fromkeys(source_drain_nodes))
    for role, role_nodes in (("supply", source_supply_nodes), ("drain", source_drain_nodes)):
        overruled = {
            other: sorted(set(role_nodes) & set(other_nodes))
            for other, other_nodes in (
                ("flow_control", flow_control_nodes),
                ("supply", supply_nodes),
                ("drain", drain_nodes),
            )
            if other != role
        }
        print(f"{label} {role} overruled door handmatig: {overruled}")

    source_supply_nodes = [i for i in source_supply_nodes if i not in manual]
    source_drain_nodes = [i for i in source_drain_nodes if i not in manual and i not in source_supply_nodes]
    return supply_nodes + source_supply_nodes, drain_nodes + source_drain_nodes, flow_control_nodes


def add_discharge_supply_nodes(
    model: Model,
    discharge_supply_nodes: Mapping[int, Mapping[str, float]],
    pump_node_ids: Collection[int] = (),
    us_target_level_offset_supply: float = -0.04,
    new_nodes_offset: float = 10,
    demand_node_angle: int = 45,
    demand_name_prefix: str = "inlaat",
) -> None:
    """Make nodes supply a demand with a FlowDemand, for summer and winter.

    The nodes become Outlets, or Pumps if in `pump_node_ids`, with a `min_upstream_level` at the target level of their
    upstream Basin plus `us_target_level_offset_supply`, and get a cyclic FlowDemand of priority 1.

    :param discharge_supply_nodes: the demand [m3/s] by node ID, as a mapping with the keys `summer` and `winter`
    :param pump_node_ids: the nodes that stay Pumps
    """
    node_table_df = get_node_table_with_from_to_node_ids(model, node_ids=list(discharge_supply_nodes.keys()))
    node_types = model.node.df["node_type"]

    for node_id, demand in discharge_supply_nodes.items():
        demand_summer = demand["summer"]
        demand_winter = demand["winter"]
        print(f"Adding supply_node {node_id}: summer={demand_summer} | winter={demand_winter}")
        demand_str = str(demand_summer) if demand_summer == demand_winter else f"{demand_summer}/{demand_winter}"

        us_target_level = _target_level(
            model=model,
            node_id=cast(int, node_table_df.at[node_id, "from_node_id"]),
            target_level_column="meta_streefpeil",
            node_types=node_types,
            allow_missing=False,
        )
        assert us_target_level is not None
        node_type, table = ("Pump", pump.Static) if node_id in pump_node_ids else ("Outlet", outlet.Static)
        static = table(
            min_upstream_level=[us_target_level + us_target_level_offset_supply],
            flow_rate=[0],
            min_flow_rate=[float("nan")],
            max_flow_rate=[float("nan")],
        )
        _replace_static(model, node_id, node_type, static)

        demand_tables = [
            flow_demand.Time(
                time=SEASONAL_DEMAND_TIME,
                demand=[float(demand_summer), float(demand_winter), float(demand_summer)],
                demand_priority=[1, 1, 1],
            )
        ]
        node = model.get_node(node_id=node_id)
        demand_node = model.flow_demand.add(
            _offset_new_node(
                node=node,
                offset=new_nodes_offset,
                angle=demand_node_angle,
                name=f"{demand_name_prefix} {demand_str} [m3/s]",
                cyclic_time=True,
            ),
            tables=demand_tables,
        )
        model.link.add(demand_node, node)
    _set_function(model, discharge_supply_nodes.keys(), "supply")


def add_controllers_to_uncontrolled_connector_nodes(
    model: "Model",
    us_threshold_offset: float = 0.02,
    exclude_nodes: Collection[int] | None = None,
    supply_nodes: list[int] | None = None,
    drain_nodes: list[int] | None = None,
    flow_control_nodes: list[int] | None = None,
    flushing_nodes: "FlushingNodes | None" = None,
    control_node_types: Sequence[str] | None = None,
    us_target_level_offset_supply: float = -0.04,
    level_difference_threshold: float = 0.02,
    flow_rate_aanvoer: float | dict[int, float] | None = None,
    max_flow_rate_aanvoer: float | dict[int, float] | None = None,
    flow_rate_afvoer: float | dict[int, float] | None = None,
    max_flow_rate_afvoer: float | dict[int, float] | None = None,
    supply_flow_rate: float | dict[int, float] | None = None,
    drain_flow_rate: float | dict[int, float] | None = None,
    level_threshold_range: float = DEFAULT_LEVEL_THRESHOLD_RANGE,
) -> None:
    """
    Voeg controllers toe aan ALLE connector nodes (Pump/Outlet) die nog géén control-link hebben.

    Regels (simpel en voorspelbaar):
    1) Alleen nodes zonder bestaande control-link én niet in exclude_nodes worden meegenomen.
    2) Functie-toewijzing met prioriteit:
       - flow_control_nodes  (hoogste prioriteit)
       - drain_nodes
       - supply_nodes + meta_supply_node (laagste prioriteit)
       - alles wat overblijft -> drain
    3) Nodes die al controlled zijn worden genegeerd (dus geen dubbele control-innneighbors).

    Parameters
    ----------
    model : Model
    us_threshold_offset : float
        Offset voor flow-control discrete control (moet matchen met solver threshold), by default 0.02.
    exclude_nodes : list[int]
        Connector-nodes die je niet wilt aansturen.
    supply_nodes : list[int]
        Nodes die je expliciet als supply wilt (alleen als nog uncontrolled).
    drain_nodes : list[int]
        Nodes die je expliciet als drain wilt (alleen als nog uncontrolled).
    flow_control_nodes : list[int]
        Nodes die je expliciet als flow_control wilt (alleen als nog uncontrolled).
    flushing_nodes : FlushingNodes
        Flushing nodes with their demands, see `flushing_demand_table` (only if still uncontrolled)
    control_node_types : list[Literal["Pump","Outlet"]]
        Welke connector node types meegenomen worden.
    us_target_level_offset_supply : float
        Offset voor supply controls.
    level_difference_threshold : float
        Offset for flushing discrete control (must match model.solver.level_difference_threshold), by default 0.02.
    flow_rate_aanvoer : float | dict[int, float]
        Explicit flow_rate for the `aanvoer` control state.
    max_flow_rate_aanvoer : float | dict[int, float]
        Explicit max_flow_rate for the `aanvoer` control state.
    flow_rate_afvoer : float | dict[int, float]
        Explicit flow_rate for the `afvoer` control state.
    max_flow_rate_afvoer : float | dict[int, float]
        Explicit max_flow_rate for the `afvoer` control state.
    supply_flow_rate : float | dict[int, float]
        Flow rate for the `aanvoer` control state of supply and flow-control nodes.
        A mapping can override this per node_id. By default, old behavior is preserved.
    drain_flow_rate : float | dict[int, float]
        Flow rate for the `afvoer` control state of drain and flow-control nodes.
        A mapping can override this per node_id. By default, old behavior is preserved.
    """
    # make sure add-api will not duplicate node-ids
    model.update_used_ids()

    # --- defaults veilig maken (nooit [] als default-arg) ---
    exclude_nodes = exclude_nodes or []
    supply_nodes = supply_nodes or []
    drain_nodes = drain_nodes or []
    flushing_df = flushing_demand_table(model, flushing_nodes or {})
    flow_control_nodes = flow_control_nodes or []
    control_node_types = control_node_types or ["Pump", "Outlet"]

    solver_threshold = model.solver.level_difference_threshold
    assert us_threshold_offset == solver_threshold, "incompatible threshold"
    assert level_difference_threshold == solver_threshold, "incompatible threshold"

    # --- 1) bepaal welke connector nodes al controlled zijn ---
    control_links = _read_link_table(model=model, link_type="control")
    controlled = set(control_links.to_node_id.to_list())

    # --- 2) haal connector nodes + from/to ---
    node_df = get_node_table_with_from_to_node_ids(model=model)
    connector_df = node_df[node_df.node_type.isin(control_node_types)].copy()

    # zorg dat meta_supply_node bestaat
    if "meta_supply_node" not in connector_df.columns:
        connector_df["meta_supply_node"] = False
    connector_df["meta_supply_node"] = connector_df["meta_supply_node"].fillna(False).astype(bool)

    # --- 3) bepaal welke nodes we überhaupt mogen aanpassen ---
    eligible = set(connector_df.index) - controlled - set(exclude_nodes)
    if not eligible:
        return  # niets te doen

    # --- 4) clip handmatige lijsten naar eligible (zo voorkom je dubbele control) ---
    flushing_set = set(flushing_df.index) & eligible
    flow_control_set = set(flow_control_nodes) & eligible
    drain_set = set(drain_nodes) & eligible
    supply_set_manual = set(supply_nodes) & eligible

    # automatische supply op basis van meta_supply_node (maar alleen eligible)
    supply_set_auto = set(connector_df.index[connector_df.meta_supply_node]) & eligible

    # --- 5) prioriteiten afdwingen: flushing_set > flow > drain > supply ---
    # (dus: als iets in flusing_set zit, haal het uit flow/drain/supply. Als iets in flow zit, haal het uit drain/supply; als iets in drain zit, haal uit supply)
    flow_control_set -= flushing_set
    drain_set -= flushing_set | flow_control_set
    supply_set_manual -= flushing_set | flow_control_set | drain_set
    supply_set_auto -= flushing_set | flow_control_set | drain_set

    supply_set = supply_set_manual | supply_set_auto

    # --- 6) alles wat overblijft -> drain, behalve het omgekeerde van een drain node: dat is supply ---
    used = flushing_set | flow_control_set | drain_set | supply_set
    remaining = eligible - used
    supply_set = supply_set | _reversed_node_ids(connector_df, remaining, drain_set)
    drain_set = drain_set | (remaining - supply_set)

    # --- 7) uitvoer: controllers toevoegen ---
    # Flushing
    if flushing_set:
        flushing_nodes_df = connector_df.loc[sorted(flushing_set)].join(flushing_df)
        add_controllers_and_demand_to_flushing_nodes(
            model=model,
            flushing_nodes_df=flushing_nodes_df,
            us_threshold_offset=level_difference_threshold,
        )

    # Supply
    if supply_set:
        supply_df = connector_df.loc[sorted(supply_set)]
        add_controllers_to_supply_nodes(
            model=model,
            us_target_level_offset_supply=us_target_level_offset_supply,
            supply_nodes_df=supply_df,
            flow_rate_aanvoer=flow_rate_aanvoer,
            max_flow_rate_aanvoer=max_flow_rate_aanvoer,
            supply_flow_rate=supply_flow_rate,
            level_threshold_range=level_threshold_range,
        )

    # Flow control
    if flow_control_set:
        flow_df = connector_df.loc[sorted(flow_control_set)]
        add_controllers_to_flow_control_nodes(
            model=model,
            flow_control_nodes_df=flow_df,
            us_threshold_offset=us_threshold_offset,
            us_target_level_offset_supply=us_target_level_offset_supply,
            flow_rate_aanvoer=flow_rate_aanvoer,
            max_flow_rate_aanvoer=max_flow_rate_aanvoer,
            flow_rate_afvoer=flow_rate_afvoer,
            max_flow_rate_afvoer=max_flow_rate_afvoer,
            supply_flow_rate=supply_flow_rate,
            drain_flow_rate=drain_flow_rate,
            level_threshold_range=level_threshold_range,
        )

    # Drain
    if drain_set:
        drain_df = connector_df.loc[sorted(drain_set)]
        add_controllers_to_drain_nodes(
            model=model,
            drain_nodes_df=drain_df,
            flow_rate_afvoer=flow_rate_afvoer,
            max_flow_rate_afvoer=max_flow_rate_afvoer,
            drain_flow_rate=drain_flow_rate,
            level_threshold_range=level_threshold_range,
        )


def add_function_to_peilbeheerst_node_table(model, from_to_node_table):
    """Assign `function` to connector nodes using `meta_categorie`.

    Merges outlet/pump meta flags into `from_to_node_table`, then assigns a single
    `function` label per node based on category lists:
    - `supply` (inlaat/aanvoer)
    - `flow_control` (doorlaat)
    - `drain` (uitlaat/afvoer)

    The nodes with the node column `meta_supply_node` supply, whatever their category, as in the gravity controlled
    models, see `add_control_functions_to_connector_nodes`.

    Flushing is not handled here.

    Parameters
    ----------
    model : Model
        Ribasim model containing outlet and pump static tables.
    from_to_node_table : gpd.GeoDataFrame
        Connector-node table indexed by `node_id`, including `from_node_id`/`to_node_id`
        (e.g. from `get_node_table_with_from_to_node_ids`).

    Returns
    -------
    gpd.GeoDataFrame
        Same table with `function` set and helper meta columns removed.
    """
    # select connector nodes including their categories
    outlet_nodes = model.outlet.static.df[["node_id", "meta_categorie"]].copy()
    pump_nodes = model.pump.static.df[["node_id", "meta_categorie"]].copy()

    # merge the functions to the from_to_node_table for both outlets and pumps
    outlet_pumps = pd.concat([outlet_nodes, pump_nodes])
    from_to_node_table = from_to_node_table.drop(columns=["meta_categorie"], errors="ignore")
    from_to_node_table = from_to_node_table.merge(
        outlet_pumps,
        left_index=True,
        right_on="node_id",
        how="left",
    ).set_index("node_id")

    # select all supply categories from identify_node_metacatgory
    supply_categories = [
        "Inlaat boezem, stuw",
        "Inlaat boezem, aanvoer gemaal",
        "Uitlaat boezem, aanvoer gemaal",
        "Aanvoer gemaal peilgebied peilgebied",
        "Uitlaat buitenwater peilgebied, aanvoer gemaal",
        "Inlaat buitenwater peilgebied, stuw",
        "Uitlaat buitenwater boezem, aanvoer gemaal",
        "Inlaat buitenwater boezem, stuw",
        "Inlaat buitenwater boezem, aanvoer gemaal",
        "Boezem boezem, aanvoer gemaal",
        "Inlaat buitenwater peilgebied, aanvoer gemaal",
        # strictly not supply, but treat them as supply to prevent a LB fully discharging on a peilgebied. Will be fixed when coupling.
        "Uitlaat buitenwater peilgebied, stuw",
        "Inlaat buitenwater peilgebied, afvoer gemaal",
        "Inlaat buitenwater boezem, afvoer gemaal",
    ]

    # select all doorlaat (flow_control) categories from identify_node_metacatgory
    doorlaat_categories = [
        "Boezem boezem, stuw",
        "Inlaat uitlaat peilgebied peilgebied, stuw",
        "Uitlaat buitenwater peilgebied, aanvoer afvoer gemaal",
        "Inlaat buitenwater peilgebied, aanvoer afvoer gemaal",
        "Inlaat buitenwater boezem, aanvoer afvoer gemaal",
        "Boezem boezem, aanvoer afvoer gemaal",
        "Regulier gemaal",
    ]

    # select all drain categories from identify_node_metacatgory
    drain_categories = [
        "Inlaat boezem, afvoer gemaal",
        "Uitlaat boezem, stuw",
        "Uitlaat boezem, afvoer gemaal",
        "Uitlaat peilgebied peilgebied, stuw",
        "Afvoer gemaal peilgebied peilgebied",
        "Afvoer aanvoer gemaal peilgebied peilgebied",
        "Uitlaat buitenwater peilgebied, afvoer gemaal",
        "Uitlaat buitenwater boezem, stuw",
        "Uitlaat buitenwater boezem, afvoer gemaal",
        "Boezem boezem, afvoer gemaal",
    ]

    # if meta_categorie is in supply_categories, set function to supply (overwriting previous function if needed)
    # from_to_node_table.loc[from_to_node_table["meta_categorie"].str.contains("Inlaat", na=False), "function"] = "supply"
    from_to_node_table.loc[from_to_node_table["meta_categorie"].isin(supply_categories), "function"] = "supply"
    from_to_node_table.loc[from_to_node_table["meta_categorie"].isin(doorlaat_categories), "function"] = "flow_control"
    from_to_node_table.loc[from_to_node_table["meta_categorie"].isin(drain_categories), "function"] = "drain"

    if "meta_supply_node" in from_to_node_table.columns:
        supply_nodes = from_to_node_table["meta_supply_node"].map(truthy).astype(bool)
        changed = from_to_node_table.loc[supply_nodes & from_to_node_table["function"].ne("supply"), "function"]
        if not changed.empty:
            print(f"Supply nodes of meta_supply_node, by the function of their category: {changed.to_dict()}")
        from_to_node_table.loc[supply_nodes, "function"] = "supply"

    # raise ValueError if there are still any nodes with function missing (NaN)
    if from_to_node_table["function"].isna().any():
        missing = from_to_node_table[from_to_node_table["function"].isna()]
        raise ValueError(
            f"Some nodes are missing a function after merging meta_categorie. Please check the following nodes and their meta_categorie:\n{missing[['from_node_id', 'to_node_id', 'meta_categorie']]}"
        )

    return from_to_node_table


def set_node_functions(
    from_to_table: gpd.GeoDataFrame,
    *,
    to_supply: tuple[int, ...] = (),
    to_flow_control: tuple[int, ...] = (),
    to_drain: tuple[int, ...] = (),
) -> gpd.GeoDataFrame:
    """Set pump/outlet function by node-ID.

    :param from_to_table: table with from-to node data
    :param to_supply: node-IDs to be set as 'supply', defaults to ()
    :param to_flow_control: node-IDs to be set as 'flow_control', defaults to ()
    :param to_drain: node-IDs to be set as 'drain', defaults to ()

    :type from_to_table: geopandas.GeoDataFrame
    :type to_supply: tuple[int, ...], optional
    :type to_flow_control: tuple[int, ...], optional
    :type to_drain: tuple[int, ...], optional

    :return: updated table with from-to node data
    :rtype: geopandas.GeoDataFrame
    """
    # no duplicate node-IDs
    __duplicates: bool = False
    if set(to_supply) & set(to_flow_control):
        LOG.critical(
            f"Node-IDs occurring in both `to_supply` and `to_flow_control`: {set(to_supply) & set(to_flow_control)}"
        )
        __duplicates = True
    if set(to_supply) & set(to_drain):
        LOG.critical(f"Node-IDs occurring in both `to_supply` and `to_drain`: {set(to_supply) & set(to_drain)}")
        __duplicates = True
    if set(to_flow_control) & set(to_drain):
        LOG.critical(
            f"Node-IDs occurring in both `to_flow_control` and `to_drain`: {set(to_flow_control) & set(to_drain)}"
        )
        __duplicates = True
    if __duplicates:
        msg = "Node-IDs assigned to different controls; see log-statements."
        raise ValueError(msg)

    # modification flag
    __modified: bool = False

    # set 'supply'-function
    if to_supply:
        from_to_table.loc[from_to_table.index.isin(to_supply), "function"] = "supply"
        __modified = True

    # set 'flow_control'-function
    if to_flow_control:
        from_to_table.loc[from_to_table.index.isin(to_flow_control), "function"] = "flow_control"
        __modified = True

    # set 'drain'-function
    if to_drain:
        from_to_table.loc[from_to_table.index.isin(to_drain), "function"] = "drain"
        __modified = True

    # no modifications
    if not __modified:
        LOG.debug(f"From-to-table not modified: {to_supply=}, {to_flow_control=}, {to_drain=}")

    # return modified from-to table
    return from_to_table


def remove_duplicate_controls(ribasim_model: ribasim_nl.Model) -> ribasim_nl.Model:
    """Remove duplicate control nodes.

    Duplicate control nodes may arise causing the model to err. Duplicate control nodes are DiscreteControl-nodes that
    'control' the same Outlet- or Pump-node.

    :param ribasim_model: Ribasim model
    :type ribasim_model: ribasim_nl.Model

    :return: Ribasim model
    :rtype: ribasim_nl.Model
    """
    # get duplicate control nodes
    df_link = _read_link_table(ribasim_model, link_type="control").assign(
        count=lambda df: df.groupby("to_node_id").cumcount()
    )
    duplicates = df_link[df_link["count"] > 0]

    # remove duplicate control nodes
    if not duplicates.empty:
        LOG.warning(f"Duplicate control nodes found ({len(duplicates)})")
        for control_node_id in duplicates["from_node_id"].values:
            ribasim_model.remove_node(control_node_id, remove_links=True)

    # return update Ribasim model
    return ribasim_model


def _remove_discrete_control(model: Model, node_id: int) -> dict[str, int | None]:
    """Remove the DiscreteControl of `node_id`, which should only control this node.

    :return: the IDs of its node, control link and listen link, and the node that listen link comes from, to reuse
        for the control that replaces it, so the IDs of other nodes and links, which are referred to in issues and
        model viewer links, do not change. They are None without a single DiscreteControl.
    """
    link_df = model.link.df
    control_links = link_df[(link_df.link_type == "control") & (link_df.to_node_id == node_id)]
    control_ids = control_links["from_node_id"]
    reuse: dict[str, int | None] = {"node_id": None, "link_id": None, "listen_link_id": None, "listen_node_id": None}
    if len(control_ids) == 1:
        listen_links = link_df[(link_df.link_type == "listen") & (link_df.to_node_id == control_ids.iloc[0])]
        single = len(listen_links) == 1
        reuse = {
            "node_id": int(control_ids.iloc[0]),
            "link_id": int(control_links.index[0]),
            "listen_link_id": int(listen_links.index[0]) if single else None,
            "listen_node_id": int(listen_links["from_node_id"].iloc[0]) if single else None,
        }
    for control_id in control_ids:
        control_type = model.get_node_type(control_id)
        if control_type != "DiscreteControl":
            raise ValueError(f"Node {node_id} is controlled by {control_type} {control_id}, expected DiscreteControl")
        n_controlled = ((link_df.link_type == "control") & (link_df.from_node_id == control_id)).sum()
        if n_controlled != 1:
            raise ValueError(f"DiscreteControl {control_id} controls {n_controlled} nodes, expected only {node_id}")
        model.remove_node(control_id, remove_links=True)
    return reuse


def _replace_static_rows(
    model: Model,
    node_id: int,
    target_type: Literal["Outlet", "Pump"],
    static: outlet.Static | pump.Static,
) -> None:
    """Replace the static rows of Outlet or Pump `node_id` by `static`, keeping the metadata of its first row.

    The node becomes a `target_type`, and its levels are protected from coupling-level updates.
    """
    static_df = model.get_component(model.get_node_type(node_id)).static.df
    assert static_df is not None
    if not static_df.node_id.eq(node_id).any():
        raise ValueError(f"Node {node_id} has no static rows")
    _replace_static(model, node_id, target_type, static)
    static_df = model.get_component(target_type).static.df
    assert static_df is not None
    mask = static_df.node_id == node_id
    assert static.df is not None
    assert mask.sum() == len(static.df), f"Expected {len(static.df)} static rows for node {node_id}"
    mark_level_update_protected(static_df, mask)
    for end in ("from", "to"):
        column = f"meta_{end}_node_type"
        if column in model.link.df.columns:
            model.link.df.loc[model.link.df[f"{end}_node_id"] == node_id, column] = target_type


def _add_replacing_control_node(
    model: Model,
    node_id: int,
    data: list,
    ctrl_type: Literal["DiscreteControl", "ContinuousControl"],
    reuse: dict[str, int | None],
    name: str | None,
) -> int:
    """Add a control node to `node_id` with the IDs `reuse` of the control it replaces, see `_remove_discrete_control`."""
    control_id = model.next_node_id if reuse["node_id"] is None else reuse["node_id"]
    model.add_control_node(
        to_node_id=node_id,
        data=data,
        ctrl_type=ctrl_type,
        node_offset=20,
        node_properties={} if name is None else {"name": name},
        node_id=control_id,
        link_id=reuse["link_id"],
    )
    # The listen links are added with the control link, with new IDs. The one from the node that the replaced control
    # listened to keeps its ID, or else the only one.
    if reuse["listen_link_id"] is not None:
        link_df = model.link.df
        listen_links = link_df[(link_df.link_type == "listen") & (link_df.to_node_id == control_id)]
        same_node = listen_links[listen_links.from_node_id == reuse["listen_node_id"]]
        (listen_link_id,) = (same_node if len(same_node) == 1 else listen_links).index
        if listen_link_id != reuse["listen_link_id"]:
            model.set_link_id(listen_link_id, reuse["listen_link_id"])
    return control_id


def _validate_level_control_nodes(model: Model, node_id: int, listen_node_id: int) -> str:
    """Check that `node_id` is an Outlet or Pump and `listen_node_id` a Basin, and return the type of `node_id`."""
    current_type = model.get_node_type(node_id)
    if current_type not in ("Outlet", "Pump"):
        raise ValueError(f"Node {node_id} is a {current_type}, expected an Outlet or Pump")
    if model.get_node_type(listen_node_id) != "Basin":
        raise ValueError(f"Listen node {listen_node_id} of node {node_id} is not a Basin")
    return current_type


def set_continuous_level_control(
    model: Model,
    node_id: int,
    listen_node_id: int,
    level: Sequence[float],
    flow_rate: Sequence[float],
    *,
    node_type: Literal["Outlet", "Pump"] | None = None,
    min_upstream_level: float = -math.inf,
    max_downstream_level: float = math.inf,
    name: str | None = None,
) -> int:
    """Set the flow rate of an Outlet or Pump from the level of a Basin, replacing its DiscreteControl.

    The flow rate follows a ContinuousControl function through the (level, flow_rate) points, and is limited to
    [0, max(flow_rate)] by the static table, so beyond the outer points the curve does not exceed these bounds.
    The node keeps a single static row with the metadata of its first static row, and its levels are protected from
    coupling-level updates.

    :param model: model to update in place
    :param node_id: Outlet or Pump to control
    :param listen_node_id: Basin whose level sets the flow rate
    :param level: levels [m+NAP] of the function points
    :param flow_rate: flow rates [m3/s] at these levels
    :param node_type: convert the node to this type, by default keep its type
    :param min_upstream_level: min_upstream_level of the node
    :param max_downstream_level: max_downstream_level of the node
    :param name: name of the ContinuousControl node
    :return: node ID of the ContinuousControl node
    """
    current_type = _validate_level_control_nodes(model, node_id, listen_node_id)
    points = pd.DataFrame({"level": level, "flow_rate": flow_rate}, dtype=float).sort_values("level")
    if len(points) < 2 or not points["level"].is_unique:
        raise ValueError(f"Expected at least 2 distinct levels for node {node_id}, got {list(level)}")
    if not (points.map(math.isfinite).all(axis=None) and points["flow_rate"].ge(0).all()):
        raise ValueError(f"Expected finite, non-negative flow rates for node {node_id}, got {list(flow_rate)}")
    max_flow_rate = float(points["flow_rate"].max())

    reuse = _remove_discrete_control(model, node_id)
    target_type = node_type or cast(Literal["Outlet", "Pump"], current_type)
    static = (outlet if target_type == "Outlet" else pump).Static(
        flow_rate=[max_flow_rate],
        min_flow_rate=[0.0],
        max_flow_rate=[max_flow_rate],
        min_upstream_level=[min_upstream_level],
        max_downstream_level=[max_downstream_level],
    )
    _replace_static_rows(model, node_id, target_type, static)
    data = [
        continuous_control.Variable(listen_node_id=[listen_node_id], variable=["level"]),
        continuous_control.Function(
            input=points["level"].to_list(),
            output=points["flow_rate"].to_list(),
            controlled_variable=["flow_rate"] * len(points),
        ),
    ]
    return _add_replacing_control_node(model, node_id, data, "ContinuousControl", reuse, name)


# Default hysteresis of `set_discrete_level_control`: a step switches off this far below the level it switches on at
DEFAULT_LEVEL_STEP_HYSTERESIS = 0.0025  # m


def set_discrete_level_control(
    model: Model,
    node_id: int,
    listen_node_id: int,
    level: Sequence[float],
    flow_rate: Sequence[float],
    *,
    hysteresis: float | Sequence[float] = DEFAULT_LEVEL_STEP_HYSTERESIS,
    min_upstream_level: float = -math.inf,
    max_downstream_level: float = math.inf,
    name: str | None = None,
) -> int:
    """Set the flow rate of an Outlet or Pump in steps from the level of a Basin, replacing its DiscreteControl.

    Above the i-th of the ascending `level`, the node switches to `flow_rate[i + 1]`, and below `level[0]` it has
    `flow_rate[0]`. Each step switches off again at `hysteresis` below its level. The control states are named
    `stap 0` to `stap n`, rather than aanvoer and afvoer, so the coupling-level synchronisation leaves them alone,
    and the levels and thresholds are protected from coupling-level updates. The static rows keep the metadata of the
    first static row, and have a `max_flow_rate` of max(flow_rate), which a FlowDemand on the node needs to exceed
    the flow rate of a step.

    :param model: model to update in place
    :param node_id: Outlet or Pump to control
    :param listen_node_id: Basin whose level sets the flow rate
    :param level: ascending levels [m+NAP] at which the steps switch on
    :param flow_rate: flow rates [m3/s] below the first level and above each level, one more than `level`
    :param hysteresis: how far below its level each step switches off [m], for all steps or per step
    :param min_upstream_level: min_upstream_level of the node
    :param max_downstream_level: max_downstream_level of the node
    :param name: name of the DiscreteControl node
    :return: node ID of the DiscreteControl node
    """
    current_type = _validate_level_control_nodes(model, node_id, listen_node_id)
    threshold_high = pd.Series(level, dtype=float)
    hysteresis_series = pd.Series(
        [hysteresis] * len(threshold_high) if isinstance(hysteresis, float | int) else hysteresis, dtype=float
    )
    flow_rates = pd.Series(flow_rate, dtype=float)
    if threshold_high.empty or len(flow_rates) != len(threshold_high) + 1:
        raise ValueError(f"Expected one more flow rate than levels for node {node_id}, got {list(flow_rate)}")
    if len(hysteresis_series) != len(threshold_high) or not hysteresis_series.gt(0).all():
        raise ValueError(f"Expected a positive hysteresis per level for node {node_id}, got {hysteresis}")
    threshold_low = threshold_high - hysteresis_series
    # A step can only be on while the steps below it are, so each step switches off above where the one below
    # switches on, and the truth states are a run of T followed by F.
    if not (
        threshold_high.map(math.isfinite).all()
        and (threshold_low.iloc[1:].to_numpy() >= threshold_high.iloc[:-1].to_numpy()).all()
    ):
        raise ValueError(
            f"Expected finite levels for node {node_id} that ascend by more than their hysteresis, got {list(level)}"
        )
    if not (flow_rates.map(math.isfinite).all() and flow_rates.ge(0).all()):
        raise ValueError(f"Expected finite, non-negative flow rates for node {node_id}, got {list(flow_rate)}")
    max_flow_rate = float(flow_rates.max())
    n_steps = len(flow_rates)
    control_states = [f"stap {i}" for i in range(n_steps)]

    reuse = _remove_discrete_control(model, node_id)
    target_type = cast(Literal["Outlet", "Pump"], current_type)
    static = (outlet if target_type == "Outlet" else pump).Static(
        control_state=control_states,
        flow_rate=flow_rates.to_list(),
        min_flow_rate=[0.0] * n_steps,
        max_flow_rate=[max_flow_rate] * n_steps,
        min_upstream_level=[min_upstream_level] * n_steps,
        max_downstream_level=[max_downstream_level] * n_steps,
    )
    _replace_static_rows(model, node_id, target_type, static)
    n_conditions = len(threshold_high)
    data = [
        discrete_control.Variable(compound_variable_id=[1], listen_node_id=[listen_node_id], variable=["level"]),
        discrete_control.Condition(
            compound_variable_id=[1] * n_conditions,
            condition_id=list(range(1, n_conditions + 1)),
            threshold_high=threshold_high.to_list(),
            threshold_low=threshold_low.to_list(),
        ),
        discrete_control.Logic(
            truth_state=["T" * i + "F" * (n_conditions - i) for i in range(n_steps)],
            control_state=control_states,
        ),
    ]
    control_id = _add_replacing_control_node(model, node_id, data, "DiscreteControl", reuse, name)
    condition_df = model.discrete_control.condition.df
    assert condition_df is not None
    mark_threshold_update_protected(condition_df, condition_df.node_id == control_id)
    return control_id
