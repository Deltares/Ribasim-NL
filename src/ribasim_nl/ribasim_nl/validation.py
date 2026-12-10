"""Ribasim-NL-specific validations that supplement Ribasim validation."""

from collections.abc import Iterator
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd
import shapely

from ribasim_nl.geometry import SLIVER_WIDTH, is_sliver
from ribasim_nl.keys import duplicate_key_issues
from ribasim_nl.profiles import MIN_PROFILE_AREA

if TYPE_CHECKING:
    from pandas.core.groupby import DataFrameGroupBy

    from ribasim_nl.model import Model


def _basin_profile_issues(model: "Model") -> list[str]:
    """Return issues with basin profile levels and areas."""
    basin_profile = model.basin.profile.df
    if basin_profile is None:
        return []

    issues = []
    invalid_levels = basin_profile.loc[~np.isfinite(basin_profile["level"].astype(float))]
    if not invalid_levels.empty:
        node_ids = sorted(map(int, invalid_levels["node_id"].unique()))
        issues.append(f"Basin profile levels must be finite; invalid node IDs: {node_ids}")

    invalid_areas = basin_profile.loc[basin_profile["area"] < MIN_PROFILE_AREA]
    if not invalid_areas.empty:
        node_ids = sorted(map(int, invalid_areas["node_id"].unique()))
        issues.append(f"Basin profile areas must be at least {MIN_PROFILE_AREA} m2; invalid node IDs: {node_ids}")
    return issues


# The largest range between the bottom and top of a Basin profile that is real, per `meta_categorie` of the Basin.
# Bergend Basins follow the terrain within their area, up to 136 m in Limburg. Other Basins follow their water: the main
# water system up to 67 m in the Westerschelde, and elsewhere up to 18 m. Basins without a category have the largest
# limit of the water, since the category is not known yet.
MAX_PROFILE_RANGE = {"bergend": 150.0, "hoofdwater": 80.0, "doorgaand": 30.0}  # m
DEFAULT_MAX_PROFILE_RANGE = MAX_PROFILE_RANGE["hoofdwater"]


def _deep_basin_profile_issues(model: "Model") -> list[str]:
    """Return Basins with an unreasonable range in their profile, which typically comes from a no-data level."""
    basin_profile = model.basin.profile.df
    if basin_profile is None or basin_profile.empty:
        return []
    levels = basin_profile.groupby("node_id")["level"]
    profile_range = levels.max() - levels.min()
    node_df = model.node.df
    category = node_df["meta_categorie"] if "meta_categorie" in node_df.columns else pd.Series(index=node_df.index)
    limit = category.reindex(profile_range.index).map(MAX_PROFILE_RANGE).fillna(DEFAULT_MAX_PROFILE_RANGE)
    invalid = profile_range[profile_range > limit]
    if invalid.empty:
        return []
    ranges = invalid.round(1).to_dict()
    return [f"Basin profiles must not be deeper than {MAX_PROFILE_RANGE} m; invalid node IDs and ranges: {ranges}"]


def _basin_area_issues(model: "Model") -> list[str]:
    """Return invalid basin areas, and basin areas with slivers, which `Model.clean_basin_area` removes."""
    area = model.basin.area.df
    if area is None or area.empty:
        return []

    issues = []
    geometry = area.geometry.to_numpy()
    node_id = area["node_id"].to_numpy()
    invalid = ~shapely.is_valid(geometry)
    if invalid.any():
        issues.append(f"Basin areas must be valid; invalid node IDs: {sorted(set(map(int, node_id[invalid])))}")

    parts, part_area = shapely.get_parts(geometry, return_index=True)
    # the rings of each polygon start with its exterior, the others are holes
    rings, ring_part = shapely.get_rings(parts, return_index=True)
    is_hole = np.r_[False, ring_part[1:] == ring_part[:-1]]
    sliver_parts = part_area[is_sliver(parts)]
    sliver_holes = part_area[ring_part[is_hole][is_sliver(shapely.polygons(rings[is_hole]))]]
    slivers = np.concatenate([sliver_parts, sliver_holes])
    if slivers.size:
        issues.append(
            f"Basin areas must not have parts or holes that are on average at most {SLIVER_WIDTH} m wide, "
            f"see Model.clean_basin_area; invalid node IDs: {sorted(set(map(int, node_id[slivers])))}"
        )
    return issues


def _discrete_control_condition_issues(model: "Model") -> list[str]:
    """Return issues with DiscreteControl condition thresholds."""
    condition = model.discrete_control.condition.df
    if condition is None or condition.empty:
        return []

    invalid_thresholds = condition["threshold_low"].isna() | condition["threshold_high"].isna()
    invalid_thresholds |= condition["threshold_low"] >= condition["threshold_high"]
    if not invalid_thresholds.any():
        return []

    invalid_conditions = condition.loc[invalid_thresholds]
    table_ids = sorted(map(int, invalid_conditions.index))
    node_ids = sorted(map(int, invalid_conditions["node_id"].unique()))
    return [
        "DiscreteControl conditions must have threshold_low < threshold_high; "
        f"invalid node IDs: {node_ids}; condition table IDs: {table_ids}"
    ]


CONTROLLED_COLUMNS = ["flow_rate", "min_flow_rate", "max_flow_rate", "min_upstream_level", "max_downstream_level"]


def _controlled_static_groups(model: "Model") -> Iterator[tuple[str, "DataFrameGroupBy"]]:
    """Yield the static rows with a control state of Pump and Outlet nodes, grouped by node ID."""
    for node_type in ("Pump", "Outlet"):
        static = model.get_component(node_type).static.df
        if static is None or static.empty:
            continue
        yield node_type, static.dropna(subset=["control_state"]).groupby("node_id")


def _partially_missing_control_state_issues(model: "Model") -> list[str]:
    """Return issues with Pump and Outlet parameters that are missing in some control states only.

    Switching to a control state does not update parameters that are missing in it, so such a
    parameter silently keeps the value of the previous control state. Use an explicit value
    instead, such as `math.inf` for no max_downstream_level.
    """
    issues = []
    for node_type, grouped in _controlled_static_groups(model):
        missing = grouped[CONTROLLED_COLUMNS].agg(lambda values: values.isna().mean())
        is_partial = (missing.gt(0) & missing.lt(1)).any(axis=1)
        node_ids = sorted(map(int, is_partial.index[is_partial]))
        if node_ids:
            issues.append(
                f"{node_type} parameters must be given in all control states or in none; invalid node IDs: {node_ids}"
            )
    return issues


def _inert_control_state_issues(model: "Model") -> list[str]:
    """Return issues with Pump and Outlet nodes that behave the same in every control state.

    DiscreteControl has no effect on such nodes, which typically means that the state
    that should switch a node off (`flow_rate` 0) was overwritten.
    """
    issues = []
    for node_type, grouped in _controlled_static_groups(model):
        is_inert = grouped["control_state"].nunique().gt(1)
        is_inert &= grouped[CONTROLLED_COLUMNS].nunique().le(1).all(axis=1)
        node_ids = sorted(map(int, is_inert.index[is_inert]))
        if node_ids:
            issues.append(
                f"{node_type} nodes must differ between control states, "
                f"otherwise DiscreteControl has no effect; invalid node IDs: {node_ids}"
            )
    return issues


# Node types whose static tables have control states
CONTROL_STATE_NODE_TYPES = (
    "LinearResistance",
    "ManningResistance",
    "TabulatedRatingCurve",
    "Pump",
    "Outlet",
    "PidControl",
)


def _uncontrolled_control_state_issues(model: "Model") -> list[str]:
    """Return nodes with multiple control states that are not controlled by DiscreteControl.

    Ribasim requires such nodes to have a static row without control_state, which sets their
    parameters. This typically means that their DiscreteControl was removed by mistake.
    """
    link = model.link.df
    node = model.node.df
    control = link.loc[link["link_type"] == "control"]
    from_discrete_control = control["from_node_id"].map(node["node_type"]).eq("DiscreteControl")
    discrete_controlled = set(control.loc[from_discrete_control, "to_node_id"])

    issues = []
    for node_type in CONTROL_STATE_NODE_TYPES:
        static = model.get_component(node_type).static.df
        if static is None or static.empty:
            continue
        grouped = static.groupby("node_id")["control_state"]
        invalid = grouped.nunique().gt(1) & grouped.apply(lambda states: states.notna().all())
        node_ids = sorted(int(i) for i in invalid.index[invalid] if i not in discrete_controlled)
        if node_ids:
            issues.append(
                f"{node_type} nodes with multiple control states must be controlled by DiscreteControl "
                f"or have a static row without control_state; invalid node IDs: {node_ids}"
            )
    return issues


# Below these bounds a ManningResistance has effectively no resistance, which makes the simulation needlessly stiff
MIN_MANNING_LENGTH = 10.0  # m
MIN_MANNING_N = 0.01  # s/m^(1/3)


def _manning_resistance_issues(model: "Model") -> list[str]:
    """Return ManningResistance nodes with a length or Manning's n below the minimum."""
    static_df = model.manning_resistance.static.df
    if static_df is None:
        return []
    invalid = static_df.loc[(static_df["length"] < MIN_MANNING_LENGTH) | (static_df["manning_n"] < MIN_MANNING_N)]
    if invalid.empty:
        return []
    node_ids = sorted(map(int, invalid["node_id"].unique()))
    return [
        f"ManningResistance must have length >= {MIN_MANNING_LENGTH} m and manning_n >= {MIN_MANNING_N}; "
        f"invalid node IDs: {node_ids}"
    ]


# Node types that Ribasim does not allow to be connected to each other, also not through Junctions
CONNECTOR_NODE_TYPES = {"Pump", "Outlet", "TabulatedRatingCurve", "LinearResistance", "ManningResistance"}


def _connector_through_junction_issues(model: "Model") -> list[str]:
    """Return connector nodes that are connected to other connector nodes through Junctions.

    Ribasim removes the plain Junctions, see `ribasim_nl.flow_paths.Routes`, so it rejects the links that this gives
    between e.g. a Pump and a Pump.
    """
    from ribasim_nl.flow_paths import simplified_links

    node_type = model.node.df["node_type"]
    pairs = [
        (int(from_node_id), int(to_node_id))
        for from_node_id, to_node_id in simplified_links(model)
        if node_type[from_node_id] in CONNECTOR_NODE_TYPES and node_type[to_node_id] in CONNECTOR_NODE_TYPES
    ]
    if not pairs:
        return []
    return [
        "Connector nodes must not be connected to connector nodes through Junctions, add a Basin in between; "
        f"invalid (from, to) node IDs: {sorted(set(pairs))}"
    ]


# Nodes closer than this are on top of each other, and links overlapping longer than this overlap, see ribasim_nl.layout
MIN_NODE_DISTANCE = 1.0  # m
MIN_LINK_OVERLAP = 1.0  # m


def _layout_issues(model: "Model") -> list[str]:
    """Return nodes on top of each other and overlapping links, which make the model hard to read on a map."""
    from ribasim_nl.layout import coincident_nodes, overlapping_links

    issues = []
    nodes = coincident_nodes(model, MIN_NODE_DISTANCE)
    if nodes.shape[1]:
        pairs = sorted(map(tuple, nodes.T.tolist()))
        issues.append(f"Nodes must be at least {MIN_NODE_DISTANCE} m apart, see ribasim_nl.layout; node IDs: {pairs}")
    links = overlapping_links(model, MIN_LINK_OVERLAP)
    if links.shape[1]:
        pairs = sorted(map(tuple, links.T.tolist()))
        issues.append(f"Links must not overlap over {MIN_LINK_OVERLAP} m, see ribasim_nl.layout; link IDs: {pairs}")
    return issues


def _listen_to_junction_issues(model: "Model") -> list[str]:
    """Return control nodes that listen to a Junction, which has no level or flow rate of its own."""
    node_type = model.node.df["node_type"]
    pairs = []
    for table in (model.discrete_control.variable.df, model.continuous_control.variable.df):
        if table is not None:
            listening = table[table["listen_node_id"].map(node_type) == "Junction"]
            pairs += list(zip(listening["node_id"].tolist(), listening["listen_node_id"].tolist(), strict=True))
    if not pairs:
        return []
    return [f"Control nodes must not listen to a Junction; invalid (control, Junction) node IDs: {sorted(set(pairs))}"]


def _unused_listen_link_issues(model: "Model") -> list[str]:
    """Return listen links to a control node that does not listen to their node, which misleads readers of the model.

    Ribasim adds the listen links of the `listen_node_id` of a control node when its control link is added, but does
    not remove them when the `listen_node_id` changes.
    """
    listened = set()
    for table in (
        model.discrete_control.variable.df,
        model.continuous_control.variable.df,
        model.pid_control.static.df,
        model.pid_control.time.df,
    ):
        if table is not None:
            listened |= set(zip(table["listen_node_id"].tolist(), table["node_id"].tolist(), strict=True))
    links = model.link.df
    listen = links[links["link_type"] == "listen"]
    unused = [
        link_id
        for link_id, pair in zip(
            listen.index.tolist(),
            zip(listen["from_node_id"].tolist(), listen["to_node_id"].tolist(), strict=True),
            strict=True,
        )
        if pair not in listened
    ]
    if not unused:
        return []
    return [f"Listen links must lead to a control node that listens to their node; invalid link IDs: {sorted(unused)}"]


def _flow_demand_capacity_issues(model: "Model") -> list[str]:
    """Return FlowDemand nodes whose demand exceeds the max_flow_rate of their Pump or Outlet.

    Without allocation, Ribasim clamps the demand to the max_flow_rate of the current control state, so the part
    above it is silently ignored.
    """
    link_df = model.link.df
    demands = [table.df for table in (model.flow_demand.static, model.flow_demand.time) if table.df is not None]
    if not demands:
        return []
    demand = pd.concat([df[["node_id", "demand"]] for df in demands]).groupby("node_id")["demand"].max()
    static = [model.get_component(i).static.df for i in ("Pump", "Outlet")]
    static = [df[["node_id", "max_flow_rate"]] for df in static if df is not None]
    max_flow_rate = pd.concat(static).groupby("node_id")["max_flow_rate"].min() if static else pd.Series()

    control = link_df[(link_df["link_type"] == "control") & link_df["from_node_id"].isin(demand.index)]
    pairs = [
        (int(from_node_id), int(to_node_id))
        for from_node_id, to_node_id in zip(control["from_node_id"], control["to_node_id"], strict=True)
        if demand[from_node_id] > max_flow_rate.get(to_node_id, np.inf)
    ]
    if not pairs:
        return []
    return [
        "FlowDemand must not exceed the max_flow_rate of its Pump or Outlet in any control state; "
        f"invalid (FlowDemand, connector) node IDs: {sorted(pairs)}"
    ]


def flow_demand_held_levels(model: "Model") -> pd.DataFrame:
    """The Pumps and Outlets with a FlowDemand, and the lowest level at which a controlled drain holds their Basin.

    A controlled drain is a Pump or Outlet out of the Basin, under a DiscreteControl that listens to the level of that
    Basin, with a min_upstream_level, that drains more than its own FlowDemand in some control state. While it drains,
    it holds the Basin just above its min_upstream_level, see `ribasim_nl.rws_kunstwerken.read_static`. A connector
    that is itself a controlled drain of the Basin is left out: its levels follow from its own control. Junctions are
    resolved as Ribasim does, see `ribasim_nl.flow_paths`.

    Returns a row per connector and upstream Basin with such a drain: `node_id`, its `min_upstream_level` (the highest
    of its control states), `basin_id`, `drain_id`, the drain that stops lowest, and `held_level`, where it stops.
    """
    from ribasim_nl.flow_paths import simplified_links

    columns = ["node_id", "min_upstream_level", "basin_id", "drain_id", "held_level"]
    node_type = model.node.df["node_type"]
    links = model.link.df
    control = links[links["link_type"] == "control"]
    control_type = control["from_node_id"].map(node_type)
    demand_links = control[control_type == "FlowDemand"]
    statics = [model.get_component(i).static.df for i in ("Pump", "Outlet")]
    statics = [df[["node_id", "flow_rate", "min_upstream_level"]] for df in statics if df is not None]
    demands = [table.df for table in (model.flow_demand.static, model.flow_demand.time) if table.df is not None]
    variable = model.discrete_control.variable.df
    if demand_links.empty or not statics or not demands or variable is None:
        return pd.DataFrame(columns=columns)
    static = pd.concat(statics)
    flow_rate = static.groupby("node_id")["flow_rate"].max()
    stops = static.dropna(subset=["min_upstream_level"]).groupby("node_id")["min_upstream_level"]
    stop_high, stop_low = stops.max(), stops.min()
    demand_by_node = pd.concat([df[["node_id", "demand"]] for df in demands]).groupby("node_id")["demand"].max()
    demand = demand_links.groupby("to_node_id")["from_node_id"].first().map(demand_by_node)

    level = variable[(variable["variable"] == "level") & (variable["listen_node_id"].map(node_type) == "Basin")]
    listened = level.groupby("node_id")["listen_node_id"].agg(set).to_dict()
    upstream: dict[int, set[int]] = {}
    for from_node_id, to_node_id in simplified_links(model):
        upstream.setdefault(to_node_id, set()).add(from_node_id)
    drains: dict[int, set[int]] = {}
    discrete = control[control_type == "DiscreteControl"]
    for control_id, node_id in zip(discrete["from_node_id"].tolist(), discrete["to_node_id"].tolist(), strict=True):
        if node_id in stop_low.index and flow_rate[node_id] > demand.get(node_id, 0.0):
            for basin_id in listened.get(control_id, set()) & upstream.get(node_id, set()):
                drains.setdefault(basin_id, set()).add(node_id)

    rows = []
    for node_id in sorted(set(demand.index) & set(stop_high.index)):
        for basin_id in sorted(upstream.get(node_id, set())):
            basin_drains = drains.get(basin_id, set())
            if basin_drains and node_id not in basin_drains:
                drain_id = min(basin_drains, key=lambda i: (stop_low[i], i))
                rows.append((node_id, stop_high[node_id], basin_id, drain_id, stop_low[drain_id]))
    return pd.DataFrame(rows, columns=columns)


def _flow_demand_stop_level_issues(model: "Model") -> list[str]:
    """Return Pumps and Outlets with a FlowDemand that stop above the level at which a controlled drain holds the Basin.

    Without allocation, a Pump or Outlet with a FlowDemand only runs above its min_upstream_level. When a controlled
    drain of its Basin stops lower, it holds the Basin below that level, and the minimum flow, like the losses of a
    lock, is never delivered, see `flow_demand_held_levels` and `ribasim_nl.rws_kunstwerken.lower_flow_demand_stops`.
    """
    held = flow_demand_held_levels(model)
    invalid = held[held["min_upstream_level"] > held["held_level"] + 1e-6]
    if invalid.empty:
        return []
    pairs = sorted(zip(invalid["node_id"].tolist(), invalid["drain_id"].tolist(), strict=True))
    return [
        "Pumps and Outlets with a FlowDemand must not stop above the min_upstream_level of a controlled drain of their "
        f"Basin; invalid (connector, drain) node IDs: {pairs}"
    ]


def _user_demand_return_factor_issues(model: "Model") -> list[str]:
    """Return UserDemand nodes that return more than they take, or a negative fraction, see #1027."""
    tables = [table.df for table in (model.user_demand.static, model.user_demand.time) if table.df is not None]
    if not tables:
        return []
    return_factor = pd.concat([df[["node_id", "return_factor"]] for df in tables])
    invalid = return_factor[(return_factor["return_factor"] < 0) | (return_factor["return_factor"] > 1)]
    if invalid.empty:
        return []
    node_ids = sorted(map(int, invalid["node_id"].unique()))
    return [f"UserDemand return_factor must be between 0 and 1; invalid node IDs: {node_ids}"]


# Observation nodes are at the measurement location, near the node they observe; Lobith is 4.8 km from the Rhine boundary
MAX_OBSERVATION_DISTANCE = 5000.0  # m


def _observation_distance_issues(model: "Model") -> list[str]:
    """Return Observation nodes far from the node they observe, such as a node far along the river, or a typo."""
    links = model.link.df
    observation = links[links["link_type"] == "observation"]
    points = model.node.df.geometry
    distance = shapely.distance(
        points.loc[observation["from_node_id"]].to_numpy(), points.loc[observation["to_node_id"]].to_numpy()
    )
    far = observation[distance > MAX_OBSERVATION_DISTANCE]
    if far.empty:
        return []
    pairs = sorted(zip(far["from_node_id"].tolist(), far["to_node_id"].tolist(), strict=True))
    return [
        f"Observation nodes must be within {MAX_OBSERVATION_DISTANCE:.0f} m of the node they observe; "
        f"invalid (Observation, observed) node IDs: {pairs}"
    ]


# The thresholds of a control on the level of a Basin lie within a few cm of its target level, see
# `ribasim_nl.control_layout`, apart from the seasons, which `ribasim_nl.seasonal_levels` keeps out of the fixed thresholds
MAX_SUPPLY_THRESHOLD_OFFSET = 0.1  # m


def _coupled_supply_threshold_issues(model: "Model") -> list[str]:
    """Return connectors into a Basin of another authority whose control listens to it far from its target level.

    A regional model controls a connector at its border on a LevelBoundary with a made-up level. When `koppelen`
    replaces that boundary with the Basin of the neighbour, the thresholds must follow the target level of that
    Basin, see `ribasim_nl.coupling_levels`, or the neighbour always looks too low, and the connector supplies it all
    the time. A connector supplies when its state `aanvoer` has a flow. The fixed thresholds of the seasons are
    compared, since the target level is fixed. Thresholds that are protected, and connectors that a FlowDemand
    controls, are left out, as the coupling-level check leaves them.
    """
    from ribasim_nl.coupling_level_common import THRESHOLD_UPDATE_PROTECTION_COLUMN, truthy
    from ribasim_nl.coupling_level_network import first_non_junction
    from ribasim_nl.flow_paths import Routes

    variable = model.discrete_control.variable.df
    condition = model.discrete_control.condition.df
    area = model.basin.area.df
    node = model.node.df
    if variable is None or condition is None or area is None or "meta_streefpeil" not in area.columns:
        return []
    if "meta_waterbeheerder" not in node.columns:
        return []

    # the supplying connectors, and the Basin of another authority downstream of each
    supplying = set()
    for static in (model.outlet.static.df, model.pump.static.df):
        if static is not None and "control_state" in static.columns:
            capacity = static[["flow_rate", "max_flow_rate"]].astype(float).fillna(0.0).max(axis=1)
            supplying |= set(static.loc[static["control_state"].eq("aanvoer") & (capacity > 0), "node_id"])
    links = model.link.df
    control = links[links["link_type"] == "control"]
    controller_type = control["from_node_id"].map(node["node_type"])
    flow_demand_controlled = set(control.loc[controller_type == "FlowDemand", "to_node_id"])
    routes = Routes(model)
    supplied = set()
    for control_id, connector_id in zip(
        control.loc[controller_type == "DiscreteControl", "from_node_id"].tolist(),
        control.loc[controller_type == "DiscreteControl", "to_node_id"].tolist(),
        strict=True,
    ):
        if connector_id not in supplying or connector_id in flow_demand_controlled:
            continue
        downstream_id, _, _ = first_non_junction(routes, connector_id, upstream=False)
        if downstream_id is None or node.at[downstream_id, "node_type"] != "Basin":
            continue
        authority = node.at[downstream_id, "meta_waterbeheerder"]
        if pd.notna(authority) and authority != node.at[connector_id, "meta_waterbeheerder"]:
            supplied.add((control_id, downstream_id))
    if not supplied:
        return []

    keys = ["node_id", "compound_variable_id"]
    weight = variable["weight"].astype(float).fillna(1.0)
    single = variable.groupby(keys)["listen_node_id"].transform("size").eq(1)
    pairs = pd.Series(list(zip(variable["node_id"], variable["listen_node_id"], strict=True)), index=variable.index)
    on_supplied = single & variable["variable"].eq("level") & weight.abs().eq(1.0) & pairs.isin(supplied)
    listened = variable.loc[on_supplied, [*keys, "listen_node_id"]].assign(weight=weight[on_supplied])
    conditions = condition.merge(listened, on=keys)
    if THRESHOLD_UPDATE_PROTECTION_COLUMN in conditions.columns:
        conditions = conditions[~conditions[THRESHOLD_UPDATE_PROTECTION_COLUMN].map(truthy)]
    if conditions.empty:
        return []

    thresholds = conditions[["threshold_low", "threshold_high"]].to_numpy(dtype=float)
    if {"meta_fixed_threshold_low", "meta_fixed_threshold_high"} <= set(conditions.columns):
        fixed = conditions[["meta_fixed_threshold_low", "meta_fixed_threshold_high"]].to_numpy(dtype=float)
        thresholds = np.where(np.isnan(fixed), thresholds, fixed)
    level = thresholds.mean(axis=1) * conditions["weight"].to_numpy()
    target = area.drop_duplicates("node_id").set_index("node_id")["meta_streefpeil"].astype(float)
    offset = np.abs(level - conditions["listen_node_id"].map(target).to_numpy(dtype=float))
    invalid = conditions.loc[offset > MAX_SUPPLY_THRESHOLD_OFFSET]
    if invalid.empty:
        return []
    pairs = sorted(set(zip(invalid["node_id"].tolist(), invalid["listen_node_id"].tolist(), strict=True)))
    return [
        "DiscreteControl thresholds on the level of a Basin of another authority that its connector flows into must "
        f"be within {MAX_SUPPLY_THRESHOLD_OFFSET} m of its target level, see ribasim_nl.coupling_levels; "
        f"invalid (DiscreteControl, Basin) node IDs: {pairs}"
    ]


def validate_model(model: "Model", layout: bool = True) -> None:
    """Validate Ribasim-NL conventions and report all issues together.

    With `layout`, also check that nodes are not on top of each other and links do not overlap.
    """
    issues = [
        *_basin_area_issues(model),
        *_basin_profile_issues(model),
        *_deep_basin_profile_issues(model),
        *_discrete_control_condition_issues(model),
        *_coupled_supply_threshold_issues(model),
        *_partially_missing_control_state_issues(model),
        *_inert_control_state_issues(model),
        *_uncontrolled_control_state_issues(model),
        *_connector_through_junction_issues(model),
        *_manning_resistance_issues(model),
        *_listen_to_junction_issues(model),
        *_unused_listen_link_issues(model),
        *_flow_demand_capacity_issues(model),
        *_flow_demand_stop_level_issues(model),
        *_user_demand_return_factor_issues(model),
        *_observation_distance_issues(model),
        *duplicate_key_issues(model),
        *(_layout_issues(model) if layout else []),
    ]
    if issues:
        raise ValueError("Ribasim-NL model validation failed:\n- " + "\n- ".join(issues))
