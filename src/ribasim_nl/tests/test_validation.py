import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
from ribasim import Node
from ribasim.nodes import basin, discrete_control, flow_demand, level_boundary, manning_resistance, pump, user_demand
from ribasim_nl.coupling_level_common import THRESHOLD_UPDATE_PROTECTION_COLUMN
from ribasim_nl.keys import duplicate_key_issues
from ribasim_nl.validation import (
    _basin_area_issues,
    _connector_through_junction_issues,
    _coupled_supply_threshold_issues,
    _deep_basin_profile_issues,
    _flow_demand_capacity_issues,
    _flow_demand_stop_level_issues,
    _listen_to_junction_issues,
    _manning_resistance_issues,
    _observation_distance_issues,
    _uncontrolled_control_state_issues,
    _unused_listen_link_issues,
    _user_demand_return_factor_issues,
)
from shapely.geometry import MultiPolygon, Point, Polygon, box

from ribasim_nl import Model


@pytest.fixture
def model() -> Model:
    """Two pumps that meet in a Junction, which drains through a third pump.

    Basin 1 -> Pump 3 -> Junction 6 -> Junction 7 -> Pump 5 -> LevelBoundary 8
    Basin 2 -> Pump 4 ----^
    """
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    for node_id, y in ((1, 10), (2, -10)):
        model.basin.add(
            Node(node_id, Point(0, y)),
            [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]), basin.State(level=[0.5])],
        )
    for node_id, (x, y) in ((3, (10, 10)), (4, (10, -10)), (5, (40, 0))):
        model.pump.add(Node(node_id, Point(x, y)), [pump.Static(flow_rate=[1.0])])
    model.junction.add(Node(6, Point(20, 0)))
    model.junction.add(Node(7, Point(30, 0)))
    model.level_boundary.add(Node(8, Point(50, 0)), [level_boundary.Static(level=[0.0])])
    for from_node, to_node in (
        (model.basin[1], model.pump[3]),
        (model.basin[2], model.pump[4]),
        (model.pump[3], model.junction[6]),
        (model.pump[4], model.junction[6]),
        (model.junction[6], model.junction[7]),
        (model.junction[7], model.pump[5]),
        (model.pump[5], model.level_boundary[8]),
    ):
        model.link.add(from_node, to_node)
    return model


def test_duplicate_keys(model):
    """No two nodes of a water authority have the same key, see `ribasim_nl.keys`."""
    assert duplicate_key_issues(model) == []
    model.node.df["meta_key"] = ["a", "b", "c", "c", "d", None, None, "e"]
    (issue,) = duplicate_key_issues(model)
    assert issue.startswith("2 nodes share their key with another node")
    with pytest.raises(ValueError, match="2 nodes share their key"):
        model.validate_ribasim_nl(layout=False)
    # but nodes of different water authorities can
    model.node.df["meta_waterbeheerder"] = ["A", "A", "A", "B", "B", "B", "B", "B"]
    assert duplicate_key_issues(model) == []


def test_basin_area_issues(model):
    # Basin 1 has a hole that is a sliver, Basin 2 is a bow tie, which crosses itself
    sliver_hole = box(-5, 5, 5, 5 + 1e-6)
    with_sliver_hole = Polygon(box(-10, 0, 10, 20).exterior, [sliver_hole.exterior])
    bow_tie = Polygon([(-10, -20), (10, 0), (10, -20), (-10, -10)])
    model.basin.area.df = gpd.GeoDataFrame(
        {"node_id": [1, 2]}, geometry=[MultiPolygon([with_sliver_hole]), MultiPolygon([bow_tie])], crs=model.crs
    )
    issues = _basin_area_issues(model)
    assert len(issues) == 2
    assert "must be valid; invalid node IDs: [2]" in issues[0]
    assert "wide, see Model.clean_basin_area; invalid node IDs: [1]" in issues[1]

    model.clean_basin_area()
    assert _basin_area_issues(model) == []
    area = model.basin.area.df
    assert area is not None
    assert area.geometry[0].equals(MultiPolygon([box(-10, 0, 10, 20)]))
    # the two triangles of the bow tie
    assert area.geometry[1].is_valid and area.geometry[1].area == pytest.approx(500 / 3)


def test_clean_basin_area_raises_on_sliver(model):
    model.basin.area.df = gpd.GeoDataFrame(
        {"node_id": [1]}, geometry=[MultiPolygon([box(0, 0, 1e-6, 10)])], crs=model.crs
    )
    with pytest.raises(AssertionError, match=r"slivers as a whole, of node IDs: \[1\]"):
        model.clean_basin_area()


def test_connector_through_junction(model):
    issues = _connector_through_junction_issues(model)
    assert len(issues) == 1
    assert "[(3, 5), (4, 5)]" in issues[0]
    with pytest.raises(ValueError, match="through Junctions"):
        model.validate_ribasim_nl()


def test_connector_through_junction_to_basin(model):
    # Draining into a Basin instead of a Pump through the Junctions is valid
    model.remove_node(5, remove_links=True)
    model.basin.add(
        Node(9, Point(40, 0)), [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]), basin.State(level=[0.5])]
    )
    model.link.add(model.junction[7], model.basin[9])
    assert _connector_through_junction_issues(model) == []
    # also when Basin 9 feeds a Pump through the same Junctions, which then form its tree
    model.pump.add(Node(10, Point(40, 10)), [pump.Static(flow_rate=[1.0])])
    model.link.add(model.junction[7], model.pump[10])
    assert _connector_through_junction_issues(model) == []


@pytest.mark.parametrize(
    ("length", "manning_n", "valid"), [(10.0, 0.01, True), (1.0, 0.03, False), (100.0, 0.001, False)]
)
def test_manning_resistance_bounds(length, manning_n, valid):
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    model.manning_resistance.add(
        Node(1, Point(0, 0)),
        [manning_resistance.Static(length=[length], manning_n=[manning_n], profile_width=[2.0], profile_slope=[3.0])],
    )
    issues = _manning_resistance_issues(model)
    assert issues == [] if valid else "[1]" in issues[0]


def test_observation_distance(model):
    # Observation 9 measures at Pump 3, Observation 10 at a typo 8.9 km from Pump 4
    for node_id, point, observed in ((9, Point(15, 15), 3), (10, Point(8910, -10), 4)):
        model.observation.add(Node(node_id, point))
        model.link.add(model.observation[node_id], model.pump[observed])
    assert _observation_distance_issues(model) == [
        "Observation nodes must be within 5000 m of the node they observe; "
        "invalid (Observation, observed) node IDs: [(10, 4)]"
    ]


@pytest.mark.parametrize(("return_factor", "valid"), [(0.0, True), (1.0, True), (1.2, False), (-0.1, False)])
def test_user_demand_return_factor(model, return_factor, valid):
    """Like Sappi in Maastricht, which discharges groundwater too, a UserDemand cannot return more than it takes."""
    model.user_demand.add(
        Node(9, Point(0, 20)),
        [user_demand.Static(demand=[1.0], return_factor=[return_factor], min_level=[0.0], demand_priority=[1])],
    )
    issues = _user_demand_return_factor_issues(model)
    assert (
        issues == [] if valid else issues == ["UserDemand return_factor must be between 0 and 1; invalid node IDs: [9]"]
    )


def test_listen_to_junction(model):
    from ribasim.nodes import discrete_control

    model.discrete_control.add(
        Node(9, Point(20, 10)),
        [
            discrete_control.Variable(listen_node_id=[6], variable=["level"], compound_variable_id=[1]),
            discrete_control.Condition(threshold_high=[1.0], compound_variable_id=[1], condition_id=[1]),
            discrete_control.Logic(truth_state=["T", "F"], control_state=["on", "off"]),
        ],
    )
    assert _listen_to_junction_issues(model) == [
        "Control nodes must not listen to a Junction; invalid (control, Junction) node IDs: [(9, 6)]"
    ]


@pytest.fixture
def controlled_outlet_model() -> Model:
    """An Outlet between models with supply and drainage states, and an inlet of the other model with a FlowDemand.

    Basin 1 -> Outlet 2 -> LevelBoundary 3, LevelBoundary 5 -> Outlet 6 -> Basin 8,
    with DiscreteControl 4 -> Outlet 2 and FlowDemand 7 -> Outlet 6.
    """
    from ribasim.nodes import discrete_control, flow_demand, outlet

    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    for node_id, x in ((1, 0), (8, 60)):
        model.basin.add(
            Node(node_id, Point(x, 0)),
            [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]), basin.State(level=[0.5])],
        )
    model.outlet.add(
        Node(2, Point(10, 0)),
        [outlet.Static(control_state=["aanvoer", "afvoer"], flow_rate=[0.0, 10.0], min_upstream_level=[0.2, 0.2])],
    )
    model.outlet.add(Node(6, Point(50, 0)), [outlet.Static(flow_rate=[1.0])])
    for node_id, x in ((3, 20), (5, 40)):
        model.level_boundary.add(Node(node_id, Point(x, 0)), [level_boundary.Static(level=[0.0])])
    model.discrete_control.add(
        Node(4, Point(10, 10)),
        [
            discrete_control.Variable(listen_node_id=[1], variable=["level"], compound_variable_id=[1]),
            discrete_control.Condition(threshold_high=[0.5], compound_variable_id=[1], condition_id=[1]),
            discrete_control.Logic(truth_state=["T", "F"], control_state=["afvoer", "aanvoer"]),
        ],
    )
    model.flow_demand.add(Node(7, Point(50, 10)), [flow_demand.Static(demand=[0.5], demand_priority=[1])])
    for from_node, to_node in (
        (model.basin[1], model.outlet[2]),
        (model.outlet[2], model.level_boundary[3]),
        (model.level_boundary[5], model.outlet[6]),
        (model.outlet[6], model.basin[8]),
        (model.discrete_control[4], model.outlet[2]),
        (model.flow_demand[7], model.outlet[6]),
    ):
        model.link.add(from_node, to_node)
    return model


def test_uncontrolled_control_states(controlled_outlet_model):
    model = controlled_outlet_model
    assert _uncontrolled_control_state_issues(model) == []
    model.remove_node(4, remove_links=True)
    issues = _uncontrolled_control_state_issues(model)
    assert len(issues) == 1
    assert "Outlet" in issues[0] and "[2]" in issues[0]


def test_unused_listen_link(controlled_outlet_model):
    model = controlled_outlet_model
    assert _unused_listen_link_issues(model) == []
    # Ribasim keeps the listen link when the DiscreteControl listens to another node
    model.discrete_control.variable.df.loc[model.discrete_control.variable.df.node_id == 4, "listen_node_id"] = 8
    (link_id,) = model.link.df.index[model.link.df.link_type == "listen"]
    assert _unused_listen_link_issues(model) == [
        f"Listen links must lead to a control node that listens to their node; invalid link IDs: [{link_id}]"
    ]


def test_flow_demand_capacity(controlled_outlet_model):
    model = controlled_outlet_model
    assert _flow_demand_capacity_issues(model) == []
    # without allocation, Ribasim ignores the part of a demand above max_flow_rate
    model.outlet.static.df.loc[model.outlet.static.df.node_id == 6, "max_flow_rate"] = 0.4
    assert _flow_demand_capacity_issues(model) == [
        "FlowDemand must not exceed the max_flow_rate of its Pump or Outlet in any control state; "
        "invalid (FlowDemand, connector) node IDs: [(7, 6)]"
    ]


def test_merge_outlets_keeps_discrete_control(controlled_outlet_model):
    # An outlet merged with an inlet with a FlowDemand keeps its DiscreteControl and control states
    model = controlled_outlet_model
    model.outlet.static.df.loc[model.outlet.static.df.node_id == 6, "max_downstream_level"] = 0.4
    model.remove_node(3, remove_links=True)
    model.remove_node(5, remove_links=True)
    model.merge_outlets(2, 6)
    static = model.outlet.static.df.set_index("node_id")
    assert static.loc[[2], "control_state"].tolist() == ["aanvoer", "afvoer"]
    assert static.loc[[2], "max_downstream_level"].tolist() == [0.4, 0.4]
    control = model.link.df[model.link.df["link_type"] == "control"]
    assert sorted(control[["from_node_id", "to_node_id"]].values.tolist()) == [[4, 2], [7, 2]]
    assert _uncontrolled_control_state_issues(model) == []


@pytest.mark.parametrize(
    ("category", "bottom", "n_issues"),
    [
        ("doorgaand", -29.0, 0),  # deep water, like a lake
        ("doorgaand", -124.0, 1),  # a no-data level of 999 subtracted from a cross-section
        ("doorgaand", -32.0, 1),  # a no-data level of 99, averaged with other cross-sections
        ("hoofdwater", -66.0, 0),  # the Westerschelde
        ("hoofdwater", -124.0, 1),
        ("bergend", -136.0, 0),  # the terrain in Limburg
        ("bergend", -160.0, 1),
        (None, -66.0, 0),  # not categorized yet
        (None, -124.0, 1),
    ],
)
def test_deep_basin_profile_issues(model: Model, category: str | None, bottom: float, n_issues: int) -> None:
    profile_df = model.basin.profile.df
    assert profile_df is not None
    assert not _deep_basin_profile_issues(model), "Expect no issues without a meta_categorie column"
    profile_df.loc[(profile_df["node_id"] == 1) & (profile_df["level"] == 0.0), "level"] = bottom
    if category is not None:
        model.node.df["meta_categorie"] = category
    issues = _deep_basin_profile_issues(model)
    assert len(issues) == n_issues
    if n_issues:
        assert "1:" in issues[0]


def test_flow_demand_stop_level(lock_model: Model) -> None:
    """A lock that stops at the target level of its canal, above the spuisluis that holds it, never runs."""
    assert len(_flow_demand_stop_level_issues(lock_model)) == 1
    static = lock_model.outlet.static.df
    # stopping where the spuisluis stops is allowed, if not enough for the full demand
    static.loc[static["node_id"] == 2, "min_upstream_level"] = 0.975
    assert _flow_demand_stop_level_issues(lock_model) == []


def test_flow_demand_stop_level_drain_with_demand(lock_model: Model) -> None:
    """A drain that drains no more than its own FlowDemand does not hold the Basin, like Sluis Ternaaien3."""
    lock_model.flow_demand.add(Node(7, Point(10, -25)), [flow_demand.Static(demand=[100.0], demand_priority=[1])])
    lock_model.link.add(lock_model.flow_demand[7], lock_model.outlet[4])
    assert _flow_demand_stop_level_issues(lock_model) == []


def test_flow_demand_stop_level_controlled_lock(lock_model: Model) -> None:
    """A lock that is itself a controlled drain of the canal follows its own control, like Sluis Panheel."""
    static = lock_model.outlet.static.df
    lock = static[static["node_id"] == 4].assign(node_id=2, min_upstream_level=1.0)
    lock_model.outlet.static.df = pd.concat([static[static["node_id"] != 2], lock], ignore_index=True)
    lock_model.discrete_control.add(
        Node(7, Point(10, 25)),
        [
            discrete_control.Variable(listen_node_id=[1], variable=["level"], compound_variable_id=[1]),
            discrete_control.Condition(
                threshold_high=[1.05], threshold_low=[1.0], compound_variable_id=[1], condition_id=[1]
            ),
            discrete_control.Logic(truth_state=["F", "T"], control_state=["aanvoer", "afvoer"]),
        ],
    )
    lock_model.link.add(lock_model.discrete_control[7], lock_model.outlet[2])
    assert _flow_demand_stop_level_issues(lock_model) == []


def test_coupled_supply_threshold_issues(coupled_inlet_model):
    """Thresholds of the LevelBoundary that a Basin of another authority replaced, as in the leaks into Rijnland."""
    model = coupled_inlet_model
    assert _coupled_supply_threshold_issues(model) == [
        "DiscreteControl thresholds on the level of a Basin of another authority that its connector flows into must be "
        "within 0.1 m of its target level, see ribasim_nl.coupling_levels; invalid (DiscreteControl, Basin) node IDs: "
        "[(4, 3)]"
    ]
    condition = model.discrete_control.condition.df
    # the fixed thresholds of the seasons count, see `ribasim_nl.seasonal_levels`
    condition["meta_fixed_threshold_low"] = -0.635
    condition["meta_fixed_threshold_high"] = -0.585
    assert _coupled_supply_threshold_issues(model) == []
    condition[["threshold_low", "threshold_high"]] = [-0.635, -0.585]
    condition[["meta_fixed_threshold_low", "meta_fixed_threshold_high"]] = np.nan
    assert _coupled_supply_threshold_issues(model) == []
    # a level of the own authority is not checked, nor a protected threshold
    condition[["threshold_low", "threshold_high"]] = [-0.445, -0.395]
    model.node.df.loc[3, "meta_waterbeheerder"] = "A"
    assert _coupled_supply_threshold_issues(model) == []
    model.node.df.loc[3, "meta_waterbeheerder"] = "B"
    condition[THRESHOLD_UPDATE_PROTECTION_COLUMN] = 1.0
    assert _coupled_supply_threshold_issues(model) == []
