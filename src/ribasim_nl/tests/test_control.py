import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
from ribasim import Node
from ribasim.nodes import basin, discrete_control, flow_demand, level_boundary, outlet, pump
from ribasim_nl.control import (
    SEASONAL_DEMAND_TIME,
    UNSOURCED_FLUSHING_PRIORITY,
    FlushingDemand,
    _replace_static,
    add_controllers_to_connector_nodes,
    add_controllers_to_flow_control_nodes,
    add_controllers_to_uncontrolled_connector_nodes,
    add_flushing_demands,
    area_flushing_demands,
    demand_priority,
    flushing_demand_table,
    get_node_table_with_from_to_node_ids,
    seasonal_flow_demand,
    set_continuous_level_control,
    set_discrete_level_control,
)
from ribasim_nl.control_layout import FLOW_CONTROL_LOGIC
from ribasim_nl.coupling_level_common import LEVEL_UPDATE_PROTECTION_COLUMN, THRESHOLD_UPDATE_PROTECTION_COLUMN
from ribasim_nl.workflow import LINK_WORKING_COLUMNS, STATIC_WORKING_COLUMNS, drop_working_columns, node_function_table
from shapely.geometry import MultiPolygon, Point, Polygon

from ribasim_nl import Model


def square(x: float) -> MultiPolygon:
    return MultiPolygon([Polygon([(x - 500, -500), (x + 500, -500), (x + 500, 500), (x - 500, 500)])])


@pytest.fixture
def model() -> Model:
    """LevelBoundary 1 -> Outlet 2 -> Basin 3 -> Outlet 4 -> LevelBoundary 5, DiscreteControl 6 controls Outlet 2.

    Links 1-4 are flow links, 5 is the control link and 6 the listen link of DiscreteControl 6.
    """
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    model.level_boundary.add(Node(1, Point(0, 0)), [level_boundary.Static(level=[0.0])])
    model.outlet.add(
        Node(2, Point(1000, 0)),
        [
            outlet.Static(
                control_state=["aanvoer", "afvoer"],
                flow_rate=[1.0, 0.0],
                max_flow_rate=[1.0, 0.0],
                max_downstream_level=[-0.52, np.inf],
                meta_from_level=[0.0, 0.0],
            )
        ],
    )
    model.basin.add(
        Node(3, Point(2000, 0)),
        [
            basin.Profile(level=[-2.0, 1.0], area=[100.0, 100.0]),
            basin.State(level=[-0.52]),
            basin.Area(geometry=[square(2000)], meta_streefpeil=[-0.52]),
        ],
    )
    model.outlet.add(Node(4, Point(3000, 0)), [outlet.Static(flow_rate=[10.0])])
    model.level_boundary.add(Node(5, Point(4000, 0)), [level_boundary.Static(level=[1.0])])
    model.discrete_control.add(
        Node(6, Point(1000, 100)),
        [
            discrete_control.Variable(compound_variable_id=[1], listen_node_id=[3], variable=["level"]),
            discrete_control.Condition(
                compound_variable_id=[1], condition_id=[1], threshold_high=[-0.495], threshold_low=[-0.545]
            ),
            discrete_control.Logic(truth_state=["F", "T"], control_state=["aanvoer", "afvoer"]),
        ],
    )
    for from_node, to_node in (
        (model.level_boundary[1], model.outlet[2]),
        (model.outlet[2], model.basin[3]),
        (model.basin[3], model.outlet[4]),
        (model.outlet[4], model.level_boundary[5]),
        (model.discrete_control[6], model.outlet[2]),
    ):
        model.link.add(from_node, to_node)
    return model


def test_set_continuous_level_control(model):
    control_id = set_continuous_level_control(
        model, 2, listen_node_id=3, level=[-0.52, -0.53, -0.55, -1.0], flow_rate=[0.0, 23.0, 46.0, 46.0], name="inlaat"
    )
    # the DiscreteControl is replaced, keeping its node and link IDs
    assert control_id == 6
    assert (model.node.df.node_type != "DiscreteControl").all()
    assert model.discrete_control.variable.df is None or model.discrete_control.variable.df.empty
    assert model.get_node_type(control_id) == "ContinuousControl"
    assert model.node.df.at[control_id, "name"] == "inlaat"
    control_links = model.link.df[model.link.df.link_type == "control"]
    assert control_links[["from_node_id", "to_node_id"]].values.tolist() == [[control_id, 2]]
    assert control_links.index.tolist() == [5]
    listen_links = model.link.df[model.link.df.link_type == "listen"]
    assert listen_links[["from_node_id", "to_node_id"]].values.tolist() == [[3, control_id]]
    assert listen_links.index.tolist() == [6]
    assert sorted(model.link.df.index) == [1, 2, 3, 4, 5, 6]

    function = model.continuous_control.function.df
    assert function.input.tolist() == [-1.0, -0.55, -0.53, -0.52]
    assert function.output.tolist() == [46.0, 46.0, 23.0, 0.0]
    assert model.continuous_control.variable.df.listen_node_id.tolist() == [3]

    static = model.outlet.static.df[model.outlet.static.df.node_id == 2]
    assert len(static) == 1
    row = static.iloc[0]
    assert row.max_flow_rate == 46.0
    assert row.min_flow_rate == 0.0
    assert np.isinf(row.max_downstream_level)
    assert row.meta_from_level == 0.0
    assert row[LEVEL_UPDATE_PROTECTION_COLUMN]
    assert model.outlet.static.df[model.outlet.static.df.node_id == 4].flow_rate.tolist() == [10.0]


def test_set_continuous_level_control_to_pump(model):
    control_id = set_continuous_level_control(
        model, 4, listen_node_id=3, level=[-1.0, -0.52, -0.42], flow_rate=[0.0, 5.0, 30.0], node_type="Pump"
    )
    # Outlet 4 had no DiscreteControl, so the ContinuousControl and its links get new IDs
    assert control_id == 7
    assert sorted(model.link.df.index) == [1, 2, 3, 4, 5, 6, 7, 8]
    assert model.get_node_type(4) == "Pump"
    assert (model.outlet.static.df.node_id != 4).all()
    assert model.pump.static.df.set_index("node_id").at[4, "max_flow_rate"] == 30.0
    assert set(model.link.df[(model.link.df.from_node_id == 4) | (model.link.df.to_node_id == 4)].link_type) == {
        "flow",
        "control",
    }


@pytest.mark.parametrize(
    ("listen_node_id", "level", "flow_rate"),
    [
        (5, [-1.0, 0.0], [0.0, 1.0]),  # not a Basin
        (3, [-1.0], [1.0]),  # too few points
        (3, [-1.0, -1.0], [0.0, 1.0]),  # duplicate levels
        (3, [-1.0, 0.0], [0.0, -1.0]),  # negative flow rate
    ],
)
def test_set_continuous_level_control_invalid(model, listen_node_id, level, flow_rate):
    with pytest.raises(ValueError):
        set_continuous_level_control(model, 2, listen_node_id=listen_node_id, level=level, flow_rate=flow_rate)


def test_set_discrete_level_control(model):
    control_id = set_discrete_level_control(
        model,
        2,
        listen_node_id=3,
        level=[-0.59, -0.57],
        flow_rate=[0.0, 34.5, 40.0],
        hysteresis=[0.005, 0.0025],
        min_upstream_level=-0.65,
        name="peil boezem",
    )
    # the DiscreteControl is replaced, keeping its node and link IDs
    assert control_id == 6
    assert model.get_node_type(control_id) == "DiscreteControl"
    assert model.node.df.at[control_id, "name"] == "peil boezem"
    assert sorted(model.link.df.index) == [1, 2, 3, 4, 5, 6]
    listen_links = model.link.df[model.link.df.link_type == "listen"]
    assert listen_links[["from_node_id", "to_node_id"]].values.tolist() == [[3, control_id]]

    condition = model.discrete_control.condition.df
    assert condition.condition_id.tolist() == [1, 2]
    np.testing.assert_allclose(condition.threshold_high, [-0.59, -0.57])
    np.testing.assert_allclose(condition.threshold_low, [-0.595, -0.5725])
    assert condition[THRESHOLD_UPDATE_PROTECTION_COLUMN].all()
    logic = model.discrete_control.logic.df
    assert logic.truth_state.tolist() == ["FF", "TF", "TT"]
    assert logic.control_state.tolist() == ["stap 0", "stap 1", "stap 2"]

    static = model.outlet.static.df[model.outlet.static.df.node_id == 2]
    assert static.control_state.tolist() == ["stap 0", "stap 1", "stap 2"]
    assert static.flow_rate.tolist() == [0.0, 34.5, 40.0]
    assert (static.max_flow_rate == 40.0).all()
    assert (static.min_upstream_level == -0.65).all()
    assert (static.meta_from_level == 0.0).all()
    assert static[LEVEL_UPDATE_PROTECTION_COLUMN].all()


@pytest.mark.parametrize(
    ("level", "flow_rate", "hysteresis"),
    [
        ([-0.6], [0.0], 0.0025),  # no flow rate above the level
        ([-0.6, -0.601], [0.0, 1.0, 2.0], 0.0025),  # descending levels
        ([-0.6, -0.599], [0.0, 1.0, 2.0], 0.0025),  # a step switches off below where the one below switches on
        ([-0.6], [0.0, 1.0], 0.0),  # no hysteresis
        ([-0.6], [0.0, -1.0], 0.0025),  # negative flow rate
    ],
)
def test_set_discrete_level_control_invalid(model, level, flow_rate, hysteresis):
    with pytest.raises(ValueError):
        set_discrete_level_control(model, 2, listen_node_id=3, level=level, flow_rate=flow_rate, hysteresis=hysteresis)


def test_demand_priority():
    assert demand_priority("1.3") == 2
    assert demand_priority("2.1") == 3
    assert demand_priority("3.1") == 5
    # the regional subcategories of category 4 have its priority
    assert demand_priority("4.2") == 10
    assert demand_priority("4.5") == 10


@pytest.mark.parametrize("category", ["4", "4.", "four.2", "3.2", ""])
def test_demand_priority_invalid(category):
    with pytest.raises(ValueError):
        demand_priority(category)


def test_seasonal_flow_demand():
    tables, cyclic = seasonal_flow_demand(2.0, 2.0, demand_priority=10)
    assert not cyclic
    assert isinstance(tables[0], flow_demand.Static)
    assert tables[0].df.demand.tolist() == [2.0]
    assert tables[0].df.demand_priority.tolist() == [10]

    tables, cyclic = seasonal_flow_demand(2.0, 1.0, demand_priority=10)
    assert cyclic
    assert isinstance(tables[0], flow_demand.Time)
    assert tables[0].df.demand.tolist() == [2.0, 1.0, 2.0]
    assert pd.DatetimeIndex(tables[0].df.time).month.tolist() == [4, 10, 4]


def flushing(**kwargs) -> FlushingDemand:
    """A flushing demand at Outlet 4 of the `model` fixture, with the given fields."""
    fields = {"key": "uitlaat", "summer": 2.0, "winter": 2.0, "category": "4.2", "stop_level": -0.6, "source": "test"}
    return FlushingDemand(**(fields | kwargs))


@pytest.fixture
def exit_model(model) -> Model:
    """The `model` fixture with keys, and Outlet 4 draining Basin 3 in a step above -0.50 m, down to -0.60 m."""
    model.node.df["meta_key"] = ["bnd:1", "inlaat", "basin", "uitlaat", "bnd:5", "control"]
    set_discrete_level_control(
        model, 4, listen_node_id=3, level=[-0.50], flow_rate=[0.0, 10.0], min_upstream_level=-0.6
    )
    return model


def test_add_flushing_demands(exit_model):
    (demand_id,) = add_flushing_demands(exit_model, [flushing(summer=2.0, winter=1.0)])
    assert exit_model.get_node_type(demand_id) == "FlowDemand"
    assert exit_model.node.df.at[demand_id, "name"] == "doorspoeling 2/1 [m3/s]"
    assert exit_model.node.df.at[demand_id, "cyclic_time"]
    control_links = exit_model.link.df[exit_model.link.df.from_node_id == demand_id]
    assert control_links[["to_node_id", "link_type"]].values.tolist() == [[4, "control"]]
    demand = exit_model.flow_demand.time.df
    assert demand.demand.tolist() == [2.0, 1.0, 2.0]
    assert (demand.demand_priority == 10).all()

    static = exit_model.outlet.static.df[exit_model.outlet.static.df.node_id == 4]
    assert (static.min_upstream_level == -0.6).all()
    assert static[LEVEL_UPDATE_PROTECTION_COLUMN].all()
    assert exit_model.node.df.at[4, "meta_function"] == "flushing"


def test_add_flushing_demands_stop_level(model):
    """The control state that closes Outlet 2, afvoer, flushes down to the stop level."""
    model.node.df["meta_key"] = ["bnd:1", "inlaat", "basin", "uitlaat", "bnd:5", "control"]
    model.outlet.static.df["max_flow_rate"] = 1.0
    add_flushing_demands(model, [flushing(key="inlaat", summer=0.5, winter=0.5)])
    static = model.outlet.static.df.set_index(["node_id", "control_state"])
    assert static.at[(2, "afvoer"), "min_upstream_level"] == -0.6
    assert np.isnan(static.at[(2, "aanvoer"), "min_upstream_level"])
    assert model.flow_demand.static.df.demand.tolist() == [0.5]


@pytest.mark.parametrize(
    "demand",
    [
        flushing(summer=20.0),  # above the capacity
        flushing(key="basin"),  # not an Outlet or Pump
    ],
)
def test_add_flushing_demands_invalid(exit_model, demand):
    with pytest.raises(ValueError):
        add_flushing_demands(exit_model, [demand])


def test_add_flushing_demands_steps_above_stop_level(exit_model):
    """Steps that stop draining above the stop level would hold back the flushing, and cannot hand over to it."""
    set_discrete_level_control(
        exit_model, 4, listen_node_id=3, level=[-0.50, -0.45], flow_rate=[0.0, 5.0, 10.0], min_upstream_level=-0.6
    )
    with pytest.raises(ValueError, match=r"stops draining at -0\.6"):
        add_flushing_demands(exit_model, [flushing(stop_level=-0.7)])


@pytest.fixture
def drain_model(model) -> Model:
    """The `model` fixture with keys, and Outlet 4 draining Basin 3 above -0.495 m down to its target, -0.52 m.

    DiscreteControl 7 controls Outlet 4, with control link 7 and listen link 8.
    """
    model.node.df["meta_key"] = ["bnd:1", "inlaat", "basin", "uitlaat", "bnd:5", "control"]
    _replace_static(
        model,
        4,
        "Outlet",
        outlet.Static(
            control_state=["aanvoer", "afvoer"],
            flow_rate=[0.0, 10.0],
            max_flow_rate=[10.0, 10.0],
            min_upstream_level=[-0.52, -0.52],
        ),
    )
    model.discrete_control.add(
        Node(7, Point(3000, 100), name="uitlaat: -0.52 [m+NAP]"),
        [
            discrete_control.Variable(compound_variable_id=[1], listen_node_id=[3], variable=["level"]),
            discrete_control.Condition(
                compound_variable_id=[1], condition_id=[1], threshold_high=[-0.495], threshold_low=[-0.545]
            ),
            discrete_control.Logic(truth_state=["F", "T"], control_state=["aanvoer", "afvoer"]),
        ],
    )
    model.link.add(model.discrete_control[7], model.outlet[4])
    return model


def test_add_flushing_demands_hand_over(drain_model):
    """A drain that holds the level of its Basin above the stop level closes when it drains less than the demand."""
    links = drain_model.link.df
    assert links.loc[[7, 8], ["from_node_id", "to_node_id", "link_type"]].values.tolist() == [
        [7, 4, "control"],
        [3, 7, "listen"],
    ]
    add_flushing_demands(drain_model, [flushing(summer=2.0, winter=0.0)])

    # the control keeps its ID, name and links, and also listens to the flow rate of the Outlet
    assert drain_model.node.df.at[7, "name"] == "uitlaat: -0.52 [m+NAP]"
    assert drain_model.node.df.at[7, "cyclic_time"]
    links = drain_model.link.df
    assert links.loc[[7, 8], ["from_node_id", "to_node_id", "link_type"]].values.tolist() == [
        [7, 4, "control"],
        [3, 7, "listen"],
    ]
    assert links[(links.to_node_id == 7) & (links.link_type == "listen")].from_node_id.sort_values().tolist() == [3, 4]
    variable = drain_model.discrete_control.variable.df.set_index("node_id").loc[[7]]
    assert variable[["compound_variable_id", "listen_node_id", "variable", "weight"]].values.tolist() == [
        [1, 3, "level", 1.0],
        [2, 4, "flow_rate", -1.0],
    ]

    # the level is low below the end of the ramp of the drain's min_upstream_level, -0.52 + 0.02 m
    condition = drain_model.discrete_control.condition.df.set_index("node_id").loc[7]
    level = condition[condition.compound_variable_id == 1]
    assert level.threshold_low.tolist() == pytest.approx([-0.50] * 3)
    assert level.threshold_high.tolist() == pytest.approx([-0.48] * 3)
    # below the demand of the season, 2 m3/s in summer; in winter, without a demand, minus the flow rate is never above
    # the thresholds, and below them also at zero flow, so it opens when it was closed in summer
    flow_rate = condition[condition.compound_variable_id == 2]
    assert pd.DatetimeIndex(flow_rate.time).tolist() == SEASONAL_DEMAND_TIME
    assert flow_rate.threshold_low.tolist() == pytest.approx([-2.2011, 0.001, -2.2011])
    assert flow_rate.threshold_high.tolist() == pytest.approx([-1.8009, 0.003, -1.8009])
    assert condition[THRESHOLD_UPDATE_PROTECTION_COLUMN].all()
    logic = drain_model.discrete_control.logic.df
    assert dict(logic.loc[logic.node_id == 7, ["truth_state", "control_state"]].values.tolist()) == {
        "FF": "afvoer",
        "FT": "aanvoer",
        "TF": "afvoer",
        "TT": "afvoer",
    }

    # it flushes down to the stop level when closed, and drains down to its target when open
    static = drain_model.outlet.static.df.set_index(["node_id", "control_state"])
    assert static.at[(4, "aanvoer"), "min_upstream_level"] == -0.6
    assert static.at[(4, "afvoer"), "min_upstream_level"] == -0.52


def test_add_flushing_demands_hand_over_invalid(drain_model):
    """A drain that holds the level, under a control that does not only listen to the level of one Basin."""
    variable = drain_model.discrete_control.variable.df
    drain_model.discrete_control.variable.df = pd.concat(
        [variable, variable.assign(compound_variable_id=2)], ignore_index=True
    )
    with pytest.raises(ValueError, match=r"stops draining at -0\.52"):
        add_flushing_demands(drain_model, [flushing()])


def flushed_areas(*rows: tuple[str, float, float]) -> gpd.GeoDataFrame:
    """Flushed areas as delivered, by rows of their ID, yearly volume [mm] and the x of their square."""
    ids, volumes, xs = zip(*rows, strict=True)
    return gpd.GeoDataFrame({"code": ids, "mm": volumes}, geometry=[square(x).geoms[0] for x in xs], crs="EPSG:28992")


def test_area_flushing_demands(drain_model):
    """The yearly volume of an area is flushed in summer at its largest drain, which then flushes."""
    drain_model.node.df.loc[[2, 4], "meta_function"] = ["supply", "drain"]
    # a second drain of Basin 3, with a smaller capacity
    drain_model.outlet.add(
        Node(8, Point(3000, -100), meta_key="nooduitlaat", meta_function="drain"),
        [outlet.Static(flow_rate=[1.0], max_flow_rate=[1.0])],
    )
    drain_model.link.add(drain_model.basin[3], drain_model.outlet[8])
    drain_model.link.add(drain_model.outlet[8], drain_model.level_boundary[5])
    # area A covers Basin 3 in two rows, B covers half of it, C holds no Basin
    areas = flushed_areas(("A", 100.0, 2000), ("A", 50.0, 2000), ("B", 1000.0, 2500), ("C", 1000.0, 9000))

    (demand,) = area_flushing_demands(
        drain_model, areas.iloc[:2], id_column="code", volume_column="mm", category="4.2", source="test"
    )
    summer = (SEASONAL_DEMAND_TIME[1] - SEASONAL_DEMAND_TIME[0]).total_seconds()
    assert demand == FlushingDemand(
        key="uitlaat",
        summer=round(1e6 * (0.100 + 0.050) / summer, 4),
        winter=0.0,
        category="4.2",
        stop_level=-0.67,
        source="test, area A",
    )
    assert (
        area_flushing_demands(
            drain_model, areas.iloc[2:], id_column="code", volume_column="mm", category="4.2", source="test"
        )
        == []
    )

    # the drain holds the level of its Basin above the stop level, so it hands over to the flushing, also in its
    # closed state, which lets nothing through
    static = drain_model.outlet.static.df
    closed = (static.node_id == 4) & (static.control_state == "aanvoer")
    static.loc[closed, "max_flow_rate"] = 0.0
    add_flushing_demands(drain_model, [demand])
    assert static.loc[closed, "max_flow_rate"].tolist() == [demand.summer]
    assert drain_model.node.df.at[4, "meta_function"] == "flushing"
    assert drain_model.flow_demand.time.df.demand.tolist() == [demand.summer, 0.0, demand.summer]


def test_area_flushing_demands_in_series(drain_model):
    """An area that only flows on into another area, here through a flow_control node, has no demand."""
    drain_model.node.df.loc[[2, 4], "meta_function"] = ["supply", "flow_control"]
    areas = flushed_areas(("A", 100.0, 2000))
    assert (
        area_flushing_demands(drain_model, areas, id_column="code", volume_column="mm", category="4.2", source="test")
        == []
    )
    with pytest.raises(ValueError, match="at least 0"):
        area_flushing_demands(
            drain_model,
            flushed_areas(("A", -1.0, 2000)),
            id_column="code",
            volume_column="mm",
            category="4.2",
            source="",
        )


def test_add_flushing_demands_needs_closed_state(model):
    model.node.df["meta_key"] = ["bnd:1", "inlaat", "basin", "uitlaat", "bnd:5", "control"]
    with pytest.raises(ValueError, match="closes"):
        add_flushing_demands(model, [flushing()])
    with pytest.raises(ValueError, match="one flushing demand per node"):
        add_flushing_demands(model, [flushing(), flushing()])


@pytest.mark.parametrize(
    "fields",
    [{"summer": -1.0}, {"summer": 0.0, "winter": 0.0}, {"category": "4"}, {"stop_level": float("nan")}],
)
def test_flushing_demand_invalid(fields):
    with pytest.raises(ValueError):
        flushing(**fields)


def test_add_flushing_demands_needs_stop_level(exit_model):
    with pytest.raises(ValueError, match="stop level"):
        add_flushing_demands(exit_model, [flushing(stop_level=None)])


def test_flushing_demand_table(exit_model):
    """A rate holds all year with the unsourced priority, a `FlushingDemand` has the priority of its category."""
    table = flushing_demand_table(exit_model, {4: 1.5})
    assert table.loc[4].tolist() == [1.5, 1.5, UNSOURCED_FLUSHING_PRIORITY]
    table = flushing_demand_table(exit_model, [flushing(summer=2.0, winter=0.0, category="3.1", stop_level=None)])
    assert table.loc[4].tolist() == [2.0, 0.0, 5]
    assert flushing_demand_table(exit_model, []).empty


@pytest.mark.parametrize(
    "flushing_nodes",
    [
        [flushing()],  # a stop level, which the gravity controlled models do not use
        [flushing(stop_level=None), flushing(stop_level=None)],  # twice the same node
        {4: -1.0},  # a negative rate
    ],
)
def test_flushing_demand_table_invalid(exit_model, flushing_nodes):
    with pytest.raises(ValueError):
        flushing_demand_table(exit_model, flushing_nodes)


def test_gravity_flushing_control(model):
    """Outlet 4 drains Basin 3, with target level -0.52 m, and flushes 2 m3/s in summer and 1 m3/s in winter.

    It drains with its capacity down to the target level, and switches back to flushing below the end of the ramp of
    that `min_upstream_level`, so the level cannot stay where neither drains nor flushes.
    """
    model.node.df["meta_key"] = ["bnd:1", "inlaat", "basin", "uitlaat", "bnd:5", "control"]
    demand = flushing(summer=2.0, winter=1.0, stop_level=None)
    add_controllers_to_uncontrolled_connector_nodes(model, flushing_nodes=[demand])

    static = model.outlet.static.df.set_index(["node_id", "control_state"])
    assert static.loc[(4, "aanvoer"), ["flow_rate", "min_upstream_level"]].tolist() == pytest.approx([0.0, -0.56])
    # the capacity of the Outlet, its flow rate of 10 m3/s
    assert static.loc[(4, "afvoer"), ["flow_rate", "max_flow_rate", "min_upstream_level"]].tolist() == pytest.approx(
        [10.0, 10.0, -0.52]
    )

    links = model.link.df
    (control_id,) = links.loc[
        (links.to_node_id == 4) & (links.from_node_id.map(model.node.df.node_type) == "DiscreteControl"),
        "from_node_id",
    ]
    condition = model.discrete_control.condition.df.set_index(["node_id", "compound_variable_id"])
    level = condition.loc[(control_id, 1), ["threshold_low", "threshold_high"]].tolist()
    assert level == pytest.approx([-0.50, -0.48])
    assert model.node.df.at[4, "meta_function"] == "flushing"

    demand_table = model.flow_demand.time.df
    assert demand_table.demand.tolist() == [2.0, 1.0, 2.0]
    assert (demand_table.demand_priority == demand_priority("4.2")).all()


def test_replace_static(model):
    """New static rows keep the metadata of the first old row, but not the protection of the old levels."""
    static = model.outlet.static.df
    static["meta_categorie"] = "hoofdwater"
    static[LEVEL_UPDATE_PROTECTION_COLUMN] = True
    _replace_static(model, 4, "Outlet", outlet.Static(control_state=["a", "b"], flow_rate=[1.0, 2.0]))
    rows = model.outlet.static.df[model.outlet.static.df.node_id == 4]
    assert rows.flow_rate.tolist() == [1.0, 2.0]
    assert rows.meta_categorie.tolist() == ["hoofdwater", "hoofdwater"]
    assert rows[LEVEL_UPDATE_PROTECTION_COLUMN].ne(True).all()


def test_drop_working_columns(model):
    """The working columns of the links and the Outlet and Pump static tables are dropped, other metadata kept."""
    model.link.df["meta_from_node_type"] = model.link_from_node_type
    model.link.df["meta_to_node_type"] = model.link_to_node_type
    model.outlet.static.df["meta_categorie"] = "hoofdwater"
    model.outlet.static.df["meta_to_node_id"] = 1
    model.outlet.static.df["meta_aanvoer"] = True
    drop_working_columns(model)
    assert not set(LINK_WORKING_COLUMNS) & set(model.link.df.columns)
    assert not set(STATIC_WORKING_COLUMNS) & set(model.outlet.static.df.columns)
    assert "meta_categorie" in model.outlet.static.df.columns


def test_node_functions(model):
    """In the level controlled models the function follows from the category, unless a node is a supply node.

    The controllers set the function they apply in the node column `meta_function`. Pump 7 is parallel to Outlet 4.
    """
    model.remove_node(6, remove_links=True)
    model.pump.add(Node(7, Point(3000, -100)), [pump.Static(flow_rate=[1.0])])
    model.link.add(model.basin[3], model.pump[7])
    model.link.add(model.pump[7], model.level_boundary[5])
    categories = {2: "Inlaat buitenwater peilgebied, stuw", 4: "Uitlaat buitenwater peilgebied, afvoer gemaal"}
    model.outlet.static.df["meta_categorie"] = model.outlet.static.df["node_id"].map(categories)
    model.pump.static.df["meta_categorie"] = "Uitlaat buitenwater peilgebied, afvoer gemaal"
    model.node.df.loc[7, "meta_supply_node"] = True

    functions = node_function_table(model)
    assert functions["function"].to_dict() == {2: "supply", 4: "drain", 7: "supply"}
    add_controllers_to_connector_nodes(model, functions)
    assert model.node.df["meta_function"][[2, 4, 7]].tolist() == ["supply", "drain", "supply"]
    assert pd.isna(model.node.df.at[3, "meta_function"])


def control_states(model: Model, control_id: int, levels: dict[int, list[float]]) -> list[str]:
    """The control states of DiscreteControl `control_id` over a series of levels per Basin, with hysteresis.

    A condition turns true above its `threshold_high` and false again below its `threshold_low`, as in Ribasim.
    """
    variable = model.discrete_control.variable.df.set_index(["node_id", "compound_variable_id"])
    condition = model.discrete_control.condition.df
    condition = condition[condition.node_id == control_id].sort_values("condition_id")
    logic = model.discrete_control.logic.df
    logic = logic[logic.node_id == control_id].set_index("truth_state")["control_state"]
    truth = [False] * len(condition)
    states = []
    for step in range(len(next(iter(levels.values())))):
        for i, row in enumerate(condition.itertuples()):
            listened = variable.loc[(control_id, row.compound_variable_id)]
            value = listened.weight * levels[listened.listen_node_id][step]
            truth[i] = value > row.threshold_high or (truth[i] and value >= row.threshold_low)
        states.append(logic["".join("T" if t else "F" for t in truth)])
    return states


def flow_control_model() -> tuple[Model, int]:
    """Basin 1 at 1.0 m -> flow_control Outlet 2 -> Basin 3 at 0.5 m, with the ID of its DiscreteControl."""
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    for node_id, x, target_level in ((1, 0, 1.0), (3, 2000, 0.5)):
        model.basin.add(
            Node(node_id, Point(x, 0)),
            [
                basin.Profile(level=[-2.0, 2.0], area=[100.0, 100.0]),
                basin.State(level=[target_level]),
                basin.Area(geometry=[square(x)], meta_streefpeil=[target_level]),
            ],
        )
    model.outlet.add(Node(2, Point(1000, 0)), [outlet.Static(flow_rate=[1.0])])
    model.link.add(model.basin[1], model.outlet[2])
    model.link.add(model.outlet[2], model.basin[3])
    add_controllers_to_flow_control_nodes(model, get_node_table_with_from_to_node_ids(model, [2]))
    (control_id,) = model.link.df.loc[model.link.df.link_type == "control", "from_node_id"]
    return model, int(control_id)


def test_flow_control_returns_to_supply():
    """After a wet spell the drains of Basin 1 hold it within the ramp of the `min_upstream_level` of `afvoer`.

    The ramp lets the flow increase from the target level to 2 cm above it, where Outlet 2 lets no water through in
    `afvoer`. When Basin 3 runs dry, Outlet 2 supplies it again, see #1187.
    """
    model, control_id = flow_control_model()

    # the band of the high level upstream lies above the ramp
    condition = model.discrete_control.condition.df.set_index("condition_id")
    ramp_top = 1.0 + model.solver.level_difference_threshold
    assert condition.at[2, "threshold_low"] == pytest.approx(ramp_top)
    assert (condition["threshold_low"] < condition["threshold_high"]).all()

    # at the target levels, a wet spell, Basin 1 drained back into the ramp, then Basin 3 runs dry
    upstream = [1.0, 1.1, 1.015, 1.015]
    downstream = [0.5, 0.5, 0.5, 0.3]
    states = control_states(model, control_id, {1: upstream, 3: downstream})
    assert states == ["aanvoer", "afvoer", "afvoer", "aanvoer"]


def test_flow_control_drains_into_wet_basin():
    """Basin 3 resting on its drains, just above its target level, is not low, so Outlet 2 drains Basin 1 into it."""
    model, control_id = flow_control_model()

    # the band of the low level downstream is the ramp of the `max_downstream_level` of `aanvoer`, below the target level
    condition = model.discrete_control.condition.df.set_index("condition_id")
    assert condition.at[3, "threshold_low"] == pytest.approx(-0.5)
    assert condition.at[3, "threshold_high"] == pytest.approx(-0.5 + model.solver.level_difference_threshold)

    # Basin 3 runs dry, a wet spell in which Basin 3 rests on its drains, Basin 1 drained back into the ramp
    upstream = [1.0, 1.0, 1.1, 1.015]
    downstream = [0.5, 0.4, 0.5005, 0.5005]
    states = control_states(model, control_id, {1: upstream, 3: downstream})
    assert states == ["aanvoer", "aanvoer", "afvoer", "afvoer"]


def test_flow_control_supplies_basin_drawn_down_onward():
    """Basin 3, drawn down by the supply onward to its `min_upstream_level` 4 cm below its target level, is low."""
    model, control_id = flow_control_model()

    # a wet spell, Basin 1 drained back into the ramp, then the supply onward draws Basin 3 down
    upstream = [1.1, 1.015, 1.015]
    downstream = [0.5005, 0.5005, 0.4605]
    states = control_states(model, control_id, {1: upstream, 3: downstream})
    assert states == ["afvoer", "afvoer", "aanvoer"]


def test_flow_control_within_seasonal_bounds():
    """A level upstream within the bounds of its target level is not drained, also above the high level."""
    model, control_id = flow_control_model()
    condition = model.discrete_control.condition.df
    first = condition.condition_id == 1
    condition.loc[first, ["threshold_low", "threshold_high"]] = [0.9, 1.1]
    assert condition.loc[condition.condition_id == 2, "threshold_high"].item() < 1.1

    # above the high level within the bounds, above the bounds, back within the ramp, then Basin 3 runs dry
    upstream = [1.08, 1.12, 1.015, 1.015]
    downstream = [0.5, 0.5, 0.5, 0.3]
    states = control_states(model, control_id, {1: upstream, 3: downstream})
    assert states == ["aanvoer", "afvoer", "afvoer", "aanvoer"]


def test_flow_control_logic_is_complete():
    """Each truth state of a flow_control node has a control state, also with the bands of the seasons."""
    truth_states = {truth_state for truth_state, _ in FLOW_CONTROL_LOGIC}
    assert truth_states == {a + b + c for a in "FT" for b in "FT" for c in "FT"}
