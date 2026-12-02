import pandas as pd
import pytest
from ribasim import Node
from ribasim.nodes import basin, level_boundary, manning_resistance, outlet, pump
from ribasim_nl.design_capacities import (
    control_functions,
    design_capacities,
    set_design_capacities,
    set_drain_design_capacities,
)
from shapely.geometry import MultiPolygon, Point, box

from ribasim_nl import Model

MM_PER_DAY = 1e-3 / 86400


def polder_model() -> Model:
    """Supply Outlet 2 from LevelBoundary 1 into Basin 3 (100 ha), drained by Pump 5 into Basin 6 (10 ha).

    Bergend Basin 4 drains into Basin 3 through ManningResistance 9, and has the same area.
    Basin 6 drains by Outlet 7 into LevelBoundary 8.
    """
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    model.level_boundary.add(Node(1, Point(0, 0)), [level_boundary.Static(level=[0.0])])
    model.level_boundary.add(Node(8, Point(400, 0)), [level_boundary.Static(level=[0.0])])
    model.outlet.add(Node(2, Point(50, 0)), [outlet.Static(flow_rate=[1.0], meta_known_flow_rate=[False])])
    model.outlet.add(Node(7, Point(350, 0)), [outlet.Static(flow_rate=[1.0], meta_known_flow_rate=[False])])
    model.pump.add(
        Node(5, Point(200, 0)), [pump.Static(flow_rate=[3.0], max_flow_rate=[3.0], meta_known_flow_rate=[True])]
    )
    for node_id, x, category, polygon in (
        (3, 100, "doorgaand", box(0, 0, 1000, 1000)),
        (4, 100, "bergend", box(0, 0, 1000, 1000)),
        (6, 300, "doorgaand", box(1000, 0, 2000, 100)),
    ):
        model.basin.add(
            Node(node_id, Point(x, 10 * node_id), meta_categorie=category),
            [
                basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]),
                basin.State(level=[0.5]),
                basin.Area(geometry=[MultiPolygon([polygon])]),
            ],
        )
    model.manning_resistance.add(
        Node(9, Point(100, 35)),
        [manning_resistance.Static(length=[100.0], manning_n=[0.04], profile_width=[1.0], profile_slope=[1.0])],
    )
    model.link.add(model.basin[4], model.manning_resistance[9])
    model.link.add(model.manning_resistance[9], model.basin[3])
    model.link.add(model.level_boundary[1], model.outlet[2])
    model.link.add(model.outlet[2], model.basin[3])
    model.link.add(model.basin[3], model.pump[5])
    model.link.add(model.pump[5], model.basin[6])
    model.link.add(model.basin[6], model.outlet[7])
    model.link.add(model.outlet[7], model.level_boundary[8])
    return model


def function_table(functions: dict[int, str]) -> pd.DataFrame:
    """Function table of the Pumps and Outlets of `polder_model`, indexed by node_id."""
    return pd.DataFrame({"function": functions.values()}, index=pd.Index(list(functions), name="node_id"))


def test_design_capacities():
    model = polder_model()
    capacities = design_capacities(model, function_table({2: "supply", 5: "drain", 7: "drain"}))
    # the supply stops at the drain Pump, and the bergend Basin 4 is not counted twice
    assert capacities.at[2, "supplied_area"] == pytest.approx(1e6)
    assert capacities.at[2, "capacity"] == pytest.approx(1e6 * 4 * MM_PER_DAY, rel=1e-2)
    assert capacities.at[5, "drained_area"] == pytest.approx(1e6)
    # the drainage stops at the supply Outlet, and continues through the drain Pump
    assert capacities.at[7, "drained_area"] == pytest.approx(1.1e6)
    assert capacities.at[7, "capacity"] == pytest.approx(1.1e6 * 50 * MM_PER_DAY, rel=1e-2)

    # a flow_control node gets the larger of drainage and supply
    capacities = design_capacities(model, function_table({2: "supply", 5: "flow_control", 7: "drain"}))
    assert capacities.at[5, "supplied_area"] == pytest.approx(1e5)
    assert capacities.at[5, "design"] == pytest.approx(1e6 * 15 * MM_PER_DAY)

    # supplying out of the model supplies the area upstream
    capacities = design_capacities(model, function_table({2: "supply", 5: "drain", 7: "supply"}))
    assert capacities.at[7, "supplied_area"] == pytest.approx(1.1e6)

    with pytest.raises(AssertionError, match="Unknown functions"):
        design_capacities(model, function_table({2: "inlet"}))


def test_design_capacities_split():
    model = polder_model()
    # a second Outlet from Basin 6 to a boundary, parallel to Outlet 7
    model.level_boundary.add(Node(11, Point(400, 100)), [level_boundary.Static(level=[0.0])])
    model.outlet.add(Node(10, Point(350, 100)), [outlet.Static(flow_rate=[1.0], meta_known_flow_rate=[False])])
    model.link.add(model.basin[6], model.outlet[10])
    model.link.add(model.outlet[10], model.level_boundary[11])
    capacities = design_capacities(model, function_table({2: "supply", 5: "drain", 7: "drain", 10: "drain"}))
    # parallel drains share the drainage of Basin 6, and together drain all the area upstream
    assert capacities.at[7, "drained_area"] == capacities.at[10, "drained_area"] == pytest.approx(0.55e6)

    # a known drain carries up to its capacity, and the unknown drains share the rest
    outlet_df = model.outlet.static.df
    assert outlet_df is not None
    outlet_df.loc[outlet_df["node_id"] == 10, ["max_flow_rate", "meta_known_flow_rate"]] = [
        0.2e6 * 50 * MM_PER_DAY,
        True,
    ]
    capacities = design_capacities(model, function_table({2: "supply", 5: "drain", 7: "drain", 10: "drain"}))
    assert capacities.at[10, "drained_area"] == pytest.approx(0.2e6)
    assert capacities.at[7, "drained_area"] == pytest.approx(0.9e6)


def test_design_capacities_loop():
    model = polder_model()
    # an unknown Outlet back from Basin 6 to Basin 3 closes a loop with the unknown Pump 5
    model.outlet.add(Node(12, Point(250, 50)), [outlet.Static(flow_rate=[1.0], meta_known_flow_rate=[False])])
    model.link.add(model.basin[6], model.outlet[12])
    model.link.add(model.outlet[12], model.basin[3])
    pump_df = model.pump.static.df
    assert pump_df is not None
    pump_df["meta_known_flow_rate"] = False
    functions = function_table({2: "supply", 5: "drain", 7: "drain", 12: "drain"})
    capacities = design_capacities(model, functions)
    # the loop counts once: Outlet 7 out of it drains both Basins, and the drainage does not go around
    assert capacities.at[7, "drained_area"] == pytest.approx(1.1e6)
    # the drains within the loop share what reaches their Basin from outside it
    assert capacities.at[5, "drained_area"] == pytest.approx(1e6)
    assert capacities.at[12, "drained_area"] == pytest.approx(0.5e5)

    # a known Outlet out of the loop carries all, and the unknown drains within it still share their own Basin
    outlet_df = model.outlet.static.df
    assert outlet_df is not None
    outlet_df.loc[outlet_df["node_id"] == 7, ["max_flow_rate", "meta_known_flow_rate"]] = [0.01, True]
    capacities = design_capacities(model, functions)
    assert capacities.at[7, "drained_area"] == pytest.approx(1.1e6)
    known_area = 0.01 / (50 * MM_PER_DAY)
    assert capacities.at[12, "drained_area"] == pytest.approx(1e5 - known_area)


def test_design_capacities_side_route():
    model = polder_model()
    # Basin 13 drains into Basin 3 through ManningResistance 14, and through Outlet 15 on a side route beside it
    model.basin.add(
        Node(13, Point(0, 130), meta_categorie="doorgaand"),
        [
            basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]),
            basin.State(level=[0.5]),
            basin.Area(geometry=[MultiPolygon([box(0, 1000, 1000, 1200)])]),
        ],
    )
    model.manning_resistance.add(
        Node(14, Point(50, 130)),
        [manning_resistance.Static(length=[100.0], manning_n=[0.04], profile_width=[1.0], profile_slope=[1.0])],
    )
    model.outlet.add(Node(15, Point(50, 110)), [outlet.Static(flow_rate=[1.0], meta_known_flow_rate=[False])])
    for from_node, to_node in ((13, 14), (14, 3), (13, 15), (15, 3)):
        model.link.add(model.get_node(from_node), model.get_node(to_node))
    capacities = design_capacities(model, function_table({2: "supply", 5: "drain", 7: "drain", 15: "drain"}))
    # the side route drains nothing out of the water body of Basins 3 and 13, and carries what reaches Basin 13
    assert capacities.at[15, "drained_area"] == pytest.approx(0.2e6)
    # the drainage of the water body does not pass the side route twice
    assert capacities.at[7, "drained_area"] == pytest.approx(1.3e6)


def test_design_capacities_downstream_limit():
    model = polder_model()
    pump_df, outlet_df = model.pump.static.df, model.outlet.static.df
    assert pump_df is not None and outlet_df is not None
    pump_df["meta_known_flow_rate"] = False
    outlet_df.loc[outlet_df["node_id"] == 7, ["max_flow_rate", "meta_known_flow_rate"]] = [0.01, True]
    capacities = design_capacities(model, function_table({2: "supply", 5: "drain", 7: "drain"}))
    # the drain Pump delivers no more than the supply of Basin 6 and the known Outlet out of it
    assert capacities.at[5, "design"] == pytest.approx(1e6 * 15 * MM_PER_DAY)
    assert capacities.at[5, "capacity"] == pytest.approx(1e5 * 4 * MM_PER_DAY + 0.01, rel=1e-2)
    # the supply Outlet into Basin 3 needs less than the supply of Basin 3 and the Pump out of it
    assert capacities.at[2, "capacity"] == pytest.approx(capacities.at[2, "design"], rel=1e-2)


def test_set_design_capacities():
    model = polder_model()
    capacities = set_design_capacities(model, function_table({2: "supply", 5: "drain", 7: "drain"}))
    assert model.outlet.static.df is not None and model.pump.static.df is not None
    outlet_df = model.outlet.static.df.set_index("node_id")
    assert outlet_df.at[2, "max_flow_rate"] == outlet_df.at[2, "flow_rate"] == capacities.at[2, "capacity"]
    # the known Pump capacity is kept
    assert capacities.at[5, "known"]
    assert model.pump.static.df[["flow_rate", "max_flow_rate"]].eq(3.0).all().all()


def test_set_design_capacities_between_boundaries():
    model = polder_model()
    model.level_boundary.add(Node(10, Point(0, 100)), [level_boundary.Static(level=[0.0])])
    model.level_boundary.add(Node(12, Point(100, 100)), [level_boundary.Static(level=[0.0])])
    model.outlet.add(
        Node(11, Point(50, 100)),
        [outlet.Static(flow_rate=[2.0], max_flow_rate=[2.5], meta_known_flow_rate=[False])],
    )
    model.link.add(model.level_boundary[10], model.outlet[11])
    model.link.add(model.outlet[11], model.level_boundary[12])
    set_design_capacities(model, function_table({2: "supply", 5: "drain", 7: "drain", 11: "supply"}))
    # an Outlet that supplies no Basin keeps its capacity
    assert model.outlet.static.df is not None
    outlet_df = model.outlet.static.df.set_index("node_id")
    assert outlet_df.at[11, "max_flow_rate"] == outlet_df.at[11, "flow_rate"] == 2.5


def controlled_model() -> Model:
    """`polder_model` with the control states of a gravity controlled model, and a second drain parallel to Outlet 7.

    Outlet 2 supplies in `aanvoer`, Outlets 7 and 10 drain Basin 6 into a boundary in `afvoer`, with a capacity of 400.
    """
    model = polder_model()
    model.level_boundary.add(Node(11, Point(400, 100)), [level_boundary.Static(level=[0.0])])
    model.outlet.add(Node(10, Point(350, 100)), [outlet.Static(flow_rate=[1.0])])
    model.link.add(model.basin[6], model.outlet[10])
    model.link.add(model.outlet[10], model.level_boundary[11])
    model.outlet.static.df = pd.DataFrame(
        {
            "node_id": [2, 2, 7, 7, 10, 10],
            "control_state": ["aanvoer", "afvoer"] * 3,
            "flow_rate": [20.0, 0.0, 0.0, 100.0, 0.0, 100.0],
            "max_flow_rate": [10.0, 0.0, 0.0, 400.0, 0.0, 400.0],
        }
    )
    return model


def test_control_functions():
    model = controlled_model()
    functions = control_functions(model)["function"]
    assert functions.to_dict() == {5: "drain", 2: "supply", 7: "drain", 10: "drain"}
    # a node that lets water through in both states is flow_control, unless it is a supply node
    outlet_df = model.outlet.static.df
    assert outlet_df is not None
    outlet_df.loc[(outlet_df["node_id"] == 7) & (outlet_df["control_state"] == "aanvoer"), "flow_rate"] = 5.0
    assert control_functions(model)["function"][7] == "flow_control"
    assert control_functions(model, supply_node_ids=[7])["function"][7] == "supply"
    # other nodes have no function
    assert 3 not in control_functions(model, supply_node_ids=[3]).index


def test_set_drain_design_capacities():
    model = controlled_model()
    set_drain_design_capacities(model)
    outlet_df = model.outlet.static.df
    assert outlet_df is not None
    afvoer = outlet_df[outlet_df["control_state"] == "afvoer"].set_index("node_id")
    # the known Pump 5 carries the drainage of Basin 3, and both drains share it with that of Basin 6
    share = round(0.55e6 * 50 * MM_PER_DAY, 3)
    assert afvoer.at[7, "max_flow_rate"] == afvoer.at[10, "max_flow_rate"] == pytest.approx(share, rel=1e-2)
    # the flow rates, the supply Outlet and the aanvoer states stay
    assert afvoer["flow_rate"].to_list() == [0.0, 100.0, 100.0]
    assert afvoer.at[2, "max_flow_rate"] == 0.0
    aanvoer = outlet_df[outlet_df["control_state"] == "aanvoer"].set_index("node_id")
    assert aanvoer["max_flow_rate"].to_list() == [10.0, 0.0, 0.0]
    assert model.pump.static.df is not None
    assert model.pump.static.df["max_flow_rate"].eq(3.0).all()

    # a known drain keeps its capacity and carries the drainage, the other keeps its share of the area of Basin 6
    model = controlled_model()
    set_drain_design_capacities(model, known_node_ids=[10])
    outlet_df = model.outlet.static.df
    assert outlet_df is not None
    afvoer = outlet_df[outlet_df["control_state"] == "afvoer"].set_index("node_id")
    assert afvoer.at[10, "max_flow_rate"] == 400.0
    assert afvoer.at[7, "max_flow_rate"] == pytest.approx(0.5e5 * 50 * MM_PER_DAY, rel=1e-2)

    # a known drain lets through its flow_rate, up to its max_flow_rate, so a closed one carries nothing
    model = controlled_model()
    outlet_df = model.outlet.static.df
    assert outlet_df is not None
    outlet_df.loc[outlet_df["node_id"] == 10, "flow_rate"] = 0.0
    set_drain_design_capacities(model, known_node_ids=[10])
    afvoer = outlet_df[outlet_df["control_state"] == "afvoer"].set_index("node_id")
    assert afvoer.at[7, "max_flow_rate"] == pytest.approx(1.1e6 * 50 * MM_PER_DAY, rel=1e-2)
