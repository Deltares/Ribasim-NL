import geopandas as gpd
import pandas as pd
import pytest
from ribasim import Node
from ribasim.nodes import basin, outlet, pump
from ribasim_nl.control import (
    AFVOER_MIN_MAX_FLOW_RATE,
    add_control_functions_to_connector_nodes,
    cap_supply_and_drain_flow_rates,
    combine_control_node_roles,
    get_control_nodes_position_from_supply_area,
    supply_area_polygon,
)
from ribasim_nl.lumping.gkw_hydamo import FLOW_RATE_COLUMN
from shapely.geometry import LineString, MultiPolygon, Point, box

from ribasim_nl import Model


def test_links_passing_through_a_supply_area_are_not_crossings():
    """Pump 2 lies between Basins 1 and 3 outside the area; Outlet 4 lets Basin 3 into Basin 5 inside it."""
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    profile = basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0])
    for node_id, point in [(1, Point(-50, 50)), (3, Point(50, 50)), (5, Point(50, -50))]:
        model.basin.add(Node(node_id, point), [profile])
    model.pump.add(Node(2, Point(0, 50)), [pump.Static(flow_rate=[1.0])])
    model.outlet.add(Node(4, Point(50, 20)), [outlet.Static(flow_rate=[1.0])])
    model.link.add(model.basin[1], model.pump[2])
    model.link.add(model.pump[2], model.basin[3])
    model.link.add(model.basin[3], model.outlet[4])
    model.link.add(model.outlet[4], model.basin[5])
    # the link from Basin 1 to Pump 2 follows a watercourse through a corner of the area
    link_df = model.link.df
    link_df.loc[(link_df.from_node_id == 1), "geometry"] = LineString([(-50, 50), (-20, 0), (0, 50)])

    supply_area = box(-100, -100, 100, 10)
    positions = get_control_nodes_position_from_supply_area(model, supply_area)
    assert positions["position"].to_dict() == {4: "inflow"}


def test_reverse_of_flow_control_node_drains():
    """Outlets 2 and 4 connect Basins 1 and 3 in opposite directions, inside a supply area."""
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    profile = basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0])
    model.basin.add(Node(1, Point(0, 0)), [profile])
    model.basin.add(Node(3, Point(100, 0)), [profile])
    model.outlet.add(Node(2, Point(50, 10)), [outlet.Static(flow_rate=[1.0])])
    model.outlet.add(Node(4, Point(50, -10)), [outlet.Static(flow_rate=[1.0])])
    model.link.add(model.basin[1], model.outlet[2])
    model.link.add(model.outlet[2], model.basin[3])
    model.link.add(model.basin[3], model.outlet[4])
    model.link.add(model.outlet[4], model.basin[1])

    positions = pd.Series({2: "internal_nodes", 4: "internal_nodes"}, name="position")
    functions = add_control_functions_to_connector_nodes(
        model, positions, drain_nodes=[], supply_nodes=[], flow_control_nodes=[2], flushing_nodes={}
    )
    # a pair of flow_control nodes in opposite directions is not valid, so the reverse of Outlet 2 drains
    assert functions["function"].to_dict() == {2: "flow_control", 4: "drain"}


def test_reverse_of_drain_node_supplies():
    """Outlets 2 and 4 connect Basins 1 and 3 in opposite directions; Outlet 2 is a drain node."""
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    profile = basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0])
    model.basin.add(Node(1, Point(0, 0)), [profile])
    model.basin.add(Node(3, Point(100, 0)), [profile])
    model.outlet.add(Node(2, Point(50, 10)), [outlet.Static(flow_rate=[1.0])])
    model.outlet.add(Node(4, Point(50, -10)), [outlet.Static(flow_rate=[1.0])])
    model.link.add(model.basin[1], model.outlet[2])
    model.link.add(model.outlet[2], model.basin[3])
    model.link.add(model.basin[3], model.outlet[4])
    model.link.add(model.outlet[4], model.basin[1])

    positions = pd.Series({2: "internal_nodes", 4: "internal_nodes"}, name="position")
    functions = add_control_functions_to_connector_nodes(
        model, positions, drain_nodes=[2], supply_nodes=[], flow_control_nodes=[], flushing_nodes={}
    )
    # two drains in opposite directions are not valid, so the reverse of drain Outlet 2 supplies
    assert functions["function"].to_dict() == {2: "drain", 4: "supply"}


def test_combine_control_node_roles():
    """Roles given by hand come first; the source fills in the nodes without one."""
    supply, drain, flow_control = combine_control_node_roles(
        manual_supply_nodes=[1, 2, 2],
        manual_drain_nodes=[2, 3],
        manual_flow_control_nodes=[1],
        source_supply_nodes=[3, 4, 5],
        source_drain_nodes=[4, 6],
    )
    assert flow_control == [1]
    assert supply == [2, 4, 5]
    assert drain == [3, 6]


def test_supply_area_polygon():
    """A supply area of two parts is its largest part, or both."""
    areas = gpd.GeoDataFrame(
        {"aanvoergebied": ["a", "a"]}, geometry=[box(0, 0, 10, 10), box(20, 0, 25, 5)], crs="EPSG:28992"
    ).set_index("aanvoergebied")
    assert supply_area_polygon(areas, "a").area == pytest.approx(100.0)
    assert supply_area_polygon(areas, "a", largest_part=False).area == pytest.approx(125.0)


def capped_model(keep_pumps: bool = True) -> Model:
    """Outlet 2 only supplies, Outlet 3 drains with too low a capacity, and Outlet 4 is closed in supply.

    Pump 6 has the capacity of its pumping station in the GKW-HyDAMO package, and Pump 7 a placeholder.
    """
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    profile = basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0])
    for node_id, x in [(1, 0), (5, 100)]:
        area = basin.Area(geometry=[MultiPolygon([box(x * 20, 0, x * 20 + 2000, 1000)])])
        model.basin.add(Node(node_id, Point(x, 0)), [profile, area])
    states = ["aanvoer", "afvoer"]
    for node_id, y in [(2, 10), (3, 0), (4, -10)]:
        model.outlet.add(
            Node(node_id, Point(50, y)),
            [outlet.Static(control_state=states, flow_rate=[20.0, 2.0], max_flow_rate=[20.0, 2.0])],
        )
    for node_id, y, gkw_hydamo_flow_rate, max_flow_rate in [(6, 20, 1.0, 1.0), (7, -20, None, 100.0)]:
        model.pump.add(
            Node(node_id, Point(50, y), **{FLOW_RATE_COLUMN: gkw_hydamo_flow_rate}),
            [pump.Static(control_state=states, flow_rate=[0.0, max_flow_rate], max_flow_rate=[0.0, max_flow_rate])],
        )
    for node_id in [2, 3, 4, 6, 7]:
        connector = model.get_node(node_id)
        model.link.add(model.basin[1], connector)
        model.link.add(connector, model.basin[5])

    cap_supply_and_drain_flow_rates(
        model,
        supply_nodes=[2],
        drain_nodes=[3],
        flow_control_nodes=[],
        max_flow_rate_aanvoer={4: 0.0},
        max_flow_rate_by_node_type={"Outlet": {2: 0.5}},
        keep_pumps=keep_pumps,
    )
    return model


def test_cap_supply_and_drain_flow_rates():
    model = capped_model()
    static = model.outlet.static.df.set_index(["node_id", "control_state"])
    # Outlet 2 supplies its flow rate set by hand, and is closed in drainage
    assert static.loc[(2, "aanvoer"), ["flow_rate", "max_flow_rate"]].to_list() == [0.5, 0.5]
    assert static.loc[(2, "afvoer"), ["flow_rate", "max_flow_rate"]].to_list() == [0.0, 0.0]
    # Outlet 3 supplies at most 10 m3/s, and its design capacity in drainage is raised to at least 10 m3/s
    assert static.loc[(3, "aanvoer"), ["flow_rate", "max_flow_rate"]].to_list() == [10.0, 10.0]
    assert static.loc[(3, "afvoer"), ["flow_rate", "max_flow_rate"]].to_list() == [2.0, 10.0]
    # Outlet 4 is closed in supply
    assert static.loc[(4, "aanvoer"), ["flow_rate", "max_flow_rate"]].to_list() == [0.0, 0.0]
    # Pump 6 keeps the capacity of the package, and Pump 7 its own
    pump_static = model.pump.static.df.set_index(["node_id", "control_state"])
    assert pump_static.loc[(6, "afvoer"), "max_flow_rate"] == 1.0
    assert pump_static.loc[(7, "afvoer"), "max_flow_rate"] == 100.0


def test_cap_supply_and_drain_flow_rates_placeholder_pumps():
    """Without `keep_pumps`, Pump 7 gets its design capacity instead of its placeholder, and keeps it."""
    model = capped_model(keep_pumps=False)
    pump_static = model.pump.static.df.set_index(["node_id", "control_state"])
    assert pump_static.loc[(6, "afvoer"), "max_flow_rate"] == 1.0
    assert 0 < pump_static.loc[(7, "afvoer"), "max_flow_rate"] < AFVOER_MIN_MAX_FLOW_RATE
