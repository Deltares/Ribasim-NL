import datetime

import pytest
from ribasim import Node
from ribasim.nodes import basin, level_boundary, manning_resistance, outlet
from ribasim_nl.ribasim_parametrization import (
    reassign_level_boundaries,
    set_dynamic_level_boundaries,
    set_static_level_boundaries,
    update_meta,
)
from shapely.geometry import Point

from ribasim_nl import Model


@pytest.fixture
def model() -> Model:
    """A Basin and three LevelBoundaries with a level time series."""
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    model.basin.add(Node(1, Point(0, 0)), [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0])])
    for node_id in (2, 3, 4):
        model.level_boundary.add(Node(node_id, Point(node_id, 0)), [level_boundary.Static(level=[0.0])])
    model.level_boundary.static.df = None
    time = [datetime.datetime(2020, 1, 1), datetime.datetime(2020, 6, 1)]
    set_dynamic_level_boundaries(model, time, [-2.3456, 10.0])
    return model


def test_set_static_level_boundaries(model):
    set_static_level_boundaries(model, [2, 4], level=0.0)

    assert model.level_boundary.static.df[["node_id", "level"]].to_numpy().tolist() == [[2, 0.0], [4, 0.0]]
    assert model.level_boundary.time.df["node_id"].unique().tolist() == [3]

    # overwrite an existing static level, and drop the time table once it is empty
    set_static_level_boundaries(model, [3, 4], level=-0.4)
    assert model.level_boundary.static.df[["node_id", "level"]].to_numpy().tolist() == [
        [2, 0.0],
        [3, -0.4],
        [4, -0.4],
    ]
    assert model.level_boundary.time.df is None


def test_set_static_level_boundaries_not_level_boundary(model):
    with pytest.raises(AssertionError, match="Not LevelBoundary nodes"):
        set_static_level_boundaries(model, [1], level=0.0)


def test_reassign_level_boundaries():
    """A LevelBoundary with an outflow and an inflow becomes one LevelBoundary per connector, named after both."""
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    model.level_boundary.add(Node(1, Point(0, 0), meta_key="eem"), [level_boundary.Static(level=[-0.1])])
    model.outlet.add(Node(2, Point(100, 0), meta_key="out"), [outlet.Static(flow_rate=[1.0])])
    model.outlet.add(Node(3, Point(0, 100)), [outlet.Static(flow_rate=[1.0])])
    model.basin.add(Node(4, Point(100, 100)), [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0])])
    model.link.add(model.level_boundary[1], model.outlet[2])
    model.link.add(model.outlet[2], model.basin[4])
    model.link.add(model.basin[4], model.outlet[3])
    model.link.add(model.outlet[3], model.level_boundary[1])

    reassign_level_boundaries(model, [1])

    nodes = model.level_boundary.node.df
    assert 1 not in nodes.index and len(nodes) == 2
    flow = model.link.df
    (from_boundary,) = flow.loc[flow.to_node_id == 2, "from_node_id"]
    (to_boundary,) = flow.loc[flow.from_node_id == 3, "to_node_id"]
    # 50 m east of their connector, with the level of the boundary they replace
    assert nodes.at[from_boundary, "geometry"].equals(Point(150, 0))
    assert nodes.at[to_boundary, "geometry"].equals(Point(50, 100))
    assert (model.level_boundary.static.df.level == -0.1).all()
    # named after the key of the boundary and of their connector, or its ID without a key
    assert model.node.df.at[from_boundary, "name"] == "Boundary eem - out"
    assert model.node.df.at[to_boundary, "name"] == "Boundary eem - 3"


def test_update_meta():
    """The Basins get the category of their state and the authority, and other nodes keep their category."""
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    model.basin.add(
        Node(1, Point(0, 0), meta_categorie="doorgaand"),
        [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]), basin.State(level=[0.5], meta_categorie=["bergend"])],
    )
    model.manning_resistance.add(
        Node(2, Point(1, 0), meta_categorie="bergend"),
        [manning_resistance.Static(length=[10.0], manning_n=[0.04], profile_width=[1.0], profile_slope=[1.0])],
    )
    update_meta(model, "Delfland")
    nodes = model.node.df
    assert nodes.loc[[1, 2], "meta_categorie"].tolist() == ["bergend", "bergend"]
    assert nodes.at[1, "meta_waterbeheerder"] == "Delfland"
