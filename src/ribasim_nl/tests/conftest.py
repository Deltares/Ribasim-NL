from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from ribasim import Node
from ribasim.nodes import basin, discrete_control, flow_demand, level_boundary, observation, outlet
from ribasim_nl.goodness_of_fit import MIN_COMPARED_DAYS
from shapely.geometry import MultiPolygon, Point, box

from ribasim_nl import Model


@pytest.fixture
def observed() -> pd.Series:
    """A seasonal discharge, measured on just enough days to be compared."""
    time = pd.date_range("2020-01-01", periods=MIN_COMPARED_DAYS + 1, name="time")
    return pd.Series(2.0 + np.sin(np.arange(len(time)) * 2 * np.pi / 365), index=time)


@pytest.fixture
def observation_run(tmp_path: Path, observed: pd.Series) -> tuple[Path, Path]:
    """The database and results directory of a model with Observations of a Basin level and of an Outlet flow rate.

    Basin 1 -> Outlet 2 -> LevelBoundary 3, observed by Observation 4 (flow rate) and 5 (level of Basin 1),
    and Observation 6 without a link. All measure `observed`, as discharge; the simulated flow rate of the Outlet
    equals it, and the level of Basin 1 is 0.5 m higher.
    """
    time = observed.index
    model = Model(starttime=time[0], endtime=time[-1], crs="EPSG:28992")
    model.basin.add(
        Node(1, Point(0, 0)), [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]), basin.State(level=[0.5])]
    )
    model.outlet.add(Node(2, Point(10, 0)), [outlet.Static(flow_rate=[1.0])])
    model.level_boundary.add(Node(3, Point(20, 0)), [level_boundary.Static(level=[0.0])])
    model.link.add(model.basin[1], model.outlet[2])
    model.link.add(model.outlet[2], model.level_boundary[3])
    for node_id, name, variable in ((4, "afvoer", "flow_rate"), (5, "peil", "level"), (6, "los", "flow_rate")):
        model.observation.add(
            Node(node_id, Point(10, 5 * node_id), name=name, meta_aan_af="Afvoer"),
            [observation.Time(time=time, variable=variable, value=observed.to_numpy())],
        )
    model.link.add(model.observation[4], model.outlet[2])
    model.link.add(model.observation[5], model.basin[1])
    toml_path = tmp_path / "model.toml"
    model.write(toml_path)

    results_dir = tmp_path / "results"
    results_dir.mkdir()
    link = model.link.df
    flow_links = link.index[link["link_type"] == "flow"].to_numpy()
    # the inflow of the Outlet differs from its outflow
    flow_rate = np.column_stack([2 * observed.to_numpy(), observed.to_numpy()])
    xr.Dataset({"flow_rate": (("time", "link_id"), flow_rate)}, coords={"time": time, "link_id": flow_links}).to_netcdf(
        results_dir / "flow.nc"
    )
    xr.Dataset(
        {"level": (("time", "node_id"), (observed.to_numpy() + 0.5)[:, None], {"units": "m"})},
        coords={"time": time, "node_id": [1]},
    ).to_netcdf(results_dir / "basin.nc")
    return toml_path.parent / "input/database.gpkg", results_dir


@pytest.fixture
def lock_model() -> Model:
    """A canal with a lock that has a FlowDemand, and a spuisluis that holds the canal at its target level 1.0 m.

    Basin 1 -> Outlet 2 (lock, FlowDemand 5, stops at the target level) -> LevelBoundary 3
    Basin 1 -> Outlet 4 (spuisluis, DiscreteControl 6 on the level of Basin 1, stops 2.5 cm lower) -> LevelBoundary 3
    """
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    model.basin.add(
        Node(1, Point(0, 0)), [basin.Profile(level=[0.0, 2.0], area=[100.0, 100.0]), basin.State(level=[1.0])]
    )
    model.outlet.add(Node(2, Point(10, 5)), [outlet.Static(flow_rate=[3.5], min_upstream_level=[1.0])])
    model.level_boundary.add(Node(3, Point(20, 0)), [level_boundary.Static(level=[0.0])])
    model.outlet.add(
        Node(4, Point(10, -5)),
        [outlet.Static(control_state=["aanvoer", "afvoer"], flow_rate=[0.0, 100.0], min_upstream_level=[0.975, 0.975])],
    )
    model.flow_demand.add(Node(5, Point(10, 15)), [flow_demand.Static(demand=[3.5], demand_priority=[1])])
    model.discrete_control.add(
        Node(6, Point(10, -15)),
        [
            discrete_control.Variable(listen_node_id=[1], variable=["level"], compound_variable_id=[1]),
            discrete_control.Condition(
                threshold_high=[1.025], threshold_low=[0.975], compound_variable_id=[1], condition_id=[1]
            ),
            discrete_control.Logic(truth_state=["F", "T"], control_state=["aanvoer", "afvoer"]),
        ],
    )
    for from_node, to_node in (
        (model.basin[1], model.outlet[2]),
        (model.outlet[2], model.level_boundary[3]),
        (model.basin[1], model.outlet[4]),
        (model.outlet[4], model.level_boundary[3]),
        (model.flow_demand[5], model.outlet[2]),
        (model.discrete_control[6], model.outlet[4]),
    ):
        model.link.add(from_node, to_node)
    return model


@pytest.fixture
def coupled_inlet_model() -> Model:
    """An inlet of authority A into a Basin of authority B, as `koppelen` couples it, with the control of A.

    Basin 1 (A) -> Outlet 2 (A) -> Basin 3 (B), DiscreteControl 4 (A) listens to Basin 3 and controls Outlet 2. The
    thresholds are those of the LevelBoundary at -0.42 m that Basin 3 replaced, its target level is -0.61 m.
    """
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    for node_id, x, target in ((1, 0, -0.42), (3, 2000, -0.61)):
        model.basin.add(
            Node(node_id, Point(x, 0)),
            [
                basin.Profile(level=[-3.0, 1.0], area=[1000.0, 1000.0]),
                basin.State(level=[target]),
                basin.Area(geometry=[MultiPolygon([box(x - 500, -500, x + 500, 500)])], meta_streefpeil=[target]),
            ],
        )
    model.outlet.add(
        Node(2, Point(1000, 0)),
        [
            outlet.Static(
                control_state=["aanvoer", "afvoer"],
                flow_rate=[5.0, 0.0],
                max_flow_rate=[5.0, 0.0],
                min_upstream_level=[-0.46, -0.42],
                max_downstream_level=[np.inf, np.inf],
            )
        ],
    )
    model.discrete_control.add(
        Node(4, Point(1000, 100), name="inlaat: -0.42/-0.42 [m+NAP]"),
        [
            discrete_control.Variable(compound_variable_id=[1], listen_node_id=[3], variable=["level"], weight=[1.0]),
            discrete_control.Condition(
                compound_variable_id=[1], condition_id=[1], threshold_low=[-0.445], threshold_high=[-0.395]
            ),
            discrete_control.Logic(truth_state=["F", "T"], control_state=["aanvoer", "afvoer"]),
        ],
    )
    model.link.add(model.basin[1], model.outlet[2])
    model.link.add(model.outlet[2], model.basin[3], meta_from_authority="A", meta_to_authority="B")
    model.link.add(model.discrete_control[4], model.outlet[2])
    model.node.df["meta_waterbeheerder"] = model.node.df.index.map({1: "A", 2: "A", 3: "B", 4: "A"})
    return model
