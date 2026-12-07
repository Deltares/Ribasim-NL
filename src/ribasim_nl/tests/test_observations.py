import geopandas as gpd
import pandas as pd
import pytest
from ribasim import Node
from ribasim.nodes import basin, observation, outlet
from ribasim_nl.keys import NodeKey
from ribasim_nl.observations import (
    LinkEnd,
    _combine_pumps,
    _keys,
    _points,
    _signs,
    _strings,
    add_observation_nodes,
    link_observations,
)
from shapely.geometry import Point

from ribasim_nl import Model


def test_parse_cells():
    assert _points("[<POINT (1.5 2)>, <POINT (-3 4e+05)>]") == [Point(1.5, 2), Point(-3, 4e5)]
    assert _strings("['Basin', 'Pump']") == ["Basin", "Pump"]


def test_signs():
    assert _signs(float("nan"), 1) == [1]
    assert _signs(float("nan"), 2) is None
    assert _signs("negatief_maken", 1) == [1]
    assert _signs("optellen", 3) == [1, 1, 1]
    assert _signs("link1+link2", 2) == [1, 1]
    assert _signs("link1-link2", 2) == [1, -1]
    assert _signs("link2-link1", 2) == [-1, 1]
    assert _signs("link1+link2+link3+link4-link5+link6", 6) == [1, 1, 1, 1, -1, 1]
    # each link once
    assert _signs("link1-link2", 3) is None
    assert _signs("link1-link1", 2) is None
    assert _signs("link1*link2", 2) is None


def test_add_observation_nodes():
    """Basin 1 -> Outlet 2 -> Junction 4 -> Basin 5, and Basin 1 -> Outlet 3 -> Junction 4."""
    model = Model(starttime="2020-01-01", endtime="2020-01-03", crs="EPSG:28992")
    for node_id, x in ((1, 0), (5, 30)):
        model.basin.add(
            Node(node_id, Point(x, 0)), [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]), basin.State(level=[0.5])]
        )
    for node_id, y in ((2, 1), (3, -1)):
        model.outlet.add(Node(node_id, Point(10, y)), [outlet.Static(flow_rate=[1.0])])
    model.junction.add(Node(4, Point(20, 0)))
    for from_node, to_node in (
        (model.basin[1], model.outlet[2]),
        (model.basin[1], model.outlet[3]),
        (model.outlet[2], model.junction[4]),
        (model.outlet[3], model.junction[4]),
        (model.junction[4], model.basin[5]),
    ):
        model.link.add(from_node, to_node)

    def end(y: float) -> LinkEnd:
        return LinkEnd("Outlet", Point(10.5, y), "Basin", True)

    coupling = gpd.GeoDataFrame(
        {
            "MeetreeksC": ["outlet", "sum", "elders", "netto", "gemaal"],
            "Aan/Af": ["Aanvoer", "Afvoer", "Afvoer", "Afvoer", "Afvoer"],
            "negate": [True, False, False, False, False],
            "ends": [
                [end(1)],
                [end(1), end(-1)],
                [LinkEnd("Outlet", Point(100, 0), "Basin", True)],
                None,
                # a Pump in the koppeltabel that is an Outlet in the model
                [LinkEnd("Pump", Point(10.5, -1), "Basin", True)],
            ],
            "signs": [[1], [1, 1], [1], None, [1]],
            "koppeling": ["", "", "", "combines 2 links with link1*link2", ""],
            "series": [["outlet"], ["sum"], ["elders"], ["netto"], ["gemaal"]],
        },
        geometry=[Point(12, 3), Point(20, 1), Point(100, 0), Point(50, 0), Point(12, -3)],
        crs="EPSG:28992",
    )
    time = pd.date_range("2019-12-31", "2020-01-04", name="time")
    measurements = {
        "Aanvoer": pd.DataFrame({"outlet": [1.0, 2.0, None, 4.0, 5.0]}, index=time),
        "Afvoer": pd.DataFrame({"sum": 1.0, "elders": 1.0, "netto": 1.0}, index=time),
    }

    model = add_observation_nodes(model, coupling, measurements)
    # all series get an Observation node at the measurement location, also when it cannot be linked
    observations = model.node.df[model.node.df["node_type"] == "Observation"]
    assert observations["name"].tolist() == ["outlet", "sum", "elders", "netto", "gemaal"]
    assert observations.geometry.iloc[0].equals(Point(12, 3))
    links = model.link.df[model.link.df["link_type"] == "observation"]
    observed = dict(zip(links["from_node_id"].map(observations["name"]), links["to_node_id"], strict=True))
    # the sum of both outlets is the flow of the Junction that collects them
    assert observed == {"outlet": 2, "sum": 4, "gemaal": 3}
    assert observations["meta_koppeling"].tolist() == [
        "",
        "",
        "0 Outlet nodes at the location in the koppeltabel",
        "combines 2 links with link1*link2",
        "",
    ]
    # measurements in the model period, with the sign of the flow_rate
    time_df = model.observation.time.df
    first = time_df[time_df["node_id"] == observations.index[0]]
    assert first["variable"].unique().tolist() == ["flow_rate"]
    assert first["time"].tolist() == [pd.Timestamp("2020-01-01"), pd.Timestamp("2020-01-03")]
    assert first["value"].tolist() == [-2.0, -4.0]


def test_observe_node_by_key():
    """An Outlet that is moved to its structure, 40 m from where the koppeltabel knows it, is found by its key."""
    model = Model(starttime="2020-01-01", endtime="2020-01-03", crs="EPSG:28992")
    for node_id, x in ((1, 0), (4, 100)):
        model.basin.add(
            Node(node_id, Point(x, 0), meta_key=f"P{node_id}"),
            [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]), basin.State(level=[0.5])],
        )
    # Outlet 3 is nearer to the location in the koppeltabel than Outlet 2, which has the key
    model.outlet.add(Node(2, Point(50, 40), meta_key="KST-2"), [outlet.Static(flow_rate=[1.0])])
    model.outlet.add(Node(3, Point(50, 20), meta_key="KST-3"), [outlet.Static(flow_rate=[1.0])])
    for node_id in (2, 3):
        model.link.add(model.basin[1], model.outlet[node_id])
        model.link.add(model.outlet[node_id], model.basin[4])

    def coupling(key: NodeKey) -> gpd.GeoDataFrame:
        return gpd.GeoDataFrame(
            {
                "MeetreeksC": ["stuw"],
                "Aan/Af": ["Afvoer"],
                "negate": [False],
                "ends": [[LinkEnd("Outlet", Point(50, 0), "Basin", True, key)]],
                "signs": [[1]],
                "koppeling": [""],
                "series": [["stuw"]],
            },
            geometry=[Point(50, 45)],
            crs="EPSG:28992",
        )

    measurements = {"Afvoer": pd.DataFrame({"stuw": 1.0}, index=pd.date_range("2020-01-01", "2020-01-03", name="time"))}

    def observed(model: Model) -> list[int]:
        return model.link.df.loc[model.link.df["link_type"] == "observation", "to_node_id"].tolist()

    key = NodeKey("Rijnland", "KST-2")
    assert observed(
        add_observation_nodes(model.model_copy(deep=True), coupling(key), measurements, own="Rijnland")
    ) == [2]
    # a node of another water authority is in another model
    other = add_observation_nodes(
        model.model_copy(deep=True), coupling(NodeKey("Delfland", "KST-2")), measurements, own="Rijnland"
    )
    assert observed(other) == []
    assert other.node.df["meta_koppeling"].dropna().tolist() == ["Delfland node 'KST-2' is in another model"]
    # in a model of several water authorities, the key is that of a node of its water authority
    model.node.df["meta_waterbeheerder"] = "Rijnland"
    assert observed(add_observation_nodes(model.model_copy(deep=True), coupling(key), measurements)) == [2]
    missing = add_observation_nodes(model, coupling(NodeKey("Rijnland", "KST-9")), measurements)
    assert observed(missing) == []
    assert missing.node.df["meta_koppeling"].dropna().tolist() == ["no Rijnland node 'KST-9'"]


def test_keys():
    assert _keys('[["Rijnland", "KGM-1"], null]', 2) == [NodeKey("Rijnland", "KGM-1"), None]
    assert _keys(float("nan"), 2) == [None, None]


def test_combine_pumps():
    """The series of the pumps of a pumping station become one series of the station, in the place of its first."""

    def row(name: str, aan_af: str = "Afvoer", key: str = "KGM1") -> dict:
        ends = [LinkEnd("Pump", Point(0, 0), "Basin", True, NodeKey("AmstelGooienVecht", key))]
        return {
            "MeetreeksC": name,
            "Aan/Af": aan_af,
            "negate": False,
            "ends": ends,
            "signs": [1],
            "koppeling": "",
            "series": [name],
        }

    rows = [row("stuw"), row("KGM1_P001"), row("KGM2_P001", key="KGM2"), row("KGM1_P002_TPI"), row("KGM1_P003")]
    combined = _combine_pumps([*rows, row("KGM1_P001", "Aanvoer")])
    assert [(r["MeetreeksC"], r["Aan/Af"], r["series"]) for r in combined] == [
        ("stuw", "Afvoer", ["stuw"]),
        ("KGM1", "Afvoer", ["KGM1_P001", "KGM1_P002_TPI", "KGM1_P003"]),
        # a station with one measured pump keeps the name of its series
        ("KGM2_P001", "Afvoer", ["KGM2_P001"]),
        ("KGM1_P001", "Aanvoer", ["KGM1_P001"]),
    ]
    assert combined[1]["ends"] == rows[1]["ends"]
    # the pumps of a station are coupled to the same links
    with pytest.raises(AssertionError, match="differ in ends"):
        _combine_pumps([row("KGM1_P001"), row("KGM1_P002", key="KGM2")])


def test_add_observation_nodes_sum(caplog: pytest.LogCaptureFixture) -> None:
    """A series of a pumping station is the sum of its pumps, on the days that any of them is measured."""
    model = Model(starttime="2020-01-01", endtime="2020-01-04", crs="EPSG:28992")
    for node_id, x in ((1, 0), (3, 20)):
        model.basin.add(
            Node(node_id, Point(x, 0)), [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]), basin.State(level=[0.5])]
        )
    model.outlet.add(Node(2, Point(10, 0), meta_key="KGM1"), [outlet.Static(flow_rate=[1.0])])
    model.link.add(model.basin[1], model.outlet[2])
    model.link.add(model.outlet[2], model.basin[3])

    end = LinkEnd("Outlet", Point(10, 0), "Basin", True, NodeKey("Waterschap", "KGM1"))
    coupling = gpd.GeoDataFrame(
        {
            "MeetreeksC": ["KGM1", "dicht"],
            "Aan/Af": ["Afvoer", "Afvoer"],
            "negate": [False, False],
            "ends": [[end], [end]],
            "signs": [[1], [1]],
            "koppeling": ["", ""],
            "series": [["KGM1_P001", "KGM1_P002"], ["dicht"]],
        },
        geometry=[Point(10, 1), Point(10, -1)],
        crs="EPSG:28992",
    )
    time = pd.date_range("2020-01-01", "2020-01-04", name="time")
    measured = {
        "KGM1_P001": [1.0, None, 1.0, None],
        "KGM1_P002": [None, None, 2.0, 0.5],
        "dicht": [0.0, 0.01, -0.01, 0.0],
    }
    measurements = {"Aanvoer": pd.DataFrame(index=time), "Afvoer": pd.DataFrame(measured, index=time)}

    with caplog.at_level("WARNING", logger="ribasim_nl.observations"):
        model = add_observation_nodes(model, coupling, measurements, own="Waterschap")
    time_df = model.observation.time.df
    (station,) = model.node.df.index[model.node.df["name"] == "KGM1"]
    values = time_df[time_df["node_id"] == station].set_index("time")["value"]
    assert values.to_dict() == {time[0]: 1.0, time[2]: 3.0, time[3]: 0.5}
    # only the series that is 0 over the run gives a warning
    assert [r.getMessage() for r in caplog.records] == [
        "The measured flow of dicht is 0 over the run, at most 0.01 m3/s"
    ]


def basin_tree_model(towards_basin: bool) -> Model:
    """A Basin tree in which Junction 6 carries the inflow of Outlet 2 minus the outflow of Outlet 3.

    Basin 8 -> Outlet 2 -> Junction 6 -> Outlet 3 -> Basin 9, with Junction 6 - Junction 5 -> Basin 1, and
    Basin 10 -> Outlet 4 -> Junction 5. The link between the Junctions points to Basin 1 if `towards_basin`.
    """
    model = Model(starttime="2020-01-01", endtime="2020-01-03", crs="EPSG:28992")
    for node_id, x, y in ((1, 0, 0), (8, 40, 10), (9, 40, -10), (10, 20, 20)):
        model.basin.add(
            Node(node_id, Point(x, y)),
            [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]), basin.State(level=[0.5])],
        )
    for node_id, x, y in ((2, 30, 5), (3, 30, -5), (4, 20, 10)):
        model.outlet.add(Node(node_id, Point(x, y)), [outlet.Static(flow_rate=[1.0])])
    model.junction.add(Node(5, Point(10, 0)))
    model.junction.add(Node(6, Point(20, 0)))
    between = (model.junction[6], model.junction[5]) if towards_basin else (model.junction[5], model.junction[6])
    for from_node, to_node in (
        (model.basin[8], model.outlet[2]),
        (model.outlet[2], model.junction[6]),
        (model.junction[6], model.outlet[3]),
        (model.outlet[3], model.basin[9]),
        between,
        (model.junction[5], model.basin[1]),
        (model.basin[10], model.outlet[4]),
        (model.outlet[4], model.junction[5]),
    ):
        model.link.add(from_node, to_node)
    return model


def net_flow_coupling(signs: list[int]) -> gpd.GeoDataFrame:
    """A series of the flow of Outlet 2 into Basin 1 and of Basin 1 into Outlet 3, with `signs`."""
    return gpd.GeoDataFrame(
        {
            "MeetreeksC": ["netto"],
            "Aan/Af": ["Afvoer"],
            "negate": [False],
            "ends": [
                [LinkEnd("Outlet", Point(30, 5), "Basin", False), LinkEnd("Outlet", Point(30, -5), "Basin", True)]
            ],
            "signs": [signs],
            "koppeling": [""],
            "series": [["netto"]],
        },
        geometry=[Point(25, 0)],
        crs="EPSG:28992",
    )


@pytest.mark.parametrize(
    ("towards_basin", "signs", "sign"),
    [(True, [1, -1], 1), (False, [1, -1], -1), (True, [-1, 1], -1), (False, [-1, 1], 1)],
)
def test_add_observation_nodes_net_flow(towards_basin: bool, signs: list[int], sign: int) -> None:
    """The net flow is that of the link of Junction 6 towards the Basin, in the direction of that link."""
    model = basin_tree_model(towards_basin)
    time = pd.date_range("2020-01-01", "2020-01-03", name="time")
    measurements = {"Aanvoer": pd.DataFrame(index=time), "Afvoer": pd.DataFrame({"netto": [1.0, 2.0, 3.0]}, index=time)}
    model = add_observation_nodes(model, net_flow_coupling(signs), measurements)
    links = model.link.df[model.link.df["link_type"] == "observation"]
    assert links["to_node_id"].tolist() == [6]
    assert model.observation.time.df["value"].tolist() == [sign * 1.0, sign * 2.0, sign * 3.0]

    # with Outlet 4, Junction 5 combines the inflows minus the outflow, but not the other way around
    for signs, observed in (([1, 1, -1], [5]), ([-1, 1, -1], [])):
        coupling = net_flow_coupling(signs)
        coupling.at[0, "ends"] = [LinkEnd("Outlet", Point(20, 10), "Basin", False), *coupling.at[0, "ends"]]
        model = add_observation_nodes(basin_tree_model(towards_basin), coupling, measurements)
        links = model.link.df[model.link.df["link_type"] == "observation"]
        assert links["to_node_id"].tolist() == observed
    assert model.node.df["meta_koppeling"].dropna().tolist() == ["no Junction combines exactly its 3 links"]


def test_link_observations(monkeypatch: pytest.MonkeyPatch) -> None:
    """An Observation that was not linked yet is linked, and its values get the sign of the observed flow rate."""
    model = basin_tree_model(towards_basin=False)
    model.observation.add(
        Node(7, Point(25, 0), name="netto", meta_aan_af="Afvoer", meta_koppeling="not linked yet"),
        [observation.Time(time=["2020-01-01", "2020-01-02"], variable="flow_rate", value=[1.0, 2.0])],
    )
    monkeypatch.setattr("ribasim_nl.observations.read_coupling", lambda authority: net_flow_coupling([1, -1]))
    model = link_observations(model, "Waterschap")
    links = model.link.df[model.link.df["link_type"] == "observation"]
    assert links[["from_node_id", "to_node_id"]].values.tolist() == [[7, 6]]
    assert model.observation.time.df["value"].tolist() == [-1.0, -2.0]
    assert model.node.df.at[7, "meta_koppeling"] == ""


def test_link_observations_combine(monkeypatch: pytest.MonkeyPatch) -> None:
    """Outlets 2 and 3 meet at their Basin, so they get a Junction of their own to observe their net flow on."""
    model = Model(starttime="2020-01-01", endtime="2020-01-03", crs="EPSG:28992")
    for node_id, x, y in ((1, 0, 0), (8, 40, 10), (9, 40, -10)):
        model.basin.add(
            Node(node_id, Point(x, y)),
            [basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0]), basin.State(level=[0.5])],
        )
    for node_id, y in ((2, 5), (3, -5)):
        model.outlet.add(Node(node_id, Point(30, y)), [outlet.Static(flow_rate=[1.0])])
    for from_node, to_node in (
        (model.basin[8], model.outlet[2]),
        (model.outlet[2], model.basin[1]),
        (model.basin[1], model.outlet[3]),
        (model.outlet[3], model.basin[9]),
    ):
        model.link.add(from_node, to_node)
    model.observation.add(
        Node(7, Point(25, 0), name="netto", meta_aan_af="Afvoer", meta_koppeling="not linked yet"),
        [observation.Time(time=["2020-01-01", "2020-01-02"], variable="flow_rate", value=[1.0, 2.0])],
    )

    # a series that adds both flows cannot be the flow of one Junction, as one flows in and the other out
    monkeypatch.setattr("ribasim_nl.observations.read_coupling", lambda authority: net_flow_coupling([1, 1]))
    model = link_observations(model, "Waterschap", combine=True)
    assert (model.link.df["link_type"] == "observation").sum() == 0
    assert (model.node.df["node_type"] == "Junction").sum() == 0

    monkeypatch.setattr("ribasim_nl.observations.read_coupling", lambda authority: net_flow_coupling([1, -1]))
    model = link_observations(model, "Waterschap")
    assert model.node.df.at[7, "meta_koppeling"] == "no Junction combines exactly its 2 links"
    model = link_observations(model, "Waterschap", combine=True)
    (junction_id,) = model.node.df.index[model.node.df["node_type"] == "Junction"]
    links = model.link.df[model.link.df["link_type"] == "observation"]
    assert links[["from_node_id", "to_node_id"]].values.tolist() == [[7, junction_id]]
    # the Junction is on the link of Outlet 2, which flows into the Basin, like the flow of the Junction
    pairs = set(model.link.df[model.link.df["link_type"] == "flow"].set_index(["from_node_id", "to_node_id"]).index)
    assert pairs == {(8, 2), (2, junction_id), (junction_id, 1), (junction_id, 3), (3, 9)}
    assert model.observation.time.df["value"].tolist() == [1.0, 2.0]
    assert model.node.df.at[7, "meta_koppeling"] == ""
