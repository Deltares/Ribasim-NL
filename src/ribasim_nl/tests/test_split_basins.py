import geopandas as gpd
import pytest
from ribasim import Node
from ribasim.nodes import basin, outlet
from ribasim_nl.split_basins import SplitBasins, is_split_part, split_part_key
from shapely.geometry import Point, Polygon, box

from ribasim_nl import Model


def test_split_part_key():
    assert split_part_key("PBH0248142", 1) == "PBH0248142/1"
    assert is_split_part(split_part_key("PBH0248142", 1))
    # keys from the source data can hold a slash as well
    assert not is_split_part("Steenenmuur/ Bevert_dummy_id_12")
    assert not is_split_part("bergend:PBH0248142")
    assert not is_split_part(None)


@pytest.mark.parametrize(
    "west",
    [
        box(0, 0, 1000, 40),
        # the same face, with a vertex that the east half lacks, a nanometre off it, as in Stolpen, see #1127
        Polygon([(0, 0), (1000, 0), (1000 - 1e-9, 17), (1000, 40), (0, 40)]),
        Polygon([(0, 0), (1000, 0), (1000 + 1e-9, 17), (1000, 40), (0, 40)]),
    ],
)
def test_split_basins(tmp_path, west: Polygon):
    # a canal of 2 km by 40 m, with an Outlet at its east end, split in two halves
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    canal = box(0, 0, 2000, 40)
    model.basin.add(
        Node(1, Point(1000, 20), meta_key="boezem"),
        [basin.Profile(level=[0.0, 2.0], area=[80000.0, 80000.0]), basin.Area(geometry=[canal])],
    )
    model.outlet.add(Node(2, Point(2100, 20), meta_key="sluis"), [outlet.Static(flow_rate=[1.0])])
    model.basin.add(Node(3, Point(2200, 20), meta_key="polder"), [basin.Profile(level=[0.0, 2.0], area=[1e4, 1e4])])
    model.link.add(model.basin[1], model.outlet[2])
    model.link.add(model.outlet[2], model.basin[3])
    parts_path = tmp_path / "parts.gpkg"
    gpd.GeoDataFrame(geometry=[west, box(1000, 0, 2000, 40)], crs=28992).to_file(parts_path)

    model = SplitBasins(model=model, splitted_basin_path=parts_path, basin_node_id_to_split=1).run()

    node_df = model.node.df
    assert 1 not in node_df.index
    part_ids = node_df.index[node_df["meta_key"].isin(["boezem/1", "boezem/2"])]
    assert len(part_ids) == 2
    # the Outlet drains the east half
    link_df = model.link.df
    (east,) = node_df.index[node_df["meta_key"] == "boezem/2"]
    assert link_df.loc[link_df.to_node_id == 2, "from_node_id"].to_list() == [east]
    # one ManningResistance on the shared face, marked to get the width of the water along its links
    static_df = model.manning_resistance.static.df
    assert len(static_df) == 1
    assert static_df["meta_profile_source"].to_list() == ["default"]
    (mr_id,) = static_df["node_id"]
    assert node_df.at[mr_id, "geometry"].distance(Point(1000, 20)) < 0.01
