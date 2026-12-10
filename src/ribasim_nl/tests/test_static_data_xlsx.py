import warnings

import geopandas as gpd
import numpy as np
import pandas as pd
from ribasim import Node
from ribasim.nodes import basin, outlet
from ribasim_nl.parametrization.node_table import populate_function_column
from ribasim_nl.parametrization.static_data_xlsx import upstream_peilgebied_levels
from shapely.geometry import LineString, Point, box

from ribasim_nl import Model


def test_upstream_peilgebied_levels():
    """Outlet 2 is 100 m from Basin 1, Outlet 4 10 m from Basin 3; the peilgebieden lie side by side along x."""
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    profile = basin.Profile(level=[0.0, 1.0], area=[100.0, 100.0])
    model.basin.add(Node(1, Point(0, 0)), [profile])
    model.basin.add(Node(3, Point(90, 0)), [profile])
    model.outlet.add(Node(2, Point(100, 0)), [outlet.Static(flow_rate=[1.0])])
    model.outlet.add(Node(4, Point(100, 10)), [outlet.Static(flow_rate=[1.0])])
    model.link.add(model.basin[1], model.outlet[2])
    model.link.add(model.basin[3], model.outlet[4])
    link_df = model.link.df
    link_df.loc[link_df.from_node_id == 3, "geometry"] = LineString([(90, 10), (100, 10)])
    peilgebieden = gpd.GeoDataFrame(
        {"level": [1.0, 2.0, np.nan]},
        geometry=[box(-10, -20, 60, 20), box(60, -20, 95, 20), box(95, -20, 200, 20)],
        crs="EPSG:28992",
    )

    levels = upstream_peilgebied_levels(model, [2, 4], peilgebieden, distance=30)
    # 30 m before Outlet 2 lies in the second peilgebied; the link to Outlet 4 starts in the second one too
    assert levels.to_dict() == {2: 2.0, 4: 2.0}
    levels = upstream_peilgebied_levels(model, [2, 4], peilgebieden, distance=50)
    assert levels.to_dict() == {2: 1.0, 4: 2.0}
    # 2 m before the Outlets lies in the third peilgebied, of which the level is unknown
    levels = upstream_peilgebied_levels(model, [2, 4], peilgebieden, distance=2)
    assert levels.isna().all()
    # outside all peilgebieden
    levels = upstream_peilgebied_levels(model, [2], peilgebieden.iloc[:1], distance=30)
    assert levels.isna().all()
    # peilgebieden in RD with NAP heights, EPSG:7415, have the same horizontal coordinates, without a CRS mismatch
    peilgebieden_nap = peilgebieden.set_crs("EPSG:7415", allow_override=True)
    with warnings.catch_warnings():
        warnings.simplefilter("error", UserWarning)
        levels = upstream_peilgebied_levels(model, [2, 4], peilgebieden_nap, distance=30)
    assert levels.to_dict() == {2: 2.0, 4: 2.0}


def test_populate_function_column(tmp_path):
    """The function of the category of a node in the defaults sheet, inlet or outlet, is supply or drain."""
    model = Model(starttime="2020-01-01", endtime="2021-01-01", crs="EPSG:28992")
    for node_id, key in ((1, "a"), (2, "b"), (3, "c")):
        model.outlet.add(Node(node_id, Point(node_id, 0), meta_key=key), [outlet.Static(flow_rate=[1.0])])
    static_data_xlsx = tmp_path / "static_data.xlsx"
    with pd.ExcelWriter(static_data_xlsx) as writer:
        pd.DataFrame({"key": ["a", "b"], "categorie": ["Inlaat", "Uitlaat"]}).to_excel(
            writer, sheet_name="Outlet", index=False
        )
        pd.DataFrame({"function": ["inlet", "outlet"]}, index=["Inlaat", "Uitlaat"]).to_excel(
            writer, sheet_name="defaults"
        )
    populate_function_column(model, "Outlet", static_data_xlsx)
    assert model.node.df["meta_function"][[1, 2]].tolist() == ["supply", "drain"]
    assert pd.isna(model.node.df.at[3, "meta_function"])
