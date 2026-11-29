# %%
from typing import cast

import geopandas as gpd
import pandas as pd
from ribasim import Node
from ribasim.nodes import basin, level_boundary, manning_resistance, outlet
from ribasim_nl.lumping.gkw_hydamo import read_authority
from ribasim_nl.sanitize_node_table import sanitize_node_table
from shapely.geometry import LineString, Point

from ribasim_nl import CloudStorage, Model, NetworkValidator

cloud = CloudStorage()
authority = "DeDommel"
short_name = "dommel"
run_model = False
ribasim_dir = cloud.joinpath(authority, "modellen", f"{authority}_2024_6_3")
ribasim_toml = ribasim_dir / "model.toml"

areas_gpkg = cloud.joinpath(authority, "verwerkt/3_input/areas.gpkg")
hydamo_gpkg = cloud.joinpath(authority, "verwerkt/4_ribasim/hydamo.gpkg")
q_data_gpkg = cloud.joinpath(authority, "verwerkt/1_ontvangen_data/Geodata/data_Q42018.gpkg")
model_edits_gpkg = cloud.joinpath(authority, "verwerkt/model_edits.gpkg")

basin_data = [
    basin.Profile(level=[0.0, 1.0], area=[0.01, 1000.0]),
    basin.Static(
        drainage=[0.0],
        potential_evaporation=[0.001 / 86400],
        infiltration=[0.0],
        precipitation=[0.005 / 86400],
    ),
    basin.State(level=[0]),
]

# %% read model and watervlakken
model = Model.read(ribasim_toml)
# nodes are referred to by their key, see docs/dev/node-keys.qmd
n = model.node_id

network_validator = NetworkValidator(model)


# %% toevoegen bovenstroomse knopen

# see: https://github.com/Deltares/Ribasim-NL/issues/102#issuecomment-2291111647
# an outlet between the basins 1278 and 1446 and their LevelBoundaries
outlet_data = outlet.Static(flow_rate=[5.0])
for row in model.link.df[model.link.df.from_node_id.isin([n("up:bnd:2"), n("up:bnd:14")])].itertuples():
    from_node_id, to_node_id = cast(int, row.from_node_id), cast(int, row.to_node_id)
    # drop link from model
    model.remove_link(from_node_id, to_node_id, remove_disconnected_nodes=False)

    # eindhovensch kanaal we need to add manning a 99% of the length
    if to_node_id == n("bnd:2"):
        geometry = cast(LineString, row.geometry).interpolate(0.99, normalized=True)
        name = ""
        meta_object_type = "openwater"
    else:
        assert to_node_id == n("bnd:14"), f"basin {from_node_id} drains to {to_node_id}, not LevelBoundary 2 or 14"
        gdf = gpd.read_file(
            hydamo_gpkg,
            layer="duikersifonhevel",
            engine="pyogrio",
            fid_as_index=True,
        )
        kdu = gdf.loc[250]
        geometry = cast(LineString, kdu.geometry).interpolate(0.5, normalized=True)
        geometry = Point(geometry.x, geometry.y)
        name = kdu.CODE
        meta_object_type = "duikersifonhevel"

    # add manning-node
    outlet_node_id = model.next_node_id
    model.outlet.add(
        Node(node_id=outlet_node_id, geometry=geometry, name=name, meta_object_type=meta_object_type),
        [outlet_data],
    )

    # add links
    model.link.add(model.basin[from_node_id], model.outlet[outlet_node_id])
    model.link.add(model.outlet[outlet_node_id], model.level_boundary[to_node_id])


if not network_validator.link_incorrect_connectivity().empty:
    raise Exception("nog steeds links zonder knopen")

# %% verwijderen internal basins

# see: https://github.com/Deltares/Ribasim-NL/issues/102#issuecomment-2291271525
assert model.basin.area.df is not None
for row in network_validator.node_internal_basin().itertuples():
    if row.Index not in model.basin.area.df.node_id.to_numpy():  # remove or change to level-boundary
        link_select_df = model.link.df[model.link.df.to_node_id == row.Index]
        if (
            len(link_select_df) == 1
            and model.node.df.at[link_select_df.iloc[0]["from_node_id"], "node_type"] == "FlowBoundary"
        ):
            model.remove_node(row.Index)
            model.remove_node(link_select_df.iloc[0]["from_node_id"])
            model.link.df = model.link.df.drop(index=link_select_df.index[0])

df = model.node.df[model.node.df.node_type == "Basin"]

# see: https://github.com/Deltares/Ribasim-NL/issues/102#issuecomment-2291876800
# the FlowBoundary becomes a LevelBoundary, and keeps its key
boundary_node = Node(node_id=n("bnd:28"), geometry=model.flow_boundary[n("bnd:28")].geometry, meta_key="bnd:28")

for node_id in [n("bnd:29"), n("down:OWL30315-st1"), n("OWL30315-st1"), n("bnd:28"), n("down:TB1-KST1")]:
    model.remove_node(node_id, remove_links=True)

level_data = level_boundary.Static(level=[0])
model.level_boundary.add(boundary_node, [level_data])

model.link.add(model.tabulated_rating_curve[n("TB1-KST1")], model.level_boundary[n("bnd:28")])
# %%
# see: https://github.com/Deltares/Ribasim-NL/issues/102#issuecomment-2292014475
model.remove_node(node_id=n("down:ow:BEA_7"), remove_links=True)

# see: https://github.com/Deltares/Ribasim-NL/issues/102#issuecomment-2292017813
model.update_node(n("ow:NE1_0"), "Outlet", [outlet.Static(flow_rate=[0])])
model.update_node(n("down:ow:NE1_0"), "LevelBoundary", [level_data])

# see: https://github.com/Deltares/Ribasim-NL/issues/102#issuecomment-2291988317
# for from_node_id, to_node_id in [799, 1580, 625, 1123, 597, 978]:
for from_node_id, to_node_id in [
    [n("RS1_0_2___0"), n("down:RS1_0_2___0")],
    [n("up:RS1_0_2___0"), n("RS1_0_2___0")],
    [n("GE1.3-st2"), n("down:GE1.3-st2")],
    [n("up:GE1-st11"), n("GE1.3-st2")],
    [n("TR13-st1"), n("down:TR13-st1")],
    [n("up:TR1-st1"), n("TR13-st1")],
]:
    model.reverse_link(from_node_id, to_node_id)

# see: https://github.com/Deltares/Ribasim-NL/issues/102#issuecomment-2292050862

gdf = gpd.read_file(
    q_data_gpkg,
    layer="HydroObject",
    engine="pyogrio",
    fid_as_index=True,
)

geometry = gdf.loc[2751].geometry.interpolate(0.5, normalized=True)
node_id = model.next_node_id
manning_data = manning_resistance.Static(length=[100], manning_n=[0.03], profile_width=[10], profile_slope=[1])

model.manning_resistance.add(Node(node_id=node_id, geometry=cast(Point, geometry)), [manning_data])

model.link.df = model.link.df[
    ~((model.link.df.from_node_id == n("KS48-st1")) & (model.link.df.to_node_id == n("down:KS48-st1")))
]
model.link.add(model.basin[n("down:KS48-st1")], model.manning_resistance[node_id])
model.link.add(model.manning_resistance[node_id], model.basin[n("up:KS40_7___2")])
model.link.add(model.tabulated_rating_curve[n("KS48-st1")], model.basin[n("up:KS40_7___2")])

# see: https://github.com/Deltares/Ribasim-NL/issues/102#issuecomment-2293457160
model.update_node(n("DSH0023156"), "Outlet", [outlet.Static(flow_rate=[0])])

if not network_validator.node_internal_basin().empty:
    raise Exception("nog steeds interne basins")


# see: https://github.com/Deltares/Ribasim-NL/issues/102#issuecomment-2367724440
gdf = gpd.read_file(
    hydamo_gpkg,
    layer="stuw",
    fid_as_index=True,
)
kst = gdf.loc[35]
kst_geometry = cast(Point, kst.geometry)
geometry = Point(kst_geometry.x, kst_geometry.y)
name = kst.CODE
meta_object_type = "stuw"

outlet_node_id = model.next_node_id

kst_node = model.outlet.add(
    Node(node_id=outlet_node_id, geometry=geometry, name=name, meta_object_type=meta_object_type),
    [outlet_data],
)


gdf = gpd.read_file(
    hydamo_gpkg,
    layer="hydroobject",
    engine="pyogrio",
    fid_as_index=True,
)
geometry = cast(LineString, gdf.at[2822, "geometry"]).interpolate(0.5, normalized=True)
basin_node_id = model.next_node_id
basin_node = model.basin.add(
    Node(node_id=basin_node_id, geometry=geometry, meta_krw_name="Witte Loop/Peelrijt", meta_krw_id="NL27_KD_3_2"),
    basin_data,
)

model.remove_link(from_node_id=n("ow:KD25.1_0"), to_node_id=n("bnd:8"), remove_disconnected_nodes=False)
model.link.add(model.manning_resistance[n("ow:KD25.1_0")], basin_node)
model.link.add(basin_node, kst_node)
model.link.add(kst_node, model.level_boundary[n("bnd:8")])

# see: https://github.com/Deltares/Ribasim-NL/issues/102#issuecomment-2293486609
df = network_validator.link_incorrect_type_connectivity(
    from_node_type="ManningResistance", to_node_type="LevelBoundary"
)

for node_id in df.from_node_id:
    model.update_node(node_id, "Outlet", [outlet.Static(flow_rate=[5.0])])

# the areas around the basin at the Witte Loop, which the lumping gives to its neighbours
areas_gdf = gpd.read_file(areas_gpkg, layer="areas")
model.add_basin_area(areas_gdf[areas_gdf["code"].isin([2348, 3499, 4273])].union_all(), node_id=basin_node_id)

# %% Verplaats boundary ruimtelijk van Vugtherstuw (afvoerpijl juiste richting in schematics, cosmetisch!)

new_geom = Point(148523.8, 410424.6)
model.node.df.at[n("bnd:9"), "geometry"] = new_geom  # ty: ignore[invalid-assignment]

model.remove_link(from_node_id=n("ow:DO1.1_0"), to_node_id=n("bnd:9"), remove_disconnected_nodes=False)
model.remove_link(from_node_id=n("DO1-st3"), to_node_id=n("bnd:9"), remove_disconnected_nodes=False)
model.link.add(model.outlet[n("ow:DO1.1_0")], model.level_boundary[n("bnd:9")])
model.link.add(model.outlet[n("DO1-st3")], model.level_boundary[n("bnd:9")])


# %% fix_basin_area


model.apply_edits(model_edits_gpkg, ["merge_basins", "remove_node", "update_node"])

# ManningResistance bovenstrooms LevelBoundary naar Outlet
for row in network_validator.link_incorrect_type_connectivity().itertuples():
    model.update_node(row.from_node_id, "Outlet", data=[outlet_data])


# %%
# Sanitize node_table
for node_id in model.tabulated_rating_curve.node.df.index:
    model.update_node(node_id=node_id, node_type="Outlet")

# ManningResistance that are duikersifonhevel to outlet
for node_id in model.manning_resistance.node.df[
    model.manning_resistance.node.df["meta_object_type"] == "duikersifonhevel"
].index:
    model.update_node(node_id=node_id, node_type="Outlet")

# nodes we've added do not have category, we fill with hoofdwater
model.node.df.loc[model.node.df["meta_categorie"].isna(), "meta_categorie"] = "hoofdwater"

# name-column contains the code we want to keep, meta_name the name we want to have
df = pd.concat(
    [read_authority(authority, layer) for layer in ["sluis", "gemaal", "stuw", "duikersifonhevel"]], ignore_index=True
)
df = df[df.code.notna()]
df = df.set_index("code")
names = df["naam"]


# set meta_gestuwd in basins
model.node.df.loc[model.node.df["node_type"] == "Basin", "meta_gestuwd"] = False
model.node.df.loc[model.node.df["node_type"] == "Outlet", "meta_gestuwd"] = False
model.node.df.loc[model.node.df["node_type"] == "Pump", "meta_gestuwd"] = True

# set stuwen als gestuwd

model.node.df.loc[
    (model.node.df["node_type"] == "Outlet") & (model.node.df["meta_object_type"] == "stuw"),
    "meta_gestuwd",
] = True

# set bovenstroomse basins als gestuwd
node_df = model.node.df[model.node.df["meta_gestuwd"] & model.node.df["node_type"].isin(["Outlet", "Pump"])]

upstream_node_ids = [model.upstream_node_id(i) for i in node_df.index]
basin_node_ids = model.basin.node.df.index.intersection(upstream_node_ids)
model.node.df.loc[basin_node_ids, "meta_gestuwd"] = True

# set álle benedenstroomse outlets van gestuwde basins als gestuwd (dus ook duikers en andere objecten)
downstream_node_ids = pd.Index(pd.Series([model.downstream_node_id(i) for i in basin_node_ids]).explode())
model.node.df.loc[model.outlet.node.df.index.intersection(downstream_node_ids), "meta_gestuwd"] = True


sanitize_node_table(
    model,
    meta_columns=["meta_code_waterbeheerder", "meta_categorie", "meta_gestuwd"],
    copy_map=[
        {"node_types": ["Outlet", "Pump"], "columns": {"name": "meta_code_waterbeheerder"}},
        {"node_types": ["Basin", "ManningResistance"], "columns": {"name": ""}},
        {"node_types": ["FlowBoundary", "LevelBoundary"], "columns": {"meta_name": "name"}},
    ],
    names=names,
)

# add level_boundary at keersop (intake from Kannaal van Bocholt naar Heerentals)
level_boundary_node = model.level_boundary.add(
    Node(geometry=Point(152152, 365151), meta_key="bnd:keersop"), tables=[level_boundary.Static(level=[0])]
)
outlet_node = model.outlet.add(
    Node(geometry=Point(152150, 365169), name="Inlaat kanaal Bocholt naar Heerentals", meta_key="inlaat-keersop"),
    tables=[outlet.Static(flow_rate=[0])],
)
model.link.add(level_boundary_node, outlet_node)
model.link.add(outlet_node, model.basin[n("up:DSH0017008")])

# label flow-boundaries to buitenlandse-aanvoer
model.node.df.loc[model.flow_boundary.node.df.index, "meta_categorie"] = "buitenlandse aanvoer"

# fix Dommel en Aa
model.merge_basins(node_id=n("up:ow:SG1_0"), to_node_id=n("up:DO1-st3"))

# no culvert between basins 1859 and 1747 near Soerendonk, this connection caused circular pumping
# see: https://github.com/Deltares/Ribasim-NL/issues/825
model.remove_node(n("ow:GA53_1"), remove_links=True)

# %% give the holes that the edits left in the basin areas to a basin
model.fill_basin_area_holes(areas_gpkg)

# %%
ribasim_toml = cloud.joinpath(authority, "modellen", f"{authority}_fix_model", f"{short_name}.toml")
model.write(ribasim_toml)
model.report_basin_area()
model.report_internal_basins()

# %% Test run model
if run_model:
    result = model.run()
    assert result.exit_code == 0
# %%
