# %%

from typing import cast

import geopandas as gpd
import pandas as pd
from networkx import all_shortest_paths, shortest_path
from ribasim import Node
from ribasim.nodes import basin, level_boundary, outlet, pump
from ribasim_nl.junctions import junctionify
from ribasim_nl.lumping.gkw_hydamo import read_authority
from ribasim_nl.reset_static_tables import reset_static_tables
from ribasim_nl.sanitize_node_table import sanitize_node_table
from shapely.geometry import LineString, MultiLineString, Point
from shapely.ops import snap, split

from ribasim_nl import CloudStorage, Model, Network, NetworkValidator, link_geometries

cloud = CloudStorage()

authority = "Noorderzijlvest"
short_name = "nzv"

he_shp = cloud.joinpath(authority, "verwerkt/1_ontvangen_data/20241113/HydrologischeEenheden_v45.shp")
he_snap_shp = cloud.joinpath(authority, "verwerkt/1_ontvangen_data/20241113/HE_v45_snappingpoints.shp")
lines_shp = cloud.joinpath(authority, "verwerkt/5_D_HYDRO_export/hydroobjecten/Noorderzijlvest_hydroobjecten.shp")
model_edits_path = cloud.joinpath(authority, "verwerkt/model_edits.gpkg")

ribasim_dir = cloud.joinpath(authority, "modellen", f"{authority}_2024_6_3")

ribasim_toml = ribasim_dir / "model.toml"

# %% read model
model = Model.read(ribasim_toml)
# nodes and links are referred to by their key, see docs/dev/node-keys.qmd
n = model.node_id
lk = model.link_id
ribasim_toml = cloud.joinpath(authority, "modellen", f"{authority}_fix_model", f"{short_name}.toml")
network_validator = NetworkValidator(model)

# read hydrologische eenheden
he_df = gpd.read_file(he_shp)
he_df.loc[:, "node_id"] = pd.Series()

he_snap_df = gpd.read_file(he_snap_shp)

lines_gdf = gpd.read_file(
    lines_shp,
    fid_as_index=True,
)

points = model.node.df[model.node.df.node_type.isin(["TabulatedRatingCurve", "Outlet", "Pump"])].geometry

for row in lines_gdf.itertuples():
    line = cast(LineString, row.geometry)
    snap_points = points[points.distance(line) < 0.1]
    snap_points = snap_points[snap_points.distance(line.boundary) > 0.1]
    if not snap_points.empty:
        snap_point = snap_points.union_all()
        line = snap(line, snap_point, 1e-8)
        split_lines = split(line, snap_point)

        lines_gdf.loc[row.Index, ["geometry"]] = split_lines  # ty: ignore[invalid-assignment]

lines_gdf = lines_gdf.explode(index_parts=False, ignore_index=True)
lines_gdf.crs = 28992
network = Network(lines_gdf.copy())
network.to_file(cloud.joinpath(authority, "verwerkt/network.gpkg"))


# %% some stuff we'll need again
level_data = level_boundary.Static(level=[0])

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
outlet_data = outlet.Static(flow_rate=[5.0])
pump_data = pump.Static(flow_rate=[10])

# %%
# %% https://github.com/Deltares/Ribasim-NL/issues/155#issuecomment-2454955046

# 76 links bij opgeheven nodes verwijderen
mask = model.link.df.to_node_id.isin(model.node.df.index) & model.link.df.from_node_id.isin(model.node.df.index)
missing_links_df = model.link.df[~mask]

model.link.df = model.link.df[~model.link.df.index.isin(missing_links_df.index)]

# %% Reset static tables

# Reset static tables
model = reset_static_tables(model)

# %% add snap_point to he_df

# Purpose is to define 1 point for every 1 he polygon
# We can use that later in finding he over the network

# drop duplicated kwk points
he_snap_df = he_snap_df[~(he_snap_df["Kunstwerk"].duplicated() & he_snap_df["Kunstwerk"].notna())]

# strip GPG from Kunstwerk column
mask = he_snap_df["Kunstwerk"].notna() & he_snap_df["Kunstwerk"].str.startswith("GPG")
he_snap_df.loc[mask, "Kunstwerk"] = he_snap_df[mask].Kunstwerk.str[3:]

# we define 1 outlet for every he
he_outlet_df = gpd.GeoDataFrame(geometry=gpd.GeoSeries(), crs=he_snap_df.crs, index=he_df.index)

mask = he_df["KWKuit"].notna()
he_outlet_df.loc[mask, "geometry"] = he_df.loc[mask, "KWKuit"].map(
    he_snap_df.dropna(subset="Kunstwerk").set_index("Kunstwerk").geometry
)
he_outlet_df.loc[~mask, "geometry"] = he_df.loc[~mask, "HEIDENT"].map(
    he_snap_df.dropna(subset="HEIDENT").set_index("HEIDENT").geometry
)
assert he_outlet_df.geometry.notna().all(), "not every he has an outlet"

he_outlet_df.loc[:, "HEIDENT"] = he_df["HEIDENT"]
he_outlet_df = he_outlet_df.set_index("HEIDENT")
he_df = he_df.set_index("HEIDENT")

# niet altijd ligt de coordinaat goed
he_outlet_df.loc["GPGKST0470", ["geometry"]] = model.manning_resistance[n("1681")].geometry

he_outlet_df.to_file(cloud.joinpath(authority, "verwerkt/HydrologischeEenheden_v45_outlets.gpkg"))

# %% Edit network

# We modify the network:
# merge basins in Lauwersmeer

model.apply_edits(
    model_edits_path,
    [
        "merge_basins",
        "remove_node",
        "reverse_link",
        "move_node",
        "add_basin",
        "connect_basins",
        "update_node",
        "remove_link",
        "update_node",
    ],
)


model.merge_basins(node_id=n("up:2667"), to_node_id=n("up:1330"))
model.merge_basins(node_id=n("up:589"), to_node_id=n("up:KGM014"))
model.merge_basins(node_id=n("up:KGM014"), to_node_id=n("up:1330"))
model.merge_basins(node_id=n("up:547"), to_node_id=n("up:1330"))
model.merge_basins(node_id=n("up:2712"), to_node_id=n("up:KGM015"))
model.merge_basins(node_id=n("up:2713"), to_node_id=n("up:KGM015"))
model.merge_basins(node_id=n("up:2699"), to_node_id=n("up:KGM015"))
model.merge_basins(node_id=n("up:KST0203"), to_node_id=n("up:2860"))
model.merge_basins(node_id=n("up:2433"), to_node_id=n("up:2860"))
model.merge_basins(node_id=n("up:2939"), to_node_id=n("up:KGM015"))

# # Van Starkenborghkanaal mergen Manning knopen weg!
model.merge_basins(node_id=n("up:2098"), to_node_id=n("up:4013"))
model.merge_basins(node_id=n("up:4013"), to_node_id=n("up:1202"))
model.merge_basins(node_id=n("up:1202"), to_node_id=n("up:1460"))
model.merge_basins(node_id=n("up:1438"), to_node_id=n("up:1460"))
model.merge_basins(node_id=n("up:1959"), to_node_id=n("up:1460"))

model.merge_basins(node_id=n("up:168"), to_node_id=n("up:1246"))
model.merge_basins(node_id=n("up:163"), to_node_id=n("up:1246"))


# %% assign Basin / Area using KWKuit

node_df = model.node.df


# we find Basin area if we kan find KWKuit in the model
def find_basin_id(kwk_code):
    kwk_node_id = node_df[node_df.node_type != "Basin"].reset_index().set_index("name").at[kwk_code, "node_id"]
    basin_node_id = model.upstream_node_id(kwk_node_id)
    return basin_node_id


# only works if names are not duplicated
mask = node_df[node_df["name"].isin(he_df["KWKuit"])].duplicated()
if mask.any():
    raise ValueError(f"kwk codes duplicated in node table {node_df[mask].name.to_list()}")

mask = he_df["KWKuit"].isin(node_df.name)

he_df.loc[mask, "node_id"] = he_df[mask]["KWKuit"].apply(lambda x: find_basin_id(x))


# %% find he on network within basin


# We find all hydrologische eenheden using outlets between basin and it's connector-nodes
def get_network_node(point):
    return link_geometries.get_network_node(network, point, max_distance=1, max_move_distance=1)


for node_id in model.basin.node.df.index:
    print(node_id)
    # get basin_node_id
    network_basin_node = get_network_node(node_df.at[node_id, "geometry"])
    network.graph.nodes[network_basin_node]["node_id"] = node_id

    upstream_node_ids = model.upstream_node_id(node_id)
    upstream_node_ids = upstream_node_ids.to_list() if isinstance(upstream_node_ids, pd.Series) else [upstream_node_ids]

    downstream_node_ids = model.downstream_node_id(node_id)
    if isinstance(downstream_node_ids, pd.Series):
        downstream_node_ids = downstream_node_ids.to_list()
    else:
        downstream_node_ids = [downstream_node_ids]

    upstream_nodes = [get_network_node(node_df.at[i, "geometry"]) for i in upstream_node_ids if i is not None]
    downstream_nodes = [get_network_node(node_df.at[i, "geometry"]) for i in downstream_node_ids]

    # empty list of LineStrings
    data = []

    # draw links from upstream nodes
    for idx, network_node in enumerate(upstream_nodes):
        all_paths = list(all_shortest_paths(network.graph_undirected, source=network_node, target=network_basin_node))
        if len(all_paths) > 1:
            all_nodes = [i for i in upstream_nodes + downstream_nodes if i != network_node]
            all_paths = [i for i in all_paths if not any(_node_id in all_nodes for _node_id in i)]
        if len(all_paths) != 1:
            all_paths = [shortest_path(network.graph_undirected, source=network_node, target=network_basin_node)]
        else:
            link = network.path_to_line(all_paths[0])
            if link.length > 0:
                data += [link]

                mask = (model.link.df["from_node_id"] == upstream_node_ids[idx]) & (
                    model.link.df["to_node_id"] == node_id
                )
                model.link.df.loc[mask, ["geometry"]] = link

    # draw links to downstream nodes
    for idx, network_node in enumerate(downstream_nodes):
        all_paths = list(all_shortest_paths(network.graph_undirected, target=network_node, source=network_basin_node))
        if len(all_paths) > 1:
            all_nodes = [i for i in upstream_nodes + downstream_nodes if i != network_node]
            all_paths = [i for i in all_paths if not any(_node_id in all_nodes for _node_id in i)]
        if len(all_paths) != 1:
            all_paths = [shortest_path(network.graph_undirected, target=network_node, source=network_basin_node)]
        else:
            link = network.path_to_line(all_paths[0])
            if link.length > 0:
                data += [link]

                mask = (model.link.df["to_node_id"] == downstream_node_ids[idx]) & (
                    model.link.df["from_node_id"] == node_id
                )
                model.link.df.loc[mask, ["geometry"]] = link

    mask = he_df.node_id.isna() & (he_outlet_df.distance(MultiLineString(data)) < 0.75)
    he_df.loc[mask, ["node_id"]] = node_id

# %% add last missings

# We add last missing hydrologische eenheden on downstream basin
for row in he_df[he_df["node_id"].isna()].itertuples():
    # row = next(i for i in he_df.itertuples() if i.Index == "GFE04712")
    print(row.Index)
    point = he_outlet_df.at[row.Index, "geometry"]

    network_node = get_network_node(point)

    basin_node_id = network.find_downstream(network_node, attribute="node_id")
    he_df.at[cast(str, row.Index), "node_id"] = basin_node_id


data = []
for node_id, df in he_df[he_df["node_id"].notna()].groupby("node_id"):
    geometry = cast(gpd.GeoDataFrame, df).union_all()
    df = df.sort_values("OPVAFWZP")
    streefpeil = df.iloc[0].OPVAFWZP
    code = df.iloc[0].GPGIDENT

    data += [
        {"node_id": node_id, "meta_streefpeil": streefpeil, "meta_code_waterbeheerder": code, "geometry": geometry}
    ]

df = gpd.GeoDataFrame(data, crs=model.crs)
df.loc[:, "geometry"] = df.buffer(0.1).buffer(-0.1)
df.index.name = "fid"
model.basin.area.df = df

model.apply_edits(model_edits_path, ["remove_basin_area", "add_basin_area"])

model.remove_unassigned_basin_area()


# %% TabulatedRatingCurve to Outlet

# TabulatedRatingCurve to Outlet
for row in model.node.df[model.node.df.node_type == "TabulatedRatingCurve"].itertuples():
    node_id = row.Index
    model.update_node(node_id=node_id, node_type="Outlet")

# get a name series from GKW-data
df = pd.concat([read_authority(authority, layer) for layer in ["gemaal", "stuw", "sluis"]], ignore_index=True)
df = df.set_index("code")
names = df["naam"]
names.loc["KSL011"] = "R.J. Cleveringensluizen"
# the pumping station at Lauwersoog is not in the GKW-HyDAMO package of November 2026
names.loc["KGM002"] = "H.D. Louwes"


sanitize_node_table(
    model,
    meta_columns=["meta_code_waterbeheerder", "meta_categorie"],
    copy_map=[
        {"node_types": ["Outlet", "Pump"], "columns": {"name": "meta_code_waterbeheerder"}},
        {"node_types": ["LevelBoundary", "FlowBoundary", "Basin", "ManningResistance"], "columns": {"name": ""}},
    ],
    names=names,
)

# Gemalen, inlaten, stuwen, etc krijgen meta_code_waterbeheerder, wanneer de naam nog steeds niet gevonden is
pump_mask = (model.node.df["node_type"] == "Pump") & (model.node.df.name == "")
model.node.df.loc[pump_mask, "name"] = model.node.df.loc[pump_mask, "meta_code_waterbeheerder"]

outlet_mask = (model.node.df["node_type"] == "Outlet") & (model.node.df.name == "")
model.node.df.loc[outlet_mask, "name"] = model.node.df.loc[outlet_mask, "meta_code_waterbeheerder"]

# %% set flow-boundaries to level-boundaries (plus outlet)
model.replace_flow_boundaries_by_level_boundaries()

# Moved t Noord-Willemskanaal so it connects properly with Hunze and Aa's model
model.move_node(geometry=Point(233237, 559975), node_id=n("bnd:14"))

# %% reverse links before junctionfy
# the Outlet at boundary bnd:16 is Gemaal Dorkwerd, which pumps out of the Van Starkenborghkanaal
dorkwerd_node_id = model.downstream_node_id(n("bnd:16"))
for link_id in [
    lk("KGM234_i", "up:855"),
    lk("up:KGM234", "KGM234_i"),
    lk("KGM003_i", "up:1460"),
    lk("up:KGM003", "KGM003_i"),
    lk("KGM155_i", "up:2037"),
    lk("up:KGM155", "KGM155_i"),
    lk("KST0129", "up:INL099"),
    lk("up:KGM015", "KST0129"),
]:
    model.reverse_link(link_id=link_id)
model.reverse_link(from_node_id=dorkwerd_node_id, to_node_id=n("up:1460"))
model.reverse_link(from_node_id=n("bnd:16"), to_node_id=dorkwerd_node_id)
for link_id in [lk("KGM007_i", "up:2075"), lk("up:KGM007", "KGM007_i")]:
    model.reverse_link(link_id=link_id)

# Lijst met link_ids die omgedraaid moeten worden nav review Vincent
reverse_link_ids = [
    lk("KGM063_i", "up:1925"),
    lk("up:KGM063", "KGM063_i"),  # behorende bij knoop KGM063_i (Inlaat Oldenoord)
    lk("KGM143_i", "up:KST1071"),
    lk("up:KGM143", "KGM143_i"),  # behorende bij knoop KGM143_i (inlaat Oude Badweg)
    lk("KST5041_i", "up:1401"),
    lk("up:KST5041", "KST5041_i"),  # behorende bij knoop KST5041_i (inlaat Lettelberterbergboezem)
    lk("KGM021_i", "up:903"),
    lk("up:KGM021", "KGM021_i"),  # behorende bij knoop KGM021_i (inlaat gemaal De Verbetering)
    lk("up:KGM304", "KGM304_i"),
    lk("KGM304_i", "up:1401"),  # behorende bij knoop KGM304_i (inlaat gemaal Lettelbert)
    lk("KGM076_i", "up:3922"),
    lk("up:KGM076", "KGM076_i"),  # behorende bij knoop KGM076_i (inlaat gemaal Tilburg)
    lk("KGM074_i", "up:1531"),
    lk("up:KGM074", "KGM074_i"),  # behorende bij knoop KGM074_i (inlaat gemaal De Dijken)
    lk("KGM016_i", "up:1246"),
    lk("up:KGM016", "KGM016_i"),  # behorende bij knoop KGM016_i (inlaat gemaal Nieuwe Robbengat)
    lk("KST1038_i", "up:KGM021"),
    lk("up:KST1038", "KST1038_i"),  # behorende bij knoop KST1038_i (inlaat Stadspark)
    lk("KGM017_i", "up:INL034"),
    lk("up:KGM017", "KGM017_i"),  # behorende bij knoop KGM017_i (inlaat gemaal De Slokkert)
]

# Draai de richting van alle genoemde links om
for link_id in reverse_link_ids:
    model.reverse_link(link_id=link_id)

model.update_node(node_id=n("1331"), node_type="Outlet")  # duiker wordt outlet, was manning
model.remove_node(node_id=model.downstream_node_id(n("bnd:12")), remove_links=True)
model.remove_node(node_id=n("bnd:12"), remove_links=True)
model.remove_node(node_id=model.downstream_node_id(n("bnd:13")), remove_links=True)
model.remove_node(node_id=n("bnd:13"), remove_links=True)

# voeg inlaat Meerweg toe (n.a.v communicatie met Vincent)
boundary_node = model.level_boundary.add(Node(geometry=Point(234937, 575821)), [level_data])
outlet_node = model.outlet.add(Node(name="Meerweg", geometry=Point(234893, 575872)), [outlet_data])
model.link.add(boundary_node, outlet_node)
model.link.add(outlet_node, model.basin[n("up:KST1071")])

# %% Create junctions
junctionify(model)

# manning_resistances die inlaten of uitlaten horen te zijn
model.update_node(node_id=n("2433"), node_type="Outlet")
model.update_node(node_id=n("5122"), node_type="Outlet")
model.update_node(node_id=dorkwerd_node_id, node_type="Pump", node_properties={"name": "Gemaal Dorkwerd"})

# inlaten gelijk gezet aan WAM portaal: https://wamportaal.noorderzijlvest.nl/wam
model.node.df.loc[model.downstream_node_id(n("bnd:6")), ["name", "meta_code_waterbeheerder"]] = [
    "Heidenheeminlaat",
    "INL055",
]
model.node.df.loc[model.downstream_node_id(n("bnd:14")), ["name", "meta_code_waterbeheerder"]] = [
    "Ter Aardinlaat",
    "INL001",
]
model.node.df.loc[model.downstream_node_id(n("bnd:5")), ["name", "meta_code_waterbeheerder"]] = [
    "Inlaat Huis Ter Heide",
    "INL114",
]
model.node.df.loc[model.downstream_node_id(n("bnd:2")), ["name", "meta_code_waterbeheerder"]] = [
    "Jonkersbruginlaat",
    "INL095",
]
model.node.df.loc[n("KSL027"), ["name"]] = ["Sluis Lammerburen"]

#  %% write model
model.use_validation = True
model.write(ribasim_toml)
model.report_basin_area()
model.report_internal_basins()

# %%
