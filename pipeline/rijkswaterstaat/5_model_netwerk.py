# %%
import warnings
from typing import cast

import geopandas as gpd
import openpyxl
import pandas as pd
from ribasim import Node
from ribasim.nodes import (
    basin,
    flow_boundary,
    level_boundary,
    linear_resistance,
    manning_resistance,
    outlet,
    pid_control,
    tabulated_rating_curve,
)
from ribasim_nl.case_conversions import pascal_to_snake_case
from ribasim_nl.keys import KEY_COLUMN, named_keys
from ribasim_nl.regional_model import ENDTIME, STARTTIME
from ribasim_nl.rws_kunstwerken import (
    PARALLEL_KWK,
    open_storm_surge_barriers,
    rating_curve_from_bottom,
    read_kwk_properties,
    read_linear_resistance,
    read_qq_curve,
    read_rating_curve,
    read_static,
)
from shapely.affinity import translate
from shapely.geometry import LineString, MultiLineString, MultiPolygon, Point, Polygon

from ribasim_nl import CloudStorage, Model, Network
from ribasim_nl import discrete_control as dc

warnings.filterwarnings(
    action="ignore",
    module="openpyxl",
)

# Krammersluizen (43C-002-03) lozen van Krammer op Oosterschelde, zie issue #813
# Spuisluis Delden (34E-001-04) ligt in het stroomkanaal van Gemaal Delden, maar spuit naar beneden, zie issue #730
# De Wilhelminasluis (44F-002-01) schut van de Waal naar de Maas, zie issue #979
# Sluis Vise (150785333) schut van het Albertkanaal naar de Maas, zie issue #1038
# De Kreekraksluizen (49D-350-02) lozen van het Antwerpse kanaalpand op het Zoommeer, zie issue #1037
KWK_INVERSE_FLOW_DIRECTION = [
    "750028686",
    "44D-002-03",
    "43C-002-03",
    "34E-001-04",
    "44F-002-01",
    "150785333",
    "49D-350-02",
]
VERDEELSLEUTELS = ["Lobith", "Monsin"]
RVW_IJSSELMEER = ["KOBU", "OEBU"]

# %% functies
boundary_node_ids = []


def get_profile(line, point, profile_length):
    distance = line.project(point, normalized=True)
    offsets = [line.parallel_offset(profile_length / 2, side=i) for i in ["left", "right"]]
    points = [i.interpolate(distance, normalized=True) for i in offsets]
    return LineString(points)


def clip_profile(line, point, poly):
    line = line.intersection(poly)
    if isinstance(line, MultiLineString):
        distances = [i.distance(point) for i in line.geoms]
        line = line.geoms[distances.index(min(distances))]
    return line


def add_manning_resistance(node: Node, us_basin_id: int, ds_basin_id: int) -> None:
    """Add a ManningResistance between two Basins at `node`, a network node on their boundary.

    The narrowest of both Basins at the boundary sets the width, e.g. the Schelde-Rijnkanaal, not the Krammer. The
    profile lies on the Basin boundary, so it is measured a few meters into each Basin, see
    https://github.com/Deltares/Ribasim-NL/issues/803. The length is set once it is linked. It adds to the network,
    Basins and model of this script.
    """
    node_id, point = node.node_id, node.geometry
    assert node_id is not None, "A ManningResistance between Basins needs the ID of its network node"
    line = LineString([point, network.nodes.at[network.upstream_nodes(node_id)[0], "geometry"]])
    profile = get_profile(line, point, 50000)
    shift = min(25.0, line.length / 2)
    dx, dy = (
        (line.coords[1][0] - line.coords[0][0]) / line.length,
        (line.coords[1][1] - line.coords[0][1]) / line.length,
    )
    basin_profiles = []
    for basin_id, sign in ((us_basin_id, 1), (ds_basin_id, -1)):
        xoff, yoff = sign * shift * dx, sign * shift * dy
        basin_profiles.append(
            clip_profile(
                translate(profile, xoff, yoff),
                translate(point, xoff, yoff),
                basin_poly_gdf.at[basin_id, "geometry"],
            )
        )
    basin_profiles = [i for i in basin_profiles if i.length > 0]
    assert basin_profiles, f"No profile across the basins at ManningResistance {node_id}"
    geometry = min(basin_profiles, key=lambda i: i.length)
    profile_geometries.append({"node_id": node_id, "geometry": geometry})

    data = [
        manning_resistance.Static(
            length=[999],
            manning_n=[0.04],
            profile_width=[geometry.length],
            profile_slope=[1],
        )
    ]
    model.manning_resistance.add(node, data)

    # bijhouden basin-connecties
    cast(list[int], basin_poly_gdf.at[ds_basin_id, "nodes_from"]).append(node_id)
    cast(list[int], basin_poly_gdf.at[us_basin_id, "nodes_to"]).append(node_id)


def read_outlet(kwk_df, name: str):
    if "QQ relatie" in kwk_df["Eigenschap"].to_numpy():
        qq_properties = read_qq_curve(kwk_df)
        outlet_df = dc.node_table(
            values=qq_properties["flow_rate"].to_list(),
            variable="flow_rate",
            name=name,
            node_id=node_id,
        )
        return outlet.Static(
            flow_rate=outlet_df.flow_rate.to_list(),
            control_state=outlet_df.control_state.to_list(),
        )
    else:
        return read_static(kwk_df, "Outlet")


def read_pid(control_properties, control_basin_id):
    if control_properties["Controle benedenstrooms"]:
        p = 500000
        i = 1e-07
    else:
        p = -500000
        i = -1e-07

    return [
        pid_control.Static(
            listen_node_id=[control_basin_id],
            target=[control_properties["Streefpeil bovenstrooms (m +NAP)"]],
            proportional=[p],
            integral=[i],
            derivative=[0.0],
        )
    ]


cloud = CloudStorage()
# %% read files

# input
model_user_data_gpkg = cloud.joinpath("Rijkswaterstaat/verwerkt/model_user_data.gpkg")
kwk_dir = cloud.joinpath("Rijkswaterstaat/verwerkt/kunstwerken")
kwk_xlsx = kwk_dir.joinpath("kunstwerken.xlsx")
verdeelsleutels_xlsx = kwk_dir.joinpath("verdeelsleutels.xlsx")
ijsselmeer_markermeer_path = kwk_dir / "IJsselmeer-Markermeer.xlsx"
outlets_path = cloud.joinpath("Rijkswaterstaat/verwerkt/outlets.gpkg")

# input from previous step
network_path = cloud.joinpath("Rijkswaterstaat/verwerkt/netwerk.gpkg")
basins_path = cloud.joinpath("Rijkswaterstaat/verwerkt/basins.gpkg")
basin_profile_path = cloud.joinpath("Rijkswaterstaat/verwerkt/basins_level_area.csv")
hydamo_path = cloud.joinpath("Rijkswaterstaat/verwerkt/hydamo.gpkg")

# output
ribasim_toml = cloud.joinpath("Rijkswaterstaat/modellen/hws_netwerk/hws.toml")
database_gpkg = ribasim_toml.parent / "input/database.gpkg"

network = Network.from_network_gpkg(network_path)
nodes_gdf = network.nodes

boundary_gdf = gpd.read_file(
    model_user_data_gpkg,
    layer="boundary",
    fid_as_index=True,
)

verdeelpunten_gdf = gpd.read_file(
    model_user_data_gpkg,
    layer="verdeelpunten",
    fid_as_index=True,
).set_index("verdeelpunt")

verdeelsleutel_gdf = gpd.read_file(
    model_user_data_gpkg,
    layer="verdeelsleutels",
    fid_as_index=True,
).set_index("verdeelsleutel")

basin_poly_gdf = gpd.read_file(
    basins_path,
    layer="ribasim_basins",
    fid_as_index=True,
)

basin_profile_df = pd.read_csv(basin_profile_path)[["level", "area", "id"]].set_index("id")

# %% kunstwerken inlezen

kwks_df = pd.read_excel(kwk_xlsx, sheet_name="kunstwerken", engine="calamine")


kwks_df.loc[:, "code"] = kwks_df["code"].astype(str)
# kwks_df = kwks_df[kwks_df.in_model]

kwks_gdf = gpd.read_file(
    hydamo_path,
    layer="kunstwerken",
    fid_as_index=True,
)

# %% extra dingen toevoegen

network.overlay(basin_poly_gdf[["basin_id", "geometry"]])  # basin_id toekennen aan netwerk
# the storm surge barriers between two Basins, found before the structures move the network
storm_surge_barriers = open_storm_surge_barriers(kwks_gdf, network)

# het netwerk om afstanden te bepalen tot
links_gdf = network.links
network_union_lines = links_gdf.union_all()

basin_poly_gdf = basin_poly_gdf.set_index("basin_id")  # basin_id is Index

# maken van lijstjes waarmee we later het netwerk kunnen tekenen per basin
basin_poly_gdf["nodes_from"] = [[] for _ in range(len(basin_poly_gdf))]
basin_poly_gdf["nodes_to"] = [[] for _ in range(len(basin_poly_gdf))]
basin_poly_gdf["neighbor_basins"] = [[] for _ in range(len(basin_poly_gdf))]
basin_poly_gdf["node_id"] = pd.Series(dtype="int")
basin_poly_gdf["outlet_type"] = pd.Series(dtype="str")
basin_poly_gdf["outlet_data"] = None


# %% init model
model = Model(starttime=STARTTIME, endtime=ENDTIME, crs="EPSG:28992")


# %% boundaries bouwen

# Toevoegen Boundaries
# We voegen de boundaries toe aan het netwerk

# The level of the IJsselmeer over the year, at the dates of the sheet in each year, between which Ribasim interpolates
level_ijsselmeer_df = pd.read_excel(ijsselmeer_markermeer_path, sheet_name="IJsselmeer", skiprows=4, engine="calamine")
# onder de tabel kan nog een bron staan
level_ijsselmeer_datum = pd.to_datetime(level_ijsselmeer_df["datum"], errors="coerce").dropna()
assert level_ijsselmeer_datum.is_monotonic_increasing, "The dates of the IJsselmeer levels are not in order"
level_ijsselmeer = level_ijsselmeer_df.loc[level_ijsselmeer_datum.index, "level"].astype(float)
time_level = [
    (datum.replace(year=year), level)
    for year in range(model.starttime.year, model.endtime.year + 1)
    for datum, level in zip(level_ijsselmeer_datum, level_ijsselmeer, strict=True)
    if model.starttime <= datum.replace(year=year) <= model.endtime
]
time, level = (list(i) for i in zip(*time_level, strict=True))

# The LevelBoundaries with a `kunstwerkcode` belong to that structure, which drains into it rather than into the Basin
# downstream, see the structures below
own_boundary_ids: dict[str, int] = {}
for row in boundary_gdf.fillna({"naam": ""}).itertuples():
    # uitlezen dichtsbijzijnde netwerk-knoop
    node_id = nodes_gdf.distance(row.geometry).idxmin()
    point = nodes_gdf.at[node_id, "geometry"]

    # uitlezen naam als beschikbaar
    name = row.naam

    # toevoegen knoop per type: FlowBoundary, LevelBoundary of Terminal
    if row.type == "FlowBoundary":
        table = model.flow_boundary
        table.add(
            Node(node_id, point, name=name, meta_meetlocatie_code=row.meetlocatie_code),
            [flow_boundary.Static(flow_rate=[row.flow_rate])],
        )
        # zoeken aangrenzende basin
        basin_id = network.find_downstream(node_id, "basin_id", max_iters=60)
        basin_poly_gdf.loc[basin_id, "nodes_from"].append(node_id)
    elif row.type == "LevelBoundary":
        table = model.level_boundary
        if row.meetlocatie_code in RVW_IJSSELMEER:
            data = [level_boundary.Time(level=level, time=time)]
        else:
            data = [level_boundary.Static(level=[row.level])]
        table.add(Node(node_id, point, name=name, meta_meetlocatie_code=row.meetlocatie_code), data)
        if pd.notna(row.kunstwerkcode):
            code = str(row.kunstwerkcode)
            assert code not in own_boundary_ids, f"Two LevelBoundaries for {code}"
            own_boundary_ids[code] = node_id
    elif row.type == "Terminal":
        table = model.terminal
        table.add(Node(node_id, point, name=name))

# %% kunsterken toevoegen

# Toevoegen kunstwerken uit de Excel
mask = kwks_df.code.isin(kwks_gdf.code) | kwks_df.code.isin(kwks_gdf.complex_code)
# de kunstwerken naast een ander kunstwerk hebben geen eigen plek in het netwerk, die voegt 6_model_sturing toe
mask = mask & kwks_df.in_model & ~kwks_df.code.isin(PARALLEL_KWK)
# a storm surge barrier between two Basins is open water, a ManningResistance that is added below
mask = mask & ~kwks_df.code.isin([barrier.code for barrier in storm_surge_barriers])

kwk_topology = {}

for gebied, flow_kwk_df in kwks_df[mask].groupby(by="gebied"):
    print(f"{gebied}")
    # get sheet-names
    file_name = kwk_dir / f"{gebied}.xlsx"
    workbook = openpyxl.open(file_name)
    sheet_names = workbook.sheetnames
    workbook.close()
    for row in flow_kwk_df.itertuples():
        print(f" {row.naam}")
        name = row.naam

        # haal de geometrie op
        if row.code in kwks_gdf.code.to_numpy():
            point = kwks_gdf.set_index("code").at[row.code, "geometry"]
        else:
            point = kwks_gdf.at[
                kwks_gdf[kwks_gdf.complex_code == row.code].distance(network_union_lines).idxmin(),
                "geometry",
            ]

        # verplaats het netwerk richting het punt en haal de node_id op
        node_id = network.move_node(
            point,
            max_distance=30,
            align_distance=100,
            node_types=["connection"],
        )

        if node_id is None:
            node_id = network.add_node(point, max_distance=150)
        if node_id is None:
            raise ValueError("kunstwerk ligt te ver bij netwerk vandaan")

        # definieer de node
        node = Node(node_id, cast(Point, point), name=row.naam, meta_code_waterbeheerder=row.code)

        # haal alle eigenschappen op
        kwk_df = pd.read_excel(file_name, sheet_name=cast(str, row.naam), engine="calamine")
        kwk_properties = read_kwk_properties(kwk_df)

        # check if code-value is the same in both Excels
        if kwk_properties["Kunstwerkcode"] != row.code:
            raise ValueError(
                f"code for {row.naam} do not match in `{file_name.name}` and `{kwk_xlsx.name}`: {kwk_properties['Kunstwerkcode']} != {row.code}"
            )

        # prepare static-data for updating node
        node_type = kwk_properties["Ribasim type"]
        if node_type == "TabulatedRatingCurve":
            data = [read_rating_curve(kwk_df)]
        elif node_type == "Outlet":
            data = [read_outlet(kwk_df, name=cast(str, row.naam))]
        elif node_type == "Pump":
            data = [read_static(kwk_df, "Pump")]
        elif node_type == "LinearResistance":
            data = [read_linear_resistance(kwk_properties)]
        else:
            raise ValueError(f"node-type {node_type} not yet implemented")

        # toevoegen van de knoop aan het netwerk
        node_table = model.get_component(node_type)
        node_table.add(node, data)

        # zoeken naar aangrenzende basins
        us_basin_id, ds_basin_id = network.get_upstream_downstream(node_id, "basin_id", max_iters=4)

        # soms modelleren we een gemaal bij een sluis en moeten we de tekenrichting omdraaien
        if row.code in KWK_INVERSE_FLOW_DIRECTION:
            us_basin_id, ds_basin_id = ds_basin_id, us_basin_id

        if us_basin_id is None:
            print(" FOUT: de basins zijn hier niet goed geknipt!")
            continue
        # bijhouden basin-connecties
        basin_poly_gdf.loc[us_basin_id, "nodes_to"].append(node_id)

        if ds_basin_id is not None:
            # bijhouden buur-basins, die het kunstwerk scheidt, ook als het op een eigen LevelBoundary loost
            basin_poly_gdf.loc[ds_basin_id, "neighbor_basins"].append(us_basin_id)
            basin_poly_gdf.loc[us_basin_id, "neighbor_basins"].append(ds_basin_id)

        # the network may be digitized against the flow towards a LevelBoundary of its own, as at the Krammersluizen,
        # where the shortest path along the digitizing direction goes through the lock and back through another chamber
        directed = True
        if str(row.code) in own_boundary_ids:
            print("  verbinden naar eigen LevelBoundary")
            boundary_node_id = own_boundary_ids.pop(str(row.code))
            ds_basin_id = None
            directed = False
        elif ds_basin_id is None:
            print("  verbinden naar dichtsbijzijnde LevelBoundary of Terminal")
            dfs = (getattr(model, i).node.df for i in ["level_boundary", "terminal"])
            df = pd.concat(list(dfs))
            boundary_node_id = df.distance(point).idxmin()

        if ds_basin_id is None:
            boundary_node_ids += [boundary_node_id]
            link_geom = network.get_line(node_id, boundary_node_id, directed=directed)
            model.link.add(
                node_table[node_id],
                model.get_component(model.get_node_type(boundary_node_id))[boundary_node_id],
                geometry=link_geom,
            )
        else:
            # bijhouden basin-connecties
            basin_poly_gdf.loc[ds_basin_id, "nodes_from"].append(node_id)

        kwk_topology[row.code] = {
            "node_id": node_id,
            "upstream": us_basin_id,
            "downstream": ds_basin_id,
        }

assert not own_boundary_ids, f"No structure in the model for the LevelBoundaries of {list(own_boundary_ids)}"

# %% verdeelsleutels toevoegen

outlets_gdf = gpd.read_file(outlets_path)
# itereren per verdelsleutel
for verdeelsleutel in VERDEELSLEUTELS:
    print(f"verdeelsleutel: {verdeelsleutel}")

    verdeelsleutel_df = pd.read_excel(
        verdeelsleutels_xlsx, sheet_name=f"Verdeelsleutel {verdeelsleutel}", engine="calamine"
    )

    verdeelsleutel_properties = read_kwk_properties(verdeelsleutel_df)

    # add all verdelingen as Outlets
    for verdeling in [
        verdeelsleutel_properties[i]
        for i in verdeelsleutel_properties.keys()  # noqa: SIM118
        if i.startswith("Verdeling")
    ]:
        print(f"verdeling: {verdeling}")
        verdeling_df = pd.read_excel(verdeelsleutels_xlsx, sheet_name=verdeling, engine="calamine")
        verdeling_properties = read_kwk_properties(verdeling_df)
        waterlichamen = [i for i in verdeling_properties.keys() if i.startswith("waterlichaam")]  # noqa: SIM118
        qhq_df = verdeling_df.loc[verdeling_df.Eigenschap.to_list().index("QHQ relatie") + 2 :].iloc[
            :, : len(waterlichamen) + 2
        ]
        qhq_df.columns = ["control_flow_rate", "min_upstream_level", *waterlichamen]

        min_upstream_level = qhq_df.min_upstream_level.to_list()

        for waterlichaam in waterlichamen:
            index = waterlichaam[-1]
            if f"kunstwerk {index}" in verdeling_properties:
                name = verdeling_properties[f"kunstwerk {index}"]
                kwk = kwks_df.set_index("naam").loc[name]
                code_waterbeheerder = kwk.code
                point = kwks_gdf.set_index("code").at[kwk.code, "geometry"]
            elif f"outlet_naam {index}" in verdeling_properties:
                name = verdeling_properties[f"outlet_naam {index}"]
                point = outlets_gdf.set_index("kunstwerkcode").at[name, "geometry"]
                code_waterbeheerder = None

            # add outlet node
            node_id = network.move_node(
                point,
                max_distance=200,
                align_distance=100,
            )

            node = Node(
                node_id,
                cast(Point, point),
                name=name,
                meta_code_waterbeheerder=code_waterbeheerder,
            )

            qh = pd.Series(qhq_df[waterlichaam].to_list(), index=min_upstream_level)
            assert qh.index.is_monotonic_increasing and qh.index.is_unique, f"levels of {name} not increasing"
            # Alleen tussenliggende records van een constant debiet weglaten; begin en eind blijven staan zodat de curve
            # tot het hoogste peil constant blijft: https://github.com/Deltares/Ribasim-NL/issues/679
            qh = qh[(qh != qh.shift()) | (qh != qh.shift(-1))]
            model.tabulated_rating_curve.add(
                node,
                [
                    tabulated_rating_curve.Static(
                        flow_rate=qh.to_numpy(),
                        level=qh.index.to_numpy(),
                    )
                ],
            )
            node = model.tabulated_rating_curve[node_id]

            # toevoegen link tussen control-node en fractie
            # model.link.add(
            #     verdeelsleutel_node,
            #     node,
            #     name=verdeling_properties[waterlichaam],
            # )

            # zoeken naar aangrenzende basins
            us_basin_id, ds_basin_id = network.get_upstream_downstream(node_id, "basin_id", max_iters=4)

            # soms modelleren we een gemaal bij een sluis en moeten we de tekenrichting omdraaien
            if code_waterbeheerder in KWK_INVERSE_FLOW_DIRECTION:
                us_basin_id, ds_basin_id = ds_basin_id, us_basin_id

            if us_basin_id is None:
                print(" FOUT: de basins zijn hier niet goed geknipt!")
                continue
            # bijhouden basin-connecties
            basin_poly_gdf.loc[us_basin_id, "nodes_to"].append(node_id)

            if ds_basin_id is None:
                print("  verbinden naar dichtsbijzijnde LevelBoundary of Terminal")
                dfs = (getattr(model, i).node.df for i in ["level_boundary", "terminal"])
                df = pd.concat(list(dfs))
                boundary = df.loc[df.distance(point).idxmin()]
                boundary_node_id = boundary.name
                boundary_node_ids += [boundary_node_id]
                link_geom = network.get_line(node_id, boundary_node_id, directed=directed)
                model.link.add(
                    node,
                    model.get_component(boundary.node_type)[boundary_node_id],
                    geometry=link_geom,
                )
            else:
                # bijhouden basin-connecties
                basin_poly_gdf.loc[ds_basin_id, "nodes_from"].append(node_id)

                # bijhouden buur-basins
                basin_poly_gdf.loc[ds_basin_id, "neighbor_basins"].append(us_basin_id)
                basin_poly_gdf.loc[us_basin_id, "neighbor_basins"].append(ds_basin_id)

            kwk_topology[row.code] = {
                "node_id": node_id,
                "upstream": us_basin_id,
                "downstream": ds_basin_id,
            }


# %% ignore links with "circular structures combinations"
ignore_links = []
kwk_topology = pd.DataFrame.from_dict(kwk_topology, orient="index")
for kwk in kwk_topology.itertuples():
    condition = kwk_topology["upstream"] == kwk.downstream
    condition = condition & (kwk_topology["downstream"] == kwk.upstream)
    df = kwk_topology[condition]
    for row in df.itertuples():
        ignore_links += [(row.node_id, kwk.node_id)]

# %% ManningResistances
profile_geometries = []

# A storm surge barrier stands open except during storm surges, so between two Basins it is open water: the
# ManningResistance at their boundary bears its name, see https://github.com/Deltares/Ribasim-NL/issues/1125
for barrier in storm_surge_barriers:
    point = cast(Point, network.nodes.at[barrier.node_id, "geometry"])
    basin_ids = [barrier.upstream, barrier.downstream]
    assert basin_poly_gdf.loc[basin_ids].distance(point).max() < 0.01, f"{barrier.code} not at its Basin boundary"
    assert barrier.node_id not in model.node.df.index, f"{barrier.code} at the node of a structure"
    node = Node(barrier.node_id, point, name=barrier.name, meta_code_waterbeheerder=barrier.code)
    add_manning_resistance(node, barrier.upstream, barrier.downstream)
    # so that no other ManningResistance connects them
    cast(list[int], basin_poly_gdf.at[barrier.downstream, "neighbor_basins"]).append(barrier.upstream)
    cast(list[int], basin_poly_gdf.at[barrier.upstream, "neighbor_basins"]).append(barrier.downstream)

# %%

# opbouwen basin over het netwerk
for row in basin_poly_gdf.itertuples():
    # row = next(i for i in basin_poly_gdf.itertuples() if i.Index == 1)
    print(f"{row.Index} {row.naam}")
    # get upstream an downstream basin boundary nodes
    basin_boundary_nodes = network.nodes[network.nodes.distance(cast(Polygon, row.geometry).boundary) < 0.01]
    us_ds = [
        network.get_upstream_downstream(i, "basin_id", max_iters=3, max_length=1000) for i in basin_boundary_nodes.index
    ]
    basin_boundary_nodes["upstream"] = [i[0] for i in us_ds]
    basin_boundary_nodes["downstream"] = [i[1] for i in us_ds]
    basin_boundary_nodes = basin_boundary_nodes.dropna(subset=["upstream", "downstream"], how="any")
    basin_boundary_nodes.loc[:, ["count"]] = [
        len(network.upstream_nodes(i)) + len(network.downstream_nodes(i)) for i in basin_boundary_nodes.index
    ]

    basin_boundary_nodes = basin_boundary_nodes.sort_values(by="count", ascending=False)
    basin_boundary_nodes.loc[:, ["sum"]] = basin_boundary_nodes["upstream"] + basin_boundary_nodes["downstream"]
    basin_boundary_nodes = basin_boundary_nodes.drop_duplicates("sum")
    connected = basin_poly_gdf.at[row.Index, "neighbor_basins"]
    basin_boundary_nodes = basin_boundary_nodes[~basin_boundary_nodes["upstream"].isin(connected)]
    basin_boundary_nodes = basin_boundary_nodes[~basin_boundary_nodes["downstream"].isin(connected)]

    basin_boundary_nodes = basin_boundary_nodes[
        ~basin_boundary_nodes.index.isin(model.manning_resistance.node.df.index)
    ]

    # overige basin_boundary_nodes voorzien van een ManningResistance
    for bbn_row in basin_boundary_nodes.reset_index().itertuples():
        add_manning_resistance(Node(bbn_row.node_id, bbn_row.geometry), bbn_row.upstream, bbn_row.downstream)

    # toevoegen basin

    nodes_from = list(set(cast(list[int], row.nodes_from)))
    nodes_to = list(set(cast(list[int], row.nodes_to)))

    # add basin-node
    if (len(nodes_from) > 0) and (len(nodes_to) > 0):
        gdf = network.subset_nodes(
            nodes_from,
            nodes_to,
            duplicated_nodes=True,
            directed=True,
            inclusive=False,
            ignore_links=ignore_links,
        )
        if gdf.empty:
            gdf = network.subset_nodes(
                nodes_from,
                nodes_to,
                duplicated_nodes=True,
                directed=False,
                inclusive=False,
                ignore_links=ignore_links,
            )
        if gdf.empty:
            gdf = network.nodes[network.nodes.basin_id == row.Index]
    elif (len(nodes_from) > 0) or (len(nodes_to) > 0):
        gdf = network.nodes[network.nodes.basin_id == row.Index]

    gdf = gdf[gdf["basin_id"] == row.Index]

    basin_node_id = gdf.distance(cast(Polygon, row.geometry).centroid).idxmin()
    basin_node = Node(basin_node_id, network.nodes.at[basin_node_id, "geometry"], name=row.naam)
    basin_poly_gdf.loc[row.Index, "node_id"] = basin_node_id
    profile = basin_profile_df.loc[cast(int, row.Index)]
    level = profile.level.to_list()
    area = profile.area.to_list()
    data = [
        basin.Profile(
            area=area,
            level=level,
        ),
        basin.Static(
            drainage=[0.0],
            potential_evaporation=[0.0],
            infiltration=[0.0],
            precipitation=[0.0],
            # urban_runoff=[0.0],
        ),
        basin.State(level=[max(max(level), 0)]),  # meter waterdiepte, maar minimaal dan NAP
        basin.Area(geometry=[basin_poly_gdf.at[row.Index, "geometry"]]),
    ]

    model.basin.add(basin_node, data)

    nodes_series = model.node.df["node_type"].apply(pascal_to_snake_case)

    # connect all nodes_from to basin
    for node_id in nodes_from:
        model.link.add(
            from_node=getattr(model, nodes_series[node_id])[node_id],
            to_node=model.basin[basin_node_id],
            geometry=network.get_line(node_id, basin_node_id),
            name=cast(str, row.naam),
        )
    # connect all nodes_to to basin
    for node_id in nodes_to:
        model.link.add(
            from_node=model.basin[basin_node_id],
            to_node=getattr(model, nodes_series[node_id])[node_id],
            geometry=network.get_line(basin_node_id, node_id),
            name=cast(str, row.naam),
        )


# %%

# Verbinden overgebleven levelBoundaries zonder kunstwerken (bijv. Westerschelde en Nieuwe Maas)
# The water between these Basins and the boundary is open, so it flows both ways, through a LinearResistance, which
# unlike a ManningResistance can border a LevelBoundary, see https://github.com/Deltares/Ribasim-NL/issues/1037
# Capacity [m3/s] of the LinearResistance from these basins to the boundary, its max_flow_rate, at which the level
# differs `OPEN_BOUNDARY_HEAD` from the boundary. Twice the largest flow of the coupled run of 2017-2019, or the capacity
# of the inflows of the basin if those are larger, see https://github.com/Deltares/Ribasim-NL/issues/803
OPEN_BOUNDARY_CAPACITY = {
    "Nieuwe Waterweg": 6000.0,  # at most 2884 m3/s in 2017-2019
    "Westerschelde": 1500.0,  # at most 712 m3/s in 2017-2019, with the Schelde and the Kanaal van Gent naar Terneuzen
    # the inflow is Gemaal Kreekrak (40 m3/s); the Ossendrechtse Kil drains to Bath, see `forced_coupling` in koppelen
    "Schelde - Rijnkanaal|Kreekrak": 40.0,
}
OPEN_BOUNDARY_HEAD = 0.01  # m
open_boundary_basins = []
for boundary_node_id in model.level_boundary.node.df[
    ~model.level_boundary.node.df.index.isin(boundary_node_ids)
].index.to_list():
    us_basin_id = network.find_upstream(boundary_node_id, "basin_id", max_iters=50)

    basin_node_id = int(cast(int, basin_poly_gdf.at[us_basin_id, "node_id"]))
    node_id = (
        network.nodes.loc[network.get_path(basin_node_id, boundary_node_id)]
        .distance(cast(Polygon | MultiPolygon, basin_poly_gdf.at[us_basin_id, "geometry"]).boundary)
        .idxmin()
    )
    basin_name = cast(str, basin_poly_gdf.at[us_basin_id, "naam"])
    open_boundary_basins.append(basin_name)
    capacity = OPEN_BOUNDARY_CAPACITY[basin_name]
    model.linear_resistance.add(
        Node(node_id, network.nodes.at[node_id, "geometry"]),
        [linear_resistance.Static(resistance=[OPEN_BOUNDARY_HEAD / capacity], max_flow_rate=[capacity])],
    )

    model.link.add(
        model.basin[basin_node_id],
        model.linear_resistance[node_id],
        geometry=network.get_line(basin_node_id, node_id),
    )

    model.link.add(
        model.linear_resistance[node_id],
        model.level_boundary[boundary_node_id],
        geometry=network.get_line(node_id, boundary_node_id),
    )

    boundary_node_ids += [boundary_node_id]

assert sorted(open_boundary_basins) == sorted(OPEN_BOUNDARY_CAPACITY), (
    f"Open boundaries from {open_boundary_basins}, expected {list(OPEN_BOUNDARY_CAPACITY)}"
)

# %%updaten manningResistances
# Deze knopen zijn verbonden met 1 basin náást een node die wél de juiste basins verbindt.
# We verwijderen deze knopen.
# Later kunnen we het stuk bij basins verbeteren

assert model.manning_resistance.static.df is not None
for row in model.manning_resistance.static.df.itertuples():
    try:
        link_to = model.link.df[model.link.df["to_node_id"] == row.node_id].iloc[0]
        link_from = model.link.df[model.link.df["from_node_id"] == row.node_id].iloc[0]

        # length = sum of both lengths
        length = link_to.geometry.length + link_from.geometry.length

        model.manning_resistance.static.df.loc[
            model.manning_resistance.static.df.node_id == row.node_id,
            ["length"],
        ] = length
    except IndexError:
        # deze knoop is niet verbonden met twee kanten, dus verwijderen
        print(f"remove manning_resistance node {row.node_id} not connected on both sides")
        model.remove_node(cast(int, row.node_id), remove_links=True)


# %% Waal bij Tiel, see https://github.com/Deltares/Ribasim-NL/issues/974 and #973
# The ManningResistance between these Basins becomes the Q(h) relation of an LSM calculation, of the flow downstream of
# the branch to the Amsterdam-Rijnkanaal, with the level at Tiel. It stays downstream of the branch, so the
# Pr. Bernhardsluis takes its water from the Basin upstream of it, to whose level it is controlled.
# The nodes get their keys here, by which they are referred to from here on, see docs/dev/node-keys.qmd
model.node.df[KEY_COLUMN] = named_keys(model.node.df, model.link.df)
n = model.node_id
TIEL, TIEL_UPSTREAM_BASIN = n("Waal@3>Waal@2"), n("Waal@3")
qh_tiel = pd.read_excel(kwk_dir / "QhTielWaal.xlsx", sheet_name="Qh-relatie", usecols=["H", "Q_ds"], engine="calamine")
# The fit of Q_ds decreases above 10.1 m, far above the levels at Tiel in the simulation, so the table ends there
qh_tiel = qh_tiel[~(qh_tiel["Q_ds"].diff() <= 0).cummax()].rename(columns={"Q_ds": "Q"})
assert qh_tiel["H"].max() >= 10.0, f"The Q(h) relation of Tiel ends at {qh_tiel['H'].max()} m"
basin_profile = model.basin.profile.df
assert basin_profile is not None
tiel_rating_curve = rating_curve_from_bottom(
    qh_tiel, bottom=float(basin_profile.loc[basin_profile.node_id == TIEL_UPSTREAM_BASIN, "level"].min())
)
model.update_node(TIEL, "TabulatedRatingCurve", [tiel_rating_curve], node_properties={"name": "Tiel Waal"})
profile_geometries = [i for i in profile_geometries if i["node_id"] != TIEL]

# %%wegschrijven model
print("write ribasim model")
model.use_validation = True
model.write(ribasim_toml)

gpd.GeoDataFrame(profile_geometries, crs=28992).to_file(database_gpkg, layer="ManningResistance / profile")

# %%
