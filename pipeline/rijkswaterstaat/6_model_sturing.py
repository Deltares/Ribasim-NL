# %%
import warnings
from typing import Literal, cast

import geopandas as gpd
import numpy as np
import openpyxl
import pandas as pd
from ribasim import Node
from ribasim.nodes import (
    continuous_control,
    outlet,
    pid_control,
    pump,
)
from ribasim_nl.rws_kunstwerken import (
    FLOW_DEMAND_TABLE,
    PARALLEL_KWK,
    SUBTRACT_PROPERTY,
    TABLE_HEADERS,
    discrete_control_tables,
    flow_demand_tables,
    has_discrete_control,
    has_flow_demand,
    held_by_boundary,
    line_along,
    listen_locations,
    listen_node,
    listen_variable,
    lower_flow_demand_stops,
    network_node,
    read_control_thresholds,
    read_kwk_properties,
    read_linear_resistance,
    read_qq_curve,
    read_rating_curve,
    read_static,
)
from ribasim_nl.validation import CONNECTOR_NODE_TYPES
from shapely.geometry import LineString, Point

from ribasim_nl import CloudStorage, Model, Network

warnings.filterwarnings(
    action="ignore",
    module="geopandas",
    message="CRS not set for some of the concatenation inputs.",
)

warnings.filterwarnings(
    action="ignore",
    module="openpyxl",
    message="Data Validation extension is not supported and will be removed",
)


cloud = CloudStorage()

# Structures of a verdeelsleutel, which 5_model_netwerk adds, that are replaced by their own sheet
# Keersluis Limmel gets a DiscreteControl that closes it at a high Maas, see https://github.com/Deltares/Ribasim-NL/issues/922
# Gemaal Ternaaien4 supplies the Albertkanaal, and Sluis Lommel gets a FlowDemand, see https://github.com/Deltares/Ribasim-NL/issues/1038
VERDEELSLEUTEL_KWK_FROM_SHEET = ["61F-001-01", "750028686", "776214280"]
# The node types whose flow rate a DiscreteControl can listen to, see `discrete_control_tables`
FLOW_RATE_NODE_TYPES = {*CONNECTOR_NODE_TYPES, "FlowBoundary"}


# %% functies
def read_outlet(kwk_df, listen_side: Literal["upstream", "downstream"] | None = None):
    if "QQ relatie" in kwk_df["Eigenschap"].to_numpy():
        qq_properties = read_qq_curve(kwk_df)
        return outlet.Static(
            flow_rate=[max(qq_properties["flow_rate"].to_list())],
        )
    else:
        return read_static(kwk_df, "Outlet", listen_side)


def add_flow_demand(model: Model, node_id: int, tables: list, name: str) -> None:
    """Add a FlowDemand node next to structure `node_id`, as the minimum flow through it."""
    point = cast(Point, model.node.df.at[node_id, "geometry"])
    demand_node = model.flow_demand.add(Node(model.next_node_id, Point(point.x + 20, point.y - 20), name=name), tables)
    model.link.add(demand_node, model.get_node(node_id))


def add_parallel_kwk(model: Model, network: Network, code: str, name: str, node_type: str) -> None:
    """Add the structure with `code` next to its main structure, see `PARALLEL_KWK`, with a Static table to replace."""
    parallel = PARALLEL_KWK[code]
    main_id = model.find_node_id(meta_code_waterbeheerder=parallel.main)
    upstream, downstream = model.upstream_node_id(main_id), model.downstream_node_id(main_id)
    assert isinstance(upstream, int | np.integer) and isinstance(downstream, int | np.integer), (
        f"Expected one node up- and downstream of {main_id}, got {upstream} and {downstream}"
    )
    if parallel.reverse:
        upstream, downstream = downstream, upstream
    main_point = cast(Point, model.node.df.at[main_id, "geometry"])
    point = Point(parallel.xy) if parallel.xy else Point(main_point.x + parallel.offset, main_point.y + parallel.offset)
    static = {"Outlet": outlet.Static, "Pump": pump.Static}[node_type](flow_rate=[0.0])
    node = model.get_component(node_type).add(
        Node(model.next_node_id, point, name=name, meta_code_waterbeheerder=code), [static]
    )
    model.link.add(model.get_node(int(upstream)), node)
    downstream_line = None
    if parallel.downstream_network_xy is not None:
        start = network_node(network, parallel.downstream_network_xy)
        line = network.get_line(start, int(downstream), directed=False)
        downstream_line = LineString([*point.coords, *line.coords])
    model.link.add(node, model.get_node(int(downstream)), geometry=downstream_line)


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
            listen_node_type="Basin",
            proportional=[p],
            integral=[i],
            derivative=[0.0],
        )
    ]


# %% Paden
ribasim_toml = cloud.joinpath("Rijkswaterstaat/modellen/hws_netwerk/hws.toml")
kwk_dir = cloud.joinpath("Rijkswaterstaat/verwerkt/kunstwerken")
kwk_xlsx = kwk_dir.joinpath("kunstwerken.xlsx")

# %%Inlezen
all_kwk_df = pd.read_excel(kwk_xlsx, sheet_name="kunstwerken", engine="calamine")
all_kwk_df.loc[:, "code"] = all_kwk_df["code"].astype(str)
model = Model.read(ribasim_toml)
# nodes and links are referred to by their key, see docs/dev/node-keys.qmd
n = model.node_id
network = Network.from_network_gpkg(cloud.joinpath("Rijkswaterstaat/verwerkt/netwerk.gpkg"))
starttime, endtime = pd.Timestamp(model.starttime), pd.Timestamp(model.endtime)

# %% Itereren over kunstwerken


def update_kwk(kwk, kwk_df: pd.DataFrame) -> None:
    """Update structure `kwk` from its sheet, and add its control and FlowDemand."""
    kwk_properties = read_kwk_properties(kwk_df)

    # a structure next to another one is not in the network yet
    if kwk.code in PARALLEL_KWK:
        add_parallel_kwk(model, network, str(kwk.code), str(kwk.naam), kwk_properties["Ribasim type"])

    # find existing node_id in model
    node_id = model.find_node_id(meta_code_waterbeheerder=str(kwk_properties["Kunstwerkcode"]))

    # a storm surge barrier between two Basins is open water without control, see `open_storm_surge_barriers`
    if model.node.df.at[node_id, "node_type"] == "ManningResistance":
        assert kwk_properties["Ribasim type"] == "ManningResistance", f"{kwk.naam} is open water, unlike its sheet"
        assert not TABLE_HEADERS & set(kwk_df["Eigenschap"]), f"{kwk.naam} is open water, but its sheet has a table"
        model.node.df.loc[node_id, "name"] = kwk.naam
        return

    # open water that flows both ways, without control
    node_type = kwk_properties["Ribasim type"]
    if node_type == "LinearResistance":
        assert not TABLE_HEADERS & set(kwk_df["Eigenschap"]), f"{kwk.naam} is open water, but its sheet has a table"
        assert not has_discrete_control(kwk_properties), f"{kwk.naam} is open water, but has DiscreteControl"
        model.update_node(node_id, node_type, [read_linear_resistance(kwk_properties)], {"name": kwk.naam})
        return

    # prepare static-data for updating node
    listen_node_id, listen_side = (
        listen_node(model, kwk_df, node_id) if has_discrete_control(kwk_properties) else (None, None)
    )
    if node_type == "TabulatedRatingCurve":
        data = [read_rating_curve(kwk_df)]
    elif node_type == "Outlet":
        data = [read_outlet(kwk_df, listen_side)]
    elif node_type == "Pump":
        data = [read_static(kwk_df, "Pump", listen_side)]
    else:
        raise ValueError(f"node-type {node_type} not yet implemented")

    # update model
    model.update_node(
        node_id=node_id,
        node_type=node_type,
        data=data,
        node_properties={"name": kwk.naam},
    )

    # check if structure has pid control
    if "PidControl" in kwk_df["Eigenschap"].to_numpy():
        control_properties = kwk_df.loc[kwk_df.Eigenschap.to_list().index("PidControl") + 1 :][
            ["Eigenschap", "Waarde"]
        ].set_index("Eigenschap")["Waarde"]

        if control_properties["Controle benedenstrooms"]:
            # waterlichaam should be upstream
            control_basin_id = model.find_node_id(
                us_node_id=node_id,
                name=control_properties["Waterlichaam"],
            )
        else:  # waterlichaam should be donstream
            control_basin_id = model.find_node_id(
                ds_node_id=node_id,
                name=control_properties["Waterlichaam"],
            )

        # add control node to network
        model.add_control_node(
            to_node_id=node_id,
            data=read_pid(control_properties, control_basin_id),
            ctrl_type="PidControl",
            node_offset=20,
        )
        # check if network-direction is correct with control-parameters

    # check if structure has qq control
    if "QQ relatie" in kwk_df["Eigenschap"].to_numpy():
        qq_properties = read_qq_curve(kwk_df)

        qq_listen_node_id = model.find_node_id(meta_meetlocatie_code=str(kwk_properties["Meetlocatiecode"]))

        data = [
            continuous_control.Function(
                input=qq_properties["condition_flow_rate"].to_list(),
                output=qq_properties["flow_rate"].to_list(),
                controlled_variable="flow_rate",
            ),
            continuous_control.Variable(
                listen_node_id=[qq_listen_node_id],
                variable=["flow_rate"],
            ),
        ]

        model.add_control_node(
            to_node_id=node_id,
            data=data,
            ctrl_type="ContinuousControl",
            node_offset=20,
        )

    # check if structure has a DiscreteControl between aanvoer and afvoer
    if has_discrete_control(kwk_properties):
        assert listen_node_id is not None
        assert model.upstream_node_id(node_id, link_type="control") is None, f"{kwk.naam} has another control"
        thresholds = read_control_thresholds(kwk_df)
        label = thresholds["control_state"].iloc[0]
        levels = (
            f"{thresholds.threshold_high.iloc[0]:.3f}/{thresholds.threshold_low.iloc[0]:.3f}"
            if len(thresholds) == 1
            else "jaarpatroon"
        )
        subtract_node_id = None
        if SUBTRACT_PROPERTY in kwk_properties:
            subtract_node_id = n(str(kwk_properties[SUBTRACT_PROPERTY]))
            assert model.node.df.at[subtract_node_id, "node_type"] == "Basin", f"{subtract_node_id} not a Basin"
        unit = "m3/s" if listen_variable(kwk_properties) == "flow_rate" else "m" if subtract_node_id else "m+NAP"
        name = f"{label}: {levels} [{unit}]"
        # a second listened node gives the range of its flow rate within which the structure follows the thresholds
        range_node_id = None
        locations = listen_locations(kwk_df)
        if len(locations) > 1:
            range_key, range_variable = locations[1]
            range_node_id = n(range_key)
            range_type = model.node.df.at[range_node_id, "node_type"]
            assert range_variable == "flow_rate" and range_type in FLOW_RATE_NODE_TYPES, (
                f"{kwk.naam} listens to the {range_variable} of {range_type} {range_key}"
            )
            bounds = read_control_thresholds(kwk_df, range_variable)
            name += f", {range_key} {bounds.threshold_low.iloc[0]:.0f}-{bounds.threshold_high.iloc[0]:.0f} [m3/s]"
        model.add_control_node(
            to_node_id=node_id,
            data=discrete_control_tables(kwk_df, listen_node_id, starttime, endtime, subtract_node_id, range_node_id),
            ctrl_type="DiscreteControl",
            node_offset=20,
            node_properties={"name": name},
        )

    # check if structure has a minimum flow, such as the losses of a lock
    if has_flow_demand(kwk_properties):
        tables = flow_demand_tables(kwk_df, starttime, endtime)
        static_df = model.get_component(node_type).static.df
        assert static_df is not None
        static_rows = static_df[static_df.node_id == node_id]
        # without allocation a FlowDemand is a minimum flow, also from an empty Basin, so it needs a level to stop,
        # unless the sea keeps the Basin from running dry
        upstream_id = model.upstream_node_id(node_id)
        assert isinstance(upstream_id, int | np.integer), f"Expected one node upstream of {kwk.naam}"
        assert static_rows["min_upstream_level"].notna().all() or held_by_boundary(model, int(upstream_id)), (
            f"FlowDemand of {kwk.naam} needs an upstream level"
        )
        max_flow_rate = static_rows["max_flow_rate"].min()
        assert all(table.df is not None for table in tables)
        demand = max(cast(pd.DataFrame, table.df)["demand"].max() for table in tables)
        assert demand <= max_flow_rate, f"FlowDemand {demand} of {kwk.naam} above its capacity {max_flow_rate}"
        add_flow_demand(model, node_id, tables, name=f"minimum debiet {kwk.naam}: {demand} [m3/s]")


assert set(VERDEELSLEUTEL_KWK_FROM_SHEET) <= set(all_kwk_df.loc[~all_kwk_df.in_model, "code"])
all_kwk_df = all_kwk_df[all_kwk_df.in_model | all_kwk_df.code.isin(VERDEELSLEUTEL_KWK_FROM_SHEET)]
assert set(PARALLEL_KWK) <= set(all_kwk_df.code), "Expected the structures next to another one in kunstwerken.xlsx"
for gebied, kwks_df in all_kwk_df.groupby(by="gebied"):
    # get sheet-names
    file_name = kwk_dir / f"{gebied}.xlsx"
    # read-only skips the drawings, such as a WMF image that openpyxl does not support
    workbook = openpyxl.open(file_name, read_only=True)
    sheet_names = workbook.sheetnames
    workbook.close()

    for kwk in kwks_df.itertuples():
        print(f"updating {kwk.naam}")
        # check if naam column exists as sheet in xlsx and read sheet
        if kwk.naam not in sheet_names:
            raise ValueError(f"{kwk.naam} not a sheet in {file_name}")

        kwk_df = pd.read_excel(file_name, sheet_name=cast(str, kwk.naam), engine="calamine")
        kwk_properties = read_kwk_properties(kwk_df)

        # check if code-value is the same in both Excels
        if kwk_properties["Kunstwerkcode"] != kwk.code:
            raise ValueError(
                f"code for {kwk.naam} do not match in `{file_name.name}` and `{kwk_xlsx.name}`: {kwk_properties['Kunstwerkcode']} != {kwk.code}"
            )
        # a FlowDemand table is only read with `FlowDemand` ja
        has_demand_table = FLOW_DEMAND_TABLE in kwk_df["Eigenschap"].to_numpy()
        assert has_demand_table == has_flow_demand(kwk_properties), (
            f"FlowDemand table and property of {kwk.naam} differ"
        )
        update_kwk(kwk, kwk_df)

# %% Structures with a FlowDemand run at every level at which a controlled drain holds their Basin
lowered = lower_flow_demand_stops(model)
for node_id, old, new in zip(lowered.index, lowered["old"], lowered["new"], strict=True):
    print(f"{model.node.df.at[node_id, 'name']}: min_upstream_level {old:.3f} -> {new:.3f}")

# %% The Goereese sluis drains to the sea along its channel and the fairway, which are not in the network
goereese_sluis = model.find_node_id(meta_code_waterbeheerder="37C-001-01")
sea = model.downstream_node_id(goereese_sluis)
# from just upstream of the sluis to past the boundary
goereese_bbox = (61500, 426960, 62200, 428900)
waterways = pd.concat(
    gpd.read_file(cloud.joinpath(f"Basisgegevens/OSM/waterway_{kind}.gpkg"), bbox=goereese_bbox)
    for kind in ("canal", "fairway")
)
goereese_line = line_along(
    waterways.geometry.clip_by_rect(*goereese_bbox).explode(),
    cast(Point, model.node.df.at[goereese_sluis, "geometry"]),
    cast(Point, model.node.df.at[sea, "geometry"]),
)
links = model.link.df
(goereese_link,) = links.index[(links.from_node_id == goereese_sluis) & (links.to_node_id == sea)]
links.loc[goereese_link, ["geometry"]] = goereese_line  # ty: ignore[invalid-assignment]

# %% write
ribasim_toml = cloud.joinpath("Rijkswaterstaat/modellen/hws_sturing/hws.toml")

model.write(ribasim_toml)
