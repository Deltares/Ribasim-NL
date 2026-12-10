# %%
import inspect
import numbers
from collections.abc import Iterable, Sequence
from datetime import timedelta
from os import PathLike
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Literal, cast

import geopandas as gpd
import networkx as nx
import numpy as np
import pandas as pd
import ribasim
import shapely
import xarray as xr
from pandera.typing import DataFrame
from pandera.typing.geopandas import GeoDataFrame
from pydantic import BaseModel
from ribasim import Node
from ribasim.geometry.area import BasinAreaSchema
from ribasim.geometry.node import NodeSchema
from ribasim.input_base import NodeData, TableModel
from ribasim.nodes import basin, level_boundary, manning_resistance, outlet, pump, tabulated_rating_curve
from ribasim.schemas import BasinStateSchema
from ribasim.utils import _concat
from ribasim.validation import link_neighbor_amount as link_amount
from shapely.geometry import LineString, MultiPolygon, Point, Polygon
from shapely.geometry.base import BaseGeometry

from ribasim_nl.case_conversions import pascal_to_snake_case
from ribasim_nl.downstream import downstream_nodes
from ribasim_nl.geometry import (
    left_of_end,
    polygon_parts,
    split_basin,
    split_line,
    union_polygons,
    without_slivers,
)
from ribasim_nl.keys import AUTHORITY_COLUMN, KEY_COLUMN, NODE_ARGUMENTS, fill_keys, validate_keys
from ribasim_nl.lumping.hydamo import read_areas
from ribasim_nl.lumping.network import fill_holes
from ribasim_nl.lumping.utils import read_layer
from ribasim_nl.run_model import RunSpecs, parse_computation_time, run
from ribasim_nl.upstream import upstream_nodes

if TYPE_CHECKING:
    from ribasim_nl.parametrization.parameterize import Parameterize

# Evaluate DiscreteControl every 6 hours, which costs 1.4x the time of once a day instead of 2.7x for every time step,
# while far fewer Basins oscillate than with once a day, see issue #850
DISCRETE_CONTROL_INTERVAL = 21600.0  # s

manning_data = manning_resistance.Static(length=[100], manning_n=[0.04], profile_width=[10], profile_slope=[1])
level_data = level_boundary.Static(level=[0])


class default_tables:
    basin: ClassVar = [
        basin.Profile(level=[0.0, 1.0], area=[100.0, 1000.0]),
        basin.Static(
            drainage=[0.0],
            potential_evaporation=[0.001 / 86400],
            infiltration=[0.0],
            precipitation=[0.005 / 86400],
        ),
        basin.State(level=[0]),
    ]
    outlet: ClassVar = [outlet.Static(flow_rate=[5.0])]
    pump: ClassVar = [pump.Static(flow_rate=[1])]
    manning_resistance: ClassVar = [
        manning_resistance.Static(length=[100], manning_n=[0.04], profile_width=[10], profile_slope=[1])
    ]
    level_boundary: ClassVar = [level_boundary.Static(level=[0])]
    tabulated_rating_curve: ClassVar = [tabulated_rating_curve.Static(level=[0.0, 1.0], flow_rate=[0.0, 10])]


DEFAULT_TABLES = default_tables()


def find_toml(model_dir: Path) -> Path:
    """The TOML file of a model directory, which should contain exactly one."""
    tomls = list(model_dir.glob("*.toml"))
    if len(tomls) == 0:
        raise ValueError(f"No TOML file found at: {model_dir}")
    elif len(tomls) > 1:
        raise ValueError(f"User provided more than one toml-file: {len(tomls)}, remove one! {tomls}")
    return tomls[0]


def read_results(filepath: Path) -> pd.DataFrame:
    df = xr.open_dataset(filepath).to_dataframe().reset_index()
    if "time" in df.columns:
        df = df.set_index("time")
    return df


def node_properties_to_table(table, node_properties, node_id) -> None:
    """Set node properties (columns) of one node in the model's Node table."""
    node_df = table._parent.node.df
    for column, value in node_properties.items():
        # `.at` is much faster than `.loc[node_id, [column]]`, but only sets existing cells
        if column in node_df.columns and node_id in node_df.index:
            node_df.at[node_id, column] = value
        else:
            node_df.loc[node_id, column] = value


def typed_meta_columns(df: pd.DataFrame) -> None:
    """Give each `meta_` column of a table one type, in place, so that it is written as that type.

    SQLite stores a column of mixed Python objects as text, such as booleans with missing values as 'True', and numbers
    as '1.0'. A column of booleans becomes a nullable boolean column, and one of numbers, with or without booleans, a
    float column, with empty strings as missing values. Other columns, such as those of text, keep their values, also
    their empty strings: `StaticData.fill_streefpeil_from_downstream_structures` drops structures without a code.
    """
    for column in df.columns:
        values = df[column]
        if not str(column).startswith("meta_") or not pd.api.types.is_string_dtype(values.dtype):
            continue
        values = values.mask(values.eq(""))
        present = values.dropna()
        is_bool = present.map(lambda value: isinstance(value, bool | np.bool_))
        is_number = present.map(lambda value: isinstance(value, numbers.Real))
        if not present.empty and is_bool.all():
            df[column] = values.astype("boolean")
        elif not present.empty and (is_bool | is_number).all():
            df[column] = values.astype(float)


def set_df_unvalidated(table: Any, df: pd.DataFrame | None) -> None:
    """Assign `df` to a Ribasim table without pandera validation.

    Only use this for row subsets of the current (already validated) table, which keep the schema and dtypes.
    The other effects of a validated assignment are kept: marking the table as set on its parent, and
    updating the used node or link ids, which determine the ids of nodes and links added later.
    """
    if df is not None and table.df is not None:
        assert list(df.columns) == list(table.df.columns), "only row subsets may skip validation"
    with table._no_validate():
        table.df = df
    table.check_parent()
    if hasattr(table, "_update_used_ids"):
        table._update_used_ids()


class Results(BaseModel):
    filepath: Path
    _df = None

    @property
    def df(self) -> pd.DataFrame:
        if self._df is None:
            self._df = read_results(self.filepath)
        return self._df


class Model(ribasim.Model):
    _basin_results: Results | None = None
    _basin_outstate: Results | None = None
    _flow_results: Results | None = None
    _graph: nx.Graph | None = None
    _parameterize: "Parameterize | None" = None

    def __init__(self, **data) -> None:
        super().__init__(**data)
        from ribasim_nl.parametrization.parameterize import Parameterize

        self._parameterize = Parameterize(model=self)
        self._impose_settings()

    def parameterize(self, **kwargs) -> None:
        assert self._parameterize is not None
        self._parameterize.run(**kwargs)

    def validate_ribasim_nl(self, layout: bool = True) -> None:
        """Validate Ribasim-NL-specific model conventions, see `ribasim_nl.validation.validate_model`."""
        from ribasim_nl.validation import validate_model

        validate_model(self, layout=layout)

    @property
    def basin_results(self) -> Results:
        if self._basin_results is None:
            assert self.filepath is not None
            filepath = self.filepath.parent.joinpath(self.results_dir, "basin.nc").absolute().resolve()
            self._basin_results = Results(filepath=filepath)
        return self._basin_results

    @property
    def flow_results(self) -> Results:
        if self._flow_results is None:
            assert self.filepath is not None
            filepath = self.filepath.parent.joinpath(self.results_dir, "flow.nc").absolute().resolve()
            self._flow_results = Results(filepath=filepath)
        return self._flow_results

    @property
    def basin_outstate(self) -> Results:
        if self._basin_outstate is None:
            assert self.filepath is not None
            filepath = self.filepath.parent.joinpath(self.results_dir, "basin_state.nc").absolute().resolve()
            self._basin_outstate = Results(filepath=filepath)
        return self._basin_outstate

    @property
    def graph(self):
        # create a DiGraph from link-table
        if self._graph is None:
            graph = nx.from_pandas_edgelist(
                df=self.link.df[["from_node_id", "to_node_id"]],
                source="from_node_id",
                target="to_node_id",
                create_using=nx.DiGraph,
            )
            node_df = self.node.df
            node_types = node_df["node_type"].tolist()
            functions = node_df["meta_function"].tolist() if "meta_function" in node_df.columns else [""] * len(node_df)
            node_attributes = {
                node_id: {"function": function, "node_type": node_type}
                for node_id, function, node_type in zip(node_df.index.tolist(), functions, node_types, strict=True)
            }
            nx.set_node_attributes(graph, node_attributes)

            self._graph = graph

        return self._graph

    @property
    def reset_graph(self):
        self._graph = None
        return self.graph

    @property
    def next_node_id(self):
        return self.node.df.index.max() + 1

    @property
    def computation_time(self) -> timedelta | None:
        """Get computation time of last run as timedelta"""
        ribasim_log = self.results_path / "ribasim.log"
        if not ribasim_log.exists():
            return None  # model has never been run
        with ribasim_log.open(encoding="utf-8") as src:
            for line in src:
                if "Computation time" in line:
                    computation_time = parse_computation_time(line)
                    if computation_time is not None:
                        return computation_time

    def run(self, **kwargs) -> RunSpecs:
        """Run your Ribasim model"""
        result = run(self.toml_path, **kwargs)
        # reset cached results so they are re-read from (possibly new) filepath
        self._basin_results = None
        self._basin_outstate = None
        self._flow_results = None
        return result

    def update_state(self) -> None:
        """Update basin.state with the final state of the results, basin_state.nc (outstate)."""
        if not self.results_path.exists():
            raise ValueError(
                f"Results directory does not exist for model at {self.filepath}. "
                "Run the model first to produce results."
            )
        if not self.basin_outstate.filepath.exists():
            raise ValueError(
                f"basin_state.nc not found at {self.basin_outstate.filepath}. "
                "The model run may have failed before writing output state."
            )
        df = self.basin_outstate.df
        df.index += 1
        df.index.name = "fid"

        basin_node_df = self.filter_nodes("Basin")
        if set(df["node_id"]) != set(basin_node_df.index):
            raise ValueError("Basin ID mismatch, cannot use results as model state.")

        self.basin.state.df = DataFrame[BasinStateSchema](df)

    # methods relying on networkx. Discuss making this all in a subclass of Model
    def _upstream_nodes(self, node_id, stop_at_supply: bool = False, stop_at_node_type: str | None = None) -> set[int]:
        # get upstream nodes
        #     return list(nx.traversal.bfs_tree(self.graph, node_id, reverse=True))
        return upstream_nodes(
            graph=self.graph, node_id=node_id, stop_at_supply=stop_at_supply, stop_at_node_type=stop_at_node_type
        )

    def _downstream_nodes(self, node_id, stop_at_drain: bool = False, stop_at_node_type: str | None = None) -> set[int]:
        # get downstream nodes
        return downstream_nodes(
            graph=self.graph, node_id=node_id, stop_at_drain=stop_at_drain, stop_at_node_type=stop_at_node_type
        )
        # return list(nx.traversal.bfs_tree(self.graph, node_id))

    def get_upstream_basins(
        self, node_id, stop_at_supply: bool = False, stop_at_node_type: str | None = None
    ) -> GeoDataFrame[BasinAreaSchema]:
        # get upstream basin area
        upstream_node_ids = self._upstream_nodes(
            node_id, stop_at_supply=stop_at_supply, stop_at_node_type=stop_at_node_type
        )
        assert self.basin.area.df is not None
        return self.basin.area.df[self.basin.area.df.node_id.isin(upstream_node_ids)]

    def get_downstream_basins(
        self, node_id, stop_at_drain: bool = False, stop_at_node_type: str | None = None
    ) -> GeoDataFrame[BasinAreaSchema]:
        # get upstream basin area
        downstream_node_ids = self._downstream_nodes(
            node_id, stop_at_drain=stop_at_drain, stop_at_node_type=stop_at_node_type
        )
        assert self.basin.area.df is not None
        return self.basin.area.df[self.basin.area.df.node_id.isin(downstream_node_ids)]

    def node_id(self, key: str, authority: str | None = None) -> int:
        """Return the ID of the node with this key, see `ribasim_nl.keys`.

        The key of a node follows from its source data, so it identifies the node in every run, unlike its ID. In the
        coupled model the keys are unique per water authority, so pass the `authority` of the node as well.
        """
        node_ids = self._node_ids_with_key(key, authority)
        if len(node_ids) == 0 and self.node.df[KEY_COLUMN].isna().any():
            # a node that was added since the keys were last filled
            self.fill_keys()
            node_ids = self._node_ids_with_key(key, authority)
        if len(node_ids) != 1:
            of = "" if authority is None else f" of {authority}"
            raise KeyError(f"{len(node_ids)} nodes{of} with key {key!r}, expected 1")
        return int(node_ids[0])

    def _node_ids_with_key(self, key: str, authority: str | None) -> pd.Index:
        node_df = self.node.df
        mask = node_df[KEY_COLUMN] == key
        if authority is not None:
            mask &= node_df[AUTHORITY_COLUMN] == authority
        return node_df.index[mask]

    def node_ids(self, keys: Iterable[str], authority: str | None = None) -> list[int]:
        """Return the IDs of the nodes with these keys, in their order."""
        return [self.node_id(key, authority) for key in keys]

    def link_id(self, from_key: str, to_key: str, authority: str | None = None) -> int:
        """Return the ID of the link between the nodes with these keys."""
        from_node_id, to_node_id = self.node_id(from_key, authority), self.node_id(to_key, authority)
        link_df = self.link.df
        link_ids = link_df.index[(link_df["from_node_id"] == from_node_id) & (link_df["to_node_id"] == to_node_id)]
        if len(link_ids) != 1:
            raise KeyError(f"{len(link_ids)} links from {from_key!r} to {to_key!r}, expected 1")
        return int(link_ids[0])

    def fill_keys(self) -> None:
        """Give the nodes without a key one, see `ribasim_nl.keys.fill_keys`."""
        fill_keys(self)

    def validate_keys(self) -> None:
        """Check that every node has a key, and that the keys are unique, see `ribasim_nl.keys.validate_keys`."""
        validate_keys(self)

    def write(self, filepath: str | PathLike[str], *args: Any, **kwargs: Any) -> Path:
        """Write the model, after giving the nodes without a key one, if the model has keys, see `ribasim_nl.keys`.

        The `meta_` columns get one type each, see `typed_meta_columns`.
        """
        if KEY_COLUMN in self.node.df.columns:
            self.fill_keys()
            self.validate_keys()
        tables = [self.node, self.link, *(table for node in self._nodes() for table in node._tables())]
        for table in tables:
            if table.df is not None:
                typed_meta_columns(table.df)
        return super().write(filepath, *args, **kwargs)

    def find_node_id(self, ds_node_id=None, us_node_id=None, **kwargs) -> int:
        """Find a node_id by it's properties"""
        # get node table
        df = self.node.df

        # filter node ids by properties
        for column, value in kwargs.items():
            df = df[df[column] == value]

        # filter node ids by us and ds node
        if (ds_node_id is not None) or (us_node_id is not None):
            link_df = self.link.df
            if ds_node_id is not None:
                df = df[df.index.isin(link_df[link_df.to_node_id == ds_node_id].from_node_id)]
            if us_node_id is not None:
                df = df[df.index.isin(link_df[link_df.from_node_id == us_node_id].to_node_id)]

        # check if we didn't find 0 or multiple node_ids
        node_ids = df.index.to_list()
        if len(node_ids) == 0:
            raise ValueError(
                f"no node_id found with properties {kwargs} us_node_id {us_node_id} and ds_node_id {ds_node_id}"
            )
        if len(node_ids) > 1:
            raise ValueError(
                f"multiple node_ids found ({node_ids}) with properties {kwargs} us_node_id {us_node_id} and ds_node_id {ds_node_id}"
            )

        # return if successfull
        else:
            return node_ids[0]

    @property
    def unassigned_basin_area(self) -> GeoDataFrame[BasinAreaSchema]:
        """Get unassigned basin area"""
        assert self.basin.area.df is not None
        return self.basin.area.df[~self.basin.area.df.node_id.isin(self.filter_nodes("Basin").index)]

    @property
    def basin_node_without_area(self) -> GeoDataFrame[NodeSchema]:
        """Get basin node without area"""
        assert self.basin.area.df is not None
        basin_node_df = self.filter_nodes("Basin")
        return basin_node_df[~basin_node_df.index.isin(self.basin.area.df.node_id)]

    def upstream_node_id(self, node_id: int, link_type: Literal["flow", "control"] = "flow"):
        """Get upstream node_id(s)"""
        _df = self.link.df.set_index("to_node_id")
        _df = _df[_df.link_type == link_type]
        if node_id in _df.index:
            return _df.loc[node_id].from_node_id

    def upstream_profile(self, node_id: int) -> pd.DataFrame | GeoDataFrame:
        """Get upstream basin-profile"""
        upstream_node_id = self.upstream_node_id(node_id)

        node_type = self.node.df.loc[upstream_node_id].node_type
        if node_type != "Basin":
            raise ValueError(f"Upstream node_type is not a Basin, but {node_type}")
        else:
            return self.basin.profile[upstream_node_id]

    def downstream_node_id(self, node_id: int, link_type: Literal["flow", "control"] = "flow"):
        """Get downstream node_id(s)"""
        _df = self.link.df.set_index("from_node_id")
        _df = _df[_df.link_type == link_type]
        if node_id in _df.index:
            return _df.loc[node_id].to_node_id

    def downstream_profile(self, node_id: int) -> pd.DataFrame | GeoDataFrame:
        """Get upstream basin-profile"""
        downstream_node_id = self.downstream_node_id(node_id)

        node_type = self.node.df.loc[downstream_node_id].node_type
        if node_type != "Basin":
            raise ValueError(f"Upstream node_type is not a Basin, but {node_type}")
        else:
            return self.basin.profile[downstream_node_id]

    def set_gestuwd(self, weir_ids: Iterable[int]) -> None:
        """Set the node column `meta_gestuwd` of the Basins, Outlets and Pumps: whether a structure holds their level.

        The Pumps and the Outlets of `weir_ids` are gestuwd, as are the Basins upstream of them, and all Outlets
        downstream of these Basins, such as culverts.
        """
        weir_ids = pd.Index(weir_ids)
        node_types = self.node.df["node_type"]
        assert node_types.reindex(weir_ids).eq("Outlet").all(), "Expected Outlets as weirs"
        links = self.link.df[self.link.df["link_type"] == "flow"]
        structures = weir_ids.union(node_types.index[node_types == "Pump"])
        basins = links.loc[links["to_node_id"].isin(structures), "from_node_id"]
        basins = basins[basins.map(node_types).eq("Basin")]
        outlets = links.loc[links["from_node_id"].isin(basins), "to_node_id"]
        outlets = outlets[outlets.map(node_types).eq("Outlet")]
        index = node_types.index
        gestuwd = pd.Series(index.isin(structures) | index.isin(basins) | index.isin(outlets), index=index)
        self.node.df["meta_gestuwd"] = gestuwd.where(node_types.isin(["Basin", "Outlet", "Pump"]))

    def filter_nodes(self, node_type: str) -> GeoDataFrame[NodeSchema]:
        """Return the rows of the Node table of one node type.

        Cheaper than `model.<node_type>.node.df`, which builds and validates a new NodeTable on every access.
        """
        return self.node.df[self.node.df["node_type"] == node_type]

    def get_node_type(self, node_id: int):
        return self.node.df.at[node_id, "node_type"]

    def get_component(self, node_type: str):
        """Return model component for a given node_type string (e.g. 'Outlet' → model.outlet)"""
        return getattr(self, pascal_to_snake_case(node_type))

    def get_node(self, node_id: int):
        """Return model-node by node_id"""
        node_type = self.get_node_type(node_id)
        return self.get_component(node_type)[node_id]

    def remove_node(self, node_id: int, remove_links: bool = False) -> None:
        """Remove node from model"""
        node_type = None
        if node_id in self.node.df.index:
            node_type = self.get_node_type(node_id)
            # Remove from node table
            set_df_unvalidated(self.node, self.node.df.drop(node_id))

        if node_id in self.node._used_node_ids:
            self.node._used_node_ids.node_ids.remove(node_id)

        # remove from sub-tables (static, time, area, subgrid, etc)
        if node_type is not None:
            for table in self.get_component(node_type)._tables():
                if table.df is not None and "node_id" in table.df.columns:
                    df = table.df[table.df["node_id"] != node_id]
                    set_df_unvalidated(table, None if df.empty else df)
        # remove links
        if remove_links:
            for row in self.link.df[self.link.df.from_node_id == node_id].itertuples():
                self.remove_link(
                    from_node_id=cast(int, row.from_node_id),
                    to_node_id=cast(int, row.to_node_id),
                    remove_disconnected_nodes=False,
                )
            for row in self.link.df[self.link.df.to_node_id == node_id].itertuples():
                self.remove_link(
                    from_node_id=cast(int, row.from_node_id),
                    to_node_id=cast(int, row.to_node_id),
                    remove_disconnected_nodes=False,
                )

    def update_node(
        self,
        node_id,
        node_type,
        data: Sequence[TableModel] | None = None,
        node_properties: dict[str, object] | None = None,
    ) -> None:
        if node_properties is None:
            node_properties = {}
        existing_node_type = cast(str, self.node.df.at[node_id, "node_type"])

        # read existing table
        table = self.get_component(existing_node_type)

        # save node, so we can add it later
        node_dict = self.node.df.loc[node_id].to_dict()
        node_dict.pop("node_type")
        node_dict["node_id"] = node_id

        # remove node from all tables
        for attr in type(table).model_fields:
            sub_table = getattr(table, attr)
            df = sub_table.df
            if df is not None:
                if "node_id" in df.columns:
                    set_df_unvalidated(sub_table, df[df.node_id != node_id])
                else:
                    set_df_unvalidated(sub_table, df[df.index != node_id])

        # remove from used node-ids so we can add it again in the same table
        if node_id in self.node._used_node_ids:
            self.node._used_node_ids.node_ids.remove(node_id)

        # remove from global node table before re-adding to avoid duplicate index
        set_df_unvalidated(self.node, self.node.df[self.node.df.index != node_id])

        # add to table
        table = getattr(self, pascal_to_snake_case(node_type))
        if data is None:
            data = getattr(DEFAULT_TABLES, pascal_to_snake_case(node_type))
        table.add(Node(**node_dict), data)

        # sanitize node_dict
        drop_keys = ["node_id", "node_type", *list(node_properties.keys())]
        node_dict = {k: v for k, v in node_dict.items() if k not in drop_keys}

        # complete node_properties
        node_properties = {**node_properties, **node_dict}
        node_properties_to_table(table, node_properties, node_id)

    def apply_edits(
        self,
        edits_gpkg: Path,
        actions: Iterable[str],
        *,
        sort_by_order: bool = False,
        drop_na: bool = False,
    ) -> None:
        """Apply model edits stored in a GeoPackage, with a layer per edit method (action).

        Every row of the layer is a call of the method with the columns that are arguments of the method. A layer
        refers to nodes by their key, see `ribasim_nl.keys`: the column `node_key` gives the argument `node_id`,
        `to_basin_key` gives `to_basin_id`, and so on. It refers to a link by the keys of its two nodes, in the
        columns `link_from_key` and `link_to_key`, which give `link_id`.

        Args:
            edits_gpkg: GeoPackage with a layer per action, e.g. "merge_basins" or "remove_node"
            actions: names of the methods to apply, in this order
            sort_by_order: apply the rows in the order of an "order" column, if the layer has one
            drop_na: don't pass missing values, so the method's defaults are used
        """
        for action in actions:
            print(action)
            method = getattr(self, action)
            keywords = inspect.getfullargspec(method).args
            df = gpd.read_file(edits_gpkg, layer=action, fid_as_index=True)
            if sort_by_order and "order" in df.columns:
                df = df.sort_values("order")
            for row in df.itertuples():
                # itertuples rows are namedtuples, whose `_asdict` ty sees as a column
                values = cast(Any, row)._asdict()
                kwargs = {k: v for k, v in values.items() if k in keywords}
                try:
                    for argument in NODE_ARGUMENTS.intersection(keywords):
                        key = values.get(argument.removesuffix("_id") + "_key")
                        if pd.notna(key):
                            kwargs[argument] = self.node_id(key)
                    if "link_id" in keywords and pd.notna(values.get("link_from_key")):
                        kwargs["link_id"] = self.link_id(values["link_from_key"], values["link_to_key"])
                    if drop_na:
                        kwargs = {k: v for k, v in kwargs.items() if pd.notna(v)}
                    method(**kwargs)
                except Exception as e:
                    e.add_note(f"in model edit {action}({kwargs}), row {values['Index']}")
                    raise

    def update_nodes(self, node_ids: Iterable[int], node_type: str) -> None:
        """Change the node type of nodes with `update_node`, updating duplicated node_ids once."""
        for node_id in dict.fromkeys(node_ids):
            self.update_node(node_id=node_id, node_type=node_type)

    def remove_nodes(self, node_ids: Iterable[int], remove_links: bool = False) -> None:
        """Remove nodes with `remove_node`, removing duplicated node_ids once."""
        for node_id in dict.fromkeys(node_ids):
            self.remove_node(node_id, remove_links=remove_links)

    def add_control_node(
        self,
        to_node_id: int | list[int],
        data,
        ctrl_type: Literal["DiscreteControl", "ContinuousControl", "PidControl"] = "DiscreteControl",
        node_geom: Point | None = None,
        node_offset: int = 100,
        node_properties: dict[str, object] | None = None,
        node_id: int | None = None,
        link_id: int | None = None,
    ) -> None:
        """Add a control_node to the network

        Parameters
        ----------
        to_node_id : int | list
            node_id or list of node_ids to connect control node to
        data:
            data for the control node

        offset_node_id : int | None, optional
            User can explicitly specify a offset_node_id for a left-offset of the control-node. by default None
        node_geom : tuple | None, optional
            User can explicitly specify an Point for the control node. Has to be set if multiple to_node_ids are defined.
            If None, see node_offset. by default None
        node_offset : int, optional
            left-side offset of control node to to_node_id in case it's one node_id and node_geom is not defined, In other cases this value is ignored.
            By default 100
        node_properties: dict, optional
            extra properties to add to the control node id.
        node_id: int, optional
            ID of the control node, by default `next_node_id`. Reuse the ID of a node it replaces to keep IDs stable.
        link_id: int, optional
            ID of the control link, only with a single to_node_id. By default a new ID.

        """
        # define node
        if node_properties is None:
            node_properties = {}
        if node_geom is None:
            if isinstance(to_node_id, list):
                raise TypeError(f"to_node_id is a list ({to_node_id}. node_geom should be defined (is None))")
            else:
                linestring = self.link.df[self.link.df["to_node_id"] == to_node_id].iloc[0].geometry
                node_geom = left_of_end(linestring, node_offset)
                to_node_id = [to_node_id]

        if node_id is None:
            node_id = self.next_node_id
        assert node_id not in self.node.df.index, f"Node {node_id} already exists"
        node = Node(node_id=node_id, geometry=node_geom)

        # add node
        table = getattr(self, pascal_to_snake_case(ctrl_type))
        table.add(node, data)

        # add node properties
        node_properties_to_table(table, node_properties, node_id)

        # add links
        if isinstance(to_node_id, int):
            to_node_id = [to_node_id]
        assert link_id is None or len(to_node_id) == 1, f"A link_id needs a single to_node_id, got {to_node_id}"
        for _to_node_id in to_node_id:
            self.link.add(table[node_id], self.get_node(_to_node_id), link_id=link_id)

    def reverse_link(
        self,
        from_node_id: int | None = None,
        to_node_id: int | None = None,
        link_id: int | None = None,
    ) -> None:
        """Reverse a link"""
        if link_id is None:
            # get original link-data
            df = self.link.df.copy()
            df.loc[:, ["link_id"]] = df.index
            df = df.set_index(["from_node_id", "to_node_id"], drop=False)
            link_data: dict[str, Any] = dict(cast(Any, df).loc[from_node_id, to_node_id])
            link_id = link_data["link_id"]
        else:
            link_data = dict(self.link.df.loc[link_id])

        # revert node ids
        self.link.df.loc[link_id, ["from_node_id"]] = link_data["to_node_id"]
        self.link.df.loc[link_id, ["to_node_id"]] = link_data["from_node_id"]

        # revert geometry
        self.link.df.loc[link_id, ["geometry"]] = link_data["geometry"].reverse()

    def remove_link(  # ty: ignore[incompatible-method-override]
        self, from_node_id: int, to_node_id: int, remove_disconnected_nodes=True
    ) -> None:
        """Remove an link and disconnected nodes"""
        # get original link-data
        indices = self.link.df[
            (self.link.df.from_node_id == from_node_id) & (self.link.df.to_node_id == to_node_id)
        ].index

        # remove link from link-table
        self.remove_links(list(indices))

        # remove disconnected nodes
        if remove_disconnected_nodes:
            for node_id in [from_node_id, to_node_id]:
                if node_id not in self.link.df[["from_node_id", "to_node_id"]].to_numpy().ravel():
                    self.remove_node(node_id)

    def set_link_id(self, link_id: int, new_link_id: int) -> None:
        """Change the ID of a link, for instance to reuse the ID of a link it replaces"""
        assert link_id in self.link.df.index, f"Link {link_id} does not exist"
        assert new_link_id not in self.link.df.index, f"Link {new_link_id} already exists"
        set_df_unvalidated(self.link, self.link.df.rename(index={link_id: new_link_id}))
        self.link._used_link_ids.node_ids.discard(link_id)
        self.link._used_link_ids.add(new_link_id)

    def remove_links(self, link_ids: list[int]) -> None:
        """Remove links, and release their IDs so they can be reused"""
        set_df_unvalidated(self.link, self.link.df[~self.link.df.index.isin(link_ids)])
        self.link._used_link_ids.node_ids.difference_update(link_ids)

    def add_basin(self, geometry=None, tables=None, key: str | None = None, **kwargs) -> None:
        """Add a Basin with the next free node ID, and optionally with a `key`, by which it is referred to later."""
        assert geometry is not None, "a Basin needs a geometry"
        if key is not None and pd.notna(key):
            kwargs[KEY_COLUMN] = key
        # define node properties
        if "name" in kwargs:
            name = kwargs["name"]
            kwargs.pop("name")
        else:
            name = ""
        if pd.isna(name):
            name = ""

        node_properties = {k if k.startswith("meta_") else f"meta_{k}": v for k, v in kwargs.items()}

        # define tables, defaults if None
        if tables is None:
            tables = DEFAULT_TABLES.basin

        self.basin.add(Node(geometry=geometry, name=name, **node_properties), tables=tables)

    def connect_basins(self, from_basin_id, to_basin_id, node_type, geometry, tables=None, name="", **kwargs) -> None:
        if pd.isna(name):
            name = ""
        self.add_and_connect_node(
            from_basin_id=from_basin_id,
            to_basin_id=to_basin_id,
            node_type=node_type,
            geometry=geometry,
            tables=tables,
            name=name,
            **kwargs,
        )

    def add_node(self, node_type: str, geometry: Point, name="", tables=None, **kwargs) -> NodeData:
        """Add a node with a new node_id, using default tables if none are given.

        Keyword arguments are added as node properties, prefixed with `meta_` if they aren't already.
        """
        if pd.isna(name):
            name = ""

        # define node properties
        node_properties = {k if k.startswith("meta_") else f"meta_{k}": v for k, v in kwargs.items()}

        # define tables, defaults if None
        if tables is None:
            tables = getattr(DEFAULT_TABLES, pascal_to_snake_case(node_type))

        return self.get_component(node_type).add(Node(geometry=geometry, name=name, **node_properties), tables=tables)

    def add_and_connect_node(
        self, from_basin_id, to_basin_id, geometry, node_type, name="", tables=None, use_add_api: bool = True, **kwargs
    ) -> None:
        node = self.add_node(node_type=node_type, geometry=geometry, name=name, tables=tables, **kwargs)

        # add links from and to node
        node_pairs = [(self.get_node(from_basin_id), node), (node, self.get_node(to_basin_id))]
        if not use_add_api:
            self.add_links(node_pairs)
            return
        for from_node, to_node in node_pairs:
            try:
                self.link.add(from_node=from_node, to_node=to_node)
            except AttributeError as e:
                print(
                    f"Error in connecting {from_node.node_type} #{from_node.node_id} to {to_node.node_type} #{to_node.node_id}"
                )
                raise e

    def add_link(self, from_node, to_node, link_type="flow", name="", **kwargs) -> None:
        """Alternative method to add links to the model.

        model.link.add() sometimes raises AttributeError: `Flags`object has no attribute `_allows_duplicate_labels`
        when calling _concat(). It seems that the gpd.GeoDataFrame to add to the existing link-table, using a pydantic scheme,
        causes this exception. Untill this can be solved we bypass by concating a non-pydantic-schemed GeoDataFrame to the link-table.

        Args:
            from_node (int): Node to connect from
            to_node (int): Node to connect to
            link_type (str, optional): link-type. Defaults to "flow".
            name (str, optional): link name. Defaults to "".
            kwargs: additional attributes that will be passed as meta-values to the row in the dataframe
        """
        self.add_links([(from_node, to_node)], link_type=link_type, name=name, **kwargs)

    def add_links(self, node_pairs: list[tuple[NodeData, NodeData]], link_type="flow", name="", **kwargs) -> None:
        """Add straight links between pairs of (from_node, to_node), like `add_link`.

        Adding many links at once is much faster than calling `add_link` repeatedly, since the
        link table is validated once.
        """
        if len(node_pairs) == 0:
            return
        start_link_id = self.link.df.index.max() + 1
        link_ids = pd.RangeIndex(start_link_id, start_link_id + len(node_pairs), name="link_id")
        df = gpd.GeoDataFrame(
            data={
                "from_node_id": [from_node.node_id for from_node, _ in node_pairs],
                "to_node_id": [to_node.node_id for _, to_node in node_pairs],
                "link_type": link_type,
                "name": name,
                **kwargs,
            },
            geometry=[LineString([from_node.geometry, to_node.geometry]) for from_node, to_node in node_pairs],
            crs=self.crs,
            index=link_ids,
        )

        self.link.df = _concat([self.link.df, df])
        for link_id in link_ids:
            self.link._used_link_ids.add(link_id)
        self.link._used_link_ids.max_node_id = self.link.df.index.max()

    def add_basin_outlet(self, basin_id, geometry, node_type="Outlet", tables=None, **kwargs) -> None:
        # define node properties
        if "name" in kwargs:
            name = kwargs["name"]
            kwargs.pop("name")
        else:
            name = ""
        if pd.isna(name):
            name = ""

        node_properties = {k if k.startswith("meta_") else f"meta_{k}": v for k, v in kwargs.items()}

        # define tables, defaults if None
        if tables is None:
            tables = getattr(DEFAULT_TABLES, pascal_to_snake_case(node_type))

        # add outlet
        node = getattr(self, pascal_to_snake_case(node_type)).add(
            Node(geometry=geometry, name=name, **node_properties), tables=tables
        )

        # add links from and to node
        self.link.add(self.basin[basin_id], node)
        link_geometry = cast(
            LineString, self.link.df.set_index(["from_node_id", "to_node_id"]).at[(basin_id, node.node_id), "geometry"]
        )

        # add boundary
        geometry = shapely.affinity.scale(link_geometry, xfact=1.05, yfact=1.05, origin="center").boundary.geoms[1]
        # geometry = link_geometry.interpolate(1.05, normalized=True)
        boundary_node = self.level_boundary.add(Node(geometry=geometry), tables=DEFAULT_TABLES.level_boundary)
        self.link.add(node, boundary_node)

    def replace_flow_boundaries_by_level_boundaries(self) -> None:
        """Replace each FlowBoundary by a LevelBoundary, with an Outlet on its link to the node downstream.

        The Outlet is placed 10 m from the boundary, or at 10% of links of at most 20 m.
        """
        for row in self.flow_boundary.node.df.itertuples():
            node_id = cast(int, row.Index)
            basin_node_id = self.downstream_node_id(node_id)

            # get link geometry and remove link
            link_id = self.link.df[self.link.df["from_node_id"] == node_id].index[0]
            link_geometry = cast(LineString, self.link.df.at[link_id, "geometry"])
            self.link.df = self.link.df[self.link.df.index != link_id]

            # outlet node.geometry 10m from upstream or at 10% of link.geometry
            if link_geometry.length > 20:
                outlet_node_geometry = link_geometry.interpolate(10)
            else:
                outlet_node_geometry = link_geometry.interpolate(0.1, normalized=True)

            # change flow_boundary to level_boundary and add outlet_node
            self.update_node(node_id, node_type="LevelBoundary")
            outlet_node = self.outlet.add(
                node=Node(geometry=outlet_node_geometry, name=row.name), tables=default_tables.outlet
            )

            # remove old links and add 2 new
            split_link_geometries = split_line(link_geometry, outlet_node_geometry)
            assert len(split_link_geometries) == 2, f"Outlet of {node_id} does not split its link"
            left_link_geometry, right_link_geometry = split_link_geometries
            self.link.add(self.level_boundary[node_id], outlet_node, geometry=left_link_geometry)
            self.link.add(outlet_node, self.basin[basin_node_id], geometry=right_link_geometry)

    def reverse_direction_at_node(self, node_id) -> None:
        for link_id in self.link.df[
            (self.link.df.from_node_id == node_id) | (self.link.df.to_node_id == node_id)
        ].index:
            self.reverse_link(link_id=link_id)

    def select_basin_area(self, geometry: Polygon | MultiPolygon, tolerance: float = 0.001) -> pd.Series:
        """Select the basin areas that equal `geometry`, or else each of its polygons.

        Geometries are taken as equal if their boundaries are on average at most `tolerance` m apart. That allows for
        the differences between the results of versions of GEOS, which can also merge or separate adjacent parts of an
        area. So without a basin area that equals a polygon, the basin areas that together make it up are selected, or
        else the polygon is split from the basin areas that cover it, as basin areas of the same nodes. Polygons on
        average narrower than `tolerance` are slivers, which differ between versions of GEOS, and are not selected.
        """
        geometry = shapely.force_2d(geometry)
        if not isinstance(geometry, Polygon | MultiPolygon):
            raise TypeError("geometry cannot be used for selection, is not a (Multi)Polygon")

        assert self.basin.area.df is not None
        selected = self._basin_areas_equal(geometry, tolerance)
        if selected.empty:
            for i, polygon in enumerate(shapely.get_parts(geometry).tolist()):
                if not polygon_parts(polygon, tolerance):
                    continue
                fids = self._basin_areas_equal(polygon, tolerance)
                if fids.empty:
                    fids = self._basin_areas_within(polygon, tolerance)
                if fids.empty:
                    fids = self._split_basin_areas(polygon, tolerance)
                if fids.empty:
                    raise ValueError(f"Not any basin area equals, makes up or covers polygon {i} of input geometry")
                selected = selected.append(fids)
        return pd.Series(self.basin.area.df.index.isin(selected), index=self.basin.area.df.index)

    def _basin_areas_equal(self, geometry: Polygon | MultiPolygon, tolerance: float) -> pd.Index:
        """The fids of the basin areas that equal `geometry`."""
        assert self.basin.area.df is not None
        areas = self.basin.area.df.geometry
        areas = areas[areas.intersects(geometry)]
        return areas.index[areas.symmetric_difference(geometry).area <= tolerance * geometry.length]

    def _basin_areas_within(self, geometry: Polygon | MultiPolygon, tolerance: float) -> pd.Index:
        """The fids of the basin areas within `geometry` that together equal it, or none."""
        assert self.basin.area.df is not None
        areas = self.basin.area.df.geometry
        areas = areas[areas.intersects(geometry)]
        # mostly within, so not a neighbour with a sliver across the boundary
        within = areas[
            (areas.difference(geometry).area <= tolerance * areas.length)
            & (areas.intersection(geometry).area >= areas.area / 2)
        ]
        if within.empty or within.union_all().symmetric_difference(geometry).area > tolerance * geometry.length:
            return pd.Index([])
        return within.index

    def _split_basin_areas(self, polygon: Polygon, tolerance: float) -> pd.Index:
        """Split `polygon` from the basin areas that cover it, as new basin areas of the same nodes.

        A basin area within the polygon, but for slivers, is taken whole. Returns the fids of the basin areas that make
        up the polygon, or none if the basin areas do not cover it.
        """
        assert self.basin.area.df is not None
        areas = self.basin.area.df.geometry
        areas = areas[areas.intersects(polygon)]
        if areas.empty or polygon.difference(areas.union_all()).area > tolerance * polygon.length:
            return pd.Index([])
        fids = []
        for fid, area in zip(areas.index.to_numpy(), areas.to_numpy(), strict=True):
            part = polygon_parts(area.intersection(polygon), tolerance)
            if not part:
                continue
            rest = polygon_parts(area.difference(polygon), tolerance)
            if not rest:
                fids.append(fid)
                continue
            new_fid = self.basin.area.df.index.max() + 1
            self.basin.area.df.loc[new_fid] = self.basin.area.df.loc[fid]
            self.basin.area.df.loc[[fid, new_fid], "geometry"] = [MultiPolygon(rest), MultiPolygon(part)]  # ty: ignore[invalid-assignment]
            fids.append(new_fid)
        # enlarging the table drops its CRS
        if self.basin.area.df.crs is None:
            self.basin.area.df.crs = self.crs
        return pd.Index(fids)

    def update_basin_area(self, node_id: int, geometry: Polygon | MultiPolygon) -> None:
        """Give the basin areas that `geometry` selects to `node_id`, see `select_basin_area`."""
        assert self.basin.area.df is not None
        mask = self.select_basin_area(geometry)
        self.basin.area.df.loc[mask, ["node_id"]] = node_id

    def add_basin_area(
        self,
        geometry: BaseGeometry,
        node_id: int | None = None,
        meta_streefpeil: float | None = None,
        tolerance: float = 0.001,
    ) -> None:
        """Add `geometry` to the basin area of Basin `node_id`, taking it from the other basin areas.

        Without `node_id`, it is added to the one Basin within `geometry`. The polygons on average narrower than
        `tolerance` are slivers, which are not added, see `select_basin_area`.
        """
        assert self.basin.area.df is not None
        if geometry.geom_type not in ("Polygon", "MultiPolygon"):
            raise ValueError(f"geometry-type {geometry.geom_type} is not valid. Provide (Multi)Polygon instead")
        polygons = polygon_parts(geometry, tolerance)
        if not polygons:
            return
        geometry = MultiPolygon(polygons)

        # if node_id is None, get an available node_id
        basin_node_df = self.filter_nodes("Basin")
        if pd.isna(node_id):
            basin_df = basin_node_df[basin_node_df.within(geometry)]
            if basin_df.empty:
                raise ValueError("No basin-node within basin area, specify node_id explicitly")
            elif len(basin_df) > 1:
                raise ValueError(
                    f"Multiple basin-nodes within area: {basin_df.index.to_numpy()}. Specify node_id explicitly"
                )
            else:
                node_id = basin_df.index[0]
        elif node_id not in basin_node_df.index:
            raise ValueError(f"Node_id {node_id} is not a basin")

        self._remove_from_basin_areas(geometry, tolerance)
        data = {"node_id": [node_id], "geometry": [geometry]}
        if meta_streefpeil is not None:
            data = {**data, "meta_streefpeil": [meta_streefpeil]}
        area_df = gpd.GeoDataFrame(data, crs=self.crs)
        area_df.index.name = "fid"
        area_df.index += self.basin.area.df.index.max() + 1
        self.basin.area.df = GeoDataFrame[BasinAreaSchema](pd.concat([self.basin.area.df, area_df]))

    def _remove_from_basin_areas(self, geometry: MultiPolygon, tolerance: float) -> None:
        """Remove `geometry` from the basin areas, leaving out the slivers that remain, and the empty basin areas."""
        df = self.basin.area.df
        assert df is not None
        hit = df.index[df.intersects(geometry)]
        if hit.empty:
            return
        rests = {fid: polygon_parts(df.geometry[fid].difference(geometry), tolerance) for fid in hit}
        remaining = [MultiPolygon(rests[fid]) if rests.get(fid) else g for fid, g in df.geometry.items()]
        df = df.set_geometry(gpd.GeoSeries(remaining, index=df.index, crs=df.crs))
        self.basin.area.df = GeoDataFrame[BasinAreaSchema](
            df[[fid not in rests or bool(rests[fid]) for fid in df.index]]
        )

    def move_node(self, node_id: int, geometry: Point) -> None:
        # update geometry
        self.node.df.loc[node_id, ["geometry"]] = geometry  # ty: ignore[invalid-assignment]

        # reset all links
        link_ids = self.link.df[
            (self.link.df.from_node_id == node_id) | (self.link.df.to_node_id == node_id)
        ].index.to_list()
        self.reset_link_geometry(link_ids=link_ids)

    def report_basin_area(self) -> None:
        assert self.filepath is not None
        gpkg = self.filepath.with_name("basin_node_area_errors.gpkg")
        self.unassigned_basin_area.to_file(gpkg, layer="unassigned_basin_area")

        self.basin_node_without_area.to_file(gpkg, layer="unassigned_basin_node")

    def report_internal_basins(self):
        assert self.filepath is not None
        gpkg = self.filepath.with_name("internal_basins.gpkg")
        basin_node_df = self.filter_nodes("Basin")
        df = basin_node_df[~basin_node_df.index.isin(self.link.df.from_node_id)]
        df.to_file(gpkg)
        return df

    def find_closest_basin(self, geometry: BaseGeometry, max_distance: float | None) -> NodeData:
        """Find the closest basin_node."""
        # only works when basin area are defined
        if self.basin.area.df is None:
            raise ValueError("No basin.area table defined for model")

        # get distance of geometry to basin / area
        distance_to_model_df = self.basin.area.df.distance(geometry)

        # get basin node-id
        basin_node_id = cast(int, self.basin.area.df.at[distance_to_model_df.idxmin(), "node_id"])

        # check if distance isn't too large
        if max_distance is not None and distance_to_model_df.min() > max_distance:
            raise Exception(
                f"Closest basin {basin_node_id} further than {max_distance} from geometry: {distance_to_model_df.min()}"
            )

        return self.basin[basin_node_id]

    def fix_unassigned_basin_area(self, method: str = "within", distance: float = 100) -> None:
        """Assign a Basin node_id to a Basin / Area if the Area doesn't contain a basin node_id.

        Args:
            method (str): method to find basin node_id; `within` or `closest`. First start with `within`. Default is `within`
            distance (float, optional): for method closest, the distance to find an unassigned basin node_id. Defaults to 100.
        """
        if self.basin.area.df is None:
            raise ValueError("Assign Basin Area to your model first")
        basin_node_df = self.filter_nodes("Basin")
        basin_area_df = self.basin.area.df[~self.basin.area.df.node_id.isin(basin_node_df.index)]

        for row in basin_area_df.itertuples():
            area_geometry = cast(BaseGeometry, row.geometry)
            if method == "within":
                # check if area contains basin-nodes
                basin_df = basin_node_df[basin_node_df.within(area_geometry)]

            elif method == "closest":
                basin_df = basin_node_df[basin_node_df.within(area_geometry)]
                # if method is `distance` and basin_df is emtpy we create a new basin_df
                if basin_df.empty:
                    basin_df = basin_node_df[basin_node_df.distance(area_geometry) < distance]

            else:
                raise ValueError(f"Supported methods are 'within' or 'closest', got '{method}'.")

            # check if basin_nodes within area are not yet assigned an area
            basin_df = basin_df[~basin_df.index.isin(self.basin.area.df.node_id)]

            # if we have one node left we are done
            if len(basin_df) == 1:
                self.basin.area.df.at[cast(int, row.Index), "node_id"] = basin_df.index[0]

    def reset_link_geometry(self, link_ids: list[int] | None = None) -> None:
        node_df = self.node.df
        df = self.link.df[self.link.df.index.isin(link_ids)] if link_ids is not None else self.link.df

        for row in df.itertuples():
            from_geometry = cast(Point, node_df.at[row.from_node_id, "geometry"])
            to_geometry = cast(Point, node_df.at[row.to_node_id, "geometry"])
            from_point = Point(from_geometry.x, from_geometry.y)
            to_point = Point(to_geometry.x, to_geometry.y)
            geometry = LineString([from_point, to_point])
            self.link.df.loc[row.Index, ["geometry"]] = geometry  # ty: ignore[invalid-assignment]

    @property
    def link_from_node_type(self) -> pd.Series:
        return self.link.df.from_node_id.map(self.node.df["node_type"])

    @property
    def link_to_node_type(self) -> pd.Series:
        return self.link.df.to_node_id.map(self.node.df["node_type"])

    def split_basin(
        self,
        line: LineString | None = None,
        basin_id: int | None = None,
        geometry: LineString | None = None,
        assign_unique_node: bool = True,
    ) -> None:
        """Split the basin area that `geometry` crosses in two parts along it.

        The basin area is the one of `basin_id` that the line crosses, or else the one that contains its middle. The
        parts keep its node, or with `assign_unique_node`, go to the one Basin within them that has no basin area.
        """
        if geometry is None:
            if line is None:
                raise ValueError("geometry cannot be None")
            else:
                DeprecationWarning("value `line` in split_basin funtion is deprecated. Use `geometry` in stead.")
                geometry = line

        if self.basin.area.df is None:
            raise ValueError("provide basin / area table first")

        line_centre = geometry.interpolate(0.5, normalized=True)

        # if basin_id is supplied, we select by that first
        if basin_id is not None:
            basin_area_df = self.basin.area.df.loc[self.basin.area.df.node_id == basin_id]
            basin_area_df = basin_area_df[basin_area_df.intersects(geometry)]
            if len(basin_area_df) > 1:
                mask = ~(
                    basin_area_df.contains(geometry.boundary.geoms[0])
                    | basin_area_df.contains(geometry.boundary.geoms[1])
                )
                basin_area_df = basin_area_df[mask]

        else:
            basin_area_df = self.basin.area.df[self.basin.area.df.contains(geometry.interpolate(0.5, normalized=True))]

        if len(basin_area_df) == 0:
            raise ValueError("No basin-areas intersecting cut_line")
        elif len(basin_area_df) > 1:
            raise ValueError("Multiple Overlapping basin-areas intersecting cut_line")

        # get all we need and remove area from basin.area.df
        basin_fid = int(cast(int, basin_area_df.iloc[0].name))
        basin_geometry = basin_area_df.iloc[0].geometry
        basin_node_id = basin_area_df.iloc[0].node_id
        self.basin.area.df = self.basin.area.df[self.basin.area.df.index != basin_fid]

        # get the polygon to cut
        basin_geoms = list(basin_geometry.geoms)
        cut_idx = next(idx for idx, i in enumerate(basin_geoms) if i.contains(line_centre))

        # split it
        right_basin_poly, left_basin_poly = split_basin(basin_geoms[cut_idx], geometry).geoms

        # concat left-over polygons to the right-side
        right_basin_poly = [right_basin_poly]
        left_basin_poly = [left_basin_poly]

        for idx, geom in enumerate(basin_geoms):
            if idx != cut_idx:
                if geom.distance(right_basin_poly[0]) < geom.distance(left_basin_poly[0]):
                    right_basin_poly += [geom]
                else:
                    left_basin_poly += [geom]

        right_basin_poly = MultiPolygon(right_basin_poly)
        left_basin_poly = MultiPolygon(left_basin_poly)

        # add polygons to area
        for poly in [right_basin_poly, left_basin_poly]:
            # by default the polygons keep the node of the basin area
            kwargs = {
                "node_id": basin_node_id,
                "geometry": poly,
            }

            # we override node_id to a unique basin-node within area, without basin area, if that is specified
            if assign_unique_node:
                basin_node_df = self.filter_nodes("Basin")
                within = basin_node_df.geometry.within(poly)
                if within.any():
                    node_ids = basin_node_df[within].index.to_list()
                    if node_ids[0] not in self.basin.area.df.node_id.to_numpy():
                        kwargs["node_id"] = node_ids[0]

            self.basin.area.df.loc[self.basin.area.df.index.max() + 1] = kwargs  # ty: ignore[invalid-assignment]

        if self.basin.area.df.crs is None:
            self.basin.area.df.crs = self.crs

    def redirect_link(self, link_id: int, from_node_id: int | None = None, to_node_id: int | None = None) -> None:
        if from_node_id is not None:
            self.link.df.loc[link_id, ["from_node_id"]] = from_node_id
        if to_node_id is not None:
            self.link.df.loc[link_id, ["to_node_id"]] = to_node_id

        self.reset_link_geometry(link_ids=[link_id])

    def deactivate_node(self, node_id: int) -> None:
        """Deactivate a node by setting its flow_rate to 0.0 or manning_n to 100.0, if possible."""
        node_type = self.get_node_type(node_id)
        df = getattr(self, pascal_to_snake_case(node_type)).static.df

        if "flow_rate" in df.columns:
            df.loc[df.node_id == node_id, ["flow_rate"]] = 0.0
        elif "manning_n" in df.columns:
            df.loc[df.node_id == node_id, ["manning_n"]] = 100.0
        else:
            raise ValueError(f"Cannot deactivate node of type {node_type}: no 'flow_rate' or 'manning_n' column found")

    def remove_unassigned_basin_area(self) -> None:
        assert self.basin.area.df is not None
        df = self.basin.area.df[~self.basin.area.df.index.isin(self.unassigned_basin_area.index)]
        if self.basin.area.df.node_id.duplicated().any():
            df = df.dissolve(by="node_id").reset_index()
            df.index.name = "fid"
        self.basin.area.df = GeoDataFrame[BasinAreaSchema](df)

    def dissolve_basin_area(self) -> None:
        """Make one basin area per Basin, the union of its basin areas, keeping the first values of other columns.

        Raises if a basin area belongs to no Basin.
        """
        df = self.basin.area.df
        assert df is not None
        unassigned = self.unassigned_basin_area
        assert unassigned.empty, (
            f"basin areas of nodes that are no Basin: {sorted(map(int, unassigned.node_id.unique()))}"
        )
        geometry = df.groupby("node_id")["geometry"].apply(lambda parts: union_polygons(parts.to_numpy()))
        df = df.drop(columns="geometry").groupby("node_id", as_index=False).first()
        df = gpd.GeoDataFrame(
            df,
            geometry=[MultiPolygon(polygon_parts(g)) for g in geometry.loc[df["node_id"]]],
            crs=self.crs,
        )
        df.index.name = "fid"
        self.basin.area.df = GeoDataFrame[BasinAreaSchema](df)

    def clean_basin_area(self) -> None:
        """Make the basin areas valid, without slivers, see `ribasim_nl.geometry.without_slivers`.

        Raises if a basin area is a sliver as a whole.
        """
        df = self.basin.area.df
        assert df is not None
        geometry = gpd.GeoSeries([without_slivers(g) for g in df.geometry], index=df.index, crs=df.crs)
        slivers = sorted(map(int, df.loc[geometry.is_empty, "node_id"]))
        assert not slivers, f"basin areas that are slivers as a whole, of node IDs: {slivers}"
        self.basin.area.df = GeoDataFrame[BasinAreaSchema](df.assign(geometry=geometry))

    def fill_basin_area_holes(self, areas_gpkg: Path, excluded: Polygon | MultiPolygon | None = None) -> None:
        """Give the parts of the areas of `areas_gpkg` that no basin area covers to a Basin, one basin area per Basin.

        The uncovered part of an area goes to the Basin that covers most of that area, and an area that none covers to
        the Basin it shares the longest border with, preferably in the same drainage area, as in the lumping, see
        `ribasim_nl.lumping.network.fill_holes`. What lies within `excluded` is not part of the model: it is removed
        from the basin areas, and not filled. Raises if a basin area belongs to no Basin, or a Basin has no basin area.
        """
        self.dissolve_basin_area()
        areas = read_areas(areas_gpkg, "areas").to_crs(self.crs)
        if excluded is not None:
            excluded = MultiPolygon(polygon_parts(excluded))
            self._remove_from_basin_areas(excluded, tolerance=0.001)
            areas["geometry"] = gpd.GeoSeries(
                [
                    MultiPolygon(parts) if (parts := polygon_parts(g.difference(excluded), 0.001)) else None
                    for g in shapely.make_valid(areas.geometry.to_numpy())
                ],
                index=areas.index,
                crs=areas.crs,
            )
        drainage_areas = read_layer(areas_gpkg, "drainage_areas", explode=False, code_column="CODE")
        assert drainage_areas is not None, f"no layer drainage_areas in {areas_gpkg}"
        df = self.basin.area.df
        assert df is not None
        filled = fill_holes(df[["node_id", "geometry"]], areas, drainage_areas.to_crs(self.crs))
        df = gpd.GeoDataFrame(df.drop(columns="geometry").merge(filled, on="node_id"), crs=self.crs)
        df.index.name = "fid"
        self.basin.area.df = GeoDataFrame[BasinAreaSchema](df)
        without_area = self.basin.node.df.index.difference(pd.Index(df["node_id"]))
        assert without_area.empty, f"Basins without basin area: {sorted(map(int, without_area))}"

    def explode_basin_area(self, remove_z=True) -> None:
        assert self.basin.area.df is not None
        df = self.basin.area.df.explode().reset_index(drop=True)
        df.index.name = "fid"
        self.basin.area.df = GeoDataFrame[BasinAreaSchema](df)

        if remove_z:
            self.basin.area.df.loc[:, "geometry"] = gpd.GeoSeries(
                shapely.force_2d(self.basin.area.df.geometry.to_numpy()), crs=self.basin.area.df.crs
            )

    def remove_basin_area(self, geometry) -> None:
        mask = self.select_basin_area(geometry)
        assert self.basin.area.df is not None
        self.basin.area.df = self.basin.area.df[~mask]

    def merge_basins(
        self,
        node_id: int | None = None,
        to_node_id: int | None = None,
        are_connected=True,
    ) -> None:
        if node_id not in self.node.df.index or self.node.df.at[node_id, "node_type"] != "Basin":
            raise ValueError(f"{node_id} is not a basin")
        assert node_id is not None
        assert to_node_id is not None
        assert self.basin.area.df is not None
        to_node_type = self.node.df.at[to_node_id, "node_type"]
        if to_node_type not in ["Basin", "FlowBoundary", "LevelBoundary"]:
            raise ValueError(
                f'{to_node_id} not of valid type: {to_node_type} not in ["Basin", "FlowBoundary", "LevelBoundary"]'
            )

        if are_connected and (to_node_type != "FlowBoundary"):
            self._graph = None  # set self._graph to None, so it will regenerate on currend link-table
            graph = self.graph.to_undirected(as_view=True)
            # connecting flow-nodes are the common neighbors, provided the basins are not linked directly
            connecting_node_ids = (
                [] if graph.has_edge(node_id, to_node_id) else sorted(nx.common_neighbors(graph, node_id, to_node_id))
            )

            if len(connecting_node_ids) == 0:
                raise ValueError(f"basin {node_id} not a direct neighbor of basin {to_node_id}")

            # remove flow-node and connected links
            for connecting_node_id in connecting_node_ids:
                self.remove_node(connecting_node_id, remove_links=True)

        # get a complete link-list to modify
        link_ids = self.link.df[self.link.df.from_node_id == node_id].index.to_list()
        link_ids += self.link.df[self.link.df.to_node_id == node_id].index.to_list()

        # correct link from and to attributes
        self.link.df.loc[self.link.df.from_node_id == node_id, "from_node_id"] = to_node_id
        self.link.df.loc[self.link.df.to_node_id == node_id, "to_node_id"] = to_node_id

        # remove self-connecting link in case we merge to flow-boundary
        if to_node_type == "FlowBoundary":
            mask = (self.link.df.from_node_id == to_node_id) & (self.link.df.to_node_id == to_node_id)
            self.link.df = self.link.df[~mask]

        # reset link geometries
        self.reset_link_geometry(link_ids=link_ids)

        # merge area if basin has any assigned to it
        if to_node_type == "Basin":
            if node_id in self.basin.area.df.node_id.to_numpy():
                poly = self.basin.area.df.set_index("node_id").at[node_id, "geometry"]

                # polygon could be a series op polygons
                if isinstance(poly, pd.Series):
                    poly = poly.union_all()
                poly = cast(BaseGeometry, poly)

                # if it is a polygon we convert it to multipolygon
                if isinstance(poly, Polygon):
                    poly = MultiPolygon([poly])

                # if to_node_id has area we union both areas
                if len(self.basin.area.df.loc[self.basin.area.df.node_id == to_node_id]) == 1:
                    poly = poly.union(
                        cast(BaseGeometry, self.basin.area.df.set_index("node_id").at[to_node_id, "geometry"])
                    )

                    self.basin.area.df.loc[self.basin.area.df.node_id == to_node_id, ["geometry"]] = poly  # ty: ignore[invalid-assignment]

                # else we add a record to basin
                else:
                    self.basin.area.df.loc[self.basin.area.df.index.max() + 1] = {  # ty: ignore[invalid-assignment]
                        "node_id": to_node_id,
                        "geometry": poly,
                    }

            if self.basin.area.df.crs is None:
                self.basin.area.df.crs = self.crs

        # if node type is flow_boundary, we change type to LevelBoundary
        if to_node_type == "FlowBoundary":
            self.update_node(to_node_id, "LevelBoundary", data=[level_boundary.Static(level=[0.0])])

        # finally we remove the basin
        self.remove_node(node_id)

    def merge_outlets(self, outlet_a_id: int | None = None, outlet_b_id: int | None = None) -> pd.Series:
        """Merge outlet_b into outlet_a. Outlet a is considered upstream, and b donwstream."""
        assert outlet_a_id is not None
        assert outlet_b_id is not None
        assert self.get_node_type(outlet_a_id) == "Outlet" and self.get_node_type(outlet_b_id) == "Outlet"

        assert self.outlet.static.df is not None
        outlet_a = self.node.df.loc[outlet_a_id].copy()
        outlet_b = self.node.df.loc[outlet_b_id].copy()
        assert isinstance(outlet_a, pd.Series) and isinstance(outlet_b, pd.Series)

        # Remove the upstream (outlet_a) control nodes of a type that also controls outlet_b before link
        # redirection, keeping the downstream one. Others are kept, such as the DiscreteControl of an
        # outlet that is merged with an inlet with a FlowDemand, since an Outlet can have both.
        control_links = self.link.df[self.link.df.link_type == "control"]
        upstream_ctrl_ids = control_links.loc[control_links.to_node_id == outlet_a_id, "from_node_id"]
        downstream_ctrl_ids = control_links.loc[control_links.to_node_id == outlet_b_id, "from_node_id"]
        downstream_ctrl_types = {self.get_node_type(i) for i in downstream_ctrl_ids}
        for ctrl_node_id in upstream_ctrl_ids:
            if self.get_node_type(ctrl_node_id) in downstream_ctrl_types:
                self.remove_node(ctrl_node_id, remove_links=True)

        # correct link from and to attributes (collect all links connected to either outlet for geometry reset)
        link_ids = self.link.df[
            (self.link.df.from_node_id.isin([outlet_a_id, outlet_b_id]))
            | (self.link.df.to_node_id.isin([outlet_a_id, outlet_b_id]))
        ].index.to_list()

        # Remove outlet_b from the links
        self.link.df.loc[self.link.df.from_node_id == outlet_b_id, "from_node_id"] = outlet_a_id
        self.link.df.loc[self.link.df.to_node_id == outlet_b_id, "to_node_id"] = outlet_a_id

        # Merge geometry
        avg_x = (outlet_a.geometry.x + outlet_b.geometry.x) / 2
        avg_y = (outlet_a.geometry.y + outlet_b.geometry.y) / 2
        self.node.df.loc[outlet_a_id, "geometry"] = Point(avg_x, avg_y)  # ty: ignore[invalid-assignment]

        # Take the max_downstream_level of outlet_b, which belongs to the downstream model, per control state
        static = self.outlet.static.df
        is_a = static.node_id == outlet_a_id
        static_b = static.loc[static.node_id == outlet_b_id]
        if static_b["control_state"].notna().any():
            levels_b = static_b.set_index("control_state")["max_downstream_level"]
            levels = static.loc[is_a, "control_state"].map(levels_b)
        else:
            assert len(static_b) == 1, f"Outlet {outlet_b_id} should have one static row without control_state."
            levels = pd.Series(static_b["max_downstream_level"].iloc[0], index=static.index[is_a])
        # a missing max_downstream_level of outlet_b means no limit, so keep that of outlet_a
        static.loc[is_a, "max_downstream_level"] = levels.fillna(static.loc[is_a, "max_downstream_level"])

        # Remove outlet_b
        self.remove_node(outlet_b_id)
        self.reset_link_geometry(link_ids=link_ids)

        return outlet_a

    def invalid_topology_at_node(self, link_type: str = "flow") -> gpd.GeoDataFrame:
        """Check if the neighbor amount of the two nodes connected by the given link meet the minimum requirements."""
        df_node = self.node.df
        # Join df_link with df_node to get the node types at both ends
        df_graph = self.link.df.join(df_node[["node_type"]], on="from_node_id", how="left")
        df_graph = df_graph.rename(columns={"node_type": "from_node_type"})

        df_graph = df_graph.join(df_node[["node_type"]], on="to_node_id", how="left")
        df_graph = df_graph.rename(columns={"node_type": "to_node_type"})

        errors = []

        # filter graph by link type
        df_graph = df_graph.loc[df_graph["link_type"] == link_type]

        # count occurrence of "from_node" which reflects the number of outneighbors
        from_node_count = df_graph.groupby("from_node_id").size().reset_index(name="from_node_count")

        # append from_node_count column to from_node_id and from_node_type
        from_node_info = (
            df_graph[["from_node_id", "from_node_type"]]
            .drop_duplicates()
            .merge(from_node_count, on="from_node_id", how="left")
        )
        from_node_info = from_node_info[["from_node_id", "from_node_count", "from_node_type"]]

        # add the node that is not the upstream of any other nodes
        from_node_info = self._add_source_sink_node(df_node["node_type"], from_node_info, "from")

        # loop over all the "from_node" and check if they have enough outneighbor
        for row in from_node_info.to_dict("records"):
            # from node's outneighbor
            min_outneighbors = link_amount[link_type][row["from_node_type"]][2]
            if row["from_node_count"] < min_outneighbors:
                node_id = row["from_node_id"]
                errors += [
                    {
                        "geometry": df_node.at[node_id, "geometry"],
                        "node_id": node_id,
                        "node_type": df_node.at[node_id, "node_type"],
                        "exception": f"must have at least {min_outneighbors} outneighbor(s) (got {row['from_node_count']})",
                    }
                ]

        # count occurrence of "to_node" which reflects the number of inneighbors
        to_node_count = df_graph.groupby("to_node_id").size().reset_index(name="to_node_count")

        # append to_node_count column to result
        to_node_info = (
            df_graph[["to_node_id", "to_node_type"]].drop_duplicates().merge(to_node_count, on="to_node_id", how="left")
        )
        to_node_info = to_node_info[["to_node_id", "to_node_count", "to_node_type"]]

        # add the node that is not the downstream of any other nodes
        to_node_info = self._add_source_sink_node(df_node["node_type"], to_node_info, "to")

        # loop over all the "to_node" and check if they have enough inneighbor
        for row in to_node_info.to_dict("records"):
            min_inneighbors = link_amount[link_type][row["to_node_type"]][0]
            if row["to_node_count"] < min_inneighbors:
                node_id = row["to_node_id"]
                errors += [
                    {
                        "geometry": df_node.at[node_id, "geometry"],
                        "node_id": node_id,
                        "node_type": df_node.at[node_id, "node_type"],
                        "exception": f"must have at least {min_inneighbors} inneighbor(s) (got {row['to_node_count']})",
                    }
                ]

        if len(errors) > 0:
            return gpd.GeoDataFrame(errors, crs=self.crs).set_index("node_id")
        else:
            return gpd.GeoDataFrame(
                [], columns=["node_id", "node_type", "exception"], geometry=gpd.GeoSeries(crs=self.crs)
            ).set_index("node_id")

    def validate_link_source_destination(self) -> None:
        """Check if links exist with reversed source-destination"""
        # remove function when this is available: https://github.com/Deltares/Ribasim/issues/2140
        df = self.link.df

        # on tuples we can easily check duplicates irrespective of order
        duplicated_links = pd.Series(
            list(
                zip(
                    np.minimum(df["from_node_id"], df["to_node_id"]),
                    np.maximum(df["from_node_id"], df["to_node_id"]),
                    strict=True,
                )
            ),
            index=df.index,
        ).duplicated(keep=False)

        # if links are duplicated in reversed source-destination we raise an Exception
        if duplicated_links.any():
            raise ValueError(
                f"Links found with reversed source-destination: {list(df[duplicated_links].reset_index()[['link_id', 'from_node_id', 'to_node_id']].to_dict(orient='index').values())}"
            )

    def _impose_settings(self) -> None:
        """Impose custom settings that we want to apply to each Ribasim-NL model."""
        # "input" is the default, but we read models with the old default ".",
        # causing it to stay there unless we change it here.
        self.input_dir = Path("input")
        # Avoid large databases by writing some tables to NetCDF
        if self.basin.time.df is not None:
            self.basin.time.filepath = Path("basin_time.nc")
        self.solver.discrete_control_interval = DISCRETE_CONTROL_INTERVAL
        # Track where the water comes from, which costs little with the tracer transport of the core
        self.experimental.concentration = True
