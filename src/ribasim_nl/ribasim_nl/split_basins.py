"""Split basins in a Ribasim model, based on pre-split basin polygons."""

import re
import typing
from itertools import combinations
from pathlib import Path

import geopandas as gpd
import pandas as pd
from pandera.typing.geopandas import GeoDataFrame
from ribasim import Node
from ribasim.geometry.node import NodeSchema
from ribasim.nodes import manning_resistance
from shapely.geometry import GeometryCollection, LineString, MultiLineString, Point
from shapely.geometry.base import BaseGeometry
from shapely.ops import linemerge, unary_union

from ribasim_nl import Model
from ribasim_nl.keys import KEY_COLUMN, nonempty
from ribasim_nl.parametrization.manning_resistance_table import use_water_profiles

# the key of a part of a Basin that is split from a file ends in the ID of the part in the file, see `split_part_key`
_SPLIT_PART_SUFFIX = re.compile(r"/\d+$")

# the distance in m within which the boundaries of two split basin polygons coincide
_COINCIDENT_DISTANCE = 0.01


def split_part_key(basin_key: str, part_id: int) -> str:
    """The key of a part of a Basin that is split from a file: the key of the Basin and the ID of the part in the file.

    See docs/dev/node-keys.qmd.
    """
    return f"{basin_key}/{part_id}"


def is_split_part(key: object) -> bool:
    """Whether a node key is that of a part of a Basin that is split from a file, see `split_part_key`."""
    return isinstance(key, str) and _SPLIT_PART_SUFFIX.search(key) is not None


# https://github.com/Deltares/Ribasim-NL/issues/554


class SplitBasins:
    """Replace one basin by pre-split basin polygons and reconnect its links."""

    def __init__(
        self,
        model: Model,
        splitted_basin_path: str | Path,
        basin_node_id_to_split: int,
        geometry_tolerance: float = 1.0,
        printing: bool = False,
    ):
        """Initialize splitter from a path to a polygon layer with the split basin parts."""
        self.model = model
        self.splitted_basin_gdf = gpd.read_file(splitted_basin_path, fid_as_index=True)
        self.basin_node_id_to_split = basin_node_id_to_split
        self.geometry_tolerance = geometry_tolerance
        self.printing = printing

    def run(self):
        """Run the full split workflow and return the updated model."""
        # implement the newly splitted basins in the model as new basins, without any connection (yet)
        newly_created_basins = self.create_new_basins()

        # redirect the connector nodes to the splitted basins
        self.redirect_connectors_to_new_basins(newly_created_basins=newly_created_basins)

        # connect the newly created basins with each other using MR
        self.add_manning_nodes_between_splitted_basins(newly_created_basins=newly_created_basins)

        # delete the original basin from the model
        self.model.remove_node(self.basin_node_id_to_split, False)
        return self.model

    def add_manning_nodes_between_splitted_basins(self, newly_created_basins: list[int]):
        """Add a ManningResistance node on each face that two split basin polygons share.

        The node is at the centroid of the face, with links from the one basin and to the other. Faces longer than the
        `geometry_tolerance` count, also where the two boundaries have different vertices, and pairs that overlap by
        more than its square are skipped. Two parts without a face that touch in a point that no other part touches are
        connected there. Each face gets its own node, so that the flow between open waters stays
        recognizable. They get the width of the BGT water along their links once these are routed, see
        `use_water_profiles`.
        """
        assert self.model.basin.area.df is not None

        basin_area = self.model.basin.area.df.loc[self.model.basin.area.df.node_id.isin(newly_created_basins)]
        basin_geometry = typing.cast(dict[int, BaseGeometry], basin_area.dissolve(by="node_id").geometry.to_dict())

        manning_data = manning_resistance.Static(length=[1000], manning_n=[0.04], profile_width=[10], profile_slope=[3])
        manning_node_ids = []

        for from_basin_id, to_basin_id in combinations(newly_created_basins, 2):
            from_basin_geometry = basin_geometry[from_basin_id]
            to_basin_geometry = basin_geometry[to_basin_id]
            if from_basin_geometry.distance(to_basin_geometry) > _COINCIDENT_DISTANCE:
                continue

            overlap_area = from_basin_geometry.intersection(to_basin_geometry).area
            if overlap_area > self.geometry_tolerance**2:
                if self.printing:
                    print(
                        f"Split basin {self.basin_node_id_to_split}: skipping pair {from_basin_id}-{to_basin_id}, "
                        f"which overlaps by {overlap_area:.1f} m2."
                    )
                continue

            # boundaries that coincide can have different vertices, which leaves only points of their exact intersection
            shared_boundary = to_basin_geometry.boundary.intersection(from_basin_geometry.buffer(_COINCIDENT_DISTANCE))
            contacts = self._touching_faces(shared_boundary)
            touching_faces = [face for face in contacts if face.length > self.geometry_tolerance]
            if not touching_faces:
                # Where a culvert crosses under the water, the polygon of the area it connects can cut across the
                # water, so that two parts touch in a point only. The water goes on there, see #1157. A point that a
                # third part touches as well is a corner.
                touching_faces = [
                    contact
                    for contact in contacts
                    if not any(
                        basin_geometry[basin_id].distance(contact) <= _COINCIDENT_DISTANCE
                        for basin_id in newly_created_basins
                        if basin_id not in (from_basin_id, to_basin_id)
                    )
                ]
            for touching_face in touching_faces:
                manning_node = self.model.manning_resistance.add(
                    Node(geometry=touching_face.centroid),
                    tables=[manning_data],
                )
                self.model.link.add(self.model.basin[from_basin_id], manning_node)
                self.model.link.add(manning_node, self.model.basin[to_basin_id])
                manning_node_ids.append(manning_node.node_id)
                if self.printing:
                    print(
                        f"Split basin {self.basin_node_id_to_split}: added ManningResistance "
                        f"between {from_basin_id}-{to_basin_id} on a face of {touching_face.length:.1f} m"
                    )

        # the placeholder profile is far narrower than most boezems, see #1127
        if manning_node_ids:
            use_water_profiles(self.model, manning_node_ids)
        return self.model

    def _touching_faces(self, geometry: BaseGeometry) -> list[LineString]:
        """Return line geometries representing shared basin boundary faces."""
        # Boundary intersections can contain empty lines or non-line geometry; only linework can become a face.
        line_geometries = [
            line_geometry for line_geometry in self._line_geometries(geometry) if line_geometry.length > 0
        ]
        if not line_geometries:
            return []

        if len(line_geometries) == 1:
            return line_geometries

        # Merge connected line fragments so one continuous face gets one ManningResistance node,
        # while clearly separated faces remain separate.
        # This avoids adding multiple ManningResistance nodes on the same face in case of minor topology artefacts that cause linework to be split into multiple fragments.
        unioned_geometry = unary_union(line_geometries)
        if isinstance(unioned_geometry, LineString):
            merged_geometry = unioned_geometry
        else:
            merged_geometry = linemerge(MultiLineString(self._line_geometries(unioned_geometry)))
        return self._line_geometries(merged_geometry)

    def _line_geometries(self, geometry: BaseGeometry) -> list[LineString]:
        """Return all line geometries contained in a geometry."""
        if geometry.is_empty:
            return []

        if isinstance(geometry, LineString):
            return [geometry]

        if isinstance(geometry, MultiLineString | GeometryCollection):
            return [
                line_geometry
                for sub_geometry in geometry.geoms
                for line_geometry in self._line_geometries(typing.cast(BaseGeometry, sub_geometry))
            ]

        return []

    def redirect_connectors_to_new_basins(self, newly_created_basins: list[int]):
        """Redirect links connected to the original basin to the nearest new split basin."""
        # find all connectors that are connected to the original basin
        assert self.model.basin.area.df is not None

        for connector_column, basin_column in [("to_node_id", "from_node_id"), ("from_node_id", "to_node_id")]:
            connector_node_ids_from_original_basin = self.model.link.df.loc[
                self.model.link.df[basin_column] == self.basin_node_id_to_split, connector_column
            ].dropna()

            # determine closest distance from the connector nodes to the new basins and redirect the connectors to the closest new basin
            for connector_node_id in connector_node_ids_from_original_basin:
                connector_node_id = int(connector_node_id)
                connector_node_geometry = typing.cast(
                    BaseGeometry, self.model.node.df.at[connector_node_id, "geometry"]
                )

                closest_basin_node_id = None
                closest_distance = float("inf")

                # loop through each splitted basin part to determine the shortest distance
                for new_basin_node_id in newly_created_basins:
                    new_basin_geometry = self.model.basin.area.df.loc[
                        self.model.basin.area.df.node_id == new_basin_node_id,
                        "geometry",
                    ].iloc[0]
                    new_basin_geometry = typing.cast(BaseGeometry, new_basin_geometry)

                    distance = connector_node_geometry.distance(new_basin_geometry)

                    # overwrite the closest distance and basin node_id
                    if distance < closest_distance:
                        closest_distance = distance
                        closest_basin_node_id = new_basin_node_id

                if self.printing:
                    print(f"Redirecting connector node {connector_node_id} to basin node {closest_basin_node_id}")
                if closest_basin_node_id is None:
                    raise ValueError(f"No closest basin found for connector node {connector_node_id}.")

                # redirect the connector node administratively to the closest new basin
                mask = (self.model.link.df[basin_column] == self.basin_node_id_to_split) & (
                    self.model.link.df[connector_column] == connector_node_id
                )
                self.model.link.df.loc[mask, basin_column] = closest_basin_node_id

                # redirect the connector node spatially to the closest new basin by changing the geometry of the connector node to the representative point of the closest new basin
                # retrieve the point geomeries to create a straight line between them
                geometry_connector_node = typing.cast(Point, self.model.node.df.at[connector_node_id, "geometry"])
                geometry_basin_node = typing.cast(Point, self.model.node.df.at[closest_basin_node_id, "geometry"])

                # create a straight line between the connector node and the closest new basin
                line_points = (
                    [geometry_basin_node, geometry_connector_node]
                    if basin_column == "from_node_id"
                    else [geometry_connector_node, geometry_basin_node]
                )
                new_geometry = LineString(line_points)
                self.model.link.df.loc[mask, "geometry"] = new_geometry  # ty: ignore[invalid-assignment]
        return self.model

    def create_new_basins(self):
        """Create basin nodes and basin tables for each supplied split basin polygon."""
        # store the newly created basins for later use
        newly_created_basins = []

        # loop through the splitted basin gdf and create new basins in the model for each geometry (which has been splitted)
        # the key of a part is that of the Basin that is split, and the ID of the part in the file
        node_df = self.model.node.df
        has_key = (
            KEY_COLUMN in node_df.columns and nonempty(node_df.loc[[self.basin_node_id_to_split], KEY_COLUMN]).all()
        )
        parent_key = node_df.at[self.basin_node_id_to_split, KEY_COLUMN] if has_key else None
        for new_basin in self.splitted_basin_gdf.itertuples():
            geometry = typing.cast(BaseGeometry, new_basin.geometry)
            new_node_id = self.model.next_node_id
            key = {KEY_COLUMN: split_part_key(str(parent_key), typing.cast(int, new_basin.Index))} if has_key else {}
            self.model.basin.add(
                Node(node_id=new_node_id, geometry=geometry.representative_point(), **key),
                tables=[],
            )

            # copy all tables (including its metadata) to the new basin. Replace the basin geometry in the next step.
            self._copy_basin_tables(
                original_node_id=self.basin_node_id_to_split,
                new_node_id=new_node_id,
            )

            # replace the new basin geometry in the area table
            assert self.model.basin.area.df is not None
            self.model.basin.area.df.loc[self.model.basin.area.df.node_id == new_node_id, "geometry"] = geometry  # ty: ignore[invalid-assignment]

            newly_created_basins.append(new_node_id)
            if self.printing:
                print(
                    f"Split basin {self.basin_node_id_to_split}: created basin {new_node_id} "
                    f"from split feature node_id={getattr(new_basin, 'node_id', None)}"
                )

        return newly_created_basins

    def _copy_basin_tables(self, original_node_id: int, new_node_id: int):
        """Copy all existing basin table rows from the original basin to a new basin node id."""
        for table in [
            self.model.basin.profile,
            self.model.basin.static,
            self.model.basin.time,
            self.model.basin.state,
            self.model.basin.area,
        ]:
            # skip if table does not exist
            if table.df is None:
                continue

            rows = table.df.loc[table.df.node_id == original_node_id].copy()
            rows["node_id"] = new_node_id
            table.df = pd.concat([table.df, rows], ignore_index=True)  # ty: ignore[invalid-assignment]


class NodeMetaCache:
    """Caching of 'meta_categorie'-data"""

    def __init__(self, model: Model):
        """Store the 'meta_categorie' as a series (node ID as index)."""
        self.meta_categorie = self.get_meta_categorie(model)

    @staticmethod
    def get_meta_categorie(model: Model) -> pd.Series:
        """Get the 'meta_categorie'-data."""
        nodes = model.node.df.copy(deep=True)
        return nodes["meta_categorie"]

    def set_meta_categorie(self, model: Model, fill_nan: bool = True) -> Model:
        """(Re)set the 'meta_categorie'-data.

        Optionally set all non-cached 'meta_categorie'-data to 'hoofdwater' (default).
        """
        nodes = model.node.df
        nodes["meta_categorie"] = self.meta_categorie.copy(deep=True)
        if fill_nan:
            nodes.loc[nodes["node_type"] == "Basin", "meta_categorie"] = nodes.loc[
                nodes["node_type"] == "Basin", "meta_categorie"
            ].fillna("hoofdwater")
        model.node.df = GeoDataFrame[NodeSchema](nodes.copy())
        return model
