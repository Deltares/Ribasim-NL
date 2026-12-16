# %%
"""Functions to apply on a shapely.geometry"""

from typing import get_type_hints, overload

import numpy as np
import shapely
from shapely.geometry import LineString, MultiPolygon, Point, Polygon
from shapely.geometry.base import BaseGeometry
from shapely.ops import polygonize, polylabel, substring

from ribasim_nl.generic import _validate_inputs


def basin_to_point(basin_polygon: Polygon | MultiPolygon, tolerance: float | None = None) -> Point:
    """Return a representative point for the basin; centroid if it is within (Multi)Polygon or polylabel if not.

    Parameters
    ----------
    basin_polygon : Polygon | MultiPolygon
        (Multi)Polygon to get representative point for
    tolerance: None | float
        Enforce a tolerance by which the point is to be within the polygon

    Returns
    -------
    Point
        Representative point for the basin
    """
    if tolerance is not None:
        basin_polygon = basin_polygon.buffer(-tolerance)

    point = basin_polygon.centroid

    # if point not within basin, we return polylabel
    if not point.within(basin_polygon):
        # polylabel only works on polygons; we use largest polygon if input is MultiPolygon
        if isinstance(basin_polygon, MultiPolygon):
            basin_polygon = sort_basins(list(basin_polygon.geoms))[-1]
        point = polylabel(basin_polygon)

    return point


@overload
def sort_basins(basin_polygons: MultiPolygon) -> MultiPolygon: ...
@overload
def sort_basins(basin_polygons: list[Polygon]) -> list[Polygon]: ...
def sort_basins(basin_polygons: MultiPolygon | list[Polygon]) -> MultiPolygon | list[Polygon]:
    """Sort basins in a MultiPolygon or list of Polygons on .area in ascending order (small to large).

    Parameters
    ----------
    basin_polygons : MultiPolygon | list[Polygon]
        MultiPolygon or list of polygons to be sorted

    Returns
    -------
    MultiPolygon | list[Polygon]
        MultiPolygon with sorted polygons
    """

    # sorting function
    def basin_sorter(polygon):
        return polygon.area

    if isinstance(basin_polygons, MultiPolygon):
        return MultiPolygon(sorted(basin_polygons.geoms, key=basin_sorter))
    else:
        return sorted(basin_polygons, key=basin_sorter)


def split_basin(basin_polygon: Polygon, line: LineString) -> MultiPolygon:
    """Split a polygon with a line into two polygons.

    Credits to https://kuanbutts.com/2020/07/07/subdivide-polygon-with-linestring/

    Parameters
    ----------
    basin_polygon : Polygon
        Polygon to cut into two
    line : LineString
        Cutline fro the Polygon

    Returns
    -------
    MultiPolygon
        Multipolygon with two polygons
    """
    _validate_inputs(split_basin, polygon=basin_polygon, line=line)

    unioned = basin_polygon.boundary.union(line)

    # use polygonize geos operator and filter out poygons outside of origina input polygon
    keep_polys = [poly for poly in polygonize(unioned) if poly.representative_point().within(basin_polygon)]

    # remaining polygons are the split polys of original shape
    if len(keep_polys) != 2:
        raise ValueError(
            f"""
                         Cut should always result in a MultiPolygon with 2 polygons, not {len(keep_polys)}.
                         Make sure you draw a correct cutline trough the polygon
                         """
        )

    # return sorted basins; smallest go first
    return MultiPolygon(sort_basins(keep_polys))


def split_basin_multi_polygon(basin_polygon: MultiPolygon, line: LineString) -> tuple[MultiPolygon, MultiPolygon]:
    line_centre = line.interpolate(0.5, normalized=True)

    # get the polygon to cut
    basin_geoms = list(basin_polygon.geoms)
    if len(basin_geoms) == 0:
        cut_idx = 0
    else:
        try:
            cut_idx = next(idx for idx, i in enumerate(basin_geoms) if i.contains(line_centre))
        except StopIteration:
            cut_idx = next(idx for idx, i in enumerate(basin_geoms) if line.intersects(i))

    # split it
    right_basin_poly, left_basin_poly = split_basin(basin_geoms[cut_idx], line).geoms

    # concat left-over polygons to the right-side
    right_basin_poly = [right_basin_poly]
    left_basin_poly = [left_basin_poly]

    for idx, geom in enumerate(basin_geoms):
        if idx != cut_idx:
            if geom.distance(right_basin_poly[0]) < geom.distance(left_basin_poly[0]):
                right_basin_poly += [geom]
            else:
                left_basin_poly += [geom]

    return MultiPolygon(right_basin_poly), MultiPolygon(left_basin_poly)


# Polygons that are on average at most this wide are slivers, which have no meaningful area but draw as lines on a map
SLIVER_WIDTH = 0.001  # m


def is_sliver(polygons: Polygon | np.ndarray, tolerance: float = SLIVER_WIDTH) -> np.ndarray:
    """Whether polygons are on average at most `tolerance` wide, taken as their area divided by their perimeter."""
    return np.asarray(shapely.area(polygons) <= tolerance * shapely.length(polygons))


def polygon_parts(geometry: BaseGeometry, tolerance: float = 0.0) -> list[Polygon]:
    """The polygons of a geometry that are on average wider than `tolerance`, so without slivers, see `is_sliver`."""
    parts = shapely.get_parts(shapely.get_parts(geometry))
    return [p for p in parts if isinstance(p, Polygon) and not is_sliver(p, tolerance)]


def without_slivers(geometry: BaseGeometry, tolerance: float = SLIVER_WIDTH) -> MultiPolygon:
    """The geometry made valid, as a MultiPolygon without the parts and holes that are slivers, see `is_sliver`.

    Removing a sliver hole fills it.
    """
    polygons = [
        Polygon(part.exterior, [ring for ring in part.interiors if not is_sliver(Polygon(ring), tolerance)])
        for part in polygon_parts(shapely.make_valid(geometry), tolerance)
    ]
    result = MultiPolygon(polygons)
    assert result.is_valid, f"removing the slivers made the geometry invalid: {shapely.is_valid_reason(result)}"
    return result


def union_polygons(polygons: np.ndarray, tolerance: float = 0.001) -> BaseGeometry:
    """The union of polygons, as `shapely.union_all`, but checked.

    GEOS can lose or add whole parts in a union with slivers. A union is wrong if it exceeds the area of the polygons
    together by more than `tolerance` times their perimeter, or is further than `tolerance` from a point inside a
    polygon that is not a sliver, on average wider than 100 times `tolerance`. Then the union is taken again with a
    fixed precision of `tolerance`, or if that fails, without slivers.
    """
    total = shapely.area(polygons).sum() + tolerance * shapely.length(polygons).sum()
    solid = polygons[shapely.area(polygons) > 100 * tolerance * shapely.length(polygons)]
    points = shapely.point_on_surface(solid)

    def right(union: BaseGeometry) -> bool:
        return bool(union.area <= total and shapely.dwithin(union, points, tolerance).all())

    union = shapely.union_all(polygons)
    if right(union):
        return union
    try:
        union = shapely.union_all(polygons, grid_size=tolerance)
    except shapely.errors.GEOSException:
        union = shapely.union_all([p for polygon in polygons for p in polygon_parts(polygon, tolerance)])
    assert right(union), "GEOS cannot make a union of these polygons"
    return union


def without_overlaps(polygons: np.ndarray, tolerance: float = SLIVER_WIDTH) -> np.ndarray:
    """The polygons without their overlaps: of two overlapping polygons the smaller keeps the overlap.

    Of polygons with the same area, the first keeps it. Overlaps that are slivers, on average at most `tolerance` wide,
    are kept by both, see `is_sliver`. A polygon that loses an overlap becomes a MultiPolygon without slivers.
    """
    area = shapely.area(polygons)
    rank = np.lexsort((np.arange(len(polygons)), area)).argsort()
    left, right = shapely.STRtree(polygons).query(polygons, predicate="intersects")
    result = polygons.copy()
    for i in np.unique(left):
        smaller = right[(left == i) & (rank[right] < rank[i])]
        overlapping = [p for p in polygons[smaller] if polygon_parts(shapely.intersection(polygons[i], p), tolerance)]
        if overlapping:
            parts = polygon_parts(shapely.difference(polygons[i], union_polygons(np.array(overlapping))), tolerance)
            assert parts, f"polygon {i} lies within smaller polygons"
            result[i] = MultiPolygon(parts)
    return result


def connected_parts(
    geometry: Polygon | MultiPolygon, point: Point, tolerance: float = 0.001
) -> tuple[Polygon | MultiPolygon, list[Polygon]]:
    """Split a (Multi)Polygon in the parts connected to the part that contains `point`, and the other parts.

    Parts at most `tolerance` apart are connected, also through other parts. That joins parts that versions of GEOS
    leave touching or a sliver apart. The connected parts are returned as Polygon if there is one.
    """
    parts = list(geometry.geoms) if isinstance(geometry, MultiPolygon) else [geometry]
    connected = {i for i, part in enumerate(parts) if part.distance(point) <= tolerance}
    assert connected, "no part contains the point"
    while joined := {
        i
        for i, part in enumerate(parts)
        if i not in connected and any(part.distance(parts[j]) <= tolerance for j in connected)
    }:
        connected |= joined
    keep = [parts[i] for i in sorted(connected)]
    others = [part for i, part in enumerate(parts) if i not in connected]
    return (keep[0] if len(keep) == 1 else MultiPolygon(keep)), others


@overload
def drop_z(geometry: LineString) -> LineString: ...
@overload
def drop_z(geometry: MultiPolygon) -> MultiPolygon: ...
@overload
def drop_z(geometry: Point) -> Point: ...
@overload
def drop_z(geometry: Polygon) -> Polygon: ...
def drop_z(geometry: LineString | MultiPolygon | Point | Polygon) -> LineString | Point | Polygon | MultiPolygon:
    """Drop the z-coordinate of a geometry if it has.

    Parameters
    ----------
    geometry : LineString | MultiPolygon | Point | Polygon
        Input geometry

    Returns
    -------
    LineString | Point | Polygon | MultiPolygon
        Output geometry
    """
    # TODO: There is a built-in method in `shapely` that does this: `shapely.force_2d(geometry)`.
    #  Transition to this built-in approach?
    #  Suggestion transition strategy:
    #  Change this function to `return shapely.force_2d()` and raise a warning that this function will deprecated.

    # MultiPolygon
    if isinstance(geometry, MultiPolygon):
        geometry = MultiPolygon([drop_z(poly) for poly in geometry.geoms])

    elif geometry.has_z:
        # LineString
        if isinstance(geometry, LineString):
            geometry = LineString([(x, y) for x, y, _ in geometry.coords])

        # Point
        elif isinstance(geometry, Point):
            geometry = Point(geometry.xy[0][0], geometry.xy[1][0])

        # Polygon
        elif isinstance(geometry, Polygon):
            exterior = [(x, y) for x, y, _ in geometry.exterior.coords]
            interiors = [[(x, y) for x, y, _ in ring.coords] for ring in geometry.interiors]
            geometry = Polygon(exterior, interiors)

        else:
            raise ValueError(
                f"""
                             geometry.geom_type = {geometry.geom_type} not supported.
                              supported geometry.types are: {get_type_hints(drop_z)["geometry"]}
                              """
            )

    return geometry


def line_between(line: LineString, start: Point, end: Point) -> LineString:
    """The part of a line between the points nearest to two points, connected to these points.

    :param line: line, drawn from `start` to `end`
    :param start: first point
    :param end: last point
    :return: line that starts at `start` and ends at `end`
    """
    from_distance, to_distance = line.project(start), line.project(end)
    assert from_distance < to_distance, f"{start} must lie before {end} along the line"
    part = substring(line, from_distance, to_distance)
    return LineString([start, *part.coords[1:-1], end])


def left_of_end(line: LineString, distance: float) -> Point:
    """The point at `distance` to the left of the end of `line`, square to its last segment.

    This is where the offset curve of the line ends, also when that curve would break into parts at the bends of a long
    line, which made `parallel_offset` place a point far from the end.
    """
    coords = np.asarray(line.coords)[:, :2]
    segments = np.diff(coords, axis=0)
    lengths = np.hypot(segments[:, 0], segments[:, 1])
    assert (lengths > 0).any(), f"Line without length: {line}"
    dx, dy = segments[lengths > 0][-1] / lengths[lengths > 0][-1]
    x, y = coords[-1]
    return Point(x - dy * distance, y + dx * distance)


def link(point_from: Point, point_to: Point) -> LineString:
    """Create a LineString geometry between two Point geometries, dropping z-coordinate if any

    Args:
        point_from (Point): _description_
        point_to (Point): _description_

    Returns
    -------
        LineString: LineString without z-coordinate
    """
    # TODO: This could be one-liner without the need to (explicitly) re-initiate any points. There are two options:
    #  (1) Use the `shapely.force_2d()`-function on both Point-instances:
    #      `return LineString([shapely.force_2d(point_from), shapely.force_2d(point_to)])` (exactly the same behaviour);
    #  (2) Use the `shapely.force_2d()`-function on the LineString-instances:
    #      `return shapely.force_2d(LineString([point_from, point_to]))` (should be the same/similar behaviour).
    if point_from.has_z:
        point_from = Point(point_from.x, point_from.y)
    if point_to.has_z:
        point_to = Point(point_to.x, point_to.y)
    return LineString((point_from, point_to))


def split_line(
    line: LineString,
    point: Point,
    *,
    tolerance: float = 0.1,
) -> tuple[LineString] | tuple[LineString, LineString]:
    """Split a line into two lines based on a point.

    As the built-in `shapely.ops.split` is not designed to do this splitting, its use should be avoided.

    This line-splitting function uses the splitting point as part of the newly generated lines.

    Args:
        line (LineString): line to be split
        point (Point): point to mark split-location
        tolerance (float, optional): tolerance of distance from point to line, defaults to 0.1.

    Returns
    -------
        tuple[LineString] | tuple[LineString, LineString]: a tuple of one or two LineString-objects
    """
    # point is too far from the line: no splitting
    if point.distance(line) > tolerance:
        return (line,)

    # point is too close to the line's end: no splitting
    distance = line.project(point)
    if distance <= tolerance or distance >= line.length - tolerance:
        return (line,)

    # find splitting index
    coordinates = np.array(line.coords)
    segments = coordinates[1:] - coordinates[:-1]
    seg_lengths = np.linalg.norm(segments, axis=1)
    cum_lengths = np.cumsum(seg_lengths)
    i = np.searchsorted(cum_lengths, distance) + 1

    # create split lines
    line1 = LineString([*coordinates[:i], point])
    line2 = LineString([point, *coordinates[i:]])
    return line1, line2


def snap_boundaries_to_other_line(line: LineString, other_line: LineString, tolerance: float = 0.1) -> LineString:
    """Snap the boundaries of line to the boundary or link/vertice of other_line if boundaries are within tolerance"""
    coords = list(line.coords)
    start_pt, end_pt = line.boundary.geoms

    # modify other_start_pt if within tolerance
    if start_pt.distance(other_line) < tolerance:
        if start_pt.distance(other_line.boundary) < tolerance:
            pt = next(i for i in other_line.boundary.geoms if i.distance(start_pt) < tolerance)
        else:
            pt = line.interpolate(line.project(start_pt))
        coords[0] = (pt.x, pt.y)

    # modify end_start_pt if within tolerance
    if end_pt.distance(other_line) < tolerance:
        if end_pt.distance(other_line.boundary) < tolerance:
            pt = next(i for i in other_line.boundary.geoms if i.distance(end_pt) < tolerance)
        else:
            pt = line.interpolate(line.project(end_pt))
        coords[-1] = (pt.x, pt.y)

    return LineString(coords)
