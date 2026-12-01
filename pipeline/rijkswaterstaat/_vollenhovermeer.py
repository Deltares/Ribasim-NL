# %%
"""Derive the Basin area and the profile of the Vollenhovermeer, see https://github.com/Deltares/Ribasim-NL/issues/1105.

Not a DVC stage: it needs the Basin areas of the coupled model, which is built from the model of the main water system
that this adds a Basin to. Run it when the Basin areas around the Vollenhovermeer change, and track the updated
`basins_user_data.gpkg` with `pixi run dvc add`. `2_basins.py` reads its layers `add_basins` and `level_area`.

The Vollenhover Kanaal, the Vollenhovermeer and the Kadoelermeer lie between the Noordoostpolder and the old land, from
Blokzijl to the Kadoelen barrier, where they are open to the Zwarte Meer. Their Basin area is the space that the Basin
areas of the models around them leave empty, with the reed lands and the channels to the structures on their shores. It
ends where their water meets the Basin area of the Zwarte Meer.

Baseline has bed levels up to the Kadoelen barrier only, and surface levels of the land between the dikes. So the
profile combines:

- the land, with its surface levels of Baseline;
- the water, with the bed levels that Baseline has of the Zwarte Meer, scaled to the surface of this water, and not
  deeper than the deepest bed level of Baseline in this Basin, in the channel at Kadoelen.
"""

from typing import cast

import geopandas as gpd
import numpy as np
import pandas as pd
import pyogrio
import shapely
from ribasim_nl.bgt_water import read_bgt_water
from ribasim_nl.raster import DEFAULT_PERCENTILES, sample_level_area
from scipy.interpolate import griddata
from shapely.geometry import LineString, MultiPolygon, Point, Polygon
from shapely.geometry.base import BaseGeometry
from shapely.ops import nearest_points

from ribasim_nl import CloudStorage

cloud = CloudStorage()

NAME = "Vollenhovermeer"
AUTHORITY = "Rijkswaterstaat"
# The Top10NL waters of this Basin, and the Basin that they are open to
WATER_BODIES = ["Vollenhoverkanaal", "Vollenhovermeer", "Kadoelermeer"]
OPEN_TO = "Zwarte Meer"
# Around the waters, the Basin areas that enclose the empty space [m]
SEARCH_DISTANCE = 1000.0
# Empty space that is narrower than this lies between two Basin areas that do not quite meet [m]. The narrowest channel
# to a structure, that of weir 858A, is 8 m wide.
MIN_WIDTH = 4.0
# Size of the cells on which the surface levels of the land are interpolated [m], that of the bathymetry
CELL_SIZE = 5.0

# input
coupled_model_gpkg = cloud.joinpath("Rijkswaterstaat/modellen/lhm_coupled/input/database.gpkg")
watervlak_gpkg = cloud.joinpath("Rijkswaterstaat/verwerkt/categorie_oppervlaktewater.gpkg")
baseline_gdb = cloud.joinpath("Basisgegevens/Baseline/baseline-nl_land-j23_6-v1/baseline.gdb")
raster_path = cloud.joinpath("Rijkswaterstaat/verwerkt/bathymetrie/bathymetrie-merged.tif")

# output
basins_user_data_gpkg = cloud.joinpath("Rijkswaterstaat/verwerkt/basins_user_data.gpkg")


def polygons(geometry: BaseGeometry) -> list[Polygon]:
    """The polygons of a geometry."""
    return [part for part in shapely.get_parts(geometry) if isinstance(part, Polygon)]


def part_with(geometry: BaseGeometry, point: Point) -> Polygon:
    """The polygon of `geometry` that contains `point`."""
    parts = [part for part in polygons(geometry) if part.contains(point)]
    assert len(parts) == 1, f"Expected one polygon with {point}, found {len(parts)}"
    return parts[0]


def empty_space(areas: gpd.GeoSeries, water: BaseGeometry, distance: float) -> Polygon:
    """The space with `water` that `areas` leave empty, up to `distance` around the water."""
    region = shapely.box(*water.bounds).buffer(distance, join_style="mitre")
    empty = region.difference(areas[areas.intersects(region)].union_all())
    largest = max(polygons(water), key=lambda part: part.area)
    return part_with(empty, largest.representative_point())


def close_at(
    space: Polygon, water: BaseGeometry, open_to: BaseGeometry, others: gpd.GeoSeries, distance: float
) -> Polygon:
    """The part of `space` with `water`, closed where the water meets the area `open_to`.

    The space ends at that area. Along the boundary that the water shares with it they stay open to each other, and
    from both ends of this boundary the space is closed straight to the nearest of the `others` areas within `distance`
    on the same shore: the line to it does not cross the water.
    """
    contact = shapely.line_merge(water.boundary.intersection(open_to.buffer(0.01)))
    assert isinstance(contact, LineString), f"The water meets the area in a {contact.geom_type}"
    closing = []
    for end in (Point(contact.coords[0]), Point(contact.coords[-1])):
        shore = [nearest_points(end, area)[1] for area in others[others.distance(end) < distance]]
        shore = [point for point in shore if LineString([end, point]).intersection(water).length < 0.1]
        assert shore, f"No area on the shore of {end}"
        closing.append(LineString([end, min(shore, key=end.distance)]))
    largest = max(polygons(water), key=lambda part: part.area)
    return part_with(space.difference(shapely.union_all(closing).buffer(0.05)), largest.representative_point())


def without_slivers(polygon: Polygon, width: float) -> Polygon:
    """The polygon without the parts that are narrower than `width`, keeping its boundary elsewhere."""
    wide = polygon.buffer(-width / 2).buffer(width / 2 + 0.5)
    return max(polygons(polygon.intersection(wide)), key=lambda part: part.area)


def land_levels(land: BaseGeometry, points: gpd.GeoDataFrame, cell_size: float) -> np.ndarray:
    """The surface level of each cell of `land`, interpolated between the `points` with an `ELEVATION`."""
    x0, y0, x1, y1 = land.bounds
    x, y = np.meshgrid(np.arange(x0 + cell_size / 2, x1, cell_size), np.arange(y0 + cell_size / 2, y1, cell_size))
    on_land = shapely.contains_xy(land, x.ravel(), y.ravel())
    x, y = x.ravel()[on_land], y.ravel()[on_land]
    xy = np.column_stack([points.geometry.x, points.geometry.y])
    elevation = points["ELEVATION"].to_numpy()
    levels = griddata(xy, elevation, (x, y), method="linear")
    # outside the convex hull of the points
    missing = np.isnan(levels)
    levels[missing] = griddata(xy, elevation, (x[missing], y[missing]), method="nearest")
    return levels


def level_area(
    water_area: float, water_profile: pd.DataFrame, bottom: float, land_area: float, land: np.ndarray
) -> pd.DataFrame:
    """The level-area table of a Basin with water and land, at the percentiles of the other Basins.

    :param water_area: surface of the water [m2]
    :param water_profile: level-area table that sets the share of the water that is wet per level
    :param bottom: lowest level of the water, levels of `water_profile` below it are raised to it [m]
    :param land_area: surface of the land [m2]
    :param land: surface levels of cells of equal size that cover the land [m]
    """
    assert water_profile["level"].is_monotonic_increasing and water_profile["area"].is_monotonic_increasing
    # the share of the water that is wet per level, of which the levels below the bottom make up its flat part
    water_share = (
        (water_profile["area"] / water_profile["area"].max()).groupby(water_profile["level"].clip(lower=bottom)).max()
    )
    land = np.sort(land)
    levels = np.unique(np.concatenate([water_share.index.to_numpy(), land]))
    assert levels[0] == bottom, f"The land is lower than the bottom of the water, {levels[0]} < {bottom}"
    wet = water_area * np.interp(levels, water_share.index.to_numpy(), water_share.to_numpy()) + land_area * (
        np.searchsorted(land, levels, side="right") / len(land)
    )
    total = water_area + land_area
    assert np.isclose(wet[-1], total), f"{wet[-1]} m2 is wet at the highest level, of {total} m2"
    # the bottom is flat, the percentiles above it follow
    area = np.array([wet[0], *[p / 100 * total for p in DEFAULT_PERCENTILES if p / 100 * total > wet[0]]])
    df = pd.DataFrame({"level": np.interp(area, wet, levels).round(2), "area": area.round()})
    df = df.drop_duplicates("level", keep="last").reset_index(drop=True)
    assert df["level"].is_monotonic_increasing and df["area"].is_monotonic_increasing, "The profile decreases"
    return df


def write_layer(df: pd.DataFrame, layer: str) -> None:
    """Replace the rows of `NAME` in a layer of the user data by `df`, making the layer if it is not there."""
    layers = pyogrio.list_layers(basins_user_data_gpkg)[:, 0]
    if layer in layers:
        existing = gpd.read_file(basins_user_data_gpkg, layer=layer)
        df = pd.concat([existing[existing["naam"] != NAME], df], ignore_index=True)
    pyogrio.write_dataframe(df, basins_user_data_gpkg, layer=layer, driver="GPKG")


# %% the Basin areas around the water, without that of this Basin if it is in the model already
node = gpd.read_file(coupled_model_gpkg, layer="Node", fid_as_index=True)
areas = gpd.read_file(coupled_model_gpkg, layer="Basin / area")
areas["authority"] = areas["node_id"].map(node["meta_waterbeheerder"])
areas["key"] = areas["node_id"].map(node["meta_key"])
areas = areas[~((areas["authority"] == AUTHORITY) & (areas["key"] == NAME))]
is_open_to = (areas["authority"] == AUTHORITY) & (areas["key"] == OPEN_TO)
open_to = areas[is_open_to].union_all()
assert isinstance(open_to, Polygon), f"The Basin area of {OPEN_TO} is a {open_to.geom_type}"

names = ", ".join(f"'{name}'" for name in WATER_BODIES)
water_bodies = gpd.read_file(watervlak_gpkg, layer="watervlak", where=f"naam IN ({names})")
assert set(water_bodies["naam"]) == set(WATER_BODIES), f"Found only the waters {set(water_bodies['naam'])}"
water_body = water_bodies.union_all()

# %% the Basin area
space = empty_space(areas.geometry, water_body, SEARCH_DISTANCE)
basin_area = without_slivers(
    close_at(space, water_body, open_to, areas[~is_open_to].geometry, SEARCH_DISTANCE), MIN_WIDTH
)
assert basin_area.is_valid and not basin_area.interiors, "The Basin area is not one polygon without holes"
assert basin_area.intersection(water_body).area > 0.999 * water_body.area, "The Basin area does not hold its water"
overlap = areas.geometry[areas.intersects(basin_area)].intersection(basin_area).area.sum()
assert overlap < 1.0, f"The Basin area overlaps other Basin areas by {overlap} m2"
print(f"Basin area of {basin_area.area / 1e6:.2f} km2, of which {water_body.area / 1e6:.2f} km2 is named water")

# %% the profile
water = cast(Polygon | MultiPolygon, read_bgt_water(basin_area, columns=["geometry"]).union_all()).intersection(
    basin_area
)
land = basin_area.difference(water)
bed = gpd.read_file(baseline_gdb, layer="bedlevel_points", bbox=basin_area.bounds)
bed = bed[bed.within(basin_area)]
assert not bed.empty, "Baseline has no bed levels in the Basin area"
surface = gpd.read_file(baseline_gdb, layer="surfacelevel_points", bbox=basin_area.buffer(100.0).bounds)
print(
    f"{water.area / 1e6:.2f} km2 of water, of which Baseline has bed levels of {len(bed) * CELL_SIZE**2 / 1e6:.2f} km2,"
    f" and {land.area / 1e6:.2f} km2 of land, with {surface.within(land).sum()} surface levels of Baseline"
)

# the bed levels of the water that this Basin is open to, in more detail than the percentiles of a profile
open_to_profile = sample_level_area(raster_path, open_to, percentiles=np.linspace(0, 100, 2001).tolist())
profile = level_area(
    water_area=water.area,
    water_profile=open_to_profile,
    bottom=float(bed["ELEVATION"].min()),
    land_area=land.area,
    land=land_levels(land, surface, CELL_SIZE),
)
print(profile.to_string())

# %% write
write_layer(gpd.GeoDataFrame({"naam": [NAME]}, geometry=[basin_area], crs=28992), "add_basins")
write_layer(profile.assign(naam=NAME)[["naam", "level", "area"]], "level_area")
