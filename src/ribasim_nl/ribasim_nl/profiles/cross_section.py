"""
Definition of the 'Basin / profile'-table of Ribasim.

The definition of the basin profiles consists of a tabulated A(h)-relation. Every basin is split in 'doorgaand' and
'bergend' for which two different approaches apply regarding the definition of the A(h)-relation:
 'doorgaand':   The A(h)-relation is based on measured cross-sectional profiles of the hydro-objects representing this
                type (i.e., `main-route = True`).
 'bergend':     The A(h)-relation is based on 'Van der Gaast'-profiling in which cross-sectional profiles are assumed to
                be trapezoidal. The width (at the surface) of every hydro-object is based on a coupling to the BGT-data
                (see `./width.py`), and the depth is based on the so-called hydrotopes in the Netherlands (see
                `./hydrotopes.py`) in combination with a conversion table by Van der Gaast (see `./depth.py`), hence the
                name.
"""

import logging
import typing

import geopandas as gpd
import numpy as np
import pandas as pd

from ribasim_nl.geodataframe import sorted_sjoin
from ribasim_nl.profiles.path_finder import overlaps

LOG = logging.getLogger(__name__)


def weighted_average(values: np.ndarray, weights: np.ndarray) -> float:
    """Calculation of the weighted average.

    :param values: values to take the weighted average of
    :param weights: weights of the values

    :type values: numpy.array[float]
    :type weights: numpy.array[float]

    :return: weighted average
    :rtype: float
    """
    return sum(weights * values) / sum(weights)


def trapezoidal_profile(
    depth: float, width: float, z_ref: float = 0, slope: float = 1 / 3, min_width: float = 1e-3
) -> list[tuple[float, float]]:
    """Trapezoidal profile based on (maximum) depth, width (at surface), and slope.

    :param depth: (maximum) water depth
    :param width: width (at the surface)
    :param z_ref: reference (water) level, defaults to 0
    :param slope: slope (v/h) of the banks of the profile, defaults to 1/3
    :param min_width: spatial step for defining a horizontal bottom, defaults to 1e-3

    :type depth: float
    :type width: float
    :type z_ref: float, optional
    :type slope: float, optional
    :type min_width: float, optional

    :return: A(h)-relation description as a list of (h, W)-coordinates
    :rtype: list[tuple[float, float]]

    :raises ValueError: if `min_width` is less than or equal to zero
    """
    if min_width <= 0:
        msg = f"Bottom width must be larger than zero: {min_width=}"
        raise ValueError(msg)

    bottom_width = width - 2 * slope * depth
    return [(z_ref, width), (z_ref - depth, max(bottom_width, min_width))]


@typing.overload
def assign_basin_profiles(
    basins: gpd.GeoDataFrame, hydro_objects: gpd.GeoDataFrame, *, as_geo_dataframe: typing.Literal[True], **kwargs
) -> gpd.GeoDataFrame: ...


@typing.overload
def assign_basin_profiles(
    basins: gpd.GeoDataFrame,
    hydro_objects: gpd.GeoDataFrame,
    *,
    as_geo_dataframe: typing.Literal[False] = False,
    **kwargs,
) -> pd.DataFrame: ...


def assign_basin_profiles(
    basins: gpd.GeoDataFrame, hydro_objects: gpd.GeoDataFrame, **kwargs
) -> pd.DataFrame | gpd.GeoDataFrame:
    """Assign trapezoidal cross-sectional profiles to basins: 'bergend'.

    :param basins: geospatial data of basins
    :param hydro_objects: geospatial data of hydro-objects
    :param kwargs: optional arguments

    :key as_geo_dataframe: return profile table as a `geopandas.GeoDataFrame` (without geometry), defaults to False
    :key margin: spatial step for defining a horizontal bottom, defaults to 1e-3
    :key slope: slope (v/h) of the banks of the profile, defaults to 1/3

    :type basins: geopandas.GeoDataFrame
    :type hydro_objects: geopandas.GeoDataFrame

    :return: profile table
    :rtype: pandas.DataFrame | geopandas.GeoDataFrame (optional)
    """
    # optional arguments
    as_geo_dataframe: bool = kwargs.get("as_geo_dataframe", False)
    margin: float = kwargs.get("margin", 1e-3)
    slope: float = kwargs.get("slope", 1 / 3)

    # validate required data
    _ho_cols = hydro_objects.columns
    missing = [col for col in ("main-route", "width", "depth", "ht_code") if col not in _ho_cols]
    if any(missing):
        msg = f"Column-name(s) with required data missing: {missing=}"
        raise ValueError(msg)

    # warn if hydro-objects are a mix of 'doorgaand' and 'bergend'
    if len(hydro_objects["main-route"].unique()) > 1:
        LOG.critical("Basin profiles assigned without distinction in profile-type")

    # couple hydro-objects to basins
    gdf_joined = sorted_sjoin(basins, hydro_objects, how="left", predicate="intersects", lsuffix="basin", rsuffix="ho")
    gdf_joined = gdf_joined.dropna(subset="index_ho")
    gdf_joined = gdf_joined[
        overlaps(hydro_objects.geometry.loc[gdf_joined["index_ho"]].to_numpy(), gdf_joined.geometry.to_numpy())
    ]

    # weighted average of profile dimensions
    gdf_joined["length"] = hydro_objects.geometry.loc[gdf_joined["index_ho"]].length.values
    grouped = gdf_joined.groupby("node_id")
    width = grouped.apply(
        lambda row: weighted_average(row["width"].to_numpy(), row["length"].to_numpy()), include_groups=False
    )
    depth = grouped.apply(
        lambda row: weighted_average(row["depth"].to_numpy(), row["length"].to_numpy()), include_groups=False
    )
    length = grouped["length"].agg("sum")

    # concatenate profile-data
    depth.name = "depth"
    width.name = "width"
    dimensions = pd.concat([depth, width, length], axis=1, ignore_index=False)
    dimensions = pd.concat(
        [basins.set_index("node_id"), dimensions], axis=1, join="inner", ignore_index=False
    ).reset_index(drop=False)

    # clean up dataframe
    dimensions["meta_streefpeil"] = pd.to_numeric(dimensions["meta_streefpeil"], errors="coerce").fillna(0)

    # define basin-profiles
    df_profiles = dimensions.apply(
        lambda row: trapezoidal_profile(
            row["depth"], row["width"], float(row["meta_streefpeil"]), slope=slope, min_width=margin
        ),
        axis=1,
    ).explode()
    df_profiles = pd.DataFrame(df_profiles.tolist(), columns=["level", "area"], index=df_profiles.index)
    df_profiles["node_id"] = dimensions["node_id"]
    df_profiles["area"] *= dimensions["length"]
    df_profiles["area"] = np.maximum(df_profiles["area"], margin)

    # define 'Basin / profile'-table
    table = df_profiles[["node_id", "level", "area"]]

    # return table (optionally as GeoDataFrame)
    if as_geo_dataframe:
        return gpd.GeoDataFrame(table)
    return table


@typing.overload
def full_bgt_coverage(
    profiles_fixed: pd.DataFrame | gpd.GeoDataFrame,
    profiles_exp: pd.DataFrame | gpd.GeoDataFrame,
    basins: gpd.GeoDataFrame,
    bgt: gpd.GeoDataFrame,
    *,
    as_geo_dataframe: typing.Literal[True],
    **kwargs,
) -> gpd.GeoDataFrame: ...


@typing.overload
def full_bgt_coverage(
    profiles_fixed: pd.DataFrame | gpd.GeoDataFrame,
    profiles_exp: pd.DataFrame | gpd.GeoDataFrame,
    basins: gpd.GeoDataFrame,
    bgt: gpd.GeoDataFrame,
    *,
    as_geo_dataframe: typing.Literal[False] = False,
    **kwargs,
) -> pd.DataFrame: ...


def full_bgt_coverage(
    profiles_fixed: pd.DataFrame | gpd.GeoDataFrame,
    profiles_exp: pd.DataFrame | gpd.GeoDataFrame,
    basins: gpd.GeoDataFrame,
    bgt: gpd.GeoDataFrame,
    **kwargs,
) -> pd.DataFrame | gpd.GeoDataFrame:
    """Enforce full usage of BGT-data per basin by including it in the profiles' A(h)-relation.

    The storing profile of a basin is scaled, so that the flowing and the storing profile together have the BGT water
    of the basin as area at the top. Profiles that already hold more are left as they are.

    :param profiles_fixed: non-expandable basin profiles (i.e., 'doorgaand')
    :param profiles_exp: expandable basin profiles (i.e., 'bergend')
    :param basins: basin polygons
    :param bgt: BGT-dataset
    :param kwargs: optional arguments

    :key as_geo_dataframe: enforce output as geopandas.GeoDataFrame, otherwise type of `profiles_exp` will be kept,
        defaults to False
    :key margin: bottom-of-profile dummy value, defaults to 1e-3
    :key min_valid_area: minimum area (mainly relevant for bottom-of-profile area), default to None

    :type profiles_fixed: pandas.DataFrame | geopandas.GeoDataFrame
    :type profiles_exp: pandas.DataFrame | geopandas.GeoDataFrame
    :type basins: geopandas.GeoDataFrame
    :type bgt: geopandas.GeoDataFrame

    :return: expanded basin profiles ('bergend')
    :rtype: pandas.DataFrame | geopandas.GeoDataFrame
    """
    # optional arguments
    as_geo_dataframe: bool = kwargs.get("as_geo_dataframe", False)
    margin: float = kwargs.get("margin", 1e-3)
    min_valid_area: float | None = kwargs.get("min_valid_area")

    # water surface area per basin at the top of its profiles, based on hydro-objects
    top_storing = profiles_exp.groupby("node_id")["area"].max()
    top_flowing = profiles_fixed.groupby("node_id")["area"].max().reindex(top_storing.index, fill_value=0)
    assert (top_storing > 0).all(), "The storing profiles must have an area at the top"

    # water surface area per basin based on BGT-data
    bgt_basin = gpd.overlay(bgt[["geometry"]], basins[["node_id", "geometry"]], how="intersection", keep_geom_type=True)
    bgt_basin = bgt_basin.dissolve(by="node_id", method="unary")
    bgt_area = bgt_basin.area.reindex(top_storing.index, fill_value=0)

    # set invalid areas to zero (too small/dummy values)
    profiles_exp = profiles_exp.copy()
    if min_valid_area is not None:
        profiles_exp.loc[profiles_exp["area"] < min_valid_area, "area"] = 0

    # area multiplication factor: the storing profile gets the BGT water that the flowing profile does not have
    factor = ((bgt_area - top_flowing) / top_storing).clip(lower=1)
    profiles_exp["area"] *= profiles_exp["node_id"].map(factor).to_numpy(dtype=float)
    profiles_exp["area"] = np.maximum(profiles_exp["area"], margin)
    profiles_exp = profiles_exp.dropna(subset="area")

    # return modified table (optionally as GeoDataFrame)
    if as_geo_dataframe:
        return gpd.GeoDataFrame(profiles_exp)
    return profiles_exp
