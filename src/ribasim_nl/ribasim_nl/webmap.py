"""Export a Ribasim model to web-friendly files for the documentation model viewer."""

import hashlib
import json
import re
import shutil
import sqlite3
import tomllib
import warnings
from collections.abc import Sequence
from contextlib import closing
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyogrio
import shapely
import xarray as xr

from ribasim_nl.assign_lhm_fractions import DERIVED_LHM_FRACTIONS, sort_lhm_fractions
from ribasim_nl.case_conversions import pascal_to_snake_case, snake_to_pascal_case
from ribasim_nl.goodness_of_fit import MIN_COMPARED_DAYS, compare, observed_and_simulated

WEB_CRS = "EPSG:4326"
# Simplification tolerances in model CRS units (m)
LINK_TOLERANCE = 2.0
WATERBOARD_TOLERANCE = 25.0
# Basin / area simplification in vector tile units (4096 per tile), at the lowest and highest zoom level;
# zoomed out the full detail is invisible and slow to draw
BASIN_AREA_SIMPLIFICATION = 4.0
BASIN_AREA_SIMPLIFICATION_MAX_ZOOM = 0.5
ROW_GROUP_SIZE = 4096
NETCDF_NODES_PER_ROW_GROUP = 16
TIME_STEPS_PER_ROW_GROUP = 8
# Result variables that can color the map, with their color scale
MAP_VARIABLES = {"basin": {"level": "linear", "storage": "log"}, "flow": {"flow_rate": "log"}}
LOG_SCALE_DYNAMIC_RANGE = 1e-4
# The tracers of the Ribasim core: the age of the water in seconds, the fraction of all water, and the fractions of
# the water by the type of its source, in the order of the stacked charts of the viewer from the bottom, like the
# plots of the QGIS plugin
RESIDENCE_TIME = "ResidenceTime"
CONTINUITY = "Continuity"
SOURCE_TRACERS = ("Initial", "Drainage", "SurfaceRunoff", "FlowBoundary", "LevelBoundary", "Precipitation")
# The tables of the model input with concentrations, which mark the fractions of the LHM
BOUNDARY_CONCENTRATION_TABLES = ("FlowBoundary / concentration", "LevelBoundary / concentration")
CONCENTRATION_TABLES = ("Basin / concentration", *BOUNDARY_CONCENTRATION_TABLES)
# The sets of tracers that label all water by its source, see `tracer_sets`
LHM_SET = "LHM fractions"
SOURCE_SET = "Source types"
# How much the tracers of a set may add up to more than Continuity, which float32 rounding can do
SET_SUM_TOLERANCE = 1e-3
# The groups of the substances in the list to choose from
NUTRIENTS = "Nutrients"
TRACERS = "Tracers"
SECONDS_PER_DAY = 86400.0
SKIP_TABLES = {"layer_styles", "ribasim_metadata"}
# The local times at which Ribasim logs the start and successful end of a simulation, in `ribasim.log`
RUN_LOG_TIMES = {
    "start": re.compile(r"Starting a Ribasim simulation at (\S+?)\.?$", re.MULTILINE),
    "end": re.compile(r"The model finished successfully at (\S+?)\.?$", re.MULTILINE),
}
# Written next to the TOML by the run script, with the commit of the code that built and ran the model
RUN_INFO = "runinfo.json"


def file_hash(path: Path) -> str:
    """Return a short content hash of a file, used for cache busting."""
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()[:16]


def table_slug(name: str) -> str:
    """Convert a Ribasim table name like "Basin / profile" to "basin_profile"."""
    node_type, _, table = name.partition(" / ")
    assert table, f"Expected '<NodeType> / <table>', got {name!r}"
    return f"{pascal_to_snake_case(node_type)}_{table}"


def downcast_int64(table: pa.Table) -> pa.Table:
    """Cast int64 columns that fit to int32, since JavaScript readers return int64 as BigInt."""
    info = np.iinfo(np.int32)
    for i, field in enumerate(table.schema):
        if field.type == pa.int64():
            column = table.column(i)
            values = column.drop_null().to_numpy()
            if len(values) == 0 or (info.min <= values.min() and values.max() <= info.max):
                table = table.set_column(i, field.name, column.cast(pa.int32()))
    return table


def float32_column_paths(schema: pa.Schema) -> dict[str, str]:
    """The Parquet column path of each float32 column by name, also of float32 lists like the link `coords`."""
    paths = {}
    for field in schema:
        if pa.types.is_float32(field.type):
            paths[field.name] = field.name
        elif pa.types.is_list(field.type) and pa.types.is_float32(field.type.value_type):
            paths[field.name] = f"{field.name}.list.element"
    return paths


def write_table(table: pa.Table, path: Path, row_group_size: int = ROW_GROUP_SIZE) -> None:
    """
    Write zstd compressed Parquet with column statistics for row group lookup.

    The float32 coordinates are stored with byte stream split, which compresses the link coordinates about 40%
    better than the plain encoding. The float64 input tables repeat many values, which suit dictionary encoding.
    """
    floats = float32_column_paths(table.schema)
    pq.write_table(
        table,
        path,
        compression="zstd",
        row_group_size=row_group_size,
        write_statistics=True,
        use_dictionary=[name for name in table.column_names if name not in floats],
        column_encoding=dict.fromkeys(floats.values(), "BYTE_STREAM_SPLIT"),
    )


def write_parquet(df: pd.DataFrame, path: Path, row_group_size: int = ROW_GROUP_SIZE) -> None:
    """Write a DataFrame to Parquet, see `write_table`."""
    write_table(downcast_int64(pa.Table.from_pandas(df, preserve_index=False)), path, row_group_size)


def lonlat_columns(gdf: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Add float32 `x` (longitude) and `y` (latitude) columns from point geometries."""
    assert (gdf.geom_type == "Point").all(), "Expected only Point geometries"
    web = gdf.to_crs(WEB_CRS)
    gdf = gdf.copy()
    gdf["x"] = web.geometry.x.astype("float32")
    gdf["y"] = web.geometry.y.astype("float32")
    return gdf


def flat_coords(geometry: gpd.GeoSeries) -> list[np.ndarray]:
    """Return per-LineString interleaved float32 lon/lat coordinate arrays."""
    assert (geometry.geom_type == "LineString").all(), "Expected only LineString geometries"
    return [np.asarray(shapely.get_coordinates(g), dtype="float32").ravel() for g in geometry.to_crs(WEB_CRS).values]


def read_features(database: Path, layer: str, id_column: str) -> gpd.GeoDataFrame:
    """Read a layer whose id column is the GeoPackage FID, so GDAL does not return it as a column."""
    gdf = gpd.read_file(database, layer=layer, fid_as_index=True, use_arrow=True)
    return gdf.rename_axis(id_column).reset_index()


def export_nodes(database: Path, path: Path) -> gpd.GeoDataFrame:
    """Export the Node table with all attributes and lon/lat columns, sorted by node_id."""
    nodes = read_features(database, "Node", "node_id")
    assert nodes.node_id.is_unique, "Node table has duplicate node_id"
    nodes = lonlat_columns(nodes).sort_values("node_id")
    write_parquet(pd.DataFrame(nodes.drop(columns="geometry")), path)
    return nodes


def export_links(database: Path, path: Path) -> None:
    """Export the Link table with simplified geometry as interleaved lon/lat `coords`, sorted by link_id."""
    links = read_features(database, "Link", "link_id")
    assert links.link_id.is_unique, "Link table has duplicate link_id"
    links = links.sort_values("link_id")
    links["geometry"] = links.geometry.simplify(LINK_TOLERANCE)
    df = pd.DataFrame(links.drop(columns="geometry"))
    table = downcast_int64(pa.Table.from_pandas(df, preserve_index=False)).append_column(
        "coords", pa.array(flat_coords(links.geometry), type=pa.list_(pa.float32()))
    )
    write_table(table, path)


def export_basin_area(database: Path, nodes: pd.DataFrame, path: Path) -> None:
    """Export Basin / area polygons as vector tiles; attributes are looked up by node_id.

    The areas of the storing ('bergend') Basins overlap those of the flowing Basins they belong to. The tiles keep this
    order and the viewer draws and picks the last feature on top, so the storing Basins come first, to show and select
    the flowing Basins by default.
    """
    area = gpd.read_file(database, layer="Basin / area", columns=["node_id"], use_arrow=True)
    assert area.node_id.notna().all(), "Basin / area has missing node_id"
    if "meta_categorie" in nodes.columns:
        storing = nodes.loc[nodes["meta_categorie"] == "bergend", "node_id"]
        area = area.sort_values("node_id", key=lambda node_id: ~node_id.isin(storing), kind="stable")
    pyogrio.write_dataframe(
        area[["node_id", "geometry"]],
        path,
        driver="PMTiles",
        layer="basin_area",
        dataset_options={
            "MINZOOM": "6",
            "MAXZOOM": "13",
            "MAX_SIZE": "2000000",
            "MAX_FEATURES": "500000",
            "SIMPLIFICATION": str(BASIN_AREA_SIMPLIFICATION),
            "SIMPLIFICATION_MAX_ZOOM": str(BASIN_AREA_SIMPLIFICATION_MAX_ZOOM),
        },
    )


def export_waterboards(source: Path, path: Path) -> None:
    """Export simplified water board boundaries as GeoJSON."""
    boards = gpd.read_file(source, columns=["naam", "code"])
    assert len(boards) > 0, f"No water boards in {source}"
    boards["naam"] = boards["naam"].str.strip()
    boards["geometry"] = boards.geometry.simplify(WATERBOARD_TOLERANCE)
    boards.to_crs(WEB_CRS).to_file(path, driver="GeoJSON", layer_options={"COORDINATE_PRECISION": "5"})


def attribute_tables(database: Path) -> list[str]:
    """List the non-spatial Ribasim tables in a GeoPackage."""
    with closing(sqlite3.connect(database)) as con:
        rows = con.execute("SELECT table_name FROM gpkg_contents WHERE data_type = 'attributes'").fetchall()
    return sorted(name for (name,) in rows if name not in SKIP_TABLES)


def netcdf_tables(config: dict, input_dir: Path) -> dict[str, Path]:
    """Map table names like "Basin / time" to the NetCDF files referenced in the TOML."""
    tables = {}
    for section, values in config.items():
        if not isinstance(values, dict):
            continue
        for key, value in values.items():
            if isinstance(value, str) and value.endswith(".nc"):
                tables[f"{snake_to_pascal_case(section)} / {key}"] = input_dir / value
    return tables


def export_gpkg_table(database: Path, name: str, path: Path) -> int:
    """Export a GeoPackage attribute table sorted by node_id, return the number of rows."""
    with warnings.catch_warnings():
        # GDAL reads Ribasim's TIMESTAMP columns as strings, parsed below
        warnings.filterwarnings("ignore", message="Field format 'TIMESTAMP' not supported")
        df = pyogrio.read_dataframe(database, layer=name, read_geometry=False, use_arrow=True)
    assert "node_id" in df.columns, f"Table {name!r} has no node_id column"
    if "time" in df.columns:
        df["time"] = pd.to_datetime(df["time"]).astype("datetime64[ms]")
    df = df.sort_values("node_id", kind="stable")
    write_parquet(df, path)
    return len(df)


def read_netcdf(source: Path, id_dim: str) -> tuple[np.ndarray, np.ndarray, dict[str, np.ndarray]]:
    """Read the (time, id) variables of a Ribasim NetCDF file as float32 (id, time) arrays sorted by id."""
    with xr.open_dataset(source) as ds:
        assert {"time", id_dim} <= set(ds.dims), f"Expected time and {id_dim} dimensions in {source}"
        raw_ids = ds[id_dim].to_numpy()
        assert np.all(raw_ids == np.round(raw_ids)), f"Non-integer {id_dim} in {source}"
        ids = raw_ids.astype("int32")
        times = ds["time"].to_numpy().astype("datetime64[ms]")
        variables = [str(v) for v in ds.data_vars if set(ds[v].dims) == {"time", id_dim}]
        assert variables, f"No (time, {id_dim}) variables in {source}"
        order = np.argsort(ids, kind="stable")
        data = {v: ds[v].transpose(id_dim, "time").to_numpy().astype("float32")[order] for v in variables}
    assert len(np.unique(ids)) == len(ids), f"Duplicate {id_dim} in {source}"
    return ids[order], times, data


def float_encoding(*dictionary_columns: str, data: dict[str, np.ndarray]) -> dict:
    """Parquet writer options that store float columns with byte stream split, which compresses well."""
    return {
        "compression": "zstd",
        "use_dictionary": list(dictionary_columns),
        "column_encoding": dict.fromkeys(data, "BYTE_STREAM_SPLIT"),
    }


def write_by_id(ids: np.ndarray, times: np.ndarray, data: dict[str, np.ndarray], id_dim: str, path: Path) -> int:
    """Write long-format Parquet sorted by id, one row group per block of ids, for per-feature time series.

    The viewer finds the row group of an id by the statistics of the id column. Those of the other columns are left
    out, since they would be read with the file metadata of each feature, and grow with the number of columns.
    """
    schema = pa.schema([(id_dim, pa.int32()), ("time", pa.timestamp("ms"))] + [(v, pa.float32()) for v in data])
    ntime = len(times)
    with pq.ParquetWriter(
        path, schema, write_statistics=[id_dim], **float_encoding(id_dim, "time", data=data)
    ) as writer:
        for start in range(0, len(ids), NETCDF_NODES_PER_ROW_GROUP):
            block = slice(start, start + NETCDF_NODES_PER_ROW_GROUP)
            nblock = len(ids[block])
            columns = {id_dim: np.repeat(ids[block], ntime), "time": np.tile(times, nblock)} | {
                v: values[block].ravel() for v, values in data.items()
            }
            writer.write_table(pa.table(columns, schema=schema), row_group_size=nblock * ntime)
    return len(ids) * ntime


def write_by_time(ids: np.ndarray, data: dict[str, np.ndarray], id_dim: str, path: Path) -> None:
    """Write Parquet ordered by time then id, one row group per block of time steps, for map animation."""
    schema = pa.schema([(id_dim, pa.int32())] + [(v, pa.float32()) for v in data])
    ntime = next(iter(data.values())).shape[1]
    with pq.ParquetWriter(path, schema, **float_encoding(id_dim, data=data)) as writer:
        for start in range(0, ntime, TIME_STEPS_PER_ROW_GROUP):
            steps = slice(start, start + TIME_STEPS_PER_ROW_GROUP)
            nsteps = len(range(ntime)[steps])
            columns = {id_dim: np.tile(ids, nsteps)} | {v: values[:, steps].T.ravel() for v, values in data.items()}
            writer.write_table(pa.table(columns, schema=schema), row_group_size=nsteps * len(ids))


def color_domain(values: np.ndarray, scale: str) -> list[float]:
    """Robust color scale domain: 2nd to 98th percentile, of magnitudes for log and diverging scales."""
    values = values[np.isfinite(values)]
    if scale == "linear":
        low, high = np.percentile(values, [2, 98])
        return [float(low), float(high)]
    magnitude = np.abs(values)
    if scale == "diverging":
        high = float(np.percentile(magnitude, 98))
        return [-high, high]
    assert scale == "log", f"Unknown scale {scale!r}"
    low, high = np.percentile(magnitude[magnitude > 0], [2, 98])
    # Solver noise around zero would otherwise stretch the scale over many orders of magnitude
    return [float(max(low, high * LOG_SCALE_DYNAMIC_RANGE)), float(high)]


def export_netcdf_table(source: Path, path: Path) -> int:
    """Export a (time, node_id) NetCDF input table to long-format float32 Parquet sorted by node_id."""
    ids, times, data = read_netcdf(source, "node_id")
    return write_by_id(ids, times, data, "node_id", path)


def lhm_fractions(database: Path) -> set[str]:
    """The substances that the model input marks as fractions of the LHM, see `ribasim_nl.assign_lhm_fractions`."""
    fractions = set()
    with closing(sqlite3.connect(database)) as con:
        for table in CONCENTRATION_TABLES:
            columns = {row[1] for row in con.execute(f'PRAGMA table_info("{table}")')}
            if "meta_lhm_fraction" in columns:
                # The table is one of CONCENTRATION_TABLES
                query = f'SELECT DISTINCT substance FROM "{table}" WHERE meta_lhm_fraction'  # noqa: S608
                rows = con.execute(query).fetchall()
                fractions.update(str(substance) for (substance,) in rows)
    return fractions


def lhm_boundary_labels(database: Path) -> dict[int, str]:
    """The LHM fraction that labels the water of each FlowBoundary and LevelBoundary node, see `lhm_fractions`.

    Each boundary has at most one, with a concentration of 1, so it labels all its water.
    """
    labels: dict[int, str] = {}
    with closing(sqlite3.connect(database)) as con:
        for table in BOUNDARY_CONCENTRATION_TABLES:
            columns = {row[1] for row in con.execute(f'PRAGMA table_info("{table}")')}
            if "meta_lhm_fraction" not in columns:
                continue
            # The table is one of BOUNDARY_CONCENTRATION_TABLES
            query = f'SELECT node_id, substance, concentration FROM "{table}" WHERE meta_lhm_fraction'  # noqa: S608
            for node_id, substance, concentration in con.execute(query).fetchall():
                assert concentration == 1, f"LHM fraction {substance} of node {node_id} in {table} is {concentration}"
                assert labels.get(node_id, substance) == substance, f"Node {node_id} has two LHM fractions"
                labels[int(node_id)] = str(substance)
    return labels


def tracer_sets(database: Path, nodes: pd.DataFrame) -> list[dict]:
    """The sets of tracers that each label the water by its source, which the viewer charts as stacked fractions.

    Within a set, all water has one label at most, so its tracers add up to `Continuity`, except for the water without
    a label, see https://github.com/Deltares/Ribasim/issues/3438#issuecomment-6834960461. The LHM fractions come
    first, as the default, with the `Initial` water, ordered like the figures of `ribasim_nl.analyse_results`; then
    the default tracers of the core, which label the water by the type of its source.

    Each set lists its tracers in the order of the stacked charts from the bottom, and the label of the water of the
    FlowBoundary and LevelBoundary nodes, since that water flows over links without passing a Basin. A set can have
    `derived` tracers, which are a tracer of the results minus others, see `derived_tracers`: the LHM fractions that
    the model input lacks, but that follow from the default tracers of the core, see `DERIVED_LHM_FRACTIONS`.
    """
    sets = []
    if fractions := lhm_fractions(database):
        boundaries = lhm_boundary_labels(database)
        derived = {
            name: {"tracer": tracer, "minus": list(minus)}
            for name, (tracer, minus) in DERIVED_LHM_FRACTIONS.items()
            if name not in fractions and set(minus) <= fractions
        }
        lhm_set = {
            "name": LHM_SET,
            "tracers": sort_lhm_fractions(["Initial", *sorted(fractions), *derived]),
            "boundaries": {str(node_id): boundaries[node_id] for node_id in sorted(boundaries)},
        }
        sets.append(lhm_set | ({"derived": derived} if derived else {}))
    boundary_nodes = nodes[nodes["node_type"].isin(["FlowBoundary", "LevelBoundary"])].sort_values("node_id")
    sets.append(
        {
            "name": SOURCE_SET,
            "tracers": list(SOURCE_TRACERS),
            "boundaries": dict(zip(boundary_nodes["node_id"].astype(str), boundary_nodes["node_type"], strict=True)),
        }
    )
    return sets


def derived_tracers(sets: Sequence[dict], data: dict[str, np.ndarray]) -> tuple[list[dict], dict[str, np.ndarray]]:
    """The values of the derived tracers of the tracer `sets` from the concentrations `data`, see `tracer_sets`.

    A derived tracer is a tracer minus the others that label part of its water, so it may not be negative. Returns the
    sets without the derived tracers that `data` lacks the tracers for, and the values of the derived tracers that
    `data` does not have yet. A derived tracer that is in `data` is no longer derived.
    """
    values: dict[str, np.ndarray] = {}
    kept = []
    for tracer_set in sets:
        derived = {}
        missing = set()
        for name, definition in tracer_set.get("derived", {}).items():
            tracer, minus = definition["tracer"], definition["minus"]
            if name in data:
                continue
            if not {tracer, *minus} <= set(data):
                missing.add(name)
                continue
            difference = data[tracer] - sum(data[other] for other in minus)
            lowest = float(np.nanmin(difference, initial=0.0))
            assert lowest > -SET_SUM_TOLERANCE, f"{name}: {', '.join(minus)} exceed {tracer} by {-lowest}"
            # Without the rounding errors below zero
            values[name] = np.maximum(difference, 0.0)
            derived[name] = definition
        tracer_set = {key: value for key, value in tracer_set.items() if key != "derived"}
        tracer_set["tracers"] = [tracer for tracer in tracer_set["tracers"] if tracer not in missing]
        kept.append(tracer_set | ({"derived": derived} if derived else {}))
    return kept, values


def checked_sets(sets: Sequence[dict], data: dict[str, np.ndarray]) -> list[dict]:
    """The tracer sets whose tracers are all in the concentrations `data`, checked to label no water twice."""
    if CONTINUITY not in data:
        return []
    kept = []
    for tracer_set in sets:
        tracers = tracer_set["tracers"]
        assert len(set(tracers)) == len(tracers), f"Duplicate tracers in {tracer_set['name']}"
        if not set(tracers) <= set(data):
            continue
        excess = np.nanmax(sum(data[tracer] for tracer in tracers) - data[CONTINUITY], initial=0.0)
        assert excess < SET_SUM_TOLERANCE, f"The tracers of {tracer_set['name']} exceed {CONTINUITY} by {excess}"
        kept.append(tracer_set)
    return kept


def concentration_variable(substance: str, values: np.ndarray, units: str, fraction: bool) -> dict:
    """The color scale of a substance, linear from zero, and its group: the tracers or the nutrients.

    The tracers are the fractions of the water and its residence time, which the core computes, and the nutrients
    the other substances, which Delwaq adds, see `ribasim_nl.delwaq`.
    A fraction goes up to its highest value, about 1 like the others, since a fraction that reaches few Basins would
    be saturated by a percentile. Other values go up to their 98th percentile: the few stagnant Basins would make all
    others look the same in the residence time, and so would the few nearly empty Basins in a nutrient.
    """
    values = values[np.isfinite(values)]
    residence_time = substance == RESIDENCE_TIME
    high = 0.0
    if len(values) > 0:
        high = float(values.max() if fraction else np.percentile(values, 98))
    tracer = residence_time or fraction
    return {
        "label": substance,
        "units": "d" if residence_time else "-" if tracer else units,
        "scale": "linear",
        # Without values above zero the scale would be empty
        "domain": [0.0, high if high > 0 else 1.0],
        "group": TRACERS if tracer else NUTRIENTS,
    }


def export_concentration(
    source: Path, ids: np.ndarray, times: np.ndarray, by_id: Path, by_time: Path, sets: Sequence[dict] = ()
) -> dict:
    """Export the Basin concentrations per Basin for charts and per time step for the map, with a column per substance.

    The tracers of the tracer `sets` are fractions of the water, like `Continuity`; their derived tracers are added to
    the substances, and the sets whose tracers are all in the results are kept, see `tracer_sets`.
    The viewer reads only the column of the chosen substance, so a long list of substances does not slow it down.
    The Basins and time steps must be those of the Basin results, so the viewer can reuse their order on the map.
    """
    with xr.open_dataset(source) as ds:
        concentration = ds["concentration"]
        assert set(concentration.dims) == {"time", "substance", "node_id"}, f"Unexpected dimensions in {source}"
        file_ids = ds["node_id"].to_numpy().astype("int32")
        order = np.argsort(file_ids, kind="stable")
        assert np.array_equal(file_ids[order], ids), f"The Basins of {source} differ from the Basin results"
        file_times = ds["time"].to_numpy().astype("datetime64[ms]")
        assert np.array_equal(file_times, times), f"The time steps of {source} differ from the Basin results"
        substances = [str(substance) for substance in ds["substance"].to_numpy()]
        assert len(set(substances)) == len(substances), f"Duplicate substances in {source}"
        assert "node_id" not in substances, f"A substance in {source} is named node_id"
        units = concentration.attrs.get("units", "")
        data = {}
        for substance in substances:
            values = concentration.sel(substance=substance).transpose("node_id", "time").to_numpy()
            values = values[order].astype("float32")
            data[substance] = values / SECONDS_PER_DAY if substance == RESIDENCE_TIME else values
    sets, derived = derived_tracers(sets, data)
    data |= derived
    substances += list(derived)
    write_by_id(ids, times, data, "node_id", by_id)
    write_by_time(ids, data, "node_id", by_time)
    fractions = {CONTINUITY}.union(*(tracer_set["tracers"] for tracer_set in sets))
    variables = {
        substance: concentration_variable(substance, data[substance], units, substance in fractions)
        for substance in substances
    }
    # The nutrients first, then the tracers, each sorted, which makes them easy to find
    order_of_choice = sorted(substances, key=lambda s: (variables[s]["group"] == TRACERS, s))
    return {
        "id": "node_id",
        "count": len(ids),
        "variables": {substance: variables[substance] for substance in order_of_choice},
        "sets": checked_sets(sets, data),
        "by_id": by_id,
        "by_time": by_time,
    }


def export_results(results_dir: Path, output_dir: Path, sets: Sequence[dict] = ()) -> dict:
    """Export Basin and flow results and Basin concentrations, both per feature for charts and per time step for the map.

    The `sets` are the tracer sets of the model, see `tracer_sets`.
    """
    results: dict = {"steps_per_row_group": TIME_STEPS_PER_ROW_GROUP}
    (output_dir / "results").mkdir()
    for name, id_dim in [("basin", "node_id"), ("flow", "link_id")]:
        source = results_dir / f"{name}.nc"
        ids, times, data = read_netcdf(source, id_dim)
        with xr.open_dataset(source) as ds:
            attrs = {v: ds[v].attrs for v in data}
        by_id = output_dir / "results" / f"{name}_by_id.parquet"
        by_time = output_dir / "results" / f"{name}_by_time.parquet"
        write_by_id(ids, times, data, id_dim, by_id)
        map_variables = MAP_VARIABLES[name]
        write_by_time(ids, {v: data[v] for v in map_variables}, id_dim, by_time)

        variables = {}
        for variable, scale in map_variables.items():
            values = data[variable]
            variables[variable] = {
                "label": attrs[variable].get("long_name", variable),
                "units": attrs[variable].get("units", ""),
                "scale": scale,
                "domain": color_domain(values, scale),
            }
            if variable == "level":
                variables["level_change"] = {
                    "label": "water level change since start",
                    "units": attrs[variable].get("units", ""),
                    "scale": "diverging",
                    "domain": color_domain(values - values[:, :1], "diverging"),
                    "source": "level",
                }
        if "times" in results:
            assert results["times"] == [str(t) for t in times], f"Time steps of {source} differ"
        results["times"] = [str(t) for t in times]
        results[name] = {"id": id_dim, "count": len(ids), "variables": variables, "by_id": by_id, "by_time": by_time}
        if name == "basin" and (results_dir / "concentration.nc").is_file():
            results["concentration"] = export_concentration(
                results_dir / "concentration.nc",
                ids,
                times,
                output_dir / "results" / "concentration_by_id.parquet",
                output_dir / "results" / "concentration_by_time.parquet",
                sets,
            )
    control = results_dir / "control.nc"
    if control.is_file():
        results["control"] = export_control(control, output_dir / "results" / "control.parquet")
    return results


def observed_variable_attrs(results_dir: Path, variable: str) -> dict:
    """The attributes of the simulated values of an observed variable: the flow rate of links, or a Basin variable."""
    with xr.open_dataset(results_dir / ("flow.nc" if variable == "flow_rate" else "basin.nc")) as ds:
        return dict(ds[variable].attrs)


def export_observations(database: Path, results_dir: Path, times: pd.DatetimeIndex, output_dir: Path) -> dict | None:
    """Export how well the results fit the measurements of the Observation nodes, see `ribasim_nl.goodness_of_fit`.

    The fit of each observed variable over the whole run is written as a table, and the difference simulated -
    observed at each of the `times` for the map, which is NaN where either value is missing. The flow links whose
    total flow is the simulated flow rate of each Observation node are written for its chart in the panel. Returns
    None if no Observation node is compared.
    """
    series = observed_and_simulated(database, results_dir)
    if not series:
        return None
    metrics = pd.DataFrame(
        [
            {"node_id": s.node_id, "name": s.name, "variable": s.variable} | compare(s.observed, s.simulated)
            for s in series
        ]
    )
    metrics["days"] = metrics["days"].astype("int32")
    metrics_path = output_dir / "results" / "observation_metrics.parquet"
    write_parquet(metrics, metrics_path)
    links = pd.DataFrame(
        [(s.node_id, link_id) for s in series for link_id in s.link_ids], columns=["node_id", "link_id"], dtype="int32"
    ).sort_values(["node_id", "link_id"], kind="stable")
    links_path = output_dir / "results" / "observation_links.parquet"
    write_parquet(links, links_path)

    ids = np.unique([s.node_id for s in series]).astype("int32")
    rows = {node_id: row for row, node_id in enumerate(ids)}
    variables = sorted({s.variable for s in series})
    differences = {variable: np.full((len(ids), len(times)), np.nan, dtype="float32") for variable in variables}
    for s in series:
        differences[s.variable][rows[s.node_id]] = (s.simulated - s.observed).reindex(times).to_numpy(dtype="float32")
    by_time = output_dir / "results" / "observation_by_time.parquet"
    write_by_time(ids, differences, "node_id", by_time)

    scales = {}
    for variable, values in differences.items():
        attrs = observed_variable_attrs(results_dir, variable)
        # Without differences the scale would be empty
        high = color_domain(values, "diverging")[1] if np.isfinite(values).any() else 0.0
        scales[variable] = {
            "label": attrs.get("long_name", variable),
            "units": attrs.get("units", ""),
            # The differences of large rivers and small ditches span orders of magnitude
            "scale": "symlog",
            "domain": [-high, high] if high > 0 else [-1.0, 1.0],
        }
    return {
        "id": "node_id",
        "count": len(ids),
        "min_days": MIN_COMPARED_DAYS,
        "variables": scales,
        "by_time": by_time,
        "metrics": metrics_path,
        "links": links_path,
    }


def export_control(source: Path, path: Path) -> Path:
    """Export the control state changes per DiscreteControl node, sorted by control_node_id and time."""
    with xr.open_dataset(source) as ds:
        df = pd.DataFrame(
            {
                "control_node_id": ds["control_node_id"].to_numpy().astype("int32"),
                "time": ds["time"].to_numpy().astype("datetime64[ms]"),
                "control_state": ds["control_state"].to_numpy().astype(str),
            }
        )
    df = df.sort_values(["control_node_id", "time"], kind="stable")
    write_parquet(df, path)
    return path


def read_config(toml_path: Path) -> tuple[dict, Path, Path]:
    """Read a Ribasim TOML, return the config, the input directory and the database path."""
    assert toml_path.is_file(), f"TOML not found: {toml_path}"
    with toml_path.open("rb") as f:
        config = tomllib.load(f)
    input_dir = model_input_dir(toml_path, config)
    database = input_dir / "database.gpkg"
    assert database.is_file(), f"Database not found: {database}"
    return config, input_dir, database


def model_input_dir(toml_path: Path, config: dict) -> Path:
    """The input directory of a model, with its `database.gpkg`."""
    return toml_path.parent / config.get("input_dir", ".")


def model_results_dir(toml_path: Path, config: dict) -> Path:
    """The results directory of a model, which may not exist."""
    return toml_path.parent / config.get("results_dir", "results")


def run_info(toml_path: Path, results_dir: Path) -> dict:
    """When the model was run, from `ribasim.log`, and from which commits, from `runinfo.json` next to the TOML.

    Only what is known is included, so the result may be empty.
    """
    info = {}
    log = results_dir / "ribasim.log"
    if log.is_file():
        text = log.read_text(encoding="utf-8", errors="replace")
        for key, pattern in RUN_LOG_TIMES.items():
            if match := pattern.search(text):
                info[key] = match.group(1)
    path = toml_path.parent / RUN_INFO
    if path.is_file():
        recorded = json.loads(path.read_text())
        assert isinstance(recorded.get("commit"), str), f"No commit in {path}"
        info |= {key: recorded[key] for key in ("commit", "dirty", "core") if key in recorded}
    return info


def export_webmap(toml_path: Path, waterboards_path: Path | None, output_dir: Path) -> dict:
    """Export a Ribasim model to a directory of web-friendly files plus a `manifest.json`.

    The water boards are left out if `waterboards_path` is None.
    The viewer fetches files as `<path>?v=<hash>` so they can be cached indefinitely.
    """
    config, input_dir, database = read_config(toml_path)
    assert waterboards_path is None or waterboards_path.is_file(), f"Water boards not found: {waterboards_path}"

    if output_dir.exists():
        shutil.rmtree(output_dir)
    (output_dir / "tables").mkdir(parents=True)

    def entry(path: Path) -> dict:
        return {
            "path": path.relative_to(output_dir).as_posix(),
            "hash": file_hash(path),
            "bytes": path.stat().st_size,
        }

    nodes = export_nodes(database, output_dir / "nodes.parquet")
    export_links(database, output_dir / "links.parquet")
    export_basin_area(database, nodes, output_dir / "basin_area.pmtiles")
    exported = [("nodes", "nodes.parquet"), ("links", "links.parquet"), ("basin_area", "basin_area.pmtiles")]
    if waterboards_path is not None:
        export_waterboards(waterboards_path, output_dir / "waterboards.geojson")
        exported.append(("waterboards", "waterboards.geojson"))
    files = {name: entry(output_dir / filename) for name, filename in exported}

    tables = []
    sources: list[tuple[str, Path | None]] = [(name, None) for name in attribute_tables(database)]
    sources += list(netcdf_tables(config, input_dir).items())
    for name, netcdf in sorted(sources):
        path = output_dir / "tables" / f"{table_slug(name)}.parquet"
        rows = export_gpkg_table(database, name, path) if netcdf is None else export_netcdf_table(netcdf, path)
        tables.append({"name": name, "node_type": name.partition(" / ")[0], "rows": rows} | entry(path))

    x, y = nodes["x"], nodes["y"]
    manifest = {
        "model": toml_path.stem,
        "ribasim_version": config.get("ribasim_version"),
        "starttime": str(config["starttime"]),
        "endtime": str(config["endtime"]),
        "bounds": [float(x.min()), float(y.min()), float(x.max()), float(y.max())],
        "node_types": nodes["node_type"].value_counts().sort_index().to_dict(),
        "files": files,
        "tables": tables,
    }
    results_dir = model_results_dir(toml_path, config)
    if results_dir.is_dir():
        results = export_results(results_dir, output_dir, tracer_sets(database, nodes))
        for name in ("basin", "flow", "concentration"):
            if name in results:
                results[name]["by_id"] = entry(results[name]["by_id"])
                results[name]["by_time"] = entry(results[name]["by_time"])
        times = pd.DatetimeIndex(results["times"])
        if observation := export_observations(database, results_dir, times, output_dir):
            for key in ("by_time", "metrics", "links"):
                observation[key] = entry(observation[key])
            results["observation"] = observation
        if "control" in results:
            results["control"] = entry(results["control"])
        manifest["results"] = results
        if run := run_info(toml_path, results_dir):
            manifest["run"] = run
    (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest
