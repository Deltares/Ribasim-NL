"""Compare runs of the coupled model with the LHM, at the locations of the validation of its surface water.

    pixi run compare-lhm [--base <commit>] [--head <commit>] [--output <csv>] [--districts <csv>] > comparison.md

In the LHM the surface water is computed by Mozart and the distribution model DM, which Ribasim replaces. The
validation of LHM 4.1 (HKV, Validatie LHM 4.1 oppervlaktewater, 2021) compares its discharge and water supply per
decade with measurements. `compare_lhm` repeats that test on the same measurements, for the LHM and for a model run,
so that it shows where the run is better than the LHM and where it is behind. The command writes it as Markdown, for
the run in the working tree or that of `--head`, and with `--base` also how that run differs from an earlier one.
Runs at a commit are read like `ribasim_nl.run_comparison` does.

The locations, their measurement series and their series of the LHM come from the koppeltabel of that validation.
The measurement series are those of the Observation nodes with the same name and direction, see
`ribasim_nl.observations`, with the simulated flow rate of `ribasim_nl.goodness_of_fit.observed_and_simulated`.

Away from these locations there are no measurements, but Mozart has a water balance of each of its districts, which
together cover the country. `compare_districts` sets the supply, the net discharge and the exchange with the
groundwater of the Basins in each district next to those of Mozart, to show where the run and the LHM differ.

The koppeltabel and the results of the LHM are not part of the pipeline: they are downloaded from the cloud storage
when missing. The results are those of `LHM_VERSION`, prepared by `scripts/lhm_surface_water_results.py`.
"""

import argparse
import sqlite3
from contextlib import closing
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import xarray as xr

from ribasim_nl.cloud import CloudStorage
from ribasim_nl.flow_paths import Routes
from ribasim_nl.goodness_of_fit import observed_and_simulated, read_table
from ribasim_nl.observations import RESULTAATVERGELIJKING
from ribasim_nl.run_comparison import BASIN_RESULTS, DATABASE, FLOW_RESULTS, TOP, authority, fetch, markdown_table
from ribasim_nl.settings import DATA_DIR
from ribasim_nl.webmap import read_features
from ribasim_nl.webmap_local import resolve_commit

LHM_VERSION = "4.3"
LHM_DIR = DATA_DIR / "Basisgegevens/LHM/4.3"
# The locations of the validation of LHM 4.1, with the file name of the series of the LHM of each
LHM_COUPLING = RESULTAATVERGELIJKING / "Koppeltabel_LHM4_1/Koppeltabel_met_toegevoegde_data_v28_04_2026.gpkg"
LHM_COUPLING_LAYER = "koppeling_lhm4_1_reeksen"
LHM_SERIES_DIR = RESULTAATVERGELIJKING / "LHM4_3_reeksen"
LHM_SERIES_SUFFIX = "_LHM_reeks.csv"
# The water balance of Mozart per district and decade, see `scripts/lhm_surface_water_results.py`
MOZART_DISTRICT_BALANCE = LHM_DIR / "mozart/results/district_balance.parquet"
# The districts of Mozart, with their number and name
LHM_DISTRICTS = LHM_DIR / "coupling/districten.shp"
DISTRICT_NUMBER = "DWRN"
DISTRICT_NAME = "DWNAAM_ID"
# The water bodies of the nodes of DM, which are not part of a district; the file has no coordinate reference system
DM_WATER_BODIES = LHM_DIR / "coupling/DMnetwerk_V8_201602.shp"
LHM_CRS = "EPSG:28992"
# The flows of a district [m3/s] that both a model run and Mozart have, that only the run has, and that only Mozart
# has. Mozart adds the rain on its urban area as urban runoff; the run gets that water from the RWZIs.
DISTRICT_FLOWS = ["supply", "net_discharge", "exchange", "evaporation", "precipitation"]
RUN_FLOWS = ["rwzi"]
MOZART_FLOWS = ["urban_runoff", "sprinkling", "flushing", "shortage"]
# The node types that connect Basins, and the function of those that supply water
CONNECTOR_TYPES = ["LinearResistance", "ManningResistance", "Outlet", "Pump", "TabulatedRatingCurve"]
SUPPLY_FUNCTION = "supply"
# The category of the FlowBoundaries of the RWZIs
RWZI_CATEGORY = "RWZI"
# Districts are listed if their supply or net discharge changed by this much [m3/s]
MIN_DISTRICT_CHANGE = 0.01

# The direction of a location that is water supply, which is tested over the summer half year
SUPPLY = "Aanvoer"
SUMMER_MONTHS = (4, 9)  # April through September
# Locations with a larger mean measured flow [m3/s] are tested as large
LARGE_FLOW = 5.0
# The largest deviation of the total flow [%] that passes the test, by (supply, large)
DEVIATION_LIMITS = {(False, True): 25.0, (False, False): 33.0, (True, True): 25.0, (True, False): 50.0}
# The scores of a year are limited to these, so that one year does not dominate the mean of a location
MIN_NSE = -1.0
MAX_DEVIATION = 500.0  # %
# A year is scored if it has at least this fraction of its 36 decades, or of the 18 of its summer
MIN_DECADE_FRACTION = 0.75


def decade_of(time: pd.DatetimeIndex) -> np.ndarray:
    """The first day of the decade of each time: the 1st, 11th or 21st of its month."""
    day = np.minimum((time.day - 1) // 10, 2) * 10 + 1
    return pd.to_datetime(pd.DataFrame({"year": time.year, "month": time.month, "day": day})).to_numpy()


def decade_means(series: pd.Series) -> pd.Series:
    """The mean of a series per decade, by its first day: the 1st, 11th and 21st of each month."""
    return series.groupby(decade_of(pd.DatetimeIndex(series.index))).mean()


def is_summer(time: pd.DatetimeIndex) -> np.ndarray:
    """Whether each time is in the summer half year, see `SUMMER_MONTHS`."""
    return np.asarray((time.month >= SUMMER_MONTHS[0]) & (time.month <= SUMMER_MONTHS[1]))


def validation_scores(observed: pd.Series, modelled: pd.Series, supply: bool) -> dict[str, float]:
    """Score modelled against observed flows per decade, as in the validation of LHM 4.1.

    The Nash-Sutcliffe efficiency and the deviation of the total flow [%] are computed per year and averaged over
    the years, with an efficiency of at least `MIN_NSE` and a deviation of at most `MAX_DEVIATION`. Supply is scored
    over the summer half year. Years with too few decades, see `MIN_DECADE_FRACTION`, with a constant observed flow or
    without a total observed flow are left out; without any year the scores are NaN.
    """
    both = pd.concat({"observed": observed, "modelled": modelled}, axis=1, join="inner").dropna()
    time = pd.DatetimeIndex(both.index)
    decades = 36
    if supply:
        first, last = SUMMER_MONTHS
        both = both[(time.month >= first) & (time.month <= last)]
        time = pd.DatetimeIndex(both.index)
        decades = 3 * (last - first + 1)
    nse, deviation = [], []
    for _, year in both.groupby(time.year):
        o, m = year["observed"], year["modelled"]
        if len(year) < MIN_DECADE_FRACTION * decades or o.std() == 0 or o.sum() == 0:
            continue
        nse.append(max(MIN_NSE, 1 - ((m - o) ** 2).sum() / ((o - o.mean()) ** 2).sum()))
        deviation.append(min(MAX_DEVIATION, abs(m.sum() - o.sum()) / abs(o.sum()) * 100))
    if not nse:
        return {"years": 0.0, "nse": np.nan, "deviation": np.nan}
    return {"years": float(len(nse)), "nse": float(np.mean(nse)), "deviation": float(np.mean(deviation))}


def read_lhm_series(path: Path) -> pd.Series:
    """Read a series of the LHM [m3/s] per decade, by the first day of the decade."""
    table = pd.read_csv(path, header=0, names=["time", "flow_rate"], parse_dates=["time"])
    series = pd.to_numeric(table.set_index("time")["flow_rate"], errors="coerce")
    assert series.index.is_unique, f"Duplicate decades in {path.name}"
    return series


def location_flow(flows: list[pd.Series], supply: list[bool]) -> pd.Series:
    """The flow of a location, on the days that all its series have a value.

    It is the sum of the series, but for a location with both supply and discharge series the net flow, discharge
    minus supply.
    """
    assert len(flows) == len(supply) > 0, "A location has one or more series"
    net = len(set(supply)) > 1
    signed = [-flow if net and is_supply else flow for flow, is_supply in zip(flows, supply, strict=True)]
    return pd.concat(signed, axis=1, sort=True).sum(axis=1, min_count=len(flows)).dropna()


def compare_lhm(
    database: Path,
    results_dir: Path,
    coupling_path: Path = LHM_COUPLING,
    series_dir: Path = LHM_SERIES_DIR,
) -> pd.DataFrame:
    """Score the LHM and a model run at the locations of the validation of the LHM, see `validation_scores`.

    The flow of a location with multiple measurement series is that of `location_flow`; a net flow is tested like
    discharge. Both models are scored on the decades with a measurement and a value of both. Some series of the LHM
    have the opposite sign of the measurement, mainly for supply; a series of the LHM with a mean of the opposite
    sign is negated, which favours the LHM where its flow is in the wrong direction. Locations of which a measurement
    series is not that of a linked Observation node are not scored, `missing` names these series. At a location
    without a series of the LHM only the model run is scored.

    :return: a table by location, with the mean flows [m3/s] over the scored months, and the scores of both models
    """
    coupling = gpd.read_file(coupling_path, layer=LHM_COUPLING_LAYER, ignore_geometry=True)
    with closing(sqlite3.connect(database)) as con:
        direction = read_table(con, "Node", "node_id, meta_aan_af").set_index("node_id")["meta_aan_af"].to_dict()
    series = {}
    for s in observed_and_simulated(database, results_dir):
        if s.variable == "flow_rate":
            key = (s.name, direction[s.node_id])
            assert key not in series, f"Multiple Observation nodes of {key}"
            series[key] = s

    rows = []
    for csv_name, group in coupling.groupby("LHM_4_1_csv"):
        members = list(zip(group["MeetreeksC"], group["Aan/Af"], strict=True))
        supply = all(direction_ == SUPPLY for _, direction_ in members)
        missing = [name for name, direction_ in members if (name, direction_) not in series]
        row: dict[str, object] = {
            "location": str(csv_name).removesuffix(LHM_SERIES_SUFFIX),
            "authority": group["Waterschap"].iloc[0],
            "supply": supply,
            "missing": "; ".join(missing),
        }
        rows.append(row)
        if missing:
            continue
        found = [series[member] for member in members]
        supplies = [direction_ == SUPPLY for _, direction_ in members]
        observed = location_flow([s.observed for s in found], supplies)
        simulated = location_flow([s.simulated for s in found], supplies)
        flows = {"observed": decade_means(observed), "simulated": decade_means(simulated)}
        lhm_path = series_dir / str(csv_name)
        has_lhm = lhm_path.exists()
        if has_lhm:
            flows["lhm"] = read_lhm_series(lhm_path)
        decade = pd.concat(flows, axis=1, join="inner").dropna()
        if supply:
            month = pd.DatetimeIndex(decade.index).month
            decade = decade[(month >= SUMMER_MONTHS[0]) & (month <= SUMMER_MONTHS[1])]
        if decade.empty:
            continue
        if not has_lhm:
            decade["lhm"] = np.nan
        elif decade["lhm"].mean() * decade["observed"].mean() < 0:
            decade["lhm"] = -decade["lhm"]
        scores_lhm = validation_scores(decade["observed"], decade["lhm"], supply)
        scores = validation_scores(decade["observed"], decade["simulated"], supply)
        row |= {
            "large": bool(abs(decade["observed"].mean()) > LARGE_FLOW),
            "years": scores["years"],
            "observed": decade["observed"].mean(),
            "lhm": decade["lhm"].mean(),
            "simulated": decade["simulated"].mean(),
            "nse_lhm": scores_lhm["nse"],
            "nse": scores["nse"],
            "deviation_lhm": scores_lhm["deviation"],
            "deviation": scores["deviation"],
        }
    columns = ["authority", "supply", "missing", "large", "years", "observed", "lhm", "simulated"]
    columns += ["nse_lhm", "nse", "deviation_lhm", "deviation"]
    return pd.DataFrame(rows, columns=["location", *columns]).set_index("location")


def summarize(comparison: pd.DataFrame, supply: bool) -> dict[str, float]:
    """Summarize `compare_lhm` for the supply or the discharge locations.

    The fractions of the scored locations that pass the three tests of the validation of LHM 4.1, an efficiency above
    0.2 and above 0.5 and a deviation within `DEVIATION_LIMITS`, for the model run and for the LHM, and the number of
    locations at which the model run has the better efficiency and the smaller deviation. The validation asks for
    0.8, 0.6 and 0.8 of the locations.
    """
    scored = comparison[comparison["supply"] == supply].dropna(subset=["nse", "nse_lhm"])
    limit = scored["large"].map(lambda large: DEVIATION_LIMITS[supply, bool(large)])
    summary = {"locations": float(len(scored))}
    for suffix in ("", "_lhm"):
        summary[f"nse_above_02{suffix}"] = float((scored[f"nse{suffix}"] > 0.2).mean())
        summary[f"nse_above_05{suffix}"] = float((scored[f"nse{suffix}"] > 0.5).mean())
        summary[f"deviation_within_limit{suffix}"] = float((scored[f"deviation{suffix}"] < limit).mean())
    summary["better_nse"] = float((scored["nse"] > scored["nse_lhm"]).sum())
    summary["better_deviation"] = float((scored["deviation"] < scored["deviation_lhm"]).sum())
    return summary


def basin_districts(basins: gpd.GeoDataFrame, districts: gpd.GeoDataFrame, water_bodies: gpd.GeoDataFrame) -> pd.Series:
    """The number of the district of each Basin that is in one, by node_id.

    A Basin is in the district that its node is in. Basins in a water body of DM are left out: the main waters are
    not part of the districts of Mozart, which exchange water with them.
    """
    in_water_body = gpd.sjoin(basins[["geometry"]], water_bodies[["geometry"]], predicate="within").index
    in_district = gpd.sjoin(basins[["geometry"]], districts[[DISTRICT_NUMBER, "geometry"]], predicate="within")
    number = in_district[DISTRICT_NUMBER].astype(int).sort_values(kind="stable")
    # the districts hardly overlap; a Basin in two is in that with the lower number
    number = number[~number.index.duplicated()]
    return number[~number.index.isin(in_water_body)].sort_index().rename("district")


def junction_basins(nodes: pd.DataFrame, flow: pd.DataFrame) -> dict[int, int | None]:
    """The Basin of the tree of Junctions of each Junction, or None if it has none, by node_id."""
    routes = Routes.from_tables(flow.reset_index(drop=True), nodes["node_type"])
    return {node_id: routes.tree_basin(node_id) for node_id in routes.plain}


def supply_links(
    nodes: pd.DataFrame, flow: pd.DataFrame, district: pd.Series, junction_basin: dict[int, int | None]
) -> pd.Series:
    """The district that each link into a supply node supplies from outside that district, by link_id.

    These are the links into the connector nodes with `SUPPLY_FUNCTION` between a Basin in the district and a node
    that is not in it, through Junctions, see `junction_basins`.
    """
    supplies = nodes["node_type"].isin(CONNECTOR_TYPES) & (nodes["meta_function"] == SUPPLY_FUNCTION)
    supply_nodes = nodes.index[supplies]
    districts = []
    for near, far in (("to_node_id", "from_node_id"), ("from_node_id", "to_node_id")):
        links = flow[flow[near].isin(supply_nodes)]
        assert links[near].is_unique, "A connector node has one link in and one link out"
        end = links[far].map(lambda node_id: junction_basin.get(node_id) or node_id)
        districts.append(pd.Series(end.map(district).to_numpy(), index=links[near].to_numpy()))
    upstream, downstream = districts
    downstream = downstream.reindex(upstream.index)
    supplied = downstream.notna() & (upstream != downstream)
    into = flow.index[flow["to_node_id"].isin(supply_nodes)]
    return pd.Series(downstream[supplied].astype(int).to_numpy(), index=into[supplied.to_numpy()], name="district")


def rwzi_links(
    nodes: pd.DataFrame, flow: pd.DataFrame, district: pd.Series, junction_basin: dict[int, int | None]
) -> pd.Series:
    """The district that each link out of an RWZI flows into, by link_id.

    That is the district of the Basin at the end of the link, through Junctions, see `junction_basins`. Links into
    a Basin that is in no district are left out.
    """
    rwzis = nodes.index[(nodes["node_type"] == "FlowBoundary") & (nodes["meta_categorie"] == RWZI_CATEGORY)]
    links = flow[flow["from_node_id"].isin(rwzis)]
    end = links["to_node_id"].map(lambda node_id: junction_basin.get(node_id) or node_id)
    return end.map(district).dropna().astype(int).rename("district")


def district_flows(database: Path, results_dir: Path, district: pd.Series) -> pd.DataFrame:
    """The flows of a model run [m3/s] per decade and district, with the Basins of `basin_districts`.

    The supply is the flow that the `supply_links` bring into the district, and `rwzi` that of the `rwzi_links`.
    The net discharge is the flow out of the Basins of the district minus the flow into them, over all their links,
    with the RWZIs as a source within the district, like the urban runoff of Mozart. The exchange with the
    groundwater is the drainage and the surface runoff minus the infiltration.
    """
    nodes = pd.DataFrame(read_features(database, "Node", "node_id").set_index("node_id").drop(columns="geometry"))
    for column in ("meta_function", "meta_categorie"):
        assert column in nodes.columns, f"The nodes of {database} have no {column}"
    flows = {}
    with xr.open_dataset(results_dir / FLOW_RESULTS.name) as ds:
        nodes_of_links = {column: ds[column].to_numpy() for column in ("from_node_id", "to_node_id")}
        flow = pd.DataFrame(nodes_of_links, index=ds["link_id"].to_numpy().astype("int64"))
        junction_basin = junction_basins(nodes, flow)
        time = pd.DatetimeIndex(ds["time"].to_numpy())

        def total_flow(links: pd.Series) -> pd.DataFrame:
            position = flow.index.get_indexer(links.index)
            flow_rate = pd.DataFrame(ds["flow_rate"].isel(link_id=position).to_numpy(), index=time)
            return flow_rate.clip(lower=0).T.groupby(links.to_numpy()).sum().T

        flows["supply"] = total_flow(supply_links(nodes, flow, district, junction_basin))
        flows["rwzi"] = total_flow(rwzi_links(nodes, flow, district, junction_basin))
    with xr.open_dataset(results_dir / BASIN_RESULTS.name) as ds:
        position = pd.Index(ds["node_id"].to_numpy()).get_indexer(district.index)
        assert (position >= 0).all(), "The Basins of the districts have results"

        def total(variable: str) -> pd.DataFrame:
            values = pd.DataFrame(ds[variable].isel(node_id=position).to_numpy(), index=time)
            return values.T.groupby(district.to_numpy()).sum().T

        flows["net_discharge"] = total("outflow_rate") - total("inflow_rate")
        flows["exchange"] = total("drainage") + total("surface_runoff") - total("infiltration")
        for variable in ("evaporation", "precipitation"):
            flows[variable] = total(variable)
    decades = {name: table.groupby(decade_of(time)).mean().stack() for name, table in flows.items()}
    table = pd.DataFrame(decades).rename_axis(["time", "district"])
    # a district without supply nodes has no supply, and one without RWZIs no RWZI inflow
    table[["supply", "rwzi"]] = table[["supply", "rwzi"]].fillna(0.0)
    table["net_discharge"] += table["rwzi"]
    return table[[*DISTRICT_FLOWS, *RUN_FLOWS]]


def mozart_district_flows(balance: pd.DataFrame) -> pd.DataFrame:
    """The flows of Mozart [m3/s] per decade and district, from the sum of the water balance of its LSWs.

    They are the `DISTRICT_FLOWS` of `district_flows`, with the supply from and the discharge to the district water,
    and the `MOZART_FLOWS`: the urban runoff, which is the rain on the urban area, the water that is allocated to
    sprinkling from the surface water and to flushing, and the shortage, which is the demand for these two and for
    level management that is not met. The exchange with the groundwater leaves out the urban runoff, which is not
    part of the groundwater model.
    """
    exchange = balance[["to_dw", "from_dw", "todownstream", "upstream"]].sum(axis=1)
    shortage = (
        (balance["dem_wm_todw"] - balance["alloc_wm_dw"])
        + (balance["alloc_agric"] - balance["dem_agric"])
        + (balance["alloc_flush"] - balance["dem_flush"])
    )
    flows = {
        "supply": balance["from_dw"],
        "net_discharge": -exchange,
        "exchange": balance[["drainage_sh", "drainage_dp", "infiltr_sh", "infiltr_dp"]].sum(axis=1),
        "evaporation": -balance["evaporation"],
        "precipitation": balance["precip"],
        "urban_runoff": balance["urban_runoff"],
        "sprinkling": -balance["alloc_agric"],
        "flushing": -balance["alloc_flush"],
        "shortage": shortage,
    }
    return pd.DataFrame(flows)[[*DISTRICT_FLOWS, *MOZART_FLOWS]]


def compare_districts(
    database: Path,
    results_dir: Path,
    districts_path: Path = LHM_DISTRICTS,
    water_bodies_path: Path = DM_WATER_BODIES,
    balance_path: Path = MOZART_DISTRICT_BALANCE,
) -> pd.DataFrame:
    """Set the flows of a model run per district of Mozart next to those of Mozart, see `district_flows`.

    The flows are means [m3/s] over the summer half years of the decades that both have, and `discharge` is the net
    discharge over all these decades. The flows of Mozart have the suffix `_lhm`. A district without Basins has no
    flows of the run, and one that Mozart does not compute none of Mozart.

    :return: a table by district number, with its name, the authority of most of its Basins and their number
    """
    districts = gpd.read_file(districts_path)
    water_bodies = gpd.read_file(water_bodies_path).set_crs(LHM_CRS, allow_override=True)
    basins = read_features(database, "Node", "node_id").set_index("node_id")
    basins = basins[basins["node_type"] == "Basin"]
    crs = basins.crs
    assert crs is not None, f"The nodes of {database} have no coordinate reference system"
    district = basin_districts(basins, districts.to_crs(crs), water_bodies.to_crs(crs))

    run = district_flows(database, results_dir, district)
    lhm = mozart_district_flows(pd.read_parquet(balance_path))
    decades = run.index.unique("time").intersection(lhm.index.unique("time"))
    assert len(decades) > 0, "The run and Mozart have no decades in common"
    summer = decades[is_summer(pd.DatetimeIndex(decades))]

    def means(flows: pd.DataFrame, times: pd.Index) -> pd.DataFrame:
        return flows[flows.index.get_level_values("time").isin(times)].groupby("district").mean()

    names = districts.drop_duplicates(DISTRICT_NUMBER).set_index(DISTRICT_NUMBER)[DISTRICT_NAME]
    by_district = pd.Series(authority(district.index), index=district.to_numpy()).groupby(level=0)
    table = pd.DataFrame(
        {"authority": by_district.agg(lambda names: names.mode().iloc[0]), "basins": by_district.size()}
    )
    table = table.join(means(run, summer), how="outer").join(means(lhm, summer).add_suffix("_lhm"), how="outer")
    table["discharge"] = means(run, decades)["net_discharge"]
    table["discharge_lhm"] = means(lhm, decades)["net_discharge"]
    table.insert(0, "name", names.rename(int).reindex(table.index))
    return table.rename_axis("district")


def download_lhm_results() -> None:
    """Download the koppeltabel and the results of the LHM from the cloud storage, if they are missing."""
    paths = (LHM_COUPLING, LHM_SERIES_DIR, LHM_DISTRICTS, DM_WATER_BODIES, MOZART_DISTRICT_BALANCE)
    missing = [path for path in paths if not path.exists()]
    if missing:
        CloudStorage().synchronize(missing)


def compare_run(commit: str | None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """`compare_lhm` and `compare_districts` of the run of the coupled model at a commit, or the working tree if None."""
    database = fetch(DATABASE, commit)
    results_dir = fetch(FLOW_RESULTS, commit).parent
    assert fetch(BASIN_RESULTS, commit).parent == results_dir, "The results are in one directory"
    return compare_lhm(database, results_dir), compare_districts(database, results_dir)


def summary_table(comparisons: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """The summaries of the runs by label, see `summarize`, with the LHM as the last row of a direction."""
    rows = {}
    for supply, direction in ((False, "discharge"), (True, "supply")):
        summary = {}
        for label, comparison in comparisons.items():
            summary = summarize(comparison, supply)
            rows[direction, label] = {name: value for name, value in summary.items() if not name.endswith("_lhm")}
        # the LHM is scored on the locations of the last run
        rows[direction, f"LHM {LHM_VERSION}"] = {"locations": summary["locations"]} | {
            name.removesuffix("_lhm"): value for name, value in summary.items() if name.endswith("_lhm")
        }
    table = pd.DataFrame.from_dict(rows, orient="index")
    for column in ("locations", "better_nse", "better_deviation"):
        counts = [None if np.isnan(count) else int(count) for count in table[column]]
        table[column] = pd.Series(counts, index=table.index, dtype=object)
    table.index = pd.Index([f"{direction}, {label}" for direction, label in table.index], name="test")
    return table


def report(head: pd.DataFrame, base: pd.DataFrame | None, labels: tuple[str, str]) -> str:
    """Describe `compare_lhm` of a run as Markdown, and how it differs from that of a base run if there is one."""
    base_label, head_label = labels
    comparisons = {head_label: head} if base is None else {base_label: base, head_label: head}
    scored = head.dropna(subset=["nse"]).drop(columns=["missing", "years"])
    scored = scored.sort_values(["supply", "observed"], ascending=False, key=lambda s: s.abs(), kind="stable")
    unlinked = head.loc[head["missing"] != "", ["authority", "missing"]]
    lines = [
        f"## Comparison with LHM {LHM_VERSION}",
        "",
        "Fractions of the locations that pass the tests, and the number at which the run is better than the LHM.",
        "",
        markdown_table(summary_table(comparisons), digits=2),
    ]
    if base is not None:
        columns = ["simulated", "nse", "deviation"]
        both = base[columns].add_suffix("_base").join(head[["authority", "supply", "observed", "lhm", *columns]])
        both = both.dropna(subset=["nse", "nse_base"])
        both["change"] = both["simulated"] - both["simulated_base"]
        changed = both[(both["nse"] - both["nse_base"]).abs().ge(0.01) | both["change"].abs().ge(0.01)]
        changed = changed.sort_values("change", ascending=False, key=lambda s: s.abs(), kind="stable")
        order = ["authority", "supply", "observed", "lhm", "simulated_base", "simulated", "nse_base", "nse"]
        lines += [
            f"### Locations that changed from {base_label} to {head_label}",
            "",
            markdown_table(changed[[*order, "deviation_base", "deviation"]], digits=2),
        ]
    lines += [
        "### Locations",
        "",
        "Mean flows in m3/s over the scored months, the efficiency and the deviation of the total flow in %.",
        "",
        markdown_table(scored, digits=2),
        "### Locations without a linked Observation",
        "",
        markdown_table(unlinked),
    ]
    return "\n".join(lines)


def district_report(head: pd.DataFrame, base: pd.DataFrame | None, labels: tuple[str, str]) -> str:
    """Describe `compare_districts` of a run as Markdown, and how it differs from that of a base run if there is one."""
    base_label, head_label = labels
    shown = ["supply", "supply_lhm", "net_discharge", "net_discharge_lhm", "exchange", "exchange_lhm", *RUN_FLOWS]
    shown += [f"{flow}_lhm" for flow in MOZART_FLOWS]
    both = head.dropna(subset=["supply", "supply_lhm"])
    by_authority = both.groupby("authority")[shown].sum()
    by_authority.insert(0, "districts", both.groupby("authority").size())
    by_authority.loc["total"] = by_authority.sum()
    by_authority["districts"] = by_authority["districts"].astype(object)
    difference = (both["supply"] - both["supply_lhm"]).rename("difference")
    largest = difference.abs().sort_values(ascending=False, kind="stable").index[:TOP]
    one_sided = head.loc[head["supply"].isna() | head["supply_lhm"].isna(), ["name", "authority", "basins"]]
    counts = [None if np.isnan(count) else int(count) for count in one_sided["basins"]]
    one_sided = one_sided.assign(basins=pd.Series(counts, index=one_sided.index, dtype=object))
    lines = [
        f"## Districts of Mozart, LHM {LHM_VERSION}",
        "",
        "Mean flows in m3/s over the summer half years, of the Basins in each district and of Mozart (`_lhm`).",
        "Supply comes in through the supply nodes on the border of a district, and net discharge is what leaves it",
        "minus what enters it. Exchange is the drainage and runoff from the groundwater minus the infiltration into it.",
        "Mozart adds the rain on its urban area as urban runoff, the run gets that water from the RWZIs (`rwzi`); both",
        "are a source of the net discharge. Sprinkling and flushing are what Mozart allocates to them, and shortage is",
        "the demand that it does not meet.",
        "",
        "### By authority",
        "",
        markdown_table(by_authority.rename_axis("authority"), digits=1),
        "### Districts with the largest difference in supply",
        "",
        markdown_table(both.loc[largest, ["name", "authority", *shown]].join(difference).round(2), digits=2),
    ]
    if base is not None:
        columns = ["supply", "net_discharge"]
        changes = head[["name", "authority", "supply_lhm", "net_discharge_lhm"]].join(
            base[columns].add_suffix("_base").join(head[columns]).dropna()
        )
        changes["change"] = changes["supply"] - changes["supply_base"]
        net_change = (changes["net_discharge"] - changes["net_discharge_base"]).abs()
        changed = changes[changes["change"].abs().ge(MIN_DISTRICT_CHANGE) | net_change.ge(MIN_DISTRICT_CHANGE)]
        changed = changed.loc[net_change[changed.index].add(changed["change"].abs()).sort_values(ascending=False).index]
        order = ["name", "authority", "supply_lhm", "supply_base", "supply", "net_discharge_lhm"]
        lines += [
            f"### Districts that changed from {base_label} to {head_label}",
            "",
            f"The {min(TOP, len(changed))} of {len(changed)} districts with the largest change.",
            "",
            markdown_table(changed[[*order, "net_discharge_base", "net_discharge"]].head(TOP), digits=2),
        ]
    lines += ["### Districts of only the run or Mozart", "", markdown_table(one_sided)]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> None:
    """Command line entry point, see the module docstring."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base", help="git revision of a run to compare the run with")
    parser.add_argument("--head", help="git revision of the run, instead of the working tree")
    parser.add_argument("--output", type=Path, help="write the table per location of the run to this CSV file")
    parser.add_argument("--districts", type=Path, help="write the table per district of the run to this CSV file")
    args = parser.parse_args(argv)

    commits = []
    for revision in (args.base, args.head):
        commit = None if revision is None else resolve_commit(revision)
        assert revision is None or commit is not None, f"Unknown git revision {revision}"
        commits.append(commit)
    base_commit, head_commit = commits

    download_lhm_results()
    head, head_districts = compare_run(head_commit)
    base, base_districts = (None, None) if base_commit is None else compare_run(base_commit)
    if args.output is not None:
        head.to_csv(args.output)
    if args.districts is not None:
        head_districts.to_csv(args.districts)
    labels = (
        "" if base_commit is None else base_commit[:7],
        "working tree" if head_commit is None else head_commit[:7],
    )
    print(report(head, base, labels))
    print(district_report(head_districts, base_districts, labels))


if __name__ == "__main__":
    main()
