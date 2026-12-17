"""Steps shared by the regional models of all water authorities, vrij afwaterend and peilbeheerst alike.

`add_lhm_forcing` sets the forcing, `add_inflows` adds the foreign inflows and the RWZIs, and `finish_regional_model`
lays out the model, gives it the summer and winter levels, and writes, runs and checks it. The pipelines of both kinds
of water authorities call them, see `pipeline/07_add_dynamic_forcing.py` and `ribasim_nl.workflow`.
"""

import datetime
from collections.abc import Callable
from pathlib import Path
from typing import Literal

import geopandas as gpd
import xarray as xr

from ribasim_nl.assign_lhm_fractions import assign_lhm_fractions
from ribasim_nl.assign_offline_budgets import AssignOfflineBudgets
from ribasim_nl.bgt_water import BGT_WATER
from ribasim_nl.controle_output import DYNAMIC_FORCING_METRICS, Control
from ribasim_nl.flow_paths import merge_basin_trees
from ribasim_nl.layout import tidy_layout
from ribasim_nl.model import Model
from ribasim_nl.network_snapping import LineReader
from ribasim_nl.observations import add_observations, link_observations
from ribasim_nl.parametrization.manning_resistance_table import (
    read_manning_water,
    set_boezem_manning_n,
    update_manning_resistance_reach,
)
from ribasim_nl.performance import write_performance
from ribasim_nl.ribasim_parametrization import write_steady_state_regression_models
from ribasim_nl.rwzi import attach_rwzi_junctions, merge_rwzi_model
from ribasim_nl.seasonal_levels import PEILBEHEER, apply_seasonal_levels
from ribasim_nl.set_forcing import SetDynamicForcing
from ribasim_nl.settings import DATA_DIR
from ribasim_nl.transboundary_inflow import add_transboundary_inflow

# The simulation period of all models, and of the run of the coupled model. Change it only here: the forcing checks
# that it covers the period, see issue #1210 for the time range of each dataset. The models use their final state as
# initial state, so the period should span whole years.
STARTTIME = datetime.datetime(2017, 1, 1)
ENDTIME = datetime.datetime(2019, 1, 1)
# the output interval of the regional models
SAVEAT = 3600 * 24

LHM_BUDGETS = DATA_DIR / "Basisgegevens/LHM/4.3/results/LHM_433_budgets_update_makkink"
RWZI_TOML = DATA_DIR / "Rijkswaterstaat/modellen/rwzi/rwzi.toml"
RWZI_COVERAGE = DATA_DIR / "Rijkswaterstaat/modellen/rwzi/meta/RWZI_coordinates_model_coverage.geojson"
QLR = DATA_DIR / "Basisgegevens/QGIS_qlr/output_controle_cc.qlr"
# LHM budget of sprinkling from surface water
SPRINKLING_BUDGET = "bdgpssw_m3d"
# The model time is Dutch winter time (UT+1) all year, without summer time, which would make days of 23 and 25 hours.
# The LHM day runs from 08:00 UT to 08:00 UT the next day, like the KNMI precipitation (RD1) that forces it, as
# the hourly precipitation of De Bilt confirms. The LHM dates a day by the date on which it starts.
LHM_DAY_START = datetime.timedelta(hours=9)  # in model time


def read_lhm_budgets(path: Path = LHM_BUDGETS) -> xr.Dataset:
    """The daily LHM budgets that cover the simulation period, at the time at which their day starts.

    The day before `STARTTIME` is included, since it lasts until `LHM_DAY_START` on the first day. As Basin forcing
    is constant between its times, the forcing of an LHM day applies over the same period as in the LHM, without
    using rain that falls later. The forcing then changes at `LHM_DAY_START` and the other forcing at midnight,
    which made the solver of the regional models about 6% slower. See `check_lhm_budgets` for the days without a
    budget.
    """
    day = datetime.timedelta(days=1)
    budgets = xr.open_zarr(str(path)).sel(time=slice(STARTTIME - day, ENDTIME - day))
    time = budgets.indexes["time"]
    assert (time.normalize() == time).all(), "LHM budgets are not dated at midnight"
    assert time[0] == STARTTIME - day, "No LHM budgets for the day before the start time"
    assert time[-1] == ENDTIME - day, f"No LHM budgets for the last day, {ENDTIME - day:%Y-%m-%d}"
    assert len(time) == (ENDTIME - STARTTIME).days + 1, "Days without LHM budgets"
    return budgets.assign_coords(time=time + LHM_DAY_START)


def check_lhm_budgets(budgets: xr.Dataset) -> None:
    """Check that each daily budget of `read_lhm_budgets` has a value somewhere on every day.

    A cell without a value counts as 0, as where it does not rain, so a budget that is missing on a day, such as the
    surface runoff of 2022, would count as 0 everywhere. This reads all budgets of the period, so the main water system
    model checks them once, for the whole country.
    """
    daily = [name for name, budget in budgets.data_vars.items() if "time" in budget.dims]
    spatial = [dim for dim in budgets[daily].dims if dim != "time"]
    # a few threads only, since each reads chunks of a year, of 234 MB
    present = budgets[daily].notnull().any(spatial).compute(num_workers=4).to_dataframe()
    missing = {name: f"{days.index[~days][0]:%Y-%m-%d}" for name, days in present.items() if not days.all()}
    assert not missing, f"LHM budgets without any value on a day, from the first such day: {missing}"


def check_basin_meta_categorie(model: Model) -> None:
    """Raise if not all basins have a meta_categorie."""
    basin_node_df = model.filter_nodes("Basin")
    missing_node_ids = basin_node_df.loc[basin_node_df["meta_categorie"].isna()].index.tolist()
    if missing_node_ids:
        raise ValueError(
            "Not all basins have a meta_categorie assigned. "
            f"Missing meta_categorie for basin node IDs: {missing_node_ids}"
        )


def add_lhm_forcing(
    model: Model,
    output_dir: Path,
    *,
    sprinkling: Literal["primary", "secondary"],
    assign_fractions: bool = False,
    fraction_prefix: str | None = None,
) -> Model:
    """Add the meteo of the LHM, and its groundwater budgets as drainage, infiltration and surface runoff.

    The budgets per Basin are written to `mfms_budgets.arrow` in `output_dir`, for later verification, and their
    assignment is plotted to `results/assign_validation.png`.

    :param model: model of which all Basins have a `meta_categorie`
    :param output_dir: directory of the model
    :param sprinkling: Basins from which sprinkling from surface water is drawn; the vrij afwaterend models draw it
        from the primary Basins, the peilbeheerst models from the secondary (bergend) Basins
    :param assign_fractions: compute the (sub-)fractions of the budgets, see `AssignOfflineBudgets.compute_budgets`
    :param fraction_prefix: prefix of the fractions, the `waterbeheercode` of the authority
    :return: the model with forcing
    """
    check_basin_meta_categorie(model)
    budgets = read_lhm_budgets()
    offline_budgets = AssignOfflineBudgets(budgets)
    primary_budgets = offline_budgets.primary_budget_keys - {SPRINKLING_BUDGET}
    secondary_budgets = offline_budgets.secondary_budget_keys - {SPRINKLING_BUDGET}
    (primary_budgets if sprinkling == "primary" else secondary_budgets).add(SPRINKLING_BUDGET)
    model = SetDynamicForcing(model=model, budgets=budgets, startdate=STARTTIME, enddate=ENDTIME).add()
    _, budgets_df = offline_budgets.compute_budgets(
        model,
        primary_budgets=primary_budgets,
        secondary_budgets=secondary_budgets,
        assign_fractions=assign_fractions,
        fraction_prefix=fraction_prefix,
    )
    output_dir.mkdir(parents=True, exist_ok=True)
    budgets_df.to_feather(output_dir / "mfms_budgets.arrow")
    assign_validation_png = output_dir / "results" / "assign_validation.png"
    assign_validation_png.parent.mkdir(parents=True, exist_ok=True)
    offline_budgets.plot_assign_validation(model, path=assign_validation_png)
    return model


def add_inflows(model: Model, authority: str, output_dir: Path) -> Model:
    """Add the measured foreign inflows, the RWZIs, and the LHM fractions.

    :param model: model
    :param authority: water authority, of which `ribasim_nl.transboundary_inflow` adds the foreign inflows
    :param output_dir: directory of the model, of which `meta/RWZI_coordinates_lhm_coverage.geojson` gets the RWZIs
    :return: the model with inflows
    """
    add_transboundary_inflow(model, authority, STARTTIME, ENDTIME)
    model = merge_rwzi_model(model, RWZI_TOML, RWZI_COVERAGE, output_dir / "meta/RWZI_coordinates_lhm_coverage.geojson")
    assign_lhm_fractions(model)
    return model


def finish_regional_model(
    model: Model,
    toml_file: Path,
    authority: str,
    *,
    snap: Callable[[Model], Model],
    read_lines: LineReader,
    steady_state_regression: bool = False,
) -> Model:
    """Lay out, write, validate and run the model, use its final state as initial state, and check its results.

    The layout only changes the geometry, after all parametrization: the Basin areas are made valid, without slivers
    (see `Model.clean_basin_area`), `snap` routes the links along the waterways known for the authority, after which
    the BGT profile of ManningResistances follows their new links (see `update_manning_resistance_reach`), those within
    a boezem get a low roughness, so that it holds one level (see `set_boezem_manning_n`), the RWZIs
    discharge on the links into their Basins, along the waterway to them (see #860 and `attach_rwzi_junctions`), and
    nodes and links are moved apart, with the Junctions on the BGT water, see `ribasim_nl.layout.tidy_layout`. The
    inflows and outflows of each Basin share one Junction tree, see `merge_basin_trees`, through which more series can
    be observed, see `ribasim_nl.observations`, which gives the nodes of a series a Junction of their own where the
    tree has none. Then the model gets the summer and winter levels of the peilgebieden of the authority, see
    `ribasim_nl.seasonal_levels`. The results get `performance.xlsx` and `output_controle.gpkg`.

    :param model: parametrized model
    :param toml_file: TOML file to write the model to
    :param authority: water authority, as named in the koppeltabel of the observations
    :param snap: function that snaps the links and Basins to the waterways
    :param read_lines: reads the waterways that `snap` routes along, see `merge_basin_trees`
    :param steady_state_regression: also write, run and check the dry and wet steady state variants
    :return: the model with its final state as initial state
    """
    model.clean_basin_area()
    model = snap(model)
    update_manning_resistance_reach(model, read_manning_water(model))
    set_boezem_manning_n(model)
    # the RWZIs that discharge into a Basin of another model are attached in the coupled model
    model = attach_rwzi_junctions(model, read_lines=read_lines)
    model = add_observations(model, authority)
    # after the last nodes are added, such that only the IDs of the Junctions change
    merge_basin_trees(model, read_lines)
    model = link_observations(model, authority, combine=True)
    model = tidy_layout(model, water_path=BGT_WATER)

    model.use_validation = True
    model.starttime = STARTTIME
    model.endtime = ENDTIME
    model.solver.saveat = SAVEAT
    apply_seasonal_levels(model, gpd.read_file(PEILBEHEER), authority=authority)
    if model.basin.time.df is not None:
        model.basin.time.filepath = Path("basin_time.nc")
    model.write(toml_file)
    if steady_state_regression:
        write_steady_state_regression_models(
            toml_file,
            {
                scenario: toml_file.parents[1] / f"{authority}_steady_state_{scenario}" / toml_file.name
                for scenario in ("dry", "wet")
            },
            authority=authority,
            qlr_path=QLR,
        )
    model.validate_ribasim_nl()

    result = model.run()
    if result.exit_code != 0:
        raise RuntimeError(f"Ribasim run failed for {toml_file} with exit code {result.exit_code}")
    model.update_state()
    model.basin.state.write()

    write_performance(model)
    Control(ribasim_toml=toml_file, qlr_path=QLR).run(metrics=DYNAMIC_FORCING_METRICS)
    return model
