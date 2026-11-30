# %%
from pathlib import Path
from typing import cast

import pandas as pd
from pandera.typing import DataFrame
from ribasim.schemas import FlowBoundaryTimeSchema, LevelBoundaryTimeSchema
from ribasim_nl.assign_lhm_fractions import assign_lhm_fractions
from ribasim_nl.bgt_water import BGT_WATER
from ribasim_nl.flow_paths import rebuild_rws_junction_trees
from ribasim_nl.keys import resolve_keys
from ribasim_nl.layout import tidy_layout
from ribasim_nl.observations import add_observations, link_observations
from ribasim_nl.regional_model import ENDTIME, STARTTIME, read_lhm_budgets
from ribasim_nl.rws_kunstwerken import ROUTING_AREAS, main_route
from ribasim_nl.set_forcing import SetDynamicForcing

from ribasim_nl import CloudStorage, Model, Network, merge_rwzi_model

cloud = CloudStorage()

ribasim_toml = cloud.joinpath("Rijkswaterstaat/modellen/hws_demand/hws.toml")
model = Model.read(ribasim_toml)
# nodes and links are referred to by their key, see docs/dev/node-keys.qmd
n = model.node_id

rwzi_model_path = cloud.joinpath("Rijkswaterstaat/modellen/rwzi/rwzi.toml")
rwzi_coverage_path = rwzi_model_path.parent / "meta/RWZI_coordinates_model_coverage.geojson"
debieten_xlsx = cloud.joinpath("Rijkswaterstaat/aangeleverd/Matroos_debieten_2017_2022_Lobith_Monsin.xlsx")
network_gpkg = cloud.joinpath("Rijkswaterstaat/verwerkt/netwerk.gpkg")
top10nl_gpkg = cloud.joinpath("Basisgegevens/Top10NL/top10nl_Compleet.gpkg")
fairway_gpkg = cloud.joinpath("Basisgegevens/OSM/waterway_fairway.gpkg")
canal_gpkg = cloud.joinpath("Basisgegevens/OSM/waterway_canal.gpkg")

time_colname = " Timeseries retrieved from the MATROOS series database"


def read_lobith(debieten_xlsx: Path, starttime, endtime) -> pd.Series:
    df = pd.read_excel(
        debieten_xlsx,
        sheet_name="10min",
        parse_dates=[time_colname],
        date_format="%Y/%m/%d %H:%M",
        engine="calamine",
    )
    df = df.set_index(time_colname)
    df.index.name = "time"
    df = df.loc[starttime:endtime]

    lobith_series = df["Lobith"]

    if lobith_series.isna().sum():
        raise ValueError("Lobith series contains missings.")
    # resample to daily values
    lobith_series = lobith_series.resample("D").mean()
    lobith_series.name = "flow_rate"
    return lobith_series


def read_monsin(debieten_xlsx: Path, starttime, endtime) -> pd.Series:
    df = pd.read_excel(
        debieten_xlsx,
        sheet_name="hourly",
        parse_dates=[time_colname],
        date_format="%Y/%m/%d %H:%M",
        engine="calamine",
    )
    df = df.set_index(time_colname)
    df.index.name = "time"
    df = df.loc[starttime:endtime]

    monsin_series = df["Monsin"]

    if monsin_series.isna().sum():
        raise ValueError("Monsin series contains missings.")
    # resample to daily values
    monsin_series = monsin_series.resample("D").mean()
    monsin_series.name = "flow_rate"

    return monsin_series


lobith_series = read_lobith(debieten_xlsx, model.starttime, model.endtime)
monsin_series = read_monsin(debieten_xlsx, model.starttime, model.endtime)

# %% set FlowBoundary / Time

# get node ids
lobith_node_id = (
    model.flow_boundary.node.df.reset_index(drop=False).set_index("meta_meetlocatie_code").at["LOBH", "node_id"]
)
monsin_node_id = (
    model.flow_boundary.node.df.reset_index(drop=False).set_index("meta_meetlocatie_code").at["MONS", "node_id"]
)

# set flow boundary timeseries
lobith_df = pd.DataFrame(lobith_series).reset_index().assign(node_id=cast(int, lobith_node_id))

monsin_df = pd.DataFrame(monsin_series).reset_index().assign(node_id=cast(int, monsin_node_id))

# TODO fill the gaps before so we don't need dropna here
# the resample introduces missing from gaps in the timeseries
bc_time_df = pd.concat([lobith_df, monsin_df]).dropna(subset=["flow_rate"])
model.flow_boundary.time.df = DataFrame[FlowBoundaryTimeSchema](bc_time_df)

# remove fixed values from static
assert model.flow_boundary.static.df is not None
model.flow_boundary.static.df = model.flow_boundary.static.df[
    ~model.flow_boundary.static.df.node_id.isin([lobith_node_id, monsin_node_id])
]

# %% update LevelBoundary / Time

node_ids = model.level_boundary.node.df[
    model.level_boundary.node.df["meta_meetlocatie_code"].isin(["KOBU", "OEBU"])
].index.to_numpy()

day_of_year = [
    "01-01",
    "03-01",
    "03-11",
    "03-21",
    "04-01",
    "04-10",
    "04-15",
    "08-11",
    "08-15",
    "08-21",
    "08-31",
    "09-11",
    "09-15",
    "09-21",
    "10-01",
    "10-11",
    "10-21",
    "10-31",
    "12-31",
]

level = [
    -0.4,
    -0.1,
    -0.1,
    -0.1,
    -0.2,
    -0.2,
    -0.2,
    -0.2,
    -0.3,
    -0.3,
    -0.3,
    -0.3,
    -0.3,
    -0.3,
    -0.4,
    -0.4,
    -0.4,
    -0.4,
    -0.4,
]
years = range(model.starttime.year, model.endtime.year + 1)
level_df = pd.DataFrame(
    {
        "time": [pd.Timestamp(f"{year}-{d}") for year in years for d in day_of_year],
        "level": level * len(years),
    }
)
level_df = level_df[(level_df["time"] >= model.starttime) & (level_df["time"] <= model.endtime)]

level_df = pd.concat(
    [pd.concat([level_df, pd.DataFrame({"node_id": [node_id] * len(level_df)})], axis=1) for node_id in node_ids],
    ignore_index=True,
)
model.level_boundary.time.df = DataFrame[LevelBoundaryTimeSchema](level_df)

# %% set Basin / time

# The precipitation and open water evaporation of the LHM on the Basins, which are all main water. They get no
# groundwater budgets, which the LHM computes for the land only.
model.node.df.loc[model.basin.node.df.index, "meta_categorie"] = "hoofdwater"
model = SetDynamicForcing(model=model, budgets=read_lhm_budgets(), startdate=STARTTIME, enddate=ENDTIME).add()
assert model.basin.time.df is not None
missing = model.basin.node.df.index.difference(pd.Index(model.basin.time.df["node_id"].unique()))
assert missing.empty, f"No meteo for Basins {missing.tolist()}"

# merge RWZI model, which requires meta_waterbeheerder (the hws model is fully Rijkswaterstaat)
model.node.df.loc[model.basin.node.df.index, "meta_waterbeheerder"] = "Rijkswaterstaat"
# RWZIs that discharge on hws water that the Basin areas do not cover, such as Vollenhove on the Vollenhover Kanaal
# 2.8 km from the Zwarte Meer, couple to the nearest hws Basin, see #936
model = merge_rwzi_model(
    model,
    rwzi_model_path,
    rwzi_coverage_path,
    cloud.joinpath("Rijkswaterstaat/modellen/hws_transient/meta/RWZI_coordinates_lhm_coverage.geojson"),
    max_distance=3000,
)

# %% label the water by its origin
# The two rivers, and the two FlowBoundaries from Belgium, without a flow: the Kanaal van Gent naar Terneuzen and the
# Schelde. The RWZIs have their label from merge_rwzi_model.
model.node.df.loc[lobith_node_id, "meta_categorie"] = "Rijn"
model.node.df.loc[monsin_node_id, "meta_categorie"] = "Maas"
model.node.df.loc[[n("loc:44217,358803"), n("loc:75398,374208")], "meta_categorie"] = "buitenlandse aanvoer"
# All LevelBoundaries lie on the sea, except the one on the Schelde at the Belgian border. koppelen keeps these labels
# as boundaries.
model.node.df.loc[model.level_boundary.node.df.index, "meta_couple_authority"] = "Noordzee"
model.node.df.loc[n("loc:79328,376119"), "meta_couple_authority"] = "Buitenland"
assign_lhm_fractions(model)

# add Observation nodes with measured discharges
model = add_observations(model, "Rijkswaterstaat")
# route the links of each Basin as one tree along the network, and through the lock chambers it lacks, and in the lakes
# along the fairways, which koppelen extends with the links of other models
network = Network.from_network_gpkg(network_gpkg)
rebuild_rws_junction_trees(
    model,
    model.basin.node.df.index.tolist(),
    top10nl_gpkg,
    fairway_gpkg,
    main_route(network),
    routing_areas=resolve_keys(model, ROUTING_AREAS),
    canal_path=canal_gpkg,
)
# and observe series that combine the inflows and outflows of a Basin, through its tree
model = link_observations(model, "Rijkswaterstaat")
model = tidy_layout(model, water_path=BGT_WATER)
model.clean_basin_area()

# %%
ribasim_toml = cloud.joinpath("Rijkswaterstaat/modellen/hws_transient/hws.toml")
model.write(ribasim_toml)
