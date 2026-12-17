# %%
import pandas as pd
from ribasim_nl.assign_lhm_fractions import assign_lhm_fractions
from ribasim_nl.bgt_water import BGT_WATER
from ribasim_nl.flow_paths import rebuild_rws_junction_trees
from ribasim_nl.keys import resolve_keys
from ribasim_nl.layout import tidy_layout
from ribasim_nl.observations import add_observations, link_observations
from ribasim_nl.regional_model import ENDTIME, STARTTIME, check_lhm_budgets, read_lhm_budgets
from ribasim_nl.rws_kunstwerken import ROUTING_AREAS, main_route
from ribasim_nl.set_forcing import SetDynamicForcing
from ribasim_nl.transboundary_inflow import add_transboundary_inflow

from ribasim_nl import CloudStorage, Model, Network, merge_rwzi_model

cloud = CloudStorage()

ribasim_toml = cloud.joinpath("Rijkswaterstaat/modellen/hws_demand/hws.toml")
model = Model.read(ribasim_toml)
# nodes and links are referred to by their key, see docs/dev/node-keys.qmd
n = model.node_id

rwzi_model_path = cloud.joinpath("Rijkswaterstaat/modellen/rwzi/rwzi.toml")
rwzi_coverage_path = rwzi_model_path.parent / "meta/RWZI_coordinates_model_coverage.geojson"
network_gpkg = cloud.joinpath("Rijkswaterstaat/verwerkt/netwerk.gpkg")
top10nl_gpkg = cloud.joinpath("Basisgegevens/Top10NL/top10nl_Compleet.gpkg")
fairway_gpkg = cloud.joinpath("Basisgegevens/OSM/waterway_fairway.gpkg")
canal_gpkg = cloud.joinpath("Basisgegevens/OSM/waterway_canal.gpkg")

# %% set FlowBoundary / time
# The foreign inflows, as in the regional models: the Rhine at Lobith and the Meuse at Monsin, which label their water
# by their river, and from Belgium the Kanaal van Gent naar Terneuzen and the Schelde. The RWZIs are merged below.
assert len(model.flow_boundary.node.df) == 4, "Expected only the four FlowBoundaries of the foreign inflows"
model.node.df.loc[n("bnd:LOBH"), "meta_categorie"] = "Rijn"
model.node.df.loc[n("bnd:MONS"), "meta_categorie"] = "Maas"
model.node.df.loc[[n("bnd:Kanaal Gent-Terneuzen"), n("bnd:Schelde")], "meta_categorie"] = "buitenlandse aanvoer"
add_transboundary_inflow(model, "Rijkswaterstaat", STARTTIME, ENDTIME)

# %% set Basin / time

# The precipitation and open water evaporation of the LHM on the Basins, which are all main water. They get no
# groundwater budgets, which the LHM computes for the land only.
model.node.df.loc[model.basin.node.df.index, "meta_categorie"] = "hoofdwater"
budgets = read_lhm_budgets()
check_lhm_budgets(budgets)
model = SetDynamicForcing(model=model, budgets=budgets, startdate=STARTTIME, enddate=ENDTIME).add()
assert model.basin.time.df is not None
missing = model.basin.node.df.index.difference(pd.Index(model.basin.time.df["node_id"].unique()))
assert missing.empty, f"No meteo for Basins {missing.tolist()}"

# merge RWZI model, which requires meta_waterbeheerder (the hws model is fully Rijkswaterstaat)
model.node.df.loc[model.basin.node.df.index, "meta_waterbeheerder"] = "Rijkswaterstaat"
# RWZIs that discharge on hws water that the Basin areas do not cover, such as Culemborg, 2.8 km from the Lek, couple
# to the nearest hws Basin, see #936
model = merge_rwzi_model(
    model,
    rwzi_model_path,
    rwzi_coverage_path,
    cloud.joinpath("Rijkswaterstaat/modellen/hws_transient/meta/RWZI_coordinates_lhm_coverage.geojson"),
    max_distance=3000,
)

# %% label the water by its origin
# The foreign inflows have their label from above, and the RWZIs from the RWZI model.
# All LevelBoundaries lie on the sea, except the one on the Schelde-Rijnkanaal at the Belgian border, the Antwerp canal
# pool. koppelen keeps these labels as boundaries.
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
