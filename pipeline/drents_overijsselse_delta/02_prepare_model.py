# %%

from typing import cast

import geopandas as gpd
import pandas as pd
from ribasim_nl.assign_authorities import AssignAuthorities
from ribasim_nl.link_geometries import fix_link_geometries
from ribasim_nl.link_profiles import add_link_profile_ids
from ribasim_nl.parametrization.damo_profiles import DAMOProfiles
from ribasim_nl.parametrization.static_data_xlsx import StaticData, upstream_peilgebied_levels
from ribasim_nl.peilbeheer import valid_levels

from ribasim_nl import CloudStorage, Model, Network

# the distance [m] upstream of a structure at which its peilgebied is looked up, see `upstream_peilgebied_levels`
PEILGEBIED_DISTANCE = 50
cloud = CloudStorage()
authority = "DrentsOverijsselseDelta"
short_name = "dod"

# %% files
ribasim_dir = cloud.joinpath(authority, "modellen", f"{authority}_fix_model")
ribasim_toml = ribasim_dir / f"{short_name}.toml"

parameters_dir = cloud.joinpath(authority, "verwerkt/parameters")


parameters_dir.mkdir(parents=True, exist_ok=True)
static_data_xlsx = parameters_dir / "static_data_template.xlsx"
profiles_gpkg = parameters_dir / "profiles.gpkg"
link_geometries_gpkg = parameters_dir / "link_geometries.gpkg"

peilgebieden_path = cloud.joinpath(authority, "verwerkt/1_ontvangen_data/extra data/Peilgebieden/Peilgebieden.shp")
hydamo_wm_gpkg = cloud.joinpath(authority, "verwerkt/1_ontvangen_data/HyDAMO_WM_20230720.gpkg")
meppelerdiep_gpkg = cloud.joinpath(authority, "verwerkt/2_voorbewerking/meppelerdiep.gpkg")
top10NL_gpkg = cloud.joinpath("Basisgegevens/Top10NL/top10nl_Compleet.gpkg")

# %% init things
model = Model.read(ribasim_toml)
# nodes and links are referred to by their key, see docs/dev/node-keys.qmd
n = model.node_id
ribasim_toml = ribasim_dir.with_name(f"{authority}_prepare_model") / ribasim_toml.name
lines_gdf = pd.concat(
    [gpd.read_file(hydamo_wm_gpkg, layer="hydroobject"), gpd.read_file(meppelerdiep_gpkg)], ignore_index=True
)
network = Network(lines_gdf=lines_gdf, tolerance=0.2)
damo_profiles = DAMOProfiles(
    model=model,
    network=network,
    profile_line_df=gpd.read_file(hydamo_wm_gpkg, layer="profiellijn"),
    profile_point_df=gpd.read_file(hydamo_wm_gpkg, layer="profielpunt"),
    water_area_df=gpd.read_file(top10NL_gpkg, layer="top10nl_waterdeel_vlak"),
)

# fix link geometries and profiles
profiles_df = damo_profiles.process_profiles()
profiles_df.to_file(profiles_gpkg)
add_link_profile_ids(model, profiles=damo_profiles)
fix_link_geometries(model, network)
model.link.df.reset_index().to_file(link_geometries_gpkg)
profiles_df = profiles_df.set_index("profiel_id")
static_data = StaticData(model=model, xlsx_path=static_data_xlsx)

# %% Quick fix basins

assert model.outlet.static.df is not None
model.outlet.static.df.loc[model.outlet.static.df.node_id == n("stuw.34935"), "flow_rate"] = 0.1
model.outlet.static.df.loc[model.outlet.static.df.node_id == n("stuw.2022"), "min_upstream_level"] = 9.35
model.outlet.static.df.loc[model.outlet.static.df.node_id == n("stuw.2022"), "flow_rate"] = 0.5
# %%

assert model.basin.area.df is not None
if "meta_code_waterbeheerder" not in model.basin.area.df.columns:
    model.basin.area.df["meta_code_waterbeheerder"] = pd.Series(dtype=str)

if "meta_streefpeil" in model.basin.area.df.columns:
    model.basin.area.df = model.basin.area.df.drop(columns="meta_streefpeil")
model.basin.area.df["meta_streefpeil"] = pd.Series(dtype=float)


# %% Bepaal min_upstream_level van Outlets en Pumps uit het peil van het peilgebied bovenstrooms
peilgebieden_df = gpd.read_file(peilgebieden_path)
peilgebieden_df["level"] = valid_levels(peilgebieden_df["GPGZMRPL"])
static_data.reset_data_frame(node_type="Outlet")
static_data.fill_min_upstream_level_from_peilgebieden("Outlet", peilgebieden_df, PEILGEBIED_DISTANCE)
static_data.reset_data_frame(node_type="Pump")
static_data.fill_min_upstream_level_from_peilgebieden("Pump", peilgebieden_df, PEILGEBIED_DISTANCE)
assert static_data.outlet is not None and static_data.pump is not None

# %% Bepaal de basin streefpeilen door minimale upstream level outlet en gemalen. Streefpeil stuw en gemalen krijgt voorrang

static_data.reset_data_frame(node_type="Basin")
assert static_data.basin is not None
node_ids = static_data.basin[static_data.basin.streefpeil.isna()].node_id.to_numpy()
ds_node_ids = []

for node_id in node_ids:
    try:
        ds = model.downstream_node_id(int(node_id))  # Zorg dat type klopt
        if isinstance(ds, pd.Series):
            ds_node_ids.append(ds.to_list())
        else:
            ds_node_ids.append([ds])
    except KeyError:
        ds_node_ids.append([])

ds_node_ids = pd.Series(ds_node_ids, index=node_ids).explode()
ds_node_ids = ds_node_ids[ds_node_ids.isin(static_data.outlet.node_id) | ds_node_ids.isin(static_data.pump.node_id)]
combined = pd.concat([static_data.outlet, static_data.pump])
combined = combined.reset_index(drop=True)

pump_node_ids = static_data.pump.node_id.values
combined["source"] = combined.apply(lambda row: "pump" if row["node_id"] in pump_node_ids else "outlet", axis=1)

valid_ids = ds_node_ids[ds_node_ids.isin(combined["node_id"])]
streefpeil = combined.set_index("node_id").loc[valid_ids.to_list(), ["min_upstream_level", "code", "source"]]
streefpeil["basin_node_id"] = valid_ids.loc[valid_ids.isin(streefpeil.index)].index
streefpeil["node_id"] = streefpeil.index  # outlet/pump node_id
streefpeil = streefpeil.set_index("basin_node_id")
streefpeil = streefpeil.dropna()

# Sorteer per groep zodat de kleinste 'min_upstream_level' bovenaan staat
streefpeil = streefpeil.sort_index().sort_values(by="min_upstream_level")
non_kdu_values = streefpeil[~streefpeil["code"].str.startswith("KDU") | (streefpeil["source"] == "pump")]
non_kdu_first = non_kdu_values.groupby(level=0).first()
all_first = streefpeil.groupby(level=0).first()

# update duiker min_upstream_level wanneer een stuw/pomp in dat basin ligt
streefpeil_update = streefpeil.loc[streefpeil.index.isin(non_kdu_first.index)].copy()
streefpeil_update["min_upstream_level"] = streefpeil_update.index.map(non_kdu_first["min_upstream_level"])  # ty: ignore[invalid-argument-type]
min_upstream_level_outlets = streefpeil_update.set_index("node_id")["min_upstream_level"]
min_upstream_level_outlets.index.name = "node_id"

static_data.add_series(node_type="Outlet", series=min_upstream_level_outlets, fill_na=False)

# update basin levels
streefpeil = non_kdu_first.combine_first(all_first)
streefpeil = streefpeil["min_upstream_level"]
streefpeil.index.name = "node_id"
streefpeil.name = "streefpeil"
static_data.add_series(node_type="Basin", series=streefpeil, fill_na=True)

# %% Bepaal min_upstream_level at Manning locations`en vul de nodata basins met deze streefpeilen
assert model.manning_resistance.static.df is not None
node_ids = model.manning_resistance.static.df["node_id"]
min_upstream_level = upstream_peilgebied_levels(model, node_ids, peilgebieden_df, PEILGEBIED_DISTANCE).rename(
    "min_upstream_level"
)

missing_basins = static_data.basin[static_data.basin.streefpeil.isna()]
basin_node_ids = missing_basins.node_id.to_numpy()

# Get downstream node(s) for each basin
ds_node_ids = []
ds_index = []
for i in basin_node_ids:
    try:
        ds_ids = model.downstream_node_id(i)
        ds_ids = ds_ids.to_list() if isinstance(ds_ids, pd.Series) else [ds_ids]
        ds_node_ids.extend(ds_ids)
        ds_index.extend([i] * len(ds_ids))
    except KeyError:
        print(f"No downstream node found for basin node {i}")

ds_node_ids = pd.Series(ds_node_ids, index=ds_index, name="ds_node_id")

# Keep only those that exist in min_upstream_level
valid_ds = ds_node_ids[ds_node_ids.isin(min_upstream_level.index)]
streefpeil = min_upstream_level.loc[valid_ds.to_list()].rename(
    index=dict(zip(valid_ds.values, valid_ds.index, strict=True))
)
streefpeil = streefpeil.groupby(streefpeil.index).min()
streefpeil.index.name = "node_id"
streefpeil.name = "streefpeil"

static_data.add_series(node_type="Basin", series=streefpeil, fill_na=True)


# %%
# DAMO-profielen bepalen voor outlets wanneer min_upstream_level nodata
static_data.fill_min_upstream_level_from_profiles("Outlet", profiles_df)


# %%

model.basin.area.df.loc[model.basin.area.df.node_id == n("up:duikersifonhevel.283210"), "meta_streefpeil"] = -0.6
model.basin.area.df.loc[model.basin.area.df.node_id == n("up:duikersifonhevel.20901"), "meta_streefpeil"] = 3.5
model.basin.area.df.loc[model.basin.area.df.node_id == n("up:stuw.1748"), "meta_streefpeil"] = float(
    cast(float, model.basin.area.df.set_index("node_id").at[n("up:ow:hydroobject.9552"), "meta_streefpeil"])
)

model.basin.area.df.loc[model.basin.area.df.node_id == n("up:duikersifonhevel.283210"), "meta_streefpeil"] = -0.19
# %%

# get all nodata streefpeilen with their profile_ids and levels
static_data.fill_streefpeil_from_profiles(damo_profiles, profiles_df)

# # update model basin-data
static_data.update_model_basin_levels()


# # koppelen
ws_grenzen_path = cloud.joinpath("Basisgegevens/RWS_waterschaps_grenzen/waterschap.gpkg")
RWS_grenzen_path = cloud.joinpath("Basisgegevens/RWS_waterschaps_grenzen/Rijkswaterstaat.gpkg")
assign = AssignAuthorities(
    ribasim_model=model,
    waterschap=authority,
    ws_grenzen_path=ws_grenzen_path,
    RWS_grenzen_path=RWS_grenzen_path,
    # the boundaries on the Vollenhover Kanaal and the Vollenhovermeer, which are main water of Rijkswaterstaat, see
    # #1105. The area of Zuiderzeeland on their other shore is nearer than that of Rijkswaterstaat.
    custom_nodes={n(f"bnd:{i}"): "Rijkswaterstaat" for i in (28, 29, 30, 31, 32, 33, 96, 97)},
)
model = assign.assign_authorities()

# %%
# defaults
static_data.write()

# write model
model.write(ribasim_toml)
