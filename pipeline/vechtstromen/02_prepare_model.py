# %%

import geopandas as gpd
import pandas as pd
from ribasim_nl.assign_authorities import AssignAuthorities
from ribasim_nl.link_geometries import fix_link_geometries
from ribasim_nl.link_profiles import add_link_profile_ids
from ribasim_nl.lumping.gkw_hydamo import pump_capacities
from ribasim_nl.parametrization.damo_profiles import DAMOProfiles
from ribasim_nl.parametrization.static_data_xlsx import StaticData
from ribasim_nl.peilbeheer import valid_levels

from ribasim_nl import CloudStorage, Model, Network

# the distance [m] upstream of a structure at which its peilgebied is looked up, see `upstream_peilgebied_levels`
PEILGEBIED_DISTANCE = 5
cloud = CloudStorage()
authority = "Vechtstromen"
short_name = "vechtstromen"

# %% files
ribasim_dir = cloud.joinpath(authority, "modellen", f"{authority}_fix_model")
ribasim_toml = ribasim_dir / f"{short_name}.toml"

parameters_dir = cloud.joinpath(authority, "verwerkt/parameters")
parameters_dir.mkdir(parents=True, exist_ok=True)
static_data_xlsx = parameters_dir / "static_data_template.xlsx"
profiles_gpkg = parameters_dir / "profiles.gpkg"
link_geometries_gpkg = parameters_dir / "link_geometries.gpkg"

# paths that should be synced
hydamo_gpkg = cloud.joinpath(authority, "verwerkt/4_ribasim/hydamo.gpkg")
profielpunt_shp = cloud.joinpath(authority, "verwerkt/1_ontvangen_data/nalevering_20240920/Meting_profielpunt_wvs.shp")
profiellijn_shp = cloud.joinpath(
    authority, "verwerkt/1_ontvangen_data/nalevering_20240920/meting_profiellijn_soort_profiel_wsv.shp"
)
peilgebieden_path = cloud.joinpath(
    authority, "verwerkt/1_ontvangen_data/aanvulling feb 24/Peilgebied_(met_peilregister_peilen).shp"
)
peilgebieden_RD = cloud.joinpath(
    authority, "verwerkt/1_ontvangen_data/downloads/peilgebieden_voormalig_velt_en_vecht.gpkg"
)
top10NL_gpkg = cloud.joinpath("Basisgegevens/Top10NL/top10nl_Compleet.gpkg")
peilregister_xlsx = cloud.joinpath(authority, "verwerkt/1_ontvangen_data/nalevering_20240920/Peilregister.xlsx")
feedback_xlsx = cloud.joinpath(
    authority, "verwerkt/1_ontvangen_data/Feedbackform_20250428/20250428_Feedback Formulier.xlsx"
)
waterinlaten = cloud.joinpath(authority, r"verwerkt/1_ontvangen_data/aanvulling feb 24/Waterinlaten.shp")

# %% init things
model = Model.read(ribasim_toml)
# nodes and links are referred to by their key, see docs/dev/node-keys.qmd
n = model.node_id
ribasim_toml = ribasim_dir.with_name(f"{authority}_prepare_model") / ribasim_toml.name
static_data = StaticData(model=model, xlsx_path=static_data_xlsx)

# %%
lines_gdf = gpd.read_file(hydamo_gpkg, layer="hydroobject")
network = Network(lines_gdf=gpd.read_file(hydamo_gpkg, layer="hydroobject"), tolerance=0.2)

# %%
profile_line_df = gpd.read_file(profiellijn_shp).to_crs(28992)
profile_line_df = profile_line_df[profile_line_df["SOORTPROFI"] == 7]
profile_point_df = gpd.read_file(profielpunt_shp).to_crs(28992)
profile_point_df = profile_point_df.rename(columns={"METINGPROF": "profiellijnid", "CODEVOLGNU": "codevolgnummer"})

profile_point_df = profile_point_df[(profile_point_df.geometry.z != 0) | (profile_point_df.geometry.z > 50)]
damo_profiles = DAMOProfiles(
    model=model,
    network=network,
    profile_line_df=profile_line_df,
    profile_point_df=profile_point_df,
    water_area_df=gpd.read_file(top10NL_gpkg, layer="top10nl_waterdeel_vlak"),
    profile_line_id_col="GLOBALID",
)


# %%

# fix link geometries and profiles
profiles_df = damo_profiles.process_profiles()
profiles_df = profiles_df[profiles_df.bottom_level != 0]
profiles_df = profiles_df[profiles_df.invert_level < 50]
profiles_df.to_file(profiles_gpkg)

fix_link_geometries(model, network)
add_link_profile_ids(model, profiles=profiles_df, id_col="profiel_id")
model.link.df.reset_index().to_file(link_geometries_gpkg)

profiles_df = profiles_df.set_index("profiel_id")
# %%

# add link profiles

# %%
assert model.basin.area.df is not None
if "meta_code_waterbeheerder" not in model.basin.area.columns():
    model.basin.area.df["meta_code_waterbeheerder"] = pd.Series(dtype=str)

if "meta_streefpeil" in model.basin.area.columns():
    model.basin.area.df = model.basin.area.df.drop(columns="meta_streefpeil")
model.basin.area.df["meta_streefpeil"] = pd.Series(dtype=float)

# %%
# OUTLET
static_data.reset_data_frame(node_type="Outlet")
# --- Load Peilregister data ---
peilregister_df = pd.read_excel(peilregister_xlsx, sheet_name="Blad2", engine="calamine")
peilregister_df = peilregister_df.drop_duplicates("KXXIDENT")
peilregister_df = peilregister_df.set_index("KXXIDENT")
peilregister_df.index.name = "code"

# Extract min_upstream_level, excluding invalid placeholder
min_upstream_level_pr = peilregister_df["GGOR_ZPNAP"]
min_upstream_level_pr = min_upstream_level_pr[min_upstream_level_pr != -9.99]
min_upstream_level_pr.name = "min_upstream_level"

# --- Add Peilregister values to static_data ---
static_data.add_series(node_type="Outlet", series=min_upstream_level_pr, fill_na=True)

# --- Load Feedback data ---
feedback_df = pd.read_excel(feedback_xlsx, sheet_name="Streefpeilen", engine="calamine")
# the rows of the nodes that are in the model, which the sheet refers to by their key
feedback_df = feedback_df[feedback_df["Node key"].isin(model.node.df["meta_key"])]
feedback_df.index = pd.Index(model.node_ids(feedback_df["Node key"]), name="node_id")

# --- Add Feedback values to static_data (only where still missing) ---
# The target levels come before the peilenkaart: where the two differ, they are closer to the crest of the weir
min_upstream_level_fb = feedback_df["Streefpeil ZP"].dropna().rename("min_upstream_level")
static_data.add_series(node_type="Outlet", series=min_upstream_level_fb, fill_na=True)

# From Peilenkaart, and then the peilenkaart of the former Velt en Vecht, which use 0 for unknown levels
peilgebieden_df = gpd.read_file(peilgebieden_path)
peilgebieden_df["level"] = valid_levels(
    peilgebieden_df["PEILREG_ZP"].str.split(";").str[0].astype(float), zero_is_unknown=True
)
static_data.fill_min_upstream_level_from_peilgebieden("Outlet", peilgebieden_df, PEILGEBIED_DISTANCE)
peilgebieden_rd_df = gpd.read_file(peilgebieden_RD)
peilgebieden_rd_df["level"] = valid_levels(peilgebieden_rd_df["GPGZMRPL"], zero_is_unknown=True)
static_data.fill_min_upstream_level_from_peilgebieden("Outlet", peilgebieden_rd_df, PEILGEBIED_DISTANCE)

# Elsewhere, from the crest of the weir in the feedback
fallback_values = (feedback_df["Maatg. kruinhoogte (m NAP)"] + 0.25).dropna().rename("min_upstream_level")
static_data.add_series(node_type="Outlet", series=fallback_values, fill_na=True)

# %%custum, zomerpeil Overijsselsche Vecht bij waterlevl boundary kloppen niet, uit DOD gehaald
assert static_data.outlet is not None
static_data.outlet.loc[static_data.outlet.node_id == n("ow:WL01909-9"), "min_upstream_level"] = 1.25
static_data.outlet.loc[static_data.outlet.node_id == n("ow:WL02747-62"), "min_upstream_level"] = 1.25
# %% Bepaal min_upstream_level pumps from peilenkaart
static_data.reset_data_frame(node_type="Pump")
static_data.fill_min_upstream_level_from_peilgebieden("Pump", peilgebieden_df, PEILGEBIED_DISTANCE)
assert static_data.outlet is not None and static_data.pump is not None


# %% Bepaal de basin streefpeilen door minimale upstream level van stuwen en gemalen. DUikers in basin worden gelijk gezet aan basinpeil

static_data.reset_data_frame(node_type="Basin")
static_data.fill_streefpeil_from_downstream_structures(lambda code: ~code.str.startswith("KDU"), fill_na=True)


# %% Laatste fallback optie DAMO profielen gebruiken
# DAMO-profielen bepalen voor outlets wanneer min_upstream_level nodata
# Fallback DAMO profielen voor outlets
node_ids_outlets = static_data.outlet[static_data.outlet.min_upstream_level.isna()].node_id.to_numpy()
profile_ids_outlets = model.link.df.set_index("to_node_id").loc[node_ids_outlets]["meta_profielid_waterbeheerder"]
levels_outlets = (profiles_df.loc[profile_ids_outlets]["invert_level"] - 1).to_numpy()
min_upstream_level_outlets = pd.Series(levels_outlets, index=node_ids_outlets, name="min_upstream_level")
min_upstream_level_outlets.index.name = "node_id"
static_data.add_series(node_type="Outlet", series=min_upstream_level_outlets, fill_na=False)

# DAMO-profielen bepalen voor pumps wanneer min_upstream_level nodata
node_ids_pumps = static_data.pump[static_data.pump.min_upstream_level.isna()].node_id.to_numpy()
profile_ids_pumps = model.link.df.set_index("to_node_id").loc[node_ids_pumps]["meta_profielid_waterbeheerder"]
# Veel bottom_levels kloppen niet, dus we nemen de invert_level -1
levels_pumps = (profiles_df.loc[profile_ids_pumps]["invert_level"] - 1).to_numpy()
min_upstream_level_pumps = pd.Series(levels_pumps, index=node_ids_pumps, name="min_upstream_level")
min_upstream_level_pumps.index.name = "node_id"
static_data.add_series(node_type="Pump", series=min_upstream_level_pumps, fill_na=False)

# Update de basins op basis van hun downstream outlet (outlets én pumps)
assert static_data.basin is not None
node_ids = static_data.basin[static_data.basin.streefpeil.isna()].node_id.to_numpy()
ds_node_ids = (model.downstream_node_id(i) for i in node_ids)
ds_node_ids = [i.to_list() if isinstance(i, pd.Series) else [i] for i in ds_node_ids]
ds_node_ids = pd.Series(ds_node_ids, index=node_ids).explode()

ds_levels = (
    pd.concat([static_data.basin, static_data.outlet, static_data.pump], ignore_index=True)
    .set_index("node_id")["min_upstream_level"]
    .dropna()
    .groupby(level=0)
    .min()
)

streefpeil = ds_node_ids.map(ds_levels).dropna().groupby(level=0).min()
streefpeil.name = "streefpeil"
streefpeil.index.name = "node_id"
static_data.add_series(node_type="Basin", series=streefpeil, fill_na=False)

# %%
## PUMP.flow_rate
static_data.add_series(node_type="Pump", series=pump_capacities(authority))

# %%
# update all nodata streefpeilen with their profile_ids and levels
node_ids = static_data.basin[static_data.basin.streefpeil.isna()].node_id.to_numpy()
profile_ids = [damo_profiles.get_profile_id(node_id) for node_id in node_ids]
levels = (profiles_df.loc[profile_ids]["invert_level"] - 1).to_numpy()

# # update static_data
profielid = pd.Series(profile_ids, index=pd.Index(node_ids, name="node_id"), name="profielid")
static_data.add_series(node_type="Basin", series=profielid, fill_na=False)
streefpeil = pd.Series(levels, index=pd.Index(node_ids, name="node_id"), name="streefpeil")
static_data.add_series(node_type="Basin", series=streefpeil, fill_na=False)

# # update model basin-data
static_data.update_model_basin_levels()

# %% some customs

# %% Set waterinlaten
# --- Load Shapefile ---
waterinlaten_gdf = gpd.read_file(waterinlaten)

# --- Load Waterinlaten data ---
waterinlaten_gdf = waterinlaten_gdf.drop_duplicates("IDENT")
waterinlaten_gdf = waterinlaten_gdf.set_index("IDENT")
waterinlaten_gdf.index.name = "code"

# --- Filter data for Outlet ---
type_outlet = waterinlaten_gdf["IWS_WATERB"].copy()
type_outlet.name = "categorie"
type_outlet = type_outlet.replace({"Inlaat (extern)": "Inlaat", "Inlaat (intern)": "Inlaat"})
valid_values = type_outlet[~type_outlet.str.contains("Aflaat", na=False)]
static_data.add_series(node_type="Outlet", series=valid_values, fill_na=False)

# %% aanvoer of aanvoergemaal
# --- Load Feedback data ---
feedback_df = pd.read_excel(feedback_xlsx, sheet_name="Functie gemalen", engine="calamine")
feedback_df = feedback_df.drop_duplicates("Pump node_id")
feedback_df = feedback_df.set_index("Pump node_id")
feedback_df.index.name = "code"

# Fill Streefpeil ZP with Maatg. kruinhoogte (m NAP) where missing
type_gemaal = feedback_df["Aanvoer / afvoer?"]
type_gemaal.name = "categorie"
type_gemaal = type_gemaal.apply(lambda x: x.capitalize() if isinstance(x, str) else x)
valid_values = type_gemaal.dropna()
static_data.add_series(node_type="Pump", series=valid_values, fill_na=False)

# Fallback voor pompen waarvoor de default-berekening geen flow_rate oplevert.
static_data.pump.loc[static_data.pump.flow_rate.isna(), "flow_rate"] = 100.0

# %% some customs
model.remove_node(n("twentekanaal:GM00241"))

# # koppelen
ws_grenzen_path = cloud.joinpath("Basisgegevens/RWS_waterschaps_grenzen/waterschap.gpkg")
RWS_grenzen_path = cloud.joinpath("Basisgegevens/RWS_waterschaps_grenzen/Rijkswaterstaat.gpkg")
assign = AssignAuthorities(
    ribasim_model=model,
    waterschap=authority,
    ws_grenzen_path=ws_grenzen_path,
    RWS_grenzen_path=RWS_grenzen_path,
    custom_nodes={
        n("bnd:21"): "Buitenland",
        n("bnd:34"): "Buitenland",
        n("down:DK12209"): "Buitenland",
        n("loc:262808,497990"): "Buitenland",
        n("loc:261075,495482"): "Buitenland",
    },
)
model = assign.assign_authorities()

# %%
# write
static_data.write()

model.write(ribasim_toml)

# %%
