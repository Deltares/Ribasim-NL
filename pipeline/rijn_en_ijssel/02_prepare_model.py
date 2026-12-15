# %%
import geopandas as gpd
import pandas as pd
from ribasim_nl.assign_authorities import AssignAuthorities
from ribasim_nl.link_geometries import fix_link_geometries, get_network_node
from ribasim_nl.link_profiles import add_link_profile_ids
from ribasim_nl.parametrization.damo_profiles import DAMOProfiles
from ribasim_nl.parametrization.static_data_xlsx import StaticData

from ribasim_nl import CloudStorage, Model, Network

cloud = CloudStorage()
authority = "RijnenIJssel"
short_name = "wrij"

# %% files
ribasim_dir = cloud.joinpath(authority, "modellen", f"{authority}_fix_model")
ribasim_toml = ribasim_dir / f"{short_name}.toml"

parameters_dir = cloud.joinpath(authority, "verwerkt/parameters")
parameters_dir.mkdir(parents=True, exist_ok=True)
static_data_xlsx = parameters_dir / "static_data_template.xlsx"
profiles_gpkg = parameters_dir / "profiles.gpkg"
link_geometries_gpkg = parameters_dir / "link_geometries.gpkg"
regelpeil_csv = cloud.joinpath(authority, "verwerkt/1_ontvangen_data/RegelmiddelZpWp.csv")

hydamo_gpkg = cloud.joinpath(authority, "verwerkt/4_ribasim/hydamo.gpkg")
profielen_gpkg = cloud.joinpath(authority, "verwerkt/1_ontvangen_data/wrij_profielen.gpkg")
top10NL_gpkg = cloud.joinpath("Basisgegevens/Top10NL/top10nl_Compleet.gpkg")

DIE_WILD_LEVEL_UPSTREAM = 11.6  # upstream of the Hoher Absturz [m NAP]
DIE_WILD_LEVEL_DOWNSTREAM = 11.2  # downstream of the Hoher Absturz [m NAP]

# %% init things
model = Model.read(ribasim_toml)
# nodes and links are referred to by their key, see docs/dev/node-keys.qmd
n = model.node_id
lk = model.link_id
ribasim_toml = ribasim_dir.with_name(f"{authority}_prepare_model") / ribasim_toml.name

static_data = StaticData(model=model, xlsx_path=static_data_xlsx)


# %%
network = Network(lines_gdf=gpd.read_file(hydamo_gpkg, layer="hydroobject"))
profile_line_df = gpd.read_file(profielen_gpkg, layer="profiellijn")
profile_point_df = gpd.read_file(profielen_gpkg, layer="profielpunt")
damo_profiles = DAMOProfiles(
    model=model,
    network=network,
    profile_line_df=profile_line_df,
    profile_point_df=profile_point_df,
    water_area_df=gpd.read_file(top10NL_gpkg, layer="top10nl_waterdeel_vlak"),
)

# fix link geometries and profiles
profiles_df = damo_profiles.process_profiles()
profiles_df.to_file(profiles_gpkg)
fix_link_geometries(model, network)
# The Ratumse beek reaches Dottenkrö 1 over its meanders, in the direction of its hydroobjects. The shortest route goes
# over its former course instead, and the last stretch below the weir upstream, see #1188.
link_id = lk("up:ST80320087", "ST80320087")
ratumse_beek = network.get_line(
    get_network_node(network, model.node.df.at[n("up:ST80320087"), "geometry"]),
    get_network_node(network, model.node.df.at[n("ST80320087"), "geometry"]),
    directed=True,
)
model.link.df.loc[[link_id], "geometry"] = gpd.GeoSeries([ratumse_beek], index=[link_id], crs=model.crs)
add_link_profile_ids(model, profiles=damo_profiles)
model.link.df.reset_index().to_file(link_geometries_gpkg)
profiles_df = profiles_df.set_index("profiel_id")

# %%

# add link profiles

# %%

# add streefpeilen

# %%
# OUTLET

# OUTLET.min_upstream_level
# from basin streefpeil
# Reset de data voor Outlet nodes
static_data.reset_data_frame(node_type="Outlet")

# Lees het CSV-bestand in (met tabs als delimiter)
regelpeil_df = pd.read_csv(regelpeil_csv, delimiter="\t")

# Strip de 'Code'-waarde tot alleen het relevante ST-codenummer, zoals 'ST84450156'
# Hiervoor gebruiken we regex om de middenwaarde eruit te halen (tussen de streepjes)
regelpeil_df["code"] = regelpeil_df["Code"].str.extract(r"-(ST\d+)-")
regelpeil_df = regelpeil_df[regelpeil_df["code"].notna()]
regelpeil_df = regelpeil_df.drop_duplicates(subset="code", keep="first")

regelpeil_df = regelpeil_df.set_index("code")
regelpeil_df.index.name = "code"
min_upstream_level = regelpeil_df["Stuwpeil zomer (m NAP)"]
min_upstream_level.name = "min_upstream_level"

# Voeg deze serie toe aan static_data voor nodes van type 'Outlet'
# Alleen codes die overeenkomen worden gekoppeld
static_data.add_series(node_type="Outlet", series=min_upstream_level, fill_na=True)

# from DAMO profiles
assert static_data.outlet is not None
node_ids = static_data.outlet[static_data.outlet.min_upstream_level.isna()].node_id.to_numpy()
profile_ids = [
    model.link.df[model.link.df.to_node_id == node_id].iloc[0]["meta_profielid_waterbeheerder"] for node_id in node_ids
]
levels = (
    profiles_df.loc[profile_ids]["bottom_level"]
    + (profiles_df.loc[profile_ids]["invert_level"] - profiles_df.loc[profile_ids]["bottom_level"]) / 3
).to_numpy()

min_upstream_level = pd.Series(levels, index=node_ids, name="min_upstream_level")
min_upstream_level.index.name = "node_id"

static_data.outlet.loc[static_data.outlet.node_id == n("ST80740036"), "min_upstream_level"] = (
    10.0  # here profiles are messed-up
)
static_data.add_series(node_type="Outlet", series=min_upstream_level, fill_na=True)
# Die Wild has no levels in Germany: split the drop between 's Heerenberg (12.04) and the Oude Rijn (11.19) over its two
# structures, see 01_fix_model.py and https://github.com/Deltares/Ribasim-NL/issues/992
static_data.outlet.loc[static_data.outlet.node_id == n("qbw_9638"), "min_upstream_level"] = DIE_WILD_LEVEL_UPSTREAM


# %%

# PUMP

# PUMP.min_upstream_level
# from basin streefpeil
static_data.reset_data_frame(node_type="Pump")
# from DAMO profiles
static_data.fill_min_upstream_level_from_profiles("Pump", profiles_df, divisor=3)

# %%

# BASIN
static_data.reset_data_frame(node_type="Basin")

assert static_data.basin is not None
static_data.basin.loc[static_data.basin.node_id == n("bnd:49"), "streefpeil"] = DIE_WILD_LEVEL_DOWNSTREAM

# Vind Basin nodes zonder streefpeil
static_data.fill_streefpeil_from_downstream_levels(include_pumps=True)


# get all nodata streefpeilen with their profile_ids and levels
static_data.fill_streefpeil_from_profiles(damo_profiles, profiles_df, divisor=3)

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
)
model = assign.assign_authorities()

# %%

# write
static_data.write()

model.write(ribasim_toml)


# %%
