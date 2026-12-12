"""Generation of profiles table for Hollands Noorderkwartier."""

from ribasim_nl.profiles import gen_profiles, implement

from ribasim_nl import Model

if __name__ == "__main__":
    waterschap = "HollandsNoorderkwartier"
    # Without measured cross-sections the canals would get the depth of ditches, so they get the profile depth of the
    # fairways of the Province of Noord-Holland, see vaarwegdiepte.gpkg.dvc
    gen_profiles.main(
        waterschap,
        cross_sections_available=False,
        export_profile_tables=True,
        export_intermediate_output=True,
        fn_water_bodies="verwerkt/vaarwegdiepte.gpkg",
        col_wb_depth="diepte",
    )
    src_toml = f"data/{waterschap}/modellen/{waterschap}_feedback/ribasim.toml"
    dst_toml = f"data/{waterschap}/modellen/{waterschap}_profiles/ribasim.toml"
    model = Model.read(src_toml)
    print(f"Adding Basin profiles to '{src_toml}'")
    implement.set_basin_profiles(model, waterschap)
    print(f"Writing '{dst_toml}'")
    model.write(dst_toml)
