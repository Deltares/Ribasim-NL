"""Generate the DELWAQ input, to change before running it with `04_run_delwaq.py`."""

# %%
import shutil
from pathlib import Path

import geopandas as gpd
import pandas as pd
import xarray as xr
from config import load_delwaq_config
from ribasim_nl.delwaq import generate_delwaq


def edit_includes(dir_in, include_path):

    # -------------------------------------------------------
    # 1. Files that need to be transferred
    # -------------------------------------------------------
    input_files = {file.name: file for file in dir_in.iterdir() if file.is_file()}

    print("Files in input directory:")
    for filename in sorted(input_files):
        print(f"  {filename}")

    # -------------------------------------------------------
    # 2. Files currently present in output directory
    # -------------------------------------------------------
    output_files = {file.name: file for file in include_path.iterdir() if file.is_file()}

    print("\nFiles in output directory:")
    for filename in sorted(output_files):
        print(f"  {filename}")

    # -------------------------------------------------------
    # 3. Determine what needs to happen
    # -------------------------------------------------------
    all_filenames = sorted(set(input_files) | set(output_files))

    actions = {}

    for filename in all_filenames:
        if filename in input_files and filename in output_files:
            actions[filename] = "OVERWRITE"

        elif filename in input_files:
            actions[filename] = "ADD"

        else:
            actions[filename] = "RETAIN"

    # -------------------------------------------------------
    # 4. Transfer files
    # -------------------------------------------------------
    for filename, action in actions.items():
        if action in ("OVERWRITE", "ADD"):
            source = input_files[filename]
            destination = include_path / filename

            shutil.copy2(source, destination)

    # -------------------------------------------------------
    # 5. Report what was done
    # -------------------------------------------------------
    print("\nTransfer report:")
    print("-" * 80)

    for filename, action in actions.items():
        print(f"{action:<10} {filename}")


def get_segno(network_csv_path):
    """Get the segment numbers from the network.csv file and write them to a text file."""
    # Read the network.csv file
    df = pd.read_csv(network_csv_path)

    # Extract the relevant columns
    segno_series = df[["from_node_id", "riba_from_node_id"]]
    # Rename the columns for clarity
    segno_series = segno_series.rename(
        columns={"from_node_id": "segment_number", "riba_from_node_id": "ribasim_node_id"}
    )
    # Remove negative segment numbers (boundaries)
    segno_series = segno_series[segno_series["segment_number"] >= 0]
    # Keep unique records
    segno_series = segno_series.drop_duplicates()

    node_to_segment = segno_series.reset_index(drop=True)
    # Write the segment numbers to a text file
    # output_path = network_csv_path.parent / "segment_numbers.txt"
    # segno_series.to_csv(output_path, index=False, header=False)

    # print(f"Segment numbers written to {output_path}")
    return node_to_segment


def write_depth(depth_file):
    # get basin water depth / water level from ribasim result
    nc_file = delwaq_config.model_path / "results" / "basin.nc"

    quantity = "level"
    # get basin profile of corresponding ribasim schematisation
    gpkg_file = delwaq_config.model_path / "input" / "database.gpkg"
    layer_name = "Basin / profile"

    # Output file for extracted time series
    # output_csv = Path(r"p:\11212767-lwkm2\Basisgegevens\Delwaq\delwaq_include\water_depth_time_series.csv")

    # open basin / profile; extract bottom level of basins
    gdf = gpd.read_file(gpkg_file, layer=layer_name)

    required_columns = ["node_id", "level"]
    missing = [c for c in required_columns if c not in gdf.columns]

    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    min_table = round(gdf.groupby("node_id", as_index=False)["level"].min(), 5)
    # ============================================================
    # 1. OPEN NETCDF
    # ============================================================

    ds = xr.open_dataset(nc_file)

    print("\n" + "=" * 80)
    print("NETCDF INFORMATION")
    print("=" * 80)

    print(f"\nFile: {nc_file}")

    print("\nDimensions:")
    for dim, size in ds.sizes.items():
        print(f"  {dim}: {size}")

    # ============================================================
    # 2. CHECK SELECTED QUANTITY
    # ============================================================

    if quantity not in ds.data_vars:
        ds.close()
        raise ValueError(f"\nQuantity '{quantity}' was not found.\nAvailable quantities are:\n{list(ds.data_vars)}")

    da = ds[quantity]

    # ------------------------------------------------------------
    # 3. Convert bottom levels to an xarray DataArray
    # ------------------------------------------------------------

    bottom_level = xr.DataArray(
        data=min_table["level"].values,
        dims=["node_id"],
        coords={"node_id": min_table["node_id"].values},
        name="bottom_level",
    )

    # ------------------------------------------------------------
    # 4. Make sure bottom levels follow the same node order
    #    as the water-level DataArray
    # ------------------------------------------------------------

    bottom_level = bottom_level.reindex(node_id=da["node_id"])

    # ------------------------------------------------------------
    # 5. Calculate water depth
    # ------------------------------------------------------------

    water_depth = da - bottom_level

    water_depth.name = "water_depth"

    water_depth.attrs["long_name"] = "Water depth"
    water_depth.attrs["units"] = "m"

    print(water_depth)

    # ============================================================
    # 6. DETERMINE NETWORK / LOCATION DIMENSION
    # ============================================================

    location_dims = [dim for dim in da.dims if dim != "time"]

    if len(location_dims) == 0:
        ds.close()
        raise ValueError("The variable only contains a time dimension; no network/location dimension was found.")

    elif len(location_dims) == 1:
        location_dim = location_dims[0]

        print(f"\nDetected location dimension: {location_dim}")

    else:
        print("\nMultiple non-time dimensions found:")
        for dim in location_dims:
            print(f"  {dim}: {da.sizes[dim]}")

        ds.close()

        raise ValueError(
            "\nThe variable has more than one non-time dimension. "
            "You need to select which dimension represents the "
            "network elements."
        )

    # ============================================================
    # 6. CONVERT TO TIME x LOCATION TABLE
    # ============================================================

    # Ensure order is time, location
    da = da.transpose("time", location_dim)
    water_depth = water_depth.transpose("time", location_dim)

    # # Convert time coordinate
    # time = pd.to_datetime(ds["time"].values)

    # # Determine location IDs
    # if location_dim in ds.coords or location_dim in ds.variables:
    #     locations = ds[location_dim].values
    # else:
    #     # Fall back to sequential element numbers
    #     locations1 = range(da.sizes[location_dim])
    #     locations2 = range(water_depth.sizes[location_dim])

    segno = get_segno(delwaq_config.delwaq_path / "network.csv")

    # Check for duplicate node IDs
    if segno["ribasim_node_id"].duplicated().any():
        raise ValueError("Duplicate ribasim_node_id values in mapping")
    # Check for duplicate segment numbers
    if segno["segment_number"].duplicated().any():
        raise ValueError("Duplicate segment_number values in mapping")

    # Create temporary lookup
    mapping = dict(zip(segno["ribasim_node_id"], segno["segment_number"], strict=True))

    # Map node IDs to segment numbers
    segments = water_depth.node_id.to_series().map(mapping)

    # Check for missing mappings
    if segments.isna().any():
        raise ValueError(f"Missing mappings for nodes: {segments[segments.isna()].index.tolist()}")

    # Assign segment numbers and replace dimension
    water_depth_segments = (
        water_depth.assign_coords(segment_number=("node_id", segments.to_numpy()))
        .swap_dims({"node_id": "segment_number"})
        .drop_vars("node_id")
        .sortby("segment_number")
    )
    # Create DataFrame
    # df1 = pd.DataFrame(da.values, index=time, columns=locations)

    # df1.index.name = "time"

    # df2 = pd.DataFrame(water_depth_segments.values, index=time, columns=locations)

    # df2.index.name = "time"

    #
    # calculate average water depth per location
    # mean_depth = df2.mean()
    # mean_depth = mean_depth.reset_index()
    # mean_depth.columns = ["node_id", "mean_water_depth"]
    # calculate standard deviation of water depth per location
    # std_depth = df2.std()
    # std_depth.to_csv(output_csv)

    # Calculate average water depth over time
    mean_depth = water_depth_segments.mean(dim="time")

    # Convert to pandas DataFrame
    df_mean_depth = mean_depth.to_dataframe(name="mean_water_depth").reset_index()

    # ============================================================
    # . EXPORT WATER DEPTH TO DELWAQ INPUT FILE
    # ============================================================
    with Path(depth_file).open("a") as f:
        f.write("\n; average water depth (m) of delwaq segments follow\n")
        f.write("PARAMETERS\n")
        f.write("DEPTH\n")
        f.write("ALL\n")
        f.write("DATA\n")
        # Optional header
        f.write(";water_depth;delwaq_segment;ribasim_node_id\n")

        f.writelines(
            f"{row.mean_water_depth};{int(row.segment_number)}\n" for row in df_mean_depth.itertuples(index=False)
        )
    print(f"Exported {len(df_mean_depth)} node_ids to {depth_file}")


# %%
delwaq_config = load_delwaq_config(Path(__file__).resolve().parent / "config.toml")
wq_proc = delwaq_config.parameters["wq_processes"]

# %% Write the DELWAQ input. This overwrites all files of an earlier generate, including changes made to them.
generate_delwaq(delwaq_config.model_toml, output_path=delwaq_config.delwaq_path)

# %% Write the DELWAQ input for processes computation.
if wq_proc is False:
    print("Standard fraction computation has been prepared.")

elif wq_proc is True:
    print("DELWAQ computation including processes will be prepared.")

    edit_includes(delwaq_config.delwaq_data / "ProcessInput", delwaq_config.delwaq_path / "include")

    write_depth(delwaq_config.delwaq_path / "include/B7_parameters.inc")


# %%
