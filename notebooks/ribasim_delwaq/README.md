# Ribasim-Delwaq workflow

This guide explains how the DELWAQ workflow translates emission source data into water-quality
results for the coupled Ribasim LHM model. It covers the data sources, the
transformations and checks applied to them, how they enter Ribasim and DELWAQ,
and how to run or inspect the workflow.

The scripts are Python files with `# %%` cells. They use the active Ribasim-NL
Pixi environment and can be opened as interactive notebooks in VS Code.

For an introduction to using DELWAQ with Ribasim, see the
[Ribasim DELWAQ guide and tutorial](https://ribasim.org/guide/delwaq).

The results of the workflow can be viewed interactively in the [Ribasim-NL model viewer](https://ribasim.nl/viewer.html).
In the bottom menu, under Basins, select `concentration` and under Substance select one of the modelled nutrient species.

## Workflow at a glance

![Conceptual schematic of the LWKM surface-water workflow](./delwaq_workflow.svg)

The figure shows how hydrology and the four emission sources combine into a DELWAQ water quality simulation.
The operational processing order is described in
[From prepared data to DELWAQ results](#from-prepared-data-to-delwaq-results).

## Source data and Ribasim coupling

The LWKM uses workflow uses four main data sources to obtain nutrient emissions, which are described in the table below. The sources differ in their spatial and temporal resolution and in how they are coupled to the Ribasim network. Z-info and IM provide concentrations (mg/L), which are assigned to FlowBoundary nodes where the corresponding water discharges are defined. ANIMO and ER provide nutrient mass loads (g/s), which are assigned directly to Basin nodes.

| Source | Description | Unit | Ribasim coupling |
|:-------|:------------|:-----|:-----------------|
| Z-info | WWTP effluent concentration | mg/L | FlowBoundary (concentration) |
| IM | Cross-border inflow concentration | mg/L | FlowBoundary (concentration) |
| ANIMO | Agriculture diffuse emissions | g/s | Basin (mass load) |
| Emission Registry (ER) | Other diffuse emissions | g/s | Basin (mass load) |

The delivered data are stored below `data/Basisgegevens/Delwaq/<source>/aangeleverd`.
Only files read by the pipeline are tracked in DVC. Each source is converted and
checked separately before compatible sources are combined.
For general guidance on obtaining Ribasim data, see
[Get data](https://ribasim.nl/dev/#get-data).

### Z-info (WWTP effluent)

Wastewater treatment plants (WWTPs) treat wastewater before discharging the effluent into surface waters. Although treatment removes a substantial fraction of the incoming nutrients, the effluent still contains nitrogen and phosphorus and therefore represents a direct nutrient input to the surface-water system.
The hydrological contribution of WWTPs is represented in the LHM/Ribasim model. The DELWAQ workflow adds the corresponding nutrient concentrations to these water flows, allowing nutrient loads to be calculated from the discharge and concentration.

#### Source data

WWTP effluent quality data are obtained from the Z-info database, which contains measurements from wastewater treatment plants operated by Dutch water authorities. Of the 21 water authorities in the Netherlands, 19 provide data through Z-info. Data from Wetterskip Fryslân and Hunze en Aa's are not available through this database.
Z-info data can be retrieved using a Python script developed by Hydrologic. The available dataset covers 2016–2023 and contains measured effluent concentrations and discharge rates. The current conversion script reads:

`Zinfo/aangeleverd/zinfo_20160101_20231231_waterkwaliteit.csv`

#### Coupling approach

The converter uses WWTP identifiers in the Ribasim model to match Z-info measurements to the corresponding FlowBoundary nodes. The measured nutrient concentrations are subsequently converted into DELWAQ input parameters and assigned to these boundaries.

Not all WWTPs in the source dataset are included in the model. During the development of the hydrological schematisation, WWTPs were excluded when they:

- Were not operational during the selected simulation period.
- Discharged directly into the North Sea or Wadden Sea.
- Represented sludge-processing facilities rather than relevant wastewater discharges.
- Could not be connected to a suitable basin in the model schematisation.

For several WWTPs, discharge locations were manually adjusted to connect them to the appropriate watercourse. Other locations require further improvements to the hydrological schematisation before they can be included.

### IM (cross-border inflow)

Cross-border rivers transport nutrients into the Dutch surface-water system. These rivers form part of the hydrological model boundaries, where incoming water discharges are prescribed. To represent the associated nutrient inputs in DELWAQ, measured nitrogen and phosphorus concentrations are assigned to the corresponding FlowBoundary nodes.
Cross-border inflows are an important source of nutrients in the national water-quality model, particularly through major rivers such as the Rhine and Meuse.

#### Source data

Water-quality measurements are obtained from the [Waterkwaliteitsportaal](https://www.waterkwaliteitsportaal.nl/meetgegevens-oppervlaktewaterkwaliteit?origin=%2Foppervlaktewaterkwaliteit), which provides monitoring data collected by Dutch water authorities and Rijkswaterstaat.
The measurements follow the IM Metingen information model of the Aquo standard. The dataset contains observations from more than 10,000 monitoring locations throughout the Netherlands.
For the LWKM, measurements covering 2016–2022 were obtained from the Waterkwaliteitsportaal. The current converter reads the combined dataset:

`IM/aangeleverd/combined_IM_Metingen_2016_2022.xlsx`

#### Coupling approach

Each monitoring location has a unique measurement location identifier (Meetobject Code), which is used to identify and link observations to FlowBoundary nodes of the Ribasim model. Only monitoring locations relevant to cross-border inflows are used to define boundary concentrations. These locations are identified spatially and manually linked to the XY location of corresponding FlowBoundary nodes. The current conversion uses the mapping file:

`IM/aangeleverd/IM_ribasim_mapping_v1.geojson`

Using the geographical location rather than specific node identifiers ensures that the couping of relevant monitoring locations does not rely on the node identifiers used in a particular model schematisation. As a result, the coupling can be updated when the hydrological schematisation changes or when additional cross-border watercourses are included.

Monitoring locations that are not used as model boundaries may also be used for the validation of modelled nutrient concentrations.

### ANIMO (agriculture)

ANIMO provides nutrient emissions from agricultural and natural areas resulting from the transport of nitrogen and phosphorus through surface runoff and subsurface drainage. These diffuse emissions depend on land use, soil properties, hydrological conditions, and nutrient availability. Unlike WWTP effluent and cross-border inflows, ANIMO emissions are not associated with individual incoming water flows in the Ribasim network. Instead, the calculated nutrient loads are assigned directly to model basins as mass loads.

#### Source data

The ANIMO model provides nitrogen and phosphorus emissions from agricultural and natural areas. The calculations are based on hydrological response units (HRUs), which represent combinations of land use, soil characteristics, and hydrological conditions. The delivered ANIMO data are stored under:

`ANIMO/aangeleverd`

The conversion also uses LHM 4.3.3 drainage fluxes stored in:

`data/Basisgegevens/Delwaq/ANIMO/interim/LHM_fluxen/LHM_433`

These fluxes are generated by Process_LHM_hydrology.py outside the DVC pipeline and are included as a DVC input. Additional spatial information, including land use and basin geometries, is used to translate the ANIMO results into nutrient loads for the Ribasim schematisation.

#### Coupling approach

The ANIMO results are aggregated into representative nutrient concentrations for combinations of discharge class and land-use type. These concentrations are combined with the corresponding LHM drainage fluxes to calculate nutrient loads. The loads are subsequently aggregated to the spatial units of the surface-water model, resulting in nitrogen and phosphorus loads (g/s) for Ribasim Basin nodes.

In the current workflow, get_basin_polygons.py extracts the basin shapefile required by ANIMO_coupling_delwaq.py from the Ribasim schematisation.

### Emission Registry (other emissions)

The Emission Registry (Emissieregistratie, ER) provides information on emissions of pollutants from various activities and sectors in the Netherlands, including industry, energy production, agriculture, transport, and urban activities. For the LWKM, the Emission Registry is used to represent nitrogen and phosphorus emissions that are not already included through the other three data sources. The selected emission categories include:

- Atmospheric deposition directly onto surface water.
- Greenhouse horticulture.
- Runoff from paved surfaces.
- Stormwater sewer discharges.
- Direct fertliser deposition into ditches.
- Other emissions, including industry, traffic, and shipping.

Emissions already represented through ANIMO, Z-info, or IM are excluded to prevent double counting.

#### Source data

Emission data are obtained from [Emissieregistratie](https://www.emissieregistratie.nl). The database contains annual emission loads for a wide range of pollutants and emission activities. For the DELWAQ workflow, the relevant nitrogen and phosphorus emissions to surface water are selected. The documented export used by the current workflow is:

`Emissieregistratie/aangeleverd/ER_DataExport-2026-09-16-103931.xlsx`

Since 2019, the export provides annual emission loads. For earlier periods, data are available at five-year intervals, including 2015, 2010, and 2005. Missing annual values therefore require additional processing.

Two supplementary datasets are used:

- `Emissies_per_jaar_buiten_ER.csv`, containing annual emission estimates used in an earlier LWKM implementation to supplement years without reported data - Obtained through internal inquiry, exact origins unclear.
- `OverigeEmissies_bedrijven_2024_01_24.csv`, containing additional industrial emission data - Obtained through a separate request to the Emission Registry.


#### Coupling approach

The reported annual emission loads are converted into daily mass loads that are constant throughout the year. Where annual data are missing, the supplementary datasets and/or interpolation procedures are used to estimate the intermediate years. The resulting temporal distribution is an approximation, since not all emission categories can realistically be assumed to have constant emissions throughout the year. All emissions are provided at the aggregation level of GAF90 polygons:

`Emissieregistratie/aangeleverd/gaf_90.shp`

The GAF90 polygons are spatially intersected with the basin geometries of the configured Ribasim model. The overlap calculation is implemented in ER_GAF_fractions_func.py. Emission loads are distributed over the intersecting basins according to their proportional area overlap. This assumes that emissions are distributed uniformly within each GAF90 area, which introduces uncertainty for spatially concentrated emission sources. This results in nitrogen and phosphorus loads (g/s) for Ribasim Basin nodes.

The frac_bergend setting determines the proportion of the emissions assigned to the storage node of a basin. The remaining fraction is assigned to its through-flow node, which occupies the same space. Currently, frac_bergend is set to 0.5.


### Fraction conversions

The four water-quality data sources do not all provide the parameters DELWAQ
needs directly. For each input parameter, the workflow uses the highest-priority
available measurement or estimate below (#1 is preferred). Estimates based on
fractions of total nitrogen or phosphorus are the least precise; these fractions
are based on expert knowledge.

| Priority | Nitrate (NO3) | Ammonium (NH4) | Organic nitrogen (OON) | Orthophosphate (PO4) | Adsorbed phosphate (AAP) | Organic phosphorus (OOP) |
|:---------|:--------------|:---------------|:-----------------------|:---------------------|:-------------------------|:-------------------------|
| 1 | NO3 | NH4 | NKj - NH4 | PO4 | 0.75 * (Ptot - PO4) | 0.25 * (Ptot - PO4) |
| 2 | sNO3NO2 | 0.8 * NKj | 0.2 * NKj | 0.5 * Ptot | 0.4 * Ptot | 0.1 * Ptot |
| 3 | NOx | 0.1 * Ntot | 0.1 * Ntot | — | — | — |
| 4 | 0.8 * Ntot | — | — | — | — | — |

The source datasets provide these species:

- **Z-info/IM:** `NKj`, `NO3`, `NOx`, `sNO3NO2`, `Ntot`, `PO4`, and `Ptot`.
- **ANIMO:** `NO3`, `NH4`, `Norg`, `PO4`, and `Porg` (OOP); no adsorbed
  phosphate emissions are provided.
- **ER:** `Ntot` and `Ptot`.

### DELWAQ process definition

Notebook [`03_generate_delwaq.py`](./03_generate_delwaq.py) can prepare DELWAQ
with process definitions in addition to the standard fraction calculations.
Set `wq_processes = true` in the `[parameters]` section of `config.toml` to
enable this option. The notebook copies the process input files from
`data/Basisgegevens/Delwaq/ProcessInput` into the generated DELWAQ `include`
directory and adds the average water depth per DELWAQ segment to
`B7_parameters.inc`. It calculates depth from Ribasim's basin water levels and
the minimum profile levels, then averages it over time. With the current
`wq_processes = false` setting, these process inputs are not included.

The process definition includes:

- Nitrification and denitrification of nitrogen.
- Phosphate adsorption to suspended solids.
- Settling and resuspension of organically bound nitrogen and phosphorus.
- Mineralization of organic matter in the water and sediment.

Processes for light availability, algal nutrient uptake, and oxygen have also
been added to support evaluation of a possible primary-production (algal growth)
extension. They can help assess whether internal fluxes and simulated algae and
oxygen concentrations remain within realistic ranges. Further detail on the
substances and process parameterization can be added later.

## Preparing, checking, and combining source data

[`01_prepare_and_verify_inputs.py`](./01_prepare_and_verify_inputs.py) reads the
source outputs and performs the shared preparation:

- It can run the source-data conversion scripts when their outputs need to be
  generated.
- It verifies ANIMO and ER mass loads against the basin polygons.
- For Z-info and IM separately, it removes invalid concentration and node
  values, interpolates concentrations and flow rates to the daily time grid,
  calculates daily boundary mass loads, and verifies the data against the
  boundary nodes and links.
- It combines Z-info and IM only after their separate processing and
  verification. ANIMO and ER are likewise combined after separate
  verification.
- It writes prepared Parquet data for the model-building step.

Input verification plots show the temporal and spatial variation in the input data after coupling (i.e. what is passed to DELWAQ as emissions). Currently these plots are only available by running the notebooks.

## From prepared data to DELWAQ results

The stages run in this order:

| Step | Script | What it does |
|:-----|:-------|:-------------|
| 1 | [`00_copy_lhm_run.py`](./00_copy_lhm_run.py) | Copies the coupled LHM run to a working directory, replacing any earlier copy. |
| 2 | [`ANIMO_to_delwaq/get_basin_polygons.py`](./ANIMO_to_delwaq/get_basin_polygons.py) | Prepares the basin polygon shapefile consumed by the ANIMO conversion. |
| 3 | [`01_prepare_and_verify_inputs.py`](./01_prepare_and_verify_inputs.py) | Converts as needed, prepares, verifies, and combines source data. Optionally creates verification plots. |
| 4 | [`02_build_delwaq_model.py`](./02_build_delwaq_model.py) | Assigns combined ANIMO/ER loads to `model.basin.mass_load` and combined IM/Z-info concentrations to `model.flow_boundary.concentration`; writes the updated model TOML. |
| 5 | [`03_generate_delwaq.py`](./03_generate_delwaq.py) | Generates DELWAQ input files in the model's `delwaq_all_sources` directory. |
| 6 | [`04_run_delwaq.py`](./04_run_delwaq.py) | Runs DELWAQ and parses its output. |

The scripts communicate through prepared Parquet files in
`data/Rijkswaterstaat/runs/lhm_coupled_delwaq/delwaq_input/`.

`04_run_delwaq.py` runs DELWAQ with `run_delwaq` and parses the results with
`parse`, which assigns DELWAQ segment concentrations to Ribasim basin nodes.
With `to_input=True`, parsed results are also written per basin node. The
`plot_fraction` helper can plot concentrations for a selected basin node.
Nutrients available only from DELWAQ are added to the core results in
`results/concentration.nc`; the core tracers remain the tracers from Ribasim.
The related library functions are `ribasim_nl.delwaq.generate_delwaq`,
`ribasim_nl.delwaq.run_and_parse_delwaq`, and
`ribasim_nl.delwaq.add_delwaq_substances`.

The DELWAQ simulation period is set in the generated input. The workflow's
`05_visualise_delwaq_results.py` is currently not part of the DVC stage; it is a template
for post-processing an existing DELWAQ run.

## Configuration and prerequisites

[`config.toml`](./config.toml) sets:

- `run_toml_path`: the coupled Ribasim model run to copy.
- `toml_path`: the copied model that the workflow modifies and adds results to.

The copy step replaces an earlier copy. The preparation, build, run, and source
conversion scripts use the model configured by `toml_path`. If you change the
configured model, rerun the basin-polygon step so the ANIMO conversion uses
polygons for that model. Make a fresh copy before rerunning
`02_build_delwaq_model.py`, because it adds concentrations to the model.

The workflow requires a Ribasim model with results. Get the coupled run with:

```powershell
pixi run dvc pull run_lhm_coupled
```

If results are not already included in the downloaded model, run the Ribasim
CLI:

```text
<path_to_ribasim.exe> <path_to_lhm.toml>
```

DELWAQ requires a Delft3D installation. Set `D3D_HOME` in the repository's
`.env` file to the installation root, the directory containing `bin`. The
[DELWAQ version used by reproductions](https://ribasim.nl/dev/index.html#sec-delwaq-version)
documentation describes where to obtain it. Ribasim calls
`bin/run_delwaq.bat` on Windows and `bin/run_delwaq.sh` on Linux.

## Running with DVC

The `delwaq` stage in `dvc.yaml` runs the six steps above. Pipeline
reproductions run this stage because the model viewer uses its concentrations
through `export_webmap`.

Run only the DELWAQ stage (pulling its run and input data as needed):

```powershell
pixi run dvc repro --pull --single-item delwaq
```

To get the stage results without running DELWAQ:

```powershell
pixi run dvc pull delwaq
```

The DVC stage reads and writes:

| Path | Content | DVC status |
|:-----|:--------|:-----------|
| `data/Rijkswaterstaat/runs/lhm_coupled` | Coupled model run | Output of `run_lhm_coupled` |
| `data/Basisgegevens/Delwaq/<source>/aangeleverd` | Delivered source data; only files read by the scripts are tracked | Inputs, `.dvc` files |
| `data/Basisgegevens/Delwaq/ANIMO/interim/LHM_fluxen/LHM_433` | LHM 4.3.3 drainage fluxes, prepared outside the pipeline | Input, `.dvc` file |
| `data/Basisgegevens/Delwaq/<source>/output` | Loads and concentrations per source | Output, not cached |
| `data/Basisgegevens/Delwaq/ANIMO/aangeleverd/shapes/lhm_coupled_delwaq` | Basin polygons | Output, not cached |
| `data/Rijkswaterstaat/runs/lhm_coupled_delwaq` | Model copy, emissions, DELWAQ input, and DELWAQ nutrients added to `results/concentration.nc` | Output |
| `data/Basisgegevens/Delwaq/<source>/figures` and `interim` | Figures and other intermediate files | Not tracked as stage outputs |

To add or replace an input file, add it with `pixi run dvc add <file>`, list it
in the stage's `deps` in `dvc.yaml`, and push it with `pixi run dvc push`.

A two-year run has historically taken about 20 minutes on a Linux workstation
and nearly two hours on a Windows laptop. The output is about 8 GB. Approximate
step timings from a Linux run:

| Step | Time |
|:-----|:-----|
| Copy coupled run | Seconds |
| Prepare basin polygons | 2 minutes |
| Prepare and verify inputs | 5 minutes |
| Build DELWAQ model | 1 minute |
| Generate DELWAQ input | 3 minutes |
| Run DELWAQ and parse | 10 minutes (about 9 for DELWAQ, 1 for parsing) |

Actual timings depend on the machine and run period.

## Running scripts manually and inspecting results

Run the scripts in the order shown in
[From prepared data to DELWAQ results](#from-prepared-data-to-delwaq-results),
using the active Pixi environment. The basin polygon step must be rerun when
the configured model changes. `05_visualise_delwaq_results.py` only reads an
existing DELWAQ run; by default it uses the configured model's
`delwaq_all_sources` directory. Set `OUTPUT_PATH_OVERRIDE` in that script to a
copied model's result directory when inspecting results outside the repository.

To test a change to generated DELWAQ input, such as `delwaq.inp` or files in
`include`, run `03_generate_delwaq.py`, edit files in `delwaq_all_sources`, and
then run `04_run_delwaq.py`. The next generation overwrites generated files,
and the DVC stage always runs the generated input. Put any change that should
persist in the code that generates the input.

## Related documentation

- [DVC pipeline](../../dvc.yaml) — stage dependencies, commands, and outputs.
