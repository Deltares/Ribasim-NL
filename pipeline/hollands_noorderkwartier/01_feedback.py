"""Parameterisation of water board: Hollands Noorderkwartier."""

import ribasim_nl.ribasim_parametrization as ribasim_param
from ribasim import Node
from ribasim.nodes import level_boundary, pump, tabulated_rating_curve
from ribasim_nl.split_basins import NodeMetaCache, SplitBasins
from ribasim_nl.workflow import UNKNOWN_STREEFPEIL, WaterBoardPaths, process_feedback_form
from shapely import Point

from ribasim_nl import CloudStorage

AANVOER_CONDITIONS: bool = True
MIXED_CONDITIONS: bool = True

if MIXED_CONDITIONS and not AANVOER_CONDITIONS:
    AANVOER_CONDITIONS = True

# model settings
waterschap = "HollandsNoorderkwartier"
base_model_versie = "2024_12_0"

# connect with the GoodCloud
cloud = CloudStorage()

paths = WaterBoardPaths(cloud, waterschap, base_model_versie)
splitted_basin_3_path = cloud.joinpath(waterschap, "verwerkt/Splitting_basins/Opgeknipte_basin_3.gpkg")
splitted_basin_1800_path = cloud.joinpath(waterschap, "verwerkt/Splitting_basins/Opgeknipte_basin_1800-01.gpkg")
splitted_basin_2080_path = cloud.joinpath(waterschap, "verwerkt/Splitting_basins/Opgeknipte_basin_2080-09.gpkg")

default_level = 0.42 if AANVOER_CONDITIONS else -0.42  # default LevelBoundary level

# process the feedback form and load the model
ribasim_model = process_feedback_form(paths)
# nodes and links are referred to by their key, see docs/dev/node-keys.qmd
n = ribasim_model.node_id

# check basin area
ribasim_param.validate_basin_area(ribasim_model)

# check streefpeilen at manning nodes
ribasim_param.validate_manning_basins(ribasim_model)

# model specific tweaks
# change unknown streefpeilen to a default streefpeil
assert ribasim_model.basin.area.df is not None
ribasim_model.basin.area.df.loc[
    ribasim_model.basin.area.df["meta_streefpeil"] == "Onbekend streefpeil", "meta_streefpeil"
] = str(UNKNOWN_STREEFPEIL)
ribasim_model.basin.area.df.loc[ribasim_model.basin.area.df["meta_streefpeil"] == -9.999, "meta_streefpeil"] = str(
    UNKNOWN_STREEFPEIL
)

# add spui Schermerboezem Den Helder (near gemaal Helsdeur)
level_boundary_node = ribasim_model.level_boundary.add(
    Node(geometry=Point(114728, 551405)), [level_boundary.Static(level=[default_level])]
)
tabulated_rating_curve_node = ribasim_model.tabulated_rating_curve.add(
    Node(geometry=Point(114698, 551327)),
    [tabulated_rating_curve.Static(level=[0.0, 0.1234], flow_rate=[0.0, 0.1234])],
)
ribasim_model.link.add(ribasim_model.basin[n("peilgebied_1000-01")], tabulated_rating_curve_node)
ribasim_model.link.add(tabulated_rating_curve_node, level_boundary_node)

# add hevel near Andijk
level_boundary_node = ribasim_model.level_boundary.add(
    Node(geometry=Point(141549, 529097)), [level_boundary.Static(level=[default_level])]
)
tabulated_rating_curve_node = ribasim_model.tabulated_rating_curve.add(
    Node(geometry=Point(141591, 529071)),
    [tabulated_rating_curve.Static(level=[0.0, 0.1234], flow_rate=[0.0, 0.1234])],
)
ribasim_model.link.add(level_boundary_node, tabulated_rating_curve_node)
ribasim_model.link.add(tabulated_rating_curve_node, ribasim_model.basin[n("peilgebied_6770-03")])

# add hevel near stedelijk gebied ARK-NZK
level_boundary_node = ribasim_model.level_boundary.add(
    Node(geometry=Point(113959, 493654)), [level_boundary.Static(level=[default_level])]
)
tabulated_rating_curve_node = ribasim_model.tabulated_rating_curve.add(
    Node(geometry=Point(113933, 493655)),
    [tabulated_rating_curve.Static(level=[0.0, 0.1234], flow_rate=[0.0, 0.1234])],
)
ribasim_model.link.add(level_boundary_node, tabulated_rating_curve_node)
ribasim_model.link.add(tabulated_rating_curve_node, ribasim_model.basin[n("peilgebied_04590-03")])

# add hevel near stedelijk gebied ARK-NZK
level_boundary_node = ribasim_model.level_boundary.add(
    Node(geometry=Point(109989, 494265)), [level_boundary.Static(level=[default_level])]
)
tabulated_rating_curve_node = ribasim_model.tabulated_rating_curve.add(
    Node(geometry=Point(110059, 494258)),
    [tabulated_rating_curve.Static(level=[0.0, 0.1234], flow_rate=[0.0, 0.1234])],
)
ribasim_model.link.add(level_boundary_node, tabulated_rating_curve_node)
ribasim_model.link.add(tabulated_rating_curve_node, ribasim_model.basin[n("peilgebied_04580-01")])

# add gemaal and LB at boezemgemaal Monnickendam. Zowel af- als aanvoer. Dit blok: aanvoer
level_boundary_node = ribasim_model.level_boundary.add(
    Node(geometry=Point(131027, 497603)), [level_boundary.Static(level=[default_level])]
)
pump_node = ribasim_model.pump.add(Node(geometry=Point(130877, 497615)), [pump.Static(flow_rate=[20])])
ribasim_model.link.add(level_boundary_node, pump_node)
ribasim_model.link.add(pump_node, ribasim_model.basin[n("peilgebied_1000-01")])

# add gemaal and LB at boezemgemaal Monnickendam. Zowel af- als aanvoer. Dit blok: afvoer
level_boundary_node = ribasim_model.level_boundary.add(
    Node(geometry=Point(131027, 497613)), [level_boundary.Static(level=[default_level])]
)
pump_node = ribasim_model.pump.add(Node(geometry=Point(130877, 497625)), [pump.Static(flow_rate=[20])])
ribasim_model.link.add(ribasim_model.basin[n("peilgebied_1000-01")], pump_node)
ribasim_model.link.add(pump_node, level_boundary_node)

# add gemaal and LB at Waterlandseboezem .
level_boundary_node = ribasim_model.level_boundary.add(
    Node(geometry=Point(132115, 495290)), [level_boundary.Static(level=[default_level])]
)
pump_node = ribasim_model.pump.add(Node(geometry=Point(132040, 495282)), [pump.Static(flow_rate=[10])])
ribasim_model.link.add(ribasim_model.basin[n("peilgebied_5170-2")], pump_node)
ribasim_model.link.add(pump_node, level_boundary_node)

# add hevelat Schermersluis (ARK-NZK --> boezem)
level_boundary_node = ribasim_model.level_boundary.add(
    Node(geometry=Point(111930, 494827)), [level_boundary.Static(level=[default_level])]
)
tabulated_rating_curve_node = ribasim_model.tabulated_rating_curve.add(
    Node(geometry=Point(111934, 494910)),
    [tabulated_rating_curve.Static(level=[0.0, 0.1234], flow_rate=[0.0, 0.1234])],
)
ribasim_model.link.add(level_boundary_node, tabulated_rating_curve_node)
ribasim_model.link.add(tabulated_rating_curve_node, ribasim_model.basin[n("peilgebied_1000-01")])

ribasim_model.merge_basins(
    node_id=n("peilgebied_6780-02"), to_node_id=n("peilgebied_6700-33"), are_connected=False
)  # klein snippertje vlakbij IJsselmeer
ribasim_model.merge_basins(
    node_id=n("peilgebied_6010-1"), to_node_id=n("peilgebied_6130A-14")
)  # klein snippertje vlakbij Markermeer
ribasim_model.merge_basins(node_id=n("peilgebied_5500-1"), to_node_id=n("peilgebied_5170-2"))  # klein snippertje
ribasim_model.merge_basins(
    node_id=n("peilgebied_5401-1"), to_node_id=n("peilgebied_1000-01")
)  # klein snippertje in boezem
ribasim_model.merge_basins(
    node_id=n("peilgebied_04804-01"), to_node_id=n("peilgebied_04801-01")
)  # klein gebiedje in enclave peilgebied
ribasim_model.merge_basins(
    node_id=n("peilgebied_03350-01"), to_node_id=n("peilgebied_1000-01")
)  # klein gebiedje vlakbij boezem
ribasim_model.merge_basins(
    node_id=n("peilgebied_04640-01"), to_node_id=n("peilgebied_1000-01")
)  # klein gebiedje in boezem
ribasim_model.merge_basins(
    node_id=n("peilgebied_2040-2030-04"), to_node_id=n("peilgebied_2754 A")
)  # klein gebiedje in duinen
ribasim_model.merge_basins(node_id=n("peilgebied_5841-2"), to_node_id=n("peilgebied_5841-6"))  # convergence
ribasim_model.merge_basins(node_id=n("peilgebied_04952-01"), to_node_id=n("peilgebied_1000-01"))  # convergence
ribasim_model.merge_basins(node_id=n("peilgebied_5170-8"), to_node_id=n("peilgebied_5170-2"))  # convergence


# convert all boundary nodes to LevelBoundaries
ribasim_param.Terminals_to_LevelBoundaries(ribasim_model=ribasim_model, default_level=default_level)  # clean
ribasim_param.FlowBoundaries_to_LevelBoundaries(ribasim_model=ribasim_model, default_level=default_level)

# add outlet
ribasim_param.add_outlets(ribasim_model)

ribasim_param.clean_tables(ribasim_model, waterschap)

# split the Schermerboezem to improve model convergence, and the boezem of the Kanaal Omval-Kolhorn alike, so that the
# water of both meets a similar resistance on the way to the pumping stations, see #1127; split the Amstelmeerboezem
# into the Amstelmeer and its canals, so that the water of each canal goes its own way, see #1156
node_cache = NodeMetaCache(ribasim_model)
for splitted_basin_path, basin_id in zip(
    [splitted_basin_3_path, splitted_basin_1800_path, splitted_basin_2080_path],
    [n("peilgebied_1000-01"), n("peilgebied_1800-01"), n("peilgebied_2080-09")],
    strict=True,
):
    splitter = SplitBasins(
        model=ribasim_model, splitted_basin_path=splitted_basin_path, basin_node_id_to_split=basin_id
    )
    ribasim_model = splitter.run()
node_cache.set_meta_categorie(ribasim_model)
ribasim_model.write(paths.model_dir("feedback") / "ribasim.toml")
del node_cache
