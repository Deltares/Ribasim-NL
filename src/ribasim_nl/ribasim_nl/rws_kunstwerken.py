"""Read the properties of Rijkswaterstaat structures (kunstwerken) from their Excel sheets.

A sheet has `Eigenschap` (property) and `Waarde` (value) columns, with general properties in the first
rows, optionally followed by tables like a Q(h) or QQ relation, DiscreteControl thresholds or a FlowDemand.

A structure with `Type sturing` DiscreteControl switches between the control states aanvoer (supply) and afvoer
(drainage), with the flow rates `Aanvoer Capaciteit (m3/s)` and `Afvoer Capaciteit (m3/s)`. It is in the afvoer
state while the level of the listened Basin is above the thresholds, and in the aanvoer state while it is below
them. The `Toestand (control_state)` column of the thresholds names the function of the structure, and does not
change this. A pump that supplies a canal therefore pumps while the canal is below its thresholds. With
`Meetlocatiecode aftrek` the structure switches on the level difference with that Basin, rather than on a level, and
with `Meetlocatievariabele` flow_rate on the flow rate of the connector node of the `Meetlocatiecode`. Both refer to
a node by its key, see `ribasim_nl.keys`.

A second `Meetlocatiecode`, with `Meetlocatievariabele` flow_rate, limits the control to a range of a flow rate, like the
Volkeraksluizen, which supply the Volkerak only while the Rhine at Lobith carries between 1000 and 3500 m3/s. The
thresholds are then in a table per variable, `Toestand (control_state level)` and `Toestand (control_state flow)`, and
outside the range between the lower and the upper bound of the latter the structure is in the other control state, see
`discrete_control_tables`.

A `LinearResistance` is open water that flows both ways, with the `Weerstand` (s/m2) and the `Maximale capaciteit`
(m3/s) of its sheet, like the Brouwerssluis.

A structure in `PARALLEL_KWK` is next to another structure, between the same Basins, so it has no place of its own in
the network. `5_model_netwerk` leaves it out, and `6_model_sturing` adds it.

A storm surge barrier between two Basins is open water, see `open_storm_surge_barriers`. `5_model_netwerk` makes it a
ManningResistance, and `6_model_sturing` checks that its sheet says so, without control.
"""

from collections.abc import Iterable, Mapping
from typing import Any, Literal, NamedTuple, cast

import geopandas as gpd
import numpy as np
import pandas as pd
import shapely
import shapely.ops
from ribasim.nodes import discrete_control, flow_demand, linear_resistance, outlet, pump, tabulated_rating_curve
from shapely.geometry import LineString, Point

from ribasim_nl.keys import NodeKey
from ribasim_nl.model import Model
from ribasim_nl.network import Network
from ribasim_nl.validation import CONNECTOR_NODE_TYPES, flow_demand_held_levels

UPSTREAM_LEVEL = "Streefpeil bovenstrooms (m +NAP)"
MAX_FLOW_RATE = "Maximale capaciteit (m3/s)"
RESISTANCE = "Weerstand"
FLOW_KWARGS = {
    "Capaciteit (m3/s)": "flow_rate",
    "Minimale capaciteit (m3/s)": "min_flow_rate",
    MAX_FLOW_RATE: "max_flow_rate",
    UPSTREAM_LEVEL: "min_upstream_level",
    "Streefpeil benedenstrooms (m +NAP)": "max_downstream_level",
}
CONTROL_STATES = {"aanvoer": "Aanvoer Capaciteit (m3/s)", "afvoer": "Afvoer Capaciteit (m3/s)"}
CONTROL_TABLE = "Toestand (control_state)"
# `Meetlocatievariabele` values of a DiscreteControl, and their name in the header of their own thresholds table
LISTEN_VARIABLES = {"level": "level", "flow_rate": "flow"}
VARIABLE_CONTROL_TABLES = {variable: f"Toestand (control_state {name})" for variable, name in LISTEN_VARIABLES.items()}
FLOW_DEMAND_TABLE = "FlowDemand (m3/s)"
TABLE_HEADERS = {
    CONTROL_TABLE,
    *VARIABLE_CONTROL_TABLES.values(),
    FLOW_DEMAND_TABLE,
    "QQ relatie",
    "Q(h) relatie",
    "QHQ relatie",
    "PidControl",
}
# The Basin of which the level is subtracted from that of the Meetlocatiecode, in a DiscreteControl on a difference
SUBTRACT_PROPERTY = "Meetlocatiecode aftrek"
# The node that is listened to and its variable, which come in pairs, see `listen_locations`
LISTEN_PROPERTIES = ("Meetlocatiecode", "Meetlocatievariabele")
# properties that are read, and so cannot have conflicting duplicates in a sheet
USED_PROPERTIES = {
    *FLOW_KWARGS,
    *CONTROL_STATES.values(),
    "Ribasim type",
    "Kunstwerkcode",
    SUBTRACT_PROPERTY,
    "Type sturing",
    "FlowDemand",
    RESISTANCE,
}
# `Type sturing` values without a control node
LOCAL_CONTROL = {"lokaal", "geen"}
# Node types between Basins that do not control the flow, so a DiscreteControl may listen across them
FREE_FLOW_NODE_TYPES = {"Basin", "ManningResistance", "LinearResistance", "Junction"}
YES_NO = {"ja": True, "nee": False}
# The NIS `soort` of a storm surge barrier, see `open_storm_surge_barriers`
STORM_SURGE_BARRIER = "Stormvloedkeringen"


class ParallelKwk(NamedTuple):
    """A structure next to the structure with code `main`, flowing the other way with `reverse`, at `offset` or `xy`.

    With `downstream_network_xy`, the link out of it starts along the network from the network node there. It then
    shares the route of the main structure from where their channels meet, so a Junction there combines the flow of
    both, as is measured upstream of a weir with a lock next to it. `8b_update_bc` keeps such an observed Junction as it
    is, and routes the other links.

    With `chamber`, the network nodes at both ends of its lock chamber. The network has a gap there, since it is clipped
    to the Basin areas, which leave out the chamber, so `main_route` bridges it.

    With `channel`, the water that the network lacks on the way to it: a network node, and points from there along the
    water. `main_route` adds a line through them to the structure, so its link is routed along that water.

    Network nodes are given by their location, see `network_node`, since their IDs change when the network does.
    """

    main: str
    reverse: bool = False
    offset: float = 30.0  # m
    xy: tuple[float, float] | None = None
    downstream_network_xy: tuple[float, float] | None = None
    chamber: tuple[tuple[float, float], tuple[float, float]] | None = None
    channel: tuple[tuple[float, float], ...] | None = None


# The structures of a complex that is one place in the network, by their code
PARALLEL_KWK = {
    "14E-001-27": ParallelKwk("14E-001-33"),  # Gemaal Den Oever, next to the Stevinsluizen
    "37C-001-01": ParallelKwk("37C-350-09", xy=(62091.0, 426984.0)),  # Goereese sluis, next to the Haringvlietsluizen
    "20A-001-04": ParallelKwk("20A-001-02", reverse=True),  # Krabbersgatsluis, supply of the Markermeer
    "20D-001-04": ParallelKwk("20D-001-08", reverse=True),  # Houtribsluizen, supply of the Markermeer
    # The locks and fish passages next to the weirs of the Nederrijn and the Lek, in their own channels, see #996
    # The network has a gap at Sluis Hagestein, which is placed 33 m from the NIS location to be within 100 m of the
    # network upstream of it, so `8b_update_bc` routes the link towards it
    # Sluis Hagestein
    "38F-001-02": ParallelKwk("38F-001-01", xy=(137650.0, 444919.0), downstream_network_xy=(137568.0, 445037.0)),
    "39B-003-01": ParallelKwk("39B-003-02", xy=(156499.0, 443114.0)),  # Sluis Amerongen
    # Sluis Driel
    "40A-004-01": ParallelKwk("40A-004-02", xy=(183700.0, 442130.0), downstream_network_xy=(183698.0, 442129.0)),
    # The locks and the fish passage next to the weirs of the Maas, in their own channels, at their NIS location, see
    # #1011. The fish passage of Linne is placed on its channel, 63 m north of the bridge over it in NIS. The series
    # Lith measures the whole Maas, so the link out of its lock joins that of the weir where their channels meet.
    "61F-004-02": ParallelKwk("61F-004-01", xy=(176846.0, 320008.0)),  # Sluis Borgharen
    "58D-353-03": ParallelKwk("58D-353-01", xy=(192413.0, 353227.0)),  # Vistrap Linne
    # Sluis Roermond
    "58D-350-01": ParallelKwk(
        "58D-354-01", xy=(196500.0, 358250.0), chamber=((196524.0, 358117.0), (196469.0, 358387.0))
    ),
    "58E-350-01": ParallelKwk("58E-350-04", xy=(205579.0, 370472.0)),  # Sluis Belfeld
    # Sluis Sambeek
    "46D-350-01": ParallelKwk(
        "46D-350-04", xy=(196224.0, 405947.0), chamber=((196331.0, 405887.0), (196091.0, 406023.0))
    ),
    "45F-001-01": ParallelKwk("45F-001-02", xy=(179267.0, 420087.0)),  # Sluis Grave
    # Sluis Lith
    "45B-351-03": ParallelKwk(
        "45B-351-02",
        xy=(159614.0, 424475.0),
        downstream_network_xy=(159505.0, 424463.0),
        chamber=((159719.0, 424490.0), (159505.0, 424463.0)),
    ),
    "46A-001-01": ParallelKwk("46A-001-06"),  # Schutsluis Heumen, next to the Keersluis
    "46A-001-02": ParallelKwk("46A-001-06", reverse=True, offset=-30.0),  # Gemaal Heumen, from the canal to the Maas
    # Dunea pumps Maas water to the Waal side of the Wilhelminasluis, see #979
    "Brakel, Maaswaterbel": ParallelKwk("44F-002-01", reverse=True, xy=(131922.0, 423045.0)),
    # The structures of the Amsterdam-Rijnkanaal and the Noordzeekanaal in their own channels, at their NIS location, see
    # #973. The link of the spuisluis of IJmuiden to the sea joins that of the gemaal where their channels meet.
    # Spuisluis IJmuiden
    "25A-001-16": ParallelKwk("25A-001-09", xy=(101627.0, 498352.0), downstream_network_xy=(101603.0, 498351.0)),
    "39B-002-01": ParallelKwk("39B-002-02", xy=(150388.0, 442145.0)),  # Prs. Irenesluis-Doorspoeling
    "39D-001-01": ParallelKwk("39D-001-02", xy=(159593.0, 434770.0)),  # Pr. Bernhardsluis-omloopriool
    # Gemaal Kreekrak pumps from the Zoommeer to the Antwerp canal pool, which the Kreekraksluizen drain, see #1037. Its
    # water comes from the east lock chamber, through the Uitlaatwerk Kreekraksluis next to it, and along the
    # Zuidervoorhaven east of the canal, which the network lacks.
    "49D-400-01": ParallelKwk(
        "49D-350-02",
        reverse=True,
        xy=(75048.0, 383505.0),
        channel=(
            (74705.0, 384826.0),  # the network node at the south end of the east lock chamber
            (74775.0, 384850.0),  # Uitlaatwerk Kreekraksluis
            (74850.0, 384850.0),
            (75150.0, 384600.0),
            (75150.0, 383950.0),
        ),
    ),
}


# The distance within which a location of `ParallelKwk` is that of a network node. The network nodes of `PARALLEL_KWK`
# are given in whole metres, and their nearest other network node is at least 3.9 m away
NETWORK_NODE_TOLERANCE = 1.0  # m

# Per Basin, by its key, an area beyond its basin area in which its links are routed, see
# `ribasim_nl.flow_paths.rebuild_rws_junction_trees`. The Pr. Bernhardsluis and its omloopriool take water from the Waal
# at Tiel, along the canal, to the locks 1.4 km from the Waal in the area of the Amsterdam-Rijnkanaal. The gemalen and
# inlaten of Hollands Noorderkwartier at Den Oever are on the canal from the Zuiderhaven of the IJsselmeer to the
# Den Oeversche Vaart, see #1061.
ROUTING_AREAS = {
    NodeKey("Rijkswaterstaat", "Waal@3"): shapely.box(159400.0, 433200.0, 160300.0, 434900.0),
    NodeKey("Rijkswaterstaat", "IJsselmeer@1"): shapely.box(131150.0, 548250.0, 132450.0, 548900.0),
}


def network_node(network: Network, xy: tuple[float, float]) -> int:
    """The ID of the one network node within `NETWORK_NODE_TOLERANCE` of `xy`."""
    distance = network.nodes.distance(Point(xy))
    near = distance.index[distance < NETWORK_NODE_TOLERANCE]
    assert len(near) == 1, f"Expected one network node within {NETWORK_NODE_TOLERANCE} m of {xy}, found {len(near)}"
    return int(near[0])


def main_route(network: Network, structures: Mapping[str, ParallelKwk] = PARALLEL_KWK) -> gpd.GeoDataFrame:
    """The lines of the network, and a line through each lock chamber and channel of `structures` that it lacks.

    Links are routed along these lines, see `ribasim_nl.flow_paths.rebuild_rws_junction_trees`, so they pass
    through the chamber of such a lock, or along the channel to such a structure, rather than straight from the nearest
    line.
    """
    links, nodes = network.links, network.nodes
    lines = []
    for code, structure in structures.items():
        if structure.channel is not None:
            assert structure.xy is not None, f"{code} needs its location at the end of its channel"
            start = cast(Point, nodes.at[network_node(network, structure.channel[0]), "geometry"])
            lines.append(LineString([start, *structure.channel[1:], structure.xy]))
        if structure.chamber is None:
            continue
        node_ids = [network_node(network, xy) for xy in structure.chamber]
        for node_id in node_ids:
            ends = ((links["node_from"] == node_id) | (links["node_to"] == node_id)).sum()
            assert ends == 1, f"Network node {node_id} at the chamber of {code} is not the end of a gap"
        line = LineString([cast(Point, nodes.at[node_id, "geometry"]) for node_id in node_ids])
        assert structure.xy is not None and line.distance(Point(structure.xy)) < 5.0, f"{code} is not in its chamber"
        lines.append(line)
    return pd.concat([links, gpd.GeoDataFrame(geometry=lines, crs=links.crs)], ignore_index=True)


class OpenBarrier(NamedTuple):
    """A storm surge barrier between two Basins, at a network node on their boundary, see `open_storm_surge_barriers`."""

    code: str
    name: str
    node_id: int
    upstream: int  # basin_id
    downstream: int  # basin_id


def open_storm_surge_barriers(kunstwerken: gpd.GeoDataFrame, network: Network) -> list[OpenBarrier]:
    """The storm surge barriers between two Basins, which are open water.

    A storm surge barrier stands open except during storm surges, so between two Basins it is open water: a
    ManningResistance at the network node nearest to it, on their boundary. A ManningResistance cannot border a
    LevelBoundary, so a barrier at the sea keeps its sheet, like the Haringvlietsluizen, which let out the Rhine.

    :param kunstwerken: structures with the NIS `soort`, `code`, `naam` and location, as in `4_kunstwerken`
    :param network: network with the `basin_id` of the Basin areas, see `Network.overlay`
    """
    barriers = kunstwerken[kunstwerken["soort"] == STORM_SURGE_BARRIER]
    nodes = network.nodes
    found = []
    for code, name, point in zip(barriers["code"], barriers["naam"], barriers.geometry, strict=True):
        distance = nodes.distance(point)
        node_id = int(distance.index[int(distance.argmin())])
        upstream, downstream = network.get_upstream_downstream(node_id, "basin_id", max_iters=4)
        if upstream is not None and downstream is not None:
            found.append(OpenBarrier(str(code), str(name), node_id, int(upstream), int(downstream)))
    node_ids = [barrier.node_id for barrier in found]
    assert len(set(node_ids)) == len(node_ids), f"Storm surge barriers at the same network node: {found}"
    return found


def line_along(lines: Iterable[LineString], start: Point, end: Point) -> LineString:
    """The line from `start` to `end` along `lines` that connect end to end, such as waterways of OpenStreetMap."""
    merged = shapely.line_merge(shapely.union_all(list(lines)))
    assert isinstance(merged, LineString), f"Expected lines that connect end to end, got a {merged.geom_type}"
    first, last = merged.project(start), merged.project(end)
    part = shapely.ops.substring(merged, min(first, last), max(first, last))
    assert isinstance(part, LineString) and part.length > 0, f"No line from {start} to {end}"
    coords = list(part.coords) if first < last else list(part.coords)[::-1]
    return shapely.remove_repeated_points(LineString([*start.coords, *coords, *end.coords]))


def read_rating_curve(kwk_df: pd.DataFrame) -> tabulated_rating_curve.Static:
    """Q(h) relation of a structure as TabulatedRatingCurve."""
    qh_df = kwk_df.loc[kwk_df.Eigenschap.to_list().index("Q(h) relatie") + 2 :][["Eigenschap", "Waarde"]].rename(
        columns={"Eigenschap": "level", "Waarde": "flow_rate"}
    )
    qh_df = qh_df.dropna()
    return tabulated_rating_curve.Static(level=qh_df["level"].to_list(), flow_rate=qh_df["flow_rate"].to_list())


def rating_curve_from_bottom(qh: pd.DataFrame, bottom: float) -> tabulated_rating_curve.Static:
    """Rating curve from a table with columns `H` and `Q` that does not reach no flow, which starts at `bottom`."""
    assert qh[["H", "Q"]].notna().all(axis=None), "Missing values in the Q(h) table"
    assert qh["H"].is_monotonic_increasing and qh["H"].is_unique, "H should increase"
    assert qh["Q"].is_monotonic_increasing and qh["Q"].iloc[0] > 0, "Q should be positive and not decrease"
    assert bottom < qh["H"].iloc[0], f"Bottom {bottom} should be below the lowest level {qh['H'].iloc[0]}"
    return tabulated_rating_curve.Static(level=[bottom, *qh["H"]], flow_rate=[0.0, *qh["Q"]])


def read_qq_curve(kwk_df: pd.DataFrame) -> pd.DataFrame:
    """QQ relation of a structure: flow rate as function of a condition flow rate."""
    return kwk_df.loc[kwk_df.Eigenschap.to_list().index("QQ relatie") + 2 :][["Eigenschap", "Waarde"]].rename(
        columns={"Eigenschap": "condition_flow_rate", "Waarde": "flow_rate"}
    )


def _property_rows(kwk_df: pd.DataFrame) -> pd.DataFrame:
    """The `Eigenschap` and `Waarde` of the rows above the first table of a sheet, without empty ones."""
    eigenschap = kwk_df["Eigenschap"]
    # a table starts at a known header, or at the first number in the Eigenschap column
    is_table = eigenschap.isin(TABLE_HEADERS) | eigenschap.map(lambda x: pd.notna(x) and not isinstance(x, str))
    end = int(is_table.to_numpy().argmax()) if is_table.any() else len(kwk_df)
    return kwk_df.iloc[:end][["Eigenschap", "Waarde"]].dropna()


def listen_locations(kwk_df: pd.DataFrame) -> list[tuple[str, Literal["level", "flow_rate"]]]:
    """The keys of the nodes a DiscreteControl listens to, with their `Meetlocatievariabele`, in the order of the sheet.

    A `Meetlocatievariabele` belongs to the `Meetlocatiecode` above it, and is level without it. A pair that is repeated
    counts once. Each variable is listened to at one node.
    """
    locations: list[tuple[str, str]] = []
    for eigenschap, waarde in zip(*_property_rows(kwk_df).to_numpy().T, strict=True):
        if eigenschap == "Meetlocatiecode":
            locations.append((str(waarde), "level"))
        elif eigenschap == "Meetlocatievariabele":
            assert locations, "A Meetlocatievariabele without a Meetlocatiecode above it"
            locations[-1] = (locations[-1][0], str(waarde))
    for _, variable in locations:
        assert variable in LISTEN_VARIABLES, f"Meetlocatievariabele should be one of {list(LISTEN_VARIABLES)}"
    locations = list(dict.fromkeys(locations))
    variables = [variable for _, variable in locations]
    if len(set(variables)) < len(variables):
        raise ValueError(f"Conflicting values for 'Meetlocatiecode', of one variable: {locations}")
    return cast(list[tuple[str, Literal["level", "flow_rate"]]], locations)


def read_kwk_properties(kwk_df: pd.DataFrame) -> pd.Series:
    """General properties of a structure, in the rows above its first table.

    A property can occur twice, as long as the values of the properties that are read agree. The `Meetlocatiecode`
    and `Meetlocatievariabele` are those of the first node that is listened to, see `listen_locations`.
    """
    rows = _property_rows(kwk_df)

    for key, values in rows.groupby("Eigenschap")["Waarde"]:
        if key in USED_PROPERTIES and len(set(values.astype(str))) > 1:
            raise ValueError(f"Conflicting values for {key!r}: {values.to_list()}")
    properties = rows[~rows["Eigenschap"].isin(LISTEN_PROPERTIES)]
    properties = properties.drop_duplicates("Eigenschap", keep="first").set_index("Eigenschap")["Waarde"]
    locations = listen_locations(kwk_df)
    if locations:
        code, variable = locations[0]
        properties["Meetlocatiecode"] = code
        if "Meetlocatievariabele" in set(rows["Eigenschap"]):
            properties["Meetlocatievariabele"] = variable

    if "Kunstwerkcode" in properties:
        properties["Kunstwerkcode"] = str(properties["Kunstwerkcode"])
    return properties


def read_linear_resistance(kwk_properties: pd.Series) -> linear_resistance.Static:
    """Static table of open water that flows both ways, with the `Weerstand` and `Maximale capaciteit` of its sheet."""
    assert RESISTANCE in kwk_properties, f"A LinearResistance needs a {RESISTANCE} (s/m2)"
    resistance = float(kwk_properties[RESISTANCE])
    assert resistance > 0, f"{RESISTANCE} should be positive, not {resistance}"
    max_flow_rate = float(kwk_properties[MAX_FLOW_RATE]) if MAX_FLOW_RATE in kwk_properties else np.nan
    return linear_resistance.Static(resistance=[resistance], max_flow_rate=[max_flow_rate])


def read_flow_kwargs(kwk_properties: pd.Series) -> dict[str, Any]:
    """Flow rates and levels of a structure, as keyword arguments for Outlet or Pump static tables.

    Without `Capaciteit (m3/s)`, a structure without control uses the capacity of the one function it has as flow rate,
    `Afvoer Capaciteit (m3/s)` or `Aanvoer Capaciteit (m3/s)`, like a supply pump. The maximum flow rate is the
    `Maximale capaciteit (m3/s)`, or else the flow rate, so a FlowDemand above the flow rate can raise the flow up to it,
    like the locks of the Oranjesluizen.
    """
    kwk_properties = kwk_properties.copy()
    keys = [key for key in CONTROL_STATES.values() if key in kwk_properties]
    if "Capaciteit (m3/s)" not in kwk_properties and keys:
        capacities = {key: float(kwk_properties[key]) for key in keys}
        assert sum(i > 0 for i in capacities.values()) <= 1, (
            f"Capacities {capacities} without a DiscreteControl that switches between them"
        )
        kwk_properties["Capaciteit (m3/s)"] = max(capacities.values())
    kwargs = kwk_properties.rename(FLOW_KWARGS).to_dict()
    if "flow_rate" in kwargs:
        kwargs["max_flow_rate"] = float(kwargs.get("max_flow_rate", kwargs["flow_rate"]))
        assert kwargs["flow_rate"] <= kwargs["max_flow_rate"], f"Flow rate above the maximum: {kwargs}"
    return {str(k): [v] for k, v in kwargs.items() if k in FLOW_KWARGS.values()}


def read_pump(kwk_properties: pd.Series) -> pump.Static:
    """Static table of a pump."""
    return pump.Static(**read_flow_kwargs(kwk_properties))


def has_discrete_control(kwk_properties: pd.Series) -> bool:
    """Whether the `Type sturing` of a structure is DiscreteControl."""
    control_type = kwk_properties.get("Type sturing", "lokaal")
    assert control_type in {*LOCAL_CONTROL, "DiscreteControl"}, f"Type sturing {control_type!r} not implemented"
    return control_type == "DiscreteControl"


def listen_variable(kwk_properties: pd.Series) -> Literal["level", "flow_rate"]:
    """The `Meetlocatievariabele` of a DiscreteControl: the level of a Basin, or the flow rate of a connector node."""
    variable = kwk_properties.get("Meetlocatievariabele", "level")
    assert variable in LISTEN_VARIABLES, (
        f"Meetlocatievariabele should be one of {list(LISTEN_VARIABLES)}, not {variable!r}"
    )
    return variable


def has_flow_demand(kwk_properties: pd.Series) -> bool:
    """Whether a structure gets a FlowDemand, for instance for the losses of a navigation lock."""
    value = kwk_properties.get("FlowDemand", "nee")
    assert value in YES_NO, f"FlowDemand should be one of {list(YES_NO)}, not {value!r}"
    return YES_NO[value]


def _read_table(kwk_df: pd.DataFrame, header: str, columns: list[str]) -> pd.DataFrame:
    """The rows below `header` in the first columns, until the first empty row."""
    positions = np.flatnonzero(kwk_df["Eigenschap"].to_numpy() == header)
    assert len(positions) == 1, f"Expected one {header!r} table, found {len(positions)}"
    start = int(positions[0]) + 1
    table = kwk_df.iloc[start:, : len(columns)].copy()
    table.columns = columns
    empty = table[columns[0]].isna().to_numpy()
    return table.iloc[: int(empty.argmax()) if empty.any() else len(table)].reset_index(drop=True)


def _times(table: pd.DataFrame) -> pd.Series | None:
    """The dates of a table, if any, as timestamps."""
    if table["time"].isna().all():
        return None
    assert table["time"].notna().all(), "Give a date in all rows, or in none"
    time = pd.to_datetime(table["time"])
    assert time.is_monotonic_increasing and time.is_unique, f"Dates should increase: {time.to_list()}"
    return time


def repeat_yearly(time: pd.Series, starttime: pd.Timestamp, endtime: pd.Timestamp) -> pd.DataFrame:
    """Repeat the dates of a yearly pattern in every year from `starttime` to `endtime`.

    Returns `index`, the row of `time` that each date repeats, and `time`. The years of `time` are ignored, and it
    should span at most one year, without 29 February.
    """
    assert (time.max() - time.min()) <= pd.Timedelta(days=366), "A yearly pattern spans at most one year"
    assert not ((time.dt.month == 2) & (time.dt.day == 29)).any(), "29 February does not repeat yearly"
    # sort by day of the year, so a pattern starting in another month also works
    order = (time.dt.month * 100 + time.dt.day).sort_values(kind="stable").index
    rows = [
        {"index": i, "time": pd.Timestamp(year=year, month=time[i].month, day=time[i].day)}
        for year in range(starttime.year, endtime.year + 1)
        for i in order
    ]
    return pd.DataFrame(rows)


def read_static(
    kwk_df: pd.DataFrame, node_type: str, listen_side: Literal["upstream", "downstream"] | None = None
) -> outlet.Static | pump.Static:
    """Static table of an Outlet or Pump, with the aanvoer and afvoer states if it has DiscreteControl.

    The capacity, levels and minimum capacity hold in both states, the flow rate differs per state. A missing
    aanvoer or afvoer capacity is 0.

    Without allocation, a FlowDemand is a minimum flow also from an empty Basin, so a structure with a FlowDemand
    stops at `Streefpeil bovenstrooms (m +NAP)`, or else at its `Streefpeil (m +NAP)`. `lower_flow_demand_stops` lowers
    this level below a controlled drain of its Basin.

    The levels of a structure with DiscreteControl follow from its level thresholds and `listen_side`, the side of the
    structure where the listened Basin is, rather than from the Streefpeil properties. A structure that drains the
    listened Basin stops at the lowest `threshold_low`, and one that supplies it stops at the highest
    `threshold_high`. This holds the level between the evaluations of the DiscreteControl, also against a FlowDemand.
    If these do not stop a structure with a FlowDemand, it stops at `Streefpeil bovenstrooms (m +NAP)`. So does a drain
    with a FlowDemand in the aanvoer state, below its thresholds, if that is lower, like the flushing of the Bathse
    spuisluis, which goes on below the level above which it drains the Volkerak-Zoommeer.
    """
    kwk_properties = read_kwk_properties(kwk_df)
    table = {"Outlet": outlet.Static, "Pump": pump.Static}[node_type]
    if not has_discrete_control(kwk_properties):
        if (
            has_flow_demand(kwk_properties)
            and UPSTREAM_LEVEL not in kwk_properties
            and "Streefpeil (m +NAP)" in kwk_properties
        ):
            # the Streefpeil of a lock is its upstream level, at which its FlowDemand stops
            kwk_properties = kwk_properties.copy()
            kwk_properties[UPSTREAM_LEVEL] = kwk_properties["Streefpeil (m +NAP)"]
        return table(**read_flow_kwargs(kwk_properties))

    assert "Capaciteit (m3/s)" not in kwk_properties, "Use the aanvoer and afvoer capacities with DiscreteControl"
    # a missing capacity is 0, like the aanvoer of a sluice that only drains
    flow_rate = dict.fromkeys(CONTROL_STATES, 0.0) | {
        state: float(kwk_properties[key]) for state, key in CONTROL_STATES.items() if key in kwk_properties
    }
    assert max(flow_rate.values()) > 0, f"DiscreteControl needs a positive {' or '.join(CONTROL_STATES.values())}"
    max_flow_rate = float(kwk_properties.get("Maximale capaciteit (m3/s)", max(flow_rate.values())))
    assert all(0 <= i <= max_flow_rate for i in flow_rate.values()), f"Flow rates {flow_rate} above {max_flow_rate}"
    kwargs: dict[str, Any] = {
        "control_state": list(flow_rate),
        "flow_rate": list(flow_rate.values()),
        "max_flow_rate": [max_flow_rate] * 2,
    }
    if "Minimale capaciteit (m3/s)" in kwk_properties:
        kwargs["min_flow_rate"] = [float(kwk_properties["Minimale capaciteit (m3/s)"])] * 2

    # a threshold on a level difference or on a flow rate says nothing about the level to stop at
    if SUBTRACT_PROPERTY not in kwk_properties and listen_variable(kwk_properties) == "level":
        thresholds = read_control_thresholds(kwk_df)
        # above the thresholds a structure is in the afvoer state, so it drains an upstream Basin in that state, and it
        # supplies a downstream Basin in the aanvoer state
        if listen_side == "upstream" and flow_rate["afvoer"] > 0:
            stop = thresholds["threshold_low"].min()
            # below the thresholds its FlowDemand goes on down to a lower Streefpeil, like flushing
            demand_stop = (
                float(kwk_properties[UPSTREAM_LEVEL])
                if has_flow_demand(kwk_properties) and UPSTREAM_LEVEL in kwk_properties
                else stop
            )
            kwargs["min_upstream_level"] = [min(stop, demand_stop), stop]
        elif listen_side == "downstream" and flow_rate["aanvoer"] > 0:
            kwargs["max_downstream_level"] = [thresholds["threshold_high"].max()] * 2
    if "min_upstream_level" not in kwargs and has_flow_demand(kwk_properties) and UPSTREAM_LEVEL in kwk_properties:
        kwargs["min_upstream_level"] = [float(kwk_properties[UPSTREAM_LEVEL])] * 2
    return table(**kwargs)


def lower_flow_demand_stops(model: Model) -> pd.DataFrame:
    """Let the structures with a FlowDemand run at every level at which a controlled drain holds their Basin.

    The FlowDemand of a structure, like the losses of a lock, is water that its Basin loses at any level. A controlled
    drain of that Basin, like the spuisluis next to a lock, holds it within the `level_difference_threshold` above the
    min_upstream_level of the drain, see `ribasim_nl.validation.flow_demand_held_levels`. So a structure with a
    FlowDemand stops no higher than that threshold below the drain, rather than at its `Streefpeil`, which is usually
    the target level of its Basin. Returns the structures that are lowered, with their old and new min_upstream_level.
    """
    held = flow_demand_held_levels(model)
    limit = held.groupby("node_id")["held_level"].min() - model.solver.level_difference_threshold
    lowered = held.groupby("node_id")["min_upstream_level"].max().to_frame("old").assign(new=limit)
    lowered = lowered[lowered["old"] > lowered["new"]]
    for node_type in ("Pump", "Outlet"):
        static = model.get_component(node_type).static.df
        if static is None:
            continue
        rows = static["node_id"].isin(lowered.index)
        new = static.loc[rows, "node_id"].map(lowered["new"])
        static.loc[rows, "min_upstream_level"] = static.loc[rows, "min_upstream_level"].clip(upper=new)
    return lowered


def read_control_thresholds(
    kwk_df: pd.DataFrame, variable: Literal["level", "flow_rate"] | None = None
) -> pd.DataFrame:
    """DiscreteControl thresholds of a structure: `control_state`, `threshold_high`, `threshold_low` and `time`.

    Those of the `variable` of a node it listens to, by default the first one, see `listen_locations`. They are in the
    table `Toestand (control_state)`, or with several listened variables in a table per variable, like `Toestand
    (control_state level)`.
    """
    locations = listen_locations(kwk_df)
    if variable is None:
        variable = locations[0][1] if locations else "level"
    headers = set(kwk_df["Eigenschap"].dropna())
    if len(locations) > 1:
        assert CONTROL_TABLE not in headers, f"With several listened variables, give a table per variable: {locations}"
        header = VARIABLE_CONTROL_TABLES[variable]
    else:
        header = CONTROL_TABLE if CONTROL_TABLE in headers else VARIABLE_CONTROL_TABLES[variable]
    table = _read_table(kwk_df, header, ["control_state", "threshold_high", "threshold_low", "time"])
    assert len(table) > 0, f"No rows in {header!r}"
    states = set(table["control_state"])
    assert len(states) == 1 and states <= set(CONTROL_STATES), f"Expected aanvoer or afvoer, got {states}"
    table[["threshold_high", "threshold_low"]] = table[["threshold_high", "threshold_low"]].astype(float)
    # a band between the thresholds prevents switching back and forth, see ribasim_nl.validation
    invalid = table[table["threshold_low"] >= table["threshold_high"]]
    assert invalid.empty, f"threshold_low should be below threshold_high:\n{invalid}"
    table["time"] = _times(table)
    return table


# The band below each bound of a range of a flow rate, as a fraction of the bound, within which the DiscreteControl
# keeps its state, see `discrete_control_tables`
RANGE_BAND = 0.05


def discrete_control_tables(
    kwk_df: pd.DataFrame,
    listen_node_id: int,
    starttime: pd.Timestamp,
    endtime: pd.Timestamp,
    subtract_node_id: int | None = None,
    range_node_id: int | None = None,
) -> list[Any]:
    """DiscreteControl tables that switch a structure to afvoer above the thresholds, and to aanvoer below them.

    Dated thresholds are a yearly pattern, repeated over the simulation period. The thresholds are on the
    `listen_variable` of `listen_node_id`. With `subtract_node_id`, they are on the level of `listen_node_id` minus
    that of this Basin.

    With a second listened node, `range_node_id`, the structure is only in the control state of its thresholds while
    the variable of that node is between the lower and upper bound of its own table, and in the other state outside
    them. It switches when the variable crosses a bound, and back when it is `RANGE_BAND` of the bound below it.
    """
    locations = listen_locations(kwk_df)
    assert (len(locations) > 1) == (range_node_id is not None), f"Expected a range node for {locations}"
    variable = listen_variable(read_kwk_properties(kwk_df))
    assert subtract_node_id is None or variable == "level", "Only a level difference is implemented"
    thresholds = read_control_thresholds(kwk_df)
    label = thresholds["control_state"].iloc[0]
    time = thresholds["time"]
    if time.notna().all():
        repeated = repeat_yearly(time, starttime, endtime)
        thresholds = thresholds.loc[repeated["index"]].assign(time=repeated["time"].to_numpy())
    else:
        assert len(thresholds) == 1, "Give a date with each of multiple thresholds"
        thresholds = thresholds.assign(time=starttime)
    listen_node_ids = [listen_node_id] if subtract_node_id is None else [listen_node_id, subtract_node_id]
    variables = pd.DataFrame(
        {
            "compound_variable_id": 1,
            "listen_node_id": listen_node_ids,
            "variable": variable,
            "weight": [1.0, -1.0][: len(listen_node_ids)],
        }
    )
    conditions = pd.DataFrame(
        {
            "compound_variable_id": 1,
            "condition_id": 1,
            "threshold_high": thresholds["threshold_high"].to_numpy(),
            "threshold_low": thresholds["threshold_low"].to_numpy(),
            "time": thresholds["time"].to_numpy(),
        }
    )
    # afvoer above the thresholds, also for an aanvoer structure
    logic = {"F": "aanvoer", "T": "afvoer"}

    if range_node_id is not None:
        assert len(locations) == 2, f"Only one range is implemented, got {locations}"
        range_variable = locations[1][1]
        bounds = read_control_thresholds(kwk_df, range_variable)
        assert len(bounds) == 1 and bounds["time"].isna().all(), f"Expected one range without a date, got\n{bounds}"
        assert bounds["control_state"].iloc[0] == label, (
            f"The range is of {bounds['control_state'].iloc[0]}, not {label}"
        )
        low, high = float(bounds["threshold_low"].iloc[0]), float(bounds["threshold_high"].iloc[0])
        assert low > 0, f"The range of a flow rate starts above 0, not at {low}"
        variables = pd.concat(
            [
                variables,
                pd.DataFrame(
                    {"compound_variable_id": 2, "listen_node_id": [range_node_id], "variable": range_variable}
                ).assign(weight=1.0),
            ],
            ignore_index=True,
        )
        conditions = pd.concat(
            [
                conditions,
                pd.DataFrame(
                    {
                        "compound_variable_id": 2,
                        "condition_id": [1, 2],
                        "threshold_high": [low, high],
                        "threshold_low": [low * (1 - RANGE_BAND), high * (1 - RANGE_BAND)],
                        "time": starttime,
                    }
                ),
            ],
            ignore_index=True,
        )
        other = next(state for state in CONTROL_STATES if state != label)
        active = next(truth for truth, state in logic.items() if state == label)
        # the two conditions of the range are false below it, true and false within it, and true above it
        logic = {
            truth + inside: label if (truth == active and inside == "TF") else other
            for truth in logic
            for inside in ("FF", "TF", "TT")
        }

    return [
        discrete_control.Variable(**cast(dict[str, Any], variables.to_dict("list"))),
        discrete_control.Condition(**cast(dict[str, Any], conditions.to_dict("list"))),
        discrete_control.Logic(truth_state=list(logic), control_state=list(logic.values())),
    ]


def flow_demand_tables(
    kwk_df: pd.DataFrame, starttime: pd.Timestamp, endtime: pd.Timestamp
) -> list[flow_demand.Static | flow_demand.Time]:
    """FlowDemand of a structure; dated demands are a yearly pattern, repeated over the simulation period."""
    table = _read_table(kwk_df, FLOW_DEMAND_TABLE, ["demand", "demand_priority", "time"])
    assert len(table) > 0, f"No rows in {FLOW_DEMAND_TABLE!r}"
    table["demand"] = table["demand"].astype(float)
    table["demand_priority"] = table["demand_priority"].astype(int)
    assert (table["demand"] >= 0).all(), f"Negative demand:\n{table}"
    time = _times(table)
    if time is None:
        assert len(table) == 1, "Give a date with each of multiple demands"
        return [
            flow_demand.Static(demand=table["demand"].to_list(), demand_priority=table["demand_priority"].to_list())
        ]
    repeated = repeat_yearly(time, starttime, endtime)
    table = table.loc[repeated["index"]]
    return [
        flow_demand.Time(
            time=repeated["time"].to_list(),
            demand=table["demand"].to_list(),
            demand_priority=table["demand_priority"].to_list(),
        )
    ]


def _open_water(model: Model, node_id: int) -> set[int]:
    """The nodes connected to `node_id` without a structure that controls the flow in between, and LevelBoundaries."""
    links = model.link.df[model.link.df.link_type == "flow"]
    node_type = model.node.df["node_type"]
    found, front = {node_id}, [node_id]
    while front:
        current = front.pop()
        neighbors = links.loc[links.to_node_id == current, "from_node_id"].to_list()
        neighbors += links.loc[links.from_node_id == current, "to_node_id"].to_list()
        for neighbor in neighbors:
            if neighbor in found:
                continue
            if node_type[neighbor] in FREE_FLOW_NODE_TYPES:
                found.add(neighbor)
                front.append(neighbor)
            elif node_type[neighbor] == "LevelBoundary":
                found.add(neighbor)
    return found


def connected_basin_ids(model: Model, basin_id: int) -> set[int]:
    """Basins connected to `basin_id` without a structure that controls the flow in between."""
    node_type = model.node.df["node_type"]
    return {i for i in _open_water(model, basin_id) if node_type[i] == "Basin"}


def held_by_boundary(model: Model, node_id: int) -> bool:
    """Whether a Basin is open water to a LevelBoundary, which keeps it from running dry, like the Oosterschelde."""
    node_type = model.node.df["node_type"]
    return any(node_type[i] == "LevelBoundary" for i in _open_water(model, node_id))


def listen_node(
    model: Model, kwk_df: pd.DataFrame, node_id: int
) -> tuple[int, Literal["upstream", "downstream"] | None]:
    """The node that switches the DiscreteControl of structure `node_id`, and the side of the structure of a Basin.

    The Meetlocatiecode is the key of that node. Without it, an afvoer structure listens to the
    Basin upstream, and an aanvoer structure to the Basin downstream. A DiscreteControl on a flow rate listens to a
    connector node anywhere. A Basin should be next to the structure, or connected to the Basin on one side of it,
    possibly through other Basins without structures in between, like the Veluwerandmeren.
    """
    kwk_properties = read_kwk_properties(kwk_df)
    upstream = model.upstream_node_id(node_id)
    downstream = model.downstream_node_id(node_id)
    assert isinstance(upstream, int | np.integer) and isinstance(downstream, int | np.integer), (
        f"Expected one node up- and downstream of {node_id}, got {upstream} and {downstream}"
    )
    if "Meetlocatiecode" in kwk_properties:
        listen_id = model.node_id(str(kwk_properties["Meetlocatiecode"]))
    else:
        label = read_control_thresholds(kwk_df)["control_state"].iloc[0]
        listen_id = int(upstream if label == "afvoer" else downstream)
    listen_type = model.node.df.at[listen_id, "node_type"]
    if listen_variable(kwk_properties) == "flow_rate":
        assert listen_type in CONNECTOR_NODE_TYPES, f"DiscreteControl on the flow rate of {listen_type} {listen_id}"
        return listen_id, None
    assert listen_type == "Basin", f"DiscreteControl listens to the level of {listen_type} {listen_id}, not a Basin"
    neighbors: list[tuple[Literal["upstream", "downstream"], int]] = [
        ("upstream", int(upstream)),
        ("downstream", int(downstream)),
    ]
    # both sides can be connected further away, like the Waal and the Maas through the Merwede and the Hollandsch Diep
    sides = [side for side, neighbor in neighbors if neighbor == listen_id] or [
        side
        for side, neighbor in neighbors
        if model.node.df.at[neighbor, "node_type"] == "Basin" and listen_id in connected_basin_ids(model, neighbor)
    ]
    assert len(sides) == 1, f"Basin {listen_id} {model.node.df.at[listen_id, 'name']!r} not on one side of {node_id}"
    return listen_id, sides[0]
