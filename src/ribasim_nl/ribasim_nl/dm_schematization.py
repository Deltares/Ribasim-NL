"""Read the schematization of the distribution model DM (NwSim), the national surface water network of the LHM.

DM divides water over a network of nodes and links per decade. A node is a volume of water, a boundary of the network
or a river with a discharge series. A link has a capacity in each direction. Water does not follow from hydraulics but
from distribution keys: per node the routes over which it is supplied (`e`, extraction) and over which its surplus is
discharged (`d`), and rules with the fraction per route. Demands are met in order of their priority; the surplus that
remains is discharged afterwards. See `NwSim.doc`, the manual of DM, for the files that are read here:

- nodes (`nds.txt`): NODE records with their KEY, RULE and LVLC (level control) records
- links (`lnks.txt`): LINK records with their DSF (desired flow) records
- districts (`dwkeys.txt`): DW records with the KEY and RULE records that connect a district of Mozart to nodes
- exchanges (`fixed.txt`, river discharges): UEX records, extractions from and discharges to a node
"""

import re
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

# The records of the files, which start with the name in upper case and end with it in lower case
RECORDS = ("NODE", "KEY", "RULE", "LVLC", "LINK", "DSF", "UEX", "DW")
TABLE = "TBLE"
# The keys of a capacity, which is a value (v), a formula (f) or a table by level (tbl)
CAPACITY_KEYS = ("cu", "cd", "cp")
CAPACITY_KINDS = ("v", "f", "tbl")
NODE_TYPES = {1: "river", 51: "boundary", 52: "standard"}
# Areas and volumes are in millions of m2 and m3
MILLION = 1e6
ENCODING = "latin-1"

TOKEN = re.compile(r'"[^"]*"|\'[^\']*\'|<|[^\s<"\']+')
COMMENT = re.compile(r"/\*.*?\*/|//[^\n]*", flags=re.DOTALL)
NUMBER = re.compile(r"[-+]?(\d+\.?\d*|\.\d+)([eEdD][-+]?\d+)?")


@dataclass
class Record:
    """A record of a DM file: its values per key, its tables per key and the records inside it."""

    name: str
    values: dict[str, list[str]] = field(default_factory=dict)
    tables: dict[str, list[list[str]]] = field(default_factory=dict)
    children: list["Record"] = field(default_factory=list)

    def text(self, key: str, default: str = "") -> str:
        """The first value of a key as text."""
        return self.values[key][0] if self.values.get(key) else default

    def number(self, key: str, default: float = float("nan")) -> float:
        """The first value of a key as a number."""
        return float(self.values[key][0]) if self.values.get(key) else default

    def integer(self, key: str, default: int = 0) -> int:
        """The first value of a key as an integer."""
        return int(float(self.values[key][0])) if self.values.get(key) else default


def tokenize(text: str) -> list[str]:
    """Split the text of a DM file in words, without its comments. Quoted text keeps its quotes."""
    return TOKEN.findall(COMMENT.sub(" ", text))


def is_value(word: str) -> bool:
    """Whether a word is a value, a number or quoted text, rather than a key."""
    return word[0] in "\"'" or NUMBER.fullmatch(word) is not None


def unquote(word: str) -> str:
    """A word without its quotes and the spaces around its text."""
    return word.strip("\"'").strip()


def parse_table(tokens: list[str], position: int) -> tuple[list[list[str]], int]:
    """Read the rows of a table from the word after TBLE, up to and including its end."""
    rows: list[list[str]] = []
    row: list[str] = []
    while tokens[position] != TABLE.lower():
        word = tokens[position]
        if word == "<":
            rows.append(row)
            row = []
        else:
            row.append(unquote(word))
        position += 1
    assert not row, f"A table row without its end marker: {row}"
    return rows, position + 1


def parse_record(tokens: list[str], position: int) -> tuple[Record, int]:
    """Read the record that starts at a position, and return it with the position after its end."""
    record = Record(tokens[position])
    end = record.name.lower()
    position += 1
    key = ""
    while tokens[position] != end:
        word = tokens[position]
        if word in RECORDS:
            child, position = parse_record(tokens, position)
            record.children.append(child)
        elif word == TABLE:
            # the table belongs to the key in front of it, like `dl tbl TBLE`, or to the record, like a rule
            name = key if key and not record.values[key] else "table"
            record.tables[name], position = parse_table(tokens, position + 1)
            key = ""
        elif word == "tbl" or (
            key in CAPACITY_KEYS and not record.values[key] and unquote(word).lower() in CAPACITY_KINDS
        ):
            # the kind of a capacity follows from its value
            position += 1
        elif is_value(word) or (key and not record.values[key]):
            # a word after a key without a value is its value, like the kind of `ty d`
            # a value without a key is left over from an edit, like a row after the end of a table
            if key:
                record.values[key].append(unquote(word))
            position += 1
        else:
            key = word.lower()
            record.values.setdefault(key, [])
            position += 1
    return record, position + 1


def parse_records(text: str) -> list[Record]:
    """The records of the text of a DM file, each with the records inside it."""
    tokens = tokenize(text)
    records = []
    position = 0
    while position < len(tokens):
        if tokens[position] in RECORDS:
            record, position = parse_record(tokens, position)
            records.append(record)
        else:
            position += 1
    return records


def read_records(path: Path) -> list[Record]:
    """The records of a DM file."""
    return parse_records(Path(path).read_text(encoding=ENCODING))


def route_tables(owners: list[Record], id_key: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """The distribution keys and rules of nodes or districts as tables.

    Keys have a row per route: the owner, whether it supplies (`e`) or discharges (`d`), its position among the routes
    of that kind, the node at the other end, and for a district the capacity [m3/s]. Rules have a row per route and
    table row: the criterion, the reference node, the threshold of the row (a date for the criteria `t` and `c`) and
    the fraction of the route, or its formula.
    """
    keys = []
    rules = []
    for owner in owners:
        owner_id = owner.integer(id_key)
        positions = {"e": 0, "d": 0}
        for child in owner.children:
            if child.name == "KEY":
                kind = child.text("kty").lower()
                keys.append(
                    {
                        "owner": owner_id,
                        "kind": kind,
                        "route": positions[kind],
                        "node_id": child.integer("nid"),
                        "capacity": capacity(child, "cp"),
                        "description": child.text("ds"),
                    }
                )
                positions[kind] += 1
            elif child.name == "RULE":
                for row_number, row in enumerate(child.tables.get("table", [])):
                    threshold, form, *fractions = row
                    for route, fraction in enumerate(fractions):
                        formula = form.lower() == "f"
                        rules.append(
                            {
                                "owner": owner_id,
                                "kind": child.text("rty").lower(),
                                "criterion": child.text("crit").lower(),
                                "reference_node": child.integer("rn"),
                                "row": row_number,
                                "threshold": float(threshold),
                                "route": route,
                                "fraction": float("nan") if formula else float(fraction),
                                "formula": fraction if formula else "",
                            }
                        )
    key_columns = ["owner", "kind", "route", "node_id", "capacity", "description"]
    rule_columns = ["owner", "kind", "criterion", "reference_node", "row", "threshold", "route", "fraction", "formula"]
    return pd.DataFrame(keys, columns=key_columns), pd.DataFrame(rules, columns=rule_columns)


def capacity(record: Record, key: str) -> float:
    """The capacity of a link or key [m3/s]: its value, or the largest of its table by level, or NaN for a formula."""
    if key in record.tables:
        return max(float(row[1]) for row in record.tables[key])
    values = record.values.get(key, [])
    return float(values[0]) if values and NUMBER.fullmatch(values[0]) else float("nan")


@dataclass
class Schematization:
    """The tables of a DM schematization, see `read_schematization`."""

    nodes: pd.DataFrame
    keys: pd.DataFrame
    rules: pd.DataFrame
    level_control: pd.DataFrame
    level_tables: pd.DataFrame
    links: pd.DataFrame
    link_tables: pd.DataFrame
    desired_flows: pd.DataFrame
    districts: pd.DataFrame
    district_keys: pd.DataFrame
    district_rules: pd.DataFrame
    exchanges: pd.DataFrame


def read_nodes(path: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """The nodes of DM, their keys and rules (see `route_tables`), and their level control and its tables.

    Nodes are indexed by `node_id`, with their name, type (see `NODE_TYPES`), subnetwork, area [m2], volume [m3],
    seepage [m3/s] and for a boundary the node of another subnetwork it coincides with. Level control has per node
    the initial, minimum and maximum level [m NAP] and the priority of the minimum level. Its tables have a row per
    table row: the target levels by date (`dl`, with the priority), the critical levels (`cl1`, `cl2`), and the area
    (`la`, millions of m2) and volume (`lv`, millions of m3) by level.
    """
    records = [record for record in read_records(path) if record.name == "NODE"]
    nodes = pd.DataFrame(
        [
            {
                "node_id": record.integer("id"),
                "name": record.text("nm"),
                "type": NODE_TYPES[record.integer("ty")],
                "subnetwork": record.integer("rid"),
                "area": record.number("ar", 0.0) * MILLION,
                "volume": record.number("vo", 0.0) * MILLION,
                "seepage": record.number("sp", 0.0),
                "reference_node": record.integer("rn"),
            }
            for record in records
        ]
    ).set_index("node_id")
    assert nodes.index.is_unique, f"Duplicate nodes in {path}"
    keys, rules = route_tables(records, "id")
    controls = []
    tables = []
    for record in records:
        for child in record.children:
            if child.name != "LVLC":
                continue
            node_id = child.integer("idl")
            controls.append(
                {
                    "node_id": node_id,
                    "initial_level": child.number("sl"),
                    "min_level": child.number("mnl"),
                    "max_level": child.number("mxl"),
                    "min_priority": child.integer("pm"),
                }
            )
            for name, rows in child.tables.items():
                for row in rows:
                    first, *rest = (float(value) for value in row)
                    # a row by date has the priority before the level
                    priority = int(rest[0]) if len(rest) == 2 else 0
                    tables.append(
                        {"node_id": node_id, "table": name, "key": first, "priority": priority, "value": rest[-1]}
                    )
    level_control = pd.DataFrame(
        controls, columns=["node_id", "initial_level", "min_level", "max_level", "min_priority"]
    ).set_index("node_id")
    level_tables = pd.DataFrame(tables, columns=["node_id", "table", "key", "priority", "value"])
    return nodes, keys, rules, level_control, level_tables


def read_links(path: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """The links of DM, the tables of their capacities by level, and their desired flows.

    Links are indexed by `link_id`, from their upstream to their downstream node, with the capacity [m3/s] towards the
    downstream node and towards the upstream node; of a capacity by level the largest, and NaN for a formula. The
    desired flows [m3/s] of a link are towards the downstream node, from a date on, with the priority of their demand.
    A desired flow is a record inside its link, or one after it that names the link.
    """
    all_records = read_records(path)
    records = [record for record in all_records if record.name == "LINK"]
    links = pd.DataFrame(
        [
            {
                "link_id": record.integer("id"),
                "name": record.text("nm"),
                "from_node_id": record.integer("nu"),
                "to_node_id": record.integer("nd"),
                "capacity_down": capacity(record, "cd"),
                "capacity_up": capacity(record, "cu"),
            }
            for record in records
        ]
    ).set_index("link_id")
    assert links.index.is_unique, f"Duplicate links in {path}"
    tables = [
        {"link_id": record.integer("id"), "direction": key, "level": float(level), "capacity": float(value)}
        for record in records
        for key in CAPACITY_KEYS
        for level, value in record.tables.get(key, [])
    ]
    inside = [(record.integer("id"), child) for record in records for child in record.children if child.name == "DSF"]
    outside = [(record.integer("idd"), record) for record in all_records if record.name == "DSF"]
    flows = [
        {
            "link_id": link_id,
            "start": record.text("tb")[:8],
            "priority": record.integer("pri"),
            "flow_rate": record.number("q"),
            "description": record.text("ds"),
        }
        for link_id, record in [*inside, *outside]
    ]
    unknown = sorted({link_id for link_id, _ in outside} - set(links.index))
    assert not unknown, f"Desired flows in {path} of unknown links {unknown}"
    link_tables = pd.DataFrame(tables, columns=["link_id", "direction", "level", "capacity"])
    desired_flows = pd.DataFrame(flows, columns=["link_id", "start", "priority", "flow_rate", "description"])
    return links, link_tables, desired_flows


def read_districts(path: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """The districts of Mozart with the keys and rules, see `route_tables`, that connect them to nodes of DM."""
    records = [record for record in read_records(path) if record.name == "DW"]
    districts = pd.DataFrame(
        [{"district": record.integer("id"), "name": record.text("nm")} for record in records]
    ).set_index("district")
    assert districts.index.is_unique, f"Duplicate districts in {path}"
    keys, rules = route_tables(records, "id")
    return districts, keys, rules


def read_exchanges(path: Path) -> pd.DataFrame:
    """The extractions from (`e`) and discharges to (`d`) nodes of a file with UEX records.

    A row has the node, the user and its group, the kind, the priority, the first day and the day after the last
    (YYYYMMDD), the desired flow [m3/s] and the chloride concentration [mg/l].
    """
    rows = [
        {
            "node_id": record.integer("nid") or record.integer("nodeid"),
            "group": record.text("gn"),
            "user": record.text("gid"),
            "description": record.text("uc"),
            "kind": record.text("ty").lower(),
            "priority": record.integer("pri"),
            "start": record.text("tb")[:8],
            "end": record.text("te")[:8],
            "flow_rate": record.number("qd"),
            "chloride": record.number("cl"),
        }
        for record in read_records(path)
        if record.name == "UEX"
    ]
    return pd.DataFrame(rows)


def read_schematization(directory: Path) -> Schematization:
    """Read the DM schematization in a directory: `nds.txt`, `lnks.txt`, `dwkeys.txt` and `fixed.txt`."""
    directory = Path(directory)
    nodes, keys, rules, level_control, level_tables = read_nodes(directory / "nds.txt")
    links, link_tables, desired_flows = read_links(directory / "lnks.txt")
    districts, district_keys, district_rules = read_districts(directory / "dwkeys.txt")
    exchanges = read_exchanges(directory / "fixed.txt")
    # the exchanges are not checked: DM skips those of nodes that are not in the network
    for name, node_ids in (
        ("links", pd.concat([links["from_node_id"], links["to_node_id"]])),
        ("keys", keys["node_id"]),
        ("district keys", district_keys["node_id"]),
    ):
        unknown = sorted(set(node_ids) - set(nodes.index))
        assert not unknown, f"The {name} refer to unknown nodes: {unknown}"
    return Schematization(
        nodes,
        keys,
        rules,
        level_control,
        level_tables,
        links,
        link_tables,
        desired_flows,
        districts,
        district_keys,
        district_rules,
        exchanges,
    )
