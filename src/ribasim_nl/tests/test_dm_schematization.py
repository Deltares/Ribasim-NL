"""Tests of reading the schematization of DM, on small pieces of text like its files."""

from pathlib import Path

import pytest
from ribasim_nl.dm_schematization import (
    parse_records,
    read_districts,
    read_exchanges,
    read_links,
    read_nodes,
    read_schematization,
    tokenize,
)

NODES = """
/* a comment
   over two lines */
NODE rid 6 id 6041 nm "Amsterdam Rijnkanaal- Leidsche Rijn" ty 52 ar 0.50 vo 2.0  ws   6041  s0 100.
KEY oid 6041  kty "e"  nid 6040 key
KEY oid 6041  kty "d"  nid 6051 key
KEY oid 6041  kty "d"  nid 206 key
RULE idr 6041 rty "e" crit "t" tbl TBLE
19760101 v 1.00 <
tble
rule
RULE rid 6 idr 6041 rty "d" rn 104 crit "r" tbl
TBLE
500.02    v  0.8     0.2    <
9999.     f  "10/Qn" "(Qn-10.)/Qn" <
tble rule
node
NODE rid 6 id 6040 nm 'Lek' ty 52 ar 12. // the area in millions of m2
LVLC idl 6040 sl -0.4  mnl -0.5  mxl  1.0  pm 1
dl tbl TBLE
19760101 11 -0.40 <
19760401 11 -0.20 <
tble
la tbl TBLE
-1.0 998. <
tble
lvlc
node
NODE rid 6 id 6051 nm "Nigtevecht" ty 52 node
NODE rid 6 id 206 nm "Noordzee" ty 51 node
NODE rid 6 id 164 nm "Rand" ty 51 rn 6051 node
NODE rid 6 id 104 nm "Rijn Lobith" ty 1 node
"""

LINKS = """
LINK id 6050 nm "Hoogland" nu  6040 cu v 180. nd 6041 cd tbl TBLE
-0.6    0.   <
-0.4   49.6  <
tble
link
LINK id 6058  nm "IJssel" nu 6041 cu  v  0. nd 6051  cd  v  9999.
DSF idd "6058"   tb "19760501.000000" ds "start groeiseizoen" pri 8 q 2.5 dsf
DSF idd "6058"   tb "19760901.000000" pri 8 q 0. dsf
link
// LINK id 6059 nm "not used" nu 6041 cu v 0. nd 206 cd v 1. link
LINK id 6060 nm "Zee" nu 6041 cu f "0.5*Ql" nd 206 cd v 10. link DSF idd 6060 tb "19760101" pri 7 q 23. dsf
"""

DISTRICTS = """
DW id 502 nm "Friesland 1 Zuid"
KEY oid 502 kty  "e"  rid 1  nid   6041 ds "Inlaat" cp "v" 7. fr 1. key
KEY oid 502 kty  "d"  rid 1  nid   6040 ds "Gemaal" cp "tbl" TBLE
-0.25 1.5 <
-0.20 2.0 <
tble key
RULE idr 502 rty "e" crit "t" tbl  TBLE
19760101 v 1.00  <
tble
rule
dw
"""

EXCHANGES = """
UEX gid "6041" gn "DIW" nid "6041"  tb "19000101" te "20980101"  uc "Arcadis"  pri 5  ty "d"  qd  2.0  cl  147.0  uex
UEX gid 'Rijn Lobith' nid 104 ty d tb  19110101 te  19110111 qd   2985.0  cl      72.204  uex
"""


@pytest.fixture
def directory(tmp_path: Path) -> Path:
    """A directory with the files of a small DM schematization."""
    for name, text in (("nds", NODES), ("lnks", LINKS), ("dwkeys", DISTRICTS), ("fixed", EXCHANGES)):
        (tmp_path / f"{name}.txt").write_text(text, encoding="latin-1")
    return tmp_path


def test_tokenize_skips_comments_and_keeps_quoted_text():
    assert tokenize('NODE id 1 nm "a b" // no\n/* nor\nthis */ node') == ["NODE", "id", "1", "nm", '"a b"', "node"]


def test_parse_records_nests_records_and_skips_stray_words():
    (record,) = parse_records('stray words NODE id 1 KEY oid 1 kty "e" nid 2 key node more')
    assert record.name == "NODE"
    assert record.integer("id") == 1
    assert [(child.name, child.text("kty"), child.integer("nid")) for child in record.children] == [("KEY", "e", 2)]


def test_read_nodes(directory: Path):
    nodes, keys, rules, level_control, level_tables = read_nodes(directory / "nds.txt")
    assert nodes.loc[[6041], ["type", "subnetwork", "area", "volume"]].to_numpy().tolist() == [
        ["standard", 6, 0.5e6, 2.0e6]
    ]
    assert nodes["type"].tolist() == ["standard", "standard", "standard", "boundary", "boundary", "river"]
    assert nodes.at[164, "reference_node"] == 6051
    # the routes of a kind are numbered in the order of their keys, which is the order of the fractions of a rule
    assert keys[["owner", "kind", "route", "node_id"]].to_numpy().tolist() == [
        [6041, "e", 0, 6040],
        [6041, "d", 0, 6051],
        [6041, "d", 1, 206],
    ]
    by_flow = rules[rules["criterion"] == "r"]
    assert by_flow["reference_node"].unique().tolist() == [104]
    assert by_flow[["row", "threshold", "route"]].to_numpy().tolist() == [
        [0, 500.02, 0],
        [0, 500.02, 1],
        [1, 9999, 0],
        [1, 9999, 1],
    ]
    assert by_flow["fraction"].iloc[:2].tolist() == [0.8, 0.2]
    assert by_flow["formula"].tolist() == ["", "", "10/Qn", "(Qn-10.)/Qn"]
    assert level_control.loc[[6040]].to_numpy().tolist() == [[-0.4, -0.5, 1.0, 1]]
    targets = level_tables[level_tables["table"] == "dl"]
    assert targets[["key", "priority", "value"]].to_numpy().tolist() == [[19760101, 11, -0.4], [19760401, 11, -0.2]]
    assert level_tables.loc[level_tables["table"] == "la", "value"].tolist() == [998.0]


def test_read_links(directory: Path):
    links, link_tables, desired_flows = read_links(directory / "lnks.txt")
    # a link in a comment is not read
    assert links.index.tolist() == [6050, 6058, 6060]
    columns = ["from_node_id", "to_node_id", "capacity_down", "capacity_up"]
    assert links.loc[[6050], columns].to_numpy().tolist() == [[6040, 6041, 49.6, 180.0]]
    # the capacity of a formula is unknown
    assert links.at[6060, "capacity_down"] == 10.0
    assert links["capacity_up"].isna().tolist() == [False, False, True]
    assert link_tables.to_numpy().tolist() == [[6050, "cd", -0.6, 0.0], [6050, "cd", -0.4, 49.6]]
    assert desired_flows[["link_id", "start", "priority", "flow_rate"]].to_numpy().tolist() == [
        [6058, "19760501", 8, 2.5],
        [6058, "19760901", 8, 0.0],
        # a desired flow after the record of its link
        [6060, "19760101", 7, 23.0],
    ]
    text = (directory / "lnks.txt").read_text(encoding="latin-1")
    (directory / "lnks.txt").write_text(text + 'DSF idd 999 tb "19760101" pri 7 q 1. dsf', encoding="latin-1")
    with pytest.raises(AssertionError, match="unknown links"):
        read_links(directory / "lnks.txt")


def test_read_districts(directory: Path):
    districts, keys, rules = read_districts(directory / "dwkeys.txt")
    assert districts.at[502, "name"] == "Friesland 1 Zuid"
    # the capacity of a key by level is the largest of its table
    assert keys[["owner", "kind", "node_id", "capacity"]].to_numpy().tolist() == [
        [502, "e", 6041, 7.0],
        [502, "d", 6040, 2.0],
    ]
    assert rules[["owner", "kind", "criterion", "fraction"]].to_numpy().tolist() == [[502, "e", "t", 1.0]]


def test_read_exchanges(directory: Path):
    exchanges = read_exchanges(directory / "fixed.txt")
    assert exchanges[["node_id", "user", "kind", "priority", "start", "end", "flow_rate"]].to_numpy().tolist() == [
        [6041, "6041", "d", 5, "19000101", "20980101", 2.0],
        [104, "Rijn Lobith", "d", 0, "19110101", "19110111", 2985.0],
    ]


def test_read_schematization_checks_the_nodes_of_links(directory: Path):
    schematization = read_schematization(directory)
    assert len(schematization.nodes) == 6
    assert len(schematization.links) == 3
    text = (directory / "lnks.txt").read_text(encoding="latin-1")
    (directory / "lnks.txt").write_text(
        text + 'LINK id 1 nm "x" nu 6041 cu v 0. nd 999 cd v 1. link', encoding="latin-1"
    )
    with pytest.raises(AssertionError, match="unknown nodes"):
        read_schematization(directory)
