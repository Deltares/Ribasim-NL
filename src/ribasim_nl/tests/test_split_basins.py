from ribasim_nl.split_basins import is_split_part, split_part_key


def test_split_part_key():
    assert split_part_key("PBH0248142", 1) == "PBH0248142/1"
    assert is_split_part(split_part_key("PBH0248142", 1))
    # keys from the source data can hold a slash as well
    assert not is_split_part("Steenenmuur/ Bevert_dummy_id_12")
    assert not is_split_part("bergend:PBH0248142")
    assert not is_split_part(None)
