# %%
import numpy as np
import pandas as pd
from pandera.typing.geopandas import GeoDataFrame
from ribasim.geometry.link import LinkSchema

from ribasim_nl.keys import KEY_COLUMN
from ribasim_nl.model import Model


def _map_node_ids(node_ids: pd.Series | pd.Index, node_index: pd.Series) -> np.ndarray:
    """New node_ids for `node_ids`, raising a KeyError for node_ids not in `node_index`."""
    return node_index.loc[np.asarray(node_ids)].to_numpy()


def reindex_nodes(model: Model, node_index: pd.Series) -> Model:
    """Reindex all model-nodes to a new node_index series"""
    # reindex the node table
    model.node.df.index = pd.Index(_map_node_ids(model.node.df.index, node_index).tolist(), name="node_id")

    # re-number from_node_id and to_node_id
    model.link.df["from_node_id"] = _map_node_ids(model.link.df["from_node_id"], node_index)
    model.link.df["to_node_id"] = _map_node_ids(model.link.df["to_node_id"], node_index)

    # renumber all node-tables (node, static, area, ...)
    for node_type in model.node.df.node_type.unique():
        ribasim_node = model.get_component(node_type)
        for attr in ribasim_node.__class__.model_fields:
            table = getattr(ribasim_node, attr)
            try:
                if table.df is not None:
                    if "node_id" in table.df.columns:
                        table.df["node_id"] = _map_node_ids(table.df["node_id"], node_index)
                        table.df.index += 1
                    if "listen_node_id" in table.df.columns:
                        table.df["listen_node_id"] = _map_node_ids(table.df["listen_node_id"], node_index)
            except KeyError as e:
                raise KeyError(f"node_id {e} in table {node_type} / {attr} not a node_id node-table") from e
    return model


def number_by_key(model: Model) -> pd.Series:
    """Number the nodes and links of a model in the order of the keys of its nodes, so that its IDs follow from them.

    For a model that is built from source data, whose row order would otherwise give the IDs. Later steps treat nodes
    in the order of their IDs in places, and add nodes with the next free ID, so this order then follows from the
    keys too. See docs/dev/node-keys.qmd.

    The nodes get the IDs 1, 2, ... in the order of their key, `meta_key`, and the links in the order of the new IDs
    of their nodes. The end of a link without a node, which a script that follows removes or connects, gets an ID
    before those of the nodes, so that no node that is added gets it.

    :return: the new ID by the old ID of each node and link end
    """
    node, link = model.node.df, model.link.df
    keys = node[KEY_COLUMN]
    assert keys.notna().all() and keys.is_unique, "Numbering by key needs a unique key for each node"
    without_node = pd.Index(np.union1d(link["from_node_id"], link["to_node_id"])).difference(node.index)
    old_ids = without_node.append(keys.sort_values(kind="stable").index)
    new_ids = pd.Series(np.arange(1, len(old_ids) + 1, dtype="int32"), index=old_ids)
    reindex_nodes(model, new_ids)
    model.node.df = model.node.df.sort_index()

    link = model.link.df
    link = link.iloc[np.lexsort((link["to_node_id"].to_numpy(), link["from_node_id"].to_numpy()))].copy()
    link.index = pd.Index(np.arange(1, len(link) + 1, dtype="int32"), name="link_id")
    model.link.df = GeoDataFrame[LinkSchema](link)
    return new_ids


def prefix_index(model: Model, prefix_id: int, max_digits: int = 4) -> Model:
    """Reindex node-tables and links with a prefix and a max number of digits

    Args:
        model (Model): Model to be reindexed
        prefix_id (int): integer used as prefix
        max_digits (int, optional): max digits in original node_ids. Defaults to 4.

    Returns
    -------
        Model: reindexed model

    Raises
    ------
        ValueError: If any node_id exceeds the max_digits limit
    """
    node_ids = model.node.df.index

    # Check if any node_id exceeds max_digits
    max_node_id = node_ids.max()
    actual_digits = len(str(max_node_id))
    if actual_digits > max_digits:
        model_info = f" (model: {model.filepath})" if hasattr(model, "filepath") and model.filepath else ""
        raise ValueError(
            f"Node ID {max_node_id} has {actual_digits} digits, which exceeds the max_digits limit of {max_digits}. "
            f"Either increase max_digits to at least {actual_digits} or ensure all node IDs fit within {max_digits} digits{model_info}."
        )

    # create a node_index and reindex nodes
    node_index = pd.Series(
        data=[int(f"{prefix_id}{node_id:0>{max_digits}}") for node_id in node_ids], index=node_ids
    ).astype("int32")
    model = reindex_nodes(model=model, node_index=node_index)

    # create an link_index and reindex links
    link_ids = model.link.df.index

    # Check if any link_id exceeds max_digits
    max_link_id = link_ids.max()
    actual_link_digits = len(str(max_link_id))
    if actual_link_digits > max_digits:
        model_info = f" (model: {model.filepath})" if hasattr(model, "filepath") and model.filepath else ""
        raise ValueError(
            f"Link ID {max_link_id} has {actual_link_digits} digits, which exceeds the max_digits limit of {max_digits}. "
            f"Either increase max_digits to at least {actual_link_digits} or ensure all link IDs fit within {max_digits} digits{model_info}."
        )

    model.link.df.index = pd.Index(
        [int(f"{prefix_id}{link_id:0>{max_digits}}") for link_id in link_ids], name="link_id"
    )
    return model


def reset_index(model: Model, node_start=1, link_start=1) -> Model:
    """Reset a model index to a given node_start and link_start number. Will result in sub-sequent node_ids and link_ids from node_start and link_start.

    Args:
        model (Model): Model to be reindexed
        node_start (int, optional): start node_id. Defaults to 1.
        link_start (int, optional): start link_id. Defaults to 1.

    Returns
    -------
        Model: reindexed model
    """
    # only reset nodes if we have to
    node_ids = model.node.df.index
    node_id_min = node_ids.min()
    node_id_max = node_ids.max()
    expected_length = node_id_max - node_id_min + 1
    if not ((node_start == node_id_min) and (expected_length == len(model.node.df))):
        # create a re-index for nodes
        node_index = pd.Series(data=[i + node_start for i in range(len(node_ids))], index=node_ids).astype("int32")
        model = reindex_nodes(model=model, node_index=node_index)

        # only reset nodes if we have to
        link_ids = model.link.df.index
        link_id_min = link_ids.min()
        link_id_max = link_ids.max()
        expected_length = link_id_max - link_id_min + 1

        if not ((link_start == link_id_min) and (expected_length == len(model.link.df))):
            # create a re-index for links
            model.link.df.index = pd.Index([i + link_start for i in range(len(link_ids))], name="link_id")
    return model
