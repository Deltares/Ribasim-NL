# %%
from collections import deque

import networkx as nx


def upstream_nodes(
    graph: nx.DiGraph, node_id: int, stop_at_supply: bool = False, stop_at_node_type: str | None = None
) -> set[int]:
    """Efficiently find all upstream nodes in a directed graph starting from a given node,
    stopping traversal at the next supply nodes.

    Parameters
    ----------
    - graph (nx.DiGraph): The directed graph.
    - node_id (int): The node to start the search from.
    - stop_at_supply (bool): To stop at the next supply node(s), with `function` supply
    - stop_at_node_type (str | None): To stop at a specific node type (e.g., 'Basin', 'LevelBoundary')

    Returns
    -------
    - set: A set of all upstream nodes excluding the starting node.
    """  # noqa: D205
    visited = set()  # To keep track of visited nodes
    node_ids = set({node_id})  # To store the result

    # BFS using a deque
    queue = deque([node_id])

    while queue:
        current_node = queue.popleft()

        # Avoid re-visiting nodes
        if current_node in visited:
            continue
        visited.add(current_node)

        # Check predecessors (upstream neighbors)
        for predecessor in graph.predecessors(current_node):
            if predecessor not in visited:
                node_ids.add(predecessor)

            # Stop traversal if 'node_type is 'level boundary' or '
            # Stop traversal if `function` is supply (and we check on it)
            if (
                graph.nodes[predecessor].get("node_type") != "LevelBoundary"
                and not (stop_at_supply and (graph.nodes[predecessor].get("function") == "supply"))
                and (stop_at_node_type is None or graph.nodes[predecessor].get("node_type") != stop_at_node_type)
            ):
                queue.append(predecessor)

    return node_ids
