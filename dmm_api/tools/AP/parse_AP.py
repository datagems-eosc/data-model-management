import networkx as nx
from pydantic import BaseModel, Field
from typing import List, Dict, Any, Optional, Set, Tuple
import uuid

from dmm_api.errors import ApiError, ErrorCode


class Node(BaseModel):
    id: str | int = Field(..., alias="id")
    labels: List[str]
    # Make properties optional with default empty dict
    properties: Dict[str, Any] = Field(default_factory=dict)


class Edge(BaseModel):
    source: str | int = Field(..., alias="from")
    target: str | int = Field(..., alias="to")
    labels: List[str] = []
    properties: Dict[str, Any] = Field(default_factory=dict)


class APRequest(BaseModel):
    nodes: List[Node]
    edges: List[Edge]
    directed: bool = True
    multigraph: bool = True
    # graph: Dict[str, Any] = {}


# check if a string is a valid UUID and version 4
def is_valid_uuid(value):
    try:
        uuid.UUID(value, version=4)
        return True
    except ValueError:
        return False


def is_operator(labels: List[str]) -> bool:
    """Whether a node with these labels is a step of an AP."""
    return any(label == "Operator" or label.endswith("_Operator") for label in labels)


def json_to_graph(query_data: APRequest) -> nx.DiGraph | nx.MultiDiGraph:
    graph_data = query_data.model_dump(by_alias=True)

    G = nx.MultiDiGraph() if graph_data.get("multigraph", True) else nx.DiGraph()

    for node in graph_data["nodes"]:
        G.add_node(
            node["id"],
            labels=node.get("labels", []),
            properties=node.get("properties", {}),
        )

    for edge in graph_data["edges"]:
        G.add_edge(
            edge["from"],
            edge["to"],
            labels=edge.get("labels", []),
            properties=edge.get("properties", {}),
        )

    return G


def extract_user_id_from_ap(
    ap_payload: APRequest,
) -> str:
    G = json_to_graph(ap_payload)
    user_nodes = []
    user_label = "User"
    for node_id, attributes in G.nodes(data=True):
        if user_label in attributes.get("labels", []):
            user_nodes.append(node_id)

    if len(user_nodes) != 1:
        raise ApiError(
            ErrorCode.INVALID_AP,
            f"The Analytical Pattern must contain exactly one '{user_label}' node.",
        )

    user_id = user_nodes[0]
    return user_id


def extract_from_AP(
    ap_payload: APRequest,
    target_labels: Optional[Set[str]] = None,
) -> Tuple[List[Dict], List[Dict]]:
    """
    Extract nodes with specific labels and their interconnecting edges.

    Args:
        ap_payload: The Analytical Pattern request payload
        target_labels: Set of labels to filter (e.g., {"sc:Dataset", "cr:FileObject"})
                      If None, defaults to Dataset/FileObject/RecordSet

    Returns:
        Tuple of (filtered_nodes, filtered_edges) where:
        - filtered_nodes: List of node dicts matching the target labels
        - filtered_edges: List of edge dicts connecting the filtered nodes
    """
    # Convert AP to graph
    graph = json_to_graph(ap_payload)

    # Default target labels if not provided
    if target_labels is None:
        target_labels = {
            "sc:Dataset",
            "cr:FileObject",
            "cr:RecordSet",
            "cr:FileSet",
            "cr:Field",
            "dg:ColumnStatistics",
            "dg:DatabaseConnection",
            "dg:DataQuality",
            "dg:DataQualityError",
        }

    # Find nodes that have any of the target labels
    filtered_node_ids: Set[str] = set()
    for node_id, node_data in graph.nodes(data=True):
        node_labels = set(node_data.get("labels", []))

        # Check exact label matches
        has_match = bool(node_labels & target_labels)

        if has_match:
            filtered_node_ids.add(node_id)

    # Extract the original node and edge data from the AP payload
    ap_data = ap_payload.model_dump(by_alias=True)
    original_nodes = {node["id"]: node for node in ap_data["nodes"]}

    # Build filtered nodes list
    filtered_nodes = [original_nodes[node_id] for node_id in filtered_node_ids]

    # Build filtered edges list - include ALL edges between filtered nodes
    filtered_edges = []
    seen_edges: Set[Tuple[str, str, Tuple[str, ...]]] = set()
    for edge in ap_data["edges"]:
        if edge["from"] in filtered_node_ids and edge["to"] in filtered_node_ids:
            edge_labels = edge.get("labels", []) or []
            edge_key = (edge["from"], edge["to"], tuple(edge_labels))
            if edge_key not in seen_edges:
                filtered_edges.append(edge)
                seen_edges.add(edge_key)

    return filtered_nodes, filtered_edges


def compare_node_properties(
    ap_node: Dict, moma_node: Dict
) -> Tuple[bool, Dict[str, any]]:
    """
    Compare properties between AP node and MoMa node.

    Args:
        ap_node: Node from the Analytical Pattern
        moma_node: Node from MoMa API response

    Returns:
        Tuple of (has_changes, updated_properties) where:
        - has_changes: True if properties differ
        - updated_properties: Dict of properties that need to be updated
    """
    ap_props = ap_node.get("properties", {})
    moma_props = moma_node.get("properties", {})

    # Find properties that are different or new
    updated_properties = {}
    has_changes = False

    for key, value in ap_props.items():
        moma_value = moma_props.get(key)

        # Property is new or different
        if moma_value != value:
            updated_properties[key] = value
            has_changes = True

    return has_changes, updated_properties


def group_datasets_by_components(
    nodes: List[Dict[str, Any]], edges: List[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """
    Group nodes and edges into connected components (datasets).
    Each component represents one dataset with its related nodes and edges.
    """
    # Create a graph
    G = nx.Graph()

    # Add all nodes
    for node in nodes:
        G.add_node(node["id"])

    # Add all edges
    for edge in edges:
        G.add_edge(edge["from"], edge["to"])

    # Find connected components
    components = list(nx.connected_components(G))

    # Create a node lookup dictionary for quick access
    node_dict = {node["id"]: node for node in nodes}

    # Build the result
    result = []
    for component in components:
        component_nodes = [node_dict[node_id] for node_id in component]

        # Filter edges that belong to this component
        component_edges = [
            edge
            for edge in edges
            if edge["from"] in component and edge["to"] in component
        ]

        result.append({"nodes": component_nodes, "edges": component_edges})

    return result
