import logging
import re
from typing import Dict, List, Optional

import networkx as nx
from rdflib import OWL, RDF, RDFS, BNode, Graph, Literal, Namespace, URIRef

from pandasaurus_cxg.graph_generator.graph_namespaces import OBO_BASE, prefixes
from pandasaurus_cxg.graph_generator.graph_predicates import (
    CLUSTER,
    CONSIST_OF,
    SUBCLUSTER_OF,
)

logger = logging.getLogger(__name__)

# CxG separates multiple ontology term IDs with "," (schema >= 4) or " || " (older schemas)
_MULTI_VALUE_SEPARATOR = re.compile(r"\s*(?:,|\|\|)\s*")


def split_multi_valued(value: str) -> List[str]:
    """Split a possibly multi-valued CxG field (e.g. ``HANCESTRO:0005,HANCESTRO:0014``)."""
    return [part for part in _MULTI_VALUE_SEPARATOR.split(value.strip()) if part]


def curie_to_iri(curie: str) -> URIRef:
    """
    Expand a CURIE such as ``HANCESTRO:0568`` to a full IRI.

    Prefixes missing from ``graph_namespaces.prefixes`` fall back to the OBO PURL pattern
    ``http://purl.obolibrary.org/obo/{PREFIX}_{ID}`` and a warning is logged.
    """
    prefix, local_id = curie.strip().split(":", 1)
    base = prefixes.get(prefix)
    if base is None:
        logger.warning(
            "Unknown ontology prefix '%s' in term ID '%s'; falling back to the OBO PURL pattern.",
            prefix,
            curie,
        )
        base = f"{OBO_BASE}{prefix}_"
    return URIRef(f"{base}{local_id}")


colour_mapping = {
    "http://www.w3.org/2002/07/owl#Class": "deepskyblue",
    "http://purl.obolibrary.org/obo/PCL_0010001": "cyan",
}

citation_field_name = "citation"


def predicate_label(predicate) -> str:
    """Human-readable label for a predicate IRI: a known label, else its local name."""
    predicate = str(predicate)
    known = {p["iri"]: p["label"] for p in (CONSIST_OF, SUBCLUSTER_OF, CLUSTER)}
    if predicate in known:
        return known[predicate]
    if "#" in predicate:
        return predicate.split("#")[-1]
    return predicate.split("/")[-1]


def add_edge(nx_graph: nx.Graph, subject, predicate, obj):
    edge_data = {"label": predicate_label(predicate)}
    nx_graph.add_edge(
        str(subject),
        str(obj),
        **edge_data,
    )


def add_node(nx_graph: nx.Graph, subject, annotation):
    # nx_graph.add_node(str(subject), annotation=str(obj))
    nx_graph.add_node(str(subject), **annotation)


def add_outgoing_edges_to_subgraph(graph, predicate_uri=None):
    """
    Add all outgoing edges of a node in the graph to the subgraph.

    Parameters:
        graph (Graph): The RDF graph containing the triples.
        predicate_uri (URIRef or None): The predicate to filter triples (optional).

    Returns:
        rdflib.Graph: The subgraph containing the outgoing edges of the nodes.
    """
    subgraph = Graph()
    for s, p, o in graph.triples((None, predicate_uri, None)):
        subgraph.add((s, p, o))

    return subgraph


def find_and_rotate_center_layout(graph):
    """
    Find and rotate the center of the hierarchical tree layout.

    Parameters:
        graph (nx.Graph or nx.DiGraph): The graph to be visualized.

    Returns:
        dict: Rotated layout positions.
    """
    # Layout the graph as a hierarchical tree
    pos = nx.drawing.nx_agraph.graphviz_layout(graph, prog="dot")
    # Find the center of the layout
    x_sum, y_sum = 0, 0
    num_nodes = len(pos)
    for x, y in pos.values():
        x_sum += x
        y_sum += y
    x_center = x_sum / num_nodes
    y_center = y_sum / num_nodes
    # Reflect the positions with respect to the center to rotate by 180 degrees
    rotated_pos = {node: (2 * x_center - x, 2 * y_center - y) for node, (x, y) in pos.items()}
    return rotated_pos


def generate_subgraph(graph, predicate_uri, stack, bottom_up):
    subgraph = Graph()
    visited = set()
    while stack:
        node = stack.pop()
        if node not in visited:
            visited.add(node)
            for s, p, o in graph.triples((node, predicate_uri, None)):
                # Add all outgoing edges of the current node
                if isinstance(o, Literal) or p == RDF.type and not isinstance(o, BNode):
                    subgraph.add((s, p, o))
            if bottom_up:
                triples = graph.triples((node, predicate_uri, None))
            else:
                triples = graph.triples((None, predicate_uri, node))
            for s, p, o in triples:
                focused_node = o if bottom_up else s
                if not isinstance(focused_node, BNode):
                    stack.append(focused_node)
                    subgraph.add((s, p, o))
                else:
                    _s = next(graph.subjects(RDF.type, focused_node))
                    _p = next(graph.objects(focused_node, OWL.onProperty))
                    _o = next(graph.objects(focused_node, OWL.someValuesFrom))
                    subgraph.add((_s, _p, _o))
                    if bottom_up:
                        stack.append(_o)
                    else:
                        stack.append(_s)
    return subgraph


def select_node_with_property(graph: Graph, _property: str, value: str):
    ns = Namespace({k: v for k, v in graph.namespaces()}.get("ns"))
    if _property == "label":
        return [str(s) for s in graph.subjects(predicate=RDFS.label, object=Literal(value))]
    else:
        return [str(s) for s in graph.subjects(predicate=ns[_property], object=Literal(value))]


def ncname_safe(term: str) -> str:
    """Sanitize a string to be a valid XML NCName local name.

    This function ensures that the input term conforms to the XML NCName
    specification for use as the local part of a QName:
      1. Spaces are replaced with underscores.
      2. Leading characters not allowed by NCName (anything other than a letter or underscore)
         are stripped.
      3. All remaining characters that are not letters, digits, underscores, hyphens,
         or periods are replaced with underscores.

    Args:
        term: The original string to sanitize.

    Returns:
        A string that is a valid NCName local name, safe for use as
        the local part of an XML QName.

    """
    term = term.replace(" ", "_")
    term = re.sub(r"^[^A-Za-z_]+", "", term)
    return re.sub(r"[^A-Za-z0-9_\-\.]", "_", term)


def parse_citation_field_into_dict(value: str) -> Dict[str, str]:
    """
    Parses a citation string into a dictionary by extracting key citation fields.

    Args:
        value: The string containing citation fields and values.

    Returns:
        A dictionary with keys such as 'Publication', 'Dataset Version', and 'Collection',
          and corresponding values extracted from the input string.
    """
    # Split the input string on the key terms
    parts = value.split(" ")
    keys = ["Publication:", "Version:", "Collection:"]
    key_indices = [parts.index(key) for key in keys if key in parts]
    # Break down into key-value pairs
    key_value_pairs = {}
    for i, index in enumerate(key_indices):
        current_value = " ".join(parts[index + 1 : index + 2])
        key_value_pairs.update(
            {
                "download_link"
                if parts[index][:-1].lower() == "version"
                else parts[index][:-1].lower(): current_value
            }
        )
    return key_value_pairs


def get_cxg_dataset_url(matrix_id: str) -> str:
    """
    Constructs a URL for a CellxGene dataset.

    Given a matrix ID, this function returns the corresponding URL for accessing
    the dataset on the CellxGene platform.

    Args:
        matrix_id: The unique identifier for the dataset matrix.

    Returns:
        The full URL to access the dataset on CellxGene.
    """
    return f"https://cellxgene.cziscience.com/e/{matrix_id}.cxg/"


def extract_dataset_version_id(download_link: Optional[str]) -> Optional[str]:
    """Extract the dataset UUID from a CellxGene download link."""
    if not download_link:
        return None
    match = re.search(r"/([0-9a-f-]{36})\.h5ad$", download_link)
    return match.group(1) if match else None


def get_census_version_cached(requested_version: str = "stable") -> str:
    """Resolve a Census version alias to its concrete release build."""
    import cellxgene_census

    version_info = cellxgene_census.get_census_version_description(requested_version)
    return version_info["release_build"]
