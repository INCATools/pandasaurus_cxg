"""
Visualisation helpers for pandasaurus_cxg RDF graphs.

The work is split in two steps:

1. :func:`rdf_to_networkx` turns an rdflib graph into a clean ``networkx.MultiDiGraph``.
   OWL restrictions (``composed primarily of``) and reified metadata axioms (``percentage``)
   become plain edges. Every node carries a ``label``, a ``category`` and its literal
   annotations, so the graph can be used with any networkx-compatible tool.
2. :func:`draw_static` (matplotlib) and :func:`draw_interactive` (pyvis, optional) render that
   networkx graph.
"""

import html
import json
import textwrap
from collections import defaultdict
from typing import Dict, Iterable, List, Optional, Tuple, Union

import networkx as nx
from rdflib import OWL, RDF, RDFS, BNode, Graph, Literal, Namespace, URIRef

from pandasaurus_cxg.graph_generator.graph_generator_utils import predicate_label
from pandasaurus_cxg.graph_generator.graph_namespaces import prefixes
from pandasaurus_cxg.graph_generator.graph_predicates import (
    CLUSTER,
    CONSIST_OF,
    DATASET,
    HAS_SOURCE,
    SUBCLUSTER_OF,
)

DEFAULT_NAMESPACE = "http://example.org/"

# Okabe-Ito colour-blind safe palette
CATEGORY_COLOURS: Dict[str, str] = {
    "cell_cluster": "#56B4E9",
    "cell_type": "#E69F00",
    "anatomy": "#009E73",
    "disease": "#D55E00",
    "development_stage": "#CC79A7",
    "ancestry": "#F0E442",
    "organism": "#0072B2",
    "assay": "#8C6D31",
    "metadata": "#B3B3B3",
    "dataset": "#555555",
    "other": "#DDDDDD",
}

CATEGORY_LABELS: Dict[str, str] = {
    "cell_cluster": "Cell cluster",
    "cell_type": "Cell type (CL)",
    "anatomy": "Anatomy (UBERON)",
    "disease": "Disease / phenotype",
    "development_stage": "Development stage",
    "ancestry": "Ancestry (HANCESTRO)",
    "organism": "Organism (NCBITaxon)",
    "assay": "Assay (EFO)",
    "metadata": "Other metadata",
    "dataset": "Dataset",
    "other": "Other",
}

_PREFIX_CATEGORIES = {
    "CL": "cell_type",
    "UBERON": "anatomy",
    "MONDO": "disease",
    "PATO": "disease",
    "HsapDv": "development_stage",
    "MmusDv": "development_stage",
    "HANCESTRO": "ancestry",
    "NCBITaxon": "organism",
    "EFO": "assay",
}

# Edge styles: (colour, matplotlib linestyle, vis.js dashes, directed)
METADATA_EDGE = "metadata"
METADATA_EDGE_LABEL = "metadata (% of cells)"
_EDGE_STYLES: Dict[str, Tuple[str, str, bool, bool]] = {
    SUBCLUSTER_OF["iri"]: ("#333333", "solid", False, True),
    CONSIST_OF["iri"]: ("#E69F00", "solid", False, True),
    str(RDFS.subClassOf): ("#888888", "dashed", True, True),
    str(OWL.sameAs): ("#56B4E9", "dashdot", True, False),
    HAS_SOURCE["iri"]: ("#CCCCCC", "solid", False, True),
    METADATA_EDGE: ("#A0A0A0", "dotted", True, True),
}
_DEFAULT_EDGE_STYLE = ("#999999", "solid", False, True)

# Transitive reduction is only meaningful for hierarchical relations
_REDUCIBLE_PREDICATES = (SUBCLUSTER_OF["iri"], str(RDFS.subClassOf))

# Node attributes that are not annotations
_RESERVED_NODE_ATTRS = {"iri", "label", "category", "type"}


# --------------------------------------------------------------------------------------------
# RDF -> NetworkX
# --------------------------------------------------------------------------------------------


def resolve_predicate(graph: Graph, predicate: Optional[str]) -> Optional[URIRef]:
    """
    Resolve a predicate given as a full IRI, a CURIE (``obo:RO_0015003``) or a local name in
    the graph's ``ns`` namespace (``subcluster_of``) to a URIRef.
    """
    if predicate is None:
        return None
    predicate = str(predicate)
    if "://" in predicate:
        return URIRef(predicate)
    namespaces = {prefix: str(iri) for prefix, iri in graph.namespaces()}
    if ":" in predicate:
        prefix, local = predicate.split(":", 1)
        if prefix in namespaces:
            return URIRef(namespaces[prefix] + local)
        if prefix in prefixes:
            return URIRef(prefixes[prefix] + local)
    return Namespace(namespaces.get("ns", DEFAULT_NAMESPACE))[predicate]


def _curie(iri: str) -> Optional[str]:
    for prefix, base in prefixes.items():
        if iri.startswith(base):
            return f"{prefix}:{iri[len(base):]}"
    return None


def _local_name(iri: str) -> str:
    return iri.rstrip("/").split("#")[-1].split("/")[-1]


def _extract_edges(graph: Graph) -> List[Tuple[URIRef, URIRef, URIRef, Dict[str, str]]]:
    """
    Collect the logical edges of the graph as (subject, predicate, object, attributes).

    - Plain object properties between IRIs become edges.
    - ``s rdf:type [owl:Restriction; owl:onProperty p; owl:someValuesFrom o]`` becomes (s, p, o).
    - ``[owl:Axiom; annotatedSource s; annotatedProperty p; annotatedTarget o; percentage x]``
      becomes (s, p, o) with a ``percentage`` attribute.
    """
    edges = []
    for s, p, o in graph:
        if isinstance(s, BNode) or not isinstance(o, (URIRef, BNode)):
            continue
        if p == RDF.type:
            if isinstance(o, BNode) and (o, RDF.type, OWL.Restriction) in graph:
                on_property = graph.value(o, OWL.onProperty)
                filler = graph.value(o, OWL.someValuesFrom)
                if isinstance(on_property, URIRef) and isinstance(filler, URIRef):
                    edges.append((s, on_property, filler, {}))
            continue
        if isinstance(o, URIRef) and o != s:  # drop self-links such as x owl:sameAs x
            edges.append((s, p, o, {}))

    for axiom in graph.subjects(RDF.type, OWL.Axiom):
        source = graph.value(axiom, OWL.annotatedSource)
        prop = graph.value(axiom, OWL.annotatedProperty)
        target = graph.value(axiom, OWL.annotatedTarget)
        if not all(isinstance(x, URIRef) for x in (source, prop, target)):
            continue
        attrs = {"metadata": True}
        for ap, value in graph.predicate_objects(axiom):
            if isinstance(value, Literal):
                attrs[_local_name(str(ap))] = str(value)
        edges.append((source, prop, target, attrs))
    return edges


def _collect_reachable(
    edges: List[Tuple[URIRef, URIRef, URIRef, Dict[str, str]]],
    start_nodes: Iterable[URIRef],
    bottom_up: bool,
) -> List[Tuple[URIRef, URIRef, URIRef, Dict[str, str]]]:
    adjacency = defaultdict(list)
    for edge in edges:
        s, _, o, _ = edge
        adjacency[s if bottom_up else o].append(edge)
    visited, stack, selected = set(), list(start_nodes), []
    while stack:
        node = stack.pop()
        if node in visited:
            continue
        visited.add(node)
        for edge in adjacency.get(node, []):
            selected.append(edge)
            stack.append(edge[2] if bottom_up else edge[0])
    return selected


def _categorise(graph: Graph, node: URIRef, metadata_targets: set) -> str:
    types = set(graph.objects(node, RDF.type))
    if URIRef(CLUSTER["iri"]) in types:
        return "cell_cluster"
    if URIRef(DATASET["iri"]) in types:
        return "dataset"
    curie = _curie(str(node))
    if curie:
        return _PREFIX_CATEGORIES.get(curie.split(":")[0], "metadata")
    if node in metadata_targets:
        return "metadata"
    return "other"


def _node_attributes(graph: Graph, node: URIRef, metadata_targets: set) -> Dict[str, str]:
    iri = str(node)
    label = graph.value(node, RDFS.label)
    if label is None:
        label = _curie(iri) or _local_name(iri)
    types = [str(t) for t in graph.objects(node, RDF.type) if isinstance(t, URIRef)]
    attrs = {
        "iri": iri,
        "label": str(label),
        "category": _categorise(graph, node, metadata_targets),
        "type": types[0] if types else "",
    }
    annotations = defaultdict(list)
    for p, o in graph.predicate_objects(node):
        if isinstance(o, Literal) and p != RDFS.label:
            annotations[_local_name(str(p))].append(str(o))
    for key, values in annotations.items():
        if key not in _RESERVED_NODE_ATTRS:
            attrs[key] = "; ".join(sorted(set(values)))
    return attrs


def _reduce_hierarchy(nx_graph: nx.MultiDiGraph):
    for predicate in _REDUCIBLE_PREDICATES:
        hierarchy = nx.DiGraph(
            (u, v) for u, v, k in nx_graph.edges(keys=True) if k == predicate and u != v
        )
        if hierarchy.number_of_edges() == 0 or not nx.is_directed_acyclic_graph(hierarchy):
            continue
        reduced = nx.transitive_reduction(hierarchy)
        redundant = [(u, v) for u, v in hierarchy.edges if not reduced.has_edge(u, v)]
        for u, v in redundant:
            nx_graph.remove_edge(u, v, key=predicate)


def rdf_to_networkx(
    graph: Graph,
    predicate: Optional[Union[str, List[str]]] = None,
    start_node: Optional[List[str]] = None,
    bottom_up: bool = True,
    exclude_predicates: Optional[List[str]] = None,
    transitive_reduction: bool = True,
    include_metadata: bool = True,
) -> nx.MultiDiGraph:
    """
    Convert a pandasaurus_cxg RDF graph into a ``networkx.MultiDiGraph``.

    Args:
        graph: The rdflib graph.
        predicate: Only keep edges with this predicate, or with any of a list of predicates
            (full IRI, CURIE or ``ns`` local name).
        start_node: IRIs to start a traversal from. Only edges reachable from these nodes are
            kept. Without it the whole graph is converted.
        bottom_up: Follow edges from subject to object (towards parents) when True, or from
            object to subject (towards children) when False.
        exclude_predicates: Predicates whose edges are dropped (e.g. ``dcterms:source``).
        transitive_reduction: Remove redundant ``subcluster of`` and ``subClassOf`` edges.
        include_metadata: Keep the metadata edges added by ``add_metadata_nodes`` (tissue,
            disease, development stage, ...), labelled with the percentage of cells.

    Returns:
        A MultiDiGraph keyed by node IRI. Nodes have ``iri``, ``label``, ``category``, ``type``
        and one attribute per literal annotation (e.g. ``cell_count``). Edges are keyed by
        predicate IRI and have ``predicate``, ``label``, ``directed`` and, for metadata edges,
        ``percentage``.
    """
    predicates = [predicate] if isinstance(predicate, str) else list(predicate or [])
    predicate_uris = {resolve_predicate(graph, p) for p in predicates}
    excluded = {resolve_predicate(graph, p) for p in exclude_predicates or []}

    edges = _extract_edges(graph)
    if not include_metadata:
        edges = [e for e in edges if not e[3].get("metadata")]
    if predicate_uris:
        edges = [e for e in edges if e[1] in predicate_uris]
    if excluded:
        edges = [e for e in edges if e[1] not in excluded]
    start_uris = [URIRef(n) for n in start_node] if start_node else []
    if start_uris:
        edges = _collect_reachable(edges, start_uris, bottom_up)

    metadata_targets = {o for _, _, o, attrs in edges if attrs.get("metadata")}
    nx_graph = nx.MultiDiGraph()
    for node in set(start_uris) | {e[0] for e in edges} | {e[2] for e in edges}:
        nx_graph.add_node(str(node), **_node_attributes(graph, node, metadata_targets))

    for s, p, o, attrs in edges:
        u, v, key = str(s), str(o), str(p)
        directed = p != OWL.sameAs
        if not directed and nx_graph.has_edge(v, u, key=key):
            continue
        p_label = graph.value(p, RDFS.label)
        edge_attrs = {
            "predicate": key,
            "label": str(p_label) if p_label is not None else predicate_label(p),
            "directed": directed,
        }
        edge_attrs.update(attrs)
        nx_graph.add_edge(u, v, key=key, **edge_attrs)

    if transitive_reduction:
        _reduce_hierarchy(nx_graph)
    return nx_graph


# --------------------------------------------------------------------------------------------
# Layout
# --------------------------------------------------------------------------------------------


def _layout_graph(nx_graph: nx.MultiDiGraph) -> nx.DiGraph:
    """Simple directed graph for layout: sameAs becomes a two-way link, self-loops are dropped."""
    layout_graph = nx.DiGraph()
    layout_graph.add_nodes_from(nx_graph.nodes)
    for u, v, data in nx_graph.edges(data=True):
        if u != v:
            layout_graph.add_edge(u, v)
    return layout_graph


def _graphviz_layout(layout_graph: nx.DiGraph, rankdir: str) -> Dict[str, Tuple[float, float]]:
    mapping = {node: i for i, node in enumerate(layout_graph.nodes)}
    relabelled = nx.relabel_nodes(layout_graph, mapping)
    pos = nx.nx_agraph.graphviz_layout(relabelled, prog="dot", args=f"-Grankdir={rankdir}")
    inverse = {i: node for node, i in mapping.items()}
    return {inverse[i]: xy for i, xy in pos.items()}


def layered_layout(
    nx_graph: nx.Graph, rankdir: str = "BT", sweeps: int = 4
) -> Dict[str, Tuple[float, float]]:
    """
    Pure-Python hierarchical layout, used when pygraphviz is not installed.

    Nodes are put in layers by longest path to the graph's sinks (parents end up on top for
    ``rankdir="BT"``). Cycles, such as ``owl:sameAs`` pairs, are collapsed first. Node order in
    each layer is improved with a few barycenter sweeps to reduce edge crossings.
    """
    layout_graph = _layout_graph(nx_graph) if nx_graph.is_multigraph() else nx.DiGraph(nx_graph)
    if layout_graph.number_of_nodes() == 0:
        return {}
    condensed = nx.condensation(layout_graph)
    members = nx.get_node_attributes(condensed, "members")

    depth: Dict[int, int] = {}
    for c in reversed(list(nx.topological_sort(condensed))):
        successors = list(condensed.successors(c))
        depth[c] = 0 if not successors else 1 + max(depth[s] for s in successors)

    layers: Dict[int, List[str]] = defaultdict(list)
    node_depth = {}
    for c, d in depth.items():
        for node in sorted(members[c]):
            layers[d].append(node)
            node_depth[node] = d

    undirected = layout_graph.to_undirected()
    width = max(len(nodes) for nodes in layers.values())
    x_pos = {}

    def place(d):
        offset = (width - len(layers[d])) / 2.0
        for i, node in enumerate(layers[d]):
            x_pos[node] = offset + i

    for d in layers:
        place(d)
    max_depth = max(layers)
    for sweep in range(sweeps):
        sequence = range(1, max_depth + 1) if sweep % 2 == 0 else range(max_depth - 1, -1, -1)
        for d in sequence:
            reference = d - 1 if sweep % 2 == 0 else d + 1

            def barycenter(node):
                neighbours = [n for n in undirected[node] if node_depth[n] == reference]
                if not neighbours:
                    return x_pos[node]
                return sum(x_pos[n] for n in neighbours) / len(neighbours)

            layers[d].sort(key=barycenter)
            place(d)

    # Coordinate refinement: pull nodes towards their neighbours while keeping the order
    # within each layer and a minimum gap of 1.
    for _ in range(sweeps):
        for d in list(range(max_depth + 1)) + list(range(max_depth, -1, -1)):
            nodes = layers[d]
            targets = []
            for node in nodes:
                neighbours = [n for n in undirected[node] if node_depth[n] != d]
                targets.append(
                    sum(x_pos[n] for n in neighbours) / len(neighbours)
                    if neighbours
                    else x_pos[node]
                )
            placed = []
            for t in targets:
                placed.append(t if not placed else max(t, placed[-1] + 1.0))
            shift = (sum(targets) - sum(placed)) / len(placed)
            for node, x in zip(nodes, placed):
                x_pos[node] = x + shift
    min_x = min(x_pos.values())

    pos = {}
    for node, d in node_depth.items():
        x = x_pos[node] - min_x
        if rankdir == "BT":
            pos[node] = (x, float(-d))
        elif rankdir == "TB":
            pos[node] = (x, float(d))
        elif rankdir == "RL":
            pos[node] = (float(d), -x)
        else:  # LR
            pos[node] = (float(-d), -x)
    return pos


def compute_layout(
    nx_graph: nx.Graph, layout: str = "auto", rankdir: str = "BT"
) -> Dict[str, Tuple[float, float]]:
    """
    Compute node positions.

    Args:
        nx_graph: Graph to lay out.
        layout: ``"auto"`` (graphviz dot when pygraphviz is installed, else ``"layered"``),
            ``"dot"``, ``"layered"`` or ``"spring"``.
        rankdir: Where edge targets (parents) go: ``"BT"`` on top, ``"TB"`` at the bottom,
            ``"RL"`` on the left, ``"LR"`` on the right. ``"RL"`` suits wide, shallow trees.
    """
    if layout == "spring":
        return nx.spring_layout(_layout_graph(nx_graph), seed=42)
    if layout in ("auto", "dot"):
        try:
            import pygraphviz  # noqa: F401
        except ImportError:
            if layout == "dot":
                raise ImportError(
                    "The 'dot' layout needs pygraphviz. Install it with "
                    "`pip install pandasaurus_cxg[layout]` or use layout='layered'."
                )
        else:
            return _graphviz_layout(_layout_graph(nx_graph), rankdir)
    return layered_layout(nx_graph, rankdir)


# --------------------------------------------------------------------------------------------
# Rendering helpers
# --------------------------------------------------------------------------------------------


def _edge_style(data: Dict) -> Tuple[str, str, bool, bool]:
    if data.get("metadata"):
        return _EDGE_STYLES[METADATA_EDGE]
    return _EDGE_STYLES.get(data.get("predicate"), _DEFAULT_EDGE_STYLE)


def _edge_text(data: Dict) -> Optional[str]:
    if "percentage" in data:
        return f"{float(data['percentage']):.1f}%"
    return None


def _cell_counts(nx_graph: nx.Graph) -> Dict[str, float]:
    counts = {}
    for node, data in nx_graph.nodes(data=True):
        try:
            counts[node] = float(data.get("cell_count"))
        except (TypeError, ValueError):
            continue
    return counts


def _node_sizes(nx_graph: nx.Graph, min_size: float, max_size: float, default: float) -> Dict:
    counts = _cell_counts(nx_graph)
    sizes = {node: default for node in nx_graph.nodes}
    if counts:
        low, high = min(counts.values()), max(counts.values())
        for node, count in counts.items():
            ratio = 0.5 if high == low else ((count - low) / (high - low)) ** 0.5
            sizes[node] = min_size + ratio * (max_size - min_size)
    return sizes


def _tooltip(data: Dict) -> str:
    lines = [data.get("label", ""), data.get("iri", "")]
    category = data.get("category")
    if category:
        lines.append(f"category: {CATEGORY_LABELS.get(category, category)}")
    for key in sorted(k for k in data if k not in _RESERVED_NODE_ATTRS):
        lines.append(f"{key}: {data[key]}")
    return "\n".join(line for line in lines if line)


# --------------------------------------------------------------------------------------------
# Static rendering (matplotlib)
# --------------------------------------------------------------------------------------------


def draw_static(
    nx_graph: nx.MultiDiGraph,
    ax=None,
    layout: str = "auto",
    rankdir: str = "BT",
    figsize: Optional[Tuple[float, float]] = None,
    label_width: int = 20,
    font_size: int = 8,
    show_legend: bool = True,
    file_path: Optional[str] = None,
):
    """
    Draw a graph from :func:`rdf_to_networkx` with matplotlib.

    Nodes are coloured by category and cell clusters are sized by ``cell_count``. Edge colour
    and line style show the relation; metadata edges are labelled with their percentage.

    Args:
        nx_graph: Graph from :func:`rdf_to_networkx`.
        ax: Matplotlib axes to draw on. A new figure is created when omitted.
        layout: See :func:`compute_layout`.
        rankdir: ``"BT"`` (parents on top), ``"TB"``, ``"RL"`` (parents left) or ``"LR"``.
        figsize: Figure size. Worked out from the layout when omitted.
        label_width: Characters per line before node labels wrap.
        font_size: Font size of node labels.
        show_legend: Draw a legend for node categories and edge types.
        file_path: Save the figure here (format from the extension, e.g. .png, .svg, .pdf).

    Returns:
        (figure, axes)
    """
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D

    pos = compute_layout(nx_graph, layout, rankdir)

    if ax is None:
        if figsize is None:
            xs = [x for x, _ in pos.values()] or [0]
            ys = [y for _, y in pos.values()] or [0]
            columns = len({round(x, 3) for x in xs})
            rows = len({round(y, 3) for y in ys})
            if rankdir in ("LR", "RL"):
                figsize = (min(max(8, columns * 3.0), 40), min(max(6, rows * 0.6), 40))
            else:
                figsize = (min(max(8, columns * 1.8), 40), min(max(6, rows * 1.6), 40))
        fig, ax = plt.subplots(figsize=figsize)
    else:
        fig = ax.figure

    nodes = list(nx_graph.nodes)
    sizes = _node_sizes(nx_graph, min_size=300, max_size=2200, default=500)
    node_size_list = [sizes[n] for n in nodes]

    # edges, grouped by style
    groups = defaultdict(list)
    for u, v, k, data in nx_graph.edges(keys=True, data=True):
        label = METADATA_EDGE_LABEL if data.get("metadata") else data.get("label", "")
        groups[(_edge_style(data), label)].append((u, v))
    edge_legend = {}
    for ((colour, linestyle, _, directed), label), edgelist in groups.items():
        nx.draw_networkx_edges(
            nx_graph,
            pos,
            edgelist=edgelist,
            ax=ax,
            nodelist=nodes,
            node_size=node_size_list,
            edge_color=colour,
            style=linestyle,
            width=1.2,
            arrows=True,
            arrowstyle="-|>" if directed else "-",
            arrowsize=12,
        )
        edge_legend.setdefault(label, Line2D([], [], color=colour, linestyle=linestyle))

    edge_texts = {}
    for u, v, data in nx_graph.edges(data=True):
        text = _edge_text(data)
        if text:
            edge_texts[(u, v)] = text
    if edge_texts:
        nx.draw_networkx_edge_labels(
            nx.DiGraph(list(edge_texts)),
            pos,
            edge_labels=edge_texts,
            label_pos=0.25,
            ax=ax,
            font_size=font_size - 1,
            font_color="#444444",
            bbox={"boxstyle": "round,pad=0.15", "fc": "white", "ec": "none", "alpha": 0.8},
        )

    # nodes, grouped by category so they show up in the legend
    by_category = defaultdict(list)
    for node, data in nx_graph.nodes(data=True):
        by_category[data.get("category", "other")].append(node)
    for category in CATEGORY_COLOURS:
        members = by_category.get(category)
        if not members:
            continue
        nx.draw_networkx_nodes(
            nx_graph,
            pos,
            nodelist=members,
            ax=ax,
            node_size=[sizes[n] for n in members],
            node_color=CATEGORY_COLOURS[category],
            edgecolors="#333333",
            linewidths=0.8,
            label=CATEGORY_LABELS[category],
        )

    # labels below each node, sized to clear the marker
    for node, data in nx_graph.nodes(data=True):
        x, y = pos[node]
        label = "\n".join(textwrap.wrap(data.get("label", ""), width=label_width))
        offset = (sizes[node] ** 0.5) / 2 + 2
        horizontal = rankdir in ("LR", "RL")
        ax.annotate(
            label,
            (x, y),
            xytext=(offset, 0) if horizontal else (0, -offset),
            textcoords="offset points",
            ha="left" if horizontal else "center",
            va="center" if horizontal else "top",
            fontsize=font_size,
            bbox={"boxstyle": "round,pad=0.2", "fc": "white", "ec": "none", "alpha": 0.75},
            zorder=5,
        )

    if show_legend:
        category_handles = ax.get_legend_handles_labels()
        for handle in category_handles[0]:
            if hasattr(handle, "set_sizes"):
                handle.set_sizes([120])
        handles = category_handles[0] + list(edge_legend.values())
        labels = category_handles[1] + list(edge_legend.keys())
        ax.legend(
            handles,
            labels,
            loc="upper left",
            bbox_to_anchor=(1.0, 1.0),
            frameon=False,
            fontsize=font_size + 1,
        )

    ax.margins(0.12)
    ax.set_axis_off()
    fig.tight_layout()
    if file_path:
        fig.savefig(file_path, dpi=200, bbox_inches="tight")
    return fig, ax


# --------------------------------------------------------------------------------------------
# Interactive rendering (pyvis)
# --------------------------------------------------------------------------------------------

_TOOLTIP_CSS = (
    "<style>"
    "div.vis-tooltip{white-space:pre-line !important;max-width:420px;font-family:sans-serif;}"
    "#pcxg-legend{position:absolute;top:10px;left:10px;background:rgba(255,255,255,.9);"
    "padding:8px 10px;border:1px solid #ddd;border-radius:4px;font:12px sans-serif;z-index:10}"
    "#pcxg-legend span{display:inline-block;width:12px;height:12px;border-radius:50%;"
    "margin-right:6px;vertical-align:middle;border:1px solid #333}"
    "</style>"
)


def _edge_legend(nx_graph: nx.Graph) -> Dict[str, Tuple[str, str, bool, bool]]:
    legend = {}
    for _, _, data in nx_graph.edges(data=True):
        label = METADATA_EDGE_LABEL if data.get("metadata") else data.get("label", "")
        legend.setdefault(label, _edge_style(data))
    return legend


def _legend_html(nx_graph: nx.Graph) -> str:
    categories = {d.get("category", "other") for _, d in nx_graph.nodes(data=True)}
    rows = "".join(
        f'<div><span style="background:{CATEGORY_COLOURS[c]}"></span>'
        f"{html.escape(CATEGORY_LABELS[c])}</div>"
        for c in CATEGORY_COLOURS
        if c in categories
    )
    for label, (colour, _, dashes, _) in _edge_legend(nx_graph).items():
        line = "dashed" if dashes else "solid"
        rows += (
            f'<div><i style="display:inline-block;width:18px;margin-right:6px;'
            f'vertical-align:middle;border-top:2px {line} {colour}"></i>'
            f"{html.escape(label)}</div>"
        )
    return f'<div id="pcxg-legend">{rows}</div>'


def build_pyvis_network(
    nx_graph: nx.MultiDiGraph,
    hierarchical: bool = True,
    height: str = "800px",
    width: str = "100%",
    label_width: int = 25,
    notebook: bool = False,
):
    """
    Build a ``pyvis.network.Network`` from a graph made by :func:`rdf_to_networkx`.

    Raises:
        ImportError: If pyvis is not installed.
    """
    try:
        from pyvis.network import Network
    except ImportError as e:
        raise ImportError(
            "Interactive visualisation needs pyvis. Install it with "
            "`pip install pandasaurus_cxg[viz]` or `pip install pyvis`."
        ) from e

    net = Network(
        height=height,
        width=width,
        directed=True,
        notebook=notebook,
        cdn_resources="in_line",
    )
    sizes = _node_sizes(nx_graph, min_size=12, max_size=45, default=15)
    for node, data in nx_graph.nodes(data=True):
        net.add_node(
            node,
            label="\n".join(textwrap.wrap(data.get("label", ""), width=label_width)),
            title=_tooltip(data),
            color=CATEGORY_COLOURS.get(data.get("category", "other")),
            size=sizes[node],
            shape="dot",
        )
    for u, v, data in nx_graph.edges(data=True):
        colour, _, dashes, directed = _edge_style(data)
        title = data.get("label", "")
        if "percentage" in data:
            title = f"{title}: {data['percentage']}%"
        net.add_edge(
            u,
            v,
            title=title,
            label=_edge_text(data) or "",
            color=colour,
            dashes=dashes,
            arrows="to" if directed else "",
            font={"size": 10, "align": "middle"},
        )

    options = {
        "interaction": {"hover": True, "navigationButtons": True, "tooltipDelay": 150},
        "edges": {"smooth": {"type": "cubicBezier", "roundness": 0.4}},
        "nodes": {"font": {"size": 14}},
    }
    if hierarchical:
        options["layout"] = {
            "hierarchical": {
                "enabled": True,
                "direction": "DU",
                "sortMethod": "directed",
                "levelSeparation": 160,
                "nodeSpacing": 200,
                "shakeTowards": "roots",
            }
        }
        options["physics"] = {
            "hierarchicalRepulsion": {"nodeDistance": 200, "avoidOverlap": 1},
            "solver": "hierarchicalRepulsion",
            "stabilization": {"iterations": 300},
        }
    else:
        options["physics"] = {
            "solver": "forceAtlas2Based",
            "stabilization": {"iterations": 300},
        }
    net.set_options(json.dumps(options))
    return net


def draw_interactive(
    nx_graph: nx.MultiDiGraph,
    output_path: str = "graph.html",
    hierarchical: bool = True,
    height: str = "800px",
    notebook: bool = False,
) -> Union[str, "IPython.display.HTML"]:  # noqa: F821
    """
    Render a graph from :func:`rdf_to_networkx` as a standalone interactive HTML page (pyvis).

    Hover a node to see its IRI and annotations; drag, zoom and pan to explore.

    Args:
        nx_graph: Graph from :func:`rdf_to_networkx`.
        output_path: Where to write the HTML file.
        hierarchical: Use a hierarchical layout (parents on top) instead of a force layout.
        height: Height of the canvas.
        notebook: Also return an IPython HTML object that shows the graph inline in Jupyter.

    Returns:
        The output path, or an ``IPython.display.HTML`` object when ``notebook`` is True.
    """
    net = build_pyvis_network(nx_graph, hierarchical=hierarchical, height=height)
    page = net.generate_html()
    page = page.replace("</head>", _TOOLTIP_CSS + "</head>", 1)
    page = page.replace("<body>", "<body>" + _legend_html(nx_graph), 1)
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(page)

    if notebook:
        from IPython.display import HTML

        frame_height = int(height.rstrip("px")) + 30 if height.endswith("px") else 830
        return HTML(
            f'<iframe srcdoc="{html.escape(page, quote=True)}" width="100%" '
            f'height="{frame_height}" style="border:none"></iframe>'
        )
    return output_path
