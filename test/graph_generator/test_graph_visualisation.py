import builtins

import matplotlib
import matplotlib.figure
import networkx as nx
import pytest
from rdflib import DCTERMS, OWL, RDF, RDFS, BNode, Graph, Literal, Namespace, URIRef

from pandasaurus_cxg.graph_generator import graph_visualisation
from pandasaurus_cxg.graph_generator.graph_predicates import (
    CLUSTER,
    CONSIST_OF,
    DATASET,
    SUBCLUSTER_OF,
)
from pandasaurus_cxg.graph_generator.graph_visualisation import (
    compute_layout,
    draw_interactive,
    draw_static,
    layered_layout,
    rdf_to_networkx,
    resolve_predicate,
)

matplotlib.use("Agg")

NS = Namespace("http://example.org/")
OBO = Namespace("http://purl.obolibrary.org/obo/")
SUBCLUSTER = URIRef(SUBCLUSTER_OF["iri"])
CONSISTS = URIRef(CONSIST_OF["iri"])

parent = NS["parent"]
child_a = NS["child_a"]
child_b = NS["child_b"]
grandchild = NS["grandchild"]
dataset = NS["dataset"]
cl_parent = OBO["CL_0000236"]
cl_child = OBO["CL_0000788"]
uberon = OBO["UBERON_0000178"]
untyped_target = NS["unknown_metadata"]


def _add_restriction(graph, cluster, cell_type):
    restriction = BNode()
    graph.add((restriction, RDF.type, OWL.Restriction))
    graph.add((restriction, OWL.onProperty, CONSISTS))
    graph.add((restriction, OWL.someValuesFrom, cell_type))
    graph.add((cluster, RDF.type, restriction))


def _add_metadata(graph, cluster, prop, target, percentage):
    axiom = BNode()
    graph.add((axiom, RDF.type, OWL.Axiom))
    graph.add((axiom, OWL.annotatedSource, cluster))
    graph.add((axiom, OWL.annotatedProperty, prop))
    graph.add((axiom, OWL.annotatedTarget, target))
    graph.add((axiom, NS["percentage"], Literal(percentage)))


@pytest.fixture
def graph():
    g = Graph()
    g.bind("ns", NS)
    g.bind("obo", OBO)
    g.add((SUBCLUSTER, RDFS.label, Literal(SUBCLUSTER_OF["label"])))
    g.add((dataset, RDF.type, URIRef(DATASET["iri"])))
    for cluster, label, count in [
        (parent, "B", "100"),
        (child_a, "B naive", "60"),
        (child_b, "B memory", "40"),
        (grandchild, "B naive IFN", "10"),
    ]:
        g.add((cluster, RDF.type, URIRef(CLUSTER["iri"])))
        g.add((cluster, RDFS.label, Literal(label)))
        g.add((cluster, NS["cell_count"], Literal(count)))
        g.add((cluster, DCTERMS.source, dataset))
    g.add((child_a, SUBCLUSTER, parent))
    g.add((child_b, SUBCLUSTER, parent))
    g.add((grandchild, SUBCLUSTER, child_a))
    # redundant edge, removed by transitive reduction
    g.add((grandchild, SUBCLUSTER, parent))
    # sameAs pair forms a cycle
    g.add((child_a, OWL.sameAs, child_b))
    g.add((child_b, OWL.sameAs, child_a))
    g.add((child_a, OWL.sameAs, child_a))  # self-link, as generate_rdf_graph can produce
    for term, label in [(cl_parent, "B cell"), (cl_child, "naive B cell"), (uberon, "blood")]:
        g.add((term, RDF.type, OWL.Class))
        g.add((term, RDFS.label, Literal(label)))
    g.add((cl_child, RDFS.subClassOf, cl_parent))
    _add_restriction(g, parent, cl_parent)
    _add_restriction(g, child_a, cl_child)
    _add_metadata(g, parent, NS["tissue"], uberon, "75.00")
    _add_metadata(g, parent, NS["tissue"], untyped_target, "25.00")
    return g


def _edges(nx_graph, key=None):
    return {(u, v) for u, v, k in nx_graph.edges(keys=True) if key is None or k == str(key)}


def test_resolve_predicate(graph):
    assert resolve_predicate(graph, None) is None
    assert resolve_predicate(graph, SUBCLUSTER_OF["iri"]) == SUBCLUSTER
    assert resolve_predicate(graph, "obo:RO_0015003") == SUBCLUSTER
    assert resolve_predicate(graph, "UBERON:0000178") == uberon
    assert resolve_predicate(graph, "tissue") == NS["tissue"]


def test_full_graph_with_cycles_converts(graph):
    nx_graph = rdf_to_networkx(graph)
    assert isinstance(nx_graph, nx.MultiDiGraph)
    # sameAs is collapsed to a single undirected edge
    same_as = _edges(nx_graph, OWL.sameAs)
    assert len(same_as) == 1
    edge = next(iter(nx_graph.get_edge_data(*next(iter(same_as))).values()))
    assert edge["directed"] is False


def test_node_attributes_and_categories(graph):
    nx_graph = rdf_to_networkx(graph)
    nodes = nx_graph.nodes
    assert nodes[str(parent)]["category"] == "cell_cluster"
    assert nodes[str(parent)]["label"] == "B"
    assert nodes[str(parent)]["cell_count"] == "100"
    assert nodes[str(cl_child)]["category"] == "cell_type"
    assert nodes[str(uberon)]["category"] == "anatomy"
    assert nodes[str(dataset)]["category"] == "dataset"
    # metadata target without a type or label still works
    assert nodes[str(untyped_target)]["category"] == "metadata"
    assert nodes[str(untyped_target)]["label"] == "unknown_metadata"


def test_restrictions_become_edges(graph):
    nx_graph = rdf_to_networkx(graph)
    assert _edges(nx_graph, CONSISTS) == {
        (str(parent), str(cl_parent)),
        (str(child_a), str(cl_child)),
    }
    data = nx_graph.get_edge_data(str(parent), str(cl_parent))[str(CONSISTS)]
    assert data["label"] == CONSIST_OF["label"]


def test_restrictions_become_edges_with_start_node(graph):
    nx_graph = rdf_to_networkx(graph, start_node=[str(grandchild)])
    assert (str(child_a), str(cl_child)) in _edges(nx_graph, CONSISTS)
    assert (str(cl_child), str(cl_parent)) in _edges(nx_graph, RDFS.subClassOf)


def test_metadata_percentage_on_edges(graph):
    nx_graph = rdf_to_networkx(graph)
    data = nx_graph.get_edge_data(str(parent), str(uberon))[str(NS["tissue"])]
    assert data["percentage"] == "75.00"
    assert data["metadata"] is True


def test_include_metadata_false(graph):
    nx_graph = rdf_to_networkx(graph, include_metadata=False)
    assert str(uberon) not in nx_graph
    assert str(untyped_target) not in nx_graph


def test_transitive_reduction(graph):
    reduced = rdf_to_networkx(graph, predicate="obo:RO_0015003")
    assert (str(grandchild), str(parent)) not in _edges(reduced)
    assert (str(grandchild), str(child_a)) in _edges(reduced)
    full = rdf_to_networkx(graph, predicate="obo:RO_0015003", transitive_reduction=False)
    assert (str(grandchild), str(parent)) in _edges(full)


def test_predicate_filter_and_exclude(graph):
    nx_graph = rdf_to_networkx(graph, predicate=SUBCLUSTER_OF["iri"])
    assert {k for _, _, k in nx_graph.edges(keys=True)} == {SUBCLUSTER_OF["iri"]}
    no_source = rdf_to_networkx(graph, exclude_predicates=[str(DCTERMS.source)])
    assert str(DCTERMS.source) not in {k for _, _, k in no_source.edges(keys=True)}


def test_top_down_traversal(graph):
    nx_graph = rdf_to_networkx(
        graph, predicate="obo:RO_0015003", start_node=[str(parent)], bottom_up=False
    )
    assert set(nx_graph.nodes) == {str(parent), str(child_a), str(child_b), str(grandchild)}


def test_graphml_export(graph, tmp_path):
    nx.write_graphml(rdf_to_networkx(graph), tmp_path / "graph.graphml")


def test_layered_layout_puts_parents_on_top(graph):
    nx_graph = rdf_to_networkx(graph, predicate="obo:RO_0015003")
    pos = layered_layout(nx_graph, rankdir="BT")
    assert pos[str(parent)][1] > pos[str(child_a)][1] > pos[str(grandchild)][1]
    pos = layered_layout(nx_graph, rankdir="RL")
    assert pos[str(parent)][0] < pos[str(child_a)][0]


def test_layered_layout_handles_cycles(graph):
    pos = layered_layout(rdf_to_networkx(graph))
    assert len(pos) == rdf_to_networkx(graph).number_of_nodes()


def test_compute_layout_without_pygraphviz(graph, monkeypatch):
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name == "pygraphviz":
            raise ImportError
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    nx_graph = rdf_to_networkx(graph)
    assert set(compute_layout(nx_graph, "auto")) == set(nx_graph.nodes)
    with pytest.raises(ImportError):
        compute_layout(nx_graph, "dot")


@pytest.mark.parametrize("rankdir", ["BT", "RL"])
def test_draw_static(graph, tmp_path, rankdir):
    output = tmp_path / "graph.png"
    fig, ax = draw_static(
        rdf_to_networkx(graph), layout="layered", rankdir=rankdir, file_path=str(output)
    )
    assert output.exists() and output.stat().st_size > 0
    legend_labels = [t.get_text() for t in ax.get_legend().get_texts()]
    assert "Cell cluster" in legend_labels
    assert graph_visualisation.METADATA_EDGE_LABEL in legend_labels
    matplotlib.pyplot.close(fig)


def test_draw_interactive(graph, tmp_path):
    pytest.importorskip("pyvis")
    output = tmp_path / "graph.html"
    result = draw_interactive(rdf_to_networkx(graph), output_path=str(output))
    assert result == str(output)
    page = output.read_text()
    assert "B naive IFN" in page
    assert "pcxg-legend" in page
    assert "75.0%" in page


def test_draw_interactive_without_pyvis(graph, monkeypatch):
    real_import = builtins.__import__

    def fake_import(name, *args, **kwargs):
        if name.startswith("pyvis"):
            raise ImportError
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    with pytest.raises(ImportError, match="pyvis"):
        draw_interactive(rdf_to_networkx(graph), output_path="unused.html")


def test_self_links_dropped(graph):
    nx_graph = rdf_to_networkx(graph)
    assert nx.number_of_selfloops(nx_graph) == 0


def test_predicate_list(graph):
    nx_graph = rdf_to_networkx(graph, predicate=["obo:RO_0015003", str(CONSISTS)])
    assert {k for _, _, k in nx_graph.edges(keys=True)} == {SUBCLUSTER_OF["iri"], str(CONSISTS)}


# --- GraphGenerator.to_networkx / visualize_rdf_graph ------------------------------------------


@pytest.fixture
def generator(graph):
    from pandasaurus_cxg.graph_generator.graph_generator import GraphGenerator

    gg = GraphGenerator.__new__(GraphGenerator)  # skip the AnnData pipeline
    gg.ns = NS
    gg.graph = graph
    return gg


def test_generator_to_networkx_node_selector(generator):
    nx_graph = generator.to_networkx(
        node_selector={"property": "label", "value": "B naive IFN"}, include_metadata=False
    )
    assert {str(grandchild), str(child_a), str(parent), str(cl_child)} <= set(nx_graph.nodes)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"predicate": "nonexistent"},
        {"start_node": ["http://example.org/missing"]},
        {"node_selector": {"property": "label"}},
        {"node_selector": {"property": "label", "value": "no such label"}},
    ],
)
def test_generator_to_networkx_errors(generator, kwargs):
    with pytest.raises(ValueError):
        generator.to_networkx(**kwargs)


def test_generator_to_networkx_file_path(generator, graph, tmp_path):
    ttl = tmp_path / "graph.ttl"
    graph.serialize(ttl, format="ttl")
    generator.graph = Graph()
    nx_graph = generator.to_networkx(file_path=str(ttl), predicate="obo:RO_0015003")
    assert nx_graph.number_of_edges() == 3


def test_generator_visualize_static(generator, tmp_path, monkeypatch):
    output = tmp_path / "graph.png"
    fig = generator.visualize_rdf_graph(
        start_node=[str(grandchild)], layout="layered", output_path=str(output), show=False
    )
    assert isinstance(fig, matplotlib.figure.Figure)
    assert output.exists()
    matplotlib.pyplot.close(fig)

    # once shown, nothing is returned so Jupyter does not display the figure twice
    monkeypatch.setattr(matplotlib.pyplot, "show", lambda: None)
    assert generator.visualize_rdf_graph(predicate="obo:RO_0015003", layout="layered") is None
    matplotlib.pyplot.close("all")


def test_generator_visualize_interactive(generator, tmp_path):
    pytest.importorskip("pyvis")
    output = tmp_path / "graph.html"
    result = generator.visualize_rdf_graph(
        predicate=["obo:RO_0015003", str(CONSISTS)],
        interactive=True,
        output_path=str(output),
        show=False,
    )
    assert result == str(output)
    assert "B naive IFN" in output.read_text()
