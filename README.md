# pandasaurus_cxg

STATUS: early Beta

A library for retrieving and leveraging the semantic context of ontology annotation in [CxG standard](https://github.com/chanzuckerberg/single-cell-curation/blob/main/schema/3.0.0/schema.md) [AnnData files](https://anndata.readthedocs.io/en/latest/).

Slide summarising intended functionality
![image](https://github.com/INCATools/pandasaurus_cxg/assets/112839/3082dcd2-dd2f-469d-9076-4eabcc83130d)

## Installation

Available on [PyPi](https://pypi.org/project/pandasaurus-cxg)

$ pip3 install pandasaurus_cxg

Optional extras for graph visualisation:

```
pip3 install "pandasaurus_cxg[viz]"     # interactive HTML graphs (pyvis)
pip3 install "pandasaurus_cxg[layout]"  # graphviz "dot" layout for static figures (pygraphviz)
```

Without `layout`, static figures use a built-in layered layout, so pygraphviz is no longer required.

#### Detailed installation guide for pygraphviz issue

During installation of the `layout` extra, the pygraphviz package installation sometimes fails on **macOS** because Graphviz may be 
installed in a location that is not on the default search path. In this case, it may be necessary to manually 
specify the path to the graphviz include and/or library directories. To do that use following instructions and install 
pygraphviz manually.

```
brew install graphviz
export CFLAGS="-I$(brew --prefix graphviz)/include"
export LDFLAGS="-L$(brew --prefix graphviz)/lib"
pip install pygraphviz
```

## Usage

The `AnndataEnricher` and `AnndataAnalyzer` classes can be used both individually and in conjunction with the `AnndataEnrichmentAnalyzer` wrapper class. The `AnndataEnrichmentAnalyzer` class serves as a convenient way to leverage the functionalities of both `AnndataEnricher` and `AnndataAnalyzer`.

### Using AnndataEnricher and AnndataAnalyzer Individually

You can use the `AnndataEnricher` and `AnndataAnalyzer` classes separately to perform specific tasks on your data. For instance, `AnndataEnricher` facilitates data enrichment, while `AnndataAnalyzer` provides various analysis tools for Anndata objects.

```python
from pandasaurus_cxg.anndata_enricher import AnndataEnricher
ade = AnndataEnricher.from_file_path("test/data/modified_human_kidney.h5ad")
ade.simple_enrichment()
ade.minimal_slim_enrichment(["blood_and_immune_upper_slim"])
```

```python
from pandasaurus_cxg.anndata_analyzer import AnndataAnalyzer
ada = AnndataAnalyzer.from_file_path("./immune_example.h5ad", author_cell_type_list = ['subclass.full', 'subclass.l3', 'subclass.l2', 'subclass.l1', 'class', 'author_cell_type'])
ada.co_annotation_report()
```

### Using AnndataEnrichmentAnalyzer Wrapper

The AnndataEnrichmentAnalyzer class wraps the functionality of both AnndataEnricher and AnndataAnalyzer, offering a seamless way to perform enrichment and analysis in one go.

```python
from pandasaurus_cxg.enrichment_analysis import AnndataEnrichmentAnalyzer
from pandasaurus_cxg.graph_generator.graph_generator import GraphGenerator
aea = AnndataEnrichmentAnalyzer("test/data/modified_human_kidney.h5ad")
aea.contextual_slim_enrichment()
aea.co_annotation_report()
gg = GraphGenerator(aea)
gg.generate_rdf_graph()
gg.set_label_adding_priority(["class", "cell_type", "subclass.l1", "subclass.l1", "subclass.full", "subclass.l2", "subclass.l3"])
gg.add_label_to_terms()
gg.enrich_rdf_graph()
gg.save_rdf_graph(file_name="kidney_new", _format="ttl")
```
### Visualising the graph

`visualize_rdf_graph` starts from one or more nodes and follows relations up (`bottom_up=True`, towards
parents) or down (`bottom_up=False`, towards children). Nodes are coloured by category (cell cluster,
CL cell type, tissue, disease, ...), clusters are sized by cell count and metadata edges show the
percentage of cells.

```python
traversal = {
    # start node: match a label or annotation; cluster IRIs change each time the graph is generated
    "node_selector": {"property": "label", "value": "B cell"},  # or "start_node": ["<IRI>", ...]
    # relations to follow: None for all, or one/several as IRI, CURIE or local name
    "predicate": ["obo:RO_0015003", "obo:RO_0002473"],  # subcluster of + composed primarily of
    "bottom_up": True,
    "include_metadata": False,  # True adds tissue/disease/... edges with % of cells
}
gg.visualize_rdf_graph(**traversal, output_path="traversal.png", show=False)  # static figure
gg.visualize_rdf_graph(**traversal, interactive=True, output_path="traversal.html", show=False)  # needs `viz`

# whole cluster hierarchy, parents on the left (suits wide, shallow trees)
gg.visualize_rdf_graph(predicate="obo:RO_0015003", rankdir="RL")
```

The interactive page is self-contained: hover a node for its IRI and annotations, drag and zoom to
explore. In Jupyter it is also shown inline. Other options: `exclude_predicates` (e.g.
`["dcterms:source"]`), `layout` (`"auto"`, `"dot"`, `"layered"`, `"spring"`), `rankdir` (`"BT"`,
`"TB"`, `"LR"`, `"RL"`) and `file_path` to read a saved TTL file instead of the generated graph.

To use another tool, get the networkx graph and export it, e.g. to GraphML for Cytoscape or Gephi:

```python
import networkx as nx
G = gg.to_networkx(exclude_predicates=["dcterms:source"], include_metadata=False)
nx.write_graphml(G, "graph.graphml")
```

More examples and detailed explanation can be found in jupyter notebook given in [Snippets](#Snippets)

## Snippets

https://github.com/INCATools/pandasaurus_cxg/blob/main/walkthrough.ipynb

## Running the tests

```shell
poetry install --with dev
poetry run pytest test
```

The tests don't need network access. The enrichment tests replay recorded Ubergraph responses from `test/data/sparql_cassette.json`, so their expected values don't change when the ontologies do. The `PANDASAURUS_SPARQL` environment variable switches modes:

- `PANDASAURUS_SPARQL=live`: query Ubergraph instead. This is how CI's weekly run checks for ontology changes.
- `PANDASAURUS_SPARQL=record`: query Ubergraph and rewrite the cassette. Run the whole suite in this mode, then update any expected values that changed. Re-record when the tests start making new queries, for example after a pandasaurus upgrade; the error message for a query that isn't in the cassette says so.

The test datasets in `test/data` are slimmed copies of CELLxGENE datasets, built by `test/data/build_fixtures.py`.

## Library Documentation

https://incatools.github.io/pandasaurus_cxg/

## Roadmap

https://github.com/INCATools/pandasaurus_cxg/blob/main/ROADMAP.md
