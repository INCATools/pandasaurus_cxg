Introduction
------------

STATUS: early Beta

A library for retrieving and leveraging the semantic context of ontology annotation in [CxG standard](https://github.com/chanzuckerberg/single-cell-curation/blob/main/schema/3.0.0/schema.md) [AnnData files](https://anndata.readthedocs.io/en/latest/).

Slide summarising intended functionality
![image](https://github.com/INCATools/pandasaurus_cxg/assets/112839/3082dcd2-dd2f-469d-9076-4eabcc83130d)

Installation
=============

Available on [PyPi](https://pypi.org/project/pandasaurus-cxg/0.1.1/)

$ pip3 install pandasaurus_cxg

Usage
======

The `AnndataEnricher` and `AnndataAnalyzer` classes can be used both individually and in conjunction with the `AnndataEnrichmentAnalyzer` wrapper class. The `AnndataEnrichmentAnalyzer` class serves as a convenient way to leverage the functionalities of both `AnndataEnricher` and `AnndataAnalyzer`.

Using AnndataEnricher and AnndataAnalyzer Individually
======================================================

You can use the `AnndataEnricher` and `AnndataAnalyzer` classes separately to perform specific tasks on your data. For instance, `AnndataEnricher` facilitates data enrichment, while `AnndataAnalyzer` provides various analysis tools for Anndata objects.

.. code:: python

    from pandasaurus_cxg.anndata_enricher import AnndataEnricher
    ade = AnndataEnricher.from_file_path("test/data/modified_human_kidney.h5ad")
    ade.simple_enrichment()
    ade.minimal_slim_enrichment(["blood_and_immune_upper_slim"])

.. code:: python

    from pandasaurus_cxg.anndata_analyzer import AnndataAnalyzer
    ada = AnndataAnalyzer.from_file_path("./immune_example.h5ad", author_cell_type_list = ['subclass.full', 'subclass.l3', 'subclass.l2', 'subclass.l1', 'class', 'author_cell_type'])
    ada.co_annotation_report()


Using AnndataEnrichmentAnalyzer Wrapper
==========================================

The AnndataEnrichmentAnalyzer class wraps the functionality of both AnndataEnricher and AnndataAnalyzer, offering a seamless way to perform enrichment and analysis in one go.

.. code:: python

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

Loading a Remote File
=====================

Anywhere a file path is accepted, an http(s) URL of an h5ad file works too. Only ``obs`` and
``uns`` are read, over HTTP range requests, so the expression matrix is never downloaded: for a
CELLxGENE dataset that is typically 4–9% of the file.

.. code:: python

    from pandasaurus_cxg.enrichment_analysis import AnndataEnrichmentAnalyzer
    # KPMP integrated kidney dataset: a 3 GB file, read in about a minute (~260 MB fetched)
    aea = AnndataEnrichmentAnalyzer(
        "https://datasets.cellxgene.cziscience.com/4cd166f1-ef51-4137-869d-0a3688bc2bc8.h5ad"
    )
    aea.co_annotation_report()

- The host must support range requests (``accept-ranges: bytes``), as CELLxGENE, GCS and S3 do.
  Otherwise loading fails with ``RemoteH5adError``, and the file has to be downloaded.
- A CELLxGENE download URL names one dataset *version*, so results stay reproducible; the
  dataset page's download dialog gives the URL of the current version.
- The loaded ``AnnData`` has an empty ``X`` and only the gene index in ``var``.
  ``AnndataLoader.load_from_url(url)`` returns it directly.
- Transient network errors (connection errors, HTTP 429 and 5xx) are retried, 3 times per request.
- Data is fetched in blocks of 2 MiB (256 KiB for files under 100 MB);
  ``AnndataLoader.load_from_url(url, block_size=...)`` (bytes) changes it. Larger blocks don't
  make fewer requests, because ``obs`` and ``uns`` are scattered through the file, so they only
  fetch more: 32 MiB blocks were about 7 times slower on CELLxGENE files. Speed depends mostly on
  whether the CDN already holds the file.
- Fetched blocks are cached in memory, up to 1 GiB per read (``max_cache_bytes=`` changes it).
  A read that needs more still gives the right result; if it has to fetch blocks again, it logs
  a warning saying so.
- To load many datasets in parallel, use processes (e.g. ``concurrent.futures.ProcessPoolExecutor``).
  Threads work too, but h5py runs one read at a time, so they give little speed-up.

Visualising the Graph
======================

``visualize_rdf_graph`` starts from one or more nodes and follows the chosen relations towards
parents (``bottom_up=True``) or children (``bottom_up=False``). It draws a static matplotlib figure,
or an interactive HTML page with ``interactive=True`` (needs ``pip install pandasaurus_cxg[viz]``).
Without pygraphviz (``pandasaurus_cxg[layout]``) a built-in layered layout is used.

.. code:: python

    traversal = {
        "node_selector": {"property": "label", "value": "B cell"},  # or "start_node": ["<IRI>"]
        "predicate": ["obo:RO_0015003", "obo:RO_0002473"],  # None follows all relations
        "bottom_up": True,
        "include_metadata": False,  # True adds tissue/disease/... edges with % of cells
    }
    gg.visualize_rdf_graph(**traversal, output_path="traversal.png", show=False)
    gg.visualize_rdf_graph(**traversal, interactive=True, output_path="traversal.html", show=False)

    # networkx graph for other tools, e.g. Cytoscape or Gephi via GraphML
    import networkx as nx
    nx.write_graphml(gg.to_networkx(include_metadata=False), "graph.graphml")

See :doc:`pandasaurus_cxg/graph_generator/graph_visualisation` for the underlying functions.

More examples and detailed explanation can be found in jupyter notebook given in `Snippets <#snippets>`_.

Snippets
=========

https://github.com/INCATools/pandasaurus_cxg/blob/roadmap/walkthrough.ipynb

Roadmap
=========

https://github.com/INCATools/pandasaurus_cxg/blob/roadmap/ROADMAP.md

