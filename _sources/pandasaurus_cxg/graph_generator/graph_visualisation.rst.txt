Graph Visualisation
===================

Documentation
-------------

.. currentmodule:: pandasaurus_cxg.graph_generator.graph_visualisation

Converts pandasaurus_cxg RDF graphs to networkx and draws them as static matplotlib figures or
interactive HTML pages (pyvis, ``pip install pandasaurus_cxg[viz]``).

Functions
---------

.. automodule:: pandasaurus_cxg.graph_generator.graph_visualisation
   :members: rdf_to_networkx, resolve_predicate, compute_layout, layered_layout, draw_static, draw_interactive, build_pyvis_network
