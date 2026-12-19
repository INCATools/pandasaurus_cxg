import json
import uuid
from enum import Enum
from typing import Dict, List, Optional, Tuple, Union

import networkx as nx
from pandasaurus.graph.graph_generator import GraphGenerator as graphgen
from rdflib import OWL, RDF, RDFS, BNode, Graph, Literal, Namespace, URIRef
from rdflib.plugins.sparql import prepareQuery

from pandasaurus_cxg.enrichment_analysis import (
    AnndataAnalyzer,
    AnndataEnricher,
    AnndataEnrichmentAnalyzer,
)
from pandasaurus_cxg.graph_generator.graph_generator_utils import (
    citation_field_name,
    curie_to_iri,
    extract_dataset_version_id,
    get_census_version_cached,
    get_cxg_dataset_url,
    ncname_safe,
    parse_citation_field_into_dict,
    select_node_with_property,
    split_multi_valued,
)
from pandasaurus_cxg.graph_generator.graph_namespaces import prefixes
from pandasaurus_cxg.graph_generator.graph_predicates import (
    CLUSTER,
    CONSIST_OF,
    DATASET,
    HAS_SOURCE,
    SUBCLUSTER_OF,
)
from pandasaurus_cxg.graph_generator.graph_visualisation import (
    draw_interactive,
    draw_static,
    rdf_to_networkx,
)
from pandasaurus_cxg.utils.exceptions import (
    InvalidGraphFormat,
    MissingAnalysisProcess,
    MissingEnrichmentProcess,
)
from pandasaurus_cxg.utils.logging_config import configure_logger

# Set up logger
logger = configure_logger()


class GraphGenerator:
    cluster_reserved_keys = {
        "author_label_column",
        "author_synonym_columns",
        "cell_count",
        "cell_type",
        "cluster_matches",
        "subcluster_of",
    }

    def __init__(
        self,
        enrichment_analyzer: AnndataEnrichmentAnalyzer,
        keys: Optional[List[str]] = None,
        dataset_metadata: Optional[Dict[str, str]] = None,
    ):
        """
        Initializes GraphGenerator instance.

        Args:
            enrichment_analyzer: A wrapper object for AnndataEnricher and AnndataAnalyzer.
            keys (Optional[List[str]]): List of column names to select from the DataFrame to
                generate the report. Defaults to None.
                Please refrain from using this parameter until the next notification
            dataset_metadata (Optional[Dict[str, str]]): Optional CELLxGENE dataset metadata.
                Supported keys are `dataset_id` and `dataset_version_id`.

        """
        # TODO need to think about how to handle the requirement of enrichment and co_annotation_analysis methods
        self.ea = enrichment_analyzer
        if self.ea.analyzer_manager.report_df.empty:
            analysis_methods = [i for i in dir(AnndataAnalyzer) if "_report" in i]
            analysis_methods.sort()
            raise MissingAnalysisProcess(analysis_methods)
        # TODO need to handle invalid keys. We also need to discuss about keeping the keys param. DO NOT USE
        self.df = (
            enrichment_analyzer.analyzer_manager.report_df[keys]
            if keys
            else enrichment_analyzer.analyzer_manager.report_df
        )
        self.ns = Namespace("http://example.org/")
        self.graph = Graph()
        self.label_priority = None
        self.dataset_metadata = dataset_metadata
        # TODO This part needs a better approach in the future
        self.graph.bind("ns", self.ns)
        self.graph.bind("obo", Namespace("http://purl.obolibrary.org/obo/"))

    def generate_rdf_graph(self, merge: bool = False):
        """
        Generates an RDF graph using the co-annotation report and updates the internal graph attribute.

        Args:
            merge (bool): If True, combines cell cluster nodes with identical cell set memberships
                          to create a more concise graph representation. Defaults to False.
        """
        if len(self.graph) != 0:
            return

        # generate dataset entity and has_source property
        citation_dict = {}
        uns = self.ea.enricher_manager.anndata.uns
        census_dataset_id = None
        dataset_seed_id = None
        if self.dataset_metadata is not None:
            dataset_id = self.dataset_metadata.get("dataset_id")
            dataset_version_id = self.dataset_metadata.get("dataset_version_id")
            if citation_field_name in uns.keys():
                citation_dict = parse_citation_field_into_dict(uns[citation_field_name])
            if dataset_id:
                census_dataset_id = dataset_id
                dataset_seed_id = dataset_id
                dataset_class = URIRef(get_cxg_dataset_url(dataset_id))
            elif dataset_version_id:
                dataset_seed_id = dataset_version_id
                dataset_class = URIRef(get_cxg_dataset_url(dataset_version_id))
            else:
                dataset_seed_id = str(uuid.uuid4())
                dataset_class = URIRef(self.ns[dataset_seed_id])
        elif citation_field_name in uns.keys():
            citation_dict = parse_citation_field_into_dict(uns[citation_field_name])
            census_dataset_id = extract_dataset_version_id(citation_dict.get("download_link"))
            dataset_seed_id = census_dataset_id or str(uuid.uuid4())
            dataset_class = URIRef(get_cxg_dataset_url(dataset_seed_id))
        else:
            # if citation_field_name doesn't exist we use random uuid as cxg_versioned_dataset_id
            dataset_seed_id = str(uuid.uuid4())
            dataset_class = URIRef(self.ns[dataset_seed_id])
        self.graph.add((dataset_class, RDF.type, URIRef(DATASET.get("iri"))))
        self.graph.add((dataset_class, RDFS.label, Literal(DATASET.get("label"))))
        for key, value in uns.items():
            if not isinstance(value, str):
                continue
            if key == citation_field_name:
                for citation_key, citation_value in citation_dict.items():
                    self.graph.add(
                        (
                            dataset_class,
                            URIRef(self.ns[ncname_safe(citation_key)]),
                            Literal(citation_value),
                        )
                    )

            self.graph.add((dataset_class, URIRef(self.ns[ncname_safe(key)]), Literal(value)))
        if self.dataset_metadata is not None:
            dataset_id = self.dataset_metadata.get("dataset_id")
            dataset_version_id = self.dataset_metadata.get("dataset_version_id")
            if dataset_id:
                self.graph.add((dataset_class, self.ns.dataset_id, Literal(dataset_id)))
            if dataset_version_id:
                self.graph.add(
                    (dataset_class, self.ns.dataset_version_id, Literal(dataset_version_id))
                )
        if census_dataset_id:
            self.graph.add((dataset_class, self.ns.census_dataset_id, Literal(census_dataset_id)))
        self.graph.add(
            (
                dataset_class,
                self.ns.census_version_cached,
                Literal(get_census_version_cached()),
            )
        )
        has_source = URIRef(HAS_SOURCE["iri"])
        self.graph.add((has_source, RDFS.label, Literal(HAS_SOURCE["label"])))

        # preprocess for cell clusters
        column_group = ["field_name1", "value1"]
        df = self.df.sort_values(by=column_group).reset_index(drop=True)
        grouped_df = df.groupby(column_group)
        grouped_dict_uuid = {}
        for (_, _), inner_dict in grouped_df:
            temp_dict = {}
            for inner_list in inner_dict.values.tolist():
                # Initialize the base dictionary based on the current list
                inner_dict_uuid = {inner_list[0]: inner_list[1], "cell_count": inner_list[5]}

                # Update dictionary based on specific conditions
                if inner_list[2] == "subcluster_of":
                    inner_dict_uuid["subcluster_of"] = {inner_list[3]: inner_list[4]}
                elif inner_list[2] == "cluster_matches":
                    # Use different structures depending on the 'merge' flag
                    update_value = (
                        {inner_list[3]: inner_list[4]}
                        if merge
                        else {"cluster_matches": {inner_list[3]: inner_list[4]}}
                    )
                    inner_dict_uuid.update(update_value)

                # Update temp_dict with inner_dict_uuid values
                for key, value in inner_dict_uuid.items():
                    if key not in temp_dict:
                        temp_dict[key] = value
                    else:
                        temp_dict[key].update(value) if isinstance(
                            temp_dict[key], dict
                        ) else temp_dict.update({key: value})

            if temp_dict not in grouped_dict_uuid.values():
                grouped_dict_uuid[
                    str(uuid.uuid5(uuid.UUID(dataset_seed_id), str(temp_dict)))
                ] = temp_dict

        # generate a resource for each free-text cell_type annotation and cell_type_ontology_term annotation
        cell_set_class = URIRef(CLUSTER.get("iri"))
        self.graph.add((cell_set_class, RDF.type, OWL.Class))
        self.graph.add((cell_set_class, RDFS.label, Literal(CLUSTER.get("label"))))
        for _uuid, inner_dict in grouped_dict_uuid.items():
            resource = self.ns[_uuid]
            self.graph.add((resource, RDF.type, cell_set_class))
            self.graph.add((resource, has_source, dataset_class))
            author_fields = self._get_cluster_author_fields(inner_dict)
            if author_fields:
                author_label_column, author_synonym_columns = self._get_cluster_author_provenance(
                    inner_dict
                )
                self.graph.add(
                    (resource, self.ns.author_label_column, Literal(author_label_column))
                )
                if author_synonym_columns:
                    self.graph.add(
                        (
                            resource,
                            self.ns.author_synonym_columns,
                            Literal(json.dumps(author_synonym_columns)),
                        )
                    )
            else:
                logger.warning(
                    "Cluster %s has no author fields; omitting author provenance columns: %s",
                    _uuid,
                    inner_dict,
                )
            for k, v in inner_dict.items():
                if k == "subcluster_of":
                    continue
                if k == "cluster_matches":
                    for matched_key, matched_value in v.items():
                        if matched_key == "cell_type":
                            continue
                        self.graph.add(
                            (
                                resource,
                                self.ns[ncname_safe(matched_key)],
                                Literal(matched_value),
                            )
                        )
                    continue
                self.graph.add((resource, self.ns[ncname_safe(k)], Literal(v)))

        # add relationship between each resource based on their predicate in the co_annotation_report
        subcluster = URIRef(SUBCLUSTER_OF.get("iri"))
        self.graph.add((subcluster, RDFS.label, Literal(SUBCLUSTER_OF.get("label"))))
        self.graph.add((subcluster, RDF.type, OWL.ObjectProperty))
        for _uuid, inner_dict in grouped_dict_uuid.items():
            resource = self.ns[_uuid]
            # Define a mapping of inner keys to predicates and objects
            key_predicate_map = {"subcluster_of": subcluster, "cluster_matches": OWL.sameAs}
            # Iterate through the key-predicate map and apply the same logic for both keys
            for key, predicate_object in key_predicate_map.items():
                for ik, iv in inner_dict.get(key, {}).items():
                    predicate = self.ns[ncname_safe(ik)]
                    for s, _, _ in self.graph.triples((None, predicate, Literal(iv))):
                        self.graph.add((resource, predicate_object, s))

        # transitive reduction step: only when there are subcluster edges, since with a single
        # author column there are none, and pandasaurus logs an error for an unused predicate
        if (None, subcluster, None) in self.graph:
            self.graph = graphgen.apply_transitive_reduction(self.graph, [subcluster.toPython()])

        # add cell_type nodes and consists_of relations
        cl_namespace = Namespace(prefixes.get("CL"))
        consist_of = URIRef(CONSIST_OF.get("iri"))
        self.graph.add((consist_of, RDFS.label, Literal(CONSIST_OF.get("label"))))
        for curie, label in self.ea.enricher_manager.seed_dict.items():
            resource = cl_namespace[curie.split(":")[-1]]
            self.graph.add((resource, RDFS.label, Literal(label)))
            self.graph.add((resource, RDF.type, OWL.Class))
            for s, _, _ in self.graph.triples((None, self.ns["cell_type"], Literal(label))):
                # Add the triples to represent the restriction
                class_expression_bnode = BNode()
                self.graph.add((class_expression_bnode, RDF.type, OWL.Restriction))
                # self.graph.add((class_expression_bnode, OWL.onProperty, self.ns["consist_of"]))
                self.graph.add((class_expression_bnode, OWL.onProperty, consist_of))
                self.graph.add((class_expression_bnode, OWL.someValuesFrom, resource))
                # Add the restriction
                self.graph.add((s, RDF.type, class_expression_bnode))

    def enrich_rdf_graph(self):
        """
        Enrich RDF graph with enriched DataFrame from AnndataEnricher

        Returns:

        """
        if self.ea.enricher_manager.enricher.enriched_df.empty:
            # TODO or we can just call simple_enrichment method
            enrichment_methods = [i for i in dir(AnndataEnricher) if "_enrichment" in i]
            enrichment_methods.sort()
            raise MissingEnrichmentProcess(enrichment_methods)
        # add enrichment graph, subClassOf relations
        self.graph += self.ea.enricher_manager.enricher.graph

    def add_metadata_nodes(self, metadata_fields: List[str]):
        """
        Add metadata nodes to an RDF graph based on the specified metadata fields. Each node represents a metadata
        attribute, and edges connecting these metadata nodes to cell clusters indicate the percentage contribution
        of each metadata to the cluster.

        This function modifies the internal state of the RDF graph by adding new nodes and edges.

        Args:
            metadata_fields (List[str]): A list of metadata field names that exist in the schema and should be added
                                         to the RDF graph as nodes.

        Returns:

        """
        obs = self.ea.enricher_manager.anndata.obs
        # metadata field validation
        # TODO schema should be involved
        missing_fields = [field for field in metadata_fields if field not in obs.keys()]
        if missing_fields:
            raise KeyError(f"Missing metadata fields: {', '.join(missing_fields)}")

        author_cell_types = list(self.ea.analyzer_manager.all_cell_type_identifiers)
        # remove 'cell_type' from all_cell_type_identifiers
        author_cell_types.pop(-1)
        # add an annotation property for percentage
        percentage_annotation_property = self.ns["percentage"]
        self.graph.add((percentage_annotation_property, RDF.type, OWL.AnnotationProperty))
        for metadata in metadata_fields:
            # Extract the ontology term ID mapping
            ontology_term_id_mapping = (
                obs[[metadata, f"{metadata}_ontology_term_id"]]
                .drop_duplicates()
                .set_index(metadata)
                .to_dict()[f"{metadata}_ontology_term_id"]
            )

            for s, _, _ in self.graph.triples((None, RDF.type, URIRef(CLUSTER.get("iri")))):
                for a_cell_type in author_cell_types:
                    literal = self.graph.value(subject=s, predicate=self.ns[a_cell_type])
                    if literal is None:
                        continue
                    percentages = (
                        obs[obs[a_cell_type] == str(literal)][metadata].value_counts(normalize=True)
                        * 100
                    ).loc[lambda x: x != 0.0]

                    for label, percentage in percentages.items():
                        targets = self._metadata_targets(
                            metadata, label, ontology_term_id_mapping.get(label)
                        )
                        for annotated_target, target_label in targets:
                            if target_label is not None:
                                self.graph.add(
                                    (annotated_target, RDFS.label, Literal(target_label))
                                )
                            self.graph.add((annotated_target, RDF.type, OWL.Class))
                            bnode_axiom = BNode()
                            self.graph.add((bnode_axiom, RDF.type, OWL.Axiom))
                            self.graph.add((bnode_axiom, OWL.annotatedSource, s))
                            self.graph.add((bnode_axiom, OWL.annotatedProperty, self.ns[metadata]))
                            self.graph.add((bnode_axiom, OWL.annotatedTarget, annotated_target))
                            self.graph.add(
                                (
                                    bnode_axiom,
                                    percentage_annotation_property,
                                    Literal("{:.2f}".format(percentage)),
                                )
                            )

    def _metadata_targets(
        self, metadata: str, label, ontology_term_id
    ) -> List[Tuple[URIRef, Optional[str]]]:
        """
        Resolve a metadata value to the class IRI(s) used as annotation targets.

        Multi-valued term IDs (e.g. ``HANCESTRO:0005,HANCESTRO:0014``) yield one target per term.
        Values without an ontology term ID (e.g. ``unknown``) get a deterministic IRI derived
        from the metadata field and label, so repeated runs produce the same graph.

        Returns:
            A list of (target IRI, label) tuples. The label is None when it cannot be
            matched to an individual term of a multi-valued ID.
        """
        label = str(label)
        term_ids = split_multi_valued(ontology_term_id) if isinstance(ontology_term_id, str) else []
        term_ids = [t for t in term_ids if ":" in t]
        if not term_ids:
            seed = f"{self.ns}{metadata}/{label}"
            return [(URIRef(self.ns[str(uuid.uuid5(uuid.NAMESPACE_URL, seed))]), label)]
        if len(term_ids) == 1:
            return [(curie_to_iri(term_ids[0]), label)]
        labels = split_multi_valued(label)
        if len(labels) != len(term_ids):
            labels = [None] * len(term_ids)
        return [(curie_to_iri(t), lbl) for t, lbl in zip(term_ids, labels)]

    def save_rdf_graph(
        self,
        graph: Optional[Graph] = None,
        file_name: Optional[str] = "mygraph",
        _format: Optional[str] = "xml",
    ):
        """
        Serializes and saves the RDF graph to a file.

        Args:
            graph: An optional RDF graph that will be serialized.
                If provided, this graph will be used for serialization.
                If not provided, the graph inside the GraphGenerator instance will be used.
            file_name: The name of the output file without the extension.
                Defaults to "mygraph".
            _format: The format of the RDF serialization. Defaults to "xml".

        Raises:
            InvalidGraphFormat: If the provided _format is not valid.

        """
        graph = graph if graph else self.graph
        format_extension = {
            RDFFormat.RDF_XML.value: "owl",
            RDFFormat.TURTLE.value: "ttl",
            RDFFormat.NTRIPLES.value: "nt",
        }

        if _format in format_extension:
            file_extension = format_extension[_format]
            graph.serialize(f"{file_name}.{file_extension}", format=_format)
        else:
            valid_formats = [valid_format.value for valid_format in RDFFormat]
            raise InvalidGraphFormat(_format, valid_formats)

    def _resolve_start_nodes(
        self,
        graph: Graph,
        start_node: Optional[List[str]],
        node_selector: Optional[Dict[str, str]],
    ) -> Optional[List[str]]:
        if node_selector:
            if not {"property", "value"}.issubset(node_selector.keys()):
                raise ValueError("node_selector must contain 'property' and 'value' keys")
            start_node = select_node_with_property(
                graph, node_selector.get("property"), node_selector.get("value")
            )
            if not start_node:
                raise ValueError(f"No node matches the node_selector {node_selector}.")
        if start_node:
            subjects = set(graph.subjects())
            for node in start_node:
                if URIRef(node) not in subjects:
                    raise ValueError(
                        f"None of the nodes in the list {node} exist in the RDF graph."
                    )
        return start_node

    def to_networkx(
        self,
        predicate: Optional[Union[str, List[str]]] = None,
        start_node: Optional[List[str]] = None,
        node_selector: Optional[Dict[str, str]] = None,
        file_path: Optional[str] = None,
        bottom_up: bool = True,
        include_metadata: bool = True,
        exclude_predicates: Optional[List[str]] = None,
        transitive_reduction: bool = True,
    ) -> nx.MultiDiGraph:
        """
        Converts the RDF graph (or part of it) into a ``networkx.MultiDiGraph``.

        OWL restrictions become ``composed primarily of`` edges and the metadata added by
        ``add_metadata_nodes`` becomes edges with a ``percentage`` attribute. Nodes are keyed
        by IRI and carry ``label``, ``category`` (e.g. ``cell_cluster``, ``cell_type``,
        ``anatomy``) and their literal annotations such as ``cell_count``. The result can be
        drawn with ``visualize_rdf_graph`` or used with any networkx tool (e.g.
        ``nx.write_graphml`` for Cytoscape or Gephi).

        Args:
            predicate: Only keep edges with this predicate, or any of a list of predicates:
                a full IRI, a CURIE such as ``obo:RO_0015003`` or a local name in the graph's
                ``ns`` namespace.
            start_node: IRIs to start a traversal from. Defaults to the whole graph.
            node_selector: Select start nodes by property instead of IRI, e.g.
                ``{'property': 'label', 'value': 'B cell'}`` or
                ``{'property': 'cell_type', 'value': 'B cell'}``.
            file_path: Path to a TTL file to read the graph from instead of this instance's graph.
            bottom_up: Follow edges towards parents (True) or towards children (False).
            include_metadata: Keep metadata edges (tissue, disease, development stage, ...).
            exclude_predicates: Predicates to drop, e.g. ``["dcterms:source"]``.
            transitive_reduction: Remove redundant ``subcluster of`` and ``subClassOf`` edges.

        Raises:
            ValueError: If a start node does not exist, or if ``predicate`` gives no edges.
        """
        graph = Graph().parse(file_path, format="ttl") if file_path else self.graph
        start_node = self._resolve_start_nodes(graph, start_node, node_selector)
        nx_graph = rdf_to_networkx(
            graph,
            predicate=predicate,
            start_node=start_node,
            bottom_up=bottom_up,
            exclude_predicates=exclude_predicates,
            transitive_reduction=transitive_reduction,
            include_metadata=include_metadata,
        )
        if predicate and nx_graph.number_of_edges() == 0:
            raise ValueError(f"The {predicate} relation does not exist in the graph")
        return nx_graph

    def visualize_rdf_graph(
        self,
        predicate: Optional[Union[str, List[str]]] = None,
        start_node: Optional[List[str]] = None,
        node_selector: Optional[Dict[str, str]] = None,
        file_path: Optional[str] = None,
        bottom_up: Optional[bool] = True,
        interactive: bool = False,
        output_path: Optional[str] = None,
        show: bool = True,
        layout: str = "auto",
        rankdir: str = "BT",
        include_metadata: bool = True,
        exclude_predicates: Optional[List[str]] = None,
    ):
        """
        Visualizes the RDF graph, or the part of it selected by ``start_node``/``predicate``.

        Nodes are coloured by category (cell cluster, CL cell type, tissue, disease, ...) and
        cell clusters are sized by cell count. Edges are styled by relation, and metadata edges
        show the percentage of cells.

        Args:
            predicate: The predicate (or list of predicates) to follow: a full IRI, a CURIE such as
                ``obo:RO_0015003`` or a local name in the graph's ``ns`` namespace.
                Defaults to all predicates.
            start_node: A list of starting node URIs. If provided, only nodes reachable from
                these nodes are shown.
            node_selector: A dictionary specifying how to select a node when node URIs are not used.
                Defaults to None. The dictionary should have the following format:

                - To select by label:
                    {'property': 'label', 'value': 'x label'}

                - To select by annotation:
                    {'property': 'x_annotation', 'value': 'xxxx'}

                - The 'property' key represents the property that will be queried.
                - The 'value' key represents the desired property value to match.
            file_path: Path to an RDF file in TTL format to load the graph from. Defaults to None.
                If provided, the graph will be loaded from this file. If empty, the method
                will use the instance's 'graph' attribute.
            bottom_up: Determines the graph traversal from ``start_node``. The default approach is
                bottom-up, towards parents (default=True). Set it to False for a top-down approach.
            interactive: Write an interactive HTML page (needs pyvis) instead of a matplotlib
                figure. Hover a node to see its IRI and annotations.
            output_path: Save the result here: an image (.png, .svg, .pdf) for static
                figures, or an .html file for interactive ones (default ``graph.html``).
            show: Display the result (``plt.show()``, or inline in Jupyter for interactive).
            layout: Static layout: ``"auto"`` (graphviz when pygraphviz is installed, otherwise
                a built-in layered layout), ``"dot"``, ``"layered"`` or ``"spring"``.
            rankdir: Where parents are drawn: ``"BT"`` on top (default), ``"TB"`` at the bottom,
                ``"RL"`` on the left or ``"LR"`` on the right. ``"RL"`` suits wide, shallow trees.
            include_metadata: Show metadata edges added by ``add_metadata_nodes``.
            exclude_predicates: Predicates to hide, e.g. ``["dcterms:source"]``.

        Returns:
            For static plots, the matplotlib figure when ``show=False`` (``None`` once shown, so
            Jupyter does not display it twice). For interactive plots, the path of the HTML file.

        Raises:
            ValueError: If the 'predicate' does not exist in the graph or if none of the 'start_node'
                URIs exist in the RDF graph.

        Note:
            Large graphs are easier to explore with ``interactive=True`` or by narrowing the
            view with ``start_node`` and ``predicate``. Use ``to_networkx`` to get the
            underlying networkx graph.
        """
        nx_graph = self.to_networkx(
            predicate=predicate,
            start_node=start_node,
            node_selector=node_selector,
            file_path=file_path,
            bottom_up=bottom_up,
            include_metadata=include_metadata,
            exclude_predicates=exclude_predicates,
        )
        if interactive:
            output_path = output_path or "graph.html"
            in_notebook = show and _in_notebook()
            result = draw_interactive(nx_graph, output_path=output_path, notebook=in_notebook)
            if in_notebook:
                from IPython.display import display

                display(result)
            return output_path

        import matplotlib.pyplot as plt

        fig, _ = draw_static(nx_graph, layout=layout, rankdir=rankdir, file_path=output_path)
        if show:
            plt.show()
            return None
        return fig

    def add_label_to_terms(self, graph_: Graph = None):
        if not self.label_priority:
            raise ValueError(
                "The priority order for adding labels is missing. Please use set_label_adding_priority method."
            )
        graph = graph_ if graph_ else self.graph
        priority = self.label_priority
        unique_subjects_query = (
            "SELECT DISTINCT ?subject WHERE { ?subject ?predicate ?object FILTER (isIRI(?subject))}"
        )
        properties_query = prepareQuery(
            "SELECT ?predicate ?object WHERE { ?subject ?predicate ?object. filter (isLiteral(?object) && ?predicate != rdfs:label)}"
        )
        for result in graph.query(unique_subjects_query):
            resource = result.subject
            label_field = (None, 0)
            for properties_result in graph.query(
                properties_query, initBindings={"subject": result.subject}, initNs={"rdfs": RDFS}
            ):
                predicate = properties_result.predicate
                object_ = properties_result.object
                priority_value = priority.get(str(predicate).split("/")[-1], 0)
                if priority_value > label_field[1]:
                    label_field = [str(object_), priority_value]
            if label_field[0]:
                graph.add((resource, RDFS.label, Literal(label_field[0])))

    def _get_cluster_author_fields(
        self, cluster_dict: Dict[str, Union[str, Dict[str, str]]]
    ) -> List[str]:
        author_fields = [
            key
            for key in cluster_dict
            if key not in self.cluster_reserved_keys and not isinstance(cluster_dict[key], dict)
        ]
        cluster_matches = cluster_dict.get("cluster_matches", {})
        if isinstance(cluster_matches, dict):
            author_fields.extend(
                [
                    key
                    for key in cluster_matches
                    if key not in self.cluster_reserved_keys and key != "cell_type"
                ]
            )
        return sorted(set(author_fields))

    def _get_label_priority_mapping(self) -> Dict[str, int]:
        if self.label_priority:
            return self.label_priority
        priority_fields = list(self.ea.analyzer_manager.all_cell_type_identifiers)
        if "cell_type" not in priority_fields:
            priority_fields.append("cell_type")
        return {label: len(priority_fields) - i for i, label in enumerate(priority_fields)}

    def _get_cluster_author_provenance(
        self, cluster_dict: Dict[str, Union[str, Dict[str, str]]]
    ) -> Tuple[str, List[str]]:
        author_fields = self._get_cluster_author_fields(cluster_dict)
        priority = self._get_label_priority_mapping()
        author_label_column = max(author_fields, key=lambda field: priority.get(field, 0))
        author_synonym_columns = sorted(
            [field for field in author_fields if field != author_label_column],
            key=lambda field: (-priority.get(field, 0), field),
        )
        return author_label_column, author_synonym_columns

    def set_label_adding_priority(self, label_priority: Union[List[str], Dict[str, int]]):
        """
        Set the priority order for adding labels.

        Args:
            label_priority (Union[List[str], Dict[str, int]]): Either a list of strings,
                a dictionary with string keys and int values, representing the priority
                order for adding labels.

        """
        if isinstance(label_priority, list):
            # TODO Do we need to append the 'cell_type'?
            label_priority.append("cell_type") if "cell_type" not in label_priority else None
            self.label_priority = {
                label: len(label_priority) - i for i, label in enumerate(label_priority)
            }

        elif isinstance(label_priority, dict):
            if all(
                isinstance(key, str) and isinstance(value, int)
                for key, value in label_priority.items()
            ):
                # TODO Do we need to append the 'cell_type'?
                self.label_priority = label_priority
            else:
                raise ValueError("Invalid types in priority dictionary")

        else:
            raise ValueError("Invalid priority format")


class RDFFormat(Enum):
    RDF_XML = "xml"
    TURTLE = "ttl"
    NTRIPLES = "nt"


def _in_notebook() -> bool:
    try:
        from IPython import get_ipython
    except ImportError:
        return False
    shell = get_ipython()
    return shell is not None and shell.__class__.__name__ == "ZMQInteractiveShell"
