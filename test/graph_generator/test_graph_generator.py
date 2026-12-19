import json
import logging
import os
from types import SimpleNamespace

import pandas as pd
import pytest
from rdflib import OWL, RDF, RDFS, BNode, Graph, Literal, Namespace, URIRef

from pandasaurus_cxg.enrichment_analysis import AnndataEnrichmentAnalyzer
from pandasaurus_cxg.graph_generator import graph_generator as graph_generator_module
from pandasaurus_cxg.graph_generator.graph_generator import GraphGenerator
from pandasaurus_cxg.graph_generator.graph_predicates import CONSIST_OF
from pandasaurus_cxg.utils.exceptions import (
    InvalidGraphFormat,
    MissingAnalysisProcess,
    MissingEnrichmentProcess,
)

SCHEMA_TEST_DATASET_VERSION_ID = "75c059c8-8fb7-4e6e-a618-a3e01ac42060"
SCHEMA_TEST_DATASET_ID = "11111111-2222-3333-4444-555555555555"
SCHEMA_TEST_LEGACY_CLUSTER_ID = "b2f21d75-2dd5-57c9-a4dc-92c9818926fb"
SCHEMA_TEST_METADATA_CLUSTER_ID = "0883d0c4-3eee-5abc-9c36-8e3d0c7d183e"


@pytest.fixture(autouse=True)
def mock_census_version(monkeypatch):
    monkeypatch.setattr(
        "pandasaurus_cxg.graph_generator.graph_generator.get_census_version_cached",
        lambda: "2025-11-08",
    )


@pytest.fixture()
def immune_file_path():
    current_dir = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(current_dir, "../data/immune_example.h5ad")


@pytest.fixture()
def kidney_file_path():
    current_dir = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(current_dir, "../data/human_kidney.h5ad")


@pytest.fixture()
def enrichment_analyzer_instance_for_immune_data(immune_file_path):
    return AnndataEnrichmentAnalyzer(immune_file_path, author_cell_type_list=["author_cell_type"])


@pytest.fixture()
def enrichment_analyzer_instance_for_kidney_data(kidney_file_path):
    return AnndataEnrichmentAnalyzer(
        kidney_file_path,
        author_cell_type_list=[
            "subclass.full",
            "subclass.l3",
            "subclass.l2",
            "subclass.l1",
            "class",
            "author_cell_type",
        ],
    )


@pytest.fixture()
def graph_generator_instance_for_kidney(enrichment_analyzer_instance_for_kidney_data):
    ea = enrichment_analyzer_instance_for_kidney_data
    ea.enricher_manager.contextual_slim_enrichment()
    ea.co_annotation_report()
    return GraphGenerator(ea)


@pytest.fixture()
def graph_generator_instance_for_schema_unit_test():
    citation = (
        "Publication: https://doi.org/10.1038/s41586-021-03569-1 "
        f"Version: https://datasets.cellxgene.cziscience.com/{SCHEMA_TEST_DATASET_VERSION_ID}.h5ad "
        "Collection: lung_atlas"
    )
    report_df = pd.DataFrame(
        [
            [
                "subclass.full",
                "Monocyte-derived macrophages",
                "cluster_matches",
                "author_cell_type",
                "Monocyte-derived macrophages",
                5,
                5,
            ],
            [
                "subclass.full",
                "Monocyte-derived macrophages",
                "cluster_matches",
                "subclass.l1",
                "macrophage",
                5,
                5,
            ],
            [
                "subclass.full",
                "Monocyte-derived macrophages",
                "cluster_matches",
                "cell_type",
                "macrophage",
                5,
                5,
            ],
        ],
        columns=[
            "field_name1",
            "value1",
            "predicate",
            "field_name2",
            "value2",
            "field_name1_cell_count",
            "field_name2_cell_count",
        ],
    )
    ea = SimpleNamespace(
        analyzer_manager=SimpleNamespace(
            report_df=report_df,
            all_cell_type_identifiers=[
                "subclass.full",
                "subclass.l1",
                "author_cell_type",
                "cell_type",
            ],
        ),
        enricher_manager=SimpleNamespace(
            anndata=SimpleNamespace(uns={"citation": citation}),
            seed_dict={},
        ),
    )
    return GraphGenerator(ea)


@pytest.fixture()
def graph_generator_instance_for_schema_unit_test_with_metadata():
    citation = (
        "Publication: https://doi.org/10.1038/s41586-021-03569-1 "
        f"Version: https://datasets.cellxgene.cziscience.com/{SCHEMA_TEST_DATASET_VERSION_ID}.h5ad "
        "Collection: lung_atlas"
    )
    report_df = pd.DataFrame(
        [
            [
                "subclass.full",
                "Monocyte-derived macrophages",
                "cluster_matches",
                "author_cell_type",
                "Monocyte-derived macrophages",
                5,
                5,
            ],
            [
                "subclass.full",
                "Monocyte-derived macrophages",
                "cluster_matches",
                "subclass.l1",
                "macrophage",
                5,
                5,
            ],
            [
                "subclass.full",
                "Monocyte-derived macrophages",
                "cluster_matches",
                "cell_type",
                "macrophage",
                5,
                5,
            ],
        ],
        columns=[
            "field_name1",
            "value1",
            "predicate",
            "field_name2",
            "value2",
            "field_name1_cell_count",
            "field_name2_cell_count",
        ],
    )
    ea = SimpleNamespace(
        analyzer_manager=SimpleNamespace(
            report_df=report_df,
            all_cell_type_identifiers=[
                "subclass.full",
                "subclass.l1",
                "author_cell_type",
                "cell_type",
            ],
        ),
        enricher_manager=SimpleNamespace(
            anndata=SimpleNamespace(uns={"citation": citation}),
            seed_dict={},
        ),
    )
    return GraphGenerator(
        ea,
        dataset_metadata={
            "dataset_id": SCHEMA_TEST_DATASET_ID,
            "dataset_version_id": SCHEMA_TEST_DATASET_VERSION_ID,
        },
    )


@pytest.fixture()
def expected_stable_ids():
    return {
        URIRef("http://example.org/012f75c7-6a45-5f14-b024-2423b1099f0f"),
        URIRef("http://example.org/015d5085-2796-53fe-b6f1-a09cf7658b06"),
        URIRef("http://example.org/0425e8a3-3b35-59ba-8338-e0b47bec7043"),
        URIRef("http://example.org/05721c23-ec94-50ba-b9c9-864d2c17933a"),
        URIRef("http://example.org/05996362-73de-5777-bc28-283700d56903"),
        URIRef("http://example.org/06ccf329-62d9-5401-8c2b-18c26ed4187c"),
        URIRef("http://example.org/0be80d0b-ae22-51d7-b135-b4a1111936c1"),
        URIRef("http://example.org/109f7cda-423b-5a2e-8d93-331801bcd23c"),
        URIRef("http://example.org/12b989a5-ce69-55bd-b2df-e5039aa5a06f"),
        URIRef("http://example.org/13a70056-3068-5693-87b5-7a90db06f6ed"),
        URIRef("http://example.org/1417d03b-3605-5c41-8b9e-80343efa2a5f"),
        URIRef("http://example.org/1712b4f8-6cca-5ab1-ba29-985d8630f44a"),
        URIRef("http://example.org/18884831-ab8e-5992-b72d-977721cbb7d4"),
        URIRef("http://example.org/1dc6b26b-6aa0-5715-8d1a-71048dffa439"),
        URIRef("http://example.org/1f52480a-84b1-5c75-95f3-06fbe8833e1b"),
        URIRef("http://example.org/1f5c2f01-87d9-5d0e-89cb-d9aa8db5d79a"),
        URIRef("http://example.org/22da6fbd-ab3c-5664-9c5b-94c9088d0bea"),
        URIRef("http://example.org/2c04cf02-c20a-5c53-81a9-9b7bb4c9c402"),
        URIRef("http://example.org/32092487-ecff-5230-b825-201b4cda0af4"),
        URIRef("http://example.org/33494e74-24c6-59d3-8fff-9a0dfbf4c331"),
        URIRef("http://example.org/38b9487d-e3e5-5269-a232-3615bdd35a91"),
        URIRef("http://example.org/4790a989-e976-5c0a-bf8d-ac19afeb2c1b"),
        URIRef("http://example.org/49d7b630-49e1-55c9-97cb-2f3128e768ac"),
        URIRef("http://example.org/4d036061-9cae-5421-99dc-072535292d92"),
        URIRef("http://example.org/4e293503-e846-522f-a6e6-6a7af60ccd43"),
        URIRef("http://example.org/507100b4-aa9e-5866-b35e-b13c65282763"),
        URIRef("http://example.org/51692bd3-c1d3-5111-a5de-018f8dc1ceea"),
        URIRef("http://example.org/527380a9-9fe6-571d-8ba7-f8b3493d65d2"),
        URIRef("http://example.org/550dcb6d-4b1b-5d61-b639-b8412fac0574"),
        URIRef("http://example.org/586d2169-f593-537d-99ab-a7899be2ceb9"),
        URIRef("http://example.org/5a0a35f5-4d37-5282-938e-e0ee2fb05caa"),
        URIRef("http://example.org/5d21dc46-84c1-5642-8b58-e9f86a1d07ed"),
        URIRef("http://example.org/5e40dcdc-3057-5aee-8c86-0af76ace527d"),
        URIRef("http://example.org/6065feb1-6413-5710-995d-47330f84811b"),
        URIRef("http://example.org/66938b70-a1a6-54c4-8c80-8e0fbbacb36a"),
        URIRef("http://example.org/69f60c54-f15f-52b1-998a-4881320a0337"),
        URIRef("http://example.org/6f0164c3-5ae8-544e-ad06-f790057e2c6e"),
        URIRef("http://example.org/71d69d90-3f50-5ab8-bf2c-7834bce217cf"),
        URIRef("http://example.org/73ad5a4c-ac9f-5d4f-a88a-6ba7c18d7253"),
        URIRef("http://example.org/73d4f2ea-6730-5c35-b510-06810277ad2b"),
        URIRef("http://example.org/74ab3f4a-49a4-5c20-addd-40cf92a9b918"),
        URIRef("http://example.org/74f3701f-af74-5c77-ae28-0a6083355157"),
        URIRef("http://example.org/7824dafe-e5f1-550a-8638-b928e0b1b3b0"),
        URIRef("http://example.org/79b253df-f284-5418-80a5-e93dfba7e6ed"),
        URIRef("http://example.org/7ab62d0d-e1fd-578d-9062-09e7b6285dce"),
        URIRef("http://example.org/7da8ee60-e699-50ad-942a-88f0f8518bb5"),
        URIRef("http://example.org/81af8320-e096-589c-a45b-8a1477770a2d"),
        URIRef("http://example.org/82410811-9045-53df-a953-1f80c7213722"),
        URIRef("http://example.org/8335d4e5-23f8-5f94-a828-de24687a7c25"),
        URIRef("http://example.org/842afba5-1170-5b61-8b9e-e3c712f3f2b6"),
        URIRef("http://example.org/849470b2-00ae-5e38-9d01-c50259933f53"),
        URIRef("http://example.org/874d6021-258a-5883-ac4b-23df6c806729"),
        URIRef("http://example.org/8d392e82-a200-542a-8421-7f5f6cc35bec"),
        URIRef("http://example.org/8d98ccd3-86dd-517e-8186-dd7112dc4f09"),
        URIRef("http://example.org/90bd64a5-8520-5c8d-b62d-e8f976340f89"),
        URIRef("http://example.org/929a93df-4ba0-59f2-a9f9-6292e3a44c3c"),
        URIRef("http://example.org/930352c4-ecee-51aa-8013-7288a1ac29e0"),
        URIRef("http://example.org/9a32766f-7a29-59e0-bc99-52798840bd00"),
        URIRef("http://example.org/9fd229c3-2cb8-540e-a277-2de7b6cff1f2"),
        URIRef("http://example.org/a081c0a7-104a-5a7a-890e-b71b0100d3c7"),
        URIRef("http://example.org/a0a1cf9d-2b61-5729-b2d4-cd292e990e76"),
        URIRef("http://example.org/a45d63b5-5998-5c9f-8b68-2fb9a93765c5"),
        URIRef("http://example.org/a4ed5378-511e-50c1-9869-9fc05b433184"),
        URIRef("http://example.org/a677c466-70ad-5fe2-909a-6c3d18c7fe3d"),
        URIRef("http://example.org/a683c44d-ee9e-5fa5-b492-a408ce5878d3"),
        URIRef("http://example.org/a754bba8-7f50-5402-9406-9e0cd03b0893"),
        URIRef("http://example.org/aa0d9cf7-ed9a-5f6b-9a07-3afc75946c20"),
        URIRef("http://example.org/aab14008-48a9-5433-9493-b2cb3fcea536"),
        URIRef("http://example.org/ac6b67dc-9188-50d9-9437-56f1060b01cf"),
        URIRef("http://example.org/aec6bebd-fb67-554d-82f1-c78f7a5f54da"),
        URIRef("http://example.org/b24e9a2c-2aec-5fdf-84f8-551604a8caf0"),
        URIRef("http://example.org/b6b4bdb7-29ec-5aa4-90e8-a44c714d21fb"),
        URIRef("http://example.org/b76949cf-36a4-56bf-9518-2009b76c5fd3"),
        URIRef("http://example.org/b8edc725-1c90-50ed-a4fd-9773e3f41131"),
        URIRef("http://example.org/bc910ccd-8fd2-5c5d-b33f-a948d12eb570"),
        URIRef("http://example.org/bda3e8bd-ef9f-5e9a-bc06-5e986ba41f47"),
        URIRef("http://example.org/bedcfa35-2b17-5895-b8c4-e826abf5fb15"),
        URIRef("http://example.org/c050a083-999b-53c1-b6b6-73d8fe7104e6"),
        URIRef("http://example.org/c096d436-c561-5800-b766-16ffb1b46eed"),
        URIRef("http://example.org/c2b9f921-02fb-5ce8-82ad-121a535a0e1b"),
        URIRef("http://example.org/c7583cf6-5739-5fc7-9f6c-683a7b0fc929"),
        URIRef("http://example.org/c846c2d7-45f6-508d-8e75-8afa7ede79f0"),
        URIRef("http://example.org/c8e74a3c-0e5e-58bd-96c5-3d630c8b8ff8"),
        URIRef("http://example.org/cc7207cb-b317-5280-8d0d-813727ada870"),
        URIRef("http://example.org/cca94b6b-357f-57e3-8b9a-2598abd1c127"),
        URIRef("http://example.org/d072b7dc-69bd-5026-a5a6-15c2f587c8de"),
        URIRef("http://example.org/d29a254c-e041-55cb-a7ea-72e714ee69c8"),
        URIRef("http://example.org/da71748a-7975-5bef-a570-0adaa57e7af6"),
        URIRef("http://example.org/df75edfb-4362-5200-a2b1-8f201d0d3496"),
        URIRef("http://example.org/e127a67e-8363-5172-9f0a-587716930b83"),
        URIRef("http://example.org/e352ec6b-ee18-58c1-9cbe-29e22357a3f5"),
        URIRef("http://example.org/e73dfb05-3f6a-54e4-8df2-34701b9330d5"),
        URIRef("http://example.org/ea241d1c-e25e-5c42-8e1d-41ae4b7fa9a8"),
        URIRef("http://example.org/f647d679-3a1f-508c-80e6-0483ad69084b"),
        URIRef("http://example.org/f8c36937-7470-5ffa-97ec-b15c62b0754c"),
        URIRef("http://example.org/fa49949f-bd33-5858-a1ed-c4721bd774b6"),
        URIRef("http://example.org/fcc251d3-1c41-5f5b-b93e-61483990d0ab"),
    }


def test_graph_generator_init_missing_analysis_process(
    enrichment_analyzer_instance_for_immune_data,
):
    ea = enrichment_analyzer_instance_for_immune_data
    ea.enricher_manager.simple_enrichment()

    with pytest.raises(MissingAnalysisProcess) as exc_info:
        GraphGenerator(ea)

    exception = exc_info.value
    expected_message = (
        "Any of the following analysis methods from AnndataAnalyser must be used first; "
        "co_annotation_report, enriched_co_annotation_report"
    )

    assert isinstance(exception, MissingAnalysisProcess)
    assert exception.args[0] == expected_message


def test_graph_generator_init_with_valid_input(enrichment_analyzer_instance_for_immune_data):
    ea = enrichment_analyzer_instance_for_immune_data
    ea.enricher_manager.simple_enrichment()
    ea.co_annotation_report()

    graph_generator = GraphGenerator(ea)

    assert graph_generator.ea == ea
    assert graph_generator.df.equals(ea.analyzer_manager.report_df)
    assert graph_generator.ns == Namespace("http://example.org/")
    assert graph_generator.graph is not None
    assert graph_generator.label_priority is None


def test_graph_generator_init_accepts_dataset_metadata(
    enrichment_analyzer_instance_for_immune_data,
):
    ea = enrichment_analyzer_instance_for_immune_data
    ea.enricher_manager.simple_enrichment()
    ea.co_annotation_report()

    dataset_metadata = {
        "dataset_id": SCHEMA_TEST_DATASET_ID,
        "dataset_version_id": SCHEMA_TEST_DATASET_VERSION_ID,
    }
    graph_generator = GraphGenerator(ea, dataset_metadata=dataset_metadata)

    assert graph_generator.dataset_metadata == dataset_metadata


def test_generate_rdf_graph_with_merge(graph_generator_instance_for_kidney, expected_stable_ids):
    graph_generator = graph_generator_instance_for_kidney
    graph_generator.generate_rdf_graph(merge=True)
    assert (
        set(
            graph_generator.graph.subjects(
                predicate=RDF.type, object=URIRef("http://purl.obolibrary.org/obo/PCL_0010001")
            )
        )
        == expected_stable_ids
    )
    assert len(graph_generator.graph) == 1003
    assert (
        len([[s, p, o] for s, p, o in graph_generator.graph.triples((None, RDF.type, None))]) == 178
    )
    assert (
        len([[s, p, o] for s, p, o in graph_generator.graph.triples((None, RDFS.label, None))])
        == 31
    )
    assert (
        len(
            [
                [s, p, o]
                for s, p, o in graph_generator.graph.triples(
                    (None, URIRef("http://purl.obolibrary.org/obo/RO_0015003"), None)
                )
            ]
        )
        == 92
    )
    assert (
        len(
            [
                [s, p, o]
                for s, p, o in graph_generator.graph.triples(
                    (None, URIRef("http://example.org/cell_type"), None)
                )
            ]
        )
        == 26
    )

    graph_generator.graph = Graph().add(
        (URIRef("http://example.org/subject1"), RDF.type, OWL.Class)
    )
    assert len(graph_generator.graph) == 1
    graph_generator.generate_rdf_graph()
    assert len(graph_generator.graph) == 1


def test_generate_rdf_graph_without_merge(graph_generator_instance_for_kidney):
    graph_generator = graph_generator_instance_for_kidney
    graph_generator.generate_rdf_graph()
    assert len(graph_generator.graph) == 3572
    assert (
        len([[s, p, o] for s, p, o in graph_generator.graph.triples((None, RDF.type, None))]) == 352
    )


def test_enrich_graph_missing_enrichment_process(enrichment_analyzer_instance_for_kidney_data):
    ea = enrichment_analyzer_instance_for_kidney_data
    ea.co_annotation_report()
    gg = GraphGenerator(ea)

    with pytest.raises(MissingEnrichmentProcess) as exc_info:
        gg.enrich_rdf_graph()

    exception = exc_info.value
    expected_message = (
        "Any of the following enrichment methods from AnndataEnricher must be used first; "
        "contextual_slim_enrichment, full_slim_enrichment, minimal_slim_enrichment, "
        "simple_enrichment"
    )

    assert isinstance(exception, MissingEnrichmentProcess)
    assert exception.args[0] == expected_message


def test_enrich_rdf_graph_with_merge(graph_generator_instance_for_kidney):
    graph_generator = graph_generator_instance_for_kidney
    graph_generator.generate_rdf_graph(merge=True)

    assert len(graph_generator.graph) == 1003

    graph_generator.enrich_rdf_graph()

    assert len(graph_generator.graph) == 1511
    assert (
        URIRef(CONSIST_OF.get("iri")),
        RDFS.label,
        Literal(CONSIST_OF.get("label")),
    ) in graph_generator.graph
    assert (None, RDF.type, OWL.Restriction) in graph_generator.graph
    assert (None, OWL.onProperty, URIRef(CONSIST_OF.get("iri"))) in graph_generator.graph
    assert (None, OWL.someValuesFrom, None) in graph_generator.graph
    assert (
        len(
            [
                s
                for s in graph_generator.graph.subjects()
                if str(s).startswith("http://purl.obolibrary.org/obo/CL_")
            ]
        )
        == 560
    )


def test_enrich_rdf_graph_without_merge(graph_generator_instance_for_kidney):
    graph_generator = graph_generator_instance_for_kidney
    graph_generator.generate_rdf_graph()

    assert len(graph_generator.graph) == 3572

    graph_generator.enrich_rdf_graph()

    assert len(graph_generator.graph) == 4080


def test_save_rdf_graph(graph_generator_instance_for_kidney):
    graph = Graph()
    subject = URIRef("http://example.org/subject")
    predicate = URIRef("http://example.org/predicate")
    obj = Literal("Object")
    graph.add((subject, predicate, obj))

    graph_generator = graph_generator_instance_for_kidney
    graph_generator.save_rdf_graph(graph, "test_graph", "xml")

    file_path = "test_graph.owl"
    assert os.path.exists(file_path), "File was not saved."
    assert os.path.isfile(file_path), "Path is not a file."
    file_size = os.path.getsize(file_path)
    assert file_size > 0

    os.remove(file_path)

    with pytest.raises(InvalidGraphFormat) as exc_info:
        graph_generator.save_rdf_graph(graph, "test_graph", "invalid_format")

    exception = exc_info.value
    expected_message = "Graph format, invalid_format, provided for save_rdf_graph is invalid. Please use one of xml, ttl, nt"

    assert isinstance(exception, InvalidGraphFormat)
    assert exception.args[0] == expected_message


def test_transitive_reduction(graph_generator_instance_for_kidney):
    graph_generator = graph_generator_instance_for_kidney
    graph_generator.generate_rdf_graph()
    # graph_generator.transitive_reduction()


SUBCLUSTER_OF_IRI = URIRef("http://purl.obolibrary.org/obo/RO_0015003")


def copy_graph(graph):
    copied = Graph()
    for triple in graph:
        copied.add(triple)
    return copied


@pytest.fixture()
def reduction_calls(monkeypatch):
    """Record pandasaurus' apply_transitive_reduction calls, still running the real one."""
    calls = []
    real = graph_generator_module.graphgen.apply_transitive_reduction

    def spy(graph, predicate_list):
        calls.append(list(predicate_list))
        return real(graph, predicate_list)

    monkeypatch.setattr(graph_generator_module.graphgen, "apply_transitive_reduction", spy)
    return calls


@pytest.fixture()
def pandasaurus_log(caplog):
    """Capture pandasaurus' log records; its logger does not propagate to the root."""
    pandasaurus_logger = logging.getLogger("pandasaurus.utils.logging_config")
    pandasaurus_logger.addHandler(caplog.handler)
    yield caplog
    pandasaurus_logger.removeHandler(caplog.handler)


def test_no_subcluster_reduction_without_subclusters(
    enrichment_analyzer_instance_for_immune_data, reduction_calls, pandasaurus_log
):
    # one author column: no "subcluster of" edges to reduce
    ea = enrichment_analyzer_instance_for_immune_data
    ea.enricher_manager.simple_enrichment()
    ea.co_annotation_report()
    graph_generator = GraphGenerator(ea)

    graph_generator.generate_rdf_graph()

    assert (None, SUBCLUSTER_OF_IRI, None) not in graph_generator.graph
    assert [SUBCLUSTER_OF_IRI.toPython()] not in reduction_calls
    assert not [r for r in pandasaurus_log.records if r.levelno >= logging.ERROR]
    # the reduction would have left the graph as it is
    reduced = graph_generator_module.graphgen.apply_transitive_reduction(
        copy_graph(graph_generator.graph), [SUBCLUSTER_OF_IRI.toPython()]
    )
    assert set(reduced) == set(graph_generator.graph)


def test_subcluster_reduction_with_subclusters(
    graph_generator_instance_for_kidney, reduction_calls
):
    graph_generator = graph_generator_instance_for_kidney

    graph_generator.generate_rdf_graph()

    assert (None, SUBCLUSTER_OF_IRI, None) in graph_generator.graph
    assert [SUBCLUSTER_OF_IRI.toPython()] in reduction_calls


def test_add_label_to_terms(graph_generator_instance_for_kidney):
    graph_generator = graph_generator_instance_for_kidney

    # Define a sample RDF graph
    sample_graph = Graph()
    sample_graph.bind("ns", Namespace("http://example.org/"))

    subject1 = URIRef("http://example.org/subject1")
    subject2 = URIRef("http://example.org/subject2")
    predicate11 = URIRef("http://example.org/predicate11")
    predicate12 = URIRef("http://example.org/predicate12")
    predicate21 = URIRef("http://example.org/predicate21")
    predicate22 = URIRef("http://example.org/predicate22")
    literal11 = Literal("literal11")
    literal12 = Literal("literal12")
    literal21 = Literal("literal21")
    literal22 = Literal("literal22")

    sample_graph.add((subject1, RDF.type, OWL.Class))
    sample_graph.add((subject1, predicate11, literal11))
    sample_graph.add((subject1, predicate12, literal12))
    sample_graph.add((subject2, RDF.type, OWL.Class))
    sample_graph.add((subject2, predicate21, literal21))
    sample_graph.add((subject2, predicate22, literal22))

    assert len(sample_graph) == 6

    with pytest.raises(ValueError) as exc_info:
        graph_generator.add_label_to_terms(sample_graph)

    exception = exc_info.value
    expected_message = (
        "The priority order for adding labels is missing. "
        "Please use set_label_adding_priority method."
    )

    assert isinstance(exception, ValueError)
    assert exception.args[0] == expected_message

    graph_generator.set_label_adding_priority(
        {"predicate11": 4, "predicate12": 3, "predicate21": 2, "predicate22": 1}
    )
    graph_generator.add_label_to_terms(sample_graph)

    assert (subject1, RDFS.label, literal11) in sample_graph
    assert (subject2, RDFS.label, literal21) in sample_graph


def test_set_label_adding_priority_list(graph_generator_instance_for_kidney):
    graph_generator = graph_generator_instance_for_kidney

    label_priority_list = ["label1", "label2", "label3"]
    graph_generator.set_label_adding_priority(label_priority_list)

    assert graph_generator.label_priority == {
        "label1": 4,
        "label2": 3,
        "label3": 2,
        "cell_type": 1,
    }
    label_priority_list = ["cell_type", "label1", "label2", "label3"]
    graph_generator.set_label_adding_priority(label_priority_list)

    assert graph_generator.label_priority == {
        "cell_type": 4,
        "label1": 3,
        "label2": 2,
        "label3": 1,
    }


def test_set_label_adding_priority_dict(graph_generator_instance_for_kidney):
    graph_generator = graph_generator_instance_for_kidney

    label_priority_dict = {"label1": 5, "label2": 3, "label3": 7}
    graph_generator.set_label_adding_priority(label_priority_dict)

    assert graph_generator.label_priority == label_priority_dict


def test_set_label_adding_priority_invalid(graph_generator_instance_for_kidney):
    graph_generator = graph_generator_instance_for_kidney

    with pytest.raises(ValueError) as exc_info:
        invalid_priority = {3, 5}
        graph_generator.set_label_adding_priority(invalid_priority)

    exception = exc_info.value
    expected_message = "Invalid priority format"

    assert isinstance(exception, ValueError)
    assert exception.args[0] == expected_message

    with pytest.raises(ValueError) as exc_info:
        invalid_priority = {5: "label1"}
        graph_generator.set_label_adding_priority(invalid_priority)

    exception = exc_info.value
    expected_message = "Invalid types in priority dictionary"

    assert isinstance(exception, ValueError)
    assert exception.args[0] == expected_message


def test_generate_rdf_graph_adds_cluster_schema_provenance(
    graph_generator_instance_for_schema_unit_test,
):
    graph_generator = graph_generator_instance_for_schema_unit_test
    graph_generator.generate_rdf_graph(merge=True)

    cluster_nodes = list(
        graph_generator.graph.subjects(
            predicate=RDF.type, object=URIRef("http://purl.obolibrary.org/obo/PCL_0010001")
        )
    )
    assert len(cluster_nodes) == 1

    cluster_node = cluster_nodes[0]
    assert (
        cluster_node,
        graph_generator.ns.author_label_column,
        Literal("subclass.full"),
    ) in graph_generator.graph
    assert (
        cluster_node,
        graph_generator.ns.author_synonym_columns,
        Literal(json.dumps(["subclass.l1", "author_cell_type"])),
    ) in graph_generator.graph
    assert (
        cluster_node,
        graph_generator.ns["subclass.full"],
        Literal("Monocyte-derived macrophages"),
    ) in graph_generator.graph
    assert (
        cluster_node,
        graph_generator.ns["subclass.l1"],
        Literal("macrophage"),
    ) in graph_generator.graph
    assert (
        cluster_node,
        graph_generator.ns.author_cell_type,
        Literal("Monocyte-derived macrophages"),
    ) in graph_generator.graph


def test_generate_rdf_graph_adds_dataset_census_properties(
    graph_generator_instance_for_schema_unit_test,
):
    graph_generator = graph_generator_instance_for_schema_unit_test
    graph_generator.generate_rdf_graph(merge=True)

    dataset_node = next(
        graph_generator.graph.subjects(
            predicate=RDF.type, object=URIRef("https://schema.org/Dataset")
        )
    )
    assert (
        dataset_node,
        graph_generator.ns.census_dataset_id,
        Literal(SCHEMA_TEST_DATASET_VERSION_ID),
    ) in graph_generator.graph
    assert (
        dataset_node,
        graph_generator.ns.census_version_cached,
        Literal("2025-11-08"),
    ) in graph_generator.graph
    assert (dataset_node, graph_generator.ns.dataset_id, None) not in graph_generator.graph
    assert (dataset_node, graph_generator.ns.dataset_version_id, None) not in graph_generator.graph


def test_generate_rdf_graph_uses_dataset_metadata_for_dataset_properties(
    graph_generator_instance_for_schema_unit_test_with_metadata,
):
    graph_generator = graph_generator_instance_for_schema_unit_test_with_metadata
    graph_generator.generate_rdf_graph(merge=True)

    dataset_node = next(
        graph_generator.graph.subjects(
            predicate=RDF.type, object=URIRef("https://schema.org/Dataset")
        )
    )
    assert dataset_node == URIRef(
        f"https://cellxgene.cziscience.com/e/{SCHEMA_TEST_DATASET_ID}.cxg/"
    )
    assert (
        dataset_node,
        graph_generator.ns.dataset_id,
        Literal(SCHEMA_TEST_DATASET_ID),
    ) in graph_generator.graph
    assert (
        dataset_node,
        graph_generator.ns.dataset_version_id,
        Literal(SCHEMA_TEST_DATASET_VERSION_ID),
    ) in graph_generator.graph
    assert (
        dataset_node,
        graph_generator.ns.census_dataset_id,
        Literal(SCHEMA_TEST_DATASET_ID),
    ) in graph_generator.graph
    assert (
        dataset_node,
        graph_generator.ns.census_version_cached,
        Literal("2025-11-08"),
    ) in graph_generator.graph


def test_generate_rdf_graph_prefers_dataset_id_for_uuid_seeding(
    graph_generator_instance_for_schema_unit_test_with_metadata,
):
    graph_generator = graph_generator_instance_for_schema_unit_test_with_metadata
    graph_generator.generate_rdf_graph(merge=True)

    cluster_nodes = list(
        graph_generator.graph.subjects(
            predicate=RDF.type, object=URIRef("http://purl.obolibrary.org/obo/PCL_0010001")
        )
    )
    assert cluster_nodes == [URIRef(f"http://example.org/{SCHEMA_TEST_METADATA_CLUSTER_ID}")]


def test_generate_rdf_graph_preserves_legacy_uuid_seeding_without_dataset_metadata(
    graph_generator_instance_for_schema_unit_test,
):
    graph_generator = graph_generator_instance_for_schema_unit_test
    graph_generator.generate_rdf_graph(merge=True)

    cluster_nodes = list(
        graph_generator.graph.subjects(
            predicate=RDF.type, object=URIRef("http://purl.obolibrary.org/obo/PCL_0010001")
        )
    )
    assert cluster_nodes == [URIRef(f"http://example.org/{SCHEMA_TEST_LEGACY_CLUSTER_ID}")]


@pytest.fixture()
def graph_generator_for_metadata_nodes(graph_generator_instance_for_schema_unit_test):
    from pandasaurus_cxg.graph_generator.graph_predicates import CLUSTER

    gg = graph_generator_instance_for_schema_unit_test
    gg.ea.analyzer_manager.all_cell_type_identifiers = ["author_cell_type", "cell_type"]
    gg.ea.enricher_manager.anndata.obs = pd.DataFrame(
        {
            "author_cell_type": ["T"] * 5,
            "self_reported_ethnicity": [
                "European",
                "Han Chinese",
                "unknown",
                "African,Asian",
                "MouseStage",
            ],
            "self_reported_ethnicity_ontology_term_id": [
                "HANCESTRO:0005",
                "HANCESTRO:0027",
                "unknown",
                "HANCESTRO:0010,HANCESTRO:0008",
                "FOOBAR:0001",
            ],
        }
    )
    cluster = gg.ns["cluster1"]
    gg.graph.add((cluster, RDF.type, URIRef(CLUSTER.get("iri"))))
    gg.graph.add((cluster, gg.ns["author_cell_type"], Literal("T")))
    return gg


def _metadata_targets(graph):
    return {o for o in graph.objects(None, OWL.annotatedTarget)}


def test_add_metadata_nodes_produces_absolute_iris(graph_generator_for_metadata_nodes):
    gg = graph_generator_for_metadata_nodes
    gg.add_metadata_nodes(["self_reported_ethnicity"])
    targets = _metadata_targets(gg.graph)

    for target in targets:
        assert str(target).startswith("http"), target
        assert not str(target).startswith("None"), target

    obo = "http://purl.obolibrary.org/obo/"
    assert URIRef(f"{obo}HANCESTRO_0005") in targets
    assert URIRef(f"{obo}HANCESTRO_0027") in targets
    # multi-valued IDs are split into one target per term
    assert URIRef(f"{obo}HANCESTRO_0010") in targets
    assert URIRef(f"{obo}HANCESTRO_0008") in targets
    assert gg.graph.value(URIRef(f"{obo}HANCESTRO_0010"), RDFS.label) == Literal("African")
    # unknown prefixes fall back to the OBO PURL pattern
    assert URIRef(f"{obo}FOOBAR_0001") in targets
    assert len(targets) == 6


def test_add_metadata_nodes_unknown_value_iri_is_deterministic(
    graph_generator_for_metadata_nodes,
):
    gg = graph_generator_for_metadata_nodes
    gg.add_metadata_nodes(["self_reported_ethnicity"])
    gg.add_metadata_nodes(["self_reported_ethnicity"])

    unknown_targets = set(gg.graph.subjects(RDFS.label, Literal("unknown")))
    assert len(unknown_targets) == 1
    assert str(next(iter(unknown_targets))).startswith(str(gg.ns))
