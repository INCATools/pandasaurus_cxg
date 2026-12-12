import json

import pytest

from .sparql_cassette import SparqlCassette, get_mode, query_key, sorted_chunks


def test_query_key_ignores_values_order_and_whitespace():
    a = "SELECT ?s WHERE {\n  VALUES ?s { CL:2 CL:1 }\n  VALUES ?o { CL:4 CL:3 } }"
    b = "SELECT ?s WHERE { VALUES ?s {CL:1 CL:2} VALUES ?o {CL:3   CL:4} }"
    assert query_key(a) == query_key(b)


def test_query_key_keeps_variables_apart():
    # mirrored subject/object blocks are different queries
    a = "VALUES ?s { CL:1 } VALUES ?o { CL:2 }"
    b = "VALUES ?s { CL:2 } VALUES ?o { CL:1 }"
    assert query_key(a) != query_key(b)


def test_sorted_chunks_are_stable():
    assert list(sorted_chunks(["c", "a", "d", "b", "e"], 2)) == [["a", "b"], ["c", "d"], ["e"]]


def test_replay_returns_recorded_rows_and_rejects_unknown_queries(tmp_path):
    path = tmp_path / "cassette.json"
    path.write_text(json.dumps({query_key("VALUES ?s { CL:1 }"): [{"s": "CL:1"}]}))
    cassette = SparqlCassette("replay", str(path))
    assert list(cassette.run_sparql_query("VALUES ?s {CL:1}")) == [{"s": "CL:1"}]
    with pytest.raises(LookupError, match="PANDASAURUS_SPARQL=record"):
        cassette.run_sparql_query("VALUES ?s { CL:2 }")


def test_get_mode(monkeypatch):
    monkeypatch.delenv("PANDASAURUS_SPARQL", raising=False)
    assert get_mode() == "replay"
    monkeypatch.setenv("PANDASAURUS_SPARQL", "LIVE")
    assert get_mode() == "live"
    monkeypatch.setenv("PANDASAURUS_SPARQL", "offline")
    with pytest.raises(ValueError):
        get_mode()
