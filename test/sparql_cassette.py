"""
Record and replay the Ubergraph SPARQL queries made through pandasaurus.

The enrichment tests would otherwise query Ubergraph live, so their expected
counts and labels change whenever the ontologies do. Every pandasaurus query goes
through ``pandasaurus.utils.query_utils.run_sparql_query``, so that is the one
function swapped out here.

Modes, set with the ``PANDASAURUS_SPARQL`` environment variable:

``replay`` (default)
    Answer queries from ``test/data/sparql_cassette.json``. No network access.
    A query that is not in the cassette fails the test.
``record``
    Query Ubergraph and rewrite the cassette with the queries this run made.
    Run the whole suite in this mode, or queries from tests that were not run
    are dropped from the cassette.
``live``
    Query Ubergraph and leave the cassette alone, to see how the tests fare
    against the current ontologies.

pandasaurus builds some queries from ``set()``s and splits them into chunks of
terms, so the chunk contents depend on string hash order and change from run to
run. In replay and record mode ``chunks`` sorts the list first, and the cassette
key sorts the terms inside each ``VALUES { ... }`` block, so the same tests
always make the same queries.
"""
import json
import os
import re

import pandasaurus.curie_validator
import pandasaurus.query
import pandasaurus.slim_manager
from pandasaurus.utils import query_utils

CASSETTE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "sparql_cassette.json")
MODES = ("replay", "record", "live")

# modules that imported run_sparql_query by name
_QUERY_MODULES = (pandasaurus.query, pandasaurus.slim_manager, pandasaurus.curie_validator)
_VALUES_BLOCK = re.compile(r"(VALUES\s+\?\w+\s*\{)([^}]*)(\})")


def get_mode() -> str:
    mode = os.environ.get("PANDASAURUS_SPARQL", "replay").lower()
    if mode not in MODES:
        raise ValueError(f"PANDASAURUS_SPARQL must be one of {', '.join(MODES)}, not {mode!r}")
    return mode


def query_key(query: str) -> str:
    """The query with whitespace collapsed and the terms of each VALUES block sorted."""
    query = _VALUES_BLOCK.sub(
        lambda m: f"{m.group(1)} {' '.join(sorted(m.group(2).split()))} {m.group(3)}", query
    )
    return " ".join(query.split())


def sorted_chunks(lst, n):
    """pandasaurus' chunks(), but with the list sorted so chunk contents are stable."""
    lst = sorted(lst)
    for i in range(0, len(lst), n):
        yield lst[i : i + n]


class SparqlCassette:
    def __init__(self, mode: str, path: str = CASSETTE_PATH):
        self.mode = mode
        self.path = path
        self.recorded = {}
        self.entries = {}
        if mode == "replay":
            if not os.path.exists(path):
                raise FileNotFoundError(
                    f"{path} is missing: run the tests once with PANDASAURUS_SPARQL=record"
                )
            with open(path) as f:
                self.entries = json.load(f)
        self._live = query_utils.run_sparql_query

    def run_sparql_query(self, query: str):
        key = query_key(query)
        if self.mode == "replay":
            if key not in self.entries:
                raise LookupError(
                    "SPARQL query not in test/data/sparql_cassette.json. If the test or the "
                    "pandasaurus version changed, re-record it with PANDASAURUS_SPARQL=record.\n"
                    f"Query: {query[:500]}"
                )
            return iter(self.entries[key])
        results = [dict(row) for row in self._live(query)]
        self.recorded[key] = results
        return iter(results)

    def install(self, monkeypatch):
        if self.mode == "live":
            return
        for module in _QUERY_MODULES:
            monkeypatch.setattr(module, "run_sparql_query", self.run_sparql_query)
        monkeypatch.setattr(pandasaurus.query, "chunks", sorted_chunks)

    def save(self):
        if self.mode != "record":
            return
        with open(self.path, "w") as f:
            json.dump(dict(sorted(self.recorded.items())), f, indent=1, sort_keys=True)
            f.write("\n")
