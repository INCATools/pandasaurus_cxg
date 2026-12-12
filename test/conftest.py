import json
import os
import shutil

import h5py
import pytest
from anndata.experimental import write_elem

from .sparql_cassette import SparqlCassette, get_mode

DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")

# author cell type columns of human_kidney.h5ad, in priority order
KIDNEY_OBS_META = [
    "subclass.full",
    "subclass.l3",
    "subclass.l2",
    "subclass.l1",
    "class",
    "author_cell_type",
]


@pytest.fixture(scope="session", autouse=True)
def modified_human_kidney():
    """
    Create test/data/modified_human_kidney.h5ad: human_kidney.h5ad with uns["obs_meta"].

    The fixtures themselves are built by test/data/build_fixtures.py.
    """
    source = os.path.join(DATA_DIR, "human_kidney.h5ad")
    target = os.path.join(DATA_DIR, "modified_human_kidney.h5ad")
    if os.path.exists(source) and (
        not os.path.exists(target) or os.path.getmtime(target) < os.path.getmtime(source)
    ):
        shutil.copyfile(source, target)
        obs_meta = [
            {"field_name": field, "field_type": "author_cell_type_label"}
            for field in KIDNEY_OBS_META
        ]
        with h5py.File(target, "r+") as f:
            write_elem(f["uns"], "obs_meta", json.dumps(obs_meta))
    yield target


@pytest.fixture(scope="session", autouse=True)
def sparql_cassette():
    """
    Answer pandasaurus' Ubergraph queries from test/data/sparql_cassette.json.

    Set PANDASAURUS_SPARQL=record to refresh the cassette, or =live to query
    Ubergraph directly. See test/sparql_cassette.py.
    """
    cassette = SparqlCassette(get_mode())
    with pytest.MonkeyPatch.context() as monkeypatch:
        cassette.install(monkeypatch)
        yield cassette
    cassette.save()
