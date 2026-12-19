"""Tests for reading remote h5ad files over HTTP range requests.

A local HTTP server that honours ``Range`` (range_server.py, in its own process) serves the
fixtures, so the requests/h5py path runs end to end without network access. Tests marked
``live`` read real CELLxGENE files and are excluded by default (run them with ``pytest -m live``).
"""

import logging
import os
import subprocess
import sys
import threading
from contextlib import contextmanager

import anndata
import h5py
import numpy as np
import pandas as pd
import pytest

from pandasaurus_cxg.anndata_analyzer import AnndataAnalyzer
from pandasaurus_cxg.enrichment_analysis import AnndataEnrichmentAnalyzer
from pandasaurus_cxg.utils import remote_h5ad
from pandasaurus_cxg.utils.anndata_loader import AnndataLoader
from pandasaurus_cxg.utils.exceptions import RemoteH5adError

DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
RANGE_SERVER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "range_server.py")
PROXY_VARIABLES = ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy"]


@pytest.fixture(autouse=True)
def no_proxy(monkeypatch):
    # requests honours proxy variables, so a proxy set in the environment would intercept localhost
    for variable in PROXY_VARIABLES:
        monkeypatch.delenv(variable, raising=False)


def _n_obs_or_error(url: str):
    """Load ``url`` in a worker process; return n_obs, or the error message."""
    try:
        return AnndataLoader.load_from_url(url, block_size=256 * 1024).n_obs
    except RemoteH5adError as e:
        return f"error: {e}"


@contextmanager
def serve(directory: str, mode: str = "range"):
    """Serve ``directory`` from a separate process on 127.0.0.1 and yield its base URL.

    ``mode`` is ``range``, ``norange`` (ignores ``Range``) or ``flaky:N`` (503 to the first N
    requests). See range_server.py for why the server is never run in the test process.
    """
    server = subprocess.Popen(
        [sys.executable, RANGE_SERVER, directory, mode], stdout=subprocess.PIPE, text=True
    )
    try:
        port = int(server.stdout.readline())
        yield f"http://127.0.0.1:{port}"
    finally:
        server.terminate()
        server.wait(timeout=10)
        server.stdout.close()


@pytest.fixture(scope="module")
def base_url():
    with serve(DATA_DIR) as url:
        yield url


@pytest.mark.parametrize(
    "path, expected",
    [
        ("https://datasets.cellxgene.cziscience.com/x.h5ad", True),
        ("HTTP://example.org/x.h5ad", True),
        ("test/data/human_kidney.h5ad", False),
        ("/abs/path/x.h5ad", False),
        ("s3://bucket/x.h5ad", False),
    ],
)
def test_is_url(path, expected):
    assert remote_h5ad.is_url(path) is expected


@pytest.mark.parametrize(
    "file_bytes, expected",
    [
        (None, remote_h5ad.LARGE_FILE_BLOCK_SIZE),
        (30 * 10**6, remote_h5ad.SMALL_FILE_BLOCK_SIZE),
        (3 * 10**9, remote_h5ad.LARGE_FILE_BLOCK_SIZE),
    ],
)
def test_default_block_size(file_bytes, expected):
    assert remote_h5ad.default_block_size(file_bytes) == expected


def test_load_dispatches_on_url(mocker):
    from_url = mocker.patch.object(AnndataLoader, "load_from_url", return_value="remote")
    from_file = mocker.patch.object(AnndataLoader, "load_from_file", return_value="local")

    assert AnndataLoader.load("https://example.org/x.h5ad") == "remote"
    assert AnndataLoader.load("test/data/x.h5ad") == "local"
    from_url.assert_called_once_with("https://example.org/x.h5ad")
    from_file.assert_called_once_with("test/data/x.h5ad")


def test_check_range_support(base_url):
    size = remote_h5ad.check_range_support(f"{base_url}/human_kidney.h5ad")

    assert size == os.path.getsize(os.path.join(DATA_DIR, "human_kidney.h5ad"))


def test_range_reader_reads_exact_bytes(base_url):
    path = os.path.join(DATA_DIR, "immune_example.h5ad")
    with open(path, "rb") as f:
        expected = f.read()
    size, block = len(expected), 64 * 1024
    rng = np.random.default_rng(0)
    reads = [(0, 10), (block - 3, 6), (block, block), (5, 3 * block + 7), (size - 5, 100)]
    reads += [
        (int(o), int(n)) for o, n in zip(rng.integers(0, size, 40), rng.integers(1, 5 * block, 40))
    ]

    with remote_h5ad.open_remote(f"{base_url}/immune_example.h5ad", block_size=block) as reader:
        assert reader.size == size
        assert reader.seek(0, os.SEEK_END) == size
        for offset, length in reads:
            reader.seek(offset)
            assert reader.read(length) == expected[offset : offset + length]
        reader.seek(0, os.SEEK_END)
        assert reader.read(10) == b""
        # every block is fetched once at most, so the bytes fetched never exceed the file
        assert reader.bytes_fetched <= size


def test_cache_is_bounded_in_bytes(base_url, monkeypatch):
    path = os.path.join(DATA_DIR, "immune_example.h5ad")
    with open(path, "rb") as f:
        expected = f.read()
    block = 64 * 1024
    monkeypatch.setattr(remote_h5ad, "MAX_CACHE_BYTES", 4 * block)

    with remote_h5ad.open_remote(f"{base_url}/immune_example.h5ad", block_size=block) as reader:
        assert reader.max_blocks == 4
        for offset in range(0, 8 * block, block):
            reader.seek(offset)
            assert reader.read(block) == expected[offset : offset + block]
            assert len(reader._blocks) <= 4
        requests = reader.requests
        assert reader.refetched_bytes == 0  # blocks were dropped but none read again yet
        reader.seek(0)  # block 0 was evicted, so it is fetched again
        assert reader.read(10) == expected[:10]
        assert reader.requests == requests + 1
        assert reader.evicted_blocks >= 4
        assert reader.cache_limit_reached
        assert reader.refetched_bytes == block


def test_max_cache_bytes_overrides_the_default(base_url):
    url = f"{base_url}/immune_example.h5ad"
    with remote_h5ad.open_remote(url, block_size=64 * 1024, max_cache_bytes=256 * 1024) as reader:
        assert reader.max_cache_bytes == 256 * 1024
        assert reader.max_blocks == 4


@pytest.fixture
def remote_log(caplog):
    """Capture pandasaurus_cxg's log records; its logger does not propagate to the root."""
    remote_h5ad.logger.addHandler(caplog.handler)
    caplog.set_level(logging.INFO, logger=remote_h5ad.logger.name)
    yield caplog
    remote_h5ad.logger.removeHandler(caplog.handler)


def test_reaching_the_cache_limit_warns_and_still_reads_correctly(base_url, remote_log):
    url = f"{base_url}/immune_example.h5ad"
    local = anndata.read_h5ad(os.path.join(DATA_DIR, "immune_example.h5ad"))

    remote = AnndataLoader.load_from_url(url, block_size=64 * 1024, max_cache_bytes=128 * 1024)

    pd.testing.assert_frame_equal(remote.obs, local.obs)
    assert remote.uns.keys() == local.uns.keys()
    warnings = [r.getMessage() for r in remote_log.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert warnings[0].startswith(f"Block cache limit (0.125 MiB) reached while reading {url}: ")
    assert "MB fetched again" in warnings[0]
    assert "raise max_cache_bytes" in warnings[0]
    infos = [r.getMessage() for r in remote_log.records if r.levelno == logging.INFO]
    assert infos[-1].endswith(", cache limit reached")


def test_the_warning_needs_blocks_fetched_again(base_url, remote_log):
    url = f"{base_url}/immune_example.h5ad"
    block = 64 * 1024
    with remote_h5ad.open_remote(url, block_size=block, max_cache_bytes=4 * block) as reader:
        for offset in range(0, 8 * block, block):  # blocks dropped, none needed again
            reader.seek(offset)
            reader.read(block)
        remote_h5ad._log_read(url, 1, reader, 0.1)
        reader.seek(0)  # block 0 was dropped: fetched again
        reader.read(10)
        remote_h5ad._log_read(url, 1, reader, 0.1)

    first, second = (r for r in remote_log.records if r.levelno == logging.INFO)
    assert first.getMessage().endswith(", cache limit reached")
    assert second.getMessage().endswith(", cache limit reached")
    warnings = [r.getMessage() for r in remote_log.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1  # only after block 0 was fetched again
    assert f"{block / 1e6:.1f} MB fetched again" in warnings[0]


def test_a_read_within_the_cache_limit_does_not_warn(base_url, remote_log):
    AnndataLoader.load_from_url(f"{base_url}/immune_example.h5ad", block_size=64 * 1024)

    assert not [r for r in remote_log.records if r.levelno >= logging.WARNING]
    assert "cache limit reached" not in remote_log.records[-1].getMessage()


def test_large_blocks_bound_the_cache():
    with remote_h5ad.open_remote("http://unused", block_size=32 * 1024 * 1024, size=1) as reader:
        assert reader.max_blocks == remote_h5ad.MAX_CACHE_BYTES // (32 * 1024 * 1024)


def test_load_from_url_matches_local_file(base_url):
    local = anndata.read_h5ad(os.path.join(DATA_DIR, "human_kidney.h5ad"))

    remote = AnndataLoader.load_from_url(f"{base_url}/human_kidney.h5ad")

    pd.testing.assert_frame_equal(remote.obs, local.obs)
    assert remote.shape == local.shape
    assert remote.var_names.equals(local.var_names)
    assert remote.uns.keys() == local.uns.keys()
    assert remote.uns["citation"] == local.uns["citation"]
    assert remote.X.nnz == 0


@pytest.mark.parametrize("block_size", [64 * 1024, 4 * 1024 * 1024, 32 * 1024 * 1024])
def test_load_from_url_block_size(base_url, block_size):
    remote = AnndataLoader.load_from_url(f"{base_url}/immune_example.h5ad", block_size=block_size)

    assert remote.n_obs == anndata.read_h5ad(os.path.join(DATA_DIR, "immune_example.h5ad")).n_obs


def test_missing_file_raises(base_url):
    with pytest.raises(RemoteH5adError, match="Could not reach"):
        AnndataLoader.load_from_url(f"{base_url}/no_such_file.h5ad")


def test_host_without_range_support_raises():
    with serve(DATA_DIR, "norange") as url:
        with pytest.raises(RemoteH5adError, match="range support"):
            AnndataLoader.load_from_url(f"{url}/human_kidney.h5ad")


def test_host_without_range_support_raises_without_preflight():
    with serve(DATA_DIR, "norange") as url:
        with pytest.raises(RemoteH5adError, match="range requests"):
            AnndataLoader.load_from_url(f"{url}/human_kidney.h5ad", preflight=False)


def test_missing_file_without_preflight_raises(base_url):
    with pytest.raises(RemoteH5adError, match="not found"):
        AnndataLoader.load_from_url(f"{base_url}/no_such_file.h5ad", preflight=False)


def test_failed_load_does_not_stall_later_loads(base_url):
    """A load that fails mid-request must not leave anything behind that stalls the next one.

    With one fsspec session shared by every load, a failed read from a host without range
    support left a half-open connection that stalled a later load (within ~6 rounds) until
    aiohttp's 300 s timeout. The loads run in a thread so a regression fails here, fast.
    """
    outcome = {}

    def rounds():
        with serve(DATA_DIR, "norange") as no_range_url:
            for _ in range(15):
                with pytest.raises(RemoteH5adError):
                    AnndataLoader.load_from_url(
                        f"{no_range_url}/human_kidney.h5ad", preflight=False
                    )
                outcome["n_obs"] = AnndataLoader.load_from_url(
                    f"{base_url}/immune_example.h5ad", block_size=256 * 1024
                ).n_obs
        outcome["done"] = True

    worker = threading.Thread(target=rounds, daemon=True)
    worker.start()
    worker.join(timeout=90)

    assert not worker.is_alive(), "a load stalled after a failed load"
    assert outcome.get("done") and outcome["n_obs"] > 0


def test_transient_errors_are_retried():
    # the first request (the HEAD preflight) gets a 503; without a retry the load would fail
    with serve(DATA_DIR, "flaky:1") as url:
        adata = AnndataLoader.load_from_url(f"{url}/immune_example.h5ad")

    assert adata.n_obs > 0


def test_persistent_errors_raise(monkeypatch):
    monkeypatch.setattr(remote_h5ad, "MAX_RETRIES", 1)
    with serve(DATA_DIR, "flaky:1000") as url:
        with pytest.raises(RemoteH5adError, match="HTTP 503"):
            AnndataLoader.load_from_url(f"{url}/immune_example.h5ad")


def test_loads_from_several_threads(base_url):
    """Loads in threads must not deadlock.

    With fsspec, h5py's global lock (held through each read) could meet a garbage collection
    on fsspec's background threads, and 8 threads deadlocked within a few hundred loads.
    """
    url = f"{base_url}/immune_example.h5ad"
    results = []

    def load():
        for _ in range(8):
            results.append(AnndataLoader.load_from_url(url, block_size=256 * 1024).n_obs)

    workers = [threading.Thread(target=load, daemon=True) for _ in range(4)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=120)

    assert not any(worker.is_alive() for worker in workers), "a threaded load deadlocked"
    assert len(results) == 32 and len(set(results)) == 1


def test_loads_in_a_process_pool(base_url):
    """The way to load many datasets in parallel: one process per load."""
    import multiprocessing
    from concurrent.futures import ProcessPoolExecutor

    urls = [f"{base_url}/immune_example.h5ad"] * 5 + [f"{base_url}/no_such_file.h5ad"]
    context = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(2, mp_context=context) as pool:
        results = list(pool.map(_n_obs_or_error, urls, timeout=300))

    n_obs = anndata.read_h5ad(os.path.join(DATA_DIR, "immune_example.h5ad")).n_obs
    assert results[:5] == [n_obs] * 5
    assert "not found" in results[5]


def test_non_hdf5_file_raises(tmp_path):
    (tmp_path / "page.h5ad").write_text("<html><body>Not an h5ad</body></html>")
    with serve(str(tmp_path)) as url:
        with pytest.raises(RemoteH5adError, match="not a readable h5ad"):
            AnndataLoader.load_from_url(f"{url}/page.h5ad")


def test_hdf5_without_obs_raises(tmp_path):
    with h5py.File(tmp_path / "empty.h5ad", "w") as f:
        f.create_group("uns")
    with serve(str(tmp_path)) as url:
        with pytest.raises(RemoteH5adError, match="no /obs group"):
            AnndataLoader.load_from_url(f"{url}/empty.h5ad")


def test_legacy_recarray_obs_raises(tmp_path):
    with h5py.File(tmp_path / "legacy.h5ad", "w") as f:
        f.create_dataset("obs", data=np.array([(b"c1", 1)], dtype=[("index", "S2"), ("n", "i4")]))
    with serve(str(tmp_path)) as url:
        with pytest.raises(RemoteH5adError, match="pre-0.7"):
            AnndataLoader.load_from_url(f"{url}/legacy.h5ad")


def test_analyzer_from_url_matches_local_file(base_url, modified_human_kidney):
    local = AnndataAnalyzer.from_file_path(modified_human_kidney)
    remote = AnndataAnalyzer.from_file_path(f"{base_url}/modified_human_kidney.h5ad")

    assert remote.all_cell_type_identifiers == local.all_cell_type_identifiers
    pd.testing.assert_frame_equal(remote.co_annotation_report(), local.co_annotation_report())


def test_enrichment_analyzer_from_url_matches_local_file(base_url):
    local = AnndataEnrichmentAnalyzer(
        os.path.join(DATA_DIR, "immune_example.h5ad"), author_cell_type_list=["author_cell_type"]
    )
    remote = AnndataEnrichmentAnalyzer(
        f"{base_url}/immune_example.h5ad", author_cell_type_list=["author_cell_type"]
    )

    pd.testing.assert_frame_equal(remote.simple_enrichment(), local.simple_enrichment())


@pytest.mark.live
def test_live_cellxgene_matches_fixture():
    """The pinned CELLxGENE version behind immune_example.h5ad, read over the network."""
    url = "https://datasets.cellxgene.cziscience.com/3c83c0d9-af52-4f4b-96cf-a4d20ebdfb63.h5ad"
    fixture = anndata.read_h5ad(os.path.join(DATA_DIR, "immune_example.h5ad"))

    remote = AnndataLoader.load_from_url(url)

    assert remote.shape == fixture.shape
    assert set(fixture.obs.columns) <= set(remote.obs.columns)
    assert remote.uns["citation"] == fixture.uns["citation"]
    for column in ["cell_type", "cell_type_ontology_term_id", "author_cell_type", "tissue"]:
        assert remote.obs[column].value_counts().equals(fixture.obs[column].value_counts())
