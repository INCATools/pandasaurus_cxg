"""
Build the slim AnnData test fixtures from pinned CELLxGENE dataset versions.

Only ``obs``, ``var`` and ``uns`` are read, over HTTP range requests; the expression matrix is
never downloaded. The fixtures keep what the tests use and drop the rest:

- ``obs``: every column with its name and dtype. Categorical and string columns are kept as
  they are (author annotations, ontology terms, metadata). Numeric columns are zeroed, as no
  test reads their values. ``observation_joinid`` (a unique ID per cell, which pandasaurus_cxg
  only ever excludes) is dropped. Cell IDs are replaced with short sequential IDs, stored as
  fixed-length strings: HDF5 keeps variable-length strings uncompressed, one per cell.
- ``var``: gene IDs only.
- ``uns``: kept as it is (``citation`` drives the stable cluster IRIs).
- ``X``: an empty sparse matrix of the original shape.

``modified_human_kidney.h5ad`` (``human_kidney`` plus ``uns["obs_meta"]``) is created at test
time by ``test/conftest.py``.

Usage (needs fsspec, aiohttp, certifi and h5py; takes a few minutes):

    python test/data/build_fixtures.py
"""

import os
import ssl
import sys

import aiohttp
import anndata as ad
import certifi
import fsspec
import h5py
import numpy as np
import pandas as pd
import scipy.sparse as sp
from anndata.experimental import read_elem

CXG = "https://datasets.cellxgene.cziscience.com"
FIXTURES = {
    # "Integrated Single-nucleus and Single-cell RNA-seq of the Adult Human Kidney" (KPMP),
    # dataset 0b75c598-0893-4216-afe8-5414cab7739d
    "human_kidney.h5ad": f"{CXG}/4cd166f1-ef51-4137-869d-0a3688bc2bc8.h5ad",
    # "Time-resolved Systems Immunology Reveals a Late Juncture Linked to Fatal COVID-19",
    # dataset 21d3e683-80a4-4d9b-bc89-ebb2df513dde
    "immune_example.h5ad": f"{CXG}/3c83c0d9-af52-4f4b-96cf-a4d20ebdfb63.h5ad",
}
HERE = os.path.dirname(os.path.abspath(__file__))


def _http_filesystem():
    # aiohttp does not use the macOS keychain, and the client must be created inside the loop
    ssl_ctx = ssl.create_default_context(cafile=certifi.where())

    async def get_client(**kwargs):
        return aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=ssl_ctx), **kwargs)

    return fsspec.filesystem("http", get_client=get_client)


def read_remote(url: str):
    """Read obs, var and uns of a remote h5ad. ``blockcache`` keeps h5py's scattered reads cheap."""
    with _http_filesystem().open(url, "rb", block_size=2**21, cache_type="blockcache") as remote:
        with h5py.File(remote, "r") as f:
            return read_elem(f["obs"]), read_elem(f["var"]), read_elem(f["uns"])


def slim(obs: pd.DataFrame, var: pd.DataFrame, uns: dict) -> ad.AnnData:
    obs = obs.drop(columns=["observation_joinid"], errors="ignore")
    for column in obs.columns:
        dtype = obs[column].dtype
        if pd.api.types.is_numeric_dtype(dtype) and not pd.api.types.is_bool_dtype(dtype):
            obs[column] = np.zeros(len(obs), dtype=dtype)
    obs.index = pd.Index([str(i) for i in range(len(obs))], name=obs.index.name)
    var = pd.DataFrame(index=var.index)
    return ad.AnnData(
        X=sp.csr_matrix((len(obs), len(var)), dtype=np.float32), obs=obs, var=var, uns=uns
    )


def write_compact(adata: ad.AnnData, path: str):
    """Write ``adata`` with the obs index as fixed-length strings, then check it reads back."""
    tmp = path + ".tmp"
    adata.write_h5ad(tmp, compression="gzip", compression_opts=9)
    with h5py.File(tmp, "r+") as f:
        group = f["obs"]
        key = group.attrs["_index"]
        attrs = dict(group[key].attrs)
        ids = np.array([s.encode() for s in group[key].asstr()[:]])
        del group[key]
        dataset = group.create_dataset(key, data=ids, compression="gzip", compression_opts=9)
        for k, v in attrs.items():
            dataset.attrs[k] = v
    # copy into a fresh file, as HDF5 does not reclaim the space of deleted datasets
    with h5py.File(tmp, "r") as src, h5py.File(path, "w") as dst:
        for k, v in src.attrs.items():
            dst.attrs[k] = v
        for name in src:
            src.copy(name, dst)
    os.remove(tmp)

    check = ad.read_h5ad(path)
    pd.testing.assert_frame_equal(check.obs, adata.obs)
    assert check.shape == adata.shape and check.uns.keys() == adata.uns.keys()


def main(names):
    for name in names or FIXTURES:
        adata = slim(*read_remote(FIXTURES[name]))
        path = os.path.join(HERE, name)
        write_compact(adata, path)
        print(
            f"{name}: {adata.n_obs} cells, {adata.obs.shape[1]} obs columns, "
            f"{os.path.getsize(path) / 2**20:.1f} MB"
        )


if __name__ == "__main__":
    main(sys.argv[1:])
