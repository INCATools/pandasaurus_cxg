"""Read the parts of a remote h5ad that pandasaurus_cxg uses, over HTTP range requests.

Only ``obs``, ``uns`` and the ``var`` index are fetched; the expression matrix (``X``,
``layers``, ``raw``, ``obsm``, ...) is never downloaded. The result is an in-memory
``AnnData`` with an empty sparse ``X`` of the file's shape, so the rest of the package works
unchanged.

The approach follows the ``h5ad-obs`` reader of the ``remote-h5ad-obs`` skill
(Cellular-Semantics/atlas-skills): check range support first, cache fetched blocks so h5py's
scattered reads stay cheap, and fail clearly on a file that is not an h5ad. The elements
themselves are read with anndata, so dtypes and ``uns`` come back exactly as anndata writes them.

Unlike h5ad-obs, the bytes are fetched synchronously, in the thread that reads, rather than
through fsspec's async HTTP filesystem. h5py holds a global lock for the whole of a read,
including its call back into the file object. With fsspec, that callback waits on fsspec's
event-loop and executor threads; if the garbage collector then runs on one of them and frees an
h5py object, that thread waits for h5py's lock, and the read deadlocks. A synchronous reader
never waits on another thread, so the cycle cannot form.
"""

import io
import time
import warnings
from collections import OrderedDict
from contextlib import contextmanager
from typing import Iterator, Optional

import anndata
import h5py
import numpy as np
import pandas as pd
import requests
import scipy.sparse as sp
from anndata.experimental import read_elem
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pandasaurus_cxg.utils.exceptions import RemoteH5adError
from pandasaurus_cxg.utils.logging_config import configure_logger

logger = configure_logger()

#: Block size for files of 100 MB and over. Measured on 11 CELLxGENE datasets (12 MB to 23 GB)
#: from two servers (issue #119), larger blocks are slower: obs and uns are scattered through
#: the file, so the number of requests stays near 1,200 from 2 to 32 MiB while the bytes fetched
#: grow with the block (2.5 GB at 2 MiB, 9 GB at 8 MiB, 41 GB at 32 MiB), and the total time
#: with them (28 s, 50 s, 190 s).
LARGE_FILE_BLOCK_SIZE = 2 * 1024 * 1024
#: Block size for smaller files, where 2 MB blocks overshoot (34% of a 30 MB file vs 4%).
SMALL_FILE_BLOCK_SIZE = 256 * 1024
SMALL_FILE_THRESHOLD = 100 * 1000 * 1000
#: Default limit on the bytes of fetched blocks kept per file (``max_cache_bytes``). Blocks are
#: reused for the whole read and dropped with it. Past the limit, the least recently used are
#: dropped and fetched again if needed: the read stays correct but gets slower, and
#: ``read_remote_h5ad`` logs a warning when blocks had to be fetched again.
MAX_CACHE_BYTES = 1024 * 1024 * 1024
#: (connect, read) seconds. The read timeout is the longest gap between bytes, not a cap on a
#: whole request.
REQUEST_TIMEOUT = (10, 60)
#: Retries per request for connection errors and 429/5xx answers, with exponential backoff.
MAX_RETRIES = 3


def is_url(path: str) -> bool:
    """Whether ``path`` is an http(s) URL rather than a local path."""
    return isinstance(path, str) and path.lower().startswith(("http://", "https://"))


def new_session() -> requests.Session:
    """An HTTP session that retries transient failures (connection errors, 429 and 5xx)."""
    retry = Retry(
        total=MAX_RETRIES,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("HEAD", "GET"),
        raise_on_status=False,
    )
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def _not_found_or_error(url: str, response: requests.Response) -> Optional[RemoteH5adError]:
    if response.status_code == 404:
        return RemoteH5adError(f"Could not reach {url}: not found (HTTP 404)")
    if response.status_code >= 400:
        return RemoteH5adError(f"Could not reach {url}: HTTP {response.status_code}")
    return None


def check_range_support(url: str, session: Optional[requests.Session] = None) -> Optional[int]:
    """Check with a HEAD request that ``url`` can be read with range requests.

    Returns:
        The file size in bytes, if the host reports it.

    Raises:
        RemoteH5adError: If the request fails or the host does not advertise
            ``accept-ranges: bytes``; reading only obs and uns is impossible without it.
    """
    own_session = session is None
    session = session or new_session()
    try:
        response = session.head(url, allow_redirects=True, timeout=REQUEST_TIMEOUT)
    except requests.RequestException as e:
        raise RemoteH5adError(f"Could not reach {url}: {e}") from e
    finally:
        if own_session:
            session.close()
    error = _not_found_or_error(url, response)
    if error:
        raise error
    accept = (response.headers.get("accept-ranges") or "").lower()
    if accept != "bytes":
        raise RemoteH5adError(
            f"The host of {url} does not advertise range support "
            f"(accept-ranges: {accept or 'absent'}). Reading obs and uns remotely needs "
            "HTTP range requests; download the file and load it from a local path instead."
        )
    size = response.headers.get("content-length")
    return int(size) if size else None


def default_block_size(file_bytes: Optional[int]) -> int:
    """The fetch block size for a file of ``file_bytes`` (unknown counts as large)."""
    if file_bytes is not None and file_bytes < SMALL_FILE_THRESHOLD:
        return SMALL_FILE_BLOCK_SIZE
    return LARGE_FILE_BLOCK_SIZE


class RangeReader(io.RawIOBase):
    """A read-only, seekable file over HTTP that fetches only the blocks that are read.

    Fetched blocks are cached, and a read that needs several missing blocks in a row fetches
    them in one request. A host that answers a range request with the whole file is refused
    rather than downloaded from.

    The cache holds at most ``max_cache_bytes`` (or ``max_blocks`` blocks). Past that, the
    least recently used blocks are dropped (``evicted_blocks``) and fetched again if read again
    (``refetched_bytes``).
    """

    def __init__(
        self,
        url: str,
        session: requests.Session,
        block_size: int = LARGE_FILE_BLOCK_SIZE,
        size: Optional[int] = None,
        max_blocks: Optional[int] = None,
        max_cache_bytes: Optional[int] = None,
    ):
        super().__init__()
        self.url = url
        self.session = session
        self.block_size = block_size
        self.max_cache_bytes = max_cache_bytes or MAX_CACHE_BYTES
        self.max_blocks = max_blocks or max(1, self.max_cache_bytes // block_size)
        self.requests = 0
        self.bytes_fetched = 0
        #: Seconds spent waiting on and receiving range requests, the rest being decoding.
        self.network_seconds = 0.0
        #: Blocks dropped because the cache was full, and bytes fetched again for such blocks.
        self.evicted_blocks = 0
        self.refetched_bytes = 0
        self._fetched: set = set()
        self._blocks: "OrderedDict[int, bytes]" = OrderedDict()
        self._pos = 0
        self.size = size if size is not None else self._probe_size()

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self._pos

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        if whence == io.SEEK_SET:
            self._pos = offset
        elif whence == io.SEEK_CUR:
            self._pos += offset
        elif whence == io.SEEK_END:
            self._pos = self.size + offset
        else:
            raise ValueError(f"Invalid whence: {whence}")
        if self._pos < 0:
            raise ValueError("Negative seek position")
        return self._pos

    def readinto(self, buffer) -> int:
        view = memoryview(buffer).cast("B")
        start, end = self._pos, min(self._pos + len(view), self.size)
        if start >= end:
            return 0
        first, last = start // self.block_size, (end - 1) // self.block_size
        self._fetch_missing(first, last)
        written = 0
        for index in range(first, last + 1):
            block = self._blocks[index]
            self._blocks.move_to_end(index)
            block_start = index * self.block_size
            lo = max(start, block_start) - block_start
            hi = min(end, block_start + len(block)) - block_start
            view[written : written + hi - lo] = block[lo:hi]
            written += hi - lo
        self._pos += written
        self._evict()
        return written

    def _fetch_missing(self, first: int, last: int) -> None:
        index = first
        while index <= last:
            if index in self._blocks:
                index += 1
                continue
            run_end = index
            while run_end + 1 <= last and run_end + 1 not in self._blocks:
                run_end += 1
            start = index * self.block_size
            stop = min((run_end + 1) * self.block_size, self.size)
            data = self._get_range(start, stop - 1)
            for i in range(index, run_end + 1):
                offset = (i - index) * self.block_size
                block = data[offset : offset + self.block_size]
                if i in self._fetched:
                    self.refetched_bytes += len(block)
                self._fetched.add(i)
                self._blocks[i] = block
            index = run_end + 1

    def _evict(self) -> None:
        while len(self._blocks) > self.max_blocks:
            self._blocks.popitem(last=False)
            self.evicted_blocks += 1

    @property
    def cache_limit_reached(self) -> bool:
        """Whether blocks were dropped because the cache was full."""
        return self.evicted_blocks > 0

    def _request(self, first_byte: int, last_byte: int) -> requests.Response:
        try:
            response = self.session.get(
                self.url,
                headers={"Range": f"bytes={first_byte}-{last_byte}"},
                stream=True,
                timeout=REQUEST_TIMEOUT,
            )
        except requests.RequestException as e:
            raise RemoteH5adError(f"Could not reach {self.url}: {e}") from e
        error = _not_found_or_error(self.url, response)
        if error is None and response.status_code != 206:
            # 200 means the host ignored the range and is sending the whole file
            error = RemoteH5adError(
                f"The host of {self.url} ignored a range request (HTTP {response.status_code}). "
                "Reading obs and uns remotely needs HTTP range requests; download the file "
                "and load it from a local path instead."
            )
        if error:
            response.close()
            raise error
        return response

    def _get_range(self, first_byte: int, last_byte: int) -> bytes:
        started = time.perf_counter()
        try:
            with self._request(first_byte, last_byte) as response:
                try:
                    data = response.content
                except requests.RequestException as e:
                    raise RemoteH5adError(f"Could not read {self.url}: {e}") from e
        finally:
            self.network_seconds += time.perf_counter() - started
        expected = last_byte - first_byte + 1
        if len(data) != expected:
            raise RemoteH5adError(
                f"Short read from {self.url}: asked for {expected} bytes, got {len(data)}."
            )
        self.requests += 1
        self.bytes_fetched += len(data)
        return data

    def _probe_size(self) -> int:
        """The file size, from the Content-Range of a one-byte range request."""
        with self._request(0, 0) as response:
            total = (response.headers.get("content-range") or "").rpartition("/")[2]
        if not total.isdigit():
            raise RemoteH5adError(f"The host of {self.url} did not report the file size.")
        return int(total)


@contextmanager
def open_remote(
    url: str,
    block_size: int = LARGE_FILE_BLOCK_SIZE,
    size: Optional[int] = None,
    session: Optional[requests.Session] = None,
    max_cache_bytes: Optional[int] = None,
) -> Iterator[RangeReader]:
    """Open ``url`` as a seekable file that fetches only the byte ranges read from it.

    Without ``session``, each call gets its own HTTP session, closed on exit, so nothing left
    over from one load (such as a connection broken by a failed read) can affect the next.
    """
    own_session = session is None
    session = session or new_session()
    try:
        yield RangeReader(
            url, session, block_size=block_size, size=size, max_cache_bytes=max_cache_bytes
        )
    finally:
        if own_session:
            session.close()


def _open_h5(fileobj, url: str) -> h5py.File:
    try:
        return h5py.File(fileobj, "r")
    except OSError as e:
        cause = _cause(e)
        if cause is not None:  # the transport failed; the file may well be an h5ad
            raise cause from e
        raise RemoteH5adError(
            f"Could not open {url} as HDF5, so it is not a readable h5ad ({e}). "
            "Check that the URL serves the file itself, not a page about it."
        ) from e


def _var_index(h5: h5py.File) -> pd.Index:
    """The var index alone: all that is needed for the shape, and much smaller than var."""
    var = h5.get("var")
    if not isinstance(var, h5py.Group):
        return pd.Index([])
    key = var.attrs.get("_index", "_index")
    if isinstance(key, bytes):
        key = key.decode()
    if key not in var:
        return pd.Index([])
    return pd.Index(read_elem(var[key]), name=None if key == "_index" else key)


def read_h5ad_metadata(h5: h5py.File, url: str = "the file") -> anndata.AnnData:
    """Build an AnnData from the obs, uns and var index of an open h5ad, with an empty X."""
    obs_node = h5.get("obs")
    if obs_node is None:
        raise RemoteH5adError(f"{url} has no /obs group: is it really an h5ad?")
    if isinstance(obs_node, h5py.Dataset):
        raise RemoteH5adError(
            f"{url} stores obs in the pre-0.7 anndata layout, which cannot be read remotely. "
            "Download the file and load it from a local path instead."
        )
    obs = read_elem(obs_node)
    uns = read_elem(h5["uns"]) if "uns" in h5 else {}
    var = pd.DataFrame(index=_var_index(h5))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", category=anndata.ImplicitModificationWarning)
        return anndata.AnnData(
            X=sp.csr_matrix((len(obs), len(var)), dtype=np.float32), obs=obs, var=var, uns=uns
        )


def _cause(error: BaseException) -> Optional[RemoteH5adError]:
    """The RemoteH5adError behind ``error``, if h5py wrapped one raised by the reader."""
    while error is not None:
        if isinstance(error, RemoteH5adError):
            return error
        error = error.__cause__ or error.__context__
    return None


def _log_read(url: str, n_obs: int, remote: RangeReader, seconds: float) -> None:
    """Log what a read fetched, and warn if the cache limit made it fetch blocks again."""
    logger.info(
        f"Read obs and uns of {url} ({n_obs} cells): fetched "
        f"{remote.bytes_fetched / 1e6:.1f} of {remote.size / 1e6:.1f} MB "
        f"in {remote.requests} requests ({remote.network_seconds:.1f} s network), {seconds:.1f} s"
        + (", cache limit reached" if remote.cache_limit_reached else "")
    )
    if remote.refetched_bytes:
        # only when dropped blocks had to be fetched again: dropping alone costs nothing
        logger.warning(
            f"Block cache limit ({remote.max_cache_bytes / 2**20:g} MiB) reached while reading "
            f"{url}: {remote.evicted_blocks} blocks dropped, "
            f"{remote.refetched_bytes / 1e6:.1f} MB fetched again. The result is correct but "
            "slower; raise max_cache_bytes to avoid it."
        )


def read_remote_h5ad(
    url: str,
    block_size: Optional[int] = None,
    preflight: bool = True,
    max_cache_bytes: Optional[int] = None,
) -> anndata.AnnData:
    """Read obs, uns and the var index of a remote h5ad, without its expression matrix.

    Safe to call many times in one process, and from worker processes. It also works from
    several threads, but h5py runs one read at a time, so threads give little speed-up: use
    processes to load datasets in parallel.

    Args:
        url: http(s) URL of the h5ad file. The host must support range requests.
        block_size: Bytes fetched per range request. Defaults to 2 MiB, or 256 KiB for files
            under 100 MB (when the size is known).
        preflight: Check range support with a HEAD request first. Pass False for hosts that
            refuse HEAD requests (such as presigned URLs); a host that ignores range requests
            is still refused, at the first range request.
        max_cache_bytes: Most bytes of fetched blocks kept during the read; defaults to 1 GiB.
            If a read needs more, blocks are dropped, and a warning is logged if any had to
            be fetched again. The returned obs and uns are not limited by it.

    Returns:
        An in-memory AnnData whose X is an empty sparse matrix of the file's shape.

    Raises:
        RemoteH5adError: If the file cannot be read remotely, or is not an h5ad.
    """
    started = time.time()
    with new_session() as session:
        file_bytes = check_range_support(url, session) if preflight else None
        if block_size is None:
            block_size = default_block_size(file_bytes)
        try:
            with open_remote(
                url, block_size, size=file_bytes, session=session, max_cache_bytes=max_cache_bytes
            ) as remote:
                with _open_h5(remote, url) as h5:
                    adata = read_h5ad_metadata(h5, url)
        except Exception as e:
            # h5py turns an error raised inside its read callback into its own error; report
            # the transport problem rather than "not an h5ad".
            cause = _cause(e)
            if cause is not None and cause is not e:
                raise cause from e
            raise
    _log_read(url, adata.n_obs, remote, time.time() - started)
    return adata
