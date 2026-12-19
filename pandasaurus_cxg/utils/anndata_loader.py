import warnings
from typing import Optional

import anndata

from pandasaurus_cxg.utils.remote_h5ad import is_url, read_remote_h5ad


class AnndataLoader:
    @staticmethod
    def load(path_or_url: str) -> Optional[anndata.AnnData]:
        """Load an anndata object from a local path or an http(s) URL.

        URLs are read with load_from_url (obs and uns only, no expression matrix), anything
        else with load_from_file.

        Args:
            path_or_url: A local path, or the http(s) URL of an h5ad file.

        Returns:
            The loaded anndata object. For a local path, None if loading fails.

        Raises:
            RemoteH5adError: If a URL cannot be read remotely.
        """
        if is_url(path_or_url):
            return AnndataLoader.load_from_url(path_or_url)
        return AnndataLoader.load_from_file(path_or_url)

    @staticmethod
    def load_from_url(
        url: str,
        block_size: Optional[int] = None,
        preflight: bool = True,
        max_cache_bytes: Optional[int] = None,
    ) -> anndata.AnnData:
        """Load the obs and uns of a remote h5ad over HTTP range requests.

        The expression matrix is never downloaded: X is an empty sparse matrix of the file's
        shape, and var holds the gene index only. That is all pandasaurus_cxg uses.

        Args:
            url: http(s) URL of the h5ad file. The host must support range requests
                (``accept-ranges: bytes``), as the CELLxGENE, GCS and S3 hosts do.
            block_size: Bytes fetched per range request. Defaults to 2 MiB, or 256 KiB for
                files under 100 MB.
            preflight: Check range support with a HEAD request before reading. Pass False for
                hosts that refuse HEAD requests (such as presigned URLs); a host that ignores
                range requests is still refused, at the first range request.
            max_cache_bytes: Most bytes of fetched blocks kept during the read; defaults to
                1 GiB. If a read needs more, blocks are dropped, and a warning is logged if any
                had to be fetched again. The returned obs and uns are not limited by it.

        Returns:
            The loaded anndata object.

        Raises:
            RemoteH5adError: If the file cannot be read remotely, or is not an h5ad.
        """
        return read_remote_h5ad(
            url, block_size=block_size, preflight=preflight, max_cache_bytes=max_cache_bytes
        )

    @staticmethod
    def load_from_file(file_path: str) -> Optional[anndata.AnnData]:
        """Load anndata object from a file.

        Args:
            file_path: The path to the file containing the anndata object.

        Returns:
            The loaded anndata object if successful, else None.

        Note:
            - The method uses warnings to temporarily ignore ImplicitModificationWarning.
            - If an error occurs, an error message is printed, and None is returned.
        """
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", category=anndata.ImplicitModificationWarning)
            try:
                anndata_obj = anndata.read_h5ad(file_path, backed="r")
                return anndata_obj
            except Exception as e:
                print(f"An error occurred while loading the file: {e}")
                return None
