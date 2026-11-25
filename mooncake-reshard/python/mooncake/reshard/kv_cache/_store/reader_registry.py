"""Select the Store page reader by object format at attach time."""

from collections.abc import Mapping, Sequence
from typing import Protocol

from ..placement import KVCachePlacementManifest
from .binding import KVCacheStoreRuntimeBinding
from .gather import GatherPageReader, StoreReadTarget
from .range_store import PreparedRangeStore, RangeStore


class StorePageReader(Protocol):
    def batch_get_into(
        self,
        keys: Sequence[str],
        buffer_ptrs: Sequence[int],
        buffer_sizes: Sequence[int],
        *,
        target_manifest: KVCachePlacementManifest | None = None,
    ) -> list[int]:
        """Return complete local byte counts, or negative values for the suffix."""
        ...

    def read_into(
        self,
        keys: Sequence[str],
        offsets: Sequence[Mapping[str, int]],
        *,
        target_manifest: KVCachePlacementManifest | None = None,
    ) -> int:
        """Synchronously restore physical keys and return their usable prefix."""
        ...


class ReaderFactory(Protocol):
    def __call__(
        self,
        store: RangeStore | PreparedRangeStore,
        target: KVCachePlacementManifest,
        binding: KVCacheStoreRuntimeBinding,
        model_domain: str,
        scratch: bytearray,
        *,
        additional_targets: Sequence[StoreReadTarget] = (),
    ) -> StorePageReader: ...


_READERS: dict[str, ReaderFactory] = {"gather": GatherPageReader}


def get_store_page_reader(name: str = "gather") -> ReaderFactory:
    try:
        return _READERS[name]
    except KeyError:
        raise ValueError(
            f"Unknown KV Store reader {name!r}; available: {', '.join(_READERS)}"
        ) from None
