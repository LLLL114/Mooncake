"""Store interfaces used to execute ordinary Gather object reads."""

from collections.abc import Iterator, Sequence
from functools import lru_cache
from inspect import getattr_static
from typing import Protocol, cast

from ..types import KVCacheDescriptor


class RangeStore(Protocol):
    def prepare_get_into_ranges_snapshot(self, keys: list[str], /) -> object: ...

    def get_into_ranges_from_snapshot(
        self,
        snapshot: object,
        pointers: list[int],
        keys: list[list[str]],
        destinations: list[list[list[int]]],
        sources: list[list[list[int]]],
        sizes: list[list[list[int]]],
        /,
    ) -> list[list[list[int]]]: ...


class PreparedRangeStore(Protocol):
    def prepare_rs_range_snapshot(
        self, sources: list[tuple[str, str, int, None, None, int]], /
    ) -> object: ...

    def prepare_rs_range_template(
        self,
        destinations: tuple[int, ...],
        sources: tuple[int, ...],
        lengths: tuple[int, ...],
        /,
    ) -> object: ...

    def read_rs_ranges_from_template(
        self,
        snapshot: object,
        templates: list[object],
        pointers: list[int],
        regions: list[int],
        aliases: list[str],
        translations: list[int],
        /,
    ) -> tuple[Sequence[bool], object]: ...


class _SizedStore(Protocol):
    def get_size(self, key: str, /) -> int: ...


class _RouteStore(Protocol):
    def batch_query_route_metadata_with_snapshot(
        self, keys: list[str], /
    ) -> tuple[Sequence[tuple[str | None, int]], object]: ...

    def prepare_rs_range_snapshot_from_metadata(
        self,
        sources: list[tuple[str, str, int, None, None, int]],
        metadata: list[object],
        /,
    ) -> object: ...


def gather_range_store(
    store: RangeStore | PreparedRangeStore,
    descriptor: KVCacheDescriptor,
    header_bytes: int,
) -> RangeStore:
    # The Rust Python facade forwards arbitrary method names via __getattr__.
    # Probe its native binding, but dispatch all I/O through the facade.
    native = getattr_static(store, "_native", store)
    common = ("prepare_get_into_ranges_snapshot", "get_into_ranges_from_snapshot")
    if all(callable(getattr_static(store, name, None)) for name in common) or all(
        callable(getattr(native, name, None)) for name in common
    ):
        return cast(RangeStore, store)
    prepared = (
        "prepare_rs_range_snapshot",
        "prepare_rs_range_template",
        "read_rs_ranges_from_template",
    )
    if not all(callable(getattr(native, name, None)) for name in prepared):
        raise TypeError(
            "GatherPageReader requires ordinary snapshot reads or the prepared range API"
        )
    # Source topology changes ownership, while each object covers exactly one
    # complete page in this resource domain, with one canonical copy per unit.
    unit_bytes = descriptor.itemsize * sum(
        descriptor.head_dim(c) for c in descriptor.components
    )
    payload_bytes = (
        descriptor.page_size
        * len(descriptor.global_layer_ids)
        * descriptor.total_kv_heads
        * unit_bytes
    )
    return _PreparedRanges(
        cast(PreparedRangeStore, store), header_bytes + payload_bytes
    )


class SnapshotRangeTemplates:
    """Translate a cached page template by moving its registered base pointer."""

    def __init__(self, store: RangeStore) -> None:
        self.store = store

    @staticmethod
    def template(
        destinations: tuple[int, ...], sources: tuple[int, ...], sizes: tuple[int, ...]
    ) -> object:
        return [list(destinations)], [list(sources)], [list(sizes)]

    def bind_routes(self, sizes: dict[str, int]) -> object:
        return self.store.prepare_get_into_ranges_snapshot(list(sizes))

    def read_templates(
        self,
        snapshot: object,
        templates: list[object],
        pointers: list[int],
        regions: list[int],
        aliases: list[str],
        translations: list[int],
    ) -> Sequence[bool]:
        vectors = cast(
            list[tuple[list[list[int]], list[list[int]], list[list[int]]]], templates
        )
        sizes = [lengths for _, _, lengths in vectors]
        result = self.store.get_into_ranges_from_snapshot(
            snapshot,
            [
                pointers[i] + delta
                for i, delta in zip(regions, translations, strict=True)
            ],
            [[key] for key in aliases],
            [dst for dst, _, _ in vectors],
            [src for _, src, _ in vectors],
            sizes,
        )
        if result == sizes:
            return [True] * len(sizes)
        if len(result) != len(sizes) or any(len(group) != 1 for group in result):
            raise ValueError("Store range result count differs")
        return [
            actual == expected for actual, expected in zip(result, sizes, strict=True)
        ]


class _PreparedRanges:
    def __init__(self, store: PreparedRangeStore, page_bytes: int) -> None:
        self.store = store
        self.page_bytes = page_bytes
        self.template = lru_cache(maxsize=256)(store.prepare_rs_range_template)

    def _route_backend(self) -> _RouteStore | None:
        native = getattr_static(self.store, "_native", self.store)
        if not callable(
            getattr(native, "batch_query_route_metadata_with_snapshot", None)
        ):
            return None
        if not callable(
            getattr(native, "prepare_rs_range_snapshot_from_metadata", None)
        ):
            return None
        return cast(_RouteStore, self.store)

    def bind_routes(
        self, sizes: dict[str, int], capture: object | None = None
    ) -> object:
        sources: list[tuple[str, str, int, None, None, int]] = [
            (k, k, -1, None, None, n) for k, n in sizes.items()
        ]
        if capture is None:
            return self.store.prepare_rs_range_snapshot(sources)
        return cast(_RouteStore, self.store).prepare_rs_range_snapshot_from_metadata(
            sources, [capture]
        )

    def larger_snapshots(
        self, key: str, block: int, max_header: int
    ) -> Iterator[object]:
        """Look up the actual length after a short-header snapshot missed."""
        native = getattr_static(self.store, "_native", self.store)
        base = self.page_bytes - block
        # Prefer the route length: some clients implement get_size by fetching
        # the value, which is unnecessary even for an oversized manifest.
        routes = self._route_backend()
        if routes is not None:
            rows, capture = routes.batch_query_route_metadata_with_snapshot([key])
            if len(rows) != 1:
                raise ValueError("unexpected Gather route count")
            size = rows[0][1]
            if self.page_bytes < size <= base + max_header:
                yield self.bind_routes({key: size}, capture)
            return
        get_size = getattr(native, "get_size", None)
        if callable(get_size):
            size = cast(_SizedStore, self.store).get_size(key)
            if isinstance(size, int) and self.page_bytes < size <= base + max_header:
                yield self.bind_routes({key: size}, None)
            return
        # Minimal prepared-range implementations have no size query.
        # Only the legacy-size miss takes this path.
        capacity = block * 2
        while capacity <= max_header:
            yield self.bind_routes({key: base + capacity}, None)
            capacity *= 2

    def prepare_get_into_ranges_snapshot(self, keys: list[str], /) -> object:
        return self.store.prepare_rs_range_snapshot(
            [(key, key, -1, None, None, self.page_bytes) for key in keys]
        )

    def read_templates(
        self,
        snapshot: object,
        templates: list[object],
        pointers: list[int],
        regions: list[int],
        aliases: list[str],
        translations: list[int],
    ) -> Sequence[bool]:
        complete, _ = self.store.read_rs_ranges_from_template(
            snapshot, templates, pointers, regions, aliases, translations
        )
        if len(complete) != len(templates):
            raise ValueError("Store range result count differs")
        return complete

    def get_into_ranges_from_snapshot(
        self,
        snapshot: object,
        pointers: list[int],
        keys: list[list[str]],
        destinations: list[list[list[int]]],
        sources: list[list[list[int]]],
        sizes: list[list[list[int]]],
        /,
    ) -> list[list[list[int]]]:
        templates: list[object] = []
        regions: list[int] = []
        aliases: list[str] = []
        translations: list[int] = []
        for region, (names, dsts, srcs, groups) in enumerate(
            zip(keys, destinations, sources, sizes, strict=True)
        ):
            for key, dst, src, lengths in zip(names, dsts, srcs, groups, strict=True):
                origin = min(dst)
                templates.append(
                    self.template(
                        tuple(d - origin for d in dst), tuple(src), tuple(lengths)
                    )
                )
                regions.append(region)
                aliases.append(key)
                translations.append(origin)
        complete = self.read_templates(
            snapshot, templates, pointers, regions, aliases, translations
        )
        flags = iter(complete)
        return [
            [lengths if next(flags) else [-1] * len(lengths) for lengths in group]
            for group in sizes
        ]
