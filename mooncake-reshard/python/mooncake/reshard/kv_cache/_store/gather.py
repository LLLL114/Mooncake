"""Gather reads resolve a source manifest, plan local KV ranges, then transfer them.

A Gather object contains the source manifest followed by rank payloads for a
single component or a native page_unified K/V pair. Discovery and payload I/O have separate locks and scratch areas.
"""

from __future__ import annotations

import ctypes
import hashlib
import struct
from collections import OrderedDict
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from itertools import accumulate, chain, groupby, pairwise
from threading import Lock
from typing import NamedTuple

from ...contracts import ParticipantId
from ..placement import KVCachePlacementManifest
from ..resolved import (
    DEFAULT_TRANSFER_LIMITS,
    KVCacheRegisteredRegion,
    KVCacheTransferLimits,
    _check_disjoint,
)
from ..types import KVCacheComponent, require_integer, require_nonempty_string
from ._utils import MAX_JSON_BYTES
from .binding import KVCacheStoreRuntimeBinding, validate_store_binding
from .manifest import KVCacheStoreFormat, KVCacheStoreManifest
from .planner import plan_kv_cache_store_load
from .range_store import (
    PreparedRangeStore,
    RangeStore,
    SnapshotRangeTemplates,
    _PreparedRanges,
    gather_range_store,
)
from .runtime import StoreByteRange, lower_store_ranges, split_store_range_batches
from .serde import _structural_body, _structural_manifest

GATHER_HEADER_BYTES = 4096
_HEADER = struct.Struct("!32sHI")
_STRUCTURAL_MARKER = 0xFFFE
_STRUCTURAL_DOMAIN = b"mooncake.gather.shards.v1\0"
_TAG_BYTES = hashlib.sha256().digest_size
# The Store-RS snapshot API accepts at most 100,000 destination spans, tags included.
_GATHER_LIMITS = replace(
    DEFAULT_TRANSFER_LIMITS,
    max_batch_operations=100_000,
    max_batch_bytes=DEFAULT_TRANSFER_LIMITS.max_bytes,
)


def _reserved_bytes(used: int) -> int:
    # Geometric tiers also let a size-exact backend without a size lookup
    # discover extended objects with a bounded number of probes.
    return max(GATHER_HEADER_BYTES, 1 << (used - 1).bit_length())


def _validate_gather_components(manifest: KVCacheStoreManifest) -> None:
    if (
        len(manifest.layout.descriptor.components) != 1
        and manifest.layout.object_format is not KVCacheStoreFormat.PAGE_UNIFIED
    ):
        raise ValueError(
            "Gather objects require a single KV component or native page_unified K/V"
        )


def _wire_header(manifest: KVCacheStoreManifest) -> bytes:
    _validate_gather_components(manifest)
    body = _structural_body(manifest)
    if len(body) > MAX_JSON_BYTES:
        raise ValueError("Gather manifest exceeds the Store JSON wire limit")
    tag = hashlib.sha256(
        _STRUCTURAL_DOMAIN + len(body).to_bytes(4, "big") + body
    ).digest()
    return _HEADER.pack(tag, _STRUCTURAL_MARKER, len(body)) + body


def encode_gather_object_header(manifest: KVCacheStoreManifest) -> bytes:
    """Encode the self-contained structural JSON header; payload starts at its padded length."""
    header = _wire_header(manifest)
    return header.ljust(_reserved_bytes(len(header)), b"\0")


def _body_length(header: bytes) -> int:
    _, marker, length = _HEADER.unpack_from(header)
    if marker != _STRUCTURAL_MARKER:
        raise ValueError("unsupported Gather object header")
    if not 0 < length <= MAX_JSON_BYTES:
        raise ValueError("invalid Gather manifest length")
    return length


@dataclass(frozen=True)
class GatherPage:
    key: str
    manifest: KVCacheStoreManifest


@dataclass(frozen=True)
class _RegionTemplate:
    region_id: str
    handle: object
    origin: int
    spans: tuple[tuple[int, int], ...]


@dataclass(frozen=True)
class _PagePlan:
    target: _Target
    prefix: bytes
    object_bytes: int
    ranges: list[StoreByteRange]
    nbytes: int
    templates: tuple[_RegionTemplate, ...]


def _compile_regions(
    store: _PreparedRanges | SnapshotRangeTemplates, ranges: list[StoreByteRange]
) -> tuple[_RegionTemplate, ...]:
    by_region: dict[str, list[StoreByteRange]] = {}
    for record in ranges:
        by_region.setdefault(record.region_id, []).append(record)
    compiled: list[_RegionTemplate] = []
    for name, records in by_region.items():
        # Merge adjacent destinations for validation only. Preserve holes
        # (in particular, gaps between layers of a layer_first allocation).
        intervals = sorted(
            (rec.region_offset, rec.region_offset + rec.nbytes) for rec in records
        )
        spans: list[tuple[int, int]] = []
        for lo, hi in intervals:
            if spans and lo < spans[-1][1]:
                raise ValueError("Gather page destinations physical ranges overlap")
            if spans and lo == spans[-1][1]:
                spans[-1] = (spans[-1][0], hi)
            else:
                spans.append((lo, hi))
        origin = spans[0][0]
        handle = store.template(
            tuple(rec.region_offset - origin for rec in records),
            tuple(rec.part_offset for rec in records),
            tuple(rec.nbytes for rec in records),
        )
        compiled.append(_RegionTemplate(name, handle, origin, tuple(spans)))
    return tuple(compiled)


class StoreReadTarget(NamedTuple):
    """Rank-local placement and registered destination for one Gather object layout."""

    placement: KVCachePlacementManifest
    binding: KVCacheStoreRuntimeBinding
    model_domain: str


@dataclass(frozen=True)
class _Target:
    placement: KVCachePlacementManifest
    binding: KVCacheStoreRuntimeBinding
    domain: str
    store: RangeStore | _PreparedRanges
    templates: _PreparedRanges | SnapshotRangeTemplates
    regions: dict[str, KVCacheRegisteredRegion]
    payload_bytes: int
    end_address: int

    def destination_offsets(
        self, buffer_ptrs: Sequence[int], buffer_sizes: Sequence[int]
    ) -> list[int]:
        """Validate each slot's capacity and translate its pointer from the region base."""
        if len(self.regions) != 1:
            raise ValueError(
                "batch_get_into requires a single registered target region"
            )
        region = self.binding.regions[0]
        extent = self.end_address - region.address
        offsets: list[int] = []
        for ptr, size in zip(buffer_ptrs, buffer_sizes, strict=True):
            delta = require_integer(ptr, "destination pointer") - region.address
            capacity = require_integer(size, "destination capacity")
            if (
                delta < 0
                or delta % self.placement.descriptor.itemsize
                or capacity < extent
                or delta + capacity > region.nbytes
            ):
                raise ValueError(
                    "destination does not cover the bound slot within the registered region"
                )
            offsets.append(delta)
        return offsets


class GatherPageReader:
    """Read a batch of single-component or native unified pages into a bound target.

    batch_get_into validates the caller's buffers. discover resolves source
    manifests; load plans byte ranges and transfers the verified prefix.

    With additional_targets, select the component's target_manifest on each
    call. All components use the same scratch, locks, header and plan caches.

    The caller owns the target allocations and the exclusive, Store-registered
    scratch bytearray (see scratch_bytes for the planned batch size).
    Keep them registered and live until all calls finish.
    Only the returned prefix of load() is usable after partial I/O. When one page
    exceeds a backend call budget, its snapshot must support freeze() returning
    True: all subsequent reads use that publication or fail on lease expiry.
    A backend without this capability can still serve pages that fit in one call.
    """

    @staticmethod
    def scratch_bytes(batch_pages: int) -> int:
        """Registered scratch for batched prefix discovery and payload checks."""
        pages = require_integer(batch_pages, "batch pages", minimum=1)
        return max(GATHER_HEADER_BYTES, pages * _HEADER.size) + pages * _TAG_BYTES

    def __init__(
        self,
        store: RangeStore | PreparedRangeStore,
        target: KVCachePlacementManifest,
        binding: KVCacheStoreRuntimeBinding,
        model_domain: str,
        scratch: bytearray,
        *,
        additional_targets: Sequence[StoreReadTarget] = (),
        limits: KVCacheTransferLimits = _GATHER_LIMITS,
    ) -> None:
        self._limits = limits
        # Hold a buffer export so its registered address cannot change on resize.
        self._scratch = memoryview(scratch)
        if (
            len(scratch) < GATHER_HEADER_BYTES + _TAG_BYTES
            or limits.max_batch_bytes < GATHER_HEADER_BYTES
        ):
            raise ValueError(
                "Gather requires scratch for one header and tag and a header-sized batch"
            )
        self._address = ctypes.addressof(ctypes.c_char.from_buffer(self._scratch))
        self._targets: dict[tuple[KVCacheComponent, ...], _Target] = {}
        for placement, destination, domain in (
            StoreReadTarget(target, binding, model_domain),
            *additional_targets,
        ):
            components = placement.descriptor.components
            if (
                len(components) != 1
                and components != (KVCacheComponent.KEY, KVCacheComponent.VALUE)
            ) or components in self._targets:
                raise ValueError("each Gather target requires a distinct component set")
            spans = validate_store_binding(
                placement,
                destination,
                destination.operation_id,
                0,
                placement.descriptor.page_size,
                limits,
            )
            if any(
                self._address < region.address + region.nbytes
                and region.address < self._address + len(scratch)
                for region in destination.regions
            ):
                raise ValueError("Gather scratch overlaps a target region")
            ranges_store = gather_range_store(
                store, placement.descriptor, GATHER_HEADER_BYTES
            )
            if isinstance(ranges_store, _PreparedRanges):
                templates = ranges_store
            else:
                templates = SnapshotRangeTemplates(ranges_store)
            self._targets[components] = _Target(
                placement,
                destination,
                domain,
                ranges_store,
                templates,
                {r.region_id: r for r in destination.regions},
                sum(end - start for start, end in spans),
                max(end for _, end in spans),
            )
        self._header_batch = min(
            (len(scratch) - GATHER_HEADER_BYTES) // _TAG_BYTES,
            len(scratch) // (_HEADER.size + _TAG_BYTES),
            limits.max_batch_bytes // _HEADER.size,
            limits.max_batch_operations,
        )
        # Disjoint scratch permits discovery to overlap another request's payload I/O.
        self._tag_start = max(GATHER_HEADER_BYTES, self._header_batch * _HEADER.size)
        self._tag_slots = min(
            (len(scratch) - self._tag_start) // _TAG_BYTES,
            limits.max_batch_operations // 2,
            limits.max_batch_bytes // (_TAG_BYTES + 1),
        )
        if not self._tag_slots:
            raise ValueError("Gather payload reads require at least two ranges")
        self._headers: OrderedDict[bytes, KVCacheStoreManifest] = OrderedDict()
        self._plans: OrderedDict[str, _PagePlan] = OrderedDict()
        self._layout_hints: dict[tuple[KVCacheComponent, ...], str] = {}
        self._discover_lock = Lock()
        self._load_lock = Lock()

    def batch_get_into(
        self,
        keys: Sequence[str],
        buffer_ptrs: Sequence[int],
        buffer_sizes: Sequence[int],
        *,
        target_manifest: KVCachePlacementManifest | None = None,
    ) -> list[int]:
        """Read physical keys into translated slots of a single bound region.

        A pointer is the slot origin corresponding to the region's base. Its
        capacity must cover the bound layout, including holes. A confirmed
        entry reports useful local bytes; the unconfirmed suffix reports -1.
        Multi-region bindings can supply an offset per region to read_into().
        """
        target = self._select_target(target_manifest)
        if len(keys) != len(buffer_ptrs) or len(keys) != len(buffer_sizes):
            raise ValueError("one destination pointer and capacity required per key")
        offsets = target.destination_offsets(buffer_ptrs, buffer_sizes)
        for key in keys:
            require_nonempty_string(key, "page key")
        n = self._read_cached_prefix(target, keys, offsets)
        if n != len(keys):
            region_id = target.binding.regions[0].region_id
            suffix_offsets = [{region_id: delta} for delta in offsets[n:]]
            n += self.read_into(
                keys[n:], suffix_offsets, target_manifest=target.placement
            )
        return [target.payload_bytes] * n + [-1] * (len(keys) - n)

    def _read_cached_prefix(
        self, target: _Target, keys: Sequence[str], offsets: list[int]
    ) -> int:
        """Read a likely layout and its full prefix together, then retry mismatches."""
        count = len(keys)
        # Both scratch locks are held during this combined proof and payload read.
        if not count or count * _HEADER.size > len(self._scratch):
            return 0
        with self._discover_lock, self._load_lock:
            components = target.placement.descriptor.components
            layout_id = self._layout_hints.get(components)
            plan = self._plans.get(layout_id) if layout_id is not None else None
            if plan is None or plan.target is not target or not plan.templates:
                return 0
            nr = len(plan.ranges) * count
            nb = plan.nbytes * count
            if (
                nr > self._limits.max_operations
                or nb > self._limits.max_bytes
                or nr + count > self._limits.max_batch_operations
                or nb + count * _HEADER.size > self._limits.max_batch_bytes
            ):
                return 0
            # A missing page can truncate discovery before repeated slots.
            # Only speculate when the entire batch is disjoint even if all hit.
            region = target.binding.regions[0]
            starts = sorted(offsets)
            extent = target.end_address - region.address
            if any(a + extent > b for a, b in pairwise(starts)):
                return 0
            # This fast path already proved that the single bound region's
            # destination envelopes are disjoint. Reuse one compiled plan.
            (vector,) = plan.templates
            store = target.templates
            prefix = store.template((0,), (0,), (_HEADER.size,))
            tag_offsets = range(0, count * _HEADER.size, _HEADER.size)
            # Payloads and proofs share key order but have independent destinations.
            aliases = [""] * (2 * count)
            aliases[::2] = aliases[1::2] = keys
            translations = [0] * (2 * count)
            translations[::2] = (
                [d + vector.origin for d in offsets] if vector.origin else offsets
            )
            translations[1::2] = tag_offsets
            snapshot = store.bind_routes(dict.fromkeys(keys, plan.object_bytes))
            complete = store.read_templates(
                snapshot,
                [vector.handle, prefix] * count,
                [region.address, self._address],
                [0, 1] * count,
                aliases,
                translations,
            )
            if (
                all(complete)
                and self._scratch[: count * _HEADER.size].tobytes()
                == plan.prefix * count
            ):
                return count
            expected = memoryview(plan.prefix)
            for i, start in enumerate(tag_offsets):
                if (
                    not complete[2 * i]
                    or not complete[2 * i + 1]
                    or self._scratch[start : start + _HEADER.size] != expected
                ):
                    return i
            return count

    def read_into(
        self,
        keys: Sequence[str],
        offsets: Sequence[Mapping[str, int]],
        *,
        target_manifest: KVCachePlacementManifest | None = None,
    ) -> int:
        """Read physical keys into bound slots and confirm a contiguous prefix."""
        if len(keys) != len(offsets):
            raise ValueError("one destination mapping required per page")
        pages = self.discover(keys, target_manifest=target_manifest)
        return self.load(pages, offsets[: len(pages)], target_manifest=target_manifest)

    def discover(
        self,
        keys: Sequence[str],
        *,
        target_manifest: KVCachePlacementManifest | None = None,
    ) -> tuple[GatherPage, ...]:
        """Resolve source manifests for physical keys by reading their header prefixes.

        On a cache miss, fetch and validate the manifest body. Stop at the first
        missing or incomplete header so callers can restore the available prefix.
        """
        target = self._select_target(target_manifest)
        pages: list[GatherPage] = []
        with self._discover_lock:
            for start in range(0, len(keys), self._header_batch):
                batch = list(keys[start : start + self._header_batch])
                for key in batch:
                    require_nonempty_string(key, "page key")
                guessed = GATHER_HEADER_BYTES
                if isinstance(target.store, _PreparedRanges) and self._headers:
                    last = next(reversed(self._headers))
                    guessed = _reserved_bytes(_HEADER.size + _HEADER.unpack(last)[2])
                    size = target.store.page_bytes + guessed - GATHER_HEADER_BYTES
                    snapshot = target.store.bind_routes(
                        dict.fromkeys(batch, size), None
                    )
                else:
                    snapshot = target.store.prepare_get_into_ranges_snapshot(
                        list(dict.fromkeys(batch))
                    )
                offsets = [[i * _HEADER.size] for i in range(len(batch))]
                results = target.store.get_into_ranges_from_snapshot(
                    snapshot,
                    [self._address],
                    [batch],
                    [offsets],
                    [[[0] for _ in batch]],
                    [[[_HEADER.size] for _ in batch]],
                )
                if len(results) != 1 or len(results[0]) != len(batch):
                    raise ValueError("unexpected Gather header result shape")
                # Body reads reuse the discovery buffer. Preserve every prefix
                # from this snapshot before resolving the first cache miss.
                prefixes = bytes(self._scratch[: len(batch) * _HEADER.size])
                for key, (offset,), received in zip(batch, offsets, results[0]):
                    prefix = (
                        prefixes[offset : offset + _HEADER.size]
                        if received == [_HEADER.size]
                        else None
                    )
                    page = self._read_page_manifest(
                        target, key, snapshot, prefix, guessed
                    )
                    if page is None:
                        return tuple(pages)
                    pages.append(page)
        return tuple(pages)

    def load(
        self,
        pages: Sequence[GatherPage],
        offsets: Sequence[Mapping[str, int]],
        *,
        cancelled: Callable[[], bool] | None = None,
        target_manifest: KVCachePlacementManifest | None = None,
    ) -> int:
        """Load discovered pages; offsets translate each binding region in bytes."""
        target = self._select_target(target_manifest)
        if len(pages) != len(offsets):
            raise ValueError("one destination mapping required per Gather page")
        if not pages or (cancelled is not None and cancelled()):
            return 0
        with self._load_lock:
            plans, range_count, payload_bytes = self._plan_batch(target, pages)
            if (
                len(pages) <= self._tag_slots
                and range_count + len(pages) <= self._limits.max_batch_operations
                and payload_bytes + len(pages) * _TAG_BYTES
                <= self._limits.max_batch_bytes
                and all(plan.templates for plan in plans)
            ):
                return self._read_templates(
                    target,
                    target.templates,
                    [p.key for p in pages],
                    plans,
                    offsets,
                    cancelled,
                )
            records = self._bind_destination_ranges(target, plans, offsets)
            success = [True] * len(pages)
            for window, split in self._payload_windows(records):
                if cancelled is not None and cancelled():
                    return 0
                first, last = window[0].page_index, window[-1].page_index
                snapshot = target.templates.bind_routes(
                    {
                        pages[i].key: plans[i].object_bytes
                        for i in range(first, last + 1)
                    }
                )
                if split:
                    # Refreshable snapshots can switch publications between calls,
                    # even when both objects have identical layout tags.
                    freeze = getattr(snapshot, "freeze", None)
                    if not callable(freeze) or freeze() is not True:
                        success[first] = False
                        break
                for batch in self._payload_batches(window):
                    if cancelled is not None and cancelled():
                        return 0
                    self._read_range_batch(
                        target, snapshot, batch, pages, plans, success
                    )
                    if split and not success[first]:
                        break
                if not all(success[first : last + 1]):
                    break
            if cancelled is not None and cancelled():
                return 0
            return next((i for i, ok in enumerate(success) if not ok), len(success))

    def _select_target(self, manifest: KVCachePlacementManifest | None) -> _Target:
        if manifest is None:
            if len(self._targets) != 1:
                raise ValueError(
                    "a target manifest is required for a multi-component reader"
                )
            return next(iter(self._targets.values()))
        components = manifest.descriptor.components
        bound = self._targets.get(components)
        if bound is None or manifest.digest != bound.placement.digest:
            raise ValueError("target manifest differs from the reader binding")
        return bound

    def _read_page_manifest(
        self,
        target: _Target,
        key: str,
        snapshot: object,
        prefix: bytes | None,
        guessed: int,
    ) -> GatherPage | None:
        if prefix is None:
            if not isinstance(target.store, _PreparedRanges):
                return None
            # A page with a different header capacity might still exist.
            # Bind its real size, and read its prefix and body on that snapshot.
            candidates = target.store.larger_snapshots(
                key, GATHER_HEADER_BYTES, _reserved_bytes(_HEADER.size + MAX_JSON_BYTES)
            )
            if guessed != GATHER_HEADER_BYTES:
                candidates = chain(
                    (target.store.prepare_get_into_ranges_snapshot([key]),), candidates
                )
            for candidate in candidates:
                if self._read_header_slice(target, candidate, key, 0, _HEADER.size):
                    snapshot = candidate
                    prefix = bytes(self._scratch[: _HEADER.size])
                    break
            else:
                return None
        size = _body_length(prefix)
        cached = self._headers.get(prefix)
        if cached is not None:
            if (
                cached.model_domain != target.domain
                or cached.layout.descriptor.components
                != target.placement.descriptor.components
            ):
                raise ValueError("Gather page does not match selected target")
            self._headers.move_to_end(prefix)
            return GatherPage(key, cached)

        body = bytearray()
        for offset in range(0, size, GATHER_HEADER_BYTES):
            length = min(GATHER_HEADER_BYTES, size - offset)
            if not self._read_header_slice(
                target, snapshot, key, _HEADER.size + offset, length
            ):
                return None
            body.extend(self._scratch[:length])
        manifest = self._parse_manifest(target, prefix, bytes(body))
        self._headers[prefix] = manifest
        if len(self._headers) > 64:
            self._headers.popitem(last=False)
        return GatherPage(key, manifest)

    def _read_header_slice(
        self,
        target: _Target,
        snapshot: object,
        key: str,
        offset: int,
        size: int,
    ) -> bool:
        result = target.store.get_into_ranges_from_snapshot(
            snapshot, [self._address], [[key]], [[[0]]], [[[offset]]], [[[size]]]
        )
        return result == [[[size]]]

    @staticmethod
    def _parse_manifest(
        target: _Target, prefix: bytes, body: bytes
    ) -> KVCacheStoreManifest:
        """Authenticate and decode a complete source manifest before caching it."""
        tag, _, size = _HEADER.unpack(prefix)
        if (
            len(body) != size
            or hashlib.sha256(
                _STRUCTURAL_DOMAIN + prefix[_TAG_BYTES + 2 :] + body
            ).digest()
            != tag
        ):
            raise ValueError("invalid Gather manifest digest")
        manifest = _structural_manifest(body)
        _validate_gather_components(manifest)
        if (
            manifest.layout.descriptor.components
            != target.placement.descriptor.components
        ):
            raise ValueError("Gather page component differs from the reader binding")
        if manifest.model_domain != target.domain:
            raise ValueError("Gather page belongs to a different model domain")
        if _structural_body(manifest) != body:
            raise ValueError("noncanonical Gather manifest")
        return manifest

    def _plan_batch(
        self, target: _Target, pages: Sequence[GatherPage]
    ) -> tuple[list[_PagePlan], int, int]:
        plans: list[_PagePlan] = []
        operations = nbytes = 0
        for page in pages:
            plan = self._plan_page(target, page.manifest)
            operations += len(plan.ranges)
            nbytes += plan.nbytes
            if (
                operations > self._limits.max_operations
                or nbytes > self._limits.max_bytes
            ):
                raise ValueError(
                    "Gather range count or byte count exceeds transfer limit"
                )
            plans.append(plan)
        # Mixed batches should discover their prefixes before reading payloads.
        components = target.placement.descriptor.components
        if all(plan is plans[0] for plan in plans):
            self._layout_hints[components] = pages[0].manifest.layout.layout_id
        else:
            self._layout_hints.pop(components, None)
        return plans, operations, nbytes

    def _plan_page(self, target: _Target, manifest: KVCacheStoreManifest) -> _PagePlan:
        """Map the rank's logical KV slice to object offsets and local region offsets."""
        if (
            manifest.model_domain != target.domain
            or manifest.layout.descriptor != target.placement.descriptor
        ):
            raise ValueError(
                "Gather page does not match target model domain or descriptor"
            )
        layout = manifest.layout
        cached = self._plans.get(layout.layout_id)
        if cached is not None:
            self._plans.move_to_end(layout.layout_id)
            return cached
        participant = target.placement.part(
            ParticipantId(target.binding.participant_id)
        )
        plan = plan_kv_cache_store_load(
            layout, target.placement, target_dp_rank=participant.rank.dp
        )
        fragments = tuple(
            r.fragment
            for r in plan.ranges
            if r.participant_id == participant.participant_id
        )
        ranges = lower_store_ranges(
            target.placement,
            target.binding,
            (fragments,),
            target.binding.operation_id,
            self._limits,
        )
        header = _wire_header(manifest)
        bases = tuple(
            accumulate(layout.part_sizes, initial=_reserved_bytes(len(header)))
        )
        absolute = [
            replace(r, part_offset=bases[r.part_index] + r.part_offset) for r in ranges
        ]
        nbytes = sum(r.nbytes for r in absolute)
        templates = ()
        if (
            len(absolute) + 1 <= self._limits.max_batch_operations
            and nbytes + _TAG_BYTES <= self._limits.max_batch_bytes
        ):
            templates = _compile_regions(target.templates, absolute)
        result = _PagePlan(
            target,
            header[: _HEADER.size],
            bases[-1],
            absolute,
            nbytes,
            templates,
        )
        self._plans[layout.layout_id] = result
        if len(self._plans) > 64:
            self._plans.popitem(last=False)
        return result

    def _read_templates(
        self,
        target: _Target,
        store: _PreparedRanges | SnapshotRangeTemplates,
        keys: Sequence[str],
        plans: Sequence[_PagePlan],
        offsets: Sequence[Mapping[str, int]],
        cancelled: Callable[[], bool] | None,
    ) -> int:
        """Bind cached templates to slots and verify tags on the payload snapshot."""
        pointers = [r.address for r in target.regions.values()] + [self._address]
        region_ids = {name: index for index, name in enumerate(target.regions)}
        templates: list[object] = []
        regions: list[int] = []
        aliases: list[str] = []
        translations: list[int] = []
        stops: list[int] = []
        spans: list[tuple[int, int]] = []
        proof_bytes = _TAG_BYTES
        proof_base = self._tag_start
        proof_template = store.template((0,), (0,), (proof_bytes,))
        for i, (key, plan, deltas) in enumerate(zip(keys, plans, offsets, strict=True)):
            if deltas.keys() != target.regions.keys():
                raise ValueError("Gather destination regions differ from binding")
            for t in plan.templates:
                delta = require_integer(deltas[t.region_id], "page byte translation")
                region = target.regions[t.region_id]
                if (
                    delta % target.placement.descriptor.itemsize
                    or delta + t.spans[-1][1] > region.nbytes
                ):
                    raise ValueError("invalid Gather destination offset")
                address = region.address + delta
                spans.extend((address + lo, address + hi) for lo, hi in t.spans)
                templates.append(t.handle)
                regions.append(region_ids[t.region_id])
                aliases.append(key)
                translations.append(delta + t.origin)
            templates.append(proof_template)
            regions.append(len(pointers) - 1)
            aliases.append(key)
            translations.append(proof_base + i * proof_bytes)
            stops.append(len(templates))
        _check_disjoint(spans, "Gather page destinations")
        if cancelled is not None and cancelled():
            return 0
        snapshot = store.bind_routes(
            {key: plan.object_bytes for key, plan in zip(keys, plans, strict=True)},
        )
        complete = store.read_templates(
            snapshot, templates, pointers, regions, aliases, translations
        )
        if cancelled is not None and cancelled():
            return 0
        start = 0
        for i, stop in enumerate(stops):
            tag_start = proof_base + i * proof_bytes
            if (
                not all(complete[start:stop])
                or bytes(self._scratch[tag_start : tag_start + proof_bytes])
                != plans[i].prefix[:proof_bytes]
            ):
                return i
            start = stop
        return len(keys)

    def _bind_destination_ranges(
        self,
        target: _Target,
        plans: Sequence[_PagePlan],
        offsets: Sequence[Mapping[str, int]],
    ) -> list[StoreByteRange]:
        """Validate every translated destination before issuing the first read."""
        records: list[StoreByteRange] = []
        spans: list[tuple[int, int]] = []
        for i, (plan, deltas) in enumerate(zip(plans, offsets, strict=True)):
            if deltas.keys() != target.regions.keys():
                raise ValueError("Gather destination regions differ from binding")
            for r in plan.ranges:
                delta = require_integer(deltas[r.region_id], "page byte translation")
                region = target.regions[r.region_id]
                dst = delta + r.region_offset
                if (
                    delta % target.placement.descriptor.itemsize
                    or dst + r.nbytes > region.nbytes
                ):
                    raise ValueError("invalid Gather destination offset")
                spans.append((region.address + dst, region.address + dst + r.nbytes))
                records.append(replace(r, page_index=i, region_offset=dst))
        _check_disjoint(spans, "Gather page destinations")
        return records

    def _payload_windows(
        self, records: list[StoreByteRange]
    ) -> Iterator[tuple[list[StoreByteRange], bool]]:
        """Keep each page in one call when possible; isolate pages needing a frozen snapshot."""
        window: list[StoreByteRange] = []
        ops = nbytes = pages = 0
        for _, group in groupby(records, key=lambda r: r.page_index):
            page = list(group)
            count = len(page) + 1
            size = sum(r.nbytes for r in page) + _TAG_BYTES
            if window and (
                pages == self._tag_slots
                or ops + count > self._limits.max_batch_operations
                or nbytes + size > self._limits.max_batch_bytes
            ):
                yield window, False
                window = []
                ops = nbytes = pages = 0
            if (
                count > self._limits.max_batch_operations
                or size > self._limits.max_batch_bytes
            ):
                yield page, True
            else:
                window.extend(page)
                ops += count
                nbytes += size
                pages += 1
        if window:
            yield window, False

    def _payload_batches(
        self, records: list[StoreByteRange]
    ) -> Iterator[list[tuple[StoreByteRange, int, int]]]:
        pages = records[-1].page_index - records[0].page_index + 1
        limits = replace(
            self._limits,
            max_batch_operations=self._limits.max_batch_operations - pages,
            max_batch_bytes=self._limits.max_batch_bytes - pages * _TAG_BYTES,
        )
        yield from split_store_range_batches(records, limits)

    def _read_range_batch(
        self,
        target: _Target,
        snapshot: object,
        batch: list[tuple[StoreByteRange, int, int]],
        pages: Sequence[GatherPage],
        plans: Sequence[_PagePlan],
        success: list[bool],
    ) -> None:
        # Group ranges by destination region, then by source page as required by
        # the C++ binding. Read the layout tag and payload from the same snapshot.
        regions: dict[str, dict[int, tuple[list[int], list[int], list[int]]]] = {}
        for r, offset, size in batch:
            dst, src, lengths = regions.setdefault(r.region_id, {}).setdefault(
                r.page_index, ([], [], [])
            )
            dst.append(r.region_offset + offset)
            src.append(r.part_offset + offset)
            lengths.append(size)
        indices = [list(by_page) for by_page in regions.values()]
        selected = list(dict.fromkeys(i for group in indices for i in group))
        keys = [[pages[i].key for i in group] for group in indices + [selected]]
        sizes = [[v[2] for v in by_page.values()] for by_page in regions.values()]
        sizes.append([[_TAG_BYTES] for _ in selected])
        results = target.store.get_into_ranges_from_snapshot(
            snapshot,
            [target.regions[name].address for name in regions] + [self._address],
            keys,
            [[v[0] for v in by_page.values()] for by_page in regions.values()]
            + [[[self._tag_start + j * _TAG_BYTES] for j in range(len(selected))]],
            [[v[1] for v in by_page.values()] for by_page in regions.values()]
            + [[[0] for _ in selected]],
            sizes,
        )
        indices.append(selected)
        if len(results) != len(indices):
            raise ValueError("unexpected Gather payload result shape")
        for group, expected, received in zip(indices, sizes, results):
            if len(group) != len(received):
                raise ValueError("unexpected Gather payload result count")
            for i, lengths, actual in zip(group, expected, received):
                success[i] &= actual == lengths
        for j, i in enumerate(selected):
            start = self._tag_start + j * _TAG_BYTES
            success[i] &= (
                bytes(self._scratch[start : start + _TAG_BYTES])
                == plans[i].prefix[:_TAG_BYTES]
            )
