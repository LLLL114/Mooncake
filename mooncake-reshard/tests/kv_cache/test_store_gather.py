"""Ordinary Store object-header gather: discover and read through the C++ contract."""

import ctypes
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event

import pytest
from _store_test_utils import FORMATS, _manifest, _reference, memory_binding
from mooncake.reshard.kv_cache import (
    GATHER_HEADER_BYTES,
    GatherPageReader,
    KVCacheComponent,
    KVCacheTransferLimits,
    encode_gather_object_header,
    plan_kv_cache_store_upload,
)
from mooncake.reshard.kv_cache._store.runtime import StoreByteRange
from test_kv_cache_reshard import _placement as kv_placement


def _placement(*args, component=KVCacheComponent.KEY, **kwargs):
    p = kv_placement(*args, **kwargs)
    desc = replace(p.descriptor, components=(component,))
    return replace(
        p,
        placement_id=None,
        descriptor=desc,
        parts=tuple(replace(x, descriptor=desc) for x in p.parts),
    )


class FixedSnapshot(dict):
    def freeze(self):
        return True


class Store:
    def __init__(self, objects):
        self.objects = objects
        self.reads = 0

    def prepare_get_into_ranges_snapshot(self, keys):
        return FixedSnapshot({key: self.objects.get(key) for key in keys})

    def get_into_ranges_from_snapshot(
        self, snapshot, pointers, keys, dsts, srcs, sizes
    ):
        self.reads += 1
        result = []
        for ptr, names, targets, sources, lengths in zip(
            pointers, keys, dsts, srcs, sizes
        ):
            group = []
            for name, target, source, length in zip(names, targets, sources, lengths):
                obj = snapshot[name]
                counts = []
                for d, s, n in zip(target, source, length):
                    data = obj[s : s + n] if obj is not None else b""
                    ctypes.memmove(ptr + d, data, len(data))
                    counts.append(len(data))
                group.append(counts)
            result.append(group)
        return result


def page(placement, fmt):
    layout = plan_kv_cache_store_upload(placement, object_format=fmt).layout
    manifest = _manifest(layout)
    (component,) = layout.descriptor.components
    payload = b"".join(
        _reference(
            layout, shard.layer_ids, shard.head_start, shard.head_count, component
        )
        for shard in layout.shards
    )
    header = encode_gather_object_header(manifest)
    return manifest, header + payload


def test_gather_rejects_a_joint_kv_descriptor():
    placement = kv_placement("combined", ((0, 1),), 1)
    layout = plan_kv_cache_store_upload(placement, object_format=FORMATS[0]).layout
    with pytest.raises(ValueError, match="single KV component"):
        encode_gather_object_header(_manifest(layout))


@pytest.mark.parametrize("src_fmt", FORMATS)
@pytest.mark.parametrize("dst_fmt", FORMATS)
@pytest.mark.parametrize("reverse", [False, True])
def test_gather_restores_ordinary_object(src_fmt, dst_fmt, reverse):
    src = _placement("source", ((0,), (1, 2), (3,)), 1)
    dst = _placement("target", ((0, 1), (2, 3)), 2)
    if reverse:
        src, dst = dst, src
    manifest, obj = page(src, src_fmt)
    store = Store({"a": obj})
    for part in dst.parts:
        binding, buffers, expected = memory_binding(
            dst, part.participant_id, dst_fmt, 1, "op", fill=False
        )
        reader = GatherPageReader(
            store,
            dst,
            binding,
            manifest.model_domain,
            bytearray(GATHER_HEADER_BYTES + 32),
            limits=KVCacheTransferLimits(max_batch_operations=4),
        )
        hits = reader.discover(["a", "missing", "a"])
        assert [p.key for p in hits] == ["a"]
        assert reader.discover(["a"])[0].manifest is hits[0].manifest
        offsets = [{r.region_id: 0 for r in binding.regions}]
        assert reader.load(hits, offsets) == 1
        assert [bytes(b) for b in buffers] == expected


def test_gather_prefix_and_replaced_layout():
    target = _placement("test", ((0, 1), (2, 3)), 2)
    manifest, obj = page(target, FORMATS[0])
    _, replacement = page(target, FORMATS[1])
    store = Store({"a": obj, "b": obj})
    binding, original, expected = memory_binding(
        target, target.parts[0].participant_id, FORMATS[0], 1, "op"
    )
    buffers = [ctypes.create_string_buffer(2 * len(b)) for b in original]
    regions = tuple(
        replace(r, address=ctypes.addressof(b), nbytes=len(b))
        for r, b in zip(binding.regions, buffers)
    )
    binding = replace(binding, regions=regions)
    reader = GatherPageReader(
        store,
        target,
        binding,
        manifest.model_domain,
        bytearray(2 * GATHER_HEADER_BYTES),
    )
    hits = reader.discover(["a", "b"])
    offsets = [{r.region_id: i * (r.nbytes // 2) for r in regions} for i in range(2)]
    assert reader.load(hits, offsets, cancelled=lambda: True) == 0
    with pytest.raises(ValueError, match="overlap"):
        reader.load(hits, [offsets[0], offsets[0]])
    with pytest.raises(ValueError, match="offset"):
        reader.load(hits, [offsets[0], {r.region_id: r.nbytes for r in regions}])
    assert reader.load(hits, offsets) == 2
    assert [bytes(b) for b in buffers] == [data * 2 for data in expected]
    # Replacement after discovery is visible to a fresh payload snapshot.
    store.objects["b"] = replacement
    assert reader.load(hits, offsets) == 1
    # Truncate into this rank's K/V so short I/O is detectable.
    store.objects["b"] = obj[:GATHER_HEADER_BYTES]
    assert reader.load(hits, offsets) == 1
    store.objects["b"] = bytes([obj[0] ^ 1]) + obj[1:]
    with pytest.raises(ValueError, match="header|digest"):
        reader.discover(["b"])


def test_discovery_overlaps_payload_without_overwriting_its_tag():
    entered, release = Event(), Event()

    class BlockingStore(Store):
        def get_into_ranges_from_snapshot(self, snapshot, pointers, *args):
            result = super().get_into_ranges_from_snapshot(snapshot, pointers, *args)
            if len(pointers) > 1:
                entered.set()
                assert release.wait(5)
            return result

    target = _placement("test", ((0, 1), (2, 3)), 2)
    manifest, a = page(target, FORMATS[0])
    _, b = page(target, FORMATS[1])
    store = BlockingStore({"a": a, "b": b})
    binding, buffers, expected = memory_binding(
        target, target.parts[0].participant_id, FORMATS[0], 1, "read", fill=False
    )
    reader = GatherPageReader(
        store,
        target,
        binding,
        manifest.model_domain,
        bytearray(GATHER_HEADER_BYTES + 32),
    )
    hits = reader.discover(["a"])
    with ThreadPoolExecutor(2) as pool:
        load = pool.submit(
            reader.load, hits, [{r.region_id: 0 for r in binding.regions}]
        )
        try:
            assert entered.wait(5)
            assert pool.submit(reader.discover, ["b"]).result(timeout=3)[0].key == "b"
        finally:
            release.set()
        assert load.result() == 1
    assert [bytes(b) for b in buffers] == expected


def test_gather_batches_by_tag_slots_and_keeps_duplicate_keys():
    scratch = bytearray(GatherPageReader.scratch_bytes(2))

    class UniqueSnapshotStore(Store):
        def get_into_ranges_from_snapshot(
            self, snapshot, pointers, keys, dsts, srcs, sizes
        ):
            # The last destination is the registered scratch for both header and tag reads.
            for offsets, lengths in zip(dsts[-1], sizes[-1]):
                assert all(d + n <= len(scratch) for d, n in zip(offsets, lengths))
            return super().get_into_ranges_from_snapshot(
                snapshot, pointers, keys, dsts, srcs, sizes
            )

        def prepare_get_into_ranges_snapshot(self, keys):
            assert len(keys) == len(set(keys))
            return super().prepare_get_into_ranges_snapshot(keys)

    target = _placement("target", ((0, 1), (2, 3)), 2)
    manifest, obj = page(target, FORMATS[0])
    store = UniqueSnapshotStore({"a": obj, "b": obj})
    binding, originals, expected = memory_binding(
        target, target.parts[0].participant_id, FORMATS[0], 1, "read", fill=False
    )
    buffers = [ctypes.create_string_buffer(3 * len(b)) for b in originals]
    regions = tuple(
        replace(r, address=ctypes.addressof(b), nbytes=len(b))
        for r, b in zip(binding.regions, buffers)
    )
    reader = GatherPageReader(
        store,
        target,
        replace(binding, regions=regions),
        manifest.model_domain,
        scratch,
    )
    hits = reader.discover(["a", "a", "b"])
    offsets = [{r.region_id: i * (r.nbytes // 3) for r in regions} for i in range(3)]
    reads = store.reads
    assert reader.load(hits, offsets) == 3
    assert store.reads - reads == 2
    assert [bytes(b) for b in buffers] == [data * 3 for data in expected]
    reads = store.reads
    assert reader.load(hits, offsets, cancelled=lambda: store.reads > reads) == 0
    assert store.reads == reads + 1


@pytest.mark.parametrize("mode", ["frozen", "expired", "legacy"])
def test_split_page_cannot_mix_publications_with_the_same_manifest(mode):
    placement = _placement("writer", ((0, 1, 2, 3),), 1)
    manifest, wire = page(placement, FORMATS[0])
    header = wire[:GATHER_HEADER_BYTES]
    size = len(wire) - len(header)
    old, new = (header + bytes([v]) * size for v in (11, 22))

    class Snapshot(dict):
        frozen = False

        def freeze(self):
            self.frozen = True
            return True

    class RepublishingStore(Store):
        payload_calls = 0

        def prepare_get_into_ranges_snapshot(self, keys):
            data = super().prepare_get_into_ranges_snapshot(keys)
            return dict(data) if mode == "legacy" else Snapshot(data)

        def get_into_ranges_from_snapshot(
            self, snapshot, pointers, keys, dsts, srcs, sizes
        ):
            if any(row and row[0] >= len(header) for group in srcs for row in group):
                self.payload_calls += 1
                if not getattr(snapshot, "frozen", False):
                    snapshot.update(self.objects)
                elif mode == "expired" and self.payload_calls > 1:
                    snapshot["key"] = None
                result = super().get_into_ranges_from_snapshot(
                    snapshot, pointers, keys, dsts, srcs, sizes
                )
                self.objects["key"] = new
                return result
            return super().get_into_ranges_from_snapshot(
                snapshot, pointers, keys, dsts, srcs, sizes
            )

    store = RepublishingStore({"key": old})
    binding, buffers, _ = memory_binding(
        placement, placement.parts[0].participant_id, FORMATS[1], 1, "op", fill=False
    )
    reader = GatherPageReader(
        store,
        placement,
        binding,
        manifest.model_domain,
        bytearray(GatherPageReader.scratch_bytes(1)),
        limits=KVCacheTransferLimits(max_batch_operations=2),
    )
    (region,) = binding.regions
    result = reader.batch_get_into(["key"], [region.address], [region.nbytes])
    if mode == "frozen":
        assert store.payload_calls > 1 and result == [size]
        assert bytes(buffers[0]) == old[len(header) :]
    else:
        assert result == [-1]


def test_legacy_snapshot_keeps_whole_pages_and_stops_at_split_page():
    placement = _placement("src", ((0, 1, 2, 3),), 1)
    manifest, whole = page(placement, FORMATS[0])
    _, strided = page(placement, FORMATS[1])

    class LegacyStore(Store):
        def prepare_get_into_ranges_snapshot(self, keys):
            return dict(super().prepare_get_into_ranges_snapshot(keys))

    store = LegacyStore({"a": whole, "b": whole, "c": strided})
    binding, _, (expected,) = memory_binding(
        placement, placement.parts[0].participant_id, FORMATS[0], 1, "op"
    )
    size = len(expected)
    out = ctypes.create_string_buffer(3 * size)
    base = ctypes.addressof(out)
    binding = replace(
        binding, regions=(replace(binding.regions[0], address=base, nbytes=len(out)),)
    )
    reader = GatherPageReader(
        store,
        placement,
        binding,
        manifest.model_domain,
        bytearray(GatherPageReader.scratch_bytes(3)),
        limits=KVCacheTransferLimits(max_batch_operations=2),
    )
    assert reader.batch_get_into(
        ["a", "b", "c"], [base, base + size, base + 2 * size], [size] * 3
    ) == [size, size, -1]
    assert bytes(out) == expected * 2 + bytes(size)


def test_gather_payload_batch_limits_count_tags_separately():
    target = _placement("target", ((0, 1), (2, 3)), 2)
    manifest, _ = page(target, FORMATS[0])
    binding, _buffers, _ = memory_binding(
        target, target.parts[0].participant_id, FORMATS[0], 1, "read", fill=False
    )
    reader = GatherPageReader(
        Store({}),
        target,
        binding,
        manifest.model_domain,
        bytearray(GATHER_HEADER_BYTES + 32),
    )
    # Exercise the splitter using only descriptors, without allocating the KV.
    span = StoreByteRange(0, 0, 0, binding.regions[0].region_id, 0, 704 << 10)
    batches = list(reader._payload_batches([span] * 128))
    assert len(batches) == 1 and sum(n for _, _, n in batches[0]) == 88 << 20
    # A page with 100,000 fragments needs a tag in both backend calls.
    tiny = replace(span, nbytes=1)
    assert [len(b) for b in reader._payload_batches([tiny] * 100_000)] == [99_999, 1]
    limited = GatherPageReader(
        Store({}),
        target,
        binding,
        manifest.model_domain,
        bytearray(GATHER_HEADER_BYTES + 32),
        limits=KVCacheTransferLimits(max_batch_bytes=4096),
    )
    assert [
        b[0][1:] for b in limited._payload_batches([replace(span, nbytes=4096)])
    ] == [(0, 4064), (4064, 32)]


@pytest.mark.parametrize("kind, heads", [("key", 4), ("latent", 1)])
def test_prepared_gather_snapshot_size(kind, heads):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from mooncake.reshard.kv_cache import KVCacheComponent
    from mooncake.reshard.kv_cache._store.range_store import gather_range_store
    from test_cache_components import resource

    # Two TP ranks replicate one latent head, but the object contains one copy.
    placement = resource("target", 2, KVCacheComponent(kind), heads=heads)
    layout = plan_kv_cache_store_upload(placement, object_format=FORMATS[0]).layout
    raw = SimpleNamespace(
        prepare_rs_range_snapshot=Mock(),
        prepare_rs_range_template=Mock(),
        read_rs_ranges_from_template=Mock(),
    )
    # Like the Rust facade, Mock dynamically forwards arbitrary method names.
    facade = Mock(_native=raw)
    store = gather_range_store(facade, placement.descriptor, GATHER_HEADER_BYTES)
    snapshot = store.prepare_get_into_ranges_snapshot(["a", "b"])
    size = GATHER_HEADER_BYTES + sum(layout.part_sizes)
    facade.prepare_rs_range_snapshot.assert_called_once_with(
        [(key, key, -1, None, None, size) for key in ("a", "b")]
    )
    assert snapshot is facade.prepare_rs_range_snapshot.return_value
    raw.prepare_rs_range_snapshot.assert_not_called()
    facade._native = object()
    with pytest.raises(TypeError, match="snapshot"):
        gather_range_store(facade, placement.descriptor, GATHER_HEADER_BYTES)


def test_prepared_gather_range_translations_and_partial_completion():
    from types import SimpleNamespace
    from unittest.mock import Mock

    from mooncake.reshard.kv_cache._store.range_store import gather_range_store

    descriptor = _placement("target", ((0,),), 1).descriptor
    store = SimpleNamespace(
        prepare_rs_range_snapshot=Mock(),
        prepare_rs_range_template=Mock(side_effect=lambda *args: args),
        read_rs_ranges_from_template=Mock(return_value=([True, False, True], None)),
    )
    adapter = gather_range_store(store, descriptor, GATHER_HEADER_BYTES)
    args = (
        "snapshot",
        [1000, 2000],
        [["a", "b"], ["b"]],
        [[[12, 16], [32, 36]], [[8]]],
        [[[90, 100], [90, 100]], [[0]]],
        [[[4, 2], [4, 2]], [[1]]],
    )
    assert adapter.get_into_ranges_from_snapshot(*args) == [[[4, 2], [-1, -1]], [[1]]]
    assert store.prepare_rs_range_template.call_count == 2
    store.read_rs_ranges_from_template.assert_called_once_with(
        "snapshot",
        [((0, 4), (90, 100), (4, 2))] * 2 + [((0,), (0,), (1,))],
        [1000, 2000],
        [0, 0, 1],
        ["a", "b", "b"],
        [12, 32, 8],
    )
    store.read_rs_ranges_from_template.return_value = ([True], None)
    with pytest.raises(ValueError, match="result count"):
        adapter.get_into_ranges_from_snapshot(*args)
    direct = Store({})
    assert gather_range_store(direct, descriptor, GATHER_HEADER_BYTES) is direct


class PreparedMemoryStore:
    def __init__(self, objects):
        self.objects = objects
        self.compiles = 0
        self.reads = 0

    def prepare_rs_range_snapshot(self, entries):
        return FixedSnapshot(
            {alias: self.objects.get(key, b"") for key, alias, _, _, _, _ in entries}
        )

    def prepare_rs_range_template(self, destinations, sources, lengths):
        self.compiles += 1
        return tuple(zip(destinations, sources, lengths, strict=True))

    def read_rs_ranges_from_template(
        self, snapshot, templates, pointers, regions, aliases, translations
    ):
        self.reads += 1
        complete = []
        for template, region, key, translation in zip(
            templates, regions, aliases, translations, strict=True
        ):
            ok = True
            for dst, src, size in template:
                data = snapshot[key][src : src + size]
                ok &= len(data) == size
                ctypes.memmove(pointers[region] + translation + dst, data, len(data))
            complete.append(ok)
        return complete, None


@pytest.mark.parametrize("destination_format", FORMATS)
@pytest.mark.parametrize("small_limit", [False, True])
def test_fast_prepared_mixed_layouts_and_page_translations(
    destination_format, small_limit
):
    src = _placement("source", ((0,), (1, 2), (3,)), 1)
    dst = _placement("target", ((0, 1), (2, 3)), 2)
    m, a = page(src, FORMATS[0])
    _, b = page(src, FORMATS[-1])
    store = PreparedMemoryStore({"a": a, "b": b})
    binding, old, expected = memory_binding(
        dst, dst.parts[0].participant_id, destination_format, 1, "op", fill=False
    )
    buffers = [ctypes.create_string_buffer(2 * len(buf)) for buf in old]
    regions = tuple(
        replace(region, address=ctypes.addressof(buf), nbytes=len(buf))
        for region, buf in zip(binding.regions, buffers, strict=True)
    )
    reader = GatherPageReader(
        store,
        dst,
        replace(binding, regions=regions),
        m.model_domain,
        bytearray(2 * (GATHER_HEADER_BYTES + 32)),
        **(
            {"limits": KVCacheTransferLimits(max_batch_operations=4)}
            if small_limit
            else {}
        ),
    )
    hits = reader.discover(["a", "b"])
    offsets = [
        {r.region_id: r.nbytes // 2 for r in regions},
        {r.region_id: 0 for r in regions},
    ]
    assert reader.load(hits, offsets) == 2
    assert [bytes(x) for x in buffers] == [v * 2 for v in expected]
    compiled = store.compiles
    assert reader.load(hits, offsets[::-1]) == 2
    assert store.compiles == compiled
    reads = store.reads
    with pytest.raises(ValueError, match="overlap"):
        reader.load(hits, [offsets[0], offsets[0]])
    with pytest.raises(ValueError, match="offset"):
        reader.load(hits, [offsets[0], {r.region_id: r.nbytes for r in regions}])
    assert store.reads == reads
    store.objects["b"] = a
    assert reader.load(hits, offsets) == 1
    store.objects["a"] = a[:GATHER_HEADER_BYTES]
    assert reader.load(hits, offsets) == 0
    store.objects.update(a=a, b=b)
    reads = store.reads
    assert reader.load(hits, offsets, cancelled=lambda: store.reads > reads) == 0


def test_prepared_layer_first_allows_interleaved_page_envelopes():
    from mooncake.reshard.kv_cache import KVCacheStoreFormat

    src = _placement("source", ((0, 1),), 1)
    dst = _placement("target", ((0, 1),), 2)
    m, obj = page(src, KVCacheStoreFormat.LPHD)
    store = PreparedMemoryStore({"same": obj})
    binding, old, expected = memory_binding(
        dst, dst.parts[0].participant_id, KVCacheStoreFormat.LPHD, 1, "op", fill=False
    )
    bufs = [ctypes.create_string_buffer(len(b) * 2) for b in old]
    regions = tuple(
        replace(r, address=ctypes.addressof(b), nbytes=len(b))
        for r, b in zip(binding.regions, bufs, strict=True)
    )
    binding = replace(
        binding,
        regions=regions,
        ranges=tuple(
            replace(v, offset_bytes=v.offset_bytes * 2) for v in binding.ranges
        ),
    )
    reader = GatherPageReader(
        store, dst, binding, m.model_domain, bytearray(2 * (GATHER_HEADER_BYTES + 32))
    )
    pages = reader.discover(["same", "same"])
    assert (
        reader.load(
            pages,
            [
                {r.region_id: r.nbytes // 4 for r in regions},
                {r.region_id: 0 for r in regions},
            ],
        )
        == 2
    )
    for buf, raw in zip(bufs, expected, strict=True):
        n = len(raw) // 2
        assert bytes(buf) == raw[:n] * 2 + raw[n:] * 2


def test_snapshot_templates_translate_pointers_and_reuse_range_vectors():
    class Capture(Store):
        def get_into_ranges_from_snapshot(
            self, snapshot, pointers, keys, dsts, srcs, sizes
        ):
            if len(pointers) == 4:
                # Payload and tag are separate templates for each destination slot.
                assert pointers[2] != pointers[0]
                assert dsts[0][0] is dsts[2][0]
                assert srcs[0][0] is srcs[2][0]
                assert sizes[0][0] is sizes[2][0]
                self.used_templates = True
            return super().get_into_ranges_from_snapshot(
                snapshot, pointers, keys, dsts, srcs, sizes
            )

    src = _placement("src", ((0, 1),), 1)
    dst = _placement("dst", ((0, 1),), 2)
    manifest, obj = page(src, FORMATS[0])
    store = Capture({"a": obj, "b": obj})
    binding, _, expected = memory_binding(
        dst, dst.parts[0].participant_id, FORMATS[0], 1, "read", fill=False
    )
    buf = ctypes.create_string_buffer(2 * len(expected[0]))
    (region,) = binding.regions
    binding = replace(
        binding,
        regions=(replace(region, address=ctypes.addressof(buf), nbytes=len(buf)),),
    )
    reader = GatherPageReader(
        store,
        dst,
        binding,
        manifest.model_domain,
        bytearray(2 * (GATHER_HEADER_BYTES + 32)),
    )
    offsets = [{region.region_id: len(expected[0])}, {region.region_id: 0}]
    assert reader.read_into(["a", "b"], offsets) == 2
    assert store.used_templates and bytes(buf) == expected[0] * 2


def test_hot_plan_remains_bound_to_the_selected_target():
    from mooncake.reshard.kv_cache import StoreReadTarget

    key = _placement("k", ((0, 1),), 1)
    value = _placement("v", ((0, 1),), 1, component=KVCacheComponent.VALUE)
    fmt = FORMATS[0]
    manifest, blob = page(value, fmt)
    targets, outputs = [], []
    for placement in (key, value):
        binding, (output,), _ = memory_binding(
            placement, placement.parts[0].participant_id, fmt, 1, "op", fill=False
        )
        # A framework may accidentally pass the V domain for both targets.
        targets.append(StoreReadTarget(placement, binding, manifest.model_domain))
        outputs.append(output)
    reader = GatherPageReader(
        Store({"v": blob}),
        *targets[0],
        bytearray(GATHER_HEADER_BYTES + 32),
        additional_targets=targets[1:],
    )

    def read(index):
        return reader.batch_get_into(
            ["v"],
            [ctypes.addressof(outputs[index])],
            [len(outputs[index])],
            target_manifest=targets[index].placement,
        )

    with pytest.raises(ValueError, match="component|selected target"):
        read(0)
    assert read(1) == [len(outputs[1])]
    with pytest.raises(ValueError, match="component|selected target"):
        read(0)
    assert bytes(outputs[0]) == bytes(len(outputs[0]))


def test_direct_ranges_restore_mixed_source_layouts_to_nonmonotonic_slots():
    from mooncake.reshard.kv_cache import KVCacheStoreFormat

    fmt = KVCacheStoreFormat.LPHD
    m, a = page(_placement("a", ((0, 1), (2, 3)), 2), fmt)
    _, b = page(_placement("b", ((0, 1, 2, 3),), 2), fmt)
    dst = _placement("dst", ((0, 1, 2, 3),), 1)
    binding, _, (expected,) = memory_binding(
        dst, dst.parts[0].participant_id, fmt, 1, "op", fill=False
    )
    size = len(expected)
    out = ctypes.create_string_buffer(5 * size)
    region = replace(binding.regions[0], address=ctypes.addressof(out), nbytes=len(out))
    _, direct = page(dst, fmt)
    keys = ["first", "second", "third", "fourth", "direct"]
    objects = {
        key: wire[:GATHER_HEADER_BYTES]
        + bytes((v + i) % 256 for v in wire[GATHER_HEADER_BYTES:])
        for i, (key, wire) in enumerate(zip(keys, [a, b, b, a, direct], strict=True))
    }
    store = Store(objects)
    reader = GatherPageReader(
        store,
        dst,
        replace(binding, regions=(region,)),
        m.model_domain,
        bytearray(GatherPageReader.scratch_bytes(5)),
    )
    pages = reader.discover(keys)
    slots = [2, 0, 1, 4, 3]
    offsets = [{region.region_id: slot * size} for slot in slots]
    assert reader.load(pages, offsets) == len(keys)
    for i, slot in enumerate(slots):
        assert out.raw[slot * size : (slot + 1) * size] == bytes(
            (v + i) % 256 for v in expected
        )
    del store.objects["third"]
    assert reader.load(pages, offsets) == 2
