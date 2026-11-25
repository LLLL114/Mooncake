"""The first sight of a fingerprint validates JSON; warm reads prove every key."""

from unittest.mock import patch

import pytest
from mooncake.reshard.kv_cache import (
    GATHER_HEADER_BYTES,
    GatherPageReader,
    KVCacheTransferLimits,
    encode_gather_object_header,
)
from mooncake.reshard.kv_cache._store import gather
from test_extended_gather_header import SizedPrepared, with_body_size
from test_store_gather import FORMATS, _placement, memory_binding, page


class ReadLog(SizedPrepared):
    def __init__(self, objects):
        super().__init__(objects)
        self.calls = []

    def read_rs_ranges_from_template(
        self, snapshot, templates, pointers, regions, aliases, translations
    ):
        self.calls.append(
            [
                (key, src, size)
                for key, t in zip(aliases, templates, strict=True)
                for _, src, size in t
            ]
        )
        return super().read_rs_ranges_from_template(
            snapshot, templates, pointers, regions, aliases, translations
        )


def test_scratch_size_accounts_for_prefixes_and_disjoint_payload_tags():
    assert GatherPageReader.scratch_bytes(1) == 4096 + 32
    assert GatherPageReader.scratch_bytes(128) == 128 * (38 + 32)
    with pytest.raises(ValueError):
        GatherPageReader.scratch_bytes(0)


def test_packed_discovery_respects_the_store_byte_limit():
    target = _placement("target", ((0,),), 1)
    manifest, obj = page(target, FORMATS[0])
    store = ReadLog({"p": obj})
    binding, buffers, _ = memory_binding(
        target, target.parts[0].participant_id, FORMATS[0], 1, "op", fill=False
    )
    reader = GatherPageReader(
        store,
        target,
        binding,
        manifest.model_domain,
        bytearray(GatherPageReader.scratch_bytes(128)),
        limits=KVCacheTransferLimits(max_batch_bytes=4096),
    )
    assert len(reader.discover(["p"] * 128)) == 128
    prefix_batches = [
        rows for rows in store.calls if all(src == 0 for _, src, _ in rows)
    ]
    assert [len(rows) for rows in prefix_batches] == [107, 21]
    assert all(sum(n for _, _, n in rows) <= 4096 for rows in store.calls)
    assert all(not any(bytes(buf)) for buf in buffers)


@pytest.mark.parametrize("extended", [False, True])
def test_cached_discovery_and_load_check_each_prefix_once(extended):
    src = _placement("source", ((0,), (1, 2)), 1)
    dst = _placement("target", ((0, 1, 2),), 2)
    m, small = page(src, FORMATS[0])
    if extended:
        m = with_body_size(m, 9000)
    obj = encode_gather_object_header(m) + small[GATHER_HEADER_BYTES:]
    store = ReadLog({"a": obj, "b": obj})
    binding, buffers, expected = memory_binding(
        dst, dst.parts[0].participant_id, FORMATS[1], 1, "op", fill=False
    )
    reader = GatherPageReader(
        store, dst, binding, m.model_domain, bytearray(2 * (GATHER_HEADER_BYTES + 32))
    )
    offsets = [{r.region_id: 0 for r in binding.regions}]
    with (
        patch.object(
            gather, "_structural_manifest", wraps=gather._structural_manifest
        ) as decode,
        patch.object(
            gather, "plan_kv_cache_store_load", wraps=gather.plan_kv_cache_store_load
        ) as plan,
    ):
        a, b = reader.discover(["a", "b"])
        assert a.manifest is b.manifest and a.manifest == m
        store.calls.clear()
        assert [p.key for p in reader.discover(["b", "a"])] == ["b", "a"]
        assert store.calls == [[("b", 0, 38), ("a", 0, 38)]]
        assert reader.load([a], offsets) == 1
        store.calls.clear()
        assert reader.load([b], offsets) == 1
        assert len(store.calls) == 1
        assert [(key, n) for key, src, n in store.calls[0] if src == 0] == [("b", 32)]
        assert (decode.call_count, plan.call_count) == (1, 1)
    assert [bytes(b) for b in buffers] == expected


def test_cached_layout_is_not_used_for_an_unknown_fingerprint():
    p = _placement("source", ((0, 1),), 1)
    m, first = page(p, FORMATS[0])
    _, second = page(p, FORMATS[1])
    store = ReadLog({"a": first})
    binding, buffers, expected = memory_binding(
        p, p.parts[0].participant_id, FORMATS[0], 1, "op", fill=False
    )
    rd = GatherPageReader(
        store, p, binding, m.model_domain, bytearray(GATHER_HEADER_BYTES + 32)
    )
    offsets = [{r.region_id: 0 for r in binding.regions}]
    with patch.object(
        gather, "_structural_manifest", wraps=gather._structural_manifest
    ) as decode:
        assert rd.load(rd.discover(["a"]), offsets) == 1
        store.objects["a"] = second
        assert rd.load(rd.discover(["a"]), offsets) == 1
        store.objects["a"] = first
        assert rd.load(rd.discover(["a"]), offsets) == 1
        assert decode.call_count == 2
    assert [bytes(b) for b in buffers] == expected


def test_new_keys_reuse_layout_and_validate_full_prefix_with_payload():
    target = _placement("target", ((0, 1),), 1)
    m, wire = page(target, FORMATS[0])
    _, replacement = page(target, FORMATS[1])
    store = ReadLog({"a": wire, "fresh": wire})
    binding, buffers, expected = memory_binding(
        target, target.parts[0].participant_id, FORMATS[0], 1, "read", fill=False
    )
    reader = GatherPageReader(
        store, target, binding, m.model_domain, bytearray(GATHER_HEADER_BYTES + 32)
    )
    (region,) = binding.regions

    def read(key):
        return reader.batch_get_into([key], [region.address], [region.nbytes])

    assert read("a") == [len(expected[0])]
    store.calls.clear()
    assert read("fresh") == [len(expected[0])]
    assert len(store.calls) == 1 and ("fresh", 0, 38) in store.calls[0]
    store.objects["fresh"] = replacement
    assert read("fresh") == [len(expected[0])] and bytes(buffers[0]) == expected[0]
    changed = bytearray(replacement)
    changed[32:34] = b"xx"
    store.objects["fresh"] = bytes(changed)
    with pytest.raises(ValueError, match="header"):
        read("fresh")


@pytest.mark.parametrize("cold_slots", [1, 3])
def test_warm_batch_replans_a_middle_page_and_rejects_short_payload_with_valid_prefix(
    cold_slots,
):
    import ctypes
    from dataclasses import replace

    from test_store_gather import Store

    src = _placement("writer", ((0, 1), (2, 3)), 2)
    dst = _placement("reader", ((0, 1, 2, 3),), 1)
    manifest, original = page(src, FORMATS[0])
    _, changed = page(dst, FORMATS[1])
    binding, _, (expected,) = memory_binding(
        dst, dst.parts[0].participant_id, FORMATS[0], 1, "op", fill=False
    )
    nbytes = len(expected)
    out = ctypes.create_string_buffer(3 * nbytes)
    base = ctypes.addressof(out)
    (region,) = binding.regions
    binding = replace(
        binding, regions=(replace(region, address=base, nbytes=len(out)),)
    )
    store = Store(dict.fromkeys(["a", "b", "c"], original))
    reader = GatherPageReader(
        store,
        dst,
        binding,
        manifest.model_domain,
        bytearray(GatherPageReader.scratch_bytes(cold_slots)),
    )
    pointers = [base + 2 * nbytes, base, base + nbytes]

    def get():
        return reader.batch_get_into(["a", "b", "c"], pointers, [nbytes] * 3)

    assert get() == [nbytes] * 3
    before = store.reads
    assert get() == [nbytes] * 3 and store.reads == before + 1
    store.objects["b"] = changed
    store.objects["c"] = original[:GATHER_HEADER_BYTES]
    ctypes.memset(base, 0, len(out))
    assert get() == [nbytes, nbytes, -1]
    assert out.raw[:nbytes] == out.raw[2 * nbytes :] == expected


def test_discovering_another_layout_does_not_displace_the_last_executed_plan():
    target = _placement("reader", ((0, 1),), 1)
    manifest, current = page(target, FORMATS[0])
    _, other = page(target, FORMATS[1])
    store = ReadLog({"current": current, "other": other, "next": current})
    binding, buffers, expected = memory_binding(
        target, target.parts[0].participant_id, FORMATS[0], 1, "op", fill=False
    )
    reader = GatherPageReader(
        store,
        target,
        binding,
        manifest.model_domain,
        bytearray(GATHER_HEADER_BYTES + 32),
    )
    (region,) = binding.regions

    def read(key):
        return reader.batch_get_into([key], [region.address], [region.nbytes])

    assert read("current") == [len(expected[0])]
    assert (
        reader.discover(["other"])[0].manifest.layout.layout_id
        != manifest.layout.layout_id
    )
    store.calls.clear()
    assert read("next") == [len(expected[0])] and bytes(buffers[0]) == expected[0]
    assert len(store.calls) == 1
    assert ("next", 0, 38) in store.calls[0]

    # The hint is speculative: the first actual read from the other layout
    # must retry safely, and subsequent pages can use its now-compiled plan.
    assert read("other") == [len(expected[0])] and bytes(buffers[0]) == expected[0]
    store.objects["other-copy"] = other
    store.calls.clear()
    assert read("other-copy") == [len(expected[0])]
    assert len(store.calls) == 1 and ("other-copy", 0, 38) in store.calls[0]


def test_mixed_layout_batch_discovers_before_reading_new_keys():
    import ctypes
    from dataclasses import replace

    src = _placement("writer", ((0, 1),), 1)
    dst = _placement("reader", ((0, 1),), 2)
    manifest, a = page(src, FORMATS[0])
    _, b = page(src, FORMATS[1])
    binding, _, (expected,) = memory_binding(
        dst, dst.parts[0].participant_id, FORMATS[0], 1, "op", fill=False
    )
    size = len(expected)
    out = ctypes.create_string_buffer(3 * size)
    base = ctypes.addressof(out)
    binding = replace(
        binding, regions=(replace(binding.regions[0], address=base, nbytes=len(out)),)
    )
    store = ReadLog({"a": a, "b": b, "next-a": a, "next-b": b})
    reader = GatherPageReader(
        store,
        dst,
        binding,
        manifest.model_domain,
        bytearray(GatherPageReader.scratch_bytes(3)),
    )
    ptrs = [base + i * size for i in (2, 0, 1)]

    def read(keys):
        assert reader.batch_get_into(keys, ptrs, [size] * 3) == [size] * 3
        assert out.raw == expected * 3

    read(["a", "b", "a"])
    store.calls.clear()
    keys = ["next-a", "next-b", "a"]
    read(keys)
    assert len(store.calls) == 2
    assert store.calls[0] == [(key, 0, 38) for key in keys]
    read(["b"] * 3)
    store.calls.clear()
    read(["next-b"] * 3)
    assert len(store.calls) == 1
