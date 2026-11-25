"""The first sight of a fingerprint validates JSON; warm reads prove every key."""

from unittest.mock import patch

import pytest
from mooncake.reshard.kv_cache import (
    GATHER_HEADER_BYTES,
    GatherPageReader,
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
