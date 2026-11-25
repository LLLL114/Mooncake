"""Self-contained Gather object schema, independent of the generic Store JSON API."""

import json
import struct
from dataclasses import replace

import pytest
from _store_test_utils import _manifest
from mooncake.reshard.kv_cache import (
    GatherPageReader,
    KVCacheStoreFormat,
    kv_cache_store_manifest_to_json,
    plan_kv_cache_store_upload,
)
from mooncake.reshard.kv_cache._store.serde import (
    _structural_body,
    _structural_manifest,
)
from test_kv_cache_reshard import _placement as joint_placement
from test_store_gather import FORMATS, Store, _placement, memory_binding


@pytest.mark.parametrize("fmt", tuple(KVCacheStoreFormat))
@pytest.mark.parametrize("irregular", [False, True])
def test_structural_table_round_trip(fmt, irregular):
    layers = ((0, 2), (1, 3)) if irregular else ((0, 1), (2, 3))
    placement = (
        joint_placement if fmt is KVCacheStoreFormat.PAGE_UNIFIED else _placement
    )
    src = placement("src", layers, 2)
    layout = plan_kv_cache_store_upload(
        src,
        object_format=fmt,
        head_group_size=1 if fmt is KVCacheStoreFormat.PAGE_UNIFIED else 0,
    ).layout
    m = replace(_manifest(layout), model_revision="révision")
    compact = _structural_body(m)
    raw = json.loads(compact)
    assert len(raw["layer_sets"]) == 2 and len(raw["shards"]) == 4
    assert [s[0] for s in raw["shards"]] == [0, 0, 1, 1]
    assert raw["layer_sets"] == (
        [[None, [0, 2]], [None, [1, 3]]] if irregular else [[0, 2], [2, 2]]
    )
    assert kv_cache_store_manifest_to_json(
        _structural_manifest(compact)
    ) == kv_cache_store_manifest_to_json(m)
    assert len(compact) < len(kv_cache_store_manifest_to_json(m).encode())


@pytest.mark.parametrize(
    "fault",
    ["slice", "negative", "ref", "row", "marker", "legacy", "extent", "joint_planes"],
)
def test_rejects_malformed_and_old_headers(fault):
    import hashlib

    placement = joint_placement if fault == "joint_planes" else _placement
    p = placement("src", ((0, 1),), 1)
    m = _manifest(plan_kv_cache_store_upload(p, object_format=FORMATS[0]).layout)
    table = json.loads(_structural_body(m))
    if fault == "slice":
        table["layer_sets"][0] = [1, 100_000_000]
    if fault == "negative":
        table["layer_sets"][0] = [-1, 1]
    if fault == "ref":
        table["shards"][0][0] = len(table["layer_sets"])
    if fault == "row":
        table["shards"][0].append(7)
    b = json.dumps(table, sort_keys=True, separators=(",", ":")).encode()
    if fault in ("legacy", "extent"):
        b = kv_cache_store_manifest_to_json(m).encode()
        wire = (
            struct.pack(
                "!32sH", hashlib.sha256(b).digest(), 0 if fault == "extent" else len(b)
            )
            + (struct.pack("!I", len(b)) if fault == "extent" else b"")
            + b
        )
    else:
        tag = hashlib.sha256(
            b"mooncake.gather.shards.v1\0" + struct.pack("!I", len(b)) + b
        ).digest()
        wire = (
            struct.pack("!32sHI", tag, 0xFFFD if fault == "marker" else 65534, len(b))
            + b
        )
    store = Store({"k": wire.ljust(4096, b"\0")})
    binding, buffers, _ = memory_binding(
        p, p.parts[0].participant_id, FORMATS[0], 1, "op", fill=False
    )
    reader = GatherPageReader(store, p, binding, m.model_domain, bytearray(4096 + 32))
    with pytest.raises(ValueError):
        reader.discover(["k"])
    assert all(not any(bytes(v)) for v in buffers)
