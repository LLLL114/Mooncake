"""Legacy and extended Gather pages use the same ordinary Store key space."""

import hashlib
import struct
from dataclasses import replace

import pytest
from mooncake.reshard.kv_cache import (
    GATHER_HEADER_BYTES,
    GatherPageReader,
    encode_gather_object_header,
)
from mooncake.reshard.kv_cache._store.serde import _structural_body
from test_store_gather import (
    FORMATS,
    PreparedMemoryStore,
    Store,
    _placement,
    memory_binding,
    page,
)


class StrictPrepared(PreparedMemoryStore):
    """Rust binds only replicas whose length exactly matches the supplied size."""

    def prepare_rs_range_snapshot(self, entries):
        return {
            alias: value if len(value := self.objects.get(key, b"")) == size else b""
            for key, alias, _, _, _, size in entries
        }


class SizedPrepared(StrictPrepared):
    def get_size(self, key):
        return len(self.objects.get(key, b""))


def with_body_size(manifest, size):
    # Change only the physical writer label: same model domain/geometry and K/V.
    shards = list(manifest.layout.shards)
    extra = size - len(_structural_body(manifest))
    assert extra >= 0
    shards[0] = replace(shards[0], key_suffix=shards[0].key_suffix + "x" * extra)
    extended = replace(manifest, layout=replace(manifest.layout, shards=tuple(shards)))
    assert len(_structural_body(extended)) == size
    return extended


@pytest.mark.parametrize(
    "body_bytes,capacity",
    [
        (4058, 4096),
        (4059, 8192),
        (8154, 8192),
        (8155, 16384),
        (8310, 16384),
        (65536, 131072),
    ],
)
def test_gather_header_wire_boundaries(body_bytes, capacity):
    m, _ = page(_placement("source", ((0, 1),), 1), FORMATS[0])
    m = with_body_size(m, body_bytes)
    actual = encode_gather_object_header(m)
    body = _structural_body(m)
    tag = hashlib.sha256(
        b"mooncake.gather.shards.v1\0" + struct.pack("!I", len(body)) + body
    ).digest()
    prefix = struct.pack("!32sHI", tag, 65534, len(body))
    assert actual == (prefix + body).ljust(capacity, b"\0")


@pytest.mark.parametrize("backend", [Store, StrictPrepared, SizedPrepared])
@pytest.mark.parametrize("scratch_blocks", [1, 4])
def test_discover_and_restore_mixed_header_sizes(backend, scratch_blocks):
    source = _placement("src", ((0,), (1, 2)), 1)
    target = _placement("dst", ((0, 1, 2),), 2)
    small, wire = page(source, FORMATS[0])
    large = with_body_size(small, 9000)
    store = backend({"s": wire, "l": encode_gather_object_header(large) + wire[4096:]})
    binding, bufs, expected = memory_binding(
        target, target.parts[0].participant_id, FORMATS[1], 1, "op", fill=False
    )
    reader = GatherPageReader(
        store,
        target,
        binding,
        small.model_domain,
        bytearray(scratch_blocks * (4096 + 32)),
    )
    hits = reader.discover(["s", "l", "s", "missing", "l"])
    assert [h.manifest for h in hits] == [small, large, small]
    offsets = [{r.region_id: 0 for r in binding.regions}]
    # Alternate object header sizes in the same model domain.
    for k in ("l", "l", "s", "l"):
        assert reader.load(reader.discover([k]), offsets) == 1
        assert [bytes(b) for b in bufs] == expected
    # Stale discovery must not validate a replacement at different offsets.
    store.objects["l"] = wire
    assert reader.load([hits[1]], offsets) == 0


@pytest.mark.parametrize("backend", [Store, SizedPrepared])
def test_packed_prefixes_survive_extended_body_reads(backend):
    target = _placement("src", ((0, 1),), 1)
    small, wire = page(target, FORMATS[0])
    large = with_body_size(small, 9000)
    other = with_body_size(small, 7000)
    payload = wire[GATHER_HEADER_BYTES:]
    objects = {
        "large": encode_gather_object_header(large) + payload,
        "small": wire,
        "other": encode_gather_object_header(other) + payload,
    }
    binding, buffers, _ = memory_binding(
        target, target.parts[0].participant_id, FORMATS[0], 1, "op", fill=False
    )
    reader = GatherPageReader(
        backend(objects),
        target,
        binding,
        small.model_domain,
        bytearray(GatherPageReader.scratch_bytes(4)),
    )
    keys = ["large", "small", "other", "large"]
    assert [p.manifest for p in reader.discover(keys)] == [large, small, other, large]
    assert [p.key for p in reader.discover([*keys, "missing", "small"])] == keys
    assert all(not any(bytes(buf)) for buf in buffers)


def test_extended_header_truncation_and_digest_are_checked():
    p = _placement("src", ((0, 1),), 1)
    small, _ = page(p, FORMATS[0])
    large = with_body_size(small, 9000)
    header = encode_gather_object_header(large)
    store = Store({"k": header[:5000]})
    binding, buffers, _ = memory_binding(
        p, p.parts[0].participant_id, FORMATS[0], 1, "op", fill=False
    )
    reader = GatherPageReader(
        store, p, binding, small.model_domain, bytearray(4096 + 32)
    )
    assert reader.discover(["k"]) == ()
    store.objects["k"] = header[:7000] + bytes([header[7000] ^ 1]) + header[7001:]
    with pytest.raises(ValueError, match="digest"):
        reader.discover(["k"])
    for invalid in (0, 16 * 1024 * 1024 + 1):
        store.objects["k"] = header[:34] + struct.pack("!I", invalid) + header[38:]
        with pytest.raises(ValueError, match="length"):
            reader.discover(["k"])
    assert all(not any(bytes(b)) for b in buffers)


def test_extended_read_uses_route_size_and_revalidates_payload_snapshot():
    class Routes(StrictPrepared):
        def __init__(self, objects):
            super().__init__(objects)
            self.bound = []
            self.snapshots = []

        def get_size(self, key):
            raise AssertionError("route lengths suffice")

        def batch_query_route_metadata_with_snapshot(self, keys):
            return [(None, len(self.objects.get(k, b""))) for k in keys], tuple(keys)

        def prepare_rs_range_snapshot_from_metadata(self, sources, metadata):
            assert all(k in metadata[0] for k, *_ in sources)
            self.bound.extend(k for k, *_ in sources)
            return self.prepare_rs_range_snapshot(sources)

        def read_rs_ranges_from_template(self, snapshot, *args):
            self.snapshots.append(snapshot)
            return super().read_rs_ranges_from_template(snapshot, *args)

    p = _placement("target", ((0, 1),), 1)
    small, wire = page(p, FORMATS[0])
    large = with_body_size(small, 9000)
    obj = encode_gather_object_header(large) + wire[GATHER_HEADER_BYTES:]
    store = Routes({"k": obj})
    binding, buffers, expected = memory_binding(
        p, p.parts[0].participant_id, FORMATS[0], 1, "op", fill=False
    )
    reader = GatherPageReader(
        store, p, binding, small.model_domain, bytearray(GATHER_HEADER_BYTES + 32)
    )
    offsets = [{r.region_id: 0 for r in binding.regions}]
    pages = reader.discover(["k"])
    assert store.bound == ["k"]
    store.snapshots.clear()
    assert reader.load(pages, offsets) == 1
    assert len(store.snapshots) == 1
    assert [bytes(b) for b in buffers] == expected
    store.objects["k"] = bytes([obj[0] ^ 1]) + obj[1:]
    assert reader.load(pages, offsets) == 0
