"""A page may have K and V from independent, compatible writers."""

from dataclasses import replace

import pytest
from mooncake.reshard.kv_cache import (
    GATHER_HEADER_BYTES,
    KVCacheComponent,
    KVCacheStoreFormat,
    encode_gather_object_header,
    get_store_page_reader,
    plan_kv_cache_store_upload,
)
from test_store_gather import Store, _manifest, _placement, _reference, memory_binding


@pytest.mark.parametrize("component", [KVCacheComponent.KEY, KVCacheComponent.VALUE])
def test_component_key_and_bytes_across_topologies(component):
    # K is produced by TP1/PP3, V by TP2/PP1; both target TP2/PP2.
    src = (
        _placement("source", ((0,), (1, 2), (3,)), 1, component=component)
        if component is KVCacheComponent.KEY
        else _placement("source", ((0, 1, 2, 3),), 2, component=component)
    )
    dst = _placement("target", ((0, 1), (2, 3)), 2, component=component)
    layout = plan_kv_cache_store_upload(
        src, object_format=KVCacheStoreFormat.LPHD
    ).layout
    manifest = _manifest(layout)
    target_domain = _manifest(
        plan_kv_cache_store_upload(dst, object_format=KVCacheStoreFormat.LPHD).layout
    ).model_domain
    assert manifest.model_domain == target_domain
    payload = b"".join(
        _reference(
            layout, shard.layer_ids, shard.head_start, shard.head_count, component
        )
        for shard in layout.shards
    )
    assert len(payload) == sum(layout.part_sizes)
    store = Store({})
    for part in dst.parts:
        binding, buffers, expected = memory_binding(
            dst, part.participant_id, KVCacheStoreFormat.PLHD, 1, "read", fill=False
        )
        reader = get_store_page_reader()(
            store,
            dst,
            binding,
            target_domain,
            bytearray(2 * (GATHER_HEADER_BYTES + 32)),
        )
        key = f"store-key/{component.value}/page"
        store.objects[key] = encode_gather_object_header(manifest) + payload
        offsets = {region.region_id: 0 for region in binding.regions}
        assert reader.read_into([key, "absent"], [offsets, offsets]) == 1
        assert [bytes(b) for b in buffers] == expected
        (region,) = binding.regions
        codes = reader.batch_get_into(
            [key, "absent"],
            [region.address] * 2,
            [region.nbytes] * 2,
            target_manifest=dst,
        )
        assert codes == [len(expected[0]), -1]
        with pytest.raises(ValueError, match="cover the bound slot"):
            reader.batch_get_into([key], [region.address], [region.nbytes - 1])
        with pytest.raises(ValueError, match="target manifest"):
            reader.batch_get_into(
                [key], [region.address], [region.nbytes], target_manifest=src
            )
        store.objects[key] = store.objects[key][:GATHER_HEADER_BYTES]
        assert reader.read_into([key], [offsets]) == 0
        assert reader.batch_get_into([key], [region.address], [region.nbytes]) == [-1]


def test_reader_selection():
    assert get_store_page_reader("gather") is get_store_page_reader()
    with pytest.raises(ValueError, match="multipart"):
        get_store_page_reader("multipart")


def test_batch_get_into_checks_strided_capacity_and_reports_only_useful_bytes():
    import ctypes

    from test_store_gather import page

    target = _placement("target", ((0,),), 1, component=KVCacheComponent.VALUE)
    fmt = KVCacheStoreFormat.LPHD
    manifest, obj = page(target, fmt)
    binding, _, expected = memory_binding(
        target, target.parts[0].participant_id, fmt, 1, "read", fill=False
    )
    (span,) = binding.ranges
    row = span.token_stride_bytes
    (payload,) = expected
    size = 2 * len(payload)
    memory = ctypes.create_string_buffer(b"\xa5" * size, size)
    address = ctypes.addressof(memory)
    region = replace(binding.regions[0], address=address, nbytes=size)
    binding = replace(
        binding,
        regions=(region,),
        ranges=(
            replace(
                span,
                offset_bytes=row,
                token_stride_bytes=2 * row,
            ),
        ),
    )
    reader = get_store_page_reader()(
        Store({"p": obj}),
        target,
        binding,
        manifest.model_domain,
        bytearray(GATHER_HEADER_BYTES + 32),
    )
    with pytest.raises(ValueError, match="cover the bound slot"):
        reader.batch_get_into(["p"], [address], [len(payload)])
    assert bytes(memory) == b"\xa5" * size
    assert reader.batch_get_into(["p"], [address], [size]) == [len(payload)]
    assert bytes(memory) == b"".join(
        b"\xa5" * row + payload[i : i + row] for i in range(0, len(payload), row)
    )


def test_unqualified_or_wrong_component_cannot_consume_cached_page():
    from mooncake.reshard.kv_cache import StoreReadTarget
    from test_store_gather import page

    fmt = KVCacheStoreFormat.LPHD

    def resource(component):
        placement = _placement("target", ((0, 1),), 1, component=component)
        manifest, data = page(placement, fmt)
        binding, buffers, expected = memory_binding(
            placement, placement.parts[0].participant_id, fmt, 1, "read", fill=False
        )
        return (
            StoreReadTarget(placement, binding, manifest.model_domain),
            data,
            buffers,
            expected,
        )

    k, kdata, kbufs, kexpected = resource(KVCacheComponent.KEY)
    v, vdata, vbufs, vexpected = resource(KVCacheComponent.VALUE)
    reader = get_store_page_reader()(
        Store({"k": kdata, "v": vdata}),
        *k,
        bytearray(GATHER_HEADER_BYTES + 32),
        additional_targets=[v],
    )
    with pytest.raises(ValueError, match="target manifest"):
        reader.batch_get_into(
            ["k"], [k.binding.regions[0].address], [k.binding.regions[0].nbytes]
        )

    def read(key, bound):
        (region,) = bound.binding.regions
        return reader.batch_get_into(
            [key], [region.address], [region.nbytes], target_manifest=bound.placement
        )

    assert read("k", k) == [len(kexpected[0])]
    with pytest.raises(ValueError, match="target"):
        read("k", v)
    assert bytes(vbufs[0]) == bytes(len(vexpected[0]))
    assert read("v", v) == [len(vexpected[0])]
    assert [bytes(kbufs[0]), bytes(vbufs[0])] == [kexpected[0], vexpected[0]]


def test_tiled_heads_round_trip_with_nondivisible_width():
    source = _placement("source", ((0,), (1, 2)), 1)
    original = plan_kv_cache_store_upload(
        source, object_format=KVCacheStoreFormat.LPHD
    ).layout
    # Old objects may describe multiple head blocks for each source rank.
    tiled = replace(
        original,
        shards=tuple(
            replace(
                shard, head_start=start, head_count=count, key_suffix=f"{i}.{start}"
            )
            for i, shard in enumerate(original.shards)
            for start, count in ((0, 3), (3, 1))
        ),
    )
    assert sum(tiled.part_sizes) == sum(original.part_sizes)
    manifest = _manifest(tiled)
    payload = b"".join(
        _reference(tiled, s.layer_ids, s.head_start, s.head_count, KVCacheComponent.KEY)
        for s in tiled.shards
    )
    target = _placement("target", ((0, 1, 2),), 2)
    for part in target.parts:
        binding, buffers, expected = memory_binding(
            target, part.participant_id, KVCacheStoreFormat.LPHD, 1, "test", fill=False
        )
        store = Store({"tile": encode_gather_object_header(manifest) + payload})
        reader = get_store_page_reader()(
            store,
            target,
            binding,
            manifest.model_domain,
            bytearray(GATHER_HEADER_BYTES + 32),
        )
        (region,) = binding.regions
        assert reader.batch_get_into(["tile"], [region.address], [region.nbytes]) == [
            len(expected[0])
        ]
        assert [bytes(b) for b in buffers] == expected
