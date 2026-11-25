"""Independent byte-order reference for interleaved page_unified KV pages."""

import ctypes
import itertools
import struct
from dataclasses import replace

import pytest
from mooncake.reshard.kv_cache import (
    KVCacheRegisteredRegion,
    KVCacheResolvedRange,
    KVCacheStoreFormat,
    KVCacheStorePlanningLimits,
    KVCacheStoreRuntimeBinding,
    KVCacheTransferLimits,
    kv_cache_store_layout_from_json,
    kv_cache_store_layout_to_json,
    plan_kv_cache_store_load,
    plan_kv_cache_store_upload,
)
from mooncake.reshard.kv_cache._store.runtime import lower_store_ranges
from test_kv_cache_reshard import _placement


def ordered_values(fmt, layers, heads, tokens, dim, group):
    """Enumerate storage indices directly, without production fragments/strides."""
    if fmt is KVCacheStoreFormat.PAGE_UNIFIED:
        for hg, layer, component, token, h, d in itertools.product(
            range(heads // group),
            range(layers),
            range(2),
            range(tokens),
            range(group),
            range(dim),
        ):
            yield component, layer, token, hg * group + h, d
        return
    order = {
        KVCacheStoreFormat.PLHD: ("t", "l", "h", "d"),
        KVCacheStoreFormat.LPHD: ("l", "t", "h", "d"),
        KVCacheStoreFormat.HPLD: ("h", "t", "l", "d"),
    }[fmt]
    sizes = {"l": layers, "h": heads, "t": tokens, "d": dim}
    for component in range(2):
        for coords in itertools.product(*(range(sizes[a]) for a in order)):
            values = dict(zip(order, coords))
            yield component, values["l"], values["t"], values["h"], values["d"]


def reference(fmt, layer_ids, head_start, head_count, tokens, dim, group):
    data = bytearray()
    offsets = {}
    for c, l, t, h, d in ordered_values(
        fmt, len(layer_ids), head_count, tokens, dim, group
    ):
        offsets[c, l, t, h, d] = len(data)
        data += struct.pack(
            "<H", c * 20000 + layer_ids[l] * 1000 + t * 50 + (head_start + h) * 8 + d
        )
    return bytes(data), offsets


@pytest.mark.parametrize(
    "source_format,target_format",
    [
        pair
        for pair in itertools.product(KVCacheStoreFormat, repeat=2)
        if KVCacheStoreFormat.PAGE_UNIFIED in pair
    ],
)
@pytest.mark.parametrize("group", [1, 4])
def test_interleaved_store_restore_exact_bytes(source_format, target_format, group):
    source = _placement("source", ((0,), (1, 2), (3,)), 1, total_kv_heads=8)
    target = _placement("target", ((0, 1), (2, 3)), 2, total_kv_heads=8)
    d = source.descriptor
    plan = plan_kv_cache_store_upload(
        source,
        object_format=source_format,
        head_group_size=group
        if source_format is KVCacheStoreFormat.PAGE_UNIFIED
        else 0,
    )
    assert (
        kv_cache_store_layout_from_json(kv_cache_store_layout_to_json(plan.layout))
        == plan.layout
    )
    objects = [
        reference(
            source_format,
            s.layer_ids,
            s.head_start,
            s.head_count,
            d.page_size,
            d.key_head_dim,
            group,
        )[0]
        for s in plan.layout.shards
    ]
    load = plan_kv_cache_store_load(plan.layout, target)
    for part in target.parts:
        expected, offsets = reference(
            target_format,
            part.layer_ids,
            part.head_start,
            part.head_count,
            d.page_size,
            d.key_head_dim,
            4 if group == 1 else 1,
        )
        buffer = ctypes.create_string_buffer(len(expected))
        ranges = []
        for l, layer in enumerate(part.layer_ids):
            for c, component in enumerate(d.components):
                for h in range(part.head_count):
                    start = offsets[c, l, 0, h, 0]
                    token_stride = offsets[c, l, 1, h, 0] - start
                    ranges.append(
                        KVCacheResolvedRange(
                            layer,
                            component,
                            0,
                            d.page_size,
                            part.head_start + h,
                            1,
                            "page",
                            start,
                            token_stride,
                            d.key_head_dim * d.itemsize,
                        )
                    )
        binding = KVCacheStoreRuntimeBinding(
            "read",
            target.resource_id,
            target.placement_id,
            target.digest,
            "instance",
            target.revision,
            part.participant_id,
            (
                KVCacheRegisteredRegion(
                    "page", "local", ctypes.addressof(buffer), len(expected)
                ),
            ),
            tuple(ranges),
        )
        fragments = tuple(
            r.fragment for r in load.ranges if r.participant_id == part.participant_id
        )
        records = lower_store_ranges(
            target, binding, (fragments,), "read", KVCacheTransferLimits()
        )
        for record in records:
            data = objects[record.part_index][
                record.part_offset : record.part_offset + record.nbytes
            ]
            assert len(data) == record.nbytes
            ctypes.memmove(
                ctypes.addressof(buffer) + record.region_offset, data, record.nbytes
            )
        assert bytes(buffer) == expected


def test_page_unified_rejects_incompatible_component_widths():
    source = _placement("source", ((0, 1),), 1)
    layout = plan_kv_cache_store_upload(
        source, object_format=KVCacheStoreFormat.PAGE_UNIFIED
    ).layout
    with pytest.raises(ValueError, match="equal K/V"):
        replace(layout, descriptor=replace(layout.descriptor, value_head_dim=4))


def test_unified_head_groups_count_against_the_fragment_limit():
    source = _placement("source", ((0, 1),), 1, total_kv_heads=8)
    with pytest.raises(ValueError, match="fragment limit"):
        plan_kv_cache_store_upload(
            source,
            object_format=KVCacheStoreFormat.PAGE_UNIFIED,
            head_group_size=2,
            limits=KVCacheStorePlanningLimits(max_fragments=15),
        )
    with pytest.raises(ValueError, match="must divide"):
        plan_kv_cache_store_upload(
            source,
            object_format=KVCacheStoreFormat.PAGE_UNIFIED,
            head_group_size=3,
        )
