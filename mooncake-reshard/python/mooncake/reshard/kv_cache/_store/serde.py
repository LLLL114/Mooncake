"""Strict JSON for shared Store records; no per-page snapshot serialization."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import cast

from ..serde import JsonValue, _descriptor_from_wire, _descriptor_to_wire
from ._utils import canonical_json, load_json_object
from ._utils import json_integer as _integer
from ._utils import json_string as _string
from .manifest import (
    KVCacheStoreFormat,
    KVCacheStoreLayout,
    KVCacheStoreManifest,
    KVCacheStoreShard,
)


def _fields(value: object, names: set[str], label: str) -> Mapping[str, object]:
    if (
        not isinstance(value, Mapping)
        or set(cast(Mapping[object, object], value)) != names
    ):
        raise ValueError(f"{label} fields do not match contract")
    return cast(Mapping[str, object], value)


def _items(value: object, label: str) -> list[object]:
    if type(value) is not list or len(cast(list[object], value)) > 100_000:
        raise ValueError(f"{label} must be an array within the collection limit")
    return cast(list[object], value)


def _load(value: str, fields: set[str], label: str) -> Mapping[str, object]:
    try:
        payload = _fields(load_json_object(value, label), fields, label)
    except RecursionError as error:
        raise ValueError("KV Store JSON nesting limit exceeded") from error
    return payload


def _dump(value: object) -> str:
    encoded = canonical_json(value)
    if len(encoded.encode("utf-8")) > 16 * 1024 * 1024:
        raise ValueError("KV Store JSON exceeds the 16 MiB wire limit")
    return encoded


def kv_cache_store_layout_to_json(layout: KVCacheStoreLayout) -> str:
    """Encode geometry and its canonical identity, with no derived byte fields."""
    if not isinstance(layout, KVCacheStoreLayout):
        raise ValueError("layout must be a KVCacheStoreLayout")  # noqa: TRY004
    return _dump(
        {
            **layout._content(),
            "descriptor": _descriptor_to_wire(layout.descriptor),
            "layout_id": layout.layout_id,
            "layout_digest": layout.digest,
        }
    )


def kv_cache_store_layout_from_json(value: str) -> KVCacheStoreLayout:
    """Validate exact fields, full shard coverage and canonical digest."""
    payload = _load(
        value,
        {
            "descriptor",
            "object_format",
            "shards",
            "layout_id",
            "layout_digest",
        },
        "KV Store layout",
    )
    descriptor = _descriptor_from_wire(cast(JsonValue, payload["descriptor"]))
    shards: list[KVCacheStoreShard] = []
    fmt = KVCacheStoreFormat(_string(payload["object_format"], "object_format"))
    page_unified = fmt is KVCacheStoreFormat.PAGE_UNIFIED
    fields = {"layer_ids", "head_start", "head_count", "key_suffix"}
    if page_unified:
        fields.add("head_group_size")
    layer_count = 0
    for item in _items(payload["shards"], "Store shards"):
        raw = _fields(item, fields, "Store shard")
        layer_count += len(_items(raw["layer_ids"], "layers"))
        if layer_count * len(descriptor.components) > 100_000:
            raise ValueError("Store fragment count limit exceeded")
        shards.append(
            KVCacheStoreShard(
                tuple(
                    _integer(layer, "layer_id")
                    for layer in _items(raw["layer_ids"], "layers")
                ),
                _integer(raw["head_start"], "head_start"),
                _integer(raw["head_count"], "head_count", minimum=1),
                _string(raw["key_suffix"], "key_suffix"),
                _integer(raw["head_group_size"], "head_group_size")
                if page_unified
                else 0,
            )
        )
    layout = KVCacheStoreLayout(
        descriptor,
        fmt,
        tuple(shards),
    )
    if (
        _string(payload["layout_id"], "layout_id"),
        _string(payload["layout_digest"], "layout_digest"),
    ) != (layout.layout_id, layout.digest):
        raise ValueError("stored layout identity does not match content")
    return layout


def kv_cache_store_manifest_to_json(manifest: KVCacheStoreManifest) -> str:
    """Encode one shared model/layout record, not a page or upload attempt."""
    if not isinstance(manifest, KVCacheStoreManifest):
        raise ValueError("manifest must be a KVCacheStoreManifest")  # noqa: TRY004
    return _dump(
        {
            "namespace": manifest.namespace,
            "model_id": manifest.model_id,
            "model_revision": manifest.model_revision,
            "semantic_fingerprint": manifest.semantic_fingerprint,
            "layout": json.loads(kv_cache_store_layout_to_json(manifest.layout)),
            "model_domain": manifest.model_domain,
            "manifest_digest": manifest.digest,
        }
    )


def kv_cache_store_manifest_from_json(value: str) -> KVCacheStoreManifest:
    """Decode a self-contained shared manifest; never query Store or page data."""
    payload = _load(
        value,
        {
            "namespace",
            "model_id",
            "model_revision",
            "semantic_fingerprint",
            "layout",
            "model_domain",
            "manifest_digest",
        },
        "KV Store manifest",
    )
    manifest = KVCacheStoreManifest(
        _string(payload["namespace"], "namespace"),
        _string(payload["model_id"], "model_id"),
        _string(payload["model_revision"], "model_revision"),
        _string(payload["semantic_fingerprint"], "semantic_fingerprint"),
        kv_cache_store_layout_from_json(_dump(payload["layout"])),
    )
    if manifest.model_domain != _string(payload["model_domain"], "model_domain"):
        raise ValueError("model domain does not match content")
    if manifest.digest != _string(payload["manifest_digest"], "manifest_digest"):
        raise ValueError("stored manifest digest does not match content")
    return manifest


def _structural_body(m: KVCacheStoreManifest) -> bytes:
    """Self-contained JSON. Share layer sets, use fixed column order, derive identities."""

    layout = m.layout
    layers = layout.descriptor.global_layer_ids
    positions = {v: i for i, v in enumerate(layers)}
    indices: dict[tuple[int, ...], int] = {}
    sets: list[list[object]] = []
    rows: list[list[object]] = []
    for shard in layout.shards:
        ids = shard.layer_ids
        idx = indices.get(ids)
        if idx is None:
            idx = indices[ids] = len(sets)
            start = positions[ids[0]]
            # A slice indexes the descriptor's actual layer IDs, including sparse IDs.
            if positions[ids[-1]] - start + 1 == len(ids):
                sets.append([start, len(ids)])
            else:
                sets.append([None, list(ids)])
        row: list[object] = [idx, shard.head_start, shard.head_count, shard.key_suffix]
        if layout.object_format is KVCacheStoreFormat.PAGE_UNIFIED:
            row.append(shard.head_group_size)
        rows.append(row)
    return canonical_json(
        {
            "namespace": m.namespace,
            "model_id": m.model_id,
            "model_revision": m.model_revision,
            "semantic_fingerprint": m.semantic_fingerprint,
            "descriptor": _descriptor_to_wire(layout.descriptor),
            "object_format": layout.object_format.value,
            "layer_sets": sets,
            "shards": rows,
        }
    ).encode()


def _structural_manifest(body: bytes) -> KVCacheStoreManifest:
    data = _load(
        body.decode(),
        {
            "namespace",
            "model_id",
            "model_revision",
            "semantic_fingerprint",
            "descriptor",
            "object_format",
            "layer_sets",
            "shards",
        },
        "Gather structural manifest",
    )
    descriptor = _descriptor_from_wire(cast(JsonValue, data["descriptor"]))
    fmt = KVCacheStoreFormat(_string(data["object_format"], "object format"))
    layers = descriptor.global_layer_ids
    sets: list[tuple[int, ...]] = []
    remaining = 100_000
    for value in _items(data["layer_sets"], "layer sets"):
        v = _items(value, "layer set")
        if len(v) != 2:
            raise ValueError("invalid Gather layer set")
        if v[0] is None:
            explicit = _items(v[1], "explicit layer IDs")
            if not 0 < len(explicit) <= remaining:
                raise ValueError("invalid Gather layer set size")
            ids = tuple(_integer(i, "layer id") for i in explicit)
        else:
            first = _integer(v[0], "first layer index")
            count = _integer(v[1], "layer count", minimum=1)
            if count > remaining or first + count > len(layers):
                raise ValueError("invalid Gather layer slice")
            ids = layers[first : first + count]
        remaining -= len(ids)
        sets.append(ids)
    shards: list[KVCacheStoreShard] = []
    remaining = 100_000
    for value in _items(data["shards"], "shards"):
        row = _items(value, "shard")
        if len(row) != (5 if fmt is KVCacheStoreFormat.PAGE_UNIFIED else 4):
            raise ValueError("invalid Gather shard columns")
        idx = _integer(row[0], "layer set id")
        if idx >= len(sets):
            raise ValueError("invalid Gather layer set id")
        remaining -= len(sets[idx]) * len(descriptor.components)
        if remaining < 0:
            raise ValueError("Store fragment count limit exceeded")
        shards.append(
            KVCacheStoreShard(
                sets[idx],
                _integer(row[1], "head start"),
                _integer(row[2], "head count", minimum=1),
                _string(row[3], "key suffix"),
                _integer(row[4], "head group size") if len(row) == 5 else 0,
            )
        )
    return KVCacheStoreManifest(
        _string(data["namespace"], "namespace"),
        _string(data["model_id"], "model id"),
        _string(data["model_revision"], "revision"),
        _string(data["semantic_fingerprint"], "semantic fingerprint"),
        KVCacheStoreLayout(descriptor, fmt, tuple(shards)),
    )


__all__ = [
    "kv_cache_store_layout_from_json",
    "kv_cache_store_layout_to_json",
    "kv_cache_store_manifest_from_json",
    "kv_cache_store_manifest_to_json",
]
