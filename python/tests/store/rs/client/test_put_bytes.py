"""Requires a Store-RS build and MC_TEST_REDIS_URL pointing to a test Redis."""

import os
import uuid

import pytest


def test_put_bytes_and_sequences():
    url = os.environ.get("MC_TEST_REDIS_URL")
    if not url or os.environ.get("MOONCAKE_STORE_BACKEND") != "rs":
        pytest.skip("requires Store-RS and MC_TEST_REDIS_URL")
    from mooncake.store import MooncakeDistributedStore

    class CustomBytes(bytes):
        def __iter__(self):
            return iter([0, 128, 255])

    store = MooncakeDistributedStore()
    try:
        scope = f"put-bytes-{uuid.uuid4().hex}"
        assert (
            store.setup(
                "127.0.0.1",
                "P2PHANDSHAKE",
                32 << 20,
                8 << 20,
                "tcp",
                "",
                url,
                keyspace=scope,
                stable_id=scope,
                transport_backend="classic_te",
            )
            == 0
        )
        want = bytes([0, 128, 255])
        for i, value in enumerate(
            [want, bytearray(want), memoryview(want), list(want), CustomBytes(b"other")]
        ):
            key = str(i)
            assert store.put(key, value) == 0
            assert store.get(key) == want
        assert store.put("invalid", [256]) != 0
        assert not store.is_exist("invalid")
    finally:
        store.close()
