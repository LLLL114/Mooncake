"""Run with a Store-RS build and MC_TEST_REDIS_URL pointing to a test Redis."""

import os
import uuid

import pytest


@pytest.mark.parametrize("device", ["cpu", "cuda"])
def test_linker_session_round_trip(device):
    url = os.environ.get("MC_TEST_REDIS_URL")
    if not url or os.environ.get("MOONCAKE_STORE_BACKEND") != "rs":
        pytest.skip("requires Store-RS and MC_TEST_REDIS_URL")
    torch = pytest.importorskip("torch")
    if device == "cuda" and not torch.cuda.is_available():
        pytest.skip("requires CUDA")
    from mooncake.store import MooncakeDistributedStore, ReplicateConfig

    store = MooncakeDistributedStore()
    scope = f"linker-{uuid.uuid4().hex}"
    try:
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
        src = torch.arange(16, dtype=torch.uint8, device=device)
        dst = torch.full_like(src, 255)
        if device == "cuda":
            torch.cuda.synchronize()
        sp, dp = src.data_ptr(), dst.data_ptr()
        assert store.register_buffer(sp, 16) == store.register_buffer(dp, 16) == 0
        if device == "cuda":
            producer = torch.cuda.Stream()
            for form, value in [("flat", 41), ("multi", 73), ("items", 92)]:
                key = f"async-{form}"
                with torch.cuda.stream(producer):
                    torch.cuda._sleep(80_000_000)
                    src.fill_(value)
                assert not producer.query()
                if form == "flat":
                    status = store.batch_put_from([key], [sp], [16])
                elif form == "multi":
                    status = store.batch_put_from_multi_buffers(
                        [key], [[sp + 8, sp]], [[8, 8]]
                    )
                else:
                    status = store.batch_put_from([(key, sp, 16)])
                assert list(status) == [0]
                assert store.get(key) == bytes([value]) * 16
            src.copy_(torch.arange(16, dtype=src.dtype, device=device))
        keys = ["page"]
        assert list(
            store.batch_put_from(["flat"], [sp + 1], [2], ReplicateConfig())
        ) == [0]
        assert store.get("flat") == bytes([1, 2])
        assert store.batch_put_from_multi_buffers(
            keys, [[sp + 8, sp]], [[8, 8]], ReplicateConfig()
        ) == [0]
        assert store.batch_get_session_start(["flat", "page", "flat"]) == [0, 0, 0]
        scatter = store.batch_get_into_multi_buffer_ranges
        assert scatter(
            ["page", "flat"], [[dp + 8], [dp + 2]], [[4], [2]], [[0], [0]]
        ) == [4, 2]
        assert dst[8:12].tolist() == [8, 9, 10, 11]
        assert dst[2:4].tolist() == [1, 2]
        assert store.batch_get_session_end(["flat"]) == 0
        assert store.batch_get_session_start(["page", "missing", "page"]) == [
            0,
            -704,
            0,
        ]
        assert store.remove("page") == 0
        assert scatter(keys, [[dp + 2, dp + 8]], [[3, 4]], [[10, 1]]) == [7]
        assert scatter(keys, [[dp + 12]], [[3]], [[5]]) == [3]
        expected = [255] * 16
        expected[2:5] = [2, 3, 4]
        expected[8:15] = list(range(9, 16))
        assert dst.tolist() == expected
        assert scatter(keys, [[dp, dp + 15]], [[1, 2]], [[0, 0]]) == [-600]
        assert scatter(keys, [[dp]], [[1]], [[16]]) == [-600]
        assert scatter(keys, [[dp]], [[]], [[0]]) == [-600]
        assert dst[0].item() == 255
        assert store.put("page", b"replacement") == 0
        assert store.batch_get_session_start(["missing", "page", "page"]) == [
            -704,
            0,
            0,
        ]
        assert scatter(keys, [[dp]], [[11]], [[0]]) == [11]
        assert bytes(dst[:11].tolist()) == b"replacement"
        assert store.unregister_buffer(dp) == 0
        assert scatter(keys, [[dp]], [[1]], [[0]]) == [-600]
        assert store.remove("page") == 0
        assert store.batch_get_session_start(["missing", "page"]) == [-704, -704]
        assert scatter(keys, [[sp]], [[1]], [[0]]) == [-600]
        assert store.batch_get_session_end(["page", "missing", "page"]) == 0
        assert scatter(keys, [[]], [[]], [[]]) == [-600]
        assert store.put("page", b"new") == 0
        assert store.batch_get_session_start(keys) == [0]
        assert scatter(keys, [[sp]], [[3]], [[0]]) == [3]
        assert src[:3].tolist() == list(b"new")
        assert store.batch_get_session_end(keys) == 0
        assert store.unregister_buffer(sp) == 0
    finally:
        store.close()


def test_session_refresh_bypasses_local_hot_cache(monkeypatch):
    url = os.environ.get("MC_TEST_REDIS_URL")
    if not url or os.environ.get("MOONCAKE_STORE_BACKEND") != "rs":
        pytest.skip("requires Store-RS and MC_TEST_REDIS_URL")
    from mooncake.store import MooncakeDistributedStore

    monkeypatch.setenv("MC_STORE_LOCAL_HOT_CACHE_SIZE", str(4 << 20))
    monkeypatch.setenv("MC_STORE_LOCAL_HOT_BLOCK_SIZE", str(64 << 10))
    scope = f"linker-{uuid.uuid4().hex}"
    reader, other = MooncakeDistributedStore(), MooncakeDistributedStore()
    try:
        for name, store in [("reader", reader), ("other", other)]:
            result = store.setup(
                "127.0.0.1",
                "P2PHANDSHAKE",
                32 << 20,
                8 << 20,
                "tcp",
                "",
                url,
                keyspace=scope,
                stable_id=f"{scope}-{name}",
                local_segment_name=f"{scope}-{name}",
                transport_backend="classic_te",
            )
            assert result == 0
        assert reader.put("page", b"original") == 0
        assert reader.put("other-page", b"other") == 0
        assert reader.get("page") == b"original"
        keys = ["page", "other-page", "page"]
        assert reader.batch_get_session_start(keys) == [0, 0, 0]
        assert other.remove("page") == 0
        assert reader.batch_get_session_start(keys) == [-704, 0, -704]
        assert reader.batch_get_into_multi_buffer_ranges(
            ["page"], [[]], [[]], [[]]
        ) == [-600]
    finally:
        other.close()
        reader.close()
