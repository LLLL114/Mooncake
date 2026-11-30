"""Run with a Store-RS build and MC_TEST_REDIS_URL pointing to a test Redis."""

import os
import uuid

import pytest


@pytest.mark.parametrize("device", ["cpu", "cuda"])
def test_registered_batch_write(device):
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
        if device == "cuda":
            torch.cuda.synchronize()
        sp = src.data_ptr()
        assert store.register_buffer(sp, 16) == 0
        if device == "cuda":
            producer = torch.cuda.Stream()
            # Load both kernels before measuring whether producer work is pending.
            with torch.cuda.stream(producer):
                torch.cuda._sleep(1)
                src.fill_(0)
            producer.synchronize()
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
            store.batch_put_from(["flat"], [sp + 1], [2], config=ReplicateConfig())
        ) == [0]
        assert store.get("flat") == bytes([1, 2])
        assert store.batch_put_from_multi_buffers(
            keys, [[sp + 8, sp]], [[8, 8]], config=ReplicateConfig()
        ) == [0]
        assert store.get("page") == bytes(range(8, 16)) + bytes(range(8))
        assert store.unregister_buffer(sp) == 0
    finally:
        store.close()
