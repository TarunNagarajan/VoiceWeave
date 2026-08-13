import asyncio

from voiceweave.providers import LocalDeliveryTool
from voiceweave.trace import TraceStore


def test_local_mutation_is_idempotent(tmp_path):
    store = TraceStore(tmp_path / "tool.sqlite3", privacy="full")
    tool = LocalDeliveryTool(store)
    first = asyncio.run(
        tool.execute(
            "reschedule_delivery",
            {"order_id": "31415", "new_date": "Monday"},
            "key-1",
            __import__("voiceweave.providers", fromlist=["CancelToken"]).CancelToken(),
        )
    )
    second = asyncio.run(
        tool.execute(
            "reschedule_delivery",
            {"order_id": "31415", "new_date": "Monday"},
            "key-1",
            __import__("voiceweave.providers", fromlist=["CancelToken"]).CancelToken(),
        )
    )
    assert first.result["mutation_count"] == 1
    assert second.result["mutation_count"] == 1
    assert store.mutation_count() == 1
    store.close()
