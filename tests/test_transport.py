from __future__ import annotations

import pytest
from aiohttp.test_utils import TestClient, TestServer

from voiceweave.runtime import Runtime, RuntimeConfig
from voiceweave.transport import WebRuntimeServer


@pytest.mark.asyncio
async def test_operator_endpoint_requires_independent_token_and_strict_envelope(tmp_path):
    runtime = Runtime(
        tmp_path / "operator.sqlite3",
        config=RuntimeConfig(operator_token="operator-test-token"),
    )
    web_runtime = WebRuntimeServer(runtime)
    client = TestClient(TestServer(web_runtime.app))
    await client.start_server()
    try:
        unauthorized = await client.get("/v1/operator")
        assert unauthorized.status == 401

        ws = await client.ws_connect(
            "/v1/operator", headers={"Authorization": "Bearer operator-test-token"}
        )
        await ws.send_json(
            {
                "v": 1,
                "type": "operator.hello",
                "request_id": "req_1",
                "payload": {"operator_id": "review-operator"},
            }
        )
        assert (await ws.receive_json())["type"] == "operator.ready"
        await ws.send_json(
            {
                "v": 1,
                "type": "operator.hello",
                "request_id": "req_2",
                "payload": {},
                "unknown": True,
            }
        )
        assert (await ws.receive_json())["payload"]["code"] == "invalid_operator_envelope"
        await ws.close()
    finally:
        await client.close()
        await runtime.shutdown()
        runtime.store.close()


@pytest.mark.asyncio
async def test_operator_endpoint_is_disabled_without_token(tmp_path):
    runtime = Runtime(tmp_path / "disabled.sqlite3", config=RuntimeConfig())
    web_runtime = WebRuntimeServer(runtime)
    client = TestClient(TestServer(web_runtime.app))
    await client.start_server()
    try:
        response = await client.get("/v1/operator")
        assert response.status == 503
    finally:
        await client.close()
        runtime.store.close()
