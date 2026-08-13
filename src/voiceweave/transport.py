from __future__ import annotations

import hmac
import json
from typing import Any

from aiohttp import web

from .protocol import ProtocolError, WireEnvelope
from .runtime import Runtime


class WebRuntimeServer:
    def __init__(self, runtime: Runtime, *, host: str = "127.0.0.1", port: int = 8765):
        self.runtime = runtime
        self.host = host
        self.port = port
        self.app = web.Application(client_max_size=96 * 1024)
        self.app.add_routes(
            [
                web.get("/healthz", self.healthz),
                web.get("/readyz", self.readyz),
                web.get("/metrics", self.metrics),
                web.get("/v1/info", self.info),
                web.get("/v1/stream", self.stream),
                web.get("/v1/operator", self.operator),
            ]
        )
        self.runner: web.AppRunner | None = None
        self.site: web.TCPSite | None = None
        self.operator_connections: dict[str, web.WebSocketResponse] = {}

    async def start(self) -> None:
        self.runner = web.AppRunner(self.app)
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, self.host, self.port)
        await self.site.start()

    async def stop(self) -> None:
        await self.runtime.shutdown()
        if self.runner:
            await self.runner.cleanup()

    async def healthz(self, request: web.Request) -> web.Response:
        return web.json_response({"ok": True, "service": "voiceweave"})

    async def readyz(self, request: web.Request) -> web.Response:
        return web.json_response({"ok": True, "trace_writable": True, "protocol": "VW/1"})

    async def metrics(self, request: web.Request) -> web.Response:
        sessions = len(self.runtime.sessions)
        active = sum(actor.state.lifecycle == "ACTIVE" for actor in self.runtime.sessions.values())
        return web.Response(
            text=f"voiceweave_sessions {sessions}\nvoiceweave_active_sessions {active}\n",
            content_type="text/plain",
        )

    async def info(self, request: web.Request) -> web.Response:
        return web.json_response(
            {
                "schema_version": 1,
                "protocol": "VW/1",
                "codecs": ["pcm_s16le", "pcmu"],
                "capabilities": ["resume", "output_ack", "clear_ack"],
                "limits": {"max_message_bytes": 96 * 1024, "max_playback_ms": 400},
            }
        )

    async def stream(self, request: web.Request) -> web.StreamResponse:
        ws = web.WebSocketResponse(heartbeat=10)
        await ws.prepare(request)
        actor = None
        connection_id = None

        async def send(message: dict[str, Any]) -> None:
            if not ws.closed:
                await ws.send_str(json.dumps(message, ensure_ascii=False, separators=(",", ":")))

        try:
            async for message in ws:
                if message.type == web.WSMsgType.TEXT:
                    try:
                        event = WireEnvelope.parse(message.data)
                        connection_id = event.connection_id
                        if actor is None:
                            if event.type == "session.start":
                                actor = await self.runtime.start_session(
                                    connection_id, send, metadata=event.payload.get("metadata")
                                )
                                await actor.handle(event)
                            elif event.type == "session.resume" and event.session_id:
                                actor = await self.runtime.resume_session(
                                    event.session_id,
                                    connection_id,
                                    str(event.payload.get("resume_token", "")),
                                    int(event.payload.get("last_server_ack", 0)),
                                    int(event.payload.get("next_client_seq", 1)) - 1,
                                    send,
                                    event.payload.get("input_format"),
                                    event.payload.get("output_format"),
                                )
                                if actor is None:
                                    await send(
                                        {
                                            "v": 1,
                                            "type": "error",
                                            "event_id": "error_resume",
                                            "connection_id": connection_id,
                                            "seq": 1,
                                            "payload": {
                                                "code": "resume_rejected",
                                                "scope": "session",
                                                "retryable": False,
                                                "message": "resume rejected",
                                            },
                                        }
                                    )
                                    break
                                # Resume admission and cursor advancement are one actor command.
                            else:
                                await send(
                                    {
                                        "v": 1,
                                        "type": "error",
                                        "event_id": "error_handshake",
                                        "connection_id": connection_id,
                                        "seq": 1,
                                        "payload": {
                                            "code": "handshake_required",
                                            "scope": "connection",
                                            "retryable": False,
                                            "message": "first event must be session.start or session.resume",
                                        },
                                    }
                                )
                                break
                        else:
                            await actor.handle(event)
                    except ProtocolError as exc:
                        await send(
                            {
                                "v": 1,
                                "type": "error",
                                "event_id": "error_protocol",
                                "connection_id": connection_id or "con_unknown",
                                "seq": 1,
                                "payload": {
                                    "code": exc.code,
                                    "scope": "connection",
                                    "retryable": not exc.fatal,
                                    "message": str(exc),
                                },
                            }
                        )
                        if exc.fatal:
                            break
                    except Exception as exc:  # noqa: BLE001 - WebSocket session boundary
                        await send(
                            {
                                "v": 1,
                                "type": "error",
                                "event_id": "error_internal",
                                "connection_id": connection_id or "con_unknown",
                                "seq": 1,
                                "payload": {
                                    "code": "internal.unclassified",
                                    "scope": "session",
                                    "retryable": False,
                                    "message": type(exc).__name__,
                                },
                            }
                        )
                        if actor:
                            await actor.fail("internal.unclassified")
                        break
                elif message.type in {
                    web.WSMsgType.ERROR,
                    web.WSMsgType.CLOSED,
                    web.WSMsgType.CLOSING,
                }:
                    break
        finally:
            if actor and connection_id:
                await actor.transport_lost(connection_id, "transport_disconnect")
        return ws

    async def operator(self, request: web.Request) -> web.StreamResponse:
        expected_token = self.runtime.config.operator_token
        if not expected_token:
            return web.json_response(
                {"ok": False, "error": "operator endpoint is disabled"}, status=503
            )
        authorization = request.headers.get("Authorization", "")
        supplied_token = authorization.removeprefix("Bearer ")
        if not hmac.compare_digest(expected_token, supplied_token):
            return web.json_response({"ok": False, "error": "unauthorized"}, status=401)
        ws = web.WebSocketResponse(heartbeat=10)
        await ws.prepare(request)
        operator_id = "operator"
        subscribed = None
        try:
            async for message in ws:
                if message.type != web.WSMsgType.TEXT:
                    continue
                try:
                    data = json.loads(message.data)
                except json.JSONDecodeError:
                    await ws.send_json({"type": "error", "payload": {"code": "invalid_json"}})
                    continue
                if (
                    not isinstance(data, dict)
                    or set(data) != {"v", "type", "request_id", "payload"}
                    or data.get("v") != 1
                    or not isinstance(data.get("request_id"), str)
                    or not isinstance(data.get("payload"), dict)
                    or data.get("type")
                    not in {"operator.hello", "handoff.subscribe", "handoff.accept", "operator.end"}
                ):
                    await ws.send_json(
                        {"type": "error", "payload": {"code": "invalid_operator_envelope"}}
                    )
                    continue
                type_ = data.get("type")
                payload = data.get("payload", {})
                if type_ == "operator.hello":
                    operator_id = str(payload.get("operator_id", "operator"))
                    if not operator_id or len(operator_id) > 64:
                        await ws.send_json(
                            {"type": "error", "payload": {"code": "invalid_operator_id"}}
                        )
                        continue
                    self.operator_connections[operator_id] = ws
                    await ws.send_json(
                        {"type": "operator.ready", "payload": {"operator_id": operator_id}}
                    )
                elif type_ == "handoff.subscribe":
                    subscribed = self.runtime.sessions.get(payload.get("session_id"))
                    if subscribed and subscribed.state.handoff:
                        await ws.send_json(
                            {
                                "type": "handoff.offer",
                                "payload": {
                                    "handoff_id": subscribed.state.handoff.handoff_id,
                                    "summary": subscribed.state.handoff.summary,
                                    "summary_version": subscribed.state.handoff.summary_version,
                                },
                            }
                        )
                elif type_ == "handoff.accept" and subscribed:
                    accepted = await subscribed.accept_handoff(
                        operator_id,
                        payload.get("handoff_id", ""),
                        int(payload.get("summary_version", 0)),
                    )
                    await ws.send_json(
                        {
                            "type": "handoff.accepted" if accepted else "error",
                            "payload": {
                                "accepted": accepted,
                                "current_summary_version": subscribed.state.handoff.summary_version
                                if subscribed.state.handoff
                                else None,
                            },
                        }
                    )
                elif type_ == "operator.end" and subscribed:
                    await subscribed.end(payload.get("reason", "operator_end"))
        finally:
            self.operator_connections.pop(operator_id, None)
        return ws
