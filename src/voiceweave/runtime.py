from __future__ import annotations

import asyncio
import base64
import contextvars
import hashlib
import hmac
import json
import re
import secrets
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .clock import Clock, RealClock
from .handoff import build_summary
from .ids import IdSource
from .models import DomainEvent, SessionState, digest, redact, sha256
from .protocol import WireEnvelope, envelope
from .providers import (
    AudioFrame,
    CancelToken,
    FixtureSTT,
    LLMRequest,
    LocalDeliveryTool,
    RuleLLM,
    ToneTTS,
    TTSRequest,
    UtteranceFixture,
    pcm_fixture,
)
from .reducer import assert_invariants, reduce_state
from .trace import TraceStore

SendCallback = Callable[[dict[str, Any]], Awaitable[None]]
ACTOR_SESSION: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "voiceweave_actor_session", default=None
)


@dataclass
class RuntimeConfig:
    resume_window_ms: int = 10_000
    privacy: str = "redacted"
    stt_delay_ms: int = 40
    llm_first_delta_ms: int = 80
    tts_first_chunk_ms: int = 60
    max_playback_ms: int = 400
    unknown_tool: bool = False
    actor_mailbox_limit: int = 256
    actor_safety_reserve: int = 32
    playback_send_timeout_ms: int = 100
    server_secret: bytes | None = None
    operator_token: str | None = None


class BackpressureError(RuntimeError):
    pass


@dataclass
class ActorCommand:
    op: str
    args: tuple[Any, ...]
    kwargs: dict[str, Any]
    future: asyncio.Future[Any]
    enqueued_ms: int


class SessionActor:
    def __init__(
        self,
        runtime: Runtime,
        session_id: str,
        resume_token: str,
        state: SessionState,
        connection_id: str,
        send: SendCallback,
    ) -> None:
        self.runtime = runtime
        self.session_id = session_id
        self.resume_token = resume_token
        self.state = state
        self.connection_id = connection_id
        self.send = send
        self.clock = runtime.clock
        self.ids = runtime.ids
        self.children: set[asyncio.Task[Any]] = set()
        self.cancel_tokens: dict[str, CancelToken] = {}
        self.server_seq = 0
        self.seen_events: dict[str, str] = {}
        self.seen_media: dict[int, str] = {}
        self.vad_ms = 0
        self.input_format: dict[str, Any] | None = None
        self.output_format: dict[str, Any] | None = None
        self.metrics: dict[str, int] = {}
        self.mailbox: asyncio.PriorityQueue[tuple[int, int, ActorCommand]] = asyncio.PriorityQueue(
            maxsize=runtime.config.actor_mailbox_limit
        )
        self._normal_mailbox_limit = (
            runtime.config.actor_mailbox_limit - runtime.config.actor_safety_reserve
        )
        self._command_order = 0
        self._actor_task: asyncio.Task[Any] | None = None
        self._actor_task_id: int | None = None
        self._stopping = False
        self._resume_timer: asyncio.Task[Any] | None = None
        self.resume_deadline_ms: int | None = None
        self._playback_epoch_changed = asyncio.Event()
        self.mailbox_delays_ms: list[int] = []
        self.stt = FixtureSTT(runtime.fixtures, self.clock, runtime.config.stt_delay_ms)
        self.llm = RuleLLM(self.clock, runtime.config.llm_first_delta_ms)
        self.tts = ToneTTS(self.clock, runtime.config.tts_first_chunk_ms, ignore_cancel=True)
        self.tools = LocalDeliveryTool(runtime.store, unknown=runtime.config.unknown_tool)
        self.tool_semaphore = asyncio.Semaphore(2)

    async def start(self) -> None:
        if self._actor_task is None:
            self._actor_task = asyncio.create_task(
                self._actor_loop(), name=f"voiceweave-actor-{self.session_id}"
            )

    def _on_actor_task(self) -> bool:
        return asyncio.current_task() is self._actor_task

    async def _submit(
        self,
        op: str,
        *args: Any,
        priority: int = 1,
        media: bool = False,
        **kwargs: Any,
    ) -> Any:
        if self._actor_task is None:
            raise RuntimeError("session actor has not started")
        loop = asyncio.get_running_loop()
        future: asyncio.Future[Any] = loop.create_future()
        command = ActorCommand(op, args, kwargs, future, self.clock.now_ms())
        self._command_order += 1
        entry = (priority, self._command_order, command)
        if priority > 0 and self.mailbox.qsize() >= self._normal_mailbox_limit:
            self.metrics["mailbox_rejected"] = self.metrics.get("mailbox_rejected", 0) + 1
            if media:
                self.metrics["media_dropped_ms"] = self.metrics.get("media_dropped_ms", 0) + 20
                return False
            raise BackpressureError("session actor normal mailbox capacity exhausted")
        if priority == 0:
            await self.mailbox.put(entry)
        else:
            self.mailbox.put_nowait(entry)
        self.metrics["mailbox_high_water"] = max(
            self.metrics.get("mailbox_high_water", 0), self.mailbox.qsize()
        )
        return await future

    async def _actor_loop(self) -> None:
        self._actor_task_id = id(asyncio.current_task())
        while True:
            _, _, command = await self.mailbox.get()
            authority_token = ACTOR_SESSION.set(self.session_id)
            try:
                result: Any
                self.mailbox_delays_ms.append(max(0, self.clock.now_ms() - command.enqueued_ms))
                if command.op == "stop":
                    command.future.set_result(None)
                    return
                if command.op == "wire":
                    await self._handle(command.args[0])
                    result = None
                elif command.op == "apply":
                    result = await self._apply_direct(*command.args, **command.kwargs)
                elif command.op == "suspend":
                    await self._suspend_direct(*command.args, **command.kwargs)
                    result = None
                elif command.op == "transport_lost":
                    result = await self._transport_lost_direct(*command.args, **command.kwargs)
                elif command.op == "resume_deadline":
                    result = await self._check_resume_deadline_direct()
                elif command.op == "resume":
                    result = await self._resume_direct(*command.args, **command.kwargs)
                elif command.op == "end":
                    await self._end_unlocked(*command.args, **command.kwargs)
                    result = None
                elif command.op == "fail":
                    await self._fail_direct(*command.args, **command.kwargs)
                    result = None
                elif command.op == "accept_handoff":
                    result = await self._accept_handoff_direct(*command.args, **command.kwargs)
                elif command.op == "handoff":
                    await self._request_handoff_direct(*command.args, **command.kwargs)
                    result = None
                elif command.op == "local_mutation":
                    tool, arguments, key = command.args
                    result_data = self.runtime.store.mutate_delivery(
                        str(arguments["order_id"]),
                        str(arguments["new_date"]),
                        key,
                        tool_name=tool,
                    )
                    from .providers import ToolOutcome

                    result = ToolOutcome(
                        "succeeded",
                        "known",
                        result_data,
                        provider_operation_id=f"local-{key[:12]}",
                    )
                elif command.op == "get_idempotency":
                    result = self.runtime.store.get_idempotency(*command.args, **command.kwargs)
                else:
                    raise RuntimeError(f"unknown actor command {command.op}")
                if not command.future.done():
                    command.future.set_result(result)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - isolates one actor command failure
                if not command.future.done():
                    command.future.set_exception(exc)
            finally:
                ACTOR_SESSION.reset(authority_token)
                self.mailbox.task_done()

    async def stop(self) -> None:
        if self._actor_task is None or self._actor_task.done():
            return
        await self._submit("stop", priority=0)
        await self._actor_task

    def _metric(self, name: str, value: int) -> None:
        self.metrics[name] = value

    async def _apply(
        self,
        kind: str,
        payload: dict[str, Any],
        *,
        causation_id: str | None = None,
        correlation_id: str | None = None,
        turn_id: str | None = None,
        connection_id: str | None = None,
        logical_ms: int | None = None,
        state_changing: bool = True,
        reservation: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not self._on_actor_task():
            return await self._submit(
                "apply",
                kind,
                payload,
                priority=0,
                causation_id=causation_id,
                correlation_id=correlation_id,
                turn_id=turn_id,
                connection_id=connection_id,
                logical_ms=logical_ms,
                state_changing=state_changing,
                reservation=reservation,
            )
        return await self._apply_direct(
            kind,
            payload,
            causation_id=causation_id,
            correlation_id=correlation_id,
            turn_id=turn_id,
            connection_id=connection_id,
            logical_ms=logical_ms,
            state_changing=state_changing,
            reservation=reservation,
        )

    async def _apply_direct(
        self,
        kind: str,
        payload: dict[str, Any],
        *,
        causation_id: str | None = None,
        correlation_id: str | None = None,
        turn_id: str | None = None,
        connection_id: str | None = None,
        logical_ms: int | None = None,
        state_changing: bool = True,
        reservation: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not self._on_actor_task():
            raise RuntimeError("authoritative state mutation attempted outside actor task")
        if (
            kind in {"audio.enqueued", "audio.sent"}
            and int(payload.get("playback_epoch", -1)) != self.state.playback_epoch
        ):
            attempted_kind = kind
            kind = "audio.dropped_stale"
            payload = {
                "audio_seq": payload.get("audio_seq"),
                "playback_epoch": payload.get("playback_epoch"),
                "current_playback_epoch": self.state.playback_epoch,
                "reason": f"{attempted_kind}_fenced_at_actor_admission",
            }
        event_id = self.ids.new("evt")
        event = DomainEvent(
            kind,
            payload,
            event_id=event_id,
            causation_id=causation_id,
            correlation_id=correlation_id,
            turn_id=turn_id,
            connection_id=connection_id,
            state_changing=state_changing,
        )
        new_state = reduce_state(self.state, event) if state_changing else self.state
        assert_invariants(new_state)
        record = await asyncio.to_thread(
            self.runtime.store.append,
            self.session_id,
            new_state,
            event,
            logical_ms=self.clock.now_ms() if logical_ms is None else logical_ms,
            mono_ns=self.clock.now_ms() * 1_000_000,
            reservation=reservation,
        )
        self.state = new_state
        if kind in {"tool.succeeded", "tool.failed", "tool.unknown", "tool.reconciled"}:
            tool_state = new_state.find_tool(str(payload.get("call_id", "")))
            if tool_state is not None:
                self.runtime.store.update_tool(tool_state.to_dict(), int(record["trace_seq"]))
            if new_state.handoff is not None:
                summary = build_summary(
                    new_state,
                    handoff_id=new_state.handoff.handoff_id,
                    reason=new_state.handoff.reason,
                    trace_cursor=int(record["trace_seq"]),
                    state_digest=new_state.digest(self.runtime.config.privacy),
                )
                await self._apply_direct("handoff.updated", {"summary": summary})
        return record

    async def _observe(self, kind: str, payload: dict[str, Any], **kwargs: Any) -> None:
        await self._apply(kind, payload, state_changing=False, **kwargs)

    async def control(self, type_: str, payload: dict[str, Any]) -> None:
        self.server_seq += 1
        msg = envelope(
            type_,
            self.ids.new("wire"),
            self.connection_id,
            self.server_seq,
            payload,
            session_id=self.session_id,
            logical_ms=self.clock.now_ms(),
            epoch=self.state.playback_epoch,
        )
        await self.send(msg)

    def _track(self, task: asyncio.Task[Any]) -> None:
        self.children.add(task)
        task.add_done_callback(self.children.discard)

    async def handle(self, event: WireEnvelope) -> None:
        safety = event.type in {
            "input.speech_start",
            "output.clear_ack",
            "control.handoff_request",
            "control.end",
            "stream.status",
            "session.resume",
        }
        await self._submit(
            "wire", event, priority=0 if safety else 1, media=event.type == "input.audio"
        )

    async def _handle(self, event: WireEnvelope) -> None:
        try:
            if event.connection_id != self.connection_id:
                await self._observe(
                    "wire.rejected",
                    {
                        "code": "stale_connection",
                        "event_id": event.event_id,
                        "received_connection_id": event.connection_id,
                        "bound_connection_id": self.connection_id,
                    },
                )
                return
            content_digest = event.canonical_retry_digest()
            prior = self.seen_events.get(event.event_id)
            if prior:
                if prior != content_digest:
                    await self._apply(
                        "wire.rejected",
                        {"code": "event_id_conflict", "event_id": event.event_id},
                        state_changing=False,
                    )
                    await self.control(
                        "error",
                        {
                            "code": "event_id_conflict",
                            "scope": "session",
                            "retryable": False,
                            "message": "event_id reused with different content",
                        },
                    )
                    await self.fail("event_id_conflict")
                    return
                await self._observe("wire.deduplicated", {"event_id": event.event_id})
                await self.control(
                    "session.ack",
                    {
                        "client_ack": self.state.last_client_seq,
                        "state_version": self.state.state_version,
                    },
                )
                return
            self.seen_events[event.event_id] = content_digest
            await self._observe(
                "wire.accepted", {"type": event.type, "event_id": event.event_id, "seq": event.seq}
            )
            if event.seq <= self.state.last_client_seq:
                await self._observe(
                    "wire.deduplicated",
                    {"event_id": event.event_id, "reason": "sequence_already_applied"},
                )
                await self.control(
                    "session.ack",
                    {
                        "client_ack": self.state.last_client_seq,
                        "state_version": self.state.state_version,
                    },
                )
                return
            if event.seq > self.state.last_client_seq + 1:
                await self._observe(
                    "wire.gap",
                    {
                        "expected": self.state.last_client_seq + 1,
                        "received": event.seq,
                        "safety_override": event.type
                        in {
                            "input.speech_start",
                            "output.clear_ack",
                            "control.handoff_request",
                            "control.end",
                            "stream.status",
                        },
                    },
                )
                if event.type not in {
                    "input.speech_start",
                    "output.clear_ack",
                    "control.handoff_request",
                    "control.end",
                    "stream.status",
                }:
                    await self.control(
                        "error",
                        {
                            "code": "client_sequence_gap",
                            "scope": "connection",
                            "retryable": True,
                            "message": "retransmit from the last acknowledged sequence",
                        },
                    )
                    return
                await self._apply("session.degraded", {"reason": "backpressure_gap"})
            ack_payload = {"client_seq": event.seq}
            await self._apply(
                "client.acknowledged",
                ack_payload,
                causation_id=event.event_id,
                connection_id=self.connection_id,
                logical_ms=event.logical_ms,
            )
            if event.type == "session.start":
                self.input_format = dict(event.payload["input_format"])
                self.output_format = dict(event.payload["output_format"])
            elif event.type == "input.audio":
                await self._audio(event)
                await self._apply(
                    "client.acknowledged",
                    {
                        "client_seq": event.seq,
                        "media_seq": int(event.payload.get("media_seq", -1)),
                    },
                    causation_id=event.event_id,
                    connection_id=self.connection_id,
                    logical_ms=event.logical_ms,
                )
            elif event.type == "input.speech_start":
                await self._speech_start(event)
            elif event.type == "input.speech_end":
                await self._observe("speech.ended", event.payload, causation_id=event.event_id)
            elif event.type == "output.ack":
                await self._ack(event)
            elif event.type == "output.clear_ack":
                await self._clear_ack(event)
            elif event.type == "control.handoff_request":
                await self.request_handoff(event.payload.get("reason", "caller_request"))
            elif event.type == "stream.status":
                if event.payload.get("status") in {"dropped", "disconnected"}:
                    await self.suspend(event.payload.get("reason", "transport_dropped"))
                elif event.payload.get("status") == "degraded":
                    await self._apply(
                        "session.degraded",
                        {"reason": event.payload.get("reason", "provider_degraded")},
                    )
            elif event.type == "control.end":
                await self._end_unlocked(event.payload.get("reason", "client_end"))
        finally:
            self.metrics["mailbox_last_processed_ms"] = self.clock.now_ms()

    async def _audio(self, event: WireEnvelope) -> None:
        payload = event.payload
        media_seq = int(payload["media_seq"])
        audio_digest = payload["sha256"]
        if media_seq in self.seen_media:
            if self.seen_media[media_seq] != audio_digest:
                await self.fail("media_digest_conflict")
            else:
                await self._observe(
                    "wire.deduplicated", {"media_seq": media_seq, "reason": "audio_duplicate"}
                )
            return
        self.seen_media[media_seq] = audio_digest
        if self.state.last_media_seq >= 0 and media_seq > self.state.last_media_seq + 1:
            gap = media_seq - self.state.last_media_seq - 1
            gap_ms = gap * int(payload.get("duration_ms", 20))
            if gap_ms <= 100:
                await self._observe("media.gap_filled", {"frames": gap, "duration_ms": gap_ms})
            else:
                await self._observe(
                    "media.utterance_unreliable", {"frames": gap, "duration_ms": gap_ms}
                )
                await self.stt.close()
                await self._apply("session.degraded", {"reason": "media_gap_long"})
                await self.control(
                    "stream.degraded",
                    {
                        "reason": "media_gap_long",
                        "since_ms": self.clock.now_ms(),
                        "policy": "ask_repeat",
                        "queue_age_ms": 0,
                    },
                )
                return
            await self._apply("session.degraded", {"reason": "media_gap"})
        raw = base64.b64decode(payload["payload_b64"])
        frame = AudioFrame(
            media_seq,
            int(payload["pts_ms"]),
            int(payload["duration_ms"]),
            payload["codec"],
            int(payload["sample_rate_hz"]),
            int(payload["channels"]),
            raw,
        )
        events = await self.stt.send_audio(frame)
        for stt_event in events:
            if stt_event.kind == "partial":
                await self._observe(
                    "transcript.partial",
                    {"text": stt_event.text, "revision": stt_event.revision, "stability": 0.4},
                    causation_id=event.event_id,
                )
                await self._send_ephemeral(
                    "transcript.partial",
                    {"text": stt_event.text, "revision": stt_event.revision, "stability": 0.4},
                )
            elif stt_event.kind == "final":
                await self._final_transcript(stt_event.text, stt_event, event.event_id)
            else:
                await self._observe(
                    "provider.failure",
                    {"provider": "fixture_stt", "code": stt_event.provider_request_id},
                    causation_id=event.event_id,
                )
                await self._apply("session.degraded", {"reason": "stt_fixture_failure"})

    async def _speech_start(self, event: WireEnvelope) -> None:
        duration = int(event.payload.get("duration_ms", 20))
        await self._observe(
            "speech.started",
            {"duration_ms": duration, "media_seq": event.payload.get("media_seq")},
            causation_id=event.event_id,
        )
        current = self.state.current_turn()
        if (
            current
            and current.phase not in {"COMPLETED", "CANCELLED", "FAILED"}
            and self.state.output.sent_ms > self.state.output.played_ms
        ):
            self.vad_ms += duration
            if self.vad_ms >= 60:
                await self._confirm_barge_in(event.event_id)

    async def _confirm_barge_in(self, causation_id: str) -> None:
        current = self.state.current_turn()
        if current is None:
            return
        confirmed_ms = self.clock.now_ms()
        await self._apply(
            "barge_in.confirmed",
            {
                "old_turn_id": current.turn_id,
                "old_playback_epoch": self.state.playback_epoch,
                "played_ms": self.state.output.played_ms,
            },
            state_changing=False,
            causation_id=causation_id,
            turn_id=current.turn_id,
        )
        await self._apply(
            "turn.cancelled",
            {"turn_id": current.turn_id, "played_ms": self.state.output.played_ms},
            causation_id=causation_id,
            turn_id=current.turn_id,
        )
        await self._apply(
            "authority.epoch_advanced",
            {
                "old_epoch": self.state.authority_epoch,
                "new_epoch": self.state.authority_epoch + 1,
                "reason": "barge_in",
            },
            causation_id=causation_id,
            turn_id=current.turn_id,
        )
        old_epoch = self.state.playback_epoch
        await self._apply(
            "playback.epoch_advanced",
            {"old_epoch": old_epoch, "new_epoch": old_epoch + 1, "reason": "barge_in"},
            causation_id=causation_id,
            turn_id=current.turn_id,
        )
        clear_id = self.ids.new("clear")
        await self._apply(
            "output.clear_requested",
            {
                "clear_id": clear_id,
                "invalidated_epoch": old_epoch,
                "new_epoch": self.state.playback_epoch,
                "reason": "barge_in",
            },
            causation_id=causation_id,
            turn_id=current.turn_id,
        )
        invalidated_signal = self._playback_epoch_changed
        invalidated_signal.set()
        self._playback_epoch_changed = asyncio.Event()
        for token in self.cancel_tokens.values():
            token.cancel()
        # Give an in-flight playback waiter one scheduling turn to observe the
        # persisted fence and cancel its transport write before clear is emitted.
        await asyncio.sleep(0)
        self._metric("barge_in_confirmed_ms", confirmed_ms)
        await self.control(
            "output.clear",
            {
                "clear_id": clear_id,
                "invalidated_epoch": old_epoch,
                "new_epoch": self.state.playback_epoch,
                "reason": "barge_in",
            },
        )
        self._metric("barge_in_to_clear_ms", max(0, self.clock.now_ms() - confirmed_ms))

    async def _final_transcript(self, text: str, stt_event: Any, causation_id: str) -> None:
        turn_id = self.ids.new("turn")
        canonical_text = redact({"text": text}, privacy=self.runtime.config.privacy)["text"]
        await self._apply(
            "transcript.final",
            {
                "text": canonical_text,
                "confidence": stt_event.confidence,
                "start_pts_ms": stt_event.start_pts_ms,
                "end_pts_ms": stt_event.end_pts_ms,
            },
            state_changing=False,
            causation_id=causation_id,
        )
        await self._apply(
            "turn.opened",
            {"turn_id": turn_id, "transcript": canonical_text},
            causation_id=causation_id,
            turn_id=turn_id,
        )
        order = re.search(r"order\s+(\d+)", text, re.IGNORECASE)
        date = re.search(
            r"\b(Friday|Monday|Tuesday|Wednesday|Thursday|Saturday|Sunday)\b", text, re.IGNORECASE
        )
        if order:
            await self._apply(
                "fact.confirmed",
                {
                    "name": "order_id",
                    "value": order.group(1),
                    "source_event_id": causation_id,
                    "version": self.state.state_version + 1,
                },
                causation_id=causation_id,
                turn_id=turn_id,
            )
        if date:
            if any(f.name == "requested_date" for f in self.state.facts):
                await self._apply(
                    "fact.superseded",
                    {
                        "name": "requested_date",
                        "previous": next(
                            f.value for f in self.state.facts if f.name == "requested_date"
                        ),
                    },
                    causation_id=causation_id,
                    turn_id=turn_id,
                )
            await self._apply(
                "fact.confirmed",
                {
                    "name": "requested_date",
                    "value": date.group(1).title(),
                    "source_event_id": causation_id,
                    "version": self.state.state_version + 1,
                },
                causation_id=causation_id,
                turn_id=turn_id,
            )
        task = asyncio.create_task(
            self._run_generation(turn_id, text, self.state.authority_epoch),
            name=f"voiceweave-llm-{self.session_id}-{turn_id}",
        )
        self._track(task)

    async def _run_generation(self, turn_id: str, transcript: str, authority_epoch: int) -> None:
        generation_id = self.ids.new("gen")
        token = CancelToken()
        self.cancel_tokens[generation_id] = token
        try:
            if self.state.owner != "AGENT" or authority_epoch != self.state.authority_epoch:
                return
            await self._apply(
                "turn.phase_changed",
                {"phase": "GENERATING", "generation_id": generation_id},
                correlation_id=generation_id,
                turn_id=turn_id,
            )
            await self._observe(
                "effect.requested",
                {
                    "effect": "llm.generate",
                    "generation_id": generation_id,
                    "authority_epoch": authority_epoch,
                },
                correlation_id=generation_id,
                turn_id=turn_id,
            )
            request = LLMRequest(
                transcript,
                {fact.name: fact.value for fact in self.state.facts},
                turn_id,
                authority_epoch,
            )
            response = ""
            async for item in self.llm.generate(request, token):
                if item.kind in {"text", "late"}:
                    if (
                        item.kind == "late"
                        or token.cancelled
                        or authority_epoch != self.state.authority_epoch
                        or self.state.owner != "AGENT"
                    ):
                        await self._observe(
                            "effect.late",
                            {
                                "provider": "rule_llm",
                                "generation_id": generation_id,
                                "text": item.text,
                            },
                            correlation_id=generation_id,
                            turn_id=turn_id,
                        )
                        continue
                    response += item.text
                    await self._apply(
                        "turn.text_appended",
                        {"text": item.text},
                        correlation_id=generation_id,
                        turn_id=turn_id,
                    )
                    await self._send_ephemeral(
                        "agent.text_delta",
                        {
                            "text": item.text,
                            "generation_id": generation_id,
                            "delta_seq": len(response),
                            "authority_epoch": authority_epoch,
                        },
                    )
                    if "llm_first_delta_ms" not in self.metrics:
                        self._metric("llm_first_delta_ms", self.clock.now_ms())
                elif item.kind == "tool":
                    if (
                        token.cancelled
                        or authority_epoch != self.state.authority_epoch
                        or self.state.owner != "AGENT"
                    ):
                        await self._observe(
                            "effect.late",
                            {
                                "provider": "rule_llm",
                                "generation_id": generation_id,
                                "tool": item.tool,
                            },
                            correlation_id=generation_id,
                            turn_id=turn_id,
                        )
                        continue
                    await self._run_tool(
                        turn_id,
                        item.tool or "",
                        item.arguments or {},
                        authority_epoch,
                        generation_id,
                    )
                elif item.kind == "failure":
                    await self._observe(
                        "provider.failure",
                        {"provider": "rule_llm", "code": item.provider_request_id},
                        correlation_id=generation_id,
                        turn_id=turn_id,
                    )
                    await self._apply(
                        "turn.failed",
                        {"reason": item.provider_request_id},
                        correlation_id=generation_id,
                        turn_id=turn_id,
                    )
                    return
                elif item.kind == "stop":
                    if (
                        response
                        and authority_epoch == self.state.authority_epoch
                        and self.state.owner == "AGENT"
                        and not token.cancelled
                    ):
                        await self._apply(
                            "turn.phase_changed",
                            {"phase": "SPEAKING", "generation_id": generation_id},
                            correlation_id=generation_id,
                            turn_id=turn_id,
                        )
                        await self._run_tts(turn_id, generation_id, response, authority_epoch)
                    if (
                        self.state.current_turn_id == turn_id
                        and not token.cancelled
                        and self.state.owner == "AGENT"
                    ):
                        await self._apply(
                            "turn.completed", {}, correlation_id=generation_id, turn_id=turn_id
                        )
                        await self._observe(
                            "effect.completed",
                            {"effect": "llm.generate", "generation_id": generation_id},
                            correlation_id=generation_id,
                            turn_id=turn_id,
                        )
        except asyncio.CancelledError:
            await self._observe(
                "effect.cancelled",
                {"effect": "llm.generate", "generation_id": generation_id},
                correlation_id=generation_id,
                turn_id=turn_id,
            )
        except Exception as exc:  # noqa: BLE001 - provider implementation boundary
            await self._observe(
                "provider.failure",
                {
                    "provider": "generation_pipeline",
                    "code": type(exc).__name__,
                    "retryable": False,
                },
                correlation_id=generation_id,
                turn_id=turn_id,
            )
            if self.state.current_turn_id == turn_id:
                await self._apply(
                    "turn.failed",
                    {"reason": type(exc).__name__},
                    correlation_id=generation_id,
                    turn_id=turn_id,
                )
        finally:
            self.cancel_tokens.pop(generation_id, None)

    async def _run_tts(
        self, turn_id: str, generation_id: str, text: str, authority_epoch: int
    ) -> None:
        token = self.cancel_tokens[generation_id]
        playback_epoch = self.state.playback_epoch
        await self._observe(
            "effect.requested",
            {
                "effect": "tts.synthesize",
                "generation_id": generation_id,
                "playback_epoch": playback_epoch,
            },
            correlation_id=generation_id,
            turn_id=turn_id,
        )
        request = TTSRequest(text, turn_id, authority_epoch, playback_epoch)
        async for chunk in self.tts.synthesize(request, token):
            if (
                token.cancelled
                or self.state.lifecycle != "ACTIVE"
                or playback_epoch != self.state.playback_epoch
                or authority_epoch != self.state.authority_epoch
                or self.state.owner != "AGENT"
            ):
                await self._apply(
                    "audio.dropped_stale",
                    {
                        "turn_id": turn_id,
                        "playback_epoch": playback_epoch,
                        "current_playback_epoch": self.state.playback_epoch,
                    },
                    state_changing=True,
                    correlation_id=generation_id,
                    turn_id=turn_id,
                )
                await self._observe(
                    "effect.late",
                    {"effect": "tts.synthesize", "generation_id": generation_id},
                    correlation_id=generation_id,
                    turn_id=turn_id,
                )
                continue
            audio_seq = self.state.output.next_audio_seq
            await self._observe(
                "audio.generated",
                {
                    "audio_seq": audio_seq,
                    "duration_ms": chunk.duration_ms,
                    "sha256": sha256(chunk.data),
                    "playback_epoch": playback_epoch,
                },
                correlation_id=generation_id,
                turn_id=turn_id,
            )
            await self._apply(
                "audio.enqueued",
                {
                    "audio_seq": audio_seq,
                    "duration_ms": chunk.duration_ms,
                    "playback_epoch": playback_epoch,
                },
                correlation_id=generation_id,
                turn_id=turn_id,
            )
            if "tts_first_chunk_ms" not in self.metrics:
                self._metric("tts_first_chunk_ms", self.clock.now_ms())
            msg = envelope(
                "output.audio",
                self.ids.new("wire"),
                self.connection_id,
                audio_seq,
                {
                    "audio_seq": audio_seq,
                    "pts_ms": chunk.pts_ms,
                    "duration_ms": chunk.duration_ms,
                    "codec": "pcm_s16le",
                    "sample_rate_hz": 16000,
                    "channels": 1,
                    "payload_b64": base64.b64encode(chunk.data).decode("ascii"),
                    "sha256": sha256(chunk.data),
                    "playback_epoch": playback_epoch,
                },
                session_id=self.session_id,
                logical_ms=self.clock.now_ms(),
                epoch=playback_epoch,
            )
            send_task: asyncio.Future[Any] = asyncio.ensure_future(self.send(msg))
            invalidated: asyncio.Future[Any] = asyncio.create_task(
                self._playback_epoch_changed.wait(),
                name=f"voiceweave-playback-fence-{self.session_id}-{audio_seq}",
            )
            playback_waiters: set[asyncio.Future[Any]] = {send_task, invalidated}
            try:
                done, _ = await asyncio.wait(
                    playback_waiters,
                    timeout=self.runtime.config.playback_send_timeout_ms / 1000,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if invalidated in done and not send_task.done():
                    send_task.cancel()
                    await asyncio.gather(send_task, return_exceptions=True)
                    await self._apply(
                        "audio.dropped_stale",
                        {
                            "turn_id": turn_id,
                            "playback_epoch": playback_epoch,
                            "current_playback_epoch": self.state.playback_epoch,
                            "reason": "invalidated_during_send",
                        },
                        correlation_id=generation_id,
                        turn_id=turn_id,
                    )
                    continue
                if send_task not in done:
                    send_task.cancel()
                    await asyncio.gather(send_task, return_exceptions=True)
                    raise TimeoutError("transport writer exceeded configured deadline")
                await send_task
                if playback_epoch != self.state.playback_epoch:
                    await self._apply(
                        "audio.dropped_stale",
                        {
                            "turn_id": turn_id,
                            "playback_epoch": playback_epoch,
                            "current_playback_epoch": self.state.playback_epoch,
                            "reason": "invalidated_at_send_completion",
                        },
                        correlation_id=generation_id,
                        turn_id=turn_id,
                    )
                    continue
                await self._apply(
                    "audio.sent",
                    {
                        "audio_seq": audio_seq,
                        "duration_ms": chunk.duration_ms,
                        "playback_epoch": playback_epoch,
                    },
                    correlation_id=generation_id,
                    turn_id=turn_id,
                )
                self.metrics["max_playback_depth_ms"] = max(
                    self.metrics.get("max_playback_depth_ms", 0),
                    self.state.output.sent_ms - self.state.output.played_ms,
                )
                if "audio_first_sent_ms" not in self.metrics:
                    self._metric("audio_first_sent_ms", self.clock.now_ms())
            except Exception as exc:  # noqa: BLE001 - transport callback boundary
                await self._observe(
                    "provider.failure",
                    {
                        "provider": "transport",
                        "code": "writer_failed",
                        "detail": f"{type(exc).__name__}: {exc}",
                    },
                    correlation_id=generation_id,
                    turn_id=turn_id,
                )
                await self.suspend("writer_blocked")
                return
            finally:
                invalidated.cancel()
                await asyncio.gather(invalidated, return_exceptions=True)
        await self._observe(
            "effect.completed",
            {"effect": "tts.synthesize", "generation_id": generation_id},
            correlation_id=generation_id,
            turn_id=turn_id,
        )

    async def _send_ephemeral(self, type_: str, payload: dict[str, Any]) -> None:
        self.server_seq += 1
        await self.send(
            envelope(
                type_,
                self.ids.new("wire"),
                self.connection_id,
                self.server_seq,
                payload,
                session_id=self.session_id,
                logical_ms=self.clock.now_ms(),
                epoch=self.state.authority_epoch,
            )
        )

    async def _run_tool(
        self,
        turn_id: str,
        tool: str,
        arguments: dict[str, Any],
        authority_epoch: int,
        generation_id: str,
    ) -> None:
        if (
            tool not in {"lookup_delivery", "reschedule_delivery"}
            or len(json.dumps(arguments)) > 16 * 1024
            or authority_epoch != self.state.authority_epoch
            or self.state.owner != "AGENT"
        ):
            await self._observe(
                "provider.failure",
                {"provider": "tool_policy", "code": "tool_rejected", "tool": tool},
                correlation_id=generation_id,
                turn_id=turn_id,
            )
            return
        relevant_fact_names = {"order_id", "requested_date"}
        normalized = {
            "session_id": self.session_id,
            "operation": "delivery",
            "tool": tool,
            "arguments": arguments,
            "facts": {
                fact.name: fact.version
                for fact in self.state.facts
                if fact.name in relevant_fact_names
            },
        }
        key = sha256(json.dumps(normalized, sort_keys=True, separators=(",", ":")))
        arg_digest = digest(arguments)
        call_id = self.ids.new("call")
        existing = await self._submit("get_idempotency", tool, key, priority=0)
        if existing:
            if existing["argument_digest"] != arg_digest:
                await self.fail("tool_key_conflict")
                return
            await self._observe(
                "tool.deduplicated",
                {"call_id": call_id, "tool": tool, "idempotency_key": key},
                correlation_id=generation_id,
                turn_id=turn_id,
            )
            return
        await self._apply(
            "turn.phase_changed",
            {"phase": "WAITING_TOOL", "generation_id": generation_id},
            correlation_id=generation_id,
            turn_id=turn_id,
        )
        await self._apply(
            "tool.reserved",
            {
                "call_id": call_id,
                "tool": tool,
                "idempotency_key": key,
                "argument_digest": arg_digest,
                "turn_id": turn_id,
            },
            correlation_id=generation_id,
            turn_id=turn_id,
            reservation={
                "tool_name": tool,
                "idempotency_key": key,
                "call_id": call_id,
                "argument_digest": arg_digest,
            },
        )
        await self.control(
            "tool.status",
            {
                "call_id": call_id,
                "tool": tool,
                "status": "reserved",
                "outcome_certainty": "unknown",
            },
        )
        await self._apply(
            "tool.started",
            {"call_id": call_id, "provider_operation_id": None},
            correlation_id=generation_id,
            turn_id=turn_id,
        )
        await self.control(
            "tool.status",
            {"call_id": call_id, "tool": tool, "status": "running", "outcome_certainty": "unknown"},
        )
        async with self.tool_semaphore, self.runtime.tool_semaphore:
            self.runtime.active_tools += 1
            self.runtime.max_active_tools = max(
                self.runtime.max_active_tools, self.runtime.active_tools
            )
            try:
                if tool == "reschedule_delivery" and not self.runtime.config.unknown_tool:
                    self.tools.executions += 1
                    outcome = await self._submit("local_mutation", tool, arguments, key, priority=0)
                else:
                    outcome = await self.tools.execute(tool, arguments, key, CancelToken())
            finally:
                self.runtime.active_tools -= 1
        if outcome.status == "succeeded":
            await self._apply(
                "tool.succeeded",
                {
                    "call_id": call_id,
                    "result": json.dumps(outcome.result or {}, sort_keys=True),
                    "provider_operation_id": outcome.provider_operation_id,
                },
                correlation_id=generation_id,
                turn_id=turn_id,
            )
            if tool == "reschedule_delivery" and outcome.result:
                await self._apply(
                    "fact.confirmed",
                    {
                        "name": "applied_date",
                        "value": outcome.result.get("delivery_date", ""),
                        "source_event_id": self.ids.new("toolresult"),
                        "version": self.state.state_version + 1,
                    },
                    correlation_id=generation_id,
                    turn_id=turn_id,
                )
            await self.control(
                "tool.status",
                {
                    "call_id": call_id,
                    "tool": tool,
                    "status": "succeeded",
                    "outcome_certainty": "known",
                },
            )
        elif outcome.status == "unknown":
            await self._apply(
                "tool.unknown", {"call_id": call_id}, correlation_id=generation_id, turn_id=turn_id
            )
            await self.control(
                "tool.status",
                {
                    "call_id": call_id,
                    "tool": tool,
                    "status": "outcome_unknown",
                    "outcome_certainty": "unknown",
                },
            )
            await self.request_handoff("tool_outcome_unknown")
        else:
            await self._apply(
                "tool.failed",
                {"call_id": call_id, "result": json.dumps(outcome.result or {}, sort_keys=True)},
                correlation_id=generation_id,
                turn_id=turn_id,
            )
            await self.control(
                "tool.status",
                {
                    "call_id": call_id,
                    "tool": tool,
                    "status": "failed",
                    "outcome_certainty": "known",
                },
            )

    async def _ack(self, event: WireEnvelope) -> None:
        await self._apply(
            "audio.acknowledged",
            {
                "played_through_ms": event.payload.get("played_through_ms", 0),
                "last_audio_seq": event.payload.get("last_audio_seq", 0),
            },
            causation_id=event.event_id,
        )

    async def _clear_ack(self, event: WireEnvelope) -> None:
        await self._apply(
            "output.clear_acknowledged",
            {
                "clear_id": event.payload.get("clear_id"),
                "last_audio_seq_played": event.payload.get("last_audio_seq_played", 0),
            },
            causation_id=event.event_id,
        )

    async def suspend(self, reason: str) -> None:
        if not self._on_actor_task():
            await self._submit("suspend", reason, priority=0)
            return
        await self._suspend_direct(reason)

    async def transport_lost(self, connection_id: str, reason: str) -> bool:
        return bool(await self._submit("transport_lost", connection_id, reason, priority=0))

    async def _transport_lost_direct(self, connection_id: str, reason: str) -> bool:
        if self.connection_id != connection_id or self.state.lifecycle != "ACTIVE":
            await self._observe(
                "wire.rejected",
                {
                    "code": "stale_connection_close",
                    "received_connection_id": connection_id,
                    "bound_connection_id": self.connection_id,
                },
            )
            return False
        await self._suspend_direct(reason)
        return True

    async def _suspend_direct(self, reason: str) -> None:
        if self.state.lifecycle != "ACTIVE":
            return
        await self._apply("session.suspended", {"reason": reason}, connection_id=self.connection_id)
        self.resume_deadline_ms = self.clock.now_ms() + self.runtime.config.resume_window_ms
        self.runtime.store.set_resume_deadline(self.session_id, self.resume_deadline_ms)
        await self._apply("session.degraded", {"reason": reason})
        await self._observe("audio.audibility_unknown", {"reason": reason})
        old_playback_epoch = self.state.playback_epoch
        await self._apply(
            "playback.epoch_advanced",
            {
                "old_epoch": old_playback_epoch,
                "new_epoch": old_playback_epoch + 1,
                "reason": "transport_loss",
            },
        )
        clear_id = self.ids.new("clear")
        await self._apply(
            "output.clear_requested",
            {
                "clear_id": clear_id,
                "invalidated_epoch": old_playback_epoch,
                "new_epoch": self.state.playback_epoch,
                "reason": "transport_loss",
            },
        )
        invalidated_signal = self._playback_epoch_changed
        invalidated_signal.set()
        self._playback_epoch_changed = asyncio.Event()
        for token in self.cancel_tokens.values():
            token.cancel()
        await asyncio.sleep(0)
        if self._resume_timer:
            self._resume_timer.cancel()
        if isinstance(self.clock, RealClock):
            self._resume_timer = asyncio.create_task(
                self._resume_expiry(), name=f"voiceweave-resume-timer-{self.session_id}"
            )
            self._track(self._resume_timer)
        await self.control(
            "stream.degraded",
            {
                "reason": reason,
                "since_ms": self.clock.now_ms(),
                "policy": "resume_window",
                "queue_age_ms": 0,
            },
        )

    async def _resume_expiry(self) -> None:
        try:
            await asyncio.sleep((self.runtime.config.resume_window_ms + 1) / 1000)
            await self.check_resume_deadline()
        except asyncio.CancelledError:
            return

    async def check_resume_deadline(self) -> bool:
        return bool(await self._submit("resume_deadline", priority=0))

    async def _check_resume_deadline_direct(self) -> bool:
        if (
            self.state.lifecycle == "SUSPENDED"
            and self.resume_deadline_ms is not None
            and self.clock.now_ms() > self.resume_deadline_ms
        ):
            await self._end_unlocked("resume_timeout")
            return True
        return False

    async def resume(
        self,
        new_connection_id: str,
        token: str,
        last_server_ack: int,
        client_ack: int,
        send: SendCallback,
        input_format: dict[str, Any] | None = None,
        output_format: dict[str, Any] | None = None,
    ) -> bool:
        if not self._on_actor_task():
            return bool(
                await self._submit(
                    "resume",
                    new_connection_id,
                    token,
                    last_server_ack,
                    client_ack,
                    send,
                    input_format,
                    output_format,
                    priority=0,
                )
            )
        return await self._resume_direct(
            new_connection_id,
            token,
            last_server_ack,
            client_ack,
            send,
            input_format,
            output_format,
        )

    async def _resume_direct(
        self,
        new_connection_id: str,
        token: str,
        last_server_ack: int,
        client_ack: int,
        send: SendCallback,
        input_format: dict[str, Any] | None = None,
        output_format: dict[str, Any] | None = None,
    ) -> bool:
        def compatible(expected: dict[str, Any] | None, received: dict[str, Any] | None) -> bool:
            if expected is None or received is None:
                return False
            return all(
                expected.get(key) == received.get(key)
                for key in ("codec", "sample_rate_hz", "channels")
            )

        if (
            self.state.lifecycle != "SUSPENDED"
            or new_connection_id == self.connection_id
            or client_ack < self.state.last_client_seq
            or last_server_ack < self.state.last_server_seq
            or not compatible(self.input_format, input_format)
            or not compatible(self.output_format, output_format)
            or not self.runtime.store.validate_resume_token(
                self.session_id, self.runtime.token_hash(token), self.clock.now_ms()
            )
        ):
            return False
        if self._resume_timer:
            self._resume_timer.cancel()
            self._resume_timer = None
        self.connection_id = new_connection_id
        self.send = send
        await self._apply(
            "session.resumed",
            {
                "connection_id": new_connection_id,
                "server_ack": last_server_ack,
                "client_ack": client_ack,
            },
        )
        control_sync = self.control_sync()
        await self.control(
            "session.resumed",
            {
                "client_ack": self.state.last_client_seq,
                "server_seq": self.server_seq,
                "state_version": self.state.state_version,
                "playback_epoch": self.state.playback_epoch,
                "audio_disposition": "discarded_uncertain",
                "control_sync": control_sync,
            },
        )
        if self.state.output.pending_clear:
            await self.control("output.clear", self.state.output.pending_clear)
        return True

    def control_sync(self) -> dict[str, Any]:
        current = self.state.current_turn()
        return {
            "supersedes_through_server_seq": self.server_seq,
            "lifecycle": self.state.lifecycle,
            "health": self.state.health,
            "degradation_reasons": list(self.state.degradation_reasons),
            "owner": self.state.owner,
            "current_turn": {
                "turn_id": current.turn_id,
                "phase": current.phase,
                "authority_epoch": current.authority_epoch,
            }
            if current
            else None,
            "tools": [tool.to_dict() for tool in self.state.tools[-12:]],
            "older_tool_count": max(0, len(self.state.tools) - 12),
            "pending_clear": self.state.output.pending_clear,
            "handoff": self.state.handoff.to_dict() if self.state.handoff else None,
        }

    async def request_handoff(self, reason: str) -> None:
        if not self._on_actor_task():
            await self._submit("handoff", reason, priority=0)
            return
        await self._request_handoff_direct(reason)

    async def _request_handoff_direct(self, reason: str) -> None:
        if self.state.owner != "AGENT":
            return
        handoff_id = self.ids.new("hand")
        old_playback_epoch = self.state.playback_epoch
        summary = build_summary(
            self.state,
            handoff_id=handoff_id,
            reason=reason,
            trace_cursor=self.runtime.trace_cursor(self.session_id),
            state_digest=self.state.digest(self.runtime.config.privacy),
        )
        await self._apply(
            "handoff.requested", {"handoff_id": handoff_id, "reason": reason, "summary": summary}
        )
        clear_id = self.ids.new("clear")
        await self._apply(
            "output.clear_requested",
            {
                "clear_id": clear_id,
                "invalidated_epoch": old_playback_epoch,
                "new_epoch": self.state.playback_epoch,
                "reason": "handoff",
            },
        )
        invalidated_signal = self._playback_epoch_changed
        invalidated_signal.set()
        self._playback_epoch_changed = asyncio.Event()
        for token in self.cancel_tokens.values():
            token.cancel()
        await self.control(
            "output.clear",
            {
                "clear_id": clear_id,
                "invalidated_epoch": old_playback_epoch,
                "new_epoch": self.state.playback_epoch,
                "reason": "handoff",
            },
        )
        await self.control(
            "handoff.ready",
            {
                "handoff_id": handoff_id,
                "reason": reason,
                "summary": summary,
                "authority_epoch": self.state.authority_epoch,
            },
        )

    async def accept_handoff(self, operator_id: str, handoff_id: str, summary_version: int) -> bool:
        if not self._on_actor_task():
            return bool(
                await self._submit(
                    "accept_handoff",
                    operator_id,
                    handoff_id,
                    summary_version,
                    priority=0,
                )
            )
        return await self._accept_handoff_direct(operator_id, handoff_id, summary_version)

    async def _accept_handoff_direct(
        self, operator_id: str, handoff_id: str, summary_version: int
    ) -> bool:
        if (
            not self.state.handoff
            or self.state.handoff.handoff_id != handoff_id
            or self.state.handoff.summary_version != summary_version
        ):
            return False
        await self._apply(
            "handoff.accepted", {"handoff_id": handoff_id, "operator_id": operator_id}
        )
        await self.control(
            "handoff.accepted",
            {
                "handoff_id": handoff_id,
                "operator_id": operator_id,
                "authority_epoch": self.state.authority_epoch,
            },
        )
        return True

    async def _end_unlocked(self, reason: str) -> None:
        if self.state.lifecycle in {"CLOSED", "FAILED"}:
            return
        await self._apply("session.terminating", {"reason": reason})
        for token in self.cancel_tokens.values():
            token.cancel()
        for task in list(self.children):
            if task is not asyncio.current_task():
                task.cancel()
        await self._apply("session.closed", {"reason": reason})
        await self.control(
            "session.ended",
            {
                "reason": reason,
                "final_state": self.state.lifecycle,
                "trace_cursor": self.runtime.trace_cursor(self.session_id),
                "state_digest": self.state.digest(self.runtime.config.privacy),
            },
        )

    async def end(self, reason: str) -> None:
        if not self._on_actor_task():
            await self._submit("end", reason, priority=0)
            pending = [task for task in self.children if task is not self._resume_timer]
            if pending:
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*pending, return_exceptions=True), timeout=0.5
                    )
                except asyncio.TimeoutError:
                    self.metrics["noncooperative_tasks"] = sum(not task.done() for task in pending)
            return
        await self._end_unlocked(reason)

    async def fail(self, reason: str) -> None:
        if not self._on_actor_task():
            await self._submit("fail", reason, priority=0)
            return
        await self._fail_direct(reason)

    async def _fail_direct(self, reason: str) -> None:
        if self.state.lifecycle in {"CLOSED", "FAILED"}:
            return
        for token in self.cancel_tokens.values():
            token.cancel()
        await self._apply("session.failed", {"reason": reason})
        await self.control(
            "error",
            {
                "code": reason,
                "scope": "session",
                "retryable": False,
                "message": "session failed closed",
            },
        )


class Runtime:
    def __init__(
        self,
        db_path: str | Path,
        *,
        seed: int | None = None,
        clock: Clock | None = None,
        config: RuntimeConfig | None = None,
    ):
        self.clock = clock or RealClock()
        self.ids = IdSource(seed)
        self.config = config or RuntimeConfig()
        self.store = TraceStore(db_path, privacy=self.config.privacy)
        self.sessions: dict[str, SessionActor] = {}
        self.tool_semaphore = asyncio.Semaphore(8)
        self.active_tools = 0
        self.max_active_tools = 0
        self.fixtures = (
            UtteranceFixture("friday", "Move order 31415 to Friday.", pcm_fixture("friday")),
            UtteranceFixture("monday", "Actually, Monday.", pcm_fixture("monday")),
            UtteranceFixture("lookup", "Check order 31415.", pcm_fixture("lookup")),
        )
        self.server_secret = self.config.server_secret or secrets.token_bytes(32)

    def token_hash(self, token: str) -> str:
        return hmac.new(self.server_secret, token.encode("utf-8"), hashlib.sha256).hexdigest()

    def trace_cursor(self, session_id: str) -> int:
        return self.store.trace_cursor(session_id)

    async def start_session(
        self, connection_id: str, send: SendCallback, *, metadata: dict[str, Any] | None = None
    ) -> SessionActor:
        session_id = self.ids.new("ses")
        token = self.ids.token()
        state = SessionState(session_id)
        self.store.create_session(
            session_id,
            self.token_hash(token),
            self.clock.now_ms() + self.config.resume_window_ms,
            state,
        )
        actor = SessionActor(self, session_id, token, state, connection_id, send)
        self.sessions[session_id] = actor
        await actor.start()
        await actor._apply("session.created", {"session_id": session_id})
        await actor._apply("session.activated", {"connection_id": connection_id})
        await actor.control(
            "session.started",
            {
                "session_id": session_id,
                "resume_token": token,
                "client_ack": 0,
                "server_seq": actor.server_seq,
                "limits": {"max_playback_ms": self.config.max_playback_ms},
                "formats": {"input": "pcm_s16le/16000/1", "output": "pcm_s16le/16000/1"},
            },
        )
        await actor._observe(
            "provider.request", {"provider": "fixture_stt", "capability": "streaming"}
        )
        return actor

    async def resume_session(
        self,
        session_id: str,
        connection_id: str,
        token: str,
        last_server_ack: int,
        client_ack: int,
        send: SendCallback,
        input_format: dict[str, Any] | None = None,
        output_format: dict[str, Any] | None = None,
    ) -> SessionActor | None:
        actor = self.sessions.get(session_id)
        if actor and await actor.resume(
            connection_id,
            token,
            last_server_ack,
            client_ack,
            send,
            input_format,
            output_format,
        ):
            return actor
        return None

    async def shutdown(self) -> None:
        for actor in list(self.sessions.values()):
            if actor.state.lifecycle not in {"CLOSED", "FAILED"}:
                await actor.end("runtime_shutdown")
            await actor.stop()
        self.store.close()
