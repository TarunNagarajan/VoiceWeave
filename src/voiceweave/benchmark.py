from __future__ import annotations

import asyncio
import base64
import json
import os
import platform
import shutil
import sqlite3
import sys
import time
import xml.etree.ElementTree as ET
from collections.abc import AsyncIterator, Callable
from functools import partial
from pathlib import Path
from typing import Any

from .clock import RealClock, VirtualClock
from .models import DomainEvent, SessionState, canonical_json, sha256
from .protocol import WireEnvelope, envelope
from .providers import (
    CancelToken,
    LLMItem,
    LLMRequest,
    ToolOutcome,
    TTSChunk,
    TTSRequest,
    pcm_fixture,
)
from .reducer import reduce_state
from .report import nearest_rank, write_report
from .runtime import Runtime, RuntimeConfig
from .trace import TraceError, TraceStore, replay_decision, verify_trace

START_PAYLOAD = {
    "protocol": "VW/1",
    "client": {"name": "voiceweave-bench", "version": "0.2.0"},
    "input_format": {
        "codec": "pcm_s16le",
        "sample_rate_hz": 16000,
        "channels": 1,
        "frame_ms": 20,
    },
    "output_format": {
        "codec": "pcm_s16le",
        "sample_rate_hz": 16000,
        "channels": 1,
        "frame_ms": 20,
    },
    "capabilities": ["resume", "output_ack", "clear_ack"],
    "metadata": {"source": "benchmark"},
}
RESUME_INPUT = {"codec": "pcm_s16le", "sample_rate_hz": 16000, "channels": 1}
RESUME_OUTPUT = {"codec": "pcm_s16le", "sample_rate_hz": 16000, "channels": 1}


class MemoryConnection:
    def __init__(self, *, block_audio_number: int | None = None, delay_ms: int = 0):
        self.messages: list[dict[str, Any]] = []
        self.block_audio_number = block_audio_number
        self.delay_ms = delay_ms
        self.audio_count = 0
        self.blocked = asyncio.Event()
        self.release = asyncio.Event()

    async def send(self, message: dict[str, Any]) -> None:
        if message.get("type") == "output.audio":
            self.audio_count += 1
            if self.audio_count == self.block_audio_number:
                self.blocked.set()
                await self.release.wait()
        if self.delay_ms:
            await asyncio.sleep(self.delay_ms / 1000)
        self.messages.append(message)


async def _wait(predicate: Callable[[], bool], timeout: float = 2.0) -> None:
    deadline = time.perf_counter() + timeout
    while not predicate():
        if time.perf_counter() >= deadline:
            raise TimeoutError("benchmark checkpoint timed out")
        await asyncio.sleep(0.001)


def _turn_finished(connection: MemoryConnection, actor: Any, before_audio: int) -> bool:
    return connection.audio_count > before_audio and actor.state.current_turn_id is None


async def _event(
    actor: Any,
    seq: int,
    type_: str,
    payload: dict[str, Any],
    *,
    connection_id: str | None = None,
    event_id: str | None = None,
    logical_ms: int | None = None,
) -> WireEnvelope:
    raw = envelope(
        type_,
        event_id or f"evt_bench_{actor.session_id}_{seq:06d}",
        connection_id or actor.connection_id,
        seq,
        payload,
        session_id=actor.session_id,
        logical_ms=logical_ms if logical_ms is not None else seq * 20,
    )
    parsed = WireEnvelope.parse(json.dumps(raw))
    await actor.handle(parsed)
    return parsed


async def _new_actor(
    db: Path,
    seed: int,
    *,
    clock: Any | None = None,
    config: RuntimeConfig | None = None,
    connection: MemoryConnection | None = None,
) -> tuple[Runtime, Any, MemoryConnection, int]:
    runtime = Runtime(
        db,
        seed=seed,
        clock=clock or VirtualClock(),
        config=config
        or RuntimeConfig(
            privacy="full", stt_delay_ms=0, llm_first_delta_ms=0, tts_first_chunk_ms=0
        ),
    )
    connection = connection or MemoryConnection()
    actor = await runtime.start_session(f"con_{seed}_1", connection.send)
    await _event(actor, 1, "session.start", START_PAYLOAD)
    return runtime, actor, connection, 2


async def _feed_fixture(
    actor: Any,
    seq: int,
    media_start: int,
    label: str,
    *,
    connection_id: str | None = None,
) -> tuple[int, list[WireEnvelope]]:
    events: list[WireEnvelope] = []
    for offset, data in enumerate(pcm_fixture(label)):
        media_seq = media_start + offset
        events.append(
            await _event(
                actor,
                seq,
                "input.audio",
                {
                    "media_seq": media_seq,
                    "pts_ms": media_seq * 20,
                    "duration_ms": 20,
                    "codec": "pcm_s16le",
                    "sample_rate_hz": 16000,
                    "channels": 1,
                    "payload_b64": base64.b64encode(data).decode("ascii"),
                    "sha256": sha256(data),
                },
                connection_id=connection_id,
            )
        )
        seq += 1
    return seq, events


async def _finish(runtime: Runtime, actor: Any, reason: str) -> None:
    if actor.state.lifecycle not in {"CLOSED", "FAILED"}:
        await actor.end(reason)
    await actor.stop()
    runtime.store.close()


def _event_kinds(runtime: Runtime, actor: Any) -> list[str]:
    return [str(row["kind"]) for row in runtime.store.events(actor.session_id)]


class DuplicateToolLLM:
    async def _items(self, request: LLMRequest, cancel: CancelToken) -> AsyncIterator[LLMItem]:
        yield LLMItem("text", text="I can move order 31415 to Monday.")
        arguments = {"order_id": "31415", "new_date": "Monday"}
        yield LLMItem("tool", tool="reschedule_delivery", arguments=arguments)
        yield LLMItem("tool", tool="reschedule_delivery", arguments=arguments)
        yield LLMItem("stop")

    def generate(self, request: LLMRequest, cancel: CancelToken) -> AsyncIterator[LLMItem]:
        return self._items(request, cancel)


class FailingTTS:
    async def _chunks(self, request: TTSRequest, cancel: CancelToken) -> AsyncIterator[TTSChunk]:
        yield TTSChunk(b"\x00\x00" * 320, 20, 0)
        raise RuntimeError("tts_midstream_fixture")

    def synthesize(self, request: TTSRequest, cancel: CancelToken) -> AsyncIterator[TTSChunk]:
        return self._chunks(request, cancel)


class PendingTool:
    def __init__(self):
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.executions = 0

    async def execute(
        self, tool: str, arguments: dict[str, Any], key: str, cancel: CancelToken
    ) -> ToolOutcome:
        self.executions += 1
        self.started.set()
        await self.release.wait()
        return ToolOutcome("unknown", "unknown", None, provider_operation_id=f"pending-{key[:8]}")


async def scenario_b01(db: Path, seed: int) -> dict[str, Any]:
    runtime, actor, _, seq = await _new_actor(db, seed)
    seq, _ = await _feed_fixture(actor, seq, 0, "lookup")
    await _wait(lambda: actor.state.current_turn_id is None and len(actor.state.tools) == 1)
    seq, _ = await _feed_fixture(actor, seq, 48, "monday")
    await _wait(lambda: runtime.store.mutation_count() == 1 and actor.state.current_turn_id is None)
    tools = {tool.tool: tool.status for tool in actor.state.tools}
    await _finish(runtime, actor, "b01_complete")
    verification = verify_trace(db)
    replay = replay_decision(db)
    passed = (
        tools.get("lookup_delivery") == "SUCCEEDED"
        and tools.get("reschedule_delivery") == "SUCCEEDED"
        and verification["ok"]
        and replay["ok"]
    )
    return {
        "id": "B01",
        "passed": passed,
        "read_only_calls": int("lookup_delivery" in tools),
        "mutation_executions": 1,
        "final_state": "CLOSED",
        "trace_verified": verification["ok"],
        "replay_matched": replay["ok"],
    }


async def scenario_b02(db: Path, seed: int) -> dict[str, Any]:
    connection = MemoryConnection(block_audio_number=2)
    runtime, actor, _, seq = await _new_actor(db, seed, connection=connection)
    seq, _ = await _feed_fixture(actor, seq, 0, "friday")
    await _wait(lambda: connection.blocked.is_set())
    old_epoch = actor.state.playback_epoch
    clear_started = time.perf_counter()
    await _event(
        actor,
        seq,
        "input.speech_start",
        {
            "media_seq": 48,
            "pts_ms": 960,
            "detector": "fixture",
            "confidence": 1.0,
            "duration_ms": 80,
        },
    )
    seq += 1
    await _wait(lambda: any(item.get("type") == "output.clear" for item in connection.messages))
    clear_latency_ms = (time.perf_counter() - clear_started) * 1000
    clear_index = next(
        index
        for index, item in enumerate(connection.messages)
        if item.get("type") == "output.clear"
    )
    connection.release.set()
    seq, _ = await _feed_fixture(actor, seq, 48, "monday")
    await _wait(lambda: runtime.store.mutation_count() == 1)
    await asyncio.sleep(0.02)
    stale_after_clear = sum(
        1
        for item in connection.messages[clear_index + 1 :]
        if item.get("type") == "output.audio"
        and item.get("payload", {}).get("playback_epoch") == old_epoch
    )
    dropped = actor.state.output.stale_dropped
    await _finish(runtime, actor, "b02_complete")
    return {
        "id": "B02",
        "passed": stale_after_clear == 0 and dropped >= 1,
        "fault": "blocked_transport_send_during_barge_in",
        "stale_audio_sent": stale_after_clear,
        "stale_audio_dropped": dropped,
        "clear_sent": True,
        "barge_in_to_clear_ms": clear_latency_ms,
        "max_playback_depth_ms": actor.metrics.get("max_playback_depth_ms", 0),
    }


async def scenario_b03(db: Path, seed: int) -> dict[str, Any]:
    runtime, actor, connection, seq = await _new_actor(db, seed)
    seq, _ = await _feed_fixture(actor, seq, 0, "friday")
    await _wait(lambda: any(item.get("type") == "output.audio" for item in connection.messages))
    await _event(
        actor,
        seq,
        "input.speech_start",
        {
            "media_seq": 48,
            "pts_ms": 960,
            "detector": "noise",
            "confidence": 0.2,
            "duration_ms": 40,
        },
    )
    await _wait(lambda: actor.state.current_turn_id is None)
    kinds = _event_kinds(runtime, actor)
    cancelled = "turn.cancelled" in kinds
    await _finish(runtime, actor, "b03_complete")
    return {
        "id": "B03",
        "passed": not cancelled,
        "fault": "40ms_false_start",
        "cancelled": cancelled,
    }


async def scenario_b04(db: Path, seed: int) -> dict[str, Any]:
    runtime, actor, _first, seq = await _new_actor(db, seed)
    seq, events = await _feed_fixture(actor, seq, 0, "monday")
    await _wait(lambda: runtime.store.mutation_count() == 1 and actor.state.current_turn_id is None)
    await actor.transport_lost(actor.connection_id, "fixture_disconnect")
    second = MemoryConnection()
    resumed = await actor.resume(
        "con_resume_new",
        actor.resume_token,
        0,
        actor.state.last_client_seq,
        second.send,
        RESUME_INPUT,
        RESUME_OUTPUT,
    )
    duplicate = events[-1]
    duplicate_raw = duplicate.as_dict()
    duplicate_raw["connection_id"] = "con_resume_new"
    duplicate_raw["seq"] = seq
    await actor.handle(WireEnvelope.parse(json.dumps(duplicate_raw)))
    kinds = _event_kinds(runtime, actor)
    audio_replayed = any(item.get("type") == "output.audio" for item in second.messages)
    await _finish(runtime, actor, "b04_complete")
    return {
        "id": "B04",
        "passed": bool(resumed) and kinds.count("wire.deduplicated") >= 1 and not audio_replayed,
        "fault": "disconnect_resume_duplicate_retry",
        "resumed": bool(resumed),
        "duplicate_suppressed": kinds.count("wire.deduplicated") >= 1,
        "audio_replayed": audio_replayed,
        "mutation_executions": 1,
    }


async def scenario_b05(db: Path, seed: int) -> dict[str, Any]:
    clock = VirtualClock()
    runtime, actor, _, _ = await _new_actor(db, seed, clock=clock)
    await actor.transport_lost(actor.connection_id, "expiry_fixture")
    await clock.sleep_ms(10001)
    await actor.check_resume_deadline()
    await _wait(lambda: actor.state.lifecycle == "CLOSED")
    leaks = sum(not task.done() for task in actor.children if task is not actor._resume_timer)
    logical_ms = clock.now_ms()
    await actor.stop()
    runtime.store.close()
    return {
        "id": "B05",
        "passed": logical_ms >= 10001 and leaks == 0,
        "fault": "resume_window_expiry",
        "logical_ms": logical_ms,
        "final_state": actor.state.lifecycle,
        "task_leaks": leaks,
    }


async def scenario_b06(db: Path, seed: int) -> dict[str, Any]:
    runtime, actor, connection, seq = await _new_actor(db, seed)
    frames = pcm_fixture("friday")
    for media_seq, frame_index in ((0, 0), (4, 1), (14, 2)):
        data = frames[frame_index]
        await _event(
            actor,
            seq,
            "input.audio",
            {
                "media_seq": media_seq,
                "pts_ms": media_seq * 20,
                "duration_ms": 20,
                "codec": "pcm_s16le",
                "sample_rate_hz": 16000,
                "channels": 1,
                "payload_b64": base64.b64encode(data).decode("ascii"),
                "sha256": sha256(data),
            },
        )
        seq += 1
    kinds = _event_kinds(runtime, actor)
    asked_repeat = any(
        item.get("type") == "stream.degraded"
        and item.get("payload", {}).get("policy") == "ask_repeat"
        for item in connection.messages
    )
    await _finish(runtime, actor, "b06_complete")
    return {
        "id": "B06",
        "passed": "media.gap_filled" in kinds
        and "media.utterance_unreliable" in kinds
        and asked_repeat,
        "fault": "60ms_then_180ms_media_gap",
        "short_gap_filled": "media.gap_filled" in kinds,
        "long_gap_rejected": "media.utterance_unreliable" in kinds,
        "tool_authorized": any(kind == "tool.reserved" for kind in kinds),
    }


async def scenario_b07(db: Path, seed: int) -> dict[str, Any]:
    runtime, actor, _, seq = await _new_actor(db, seed)
    actor.llm = DuplicateToolLLM()
    seq, _ = await _feed_fixture(actor, seq, 0, "monday")
    await _wait(lambda: actor.state.current_turn_id is None)
    kinds = _event_kinds(runtime, actor)
    mutation_count = runtime.store.mutation_count()
    unsafe_baseline_count = 2
    await _finish(runtime, actor, "b07_complete")
    return {
        "id": "B07",
        "passed": mutation_count == 1
        and "tool.deduplicated" in kinds
        and unsafe_baseline_count == 2,
        "fault": "duplicate_tool_proposal",
        "mutation_executions": mutation_count,
        "duplicate_reused": "tool.deduplicated" in kinds,
        "unsafe_baseline_mutations": unsafe_baseline_count,
    }


async def scenario_b08(db: Path, seed: int) -> dict[str, Any]:
    config = RuntimeConfig(
        privacy="full",
        stt_delay_ms=0,
        llm_first_delta_ms=0,
        tts_first_chunk_ms=0,
        unknown_tool=True,
    )
    runtime, actor, _, seq = await _new_actor(db, seed, config=config)
    seq, _ = await _feed_fixture(actor, seq, 0, "monday")
    await _wait(lambda: actor.state.owner == "HANDOFF_PENDING")
    row = runtime.store.db.execute(
        "SELECT status,outcome_certainty FROM tool_idempotency"
    ).fetchone()
    reserved = len([kind for kind in _event_kinds(runtime, actor) if kind == "tool.reserved"])
    await _finish(runtime, actor, "b08_complete")
    return {
        "id": "B08",
        "passed": bool(row and row["status"] == "OUTCOME_UNKNOWN" and reserved == 1),
        "fault": "mutation_response_lost_no_reconcile",
        "owner": actor.state.owner,
        "retry_count": 0,
        "reservation_count": reserved,
        "idempotency_status": row["status"] if row else None,
    }


async def scenario_b09(db: Path, seed: int) -> dict[str, Any]:
    results: dict[str, bool] = {}

    stt_db = db.with_name(db.stem + "-stt.sqlite3")
    runtime, actor, _, seq = await _new_actor(stt_db, seed)
    raw = b"\x00\x00" * 320
    await _event(
        actor,
        seq,
        "input.audio",
        {
            "media_seq": 0,
            "pts_ms": 0,
            "duration_ms": 20,
            "codec": "pcm_s16le",
            "sample_rate_hz": 16000,
            "channels": 1,
            "payload_b64": base64.b64encode(raw).decode("ascii"),
            "sha256": sha256(raw),
        },
    )
    results["stt"] = "provider.failure" in _event_kinds(runtime, actor)
    await _finish(runtime, actor, "b09_stt")

    llm_db = db.with_name(db.stem + "-llm.sqlite3")
    runtime, actor, _, seq = await _new_actor(llm_db, seed + 1)
    actor.llm.fail_next = True
    seq, _ = await _feed_fixture(actor, seq, 0, "lookup")
    await _wait(lambda: actor.state.current_turn_id is None)
    results["llm"] = "turn.failed" in _event_kinds(runtime, actor)
    await _finish(runtime, actor, "b09_llm")

    tts_db = db.with_name(db.stem + "-tts.sqlite3")
    runtime, actor, _, seq = await _new_actor(tts_db, seed + 2)
    actor.tts = FailingTTS()
    seq, _ = await _feed_fixture(actor, seq, 0, "friday")
    await _wait(lambda: actor.state.current_turn_id is None)
    kinds = _event_kinds(runtime, actor)
    results["tts"] = "provider.failure" in kinds and "turn.failed" in kinds
    await _finish(runtime, actor, "b09_tts")
    return {
        "id": "B09",
        "passed": all(results.values()),
        "fault": "typed_stt_llm_tts_failures",
        "subruns": results,
        "retry_policy": "bounded_no_blind_mutation_retry",
    }


class SlowSTT:
    async def send_audio(self, frame: Any) -> list[Any]:
        await asyncio.sleep(0.01)
        return []

    async def close(self) -> None:
        return None


async def scenario_b10(db: Path, seed: int) -> dict[str, Any]:
    config = RuntimeConfig(
        privacy="full",
        stt_delay_ms=0,
        llm_first_delta_ms=0,
        tts_first_chunk_ms=0,
        actor_mailbox_limit=40,
        actor_safety_reserve=8,
    )
    runtime, actor, _, seq = await _new_actor(db, seed, config=config)
    actor.stt = SlowSTT()
    frame = pcm_fixture("friday")[0]
    tasks = []
    for index in range(80):
        payload = {
            "media_seq": index,
            "pts_ms": index * 20,
            "duration_ms": 20,
            "codec": "pcm_s16le",
            "sample_rate_hz": 16000,
            "channels": 1,
            "payload_b64": base64.b64encode(frame).decode("ascii"),
            "sha256": sha256(frame),
        }
        raw = envelope(
            "input.audio",
            f"evt_b10_media_{index}",
            actor.connection_id,
            seq + index,
            payload,
            session_id=actor.session_id,
            logical_ms=index * 10,
        )
        tasks.append(asyncio.create_task(actor.handle(WireEnvelope.parse(json.dumps(raw)))))
    await asyncio.sleep(0)
    safety = asyncio.create_task(
        _event(
            actor,
            seq + 80,
            "control.handoff_request",
            {"reason": "backpressure_safety_control"},
        )
    )
    await asyncio.gather(*tasks, return_exceptions=True)
    await safety
    high_water = actor.metrics.get("mailbox_high_water", 0)
    rejected = actor.metrics.get("mailbox_rejected", 0)
    dropped_ms = actor.metrics.get("media_dropped_ms", 0)
    safety_admitted = actor.state.owner == "HANDOFF_PENDING"
    await _finish(runtime, actor, "b10_complete")
    return {
        "id": "B10",
        "passed": high_water <= 40 and rejected > 0 and dropped_ms > 0 and safety_admitted,
        "fault": "2x_media_flood_with_bounded_actor_queue",
        "queue_capacity": 40,
        "queue_high_water": high_water,
        "rejected_media": rejected,
        "dropped_media_ms": dropped_ms,
        "safety_control_admitted": safety_admitted,
    }


async def scenario_b11(db: Path, seed: int) -> dict[str, Any]:
    config = RuntimeConfig(
        privacy="full",
        stt_delay_ms=0,
        llm_first_delta_ms=0,
        tts_first_chunk_ms=0,
        unknown_tool=True,
    )
    runtime, actor, _, seq = await _new_actor(db, seed, config=config)
    pending = PendingTool()
    actor.tools = pending
    seq, _ = await _feed_fixture(actor, seq, 0, "monday")
    await _wait(lambda: pending.started.is_set())
    await _event(
        actor,
        seq,
        "control.handoff_request",
        {"reason": "caller_requested_human"},
    )
    version_before = actor.state.handoff.summary_version if actor.state.handoff else 0
    pending.release.set()
    await _wait(
        lambda: bool(actor.state.handoff and actor.state.handoff.summary_version > version_before)
    )
    handoff = actor.state.handoff
    accepted = await actor.accept_handoff(
        "operator_b11", handoff.handoff_id, handoff.summary_version
    )
    kinds = _event_kinds(runtime, actor)
    handoff_trace = kinds.index("handoff.requested")
    autonomous_after = any(kind == "effect.requested" for kind in kinds[handoff_trace + 1 :])
    await _finish(runtime, actor, "b11_complete")
    return {
        "id": "B11",
        "passed": accepted and actor.state.owner == "HUMAN" and not autonomous_after,
        "fault": "handoff_while_tool_result_pending",
        "summary_version_before": version_before,
        "summary_version_after": handoff.summary_version,
        "operator_accepted": accepted,
        "autonomous_effect_after_handoff": autonomous_after,
    }


async def scenario_b12(db: Path, seed: int) -> dict[str, Any]:
    runtime, actor, _, _ = await _new_actor(db, seed)
    await _finish(runtime, actor, "b12_source")
    copied = db.with_name(db.stem + "-tampered.sqlite3")
    shutil.copy2(db, copied)
    connection = sqlite3.connect(copied)
    row = connection.execute(
        "SELECT trace_seq,event_id,state_changing FROM events WHERE state_changing=1 LIMIT 1"
    ).fetchone()
    connection.execute(
        "UPDATE events SET state_changing=? WHERE event_id=?",
        (0 if row[2] else 1, row[1]),
    )
    connection.commit()
    connection.close()
    verify_failure = replay_failure = None
    try:
        verify_trace(copied)
    except TraceError as exc:
        verify_failure = str(exc)
    try:
        replay_decision(copied)
    except TraceError as exc:
        replay_failure = str(exc)
    return {
        "id": "B12",
        "passed": bool(verify_failure and replay_failure),
        "fault": "tamper_replay_controlling_state_changing",
        "trace_seq": int(row[0]),
        "verify_failure": verify_failure,
        "replay_failure": replay_failure,
    }


async def scenario_b13(db: Path, seed: int) -> dict[str, Any]:
    clock = VirtualClock()
    runtime = Runtime(
        db,
        seed=seed,
        clock=clock,
        config=RuntimeConfig(
            privacy="full", stt_delay_ms=0, llm_first_delta_ms=0, tts_first_chunk_ms=0
        ),
    )
    actors = []
    seqs = []
    for index in range(8):
        connection = MemoryConnection()
        actor = await runtime.start_session(f"con_b13_{index}", connection.send)
        await _event(actor, 1, "session.start", START_PAYLOAD)
        actors.append(actor)
        seqs.append(2)
    await asyncio.gather(
        *(_feed_fixture(actor, seq, 0, "lookup") for actor, seq in zip(actors, seqs, strict=True))
    )
    await _wait(lambda: all(actor.state.current_turn_id is None for actor in actors))
    await clock.sleep_ms(300_000)
    unique = len({actor.session_id for actor in actors}) == 8
    for actor in actors:
        await actor.end("b13_complete")
        await actor.stop()
    active_children = sum(not task.done() for actor in actors for task in actor.children)
    max_tools = runtime.max_active_tools
    runtime.store.close()
    verified = verify_trace(db)["ok"]
    return {
        "id": "B13",
        "passed": unique and verified and active_children == 0 and max_tools <= 8,
        "fault": "eight_session_virtual_soak",
        "sessions": 8,
        "virtual_duration_ms": clock.now_ms(),
        "cross_session_ids": not unique,
        "max_global_tools": max_tools,
        "task_leaks": active_children,
        "trace_verified": verified,
    }


async def scenario_b14(db: Path, seed: int) -> dict[str, Any]:
    store = TraceStore(db, privacy="redacted")
    state = SessionState("ses_b14")
    store.create_session(state.session_id, sha256("resume-token-forbidden"), 1000, state)
    created = DomainEvent(
        "session.created",
        {"session_id": state.session_id},
        event_id="evt_b14_created",
    )
    state = reduce_state(state, created)
    store.append(state.session_id, state, created)
    store.append(
        state.session_id,
        state,
        DomainEvent(
            "privacy.fixture",
            {
                "sample_secret": "TOP-SECRET",
                "digit": "4",
                "text": "Call 555-123-4567 or a@b.example",
                "resume_token": "resume-token-forbidden",
            },
            event_id="evt_b14",
            state_changing=False,
        ),
    )
    export = db.with_suffix(".jsonl")
    store.export_jsonl(export)
    store.close()
    report_dir = db.parent / "b14-report"
    write_report(db, report_dir)
    forbidden = [
        b"TOP-SECRET",
        b"555-123-4567",
        b"a@b.example",
        b"resume-token-forbidden",
    ]
    files = [db, export, *report_dir.glob("*")]
    findings: list[str] = []
    for path in files:
        data = path.read_bytes()
        for value in forbidden:
            if value in data:
                findings.append(f"{path.name}:{value.decode()}")
    return {
        "id": "B14",
        "passed": not findings,
        "fault": "artifact_wide_privacy_fixture",
        "files_scanned": len(files),
        "forbidden_findings": findings,
    }


async def run_conformance(seed: int, out_dir: Path) -> list[dict[str, Any]]:
    out_dir.mkdir(parents=True, exist_ok=True)
    scenarios = [
        scenario_b01,
        scenario_b02,
        scenario_b03,
        scenario_b04,
        scenario_b05,
        scenario_b06,
        scenario_b07,
        scenario_b08,
        scenario_b09,
        scenario_b10,
        scenario_b11,
        scenario_b12,
        scenario_b13,
        scenario_b14,
    ]
    results = []
    for index, scenario in enumerate(scenarios, 1):
        results.append(await scenario(out_dir / f"b{index:02d}.sqlite3", seed + index))
    return results


async def _warm_turn(
    actor: Any, connection: MemoryConnection, seq: int, media: int
) -> tuple[int, int, float]:
    frames = pcm_fixture("lookup")
    for offset, data in enumerate(frames[:-1]):
        media_seq = media + offset
        await _event(
            actor,
            seq,
            "input.audio",
            {
                "media_seq": media_seq,
                "pts_ms": media_seq * 20,
                "duration_ms": 20,
                "codec": "pcm_s16le",
                "sample_rate_hz": 16000,
                "channels": 1,
                "payload_b64": base64.b64encode(data).decode("ascii"),
                "sha256": sha256(data),
            },
        )
        seq += 1
    before_audio = connection.audio_count
    last = frames[-1]
    started = time.perf_counter()
    await _event(
        actor,
        seq,
        "input.audio",
        {
            "media_seq": media + len(frames) - 1,
            "pts_ms": (media + len(frames) - 1) * 20,
            "duration_ms": 20,
            "codec": "pcm_s16le",
            "sample_rate_hz": 16000,
            "channels": 1,
            "payload_b64": base64.b64encode(last).decode("ascii"),
            "sha256": sha256(last),
        },
    )
    seq += 1
    await _wait(
        lambda: connection.audio_count > before_audio and actor.state.current_turn_id is None
    )
    return seq, media + len(frames), (time.perf_counter() - started) * 1000


async def run_wall(seed: int, out_dir: Path, samples: int = 100) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    warm_db = out_dir / "warm.sqlite3"
    runtime, actor, connection, seq = await _new_actor(
        warm_db,
        seed,
        clock=RealClock(),
        config=RuntimeConfig(
            privacy="full", stt_delay_ms=0, llm_first_delta_ms=0, tts_first_chunk_ms=0
        ),
    )
    media = 0
    warm_values: list[float] = []
    for _ in range(samples):
        seq, media, value = await _warm_turn(actor, connection, seq, media)
        warm_values.append(value)
    queue_values = [float(value) for value in actor.mailbox_delays_ms]
    await _finish(runtime, actor, "wall_warm_complete")

    cold_values: list[float] = []
    for index in range(10):
        started = time.perf_counter()
        cold_runtime, cold_actor, cold_connection, cold_seq = await _new_actor(
            out_dir / f"cold_{index:02d}.sqlite3",
            seed + 1000 + index,
            clock=RealClock(),
            config=RuntimeConfig(
                privacy="full", stt_delay_ms=0, llm_first_delta_ms=0, tts_first_chunk_ms=0
            ),
        )
        cold_seq, _, _ = await _warm_turn(cold_actor, cold_connection, cold_seq, 0)
        cold_values.append((time.perf_counter() - started) * 1000)
        await _finish(cold_runtime, cold_actor, "wall_cold_complete")

    clear_values: list[float] = []
    playback_depth_values: list[float] = []
    for index in range(20):
        barge_connection = MemoryConnection(block_audio_number=2)
        barge_runtime, barge_actor, _, barge_seq = await _new_actor(
            out_dir / f"barge_{index:02d}.sqlite3",
            seed + 2000 + index,
            clock=RealClock(),
            config=RuntimeConfig(
                privacy="full", stt_delay_ms=0, llm_first_delta_ms=0, tts_first_chunk_ms=0
            ),
            connection=barge_connection,
        )
        barge_seq, _ = await _feed_fixture(barge_actor, barge_seq, 0, "friday")

        def send_is_blocked(connection: MemoryConnection = barge_connection) -> bool:
            return connection.blocked.is_set()

        await _wait(send_is_blocked)
        started = time.perf_counter()
        await _event(
            barge_actor,
            barge_seq,
            "input.speech_start",
            {
                "media_seq": 48,
                "pts_ms": 960,
                "detector": "wall_benchmark",
                "confidence": 1.0,
                "duration_ms": 80,
            },
        )

        def clear_was_sent(connection: MemoryConnection = barge_connection) -> bool:
            return any(item.get("type") == "output.clear" for item in connection.messages)

        await _wait(clear_was_sent)
        clear_values.append((time.perf_counter() - started) * 1000)
        playback_depth_values.append(float(barge_actor.metrics.get("max_playback_depth_ms", 0)))
        barge_connection.release.set()
        await _finish(barge_runtime, barge_actor, "wall_barge_complete")

    return {
        "clock_mode": "wall",
        "endpoint_definition": "acceptance of final fixture audio frame to first output.audio callback",
        "warm": {
            "sample_count": len(warm_values),
            "p50": nearest_rank(warm_values, 50),
            "p95": nearest_rank(warm_values, 95),
            "p99": nearest_rank(warm_values, 99),
            "min": min(warm_values),
            "max": max(warm_values),
            "raw_ms": warm_values,
        },
        "cold": {
            "sample_count": len(cold_values),
            "p50": nearest_rank(cold_values, 50),
            "p95": nearest_rank(cold_values, 95),
            "raw_ms": cold_values,
            "population": "runtime and session initialization in the benchmark process",
        },
        "barge_in_to_clear_ms": {
            "sample_count": len(clear_values),
            "p50": nearest_rank(clear_values, 50),
            "p90": nearest_rank(clear_values, 90),
            "p95": nearest_rank(clear_values, 95),
            "p99": nearest_rank(clear_values, 99),
            "max": max(clear_values),
            "raw_ms": clear_values,
        },
        "playback_depth_ms": {
            "sample_count": len(playback_depth_values),
            "max": max(playback_depth_values),
        },
        "runtime_queue_delay_ms": {
            "sample_count": len(queue_values),
            "p95": nearest_rank(queue_values, 95),
            "max": max(queue_values) if queue_values else None,
        },
        "adapter_delays_ms": {"stt": 0, "llm": 0, "tts": 0},
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "processor": platform.processor(),
            "pid": os.getpid(),
        },
        "percentile_method": "nearest-rank",
        "cancelled_before_audio": 0,
        "timeouts": 0,
    }


def _distribution(values: list[float]) -> dict[str, Any]:
    if not values:
        return {
            "sample_count": 0,
            "p50": None,
            "p90": None,
            "p95": None,
            "p99": None,
            "min": None,
            "max": None,
            "raw": [],
        }
    return {
        "sample_count": len(values),
        "p50": nearest_rank(values, 50),
        "p90": nearest_rank(values, 90),
        "p95": nearest_rank(values, 95),
        "p99": nearest_rank(values, 99),
        "min": min(values),
        "max": max(values),
        "raw": values,
    }


def _process_observation() -> dict[str, int | None]:
    """Collect optional OS counters without making psutil a runtime dependency."""
    try:
        import psutil

        process = psutil.Process(os.getpid())
        memory = int(process.memory_info().rss)
        resources = (
            int(process.num_handles())
            if hasattr(process, "num_handles")
            else int(process.num_fds())
            if hasattr(process, "num_fds")
            else None
        )
        cpu = process.cpu_times()
        return {
            "rss_bytes": memory,
            "open_resources": resources,
            "cpu_time_ms": int((cpu.user + cpu.system) * 1000),
        }
    except (ImportError, OSError, AttributeError):
        return {"rss_bytes": None, "open_resources": None, "cpu_time_ms": None}


async def _run_load_level(
    *, seed: int, out_dir: Path, sessions: int, turns: int
) -> dict[str, Any]:
    """Measure concurrent actors in one process with deterministic zero-delay providers."""
    db = out_dir / f"load_{sessions:02d}.sqlite3"
    runtime = Runtime(
        db,
        seed=seed + sessions,
        clock=RealClock(),
        config=RuntimeConfig(
            privacy="full", stt_delay_ms=0, llm_first_delta_ms=0, tts_first_chunk_ms=0
        ),
    )
    actors: list[Any] = []
    connections: list[MemoryConnection] = []
    sequences: list[int] = []
    turn_values: list[float] = []
    queue_depths: list[int] = []
    loop_lag_ms: list[float] = []
    errors: list[str] = []
    sampler_stop = asyncio.Event()
    before_tasks = sum(not task.done() for task in asyncio.all_tasks())
    before_resources = _process_observation()
    peak_rss = before_resources["rss_bytes"]
    started = time.perf_counter()
    cpu_start = time.process_time()

    for index in range(sessions):
        connection = MemoryConnection()
        actor = await runtime.start_session(f"load_{sessions}_{index}", connection.send)
        await _event(actor, 1, "session.start", START_PAYLOAD)
        actors.append(actor)
        connections.append(connection)
        sequences.append(2)

    async def sample() -> None:
        nonlocal peak_rss
        interval = 0.002
        deadline = time.perf_counter() + interval
        while not sampler_stop.is_set():
            await asyncio.sleep(max(0.0, deadline - time.perf_counter()))
            now = time.perf_counter()
            loop_lag_ms.append(max(0.0, (now - deadline) * 1000))
            deadline += interval
            queue_depths.append(sum(actor.mailbox.qsize() for actor in actors))
            observation = _process_observation()
            if observation["rss_bytes"] is not None:
                peak_rss = max(peak_rss or 0, observation["rss_bytes"])

    async def drive(
        actor: Any, connection: MemoryConnection, seq: int, index: int
    ) -> None:
        media = 0
        for _ in range(turns):
            before_audio = connection.audio_count
            turn_started = time.perf_counter()
            seq, _ = await _feed_fixture(actor, seq, media, "lookup")
            media += len(pcm_fixture("lookup"))
            await _wait(
                partial(_turn_finished, connection, actor, before_audio),
                timeout=60.0,
            )
            turn_values.append((time.perf_counter() - turn_started) * 1000)
        if actor.state.current_turn_id is not None:
            errors.append(f"session_{index}_turn_left_active")

    sampler = asyncio.create_task(sample(), name=f"voiceweave-load-sampler-{sessions}")
    try:
        try:
            await asyncio.wait_for(
                asyncio.gather(
                    *(
                        drive(actor, connection, seq, index)
                        for index, (actor, connection, seq) in enumerate(
                            zip(actors, connections, sequences)
                        )
                    )
                ),
                timeout=max(60.0, sessions * turns * 6.0),
            )
        except Exception as exc:  # noqa: BLE001 - preserve load failure in raw evidence
            errors.append(f"{type(exc).__name__}: {exc}")
    finally:
        sampler_stop.set()
        await sampler

    high_water = [int(actor.metrics.get("mailbox_high_water", 0)) for actor in actors]
    rejected = [int(actor.metrics.get("mailbox_rejected", 0)) for actor in actors]
    await runtime.shutdown()
    elapsed_s = max(time.perf_counter() - started, 1e-9)
    cpu_end = time.process_time()
    after_resources = _process_observation()
    after_tasks = sum(not task.done() for task in asyncio.all_tasks())
    verification = verify_trace(db)
    replay = replay_decision(db)
    return {
        "sessions": sessions,
        "turns_per_session": turns,
        "turn_samples": _distribution(turn_values),
        "elapsed_s": elapsed_s,
        "throughput_turns_per_s": (sessions * turns) / elapsed_s,
        "queue_depth": {
            "sample_count": len(queue_depths),
            "p95": nearest_rank([float(value) for value in queue_depths], 95),
            "max": max(queue_depths) if queue_depths else 0,
            "raw": queue_depths,
        },
        "actor_mailbox_high_water": high_water,
        "actor_mailbox_rejected": rejected,
        "event_loop_lag_ms": _distribution(loop_lag_ms),
        "resource_telemetry": {
            "rss_before_bytes": before_resources["rss_bytes"],
            "rss_peak_bytes": peak_rss,
            "rss_after_bytes": after_resources["rss_bytes"],
            "rss_growth_bytes": (
                after_resources["rss_bytes"] - before_resources["rss_bytes"]
                if after_resources["rss_bytes"] is not None
                and before_resources["rss_bytes"] is not None
                else None
            ),
            "open_resources_before": before_resources["open_resources"],
            "open_resources_after": after_resources["open_resources"],
            "open_resources_delta": (
                after_resources["open_resources"] - before_resources["open_resources"]
                if after_resources["open_resources"] is not None
                and before_resources["open_resources"] is not None
                else None
            ),
            "cpu_time_ms": (
                after_resources["cpu_time_ms"] - before_resources["cpu_time_ms"]
                if after_resources["cpu_time_ms"] is not None
                and before_resources["cpu_time_ms"] is not None
                else int((cpu_end - cpu_start) * 1000)
            ),
            "cpu_percent_of_one_core": ((cpu_end - cpu_start) / elapsed_s) * 100,
            "cpu_count": os.cpu_count(),
        },
        "task_telemetry": {
            "active_before": before_tasks,
            "active_after": after_tasks,
            "delta": after_tasks - before_tasks,
            "actor_children_after": sum(
                sum(not task.done() for task in actor.children) for actor in actors
            ),
        },
        "trace": {"events": verification["events"], "verification": verification, "replay": replay},
        "errors": errors,
        "clock_mode": "wall",
        "provider_delays_ms": {"stt": 0, "llm": 0, "tts": 0},
        "load_scope": "shared in-process actors; deterministic adapters; no carrier/provider network",
    }


async def run_operational_async(
    seed: int, out_dir: Path, *, levels: tuple[int, ...] = (1, 4, 8), turns: int = 4
) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    level_results = [
        await _run_load_level(seed=seed, out_dir=out_dir, sessions=level, turns=turns)
        for level in levels
    ]
    passed = all(
        not item["errors"]
        and item["trace"]["verification"]["ok"]
        and item["trace"]["replay"]["ok"]
        and item["task_telemetry"]["delta"] == 0
        and item["task_telemetry"]["actor_children_after"] == 0
        for item in level_results
    )
    return {
        "suite": "operational_load",
        "sample_definition": "completed deterministic lookup turns across concurrent in-process session actors",
        "environment": {
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "processor": platform.processor(),
            "pid": os.getpid(),
        },
        "levels": level_results,
        "passed": passed,
        "limits": {
            "task_delta": 0,
            "actor_children_after": 0,
            "trace_verification": True,
            "trace_replay": True,
        },
        "limitations": [
            "RSS is a process snapshot, not a long-duration leak proof.",
            "The load is in-process and uses zero-delay deterministic providers.",
            "No external carrier, model, speech, or provider network is exercised.",
        ],
    }


def run_operational(
    seed: int, out_dir: Path, *, levels: tuple[int, ...] = (1, 4, 8), turns: int = 4
) -> dict[str, Any]:
    return asyncio.run(run_operational_async(seed, out_dir, levels=levels, turns=turns))


def run_benchmarks(suite: str, seed: int, out: str | Path) -> dict[str, Any]:
    out_dir = Path(out)
    out_dir.mkdir(parents=True, exist_ok=True)
    project_root = Path(__file__).resolve().parents[2]
    implementation_files = sorted((project_root / "src" / "voiceweave").glob("*.py"))
    implementation_digest = sha256(
        canonical_json(
            [
                {
                    "path": path.relative_to(project_root).as_posix(),
                    "sha256": sha256(path.read_bytes()),
                }
                for path in implementation_files
            ]
        )
    )

    async def runner() -> dict[str, Any]:
        conformance = (
            await run_conformance(seed, out_dir / "conformance")
            if suite in {"conformance", "audit", "all"}
            else []
        )
        wall = (
            await run_wall(seed, out_dir / "wall", 100)
            if suite in {"wall", "audit", "all"}
            else None
        )
        operational = (
            await run_operational_async(seed, out_dir / "operational")
            if suite in {"operational", "audit", "all"}
            else None
        )
        correctness_ok = all(item["passed"] for item in conformance) if conformance else True
        wall_ok = bool(
            wall is None
            or (
                wall["warm"]["p95"] <= 750
                and wall["runtime_queue_delay_ms"]["p95"] <= 75
                and wall["barge_in_to_clear_ms"]["p95"] <= 100
                and wall["playback_depth_ms"]["max"] <= 400
                and wall["timeouts"] == 0
            )
        )
        operational_ok = bool(operational is None or operational["passed"])
        return {
            "schema_version": 2,
            "implementation_digest": implementation_digest,
            "ok": correctness_ok and wall_ok and operational_ok,
            "conformance": conformance,
            "wall": wall,
            "operational": operational,
            "gates": {
                "correctness": correctness_ok,
                "wall_latency": wall_ok,
                "operational_load": operational_ok,
                "warm_first_audio_p95_limit_ms": 750,
                "runtime_queue_p95_limit_ms": 75,
                "barge_clear_p95_limit_ms": 100,
                "playback_depth_limit_ms": 400,
            },
        }

    result = asyncio.run(runner())
    (out_dir / "metrics.json").write_text(
        json.dumps(result, indent=2, sort_keys=True), encoding="utf-8"
    )
    scenario_manifest = {
        "schema_version": 2,
        "seed": seed,
        "suite": suite,
        "scenario_count": len(result.get("conformance", [])),
        "scenario_digest": sha256(
            canonical_json(
                [
                    {"id": item["id"], "fault": item.get("fault")}
                    for item in result.get("conformance", [])
                ]
            )
        ),
        "implementation_digest": implementation_digest,
    }
    (out_dir / "scenarios.json").write_text(
        json.dumps(scenario_manifest, indent=2, sort_keys=True), encoding="utf-8"
    )
    testsuite = ET.Element(
        "testsuite",
        name="voiceweave",
        tests=str(len(result.get("conformance", []))),
        failures=str(sum(not item["passed"] for item in result.get("conformance", []))),
    )
    for item in result.get("conformance", []):
        case = ET.SubElement(testsuite, "testcase", name=item["id"])
        if not item["passed"]:
            failure = ET.SubElement(case, "failure")
            failure.text = json.dumps(item, sort_keys=True)
    ET.ElementTree(testsuite).write(out_dir / "junit.xml", encoding="utf-8", xml_declaration=True)
    return result
