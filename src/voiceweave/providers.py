from __future__ import annotations

import asyncio
import math
import struct
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any, Protocol

from .clock import Clock
from .models import sha256
from .trace import TraceStore


class CancelToken:
    def __init__(self) -> None:
        self._event = asyncio.Event()

    def cancel(self) -> None:
        self._event.set()

    @property
    def cancelled(self) -> bool:
        return self._event.is_set()


@dataclass(frozen=True)
class AudioFrame:
    media_seq: int
    pts_ms: int
    duration_ms: int
    codec: str
    sample_rate_hz: int
    channels: int
    data: bytes

    @property
    def sha256(self) -> str:
        return sha256(self.data)


@dataclass(frozen=True)
class STTEvent:
    kind: str
    text: str = ""
    confidence: float = 1.0
    revision: int = 1
    start_pts_ms: int = 0
    end_pts_ms: int = 0
    provider_request_id: str = "fixture-stt"


@dataclass(frozen=True)
class LLMRequest:
    transcript: str
    facts: dict[str, str]
    turn_id: str
    authority_epoch: int


@dataclass(frozen=True)
class LLMItem:
    kind: str
    text: str = ""
    tool: str | None = None
    arguments: dict[str, Any] | None = None
    provider_request_id: str = "rule-llm"


@dataclass(frozen=True)
class TTSRequest:
    text: str
    turn_id: str
    authority_epoch: int
    playback_epoch: int


@dataclass(frozen=True)
class TTSChunk:
    data: bytes
    duration_ms: int
    pts_ms: int
    provider_request_id: str = "tone-tts"


@dataclass(frozen=True)
class ToolOutcome:
    status: str
    certainty: str
    result: dict[str, Any] | None = None
    provider_operation_id: str | None = None


class StreamingSTT(Protocol):
    async def send_audio(self, frame: AudioFrame) -> list[STTEvent]: ...

    async def close(self) -> None: ...


class StreamingLLM(Protocol):
    def generate(self, request: LLMRequest, cancel: CancelToken) -> AsyncIterator[LLMItem]: ...


class StreamingTTS(Protocol):
    def synthesize(self, request: TTSRequest, cancel: CancelToken) -> AsyncIterator[TTSChunk]: ...


@dataclass
class UtteranceFixture:
    name: str
    text: str
    frames: tuple[bytes, ...]


def pcm_fixture(label: str, frames: int = 48) -> tuple[bytes, ...]:
    """Repository-owned deterministic audio, not a transcript hidden in a wire message."""
    result: list[bytes] = []
    seed = sum((index + 1) * ord(char) for index, char in enumerate(label))
    for frame_index in range(frames):
        samples = []
        for sample_index in range(320):
            value = int(5000 * math.sin((seed + frame_index * 7 + sample_index) * 0.03))
            samples.append(value)
        result.append(struct.pack("<" + "h" * len(samples), *samples))
    return tuple(result)


class FixtureSTT:
    """Maps ordered fixture frame digests to scripted STT events."""

    def __init__(self, fixtures: tuple[UtteranceFixture, ...], clock: Clock, delay_ms: int = 40):
        self.clock = clock
        self.delay_ms = delay_ms
        self.fixtures = fixtures
        self._active: UtteranceFixture | None = None
        self._index = 0
        self._candidate_by_digest = {sha256(fixture.frames[0]): fixture for fixture in fixtures}

    async def send_audio(self, frame: AudioFrame) -> list[STTEvent]:
        if self._active is None:
            self._active = self._candidate_by_digest.get(frame.sha256)
            self._index = 0
            if self._active is None:
                return [STTEvent("failure", provider_request_id="fixture_audio_unknown")]
        expected = (
            self._active.frames[self._index] if self._index < len(self._active.frames) else None
        )
        if expected is not None and frame.data != expected:
            self._active = None
            return [STTEvent("failure", provider_request_id="fixture_audio_mismatch")]
        self._index += 1
        events: list[STTEvent] = []
        if self._index == max(2, len(self._active.frames) // 2):
            events.append(
                STTEvent(
                    "partial",
                    self._active.text.split(" to ")[0],
                    revision=1,
                    end_pts_ms=frame.pts_ms + frame.duration_ms,
                )
            )
        if self._index == len(self._active.frames):
            await self.clock.sleep_ms(self.delay_ms)
            events.append(
                STTEvent(
                    "final",
                    self._active.text,
                    confidence=1.0,
                    end_pts_ms=frame.pts_ms + frame.duration_ms,
                )
            )
            self._active = None
            self._index = 0
        return events

    async def close(self) -> None:
        self._active = None
        self._index = 0


class RuleLLM:
    def __init__(self, clock: Clock, first_delta_ms: int = 80, *, fail_next: bool = False):
        self.clock = clock
        self.first_delta_ms = first_delta_ms
        self.fail_next = fail_next

    async def _items(self, request: LLMRequest, cancel: CancelToken) -> AsyncIterator[LLMItem]:
        if self.fail_next:
            self.fail_next = False
            await self.clock.sleep_ms(self.first_delta_ms)
            yield LLMItem("failure", provider_request_id="llm_timeout")
            return
        text = request.transcript.lower().strip()
        if "monday" in text:
            response = "I can move order 31415 to Monday."
            args = {"order_id": "31415", "new_date": "Monday"}
        elif "friday" in text or "move order" in text or "reschedule" in text:
            response = "I can move order 31415 to Friday."
            # The first parcel turn is intentionally confirmation speech. The corrected
            # Monday turn performs the mutation, which makes the barge-in scenario prove
            # that the cancelled generation did not commit a stale tool call.
            args = None
        elif "check order" in text or "lookup" in text:
            response = "Order 31415 is scheduled for Friday."
            args = {"order_id": "31415"}
        else:
            response = "I can check that delivery for you."
            args = None
        parts = [response[index : index + 12] for index in range(0, len(response), 12)]
        for index, part in enumerate(parts):
            await self.clock.sleep_ms(self.first_delta_ms if index == 0 else 10)
            if cancel.cancelled:
                if index == 0:
                    yield LLMItem("late", text=part)
                return
            yield LLMItem("text", text=part)
        if args is not None:
            await self.clock.sleep_ms(10)
            if not cancel.cancelled:
                yield LLMItem(
                    "tool",
                    tool="lookup_delivery" if "new_date" not in args else "reschedule_delivery",
                    arguments=args,
                )
        await self.clock.sleep_ms(10)
        if not cancel.cancelled:
            yield LLMItem("stop")

    def generate(self, request: LLMRequest, cancel: CancelToken) -> AsyncIterator[LLMItem]:
        return self._items(request, cancel)


class ToneTTS:
    def __init__(
        self,
        clock: Clock,
        first_chunk_ms: int = 60,
        *,
        ignore_cancel: bool = False,
        late_frames: int = 5,
    ):
        self.clock = clock
        self.first_chunk_ms = first_chunk_ms
        self.ignore_cancel = ignore_cancel
        self.late_frames = late_frames

    async def _chunks(self, request: TTSRequest, cancel: CancelToken) -> AsyncIterator[TTSChunk]:
        text = request.text or "..."
        frames = max(1, min(12, (len(text) + 7) // 8))
        for index in range(frames):
            await self.clock.sleep_ms(self.first_chunk_ms if index == 0 else 20)
            if cancel.cancelled and not self.ignore_cancel:
                return
            tone = 280 + ((sum(ord(c) for c in text) + index * 41) % 260)
            samples = [
                int(3500 * math.sin((sample + tone) * 2 * math.pi / 16000)) for sample in range(320)
            ]
            yield TTSChunk(struct.pack("<" + "h" * len(samples), *samples), 20, index * 20)
        if cancel.cancelled and self.ignore_cancel:
            for index in range(self.late_frames):
                await self.clock.sleep_ms(1)
                yield TTSChunk(b"\x00\x00" * 320, 20, frames * 20 + index * 20)

    def synthesize(self, request: TTSRequest, cancel: CancelToken) -> AsyncIterator[TTSChunk]:
        return self._chunks(request, cancel)


class LocalDeliveryTool:
    def __init__(self, store: TraceStore, *, unknown: bool = False):
        self.store = store
        self.unknown = unknown
        self.executions = 0

    async def execute(
        self, tool: str, arguments: dict[str, Any], key: str, cancel: CancelToken
    ) -> ToolOutcome:
        if cancel.cancelled:
            return ToolOutcome("cancelled", "known", {"reason": "cancelled_before_start"})
        if tool == "lookup_delivery":
            return ToolOutcome(
                "succeeded",
                "known",
                {"order_id": arguments.get("order_id", "31415"), "delivery_date": "Friday"},
            )
        if tool != "reschedule_delivery":
            return ToolOutcome("failed", "known", {"error": "tool_not_allowlisted"})
        if self.unknown:
            await asyncio.sleep(0)
            return ToolOutcome("unknown", "unknown", None)
        self.executions += 1
        result = self.store.mutate_delivery(
            str(arguments["order_id"]), str(arguments["new_date"]), key, tool_name=tool
        )
        return ToolOutcome("succeeded", "known", result, provider_operation_id=f"local-{key[:12]}")
