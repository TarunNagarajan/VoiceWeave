from __future__ import annotations

import hashlib
import json
import re
from dataclasses import asdict, dataclass, field, replace
from typing import Any

ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256(value: bytes | str) -> str:
    raw = value.encode("utf-8") if isinstance(value, str) else value
    return hashlib.sha256(raw).hexdigest()


def digest(value: Any) -> str:
    return sha256(canonical_json(value))


def _redact_text(text: str) -> str:
    # Keep ordinary utterances useful for replay while masking common PII in default traces.
    text = re.sub(r"[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}", "[email:redacted]", text)
    text = re.sub(r"\b(?:\+?\d[\d ()-]{7,}\d)\b", "[phone:redacted]", text)
    text = re.sub(r"\b\d{3}-\d{2}-\d{4}\b", "[ssn:redacted]", text)
    return text


def redact(value: Any, *, privacy: str = "redacted", key: str = "") -> Any:
    lowered = key.lower()
    if isinstance(value, dict):
        return {k: redact(v, privacy=privacy, key=str(k)) for k, v in value.items()}
    if isinstance(value, list):
        return [redact(v, privacy=privacy, key=key) for v in value]
    if isinstance(value, tuple):
        return [redact(v, privacy=privacy, key=key) for v in value]
    if lowered in {
        "resume_token",
        "token",
        "secret",
        "server_secret",
        "payload_b64",
        "audio_b64",
    } or any(marker in lowered for marker in ("secret", "password", "credential")):
        if value is None:
            return None
        return {"redacted": True, "sha256": sha256(str(value)), "length": len(str(value))}
    if lowered in {"digit", "dtmf", "raw_dtmf"}:
        return "[dtmf:redacted]"
    if (
        privacy == "digest_only"
        and isinstance(value, str)
        and lowered
        in {
            "text",
            "transcript",
            "value",
            "result",
        }
    ):
        return f"[digest:{sha256(value)}:{len(value)}]"
    if isinstance(value, str) and privacy != "full":
        return _redact_text(value)
    return value


@dataclass(frozen=True)
class Fact:
    name: str
    value: str
    source_event_id: str
    confirmed: bool = True
    version: int = 1

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class Turn:
    turn_id: str
    phase: str = "CAPTURING"
    authority_epoch: int = 0
    generation_id: str | None = None
    transcript: str | None = None
    generated_text: str = ""
    played_ms: int = 0
    cancelled: bool = False
    tool_calls: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["tool_calls"] = list(self.tool_calls)
        return data


@dataclass(frozen=True)
class ToolState:
    call_id: str
    tool: str
    idempotency_key: str
    argument_digest: str
    status: str = "PROPOSED"
    outcome_certainty: str = "unknown"
    result: str | None = None
    provider_operation_id: str | None = None
    turn_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class OutputState:
    next_audio_seq: int = 1
    generated_ms: int = 0
    queued_ms: int = 0
    sent_ms: int = 0
    played_ms: int = 0
    pending_clear: dict[str, Any] | None = None
    stale_dropped: int = 0
    last_audio_seq: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class HandoffState:
    handoff_id: str
    reason: str
    summary_version: int
    summary: dict[str, Any]
    accepted_by: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class SessionState:
    session_id: str
    lifecycle: str = "CREATED"
    health: str = "HEALTHY"
    owner: str = "AGENT"
    state_version: int = 0
    authority_epoch: int = 0
    playback_epoch: int = 0
    connection_id: str | None = None
    current_turn_id: str | None = None
    turns: tuple[Turn, ...] = ()
    facts: tuple[Fact, ...] = ()
    tools: tuple[ToolState, ...] = ()
    output: OutputState = field(default_factory=OutputState)
    handoff: HandoffState | None = None
    last_client_seq: int = 0
    last_server_seq: int = 0
    last_media_seq: int = -1
    degradation_reasons: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "lifecycle": self.lifecycle,
            "health": self.health,
            "owner": self.owner,
            "state_version": self.state_version,
            "authority_epoch": self.authority_epoch,
            "playback_epoch": self.playback_epoch,
            "connection_id": self.connection_id,
            "current_turn_id": self.current_turn_id,
            "turns": [turn.to_dict() for turn in self.turns],
            "facts": [fact.to_dict() for fact in self.facts],
            "tools": [tool.to_dict() for tool in self.tools],
            "output": self.output.to_dict(),
            "handoff": self.handoff.to_dict() if self.handoff else None,
            "last_client_seq": self.last_client_seq,
            "last_server_seq": self.last_server_seq,
            "last_media_seq": self.last_media_seq,
            "degradation_reasons": list(self.degradation_reasons),
        }

    def digest(self, privacy: str = "redacted") -> str:
        return digest(redact(self.to_dict(), privacy=privacy))

    def current_turn(self) -> Turn | None:
        if not self.current_turn_id:
            return None
        return next((turn for turn in self.turns if turn.turn_id == self.current_turn_id), None)

    def find_tool(self, call_id: str) -> ToolState | None:
        return next((tool for tool in self.tools if tool.call_id == call_id), None)


@dataclass(frozen=True)
class DomainEvent:
    kind: str
    payload: dict[str, Any]
    event_id: str = ""
    causation_id: str | None = None
    correlation_id: str | None = None
    turn_id: str | None = None
    connection_id: str | None = None
    state_changing: bool = True


def replace_turn(state: SessionState, turn: Turn) -> SessionState:
    turns = tuple(turn if item.turn_id == turn.turn_id else item for item in state.turns)
    return replace(state, turns=turns)
