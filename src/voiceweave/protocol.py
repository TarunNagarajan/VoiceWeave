from __future__ import annotations

import base64
import binascii
import json
from dataclasses import dataclass
from typing import Any

from .models import ID_RE, canonical_json, sha256


class ProtocolError(ValueError):
    def __init__(self, code: str, message: str, *, fatal: bool = False):
        super().__init__(message)
        self.code = code
        self.fatal = fatal


CLIENT_TYPES = {
    "session.start",
    "session.resume",
    "input.audio",
    "input.speech_start",
    "input.speech_end",
    "input.dtmf",
    "output.ack",
    "output.clear_ack",
    "control.handoff_request",
    "control.end",
    "stream.status",
}

ENVELOPE_FIELDS = {
    "v",
    "type",
    "event_id",
    "session_id",
    "connection_id",
    "seq",
    "logical_ms",
    "turn_id",
    "causation_id",
    "epoch",
    "payload",
}

PAYLOAD_FIELDS: dict[str, tuple[set[str], set[str]]] = {
    "session.start": (
        {"protocol", "client", "input_format", "output_format", "capabilities"},
        {"metadata"},
    ),
    "session.resume": (
        {"resume_token", "last_server_ack", "next_client_seq", "input_format", "output_format"},
        set(),
    ),
    "input.audio": (
        {
            "media_seq",
            "pts_ms",
            "duration_ms",
            "codec",
            "sample_rate_hz",
            "channels",
            "payload_b64",
            "sha256",
        },
        set(),
    ),
    "input.speech_start": (
        {"media_seq", "pts_ms", "detector", "confidence"},
        {"duration_ms"},
    ),
    "input.speech_end": (
        {"media_seq", "pts_ms", "detector", "confidence"},
        set(),
    ),
    "input.dtmf": ({"digit", "duration_ms"}, set()),
    "output.ack": (
        {"server_ack", "playback_epoch", "last_audio_seq", "played_through_ms"},
        set(),
    ),
    "output.clear_ack": (
        {"clear_id", "playback_epoch", "last_audio_seq_played"},
        set(),
    ),
    "control.handoff_request": ({"reason"}, set()),
    "control.end": ({"reason"}, set()),
    "stream.status": ({"status", "reason"}, {"buffer_percent"}),
}

FORMAT_FIELDS = {"codec", "sample_rate_hz", "channels", "frame_ms"}


def _check_shape(value: Any, *, depth: int = 0) -> None:
    if depth > 12:
        raise ProtocolError("json_too_deep", "JSON nesting exceeds 12")
    if isinstance(value, str) and len(value.encode("utf-8")) > 16 * 1024:
        raise ProtocolError("string_too_large", "string exceeds 16 KiB")
    if isinstance(value, dict):
        if len(value) > 128:
            raise ProtocolError("object_too_large", "object contains too many fields")
        for key, item in value.items():
            if not isinstance(key, str):
                raise ProtocolError("invalid_json_key", "JSON object keys must be strings")
            _check_shape(item, depth=depth + 1)
    elif isinstance(value, list):
        if len(value) > 256:
            raise ProtocolError("array_too_large", "array contains too many items")
        for item in value:
            _check_shape(item, depth=depth + 1)


def _strict_fields(
    payload: dict[str, Any], required: set[str], optional: set[str], *, scope: str
) -> None:
    missing = required - payload.keys()
    if missing:
        raise ProtocolError("missing_field", f"{scope} missing fields: {sorted(missing)}")
    unknown = payload.keys() - required - optional
    if unknown:
        raise ProtocolError("unknown_field", f"{scope} unknown fields: {sorted(unknown)}")


def _integer(payload: dict[str, Any], name: str, *, minimum: int = 0) -> int:
    value = payload.get(name)
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ProtocolError("invalid_field", f"{name} must be an integer >= {minimum}")
    return value


def validate_media_format(value: Any, *, frame_required: bool = True) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ProtocolError("invalid_format", "media format must be an object")
    required = FORMAT_FIELDS if frame_required else FORMAT_FIELDS - {"frame_ms"}
    optional = set() if frame_required else {"frame_ms"}
    _strict_fields(value, required, optional, scope="media format")
    codec = value.get("codec")
    if not isinstance(codec, str):
        raise ProtocolError("invalid_format", "codec must be text")
    sample_rate = _integer(value, "sample_rate_hz", minimum=1)
    channels = _integer(value, "channels", minimum=1)
    frame_ms = _integer(value, "frame_ms", minimum=1) if "frame_ms" in value else 20
    expected_rate = {"pcm_s16le": 16000, "pcmu": 8000}.get(codec)
    if expected_rate is None or sample_rate != expected_rate:
        raise ProtocolError(
            "unsupported_format",
            "supported formats are mono pcm_s16le/16000 and pcmu/8000",
            fatal=True,
        )
    if channels != 1 or frame_ms not in {10, 20, 30}:
        raise ProtocolError(
            "unsupported_format", "unsupported channels or frame duration", fatal=True
        )
    return value


@dataclass(frozen=True)
class WireEnvelope:
    version: int
    type: str
    event_id: str
    connection_id: str
    seq: int
    payload: dict[str, Any]
    session_id: str | None = None
    logical_ms: int | None = None
    turn_id: str | None = None
    causation_id: str | None = None
    epoch: int | None = None

    @classmethod
    def parse(cls, raw: str | bytes, *, client: bool = True) -> WireEnvelope:
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="strict")
        encoded_size = len(raw.encode("utf-8"))
        if encoded_size > 96 * 1024:
            raise ProtocolError("message_too_large", "message exceeds encoded limit", fatal=True)
        try:
            data = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ProtocolError("invalid_json", "message is not valid JSON") from exc
        if not isinstance(data, dict):
            raise ProtocolError("invalid_envelope", "envelope must be an object")
        _check_shape(data)
        required = {"v", "type", "event_id", "connection_id", "seq", "payload"}
        _strict_fields(data, required, ENVELOPE_FIELDS - required, scope="envelope")
        if data["v"] != 1:
            raise ProtocolError("unsupported_version", "only VW/1 is supported", fatal=True)
        if not isinstance(data["type"], str) or not ID_RE.match(data["type"].replace(".", "_")):
            raise ProtocolError("invalid_type", "invalid event type")
        for key in ("event_id", "connection_id"):
            if not isinstance(data[key], str) or not ID_RE.match(data[key]):
                raise ProtocolError("invalid_id", f"invalid {key}")
        if isinstance(data["seq"], bool) or not isinstance(data["seq"], int) or data["seq"] < 1:
            raise ProtocolError("invalid_seq", "seq must be a positive integer")
        if not isinstance(data["payload"], dict):
            raise ProtocolError("invalid_payload", "payload must be an object")
        for key in ("session_id", "turn_id", "causation_id"):
            if data.get(key) is not None and (
                not isinstance(data[key], str) or not ID_RE.match(data[key])
            ):
                raise ProtocolError("invalid_id", f"invalid {key}")
        for key in ("logical_ms", "epoch"):
            if data.get(key) is not None and (
                isinstance(data[key], bool) or not isinstance(data[key], int) or data[key] < 0
            ):
                raise ProtocolError("invalid_time", f"{key} must be a nonnegative integer")
        if client and data["type"] not in CLIENT_TYPES:
            raise ProtocolError("unknown_event", f"unsupported client event {data['type']}")
        if client:
            required_payload, optional_payload = PAYLOAD_FIELDS[data["type"]]
            _strict_fields(
                data["payload"], required_payload, optional_payload, scope=f"{data['type']} payload"
            )
        if data["type"] == "input.audio":
            _validate_audio(data["payload"])
        elif data["type"] == "session.start":
            _validate_start(data["payload"])
        elif data["type"] == "session.resume":
            _validate_resume(data["payload"])
        elif encoded_size > 64 * 1024:
            raise ProtocolError("message_too_large", "non-audio message exceeds 64 KiB", fatal=True)
        return cls(
            version=1,
            type=data["type"],
            event_id=data["event_id"],
            connection_id=data["connection_id"],
            seq=data["seq"],
            payload=data["payload"],
            session_id=data.get("session_id"),
            logical_ms=data.get("logical_ms"),
            turn_id=data.get("turn_id"),
            causation_id=data.get("causation_id"),
            epoch=data.get("epoch"),
        )

    def as_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "v": self.version,
            "type": self.type,
            "event_id": self.event_id,
            "connection_id": self.connection_id,
            "seq": self.seq,
            "payload": self.payload,
        }
        for key in ("session_id", "logical_ms", "turn_id", "causation_id", "epoch"):
            value = getattr(self, key)
            if value is not None:
                data[key] = value
        return data

    def canonical_retry_digest(self) -> str:
        """Content identity excludes connection binding and cumulative transport sequence."""
        content = self.as_dict()
        content.pop("connection_id", None)
        content.pop("seq", None)
        return sha256(canonical_json(content))

    def canonical_payload_digest(self) -> str:
        return sha256(canonical_json(self.as_dict()))


def _validate_start(payload: dict[str, Any]) -> None:
    if payload.get("protocol") != "VW/1":
        raise ProtocolError("protocol_mismatch", "session.start must request VW/1")
    client = payload.get("client")
    if not isinstance(client, dict):
        raise ProtocolError("invalid_client", "client must be an object")
    _strict_fields(client, {"name", "version"}, set(), scope="client")
    validate_media_format(payload.get("input_format"))
    validate_media_format(payload.get("output_format"))
    capabilities = payload.get("capabilities")
    if not isinstance(capabilities, list) or any(
        not isinstance(item, str) for item in capabilities
    ):
        raise ProtocolError("invalid_capabilities", "capabilities must be a string array")
    if len(capabilities) > 16:
        raise ProtocolError("invalid_capabilities", "too many capabilities")
    metadata = payload.get("metadata", {})
    if not isinstance(metadata, dict) or len(metadata) > 32:
        raise ProtocolError("invalid_metadata", "metadata must contain at most 32 keys")
    if len(canonical_json(metadata).encode("utf-8")) > 4096:
        raise ProtocolError("invalid_metadata", "metadata exceeds 4 KiB")


def _validate_resume(payload: dict[str, Any]) -> None:
    token = payload.get("resume_token")
    if not isinstance(token, str) or not 20 <= len(token) <= 512:
        raise ProtocolError("invalid_resume_token", "resume token has invalid shape")
    _integer(payload, "last_server_ack")
    _integer(payload, "next_client_seq", minimum=1)
    validate_media_format(payload.get("input_format"), frame_required=False)
    validate_media_format(payload.get("output_format"), frame_required=False)


def _validate_audio(payload: dict[str, Any]) -> None:
    media_seq = _integer(payload, "media_seq")
    pts_ms = _integer(payload, "pts_ms")
    duration_ms = _integer(payload, "duration_ms", minimum=1)
    sample_rate = _integer(payload, "sample_rate_hz", minimum=1)
    channels = _integer(payload, "channels", minimum=1)
    if duration_ms not in {10, 20, 30}:
        raise ProtocolError("invalid_audio_duration", "audio duration must be 10, 20, or 30 ms")
    if media_seq > 2**63 - 1 or pts_ms > 2**63 - 1:
        raise ProtocolError("invalid_field", "audio sequence or timestamp is too large")
    codec = payload.get("codec")
    if not isinstance(codec, str):
        raise ProtocolError("unsupported_codec", "audio codec must be text")
    expected_rate = {"pcm_s16le": 16000, "pcmu": 8000}.get(codec)
    if expected_rate is None:
        raise ProtocolError("unsupported_codec", "only pcm_s16le and pcmu are supported")
    if sample_rate != expected_rate or channels != 1:
        raise ProtocolError("unsupported_format", "audio does not match a supported mono format")
    encoded = payload.get("payload_b64")
    if not isinstance(encoded, str):
        raise ProtocolError("audio_base64", "audio payload must be base64 text")
    try:
        decoded = base64.b64decode(encoded, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise ProtocolError("audio_base64", "audio payload is not valid base64") from exc
    if len(decoded) > 64 * 1024:
        raise ProtocolError("audio_too_large", "decoded audio exceeds 64 KiB")
    bytes_per_sample = 2 if codec == "pcm_s16le" else 1
    expected_bytes = sample_rate * channels * bytes_per_sample * duration_ms // 1000
    if len(decoded) != expected_bytes:
        raise ProtocolError(
            "audio_length_mismatch",
            f"decoded audio length {len(decoded)} does not match declared format ({expected_bytes})",
        )
    digest_value = payload.get("sha256")
    if not isinstance(digest_value, str) or len(digest_value) != 64:
        raise ProtocolError("audio_digest", "audio sha256 must be lowercase hexadecimal")
    if sha256(decoded) != digest_value:
        raise ProtocolError("audio_digest", "audio sha256 does not match decoded bytes")


def envelope(
    type_: str,
    event_id: str,
    connection_id: str,
    seq: int,
    payload: dict[str, Any],
    *,
    session_id: str | None = None,
    logical_ms: int | None = None,
    epoch: int | None = None,
) -> dict[str, Any]:
    return WireEnvelope(
        1,
        type_,
        event_id,
        connection_id,
        seq,
        payload,
        session_id=session_id,
        logical_ms=logical_ms,
        epoch=epoch,
    ).as_dict()
