from __future__ import annotations

import base64
from typing import Any

from .models import sha256


class PlivoFixtureError(ValueError):
    pass


def inbound(
    message: dict[str, Any],
    *,
    connection_id: str = "con_plivo_fixture",
    media_seq: int = 0,
    codec: str | None = None,
    sample_rate_hz: int | None = None,
) -> dict[str, Any]:
    event = message.get("event")
    if event == "start":
        start = message.get("start") or {}
        fmt = start.get("mediaFormat") or {}
        encoding = fmt.get("encoding")
        if encoding not in {"audio/x-l16", "audio/x-mulaw"}:
            raise PlivoFixtureError("unsupported Plivo fixture codec")
        codec = "pcm_s16le" if encoding == "audio/x-l16" else "pcmu"
        return {
            "v": 1,
            "type": "session.start",
            "event_id": "evt_plivo_start",
            "connection_id": connection_id,
            "seq": 1,
            "payload": {
                "protocol": "VW/1",
                "client": {"name": "plivo-offline-fixture", "version": "fixture"},
                "input_format": {
                    "codec": codec,
                    "sample_rate_hz": int(fmt.get("sampleRate", 16000)),
                    "channels": int(fmt.get("channels", 1)),
                    "frame_ms": 20,
                },
                "output_format": {
                    "codec": "pcm_s16le",
                    "sample_rate_hz": 16000,
                    "channels": 1,
                    "frame_ms": 20,
                },
                "capabilities": ["resume"],
                "metadata": {
                    "adapter": "offline_protocol_fixture",
                    "stream_id": start.get("streamId", "fixture"),
                },
            },
        }
    if event == "media":
        media = message.get("media") or {}
        encoded = media.get("payload")
        if not isinstance(encoded, str):
            raise PlivoFixtureError("media payload missing")
        raw = base64.b64decode(encoded, validate=True)
        if codec not in {"pcm_s16le", "pcmu"}:
            raise PlivoFixtureError("media requires codec negotiated by the start event")
        expected_rate = 16000 if codec == "pcm_s16le" else 8000
        if sample_rate_hz != expected_rate:
            raise PlivoFixtureError("media sample rate does not match negotiated codec")
        return {
            "v": 1,
            "type": "input.audio",
            "event_id": f"evt_plivo_media_{media_seq}",
            "connection_id": connection_id,
            "seq": media_seq + 1,
            "payload": {
                "media_seq": media_seq,
                "pts_ms": media_seq * 20,
                "duration_ms": 20,
                "codec": codec,
                "sample_rate_hz": sample_rate_hz,
                "channels": 1,
                "payload_b64": encoded,
                "sha256": sha256(raw),
            },
        }
    if event in {"DegradedStream", "DroppedStream", "StartStream", "StopStream"}:
        status = {
            "DegradedStream": "degraded",
            "DroppedStream": "dropped",
            "StartStream": "active",
            "StopStream": "closed",
        }[event]
        return {
            "v": 1,
            "type": "stream.status",
            "event_id": f"evt_plivo_{event}",
            "connection_id": connection_id,
            "seq": 1,
            "payload": {"status": status, "reason": "offline_fixture"},
        }
    raise PlivoFixtureError(f"unknown Plivo fixture event: {event}")


def outbound(message: dict[str, Any]) -> dict[str, Any]:
    type_ = message.get("type")
    payload = message.get("payload", {})
    if type_ == "output.audio":
        return {
            "event": "playAudio",
            "media": {
                "contentType": "audio/x-l16",
                "sampleRate": payload.get("sample_rate_hz", 16000),
                "payload": payload["payload_b64"],
            },
        }
    if type_ == "output.clear":
        return {"event": "clearAudio"}
    raise PlivoFixtureError(f"no outbound mapping for {type_}")


def validate_fixtures(directory: str) -> dict[str, Any]:
    import json
    from pathlib import Path

    checked = 0
    for path in sorted(Path(directory).glob("*.jsonl")):
        codec: str | None = None
        sample_rate_hz: int | None = None
        media_seq = 0
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            record = json.loads(line)
            normalized = inbound(
                record["message"],
                codec=codec,
                sample_rate_hz=sample_rate_hz,
                media_seq=media_seq,
            )
            if normalized["type"] == "session.start":
                media_format = normalized["payload"]["input_format"]
                codec = str(media_format["codec"])
                sample_rate_hz = int(media_format["sample_rate_hz"])
            elif normalized["type"] == "input.audio":
                media_seq += 1
            expected = record.get("expected_normalized", {})
            for key, value in expected.items():
                if normalized["type"] == "input.audio" and key == "codec":
                    actual = normalized["payload"]["codec"]
                elif key in normalized.get("payload", {}):
                    actual = normalized["payload"][key]
                else:
                    actual = normalized.get(key)
                if actual != value:
                    raise PlivoFixtureError(
                        f"{path.name}: expected {key}={value!r}, got {actual!r}"
                    )
            checked += 1
    return {"ok": True, "fixtures": checked, "adapter": "offline_protocol_fixture"}
