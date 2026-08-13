import base64
import json

import pytest

from voiceweave.models import sha256
from voiceweave.protocol import ProtocolError, WireEnvelope, envelope


def test_audio_round_trip_and_digest():
    raw = b"\x01\x02" * 320
    message = envelope(
        "input.audio",
        "evt_1",
        "con_1",
        1,
        {
            "media_seq": 0,
            "pts_ms": 0,
            "duration_ms": 20,
            "codec": "pcm_s16le",
            "sample_rate_hz": 16000,
            "channels": 1,
            "payload_b64": base64.b64encode(raw).decode(),
            "sha256": sha256(raw),
        },
    )
    parsed = WireEnvelope.parse(json.dumps(message))
    assert parsed.payload["sha256"] == sha256(raw)


def test_audio_digest_mismatch_is_rejected():
    raw = b"\x01\x02" * 320
    message = envelope(
        "input.audio",
        "evt_1",
        "con_1",
        1,
        {
            "media_seq": 0,
            "pts_ms": 0,
            "duration_ms": 20,
            "codec": "pcm_s16le",
            "sample_rate_hz": 16000,
            "channels": 1,
            "payload_b64": base64.b64encode(raw).decode(),
            "sha256": "0" * 64,
        },
    )
    with pytest.raises(ProtocolError) as error:
        WireEnvelope.parse(json.dumps(message))
    assert error.value.code == "audio_digest"


def test_unknown_envelope_field_is_rejected():
    message = envelope("control.end", "evt_1", "con_1", 1, {"reason": "done"})
    message["unexpected"] = True
    with pytest.raises(ProtocolError) as error:
        WireEnvelope.parse(json.dumps(message))
    assert error.value.code == "unknown_field"


def test_audio_declared_length_must_match_format():
    raw = b"\x00\x00"
    message = envelope(
        "input.audio",
        "evt_1",
        "con_1",
        1,
        {
            "media_seq": 0,
            "pts_ms": 0,
            "duration_ms": 20,
            "codec": "pcm_s16le",
            "sample_rate_hz": 16000,
            "channels": 1,
            "payload_b64": base64.b64encode(raw).decode(),
            "sha256": sha256(raw),
        },
    )
    with pytest.raises(ProtocolError) as error:
        WireEnvelope.parse(json.dumps(message))
    assert error.value.code == "audio_length_mismatch"


def test_unsupported_session_negotiation_is_rejected():
    message = envelope(
        "session.start",
        "evt_1",
        "con_1",
        1,
        {
            "protocol": "VW/1",
            "client": {"name": "test", "version": "1"},
            "input_format": {
                "codec": "opus",
                "sample_rate_hz": 48000,
                "channels": 1,
                "frame_ms": 20,
            },
            "output_format": {
                "codec": "pcm_s16le",
                "sample_rate_hz": 16000,
                "channels": 1,
                "frame_ms": 20,
            },
            "capabilities": [],
        },
    )
    with pytest.raises(ProtocolError) as error:
        WireEnvelope.parse(json.dumps(message))
    assert error.value.code == "unsupported_format"
