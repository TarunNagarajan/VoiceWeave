import base64

import pytest

from voiceweave.plivo import PlivoFixtureError, inbound, outbound, validate_fixtures


def test_offline_plivo_fixture_translation(tmp_path):
    start = inbound(
        {
            "event": "start",
            "start": {
                "streamId": "s",
                "mediaFormat": {"encoding": "audio/x-l16", "sampleRate": 16000, "channels": 1},
            },
        }
    )
    assert start["type"] == "session.start"
    audio = inbound(
        {"event": "media", "media": {"payload": base64.b64encode(b"\x00\x01" * 10).decode()}},
        codec="pcm_s16le",
        sample_rate_hz=16000,
    )
    assert audio["type"] == "input.audio"
    assert outbound({"type": "output.clear", "payload": {}})["event"] == "clearAudio"


def test_media_codec_must_come_from_start_negotiation():
    message = {"event": "media", "media": {"payload": base64.b64encode(b"\x00" * 160).decode()}}
    with pytest.raises(PlivoFixtureError, match="negotiated"):
        inbound(message)
    pcmu = inbound(message, codec="pcmu", sample_rate_hz=8000)
    assert pcmu["payload"]["codec"] == "pcmu"


def test_repository_plivo_fixtures_validate():
    assert validate_fixtures("fixtures/plivo") == {
        "ok": True,
        "fixtures": 2,
        "adapter": "offline_protocol_fixture",
    }
