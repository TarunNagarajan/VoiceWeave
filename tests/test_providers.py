import asyncio

from voiceweave.clock import VirtualClock
from voiceweave.providers import AudioFrame, FixtureSTT, UtteranceFixture, pcm_fixture


def test_fixture_stt_is_media_backed():
    async def run():
        fixture = UtteranceFixture("x", "Move order 31415 to Friday.", pcm_fixture("x", 3))
        stt = FixtureSTT((fixture,), VirtualClock(), 0)
        events = []
        for index, data in enumerate(fixture.frames):
            events.extend(
                await stt.send_audio(AudioFrame(index, index * 20, 20, "pcm_s16le", 16000, 1, data))
            )
        return events

    events = asyncio.run(run())
    assert any(event.kind == "final" and "31415" in event.text for event in events)
