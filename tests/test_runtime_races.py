import asyncio
import json

from voiceweave.benchmark import (
    RESUME_INPUT,
    RESUME_OUTPUT,
    MemoryConnection,
    _feed_fixture,
    _new_actor,
    _wait,
    scenario_b02,
    scenario_b10,
)
from voiceweave.clock import RealClock, VirtualClock
from voiceweave.protocol import WireEnvelope, envelope
from voiceweave.runtime import ACTOR_SESSION


def test_blocked_old_epoch_send_cannot_cross_clear(tmp_path):
    result = asyncio.run(scenario_b02(tmp_path / "race.sqlite3", 17))
    assert result["passed"]
    assert result["stale_audio_sent"] == 0
    assert result["stale_audio_dropped"] >= 1


def test_actor_control_reserve_survives_media_flood(tmp_path):
    result = asyncio.run(scenario_b10(tmp_path / "pressure.sqlite3", 18))
    assert result["passed"]
    assert result["queue_high_water"] <= result["queue_capacity"]
    assert result["rejected_media"] > 0
    assert result["safety_control_admitted"]


def test_old_connection_cannot_mutate_or_suspend_after_resume(tmp_path):
    async def run():
        runtime, actor, _, seq = await _new_actor(
            tmp_path / "resume.sqlite3", 19, clock=VirtualClock()
        )
        seq, _ = await _feed_fixture(actor, seq, 0, "monday")
        await _wait(lambda: actor.state.current_turn_id is None)
        old_connection = actor.connection_id
        await actor.transport_lost(old_connection, "drop")
        replacement = MemoryConnection()
        assert await actor.resume(
            "con_replacement",
            actor.resume_token,
            0,
            actor.state.last_client_seq,
            replacement.send,
            RESUME_INPUT,
            RESUME_OUTPUT,
        )
        stale = envelope(
            "control.handoff_request",
            "evt_stale_connection",
            old_connection,
            seq,
            {"reason": "must_not_apply"},
            session_id=actor.session_id,
        )
        await actor.handle(WireEnvelope.parse(json.dumps(stale)))
        assert actor.state.owner == "AGENT"
        assert not await actor.transport_lost(old_connection, "late_close")
        assert actor.state.lifecycle == "ACTIVE"
        await actor.end("test_complete")
        await actor.stop()
        runtime.store.close()

    asyncio.run(run())


def test_resume_window_starts_at_transport_loss(tmp_path):
    async def run():
        clock = VirtualClock()
        runtime, actor, _, _ = await _new_actor(tmp_path / "deadline.sqlite3", 20, clock=clock)
        await clock.sleep_ms(50_000)
        await actor.transport_lost(actor.connection_id, "late_drop")
        replacement = MemoryConnection()
        assert await actor.resume(
            "con_after_long_call",
            actor.resume_token,
            0,
            actor.state.last_client_seq,
            replacement.send,
            RESUME_INPUT,
            RESUME_OUTPUT,
        )
        await actor.end("test_complete")
        await actor.stop()
        runtime.store.close()

    asyncio.run(run())


def test_provider_completions_mutate_only_on_actor_task(tmp_path):
    async def run():
        runtime, actor, _, seq = await _new_actor(tmp_path / "authority.sqlite3", 21)
        task_names = []
        original = runtime.store.append

        def recording_append(*args, **kwargs):
            task_names.append(ACTOR_SESSION.get() or "none")
            return original(*args, **kwargs)

        runtime.store.append = recording_append
        seq, _ = await _feed_fixture(actor, seq, 0, "monday")
        await _wait(lambda: actor.state.current_turn_id is None)
        assert task_names
        assert set(task_names) == {actor.session_id}
        await actor.end("test_complete")
        await actor.stop()
        runtime.store.close()

    asyncio.run(run())


def test_transport_loss_fences_late_tts_without_provider_failure(tmp_path):
    async def run():
        runtime, actor, connection, seq = await _new_actor(
            tmp_path / "suspend-tts.sqlite3", 54, clock=RealClock()
        )
        seq, _ = await _feed_fixture(actor, seq, 0, "friday")
        await _wait(lambda: any(item.get("type") == "output.audio" for item in connection.messages))
        epoch = actor.state.playback_epoch

        await actor.transport_lost(actor.connection_id, "test_disconnect")
        await asyncio.sleep(0.2)

        assert actor.state.lifecycle == "SUSPENDED"
        assert actor.state.playback_epoch == epoch + 1
        assert actor.state.output.pending_clear is not None
        rows = runtime.store.events(actor.session_id)
        kinds = [str(row["kind"]) for row in rows]
        failures = [str(row["payload_json"]) for row in rows if row["kind"] == "provider.failure"]
        assert "provider.failure" not in kinds, failures
        assert "turn.failed" not in kinds
        assert "audio.dropped_stale" in kinds
        await runtime.shutdown()
        runtime.store.close()

    asyncio.run(run())
