import sqlite3

import pytest

from voiceweave.models import DomainEvent, SessionState
from voiceweave.trace import TraceError, TraceStore, replay_decision, verify_trace


def test_hash_chain_and_decision_replay(tmp_path):
    db = tmp_path / "trace.sqlite3"
    store = TraceStore(db, privacy="full")
    state = SessionState("ses_trace")
    store.create_session(state.session_id, "token-hash", 1000, state)
    state = __import__("voiceweave.reducer", fromlist=["reduce_state"]).reduce_state(
        state, DomainEvent("session.created", {"session_id": state.session_id})
    )
    store.append(
        state.session_id,
        state,
        DomainEvent("session.created", {"session_id": state.session_id}, event_id="evt_1"),
    )
    store.close()
    assert verify_trace(db)["ok"]
    assert replay_decision(db)["ok"]
    connection = sqlite3.connect(db)
    connection.execute(
        "UPDATE events SET payload_json=? WHERE event_id='evt_1'", ('{"tampered":true}',)
    )
    connection.commit()
    connection.close()
    with pytest.raises(TraceError):
        verify_trace(db)


def test_replay_controlling_flag_is_hashed(tmp_path):
    db = tmp_path / "flag.sqlite3"
    store = TraceStore(db, privacy="full")
    state = SessionState("ses_flag")
    store.create_session(state.session_id, "token-hash", 1000, state)
    event = DomainEvent("session.created", {}, event_id="evt_flag")
    state = __import__("voiceweave.reducer", fromlist=["reduce_state"]).reduce_state(state, event)
    store.append(state.session_id, state, event)
    store.close()
    connection = sqlite3.connect(db)
    connection.execute("UPDATE events SET state_changing=0 WHERE event_id='evt_flag'")
    connection.commit()
    connection.close()
    with pytest.raises(TraceError, match="event hash mismatch at trace_seq 1"):
        verify_trace(db)
    with pytest.raises(TraceError, match="event hash mismatch at trace_seq 1"):
        replay_decision(db)


def test_verify_and_replay_do_not_modify_source_and_use_source_privacy(tmp_path):
    db = tmp_path / "full.sqlite3"
    store = TraceStore(db, privacy="full")
    state = SessionState("ses_full")
    store.create_session(state.session_id, "token-hash", 1000, state)
    events = [
        DomainEvent("session.created", {}, event_id="evt_1"),
        DomainEvent("session.activated", {"connection_id": "con_1"}, event_id="evt_2"),
        DomainEvent(
            "turn.opened",
            {"turn_id": "turn_1", "transcript": "Email a@b.example"},
            event_id="evt_3",
        ),
    ]
    reduce_state = __import__("voiceweave.reducer", fromlist=["reduce_state"]).reduce_state
    for event in events:
        state = reduce_state(state, event)
        store.append(state.session_id, state, event)
    store.close()
    before = db.read_bytes()
    assert verify_trace(db)["ok"]
    assert replay_decision(db)["ok"]
    assert db.read_bytes() == before
