from voiceweave.models import DomainEvent, SessionState
from voiceweave.reducer import reduce_state
from voiceweave.trace import TraceStore


def test_default_trace_redacts_secret_dtmf_and_pii(tmp_path):
    db = tmp_path / "privacy.sqlite3"
    store = TraceStore(db, privacy="redacted")
    state = SessionState("ses_privacy")
    store.create_session(state.session_id, "token-hash", 1000, state)
    state = reduce_state(state, DomainEvent("session.created", {"session_id": state.session_id}))
    store.append(
        state.session_id,
        state,
        DomainEvent(
            "privacy.fixture",
            {
                "sample_secret": "TOP-SECRET",
                "digit": "4",
                "text": "Call me at 555-123-4567 or a@b.example",
            },
            event_id="evt_privacy",
            state_changing=False,
        ),
    )
    export = tmp_path / "trace.jsonl"
    store.export_jsonl(export)
    store.close()
    content = export.read_text(encoding="utf-8")
    assert "TOP-SECRET" not in content
    assert "555-123-4567" not in content
    assert "a@b.example" not in content
    assert "dtmf:redacted" in content
