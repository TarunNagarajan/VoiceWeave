from __future__ import annotations

import json

from voiceweave.cli import main
from voiceweave.models import DomainEvent, SessionState
from voiceweave.reducer import reduce_state
from voiceweave.trace import TraceStore


def _trace(path) -> None:
    store = TraceStore(path, privacy="full")
    state = SessionState("ses_cli")
    store.create_session(state.session_id, "token-hash", 1000, state)
    event = DomainEvent("session.created", {"metadata": {"email": "person@example.com"}})
    state = reduce_state(state, event)
    store.append(state.session_id, state, event)
    store.close()


def test_trace_inspect_report_and_export_are_successful_and_read_only(tmp_path, capsys):
    db = tmp_path / "trace.sqlite3"
    _trace(db)
    before = db.read_bytes()

    assert main(["trace", "inspect", str(db)]) == 0
    assert main(["report", str(db), "--format", "json"]) == 0
    exported = tmp_path / "trace.jsonl"
    assert (
        main(
            [
                "trace",
                "export",
                str(db),
                "--format",
                "jsonl",
                "--privacy",
                "redacted",
                "--out",
                str(exported),
            ]
        )
        == 0
    )

    assert db.read_bytes() == before
    assert "person@example.com" not in exported.read_text(encoding="utf-8")
    record = json.loads(exported.read_text(encoding="utf-8").splitlines()[0])
    assert record["export_privacy"] == "redacted"
    assert "source_event_hash" in record
    assert capsys.readouterr().err == ""


def test_cli_rejects_unimplemented_or_unknown_simulator_modes(capsys):
    assert (
        main(
            [
                "sim",
                "run",
                "parcel-reschedule",
                "--url",
                "ws://127.0.0.1:1/v1/stream",
                "--adapter",
                "plivo",
            ]
        )
        == 3
    )
    assert main(["demo", "--scenario", "unknown"]) == 3
    assert "Plivo boundary" in capsys.readouterr().err
