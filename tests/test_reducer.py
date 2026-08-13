import pytest

from voiceweave.models import DomainEvent, SessionState
from voiceweave.reducer import InvariantError, assert_invariants, reduce_state


def apply(state, kind, payload):
    return reduce_state(state, DomainEvent(kind, payload))


def test_epochs_and_terminal_state_are_monotonic():
    state = SessionState("ses_test")
    state = apply(state, "session.created", {})
    state = apply(state, "session.activated", {"connection_id": "con_1"})
    state = apply(state, "authority.epoch_advanced", {"old_epoch": 0, "new_epoch": 1})
    state = apply(state, "playback.epoch_advanced", {"old_epoch": 0, "new_epoch": 1})
    assert state.authority_epoch == 1 and state.playback_epoch == 1
    with pytest.raises(InvariantError):
        apply(state, "authority.epoch_advanced", {"old_epoch": 1, "new_epoch": 1})


def test_tool_requires_reservation_and_unknown_is_not_known():
    state = SessionState("ses_test")
    state = apply(state, "session.created", {})
    state = apply(state, "session.activated", {"connection_id": "con_1"})
    state = apply(
        state, "turn.opened", {"turn_id": "turn_1", "transcript": "Move order 31415 to Monday."}
    )
    with pytest.raises(InvariantError):
        apply(state, "tool.started", {"call_id": "call_1"})
    state = apply(
        state,
        "tool.reserved",
        {
            "call_id": "call_1",
            "tool": "reschedule_delivery",
            "idempotency_key": "key",
            "argument_digest": "args",
            "turn_id": "turn_1",
        },
    )
    state = apply(state, "tool.started", {"call_id": "call_1"})
    state = apply(state, "tool.unknown", {"call_id": "call_1"})
    assert_invariants(state)
    assert state.find_tool("call_1").outcome_certainty == "unknown"
