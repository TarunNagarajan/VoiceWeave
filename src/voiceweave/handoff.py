from __future__ import annotations

from typing import Any

from .models import SessionState


def build_summary(
    state: SessionState, *, handoff_id: str, reason: str, trace_cursor: int, state_digest: str
) -> dict[str, Any]:
    facts = [
        {
            "name": fact.name,
            "value": fact.value,
            "source_event_id": fact.source_event_id,
            "confirmed": fact.confirmed,
        }
        for fact in state.facts
    ]
    outcomes = []
    for tool in state.tools:
        outcomes.append(
            {
                "tool": tool.tool,
                "call_id": tool.call_id,
                "status": tool.status.lower(),
                "outcome_certainty": tool.outcome_certainty,
                "idempotency_key_suffix": tool.idempotency_key[-4:],
                "provider_operation_id": tool.provider_operation_id,
            }
        )
    last_utterance = None
    for turn in reversed(state.turns):
        if turn.transcript:
            last_utterance = {"text": turn.transcript, "source_event_id": f"turn:{turn.turn_id}"}
            break
    flags = []
    open_questions = []
    if any(tool.status == "OUTCOME_UNKNOWN" for tool in state.tools):
        flags.append("do_not_repeat_mutation_without_reconciliation")
        open_questions.append(
            "Confirm whether the mutation was applied before attempting it again."
        )
    played = state.output.played_ms
    return {
        "schema_version": 1,
        "handoff_id": handoff_id,
        "session_id": state.session_id,
        "reason": {"code": reason, "detail": reason.replace("_", " ")},
        "caller_intent": "reschedule delivery"
        if any(f.name == "order_id" for f in state.facts)
        else "voice session",
        "confirmed_facts": facts,
        "unconfirmed_or_disputed": [],
        "tool_outcomes": outcomes,
        "last_user_utterance": last_utterance,
        "open_questions": open_questions,
        "safety_flags": flags,
        "audio_audibility": {
            "last_known_played_text": None,
            "certainty": "simulator_acknowledged" if played else "unknown",
        },
        "trace_cursor": trace_cursor,
        "state_digest": state_digest,
    }
