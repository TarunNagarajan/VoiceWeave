from __future__ import annotations

from dataclasses import replace
from typing import Any

from .models import DomainEvent, Fact, HandoffState, SessionState, ToolState, Turn, replace_turn


class InvariantError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code


OBSERVATION_PREFIXES = (
    "wire.",
    "provider.",
    "effect.",
    "metric.",
    "fault.",
    "queue.",
    "audio.generated",
    "transcript.partial",
    "speech.",
    "invariant.",
    "shutdown.",
)


def _bump(state: SessionState, **kwargs: Any) -> SessionState:
    return replace(state, state_version=state.state_version + 1, **kwargs)


def _with_tool(state: SessionState, tool: ToolState) -> SessionState:
    existing = state.find_tool(tool.call_id)
    if existing is None:
        return replace(state, tools=state.tools + (tool,))
    return replace(
        state, tools=tuple(tool if item.call_id == tool.call_id else item for item in state.tools)
    )


def reduce_state(state: SessionState, event: DomainEvent) -> SessionState:
    """Pure state transition function. It has no clock, provider, transport, or database access."""
    if not event.state_changing or event.kind.startswith(OBSERVATION_PREFIXES):
        return state
    p = event.payload
    kind = event.kind

    if state.lifecycle in {"CLOSED", "FAILED"} and kind not in {"session.closed", "session.failed"}:
        raise InvariantError("terminal_state", f"cannot apply {kind} after {state.lifecycle}")

    if kind == "session.created":
        return _bump(state, lifecycle="CREATED")
    if kind == "session.activated":
        if state.lifecycle != "CREATED":
            raise InvariantError("activate_lifecycle", "only a created session can activate")
        return _bump(state, lifecycle="ACTIVE", connection_id=p.get("connection_id"))
    if kind == "connection.bound":
        if state.connection_id is not None and state.connection_id != p["connection_id"]:
            raise InvariantError(
                "single_connection", "a second connection cannot bind before unbind"
            )
        return _bump(state, connection_id=p["connection_id"])
    if kind == "connection.unbound":
        return _bump(state, connection_id=None)
    if kind == "session.suspended":
        if state.lifecycle != "ACTIVE":
            raise InvariantError("suspend_lifecycle", "only an active session can suspend")
        return _bump(
            state,
            lifecycle="SUSPENDED",
            connection_id=None,
        )
    if kind == "session.resumed":
        if state.lifecycle != "SUSPENDED":
            raise InvariantError("resume_lifecycle", "only suspended sessions can resume")
        return _bump(
            state,
            lifecycle="ACTIVE",
            connection_id=p["connection_id"],
            last_client_seq=max(
                state.last_client_seq, int(p.get("client_ack", state.last_client_seq))
            ),
            last_server_seq=max(
                state.last_server_seq, int(p.get("server_ack", state.last_server_seq))
            ),
            playback_epoch=state.playback_epoch + 1,
        )
    if kind == "session.degraded":
        reason = str(p["reason"])
        reasons = (
            state.degradation_reasons
            if reason in state.degradation_reasons
            else state.degradation_reasons + (reason,)
        )
        return _bump(state, health="DEGRADED", degradation_reasons=reasons)
    if kind == "session.health_cleared":
        reason = str(p["reason"])
        reasons = tuple(item for item in state.degradation_reasons if item != reason)
        return _bump(
            state, health="HEALTHY" if not reasons else "DEGRADED", degradation_reasons=reasons
        )
    if kind == "turn.opened":
        if state.current_turn_id is not None:
            current = state.current_turn()
            if current and current.phase not in {"COMPLETED", "CANCELLED", "FAILED"}:
                raise InvariantError("one_current_turn", "cannot open a second nonterminal turn")
        new_turn = Turn(
            turn_id=p["turn_id"],
            phase="READY",
            authority_epoch=state.authority_epoch,
            transcript=p.get("transcript"),
        )
        return _bump(state, turns=state.turns + (new_turn,), current_turn_id=new_turn.turn_id)
    if kind == "turn.phase_changed":
        phase_turn = state.current_turn()
        if phase_turn is None:
            raise InvariantError("turn_missing", "phase change without current turn")
        updated = replace(
            phase_turn,
            phase=p["phase"],
            generation_id=p.get("generation_id", phase_turn.generation_id),
        )
        return _bump(replace_turn(state, updated))
    if kind == "turn.text_appended":
        text_turn = state.current_turn()
        if text_turn is None:
            raise InvariantError("turn_missing", "text without current turn")
        return _bump(
            replace_turn(
                state, replace(text_turn, generated_text=text_turn.generated_text + str(p["text"]))
            )
        )
    if kind == "turn.cancelled":
        turn_id = p["turn_id"]
        cancelled_turn = next((item for item in state.turns if item.turn_id == turn_id), None)
        if cancelled_turn is None:
            raise InvariantError("turn_missing", "cancelled turn does not exist")
        updated = replace(
            cancelled_turn,
            phase="CANCELLED",
            cancelled=True,
            played_ms=int(p.get("played_ms", cancelled_turn.played_ms)),
        )
        current_id = None if state.current_turn_id == turn_id else state.current_turn_id
        return _bump(replace_turn(state, updated), current_turn_id=current_id)
    if kind == "turn.completed":
        completed_turn = state.current_turn()
        if completed_turn is None:
            raise InvariantError("turn_missing", "completed turn does not exist")
        updated = replace(completed_turn, phase="COMPLETED")
        return _bump(replace_turn(state, updated), current_turn_id=None)
    if kind == "turn.failed":
        failed_turn = state.current_turn()
        if failed_turn is None:
            raise InvariantError("turn_missing", "failed turn does not exist")
        return _bump(
            replace_turn(state, replace(failed_turn, phase="FAILED")), current_turn_id=None
        )
    if kind == "authority.epoch_advanced":
        new_epoch = int(p["new_epoch"])
        if new_epoch <= state.authority_epoch:
            raise InvariantError("authority_monotonic", "authority epoch decreased or repeated")
        return _bump(state, authority_epoch=new_epoch)
    if kind == "playback.epoch_advanced":
        new_epoch = int(p["new_epoch"])
        if new_epoch <= state.playback_epoch:
            raise InvariantError("playback_monotonic", "playback epoch decreased or repeated")
        return _bump(state, playback_epoch=new_epoch)
    if kind == "fact.confirmed":
        fact = Fact(
            name=p["name"],
            value=str(p["value"]),
            source_event_id=p["source_event_id"],
            confirmed=True,
            version=int(p.get("version", 1)),
        )
        facts = tuple(item for item in state.facts if item.name != fact.name) + (fact,)
        return _bump(state, facts=facts)
    if kind == "fact.superseded":
        name = p["name"]
        facts = tuple(item for item in state.facts if item.name != name)
        return _bump(state, facts=facts)
    if kind == "tool.reserved":
        tool = ToolState(
            call_id=p["call_id"],
            tool=p["tool"],
            idempotency_key=p["idempotency_key"],
            argument_digest=p["argument_digest"],
            status="RESERVED",
            turn_id=p.get("turn_id"),
        )
        return _bump(_with_tool(state, tool))
    if kind == "tool.started":
        started_tool = state.find_tool(p["call_id"])
        if started_tool is None or started_tool.status not in {"RESERVED", "RUNNING"}:
            raise InvariantError("tool_reservation", "tool started without a durable reservation")
        return _bump(
            _with_tool(
                state,
                replace(
                    started_tool,
                    status="RUNNING",
                    provider_operation_id=p.get("provider_operation_id"),
                ),
            )
        )
    if kind in {"tool.succeeded", "tool.failed", "tool.unknown", "tool.reconciled"}:
        outcome_tool = state.find_tool(p["call_id"])
        if outcome_tool is None:
            raise InvariantError("tool_missing", "tool outcome does not have a proposal")
        status = {
            "tool.succeeded": "SUCCEEDED",
            "tool.failed": "FAILED_KNOWN",
            "tool.unknown": "OUTCOME_UNKNOWN",
            "tool.reconciled": "RECONCILED_SUCCEEDED" if p.get("success") else "RECONCILED_FAILED",
        }[kind]
        certainty = (
            "known"
            if status in {"SUCCEEDED", "FAILED_KNOWN", "RECONCILED_SUCCEEDED", "RECONCILED_FAILED"}
            else "unknown"
        )
        return _bump(
            _with_tool(
                state,
                replace(
                    outcome_tool,
                    status=status,
                    outcome_certainty=certainty,
                    result=p.get("result"),
                    provider_operation_id=p.get(
                        "provider_operation_id", outcome_tool.provider_operation_id
                    ),
                ),
            )
        )
    if kind == "output.clear_requested":
        if int(p["new_epoch"]) != state.playback_epoch:
            raise InvariantError("clear_epoch", "clear must target the current playback epoch")
        pending = {
            "clear_id": p["clear_id"],
            "invalidated_epoch": int(p["invalidated_epoch"]),
            "new_epoch": int(p["new_epoch"]),
            "reason": p.get("reason", "unknown"),
        }
        return _bump(
            replace(state, output=replace(state.output, pending_clear=pending, queued_ms=0))
        )
    if kind == "output.clear_acknowledged":
        return _bump(
            replace(
                state,
                output=replace(
                    state.output,
                    pending_clear=None,
                ),
            )
        )
    if kind == "audio.enqueued":
        if int(p["playback_epoch"]) != state.playback_epoch:
            raise InvariantError("stale_audio_enqueue", "audio was enqueued for an old epoch")
        queued = state.output.queued_ms + int(p.get("duration_ms", 0))
        if queued > 400:
            raise InvariantError("playback_bound", "playback queue exceeded 400 ms")
        output = replace(
            state.output,
            queued_ms=queued,
            generated_ms=state.output.generated_ms + int(p.get("duration_ms", 0)),
            next_audio_seq=max(state.output.next_audio_seq, int(p["audio_seq"]) + 1),
        )
        return _bump(replace(state, output=output))
    if kind == "audio.sent":
        if int(p["playback_epoch"]) != state.playback_epoch:
            raise InvariantError("stale_audio_send", "audio was sent for an old epoch")
        output = replace(
            state.output,
            sent_ms=state.output.sent_ms + int(p.get("duration_ms", 0)),
            last_audio_seq=max(state.output.last_audio_seq, int(p["audio_seq"])),
            queued_ms=max(0, state.output.queued_ms - int(p.get("duration_ms", 0))),
        )
        return _bump(replace(state, output=output))
    if kind == "audio.acknowledged":
        output = replace(
            state.output,
            played_ms=max(
                state.output.played_ms, int(p.get("played_through_ms", state.output.played_ms))
            ),
        )
        return _bump(replace(state, output=output))
    if kind == "audio.dropped_stale":
        return _bump(
            replace(
                state, output=replace(state.output, stale_dropped=state.output.stale_dropped + 1)
            )
        )
    if kind == "client.acknowledged":
        client_seq = int(p.get("client_seq", state.last_client_seq))
        server_seq = int(p.get("server_seq", state.last_server_seq))
        if client_seq < state.last_client_seq or server_seq < state.last_server_seq:
            raise InvariantError("ack_monotonic", "acknowledgement cursor moved backwards")
        return _bump(
            state,
            last_client_seq=client_seq,
            last_server_seq=server_seq,
            last_media_seq=max(state.last_media_seq, int(p.get("media_seq", state.last_media_seq))),
        )
    if kind == "handoff.requested":
        if state.owner != "AGENT":
            raise InvariantError("handoff_owner", "handoff can begin only from agent ownership")
        handoff = HandoffState(p["handoff_id"], p["reason"], 1, p["summary"])
        return _bump(
            replace(
                state,
                owner="HANDOFF_PENDING",
                handoff=handoff,
                authority_epoch=state.authority_epoch + 1,
                playback_epoch=state.playback_epoch + 1,
                output=replace(state.output, queued_ms=0),
            )
        )
    if kind == "handoff.updated":
        if state.handoff is None:
            raise InvariantError("handoff_missing", "cannot update absent handoff")
        handoff = replace(
            state.handoff, summary_version=state.handoff.summary_version + 1, summary=p["summary"]
        )
        return _bump(state, handoff=handoff)
    if kind == "handoff.accepted":
        if state.handoff is None:
            raise InvariantError("handoff_missing", "cannot accept absent handoff")
        handoff = replace(state.handoff, accepted_by=p["operator_id"])
        return _bump(
            replace(
                state, owner="HUMAN", handoff=handoff, authority_epoch=state.authority_epoch + 1
            )
        )
    if kind == "session.terminating":
        return _bump(
            replace(
                state,
                lifecycle="TERMINATING",
                authority_epoch=state.authority_epoch + 1,
                playback_epoch=state.playback_epoch + 1,
                current_turn_id=None,
            )
        )
    if kind == "session.closed":
        if state.lifecycle != "TERMINATING":
            raise InvariantError("close_lifecycle", "session must terminate before close")
        return _bump(replace(state, lifecycle="CLOSED", connection_id=None, current_turn_id=None))
    if kind == "session.failed":
        return _bump(replace(state, lifecycle="FAILED", connection_id=None, current_turn_id=None))
    raise InvariantError("unknown_domain_event", f"reducer has no transition for {kind}")


def assert_invariants(state: SessionState) -> None:
    if state.state_version < 0:
        raise InvariantError("state_version", "state version is negative")
    if state.authority_epoch < 0 or state.playback_epoch < 0:
        raise InvariantError("epoch_negative", "epochs cannot be negative")
    current = [
        turn for turn in state.turns if turn.phase not in {"COMPLETED", "CANCELLED", "FAILED"}
    ]
    if len(current) > 1:
        raise InvariantError("one_current_turn", "more than one nonterminal turn exists")
    if state.lifecycle in {"CLOSED", "FAILED"} and state.connection_id is not None:
        raise InvariantError("terminal_connection", "terminal session still has a connection")
    if state.output.queued_ms > 400:
        raise InvariantError("playback_bound", "playback queue exceeded the 400 ms hard bound")
    seen_keys: set[str] = set()
    for tool in state.tools:
        if tool.idempotency_key in seen_keys:
            raise InvariantError("tool_key_unique", "duplicate idempotency key in session state")
        seen_keys.add(tool.idempotency_key)
        if tool.status == "OUTCOME_UNKNOWN" and tool.outcome_certainty == "known":
            raise InvariantError("unknown_outcome", "unknown tool outcome cannot be marked known")
    if state.owner in {"HANDOFF_PENDING", "HUMAN"} and state.current_turn_id is not None:
        turn = state.current_turn()
        if turn and turn.phase == "GENERATING":
            raise InvariantError(
                "handoff_autonomy", "autonomous generation remains active after handoff"
            )
    for fact in state.facts:
        if not fact.source_event_id or not fact.confirmed:
            raise InvariantError("fact_provenance", "confirmed fact lacks provenance")
