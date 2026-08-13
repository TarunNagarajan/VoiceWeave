# ADR-001: Use a modular monolith with one actor per session

**Status:** accepted for the local vertical slice  
**Date:** 2026-08-12

## Context

VoiceWeave must order caller media, provider callbacks, tool outcomes, cancellation, transport loss, resume, and handoff without conflating them with network request lifetimes. The design also has to run on Windows and Linux from a clean checkout, remain deterministic under injected faults, and be implementable without infrastructure services. Multiple processes or microservices would introduce distributed ordering, deployment, and observability work before the single-session semantics are proven.

Ordinary shared mutable state guarded by locks would allow providers and transport callbacks to make state changes in whichever order the event loop happens to schedule them. A single global event loop handler would serialize everything but create cross-session head-of-line blocking and unclear task ownership.

## Decision

Use one Python asyncio runtime process with one actor task per live session. The actor is the only serialization boundary for that session. Transport and provider tasks submit typed commands to a bounded priority mailbox. The actor converts commands to domain events and effect intents, persists the events, applies them through a pure reducer, checks invariants, and then dispatches effects. Provider results return as commands rather than mutating state.

The runtime supervisor owns connection tasks, session actors, the trace writer, and global tool concurrency. A session actor owns its STT stream, current LLM and TTS tasks, tool tasks, playback writer, and resume timer through structured task scopes. Cross-session work is isolated except for explicit global bounds. The deterministic simulator remains a separate OS process and speaks the real WebSocket protocol.

Module boundaries are enforced by imports and tests: state code has no transport/provider imports; provider adapters have no reducer access; simulator code is not a runtime dependency; Plivo-specific fields exist only under the transport adapter.

## Consequences

The design gives deterministic per-session ordering, direct cancellation ownership, simple local operation, and traces whose order can be reasoned about. Different sessions still progress concurrently because provider calls are child tasks, not awaited inside the actor's command loop. A slow or failing session cannot mutate another session, though the shared trace writer and global tool semaphore require bounded admission.

The actor can become a bottleneck if command work is allowed to block. Therefore reducer work, validation, and trace transactions must be short; codec-heavy or provider work stays outside the actor. Mailbox age is a measured SLO. A runtime process crash ends active sessions in v1. Trace data remains available to its last committed transaction, but multi-node recovery is not implied.

The boundary is intentionally splittable later. If measurement justifies provider workers or a distributed session owner, typed commands, events, effect IDs, epochs, and state versions provide the contract. Such a split needs a new ADR and must preserve ordering and delivery semantics.

## Rejected alternatives

“One coroutine pipeline per conversation” without a reducer was rejected because overlapping tool and cancellation callbacks would still mutate ad hoc state and replay could not verify decisions. A global actor was rejected because one slow session would affect all sessions and per-session ownership would be obscured. Provider-specific pipelines were rejected because lifecycle and safety policy would be duplicated. Microservices plus a broker were rejected because they add distributed failure modes, deployment requirements, and architecture theater without evidence that the local control plane needs them.

## Verification

Tests must prove that all state-changing calls pass through the actor and reducer; two sessions can interleave without sharing IDs/state; provider callbacks arriving in different schedules yield the defined trace order; mailbox and global bounds hold under B10 and B13; actor shutdown leaves no child tasks; and no provider/Plivo type is imported by state modules.

