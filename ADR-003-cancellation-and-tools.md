# ADR-003: Fence cancelled output with epochs and treat tool outcome certainty separately

**Status:** accepted for the local vertical slice  
**Date:** 2026-08-12

## Context

A caller can interrupt after an LLM has emitted text, TTS has generated audio, the transport has queued frames, and a mutating tool has been dispatched. Provider cancellation is often cooperative and can race with late callbacks. Clearing an output buffer does not cancel model work, and cancelling model work does not remove queued audio. A tool timeout does not prove that a remote side effect failed. Any design that represents all of these with one cancellation flag can let stale speech escape or repeat a mutation.

## Decision

Maintain two persisted monotonic fences. `authority_epoch` controls which generation may create user-visible text, propose new tools, or own conversational decisions. `playback_epoch` controls which audio may be queued or sent. Barge-in, handoff, and other authority changes advance the first; barge-in, clear, reconnect, TTS restart, handoff, and termination advance the second. Every effect and callback carries the epoch at which it was created. The actor persists the epoch advance before dispatching cancellation or clear. Playback checks the current epoch immediately before enqueue and send, so late provider output is recorded and dropped even if cancellation is ignored.

Track audio as generated, queued, sent, and acknowledged played. On reconnect, invalidate the epoch and do not replay old audio. On clear, accept an acknowledgement where the client supports it; otherwise represent audibility as unknown.

Tool calls have separate proposal IDs and semantic idempotency keys. Policy checks allowlist, typed arguments, size, confirmed fact versions, current authority, concurrency, and attempt bounds before reservation. The unique reservation is durable before dispatch. Read-only calls may have one bounded retry. A mutating tool dispatched without a proven result becomes `OUTCOME_UNKNOWN` unless the adapter can reconcile; it is not retried automatically. Local delivery-tool mutation and idempotency completion share one SQLite transaction, permitting the restricted claim of exactly-once local mutation under duplicate delivery.

Barge-in cancels the conversational turn but does not invent a result for an in-flight mutation. The executor continues only to establish or reconcile outcome. A late known result updates structured session facts and the handoff summary but cannot revive old speech. Unknown outcome blocks a semantically duplicate mutation and triggers handoff policy.

## Consequences

Safety no longer depends on provider cooperation. It requires tagging every effect and checking epochs at the actual emission boundary, which adds fields and tests. The design can say exactly which old audio may have been heard only when acknowledgements exist; otherwise it states uncertainty. Correcting a caller request creates a new idempotency key because confirmed fact versions and normalized arguments change, while duplicate delivery of the same intent reuses the original result.

Some availability is sacrificed: an unknown mutating outcome may force handoff instead of a convenient retry. This is intentional. Future external adapters can improve availability by supporting native idempotency and reconciliation, but they cannot weaken the outcome model.

## Rejected alternatives

One boolean cancellation flag was rejected because it cannot distinguish conversational authority from buffered playback. Trusting LLM/TTS cancellation was rejected because providers may emit late data. Clearing audio alone was rejected because generation and tools could continue. Cancelling every in-flight tool was rejected because a remote mutation may already have committed. Retrying every timeout with the same arguments was rejected because providers without idempotency could apply the mutation twice. Including an attempt number in the idempotency key was rejected because it would defeat deduplication of the intended side effect.

## Verification

B02 must run an adversarial TTS that emits five frames after cancellation and observe zero stale frames sent, while a test-only no-fence control observes all five. B04 must invalidate old audio across resume. B07 must show one local mutation under duplicate proposal/completion and a non-idempotent negative control must show two. B08 must produce unknown status, no retry, a blocked duplicate, and a handoff safety flag. Property tests must prove epochs never decrement and stale callbacks cannot create output, tools, or ownership changes.
