# ADR-002: Make a hash-chained SQLite event trace canonical and name delivery semantics

**Status:** accepted for the local vertical slice  
**Date:** 2026-08-12

## Context

Voice sessions cannot be audited from application log lines alone. A reviewer must know which input was accepted, which decision changed state, which effect was intended, what a provider returned, what audio was sent or acknowledged, and whether a retry applied a side effect twice. Reconnect also requires durable acknowledgement and deduplication cursors. At the same time, storing raw audio and transcripts by default would create unnecessary privacy exposure, and claiming generic exactly-once behavior would be false.

An NDJSON file is easy to inspect but awkward for atomic event/idempotency updates, uniqueness constraints, and concurrent sessions. A remote database or broker would violate the local dependency goal. Full event sourcing with process-crash restoration of live sockets is beyond the slice, but deterministic decision replay is required.

## Decision

Use local SQLite in WAL mode as the canonical store. The application append API is immutable. Each event has a globally monotonic store sequence, a contiguous per-session trace sequence, stable ID, schema version, causal identifiers, canonical payload hash, prior-event hash, event hash, state version, and post-event state digest. Hash chains and public replay cursors are per session; the store sequence preserves the database-wide append order. A transaction appends state-changing events, advances the session cursor, and reserves any tool idempotency entry required before an effect. Snapshots are disposable acceleration only.

Default traces retain media timing, byte length, codec, and SHA-256 but not raw audio. Transcripts use a configured full/redacted/digest-only policy, defaulting to redacted. Resume tokens, secrets, and raw DTMF never enter persisted payloads. Optional retained media is an explicitly enabled content-addressed artifact and is not encrypted by VoiceWeave v1.

Decision replay verifies the hash chain, feeds recorded domain events through a fresh reducer, and compares every state digest and effect intent. Audit replay renders the recorded causal narrative. Media replay requires retained bytes or repository fixture references and writes a new trace. Replay disables external side effects.

Delivery guarantees are stated per effect: client inputs are at-least-once on transport and exactly-once at reducer admission; durable server controls have at-least-once semantics across resume through a new idempotent state-sync projection rather than old-envelope replay; audio is ordered best effort within one playback epoch and never replayed across reconnect; local SQLite tool mutations are exactly once because reservation and mutation share a transaction; external tool guarantees depend on provider idempotency and otherwise preserve outcome uncertainty.

## Consequences

SQLite supplies uniqueness, atomic local tool behavior, portable packaging, and a queryable evidence artifact without another service. The hash chain detects modification but is not a signature or proof against an attacker able to rewrite the entire store. The trace is replayable for decisions even when raw audio is absent because provider outcomes and accepted transcript finals are canonical events; media-path replay remains conditional.

The trace writer is part of the safety path. If its bounded queue or database becomes unavailable, the runtime throttles ordinary media and then fails closed rather than continuing untraced. This may reduce availability but preserves the project's audit contract. Active-session process recovery is not promised: after a crash, the trace can be inspected and replayed, but the call does not resume automatically.

## Rejected alternatives

Plain logs were rejected because they lack schemas, uniqueness, atomic idempotency, and reproducible state. NDJSON as the sole store was rejected because safe concurrent append and atomic mutation bookkeeping would require rebuilding database behavior. A message broker plus external database was rejected as unnecessary infrastructure. Storing every audio byte by default was rejected on privacy and artifact-size grounds. Replaying old audio after reconnect was rejected because delivery does not establish audibility and repeated speech can be misleading or unsafe.

## Verification

The verifier must detect a changed byte at the exact trace sequence, duplicate/conflicting event IDs, sequence gaps, state-version errors, artifact digest mismatch, and unsupported schema versions. B04 must prove duplicate input applies once and old audio is not replayed. B07 must prove one local mutation. B12 must prove tamper detection. Decision replay for B01–B14 must reach the recorded state digest, while privacy tests scan the SQLite main database, WAL, exports, reports, and errors for forbidden values.
