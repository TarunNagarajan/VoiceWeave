# ADR-006: Trace schema v2 hashes replay authority

Status: accepted, 2026-08-12.

Canonical event hashes include `state_changing` and every stored field used by verification or decision replay. Verification checks schema version, global and per-session sequence order, payload hash, previous hash, event hash, event-ID index, final session digest, and artifact hashes before replay begins. Replay uses each session's recorded privacy policy and reproduces every state version and digest.

Schema-v1 traces are historical and are not accepted as release evidence. Verification, replay, inspection, reporting, and export use SQLite read-only/query-only connections. Exported records retain source hashes as provenance labels but do not present them as hashes of transformed export payloads.
