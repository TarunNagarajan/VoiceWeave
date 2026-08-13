# VoiceWeave

VoiceWeave is a provider-neutral control plane for interruptible, replayable voice-agent sessions. Its central concern is temporal authority: speech, generated audio, tools, reconnects, overload, and human ownership can overlap, but only the current session actor and current playback epoch may change what happens next.

The repository runs locally without telecom or model credentials. It includes a strict VW/1 WebSocket stream, one bounded actor mailbox per session, deterministic streaming STT/LLM/TTS/tool adapters, barge-in epoch fencing, overload shedding with reserved safety capacity, reconnect/resume without audio replay, SQLite-backed idempotent local mutations, versioned human handoff, and schema-v2 hash-chained traces with read-only verification and decision replay. The Plivo edge is an offline protocol-fixture translator, not a live integration.

## See the product in under a minute

```powershell
python -m venv .venv
.venv\Scripts\python -m pip install -e ".[dev]"
.venv\Scripts\voiceweave demo --scenario parcel-reschedule --seed 7 --artifacts runs/demo
```

The command starts a server and a deterministic WebSocket client in separate processes. Real PCM fixture frames drive two turns: the agent begins a Friday response, the caller barges in with Monday, stale playback is fenced, one delivery mutation commits, the transport drops and resumes, and the session hands off and closes. The command writes a SQLite trace, simulator capture, replay result, and evidence report.

Inspect the evidence:

```powershell
.venv\Scripts\voiceweave trace verify runs/demo/session.sqlite3
.venv\Scripts\voiceweave replay runs/demo/session.sqlite3 --mode decision
.venv\Scripts\voiceweave trace inspect runs/demo/session.sqlite3 --tools
.venv\Scripts\voiceweave report runs/demo/session.sqlite3 --format text
.venv\Scripts\voiceweave bench --suite all --seed 7 --out runs/bench
.venv\Scripts\voiceweave plivo validate-fixtures fixtures/plivo
```

Linux uses `.venv/bin/voiceweave`. A configured server generates a random resume-signing secret unless `VOICEWEAVE_SERVER_SECRET` is present. The operator endpoint is disabled unless `VOICEWEAVE_OPERATOR_TOKEN` is configured; the CLI reads the same variable by default:

```powershell
$env:VOICEWEAVE_OPERATOR_TOKEN = "local-review-token"
.venv\Scripts\voiceweave serve --config configs/local.toml --run-dir runs/server
.venv\Scripts\voiceweave operator --url ws://127.0.0.1:8765/v1/operator --operator-id reviewer
```

## Runtime contract

Only a session actor applies reducer transitions or writes session/tool state. Its bounded priority mailbox reserves capacity for clear, handoff, end, resume, and failure commands. Provider and transport completions return as actor commands. Audio enqueue/send commands carry a playback epoch; stale commands are converted to auditable drops at actor admission. Barge-in and transport loss persist their epoch fence and clear intent before cancellation is dispatched.

VW/1 rejects unknown envelope/payload fields, unsupported media negotiation, oversized structures, invalid base64, and audio whose decoded byte length does not exactly match codec, rate, channel count, and declared duration. Resume is accepted only from `SUSPENDED`, inside the loss-anchored window, with matching media formats, monotonic cursors, a new connection ID, and a valid token. The replaced connection cannot mutate or suspend the session.

Every schema-v2 event hash covers all replay-controlling fields, including `state_changing`. Verification checks sequence continuity, payload digests, the per-session chain, event-ID index, session final digest, and retained artifacts. Verification, replay, inspection, reporting, and export open source traces read-only. Exports may strengthen privacy but cannot restore information removed by the source policy.

Local SQLite mutations are exactly once under duplicate delivery through a reserved idempotency key. Unknown external mutation outcomes are not retried blindly; they remain `OUTCOME_UNKNOWN` and move ownership toward human handoff. This is not a generic exactly-once claim for third-party providers.

## Evidence and scope

The authoritative local evidence is under `runs/release-demo-authoritative` and `runs/release-bench-authoritative`. On the documented Windows/Python 3.12.13 host, implementation digest `9df56640b023d0a2d0d4eb115d5930e0901fa7c42a170bfc4af1b6847098438b` passed B01–B14. With zero-delay deterministic adapters, 100 warm turns measured final fixture-frame acceptance to first output-audio callback at p50 284.96 ms, p95 426.24 ms, and p99 626.00 ms. Twenty blocked-writer interruptions measured p95 45.06 ms to clear; 7,803 actor commands measured queue-delay p95 0 ms and max 46 ms. These are local synthetic runtime-stage results, not PSTN, speech-model, carrier, or provider latency.

The project does not claim production readiness, multi-node failover, live Plivo interoperability, carrier certification, real STT/LLM/TTS quality, or exactly-once external effects. The 10 cold samples include runtime and session initialization inside one benchmark process, not fresh OS process startup. B13 proves eight-session isolation over 300,960 ms of virtual time with no task leaks; it is not a measured five-minute memory-growth soak. Local SQLite is not encrypted by VoiceWeave, so sensitive traces require an encrypted host volume.

The subsequent rigorous audit found synchronous SQLite trace commits blocking the actor event loop and moved durable append work through a serialized worker boundary without weakening commit-before-publication ordering. At eight concurrent sessions, event-loop lag fell from approximately 1,851 ms p95 to 1.65 ms p95; 32/32 deterministic turns completed with trace verification and replay passing, zero mailbox rejections, and zero task leaks. An independent wall rerun measured local deterministic barge-in-to-clear latency at 21.77 ms p95 over 20 interruptions and warm first-audio latency at 435.59 ms p95 over 100 turns. These remain runtime-stage measurements, not PSTN, carrier, or external-model end-to-end latency. The same audit exposed shared durable SQLite throughput as the remaining bottleneck at eight sessions; see [AUDIT_REPORT.md](AUDIT_REPORT.md) for methodology, before/after results, and limitations.

## Repository map

```text
src/voiceweave/       actor runtime, protocol, reducer, providers, traces, CLI
tests/                protocol, reducer, race, CLI, privacy, and conformance tests
fixtures/plivo/       versioned offline provider-shaped protocol fixtures
scenarios/            human-readable deterministic scenario descriptions
tools/                release package/privacy checker
runs/                 generated evidence; excluded from wheel and sdist
```

`DESIGN.md` is the product contract. `DESIGN_REVIEW.md` records the audit that drove remediation. ADR-001 through ADR-009 document the resulting boundaries and intentional limitations.
