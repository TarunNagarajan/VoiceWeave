# VoiceWeave evaluation summary

This report records the claims used in the project README and resume. All latency measurements are from the local deterministic runtime harness on Windows 11 with Python 3.12.13; they are runtime-stage measurements, not PSTN or production model end-to-end latency.

## Verified results

- 31 tests passed, and conformance scenarios B01 through B14 passed.
- Moving durable SQLite trace commits off the session actor loop reduced eight-session event-loop lag from approximately 1,851 ms p95 to 1.65 ms p95 in the paired audit runs.
- An independent wall-clock rerun measured 21.77 ms barge-in-to-clear p95 across 20 interruptions and 435.59 ms warm first-audio p95 across 100 turns.
- The eight-session audit completed 32 of 32 deterministic turns with verified traces and replay, zero mailbox rejections, and zero leaked tasks.

## Scope and limitations

The harness uses deterministic local STT, LLM, and TTS adapters. It does not include carrier, public-network, or production-model latency. The shared durable SQLite path remains a throughput bottleneck under eight-session load, so this project does not claim production-scale concurrency. The measurements demonstrate runtime correctness, interruption behavior, replayability, and the effect of isolating synchronous persistence from the actor loop.

## Reproduction

Install the development dependencies, run `python -m pytest -q`, then use the benchmark and trace commands documented in `README.md`.
