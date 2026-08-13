# ADR-008: Release evidence is independent, gated, and source-bound

Status: accepted, 2026-08-12.

B01–B14 have separate setup, explicit fault injection, and outcome assertions. Correctness gates run before latency claims. The wall suite uses one warmed runtime/session for 100 turns, 10 separately initialized in-process cold runtimes, and 20 blocked-writer interruption samples. Nearest-rank percentiles, raw values, endpoint definitions, environment, adapter delays, queue samples, playback depth, exclusions, and timeouts are retained.

The report embeds a digest over all runtime Python source files. B13 is described narrowly as eight-session isolation over 300,960 ms of virtual time, not as a resident-memory soak. B09 proves typed STT/LLM/TTS failure handling and no blind mutation retry; it does not claim a complete live-provider fallback ladder.
