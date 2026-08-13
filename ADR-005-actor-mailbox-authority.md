# ADR-005: Session actor mailbox is the mutation authority

Status: accepted, 2026-08-12.

Each session owns one bounded priority mailbox and one actor task. Transport input, provider completion, tool outcome, timer expiry, resume, and operator actions enter as commands. Only that task may invoke the reducer or write authoritative session/tool state. Normal work is limited below total capacity so safety commands retain reserved slots; excess media is rejected and measured instead of accumulating unbounded latency. Audio enqueue/send is conditionally admitted against the current playback epoch and becomes `audio.dropped_stale` when a higher-priority fence overtakes it.

This resolves ADR-001's single-writer intent without introducing a second persistence worker whose completion ordering could diverge from reducer ordering. SQLite operations remain synchronous inside the actor in this local vertical slice; a production database boundary would need ordered completion commands and equivalent race tests.
