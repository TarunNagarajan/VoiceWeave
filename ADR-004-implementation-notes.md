# ADR-004: Local implementation compatibility and handoff filename notes

**Status:** accepted for the local vertical slice  
**Date:** 2026-08-12

## Context

The implementation machine provides Python 3.10.10 while the design specifies an initial support range of Python 3.12 only. The design text links to `ADR-001`, `ADR-002`, and `ADR-003`, but the delivered files use the more descriptive filenames `ADR-001-single-process-session-actor.md`, `ADR-002-event-log-and-delivery.md`, and `ADR-003-cancellation-and-tools.md`.

## Decision

Keep the implementation source-compatible with Python 3.10 through 3.12 so the shared Windows environment can run and verify the slice without a system-Python replacement. The package metadata documents that compatibility as `>=3.10,<3.13`; the implementation uses no 3.11/3.12-only syntax or standard-library APIs. Preserve the delivered ADR filenames and reference them by their actual names in the README and handoff.

This broadens the supported lower bound for the local artifact but does not change protocol, reducer, trace, epoch, tool, privacy, or delivery semantics. A future release may narrow or broaden the range after a clean 3.12 matrix run.

## Verification

The local Python 3.10 runtime runs the full test suite, CLI smoke commands, conformance scenarios, trace verification, replay, and benchmark generation. The final evidence bundle records the exact interpreter version and the compatibility decision.
