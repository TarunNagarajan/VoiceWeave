# ADR-009: External edges are explicit and credential-safe

Status: accepted, 2026-08-12.

The Plivo-shaped adapter is an offline translation boundary based on versioned fixtures. Media codec and sample rate come from the preceding start negotiation; byte parity is never used to guess a codec. The project does not expose a Plivo-labeled simulator path over the native VW/1 endpoint and makes no live carrier claim.

The operator WebSocket is disabled without a separately configured `VOICEWEAVE_OPERATOR_TOKEN`, requires Bearer authentication and a strict versioned envelope, and supports hello, subscribe, current-version accept, and end. Operator speech generation and the five-second unavailable policy from the broader design remain outside this local slice and are not claimed. Resume credentials are redacted from simulator artifacts, and absent server-signing configuration produces a random process secret rather than a checked-in default.
