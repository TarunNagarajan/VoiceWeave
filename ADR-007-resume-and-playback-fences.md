# ADR-007: Transport loss and resume create explicit playback fences

Status: accepted, 2026-08-12.

The resume deadline starts when the bound transport is lost, not when the session was created. Loss persists suspension, degradation, a playback-epoch advance, and clear intent before cancellation. Resume requires a new connection ID, valid token, compatible codec/rate/channels, and monotonic cursors. Server audio is never replayed. Pending clear/control state is synchronized on the replacement transport, and late close/input from the replaced transport is rejected.

Barge-in follows the same persist-fence-before-cancel rule. A transport send races the epoch signal and a bounded writer timeout. Actor admission performs the final epoch check, closing the race where a send command was queued before but applied after a safety fence.
