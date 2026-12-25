## 2026-12-24 — Turns and calls of a model service that has its own reader

- A queue entry with `kind: "model-service-reader"` runs the service's read-only reader over the configured SSH route every 30 seconds and shows each open turn on the wall beside the lease: seat, model, state, calls, delivered count, purpose and lease.
- Running and queued turns join the gateway call counts for their resource. A failed, late or malformed read shows unknown, keeping the last good sample time.
- Installations without such an entry are unchanged.
