# Compute diagnostics

A small read-only timeline for understanding agent work across delivery, client activity and inference. The viewer consumes existing evidence; it never dispatches work, acknowledges delivery, schedules inference or repairs a worker. Stopping it does not stop any observed system.

## Contents

- `server.py`, `index.html`, `app.js`, `style.css`: standalone Python standard-library service and browser UI.
- `diagnostics/slice-host-monitor.py`: bounded macOS power, memory and crash-summary collector, independently runnable.
- `diagnostics/test-provider-lifecycle-boundaries.py`: isolated stream deadline characterization against an identified services commit, with fake transport and no inference.
- `diagnostics/test-model-load-boundary.py`: reproduces the pinned resolver's event-loop blockage and timeout-to-404 mapping with a fake provider, plus a responsive-worker control. Passing reproduces the defect; it does not qualify a fix.
- `test_server.py` and `diagnostics/test-slice-host-monitor.py`: offline checks.

## Run

Run `python3 server.py`, then open `http://localhost:8846`. The private viewer key is created in `state/viewer-key`. Enter it in the login form. Never commit that key or share an unlocked link publicly.

The current installation uses these optional settings:

| Variable | Default | Purpose |
| --- | --- | --- |
| `OBSERVATORY_WORKSPACE` | Parent of this checkout | Existing `samcloud/bin/sc-ssh` helper and `.samcloud/token.hdr` credential |
| `OBSERVATORY_STATE` | `state` in this checkout | Private key and bounded SQLite history |
| `OBSERVATORY_SOURCES` | `plane,agent,resource,host,gateway` | Comma-separated readers to enable; empty disables all |
| `OBSERVATORY_PORT` | `8846` | HTTP port |
| `OBSERVATORY_BIND` | `0.0.0.0` | Bind address; use `127.0.0.1` for local-only use |
| `OBSERVATORY_PUBLIC_URL` | `https://compute-watch.samtg.xyz` | Allowed public login origin, behind HTTPS |

For a disconnected UI smoke test, use `OBSERVATORY_SOURCES='' OBSERVATORY_BIND=127.0.0.1 python3 server.py`. Disabled or missing inputs remain unknown rather than turning into invented idle states.

## Boundaries and reuse

Each reader supplies timestamped observations or a current snapshot. The viewer owns presentation, freshness and its small history store. There is no control API back into the observed systems. Source failures are isolated so the other readers continue.

The five reader functions in `server.py` are the integration points. They currently name Sam's scoped task IDs, Slice paths and the existing native watcher. To use different infrastructure, change those small readers; the UI and history format do not require the Samcloud plane. This is a portable starting point, not a generic adapter framework.

Samcloud owns its durable activity and device/resource telemetry. Model-services owns inference admission, cross-provider coordination and request lifecycle evidence. Ollama and Exo behaviours must be measured rather than assumed interchangeable. Diagnostics neither replaces those responsibilities nor becomes a runtime dependency.

## Interpret the display

Columns align by time, not proven causality. A residency lease is not an active inference slot. Prompt submission is not provider admission. Tool counts show activity, not useful completion. The native watcher currently samples every120seconds; other readers use15–30seconds. Gateway residual wait estimates are not authoritative queue measurements.

The viewer keeps at most24hours and4000 events, showing the latest240 per lane. Bounded log tails can miss bursts. Gateway load-start, load-failure and stream-disconnect cards are observations, not proof of residency, cancellation or job completion. Load-error details are omitted. Authentication protects metadata; prompts, comment bodies and credentials are excluded from the display. State and logs are ignored by Git.

## Checks and operation

Run `python3 test_server.py`, `python3 diagnostics/test-slice-host-monitor.py` and `python3 diagnostics/test-provider-lifecycle-boundaries.py`. The lifecycle test needs the services Git object store; set `SERVICES_REPO` when it is not at the existing workspace path. Its five checks characterize a pinned method, not real-provider cancellation or recovery.

Run `python3 diagnostics/test-model-load-boundary.py` for the three offline load-path characterization checks. It also supports `SERVICES_REPO` and reads the pinned Git object without importing or changing the services checkout.

Wafer currently runs this checkout through LaunchAgent `xyz.samcloud.compute-observatory`. Its existing path is intentionally unchanged. The Slice host collector is already deployed separately; this repository holds its source, not a second installation. The existing native watcher remains an external input, not another copy to run here.

Project journal and current evidence: [Samcloud doc406](https://cloud.samtg.xyz/docs/406). No deployment credentials, captured private logs or service tokens belong in this repository.
