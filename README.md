# Compute diagnostics

A small read-only timeline for understanding agent work across delivery, client activity and inference. The viewer consumes existing evidence; it never dispatches work, acknowledges delivery, schedules inference or repairs a worker. Stopping it does not stop any observed system.

## Contents

- `server.py`, `history.py`, `index.html`, `app-v2.js`, `style.css`: standalone Python standard-library service and browser UI.
- `diagnostics/slice-host-monitor.py`: bounded macOS power, memory and crash-summary collector, independently runnable.
- `diagnostics/test-provider-lifecycle-boundaries.py`: isolated stream deadline characterization against an identified services commit, with fake transport and no inference.
- `diagnostics/test-model-load-boundary.py`: reproduces the pinned resolver's event-loop blockage and timeout-to-404 mapping with a fake provider, plus a responsive-worker control. Passing reproduces the defect; it does not qualify a fix.
- `test_server.py` and `diagnostics/test-slice-host-monitor.py`: offline checks.
- `test_app.js`: browser coverage/freshness checks. Quiet event streams are not stale agents.

## Run

Run `python3 server.py`, then open `http://localhost:8846`. The private viewer key is created in `state/viewer-key`. Enter it in the login form. Never commit that key or share an unlocked link publicly.

The current installation uses these optional settings:

| Variable | Default | Purpose |
| --- | --- | --- |
| `OBSERVATORY_WORKSPACE` | Parent of this checkout | Existing `samcloud/bin/sc-ssh` helper and `.samcloud/token.hdr` credential |
| `OBSERVATORY_STATE` | `state` in this checkout | Private key and bounded SQLite history |
| `OBSERVATORY_SOURCES` | `plane,agent,resource,host,gateway` | Comma-separated readers to enable; empty disables all |
| `OBSERVATORY_QUEUE_JOURNAL` | Unset | Exact private model-services journal for its event subscription |
| `OBSERVATORY_PORT` | `8846` | HTTP port |
| `OBSERVATORY_BIND` | `0.0.0.0` | Bind address; use `127.0.0.1` for local-only use |
| `OBSERVATORY_PUBLIC_URL` | `https://compute-watch.samtg.xyz` | Allowed public login origin, behind HTTPS |

For a disconnected UI smoke test, use `OBSERVATORY_SOURCES='' OBSERVATORY_BIND=127.0.0.1 python3 server.py`. Disabled or missing inputs remain unknown rather than turning into invented idle states.

## Boundaries and reuse

Each reader supplies timestamped observations or a current snapshot. The viewer owns presentation, freshness and its small history store. There is no control API back into the observed systems. Source failures are isolated so the other readers continue.

The installed18October mode is `plane-events,rail-events,queue,resource,host`.
Registry SSE is identity-visible and does not add subscriptions or receipts.
Rail/native metadata streams through Linux inotify and durable byte cursors,
covering all discovered threads on the three Hermes seats. Services publishes
committed metadata transitions; a kqueue notification wakes its cursor reader.
The versioned readers live in this repository under readers/ and run over the existing SSH
routes, without changing agents. Browser SSE pushes the shared projection; it
does not poll `/api/state` repeatedly. Hardware still requires timestamped samples.
Legacy object/watcher/log readers remain optional, but are disabled in this mode.

Source readers are the integration points: deployment paths and SSH routes are
Sam-specific; the viewer/history format is independent. This is a portable
starting point, not a generic adapter framework. The current filesystem readers
explicitly require Linux inotify for rail and macOS/BSD kqueue for services;
unsupported platforms fail coverage rather than silently falling back to polls.

Samcloud owns its durable activity and device/resource telemetry. Model-services owns inference admission, cross-provider coordination and request lifecycle evidence. Ollama and Exo behaviours must be measured rather than assumed interchangeable. Diagnostics neither replaces those responsibilities nor becomes a runtime dependency.

## Interpret the display

### 24 October: history and service coverage

The default view is **Live / last 6 hours**. **Last measured run** shows its recorded outcome and report.
Choose **Live / last6hours**, **Last7days**, **All retained**, or a named run.
The top metrics and resource claims always mean **now**, not the selected past
window. `runs.json` is the explicit, evidence-linked run catalogue; event counts
do not manufacture utilisation/completion verdicts.

`history.sqlite` is a private, independently retained metadata index, backfilled
incrementally from the untouched JSONL archives. It is not limited by the live
card budget. Page older metadata with the cursor; service, actor and thread
filters apply server-side. Capacity refresh ticks are hidden by default, not
deleted. Export downloads **loaded metadata**, with a next cursor when more
exists; authenticated `/api/history/export` also supplies paginated metadata.
Neither is a raw prompt/log export. All retained means actual collection bounds,
not all time or proof of continuous coverage across every quiet interval.

Registry lease events now retain allowlisted service/resource/lease/job identity
when the source supplies it. Old omitted IDs remain unattributed. Reservations
are labelled by service, not all called model residency. The third column is
services/compute; no extra allocator lives here. Resource waiters and unsettled
claims are separate from inference executions. Image-job lifecycle coverage is
not claimed until the service supplies it.

Rail readers include HermesSamcloud on its Lagoon gateway route as well as the
three original Slice seats. Its initial state is a baseline, not a retrospective
timestamp assigned to old native work. `supervision.json` records the current
human-approved review focus and is consumed by the half-hourly local reviewer;
it does not grant authority or dispatch work. The observer remains read-only.

Columns align by time, not proven causality. A residency lease is not an active
inference slot. Prompt submission is not provider admission. Tool counts show
activity, not useful completion. Thread/agent filters affect the view, not capture;
unjoined/global events remain labelled rather than acquiring a guessed thread.
Native frames have no event wall time: their observation time stays explicit.
FIFO write evidence is not a registry delivery acknowledgement. Initial baselines
are state reads, not invented historical transitions.

Coverage and activity are separate: disconnected coverage retains last evidenced
state without asserting the agent stopped. Quiet activity is not stale. Event
cursors and the persisted projection make replay idempotent across reconnects.
Routine capacity refresh currently emits repeated `unknown/observing` followed by
confirmed fit; that is observation churn, not necessarily real capacity loss.
Run3C records this reporting limitation without changing its running policy.

The legacy fast live-card cache keeps at most24hours/4000 cards, showing the latest240 per
lane; the new history UI queries the separate retained index instead. Full collected queue/rail/registry metadata is separately appended to
`state/*-events.jsonl`; it is not reduced to those cards. Durable source cursor
replay retains transitions missed during a transport disconnect. Capture-prefix
offsets/checksums bind finite evaluation windows to these archives. Authentication
protects metadata; prompts, tool contents, comment bodies and credentials are
excluded. State and logs are ignored by Git.

## Checks and operation

Run `python3 test_server.py`, `python3 diagnostics/test-slice-host-monitor.py` and `python3 diagnostics/test-provider-lifecycle-boundaries.py`. The lifecycle test needs the services Git object store; set `SERVICES_REPO` when it is not at the existing workspace path. Its five checks characterize a pinned method, not real-provider cancellation or recovery.
Run `node test_app.js` for the browser coverage checks.
Run `python3 test_history.py` for retained history, safe joins, pagination and archive-resume regressions.

Run `python3 diagnostics/test-model-load-boundary.py` for the three offline load-path characterization checks. It also supports `SERVICES_REPO` and reads the pinned Git object without importing or changing the services checkout.

Wafer runs this checkout through LaunchAgent `xyz.samcloud.compute-observatory`.
Its path is unchanged. A viewer reload stops only its own observer subscriptions,
not agents or services. The Slice host collector is deployed separately. The
independent15-minute native health audit remains separate from the live lifecycle
projection; it is not treated as a second-by-second event source.

Project journal and current evidence: [Samcloud doc406](https://cloud.samtg.xyz/docs/406). No deployment credentials, captured private logs or service tokens belong in this repository.


### Compute filter and heartbeat visibility

The compute selector filters retained events by their explicit resource_id,
including pagination, counts and exported pages. Full resource IDs distinguish
hosts. Events without that ID stay unjoined and appear under All compute resources;
service names and heartbeat targets do not invent a resource.
The NOW cards still describe the configured Slice readers. Obelisk registry
heartbeats and lease events can be visible without an Obelisk model-journal
reader; this is partial coverage. Historic missing IDs remain missing.

Routine health.reported events are hidden by default for every host. Include
service heartbeats shows the retained reports, clearly labelled as health,
not compute measurements or job completion. Both services send registry health
reports; event visibility can differ with the viewer identity's capture scope.
Raw captures are retained. The display filter does not change service reporting.

### Source control and deployment

This directory is its own Git repository. Commit the viewer, bundled metadata
readers, offline checks, run catalogue and supervision notes together. The canonical private source is
https://github.com/samtg-core/compute-watch. Publish source changes through the
Samcloud GitHub token broker with tokens scoped to that repository.
Private state/, viewer credentials, databases, captured journals and logs are
ignored and must stay outside commits. The workspace supplies its existing
samcloud/bin/sc-ssh and scoped .samcloud/token.hdr; credentials are never bundled.
The legacy app.js remains served for compatibility; index.html uses app-v2.js.

After an approved viewer update, restart only
gui/$(id -u)/xyz.samcloud.compute-observatory with launchctl kickstart -k.
The viewer closes its own read-only subscriptions and reconnects from saved
cursors. This does not restart agents, model services or observed jobs.
Check /health, the authenticated state/history endpoints, browser filter choices
and the source coverage display. Reload the browser to fetch updated scripts.

Core offline checks:
    python3 -m unittest test_history test_server -q
    node test_app.js
Provider diagnostic fixtures require the indicated pinned services source
objects/dependencies; they characterize those versions rather than qualifying
a current backend. A full source checkout plus existing deployment configuration
is needed for remote collectors. Do not interpret missing collection as idle.

New queue records normalize the source's explicit resource field to resource_id.
Already indexed rows with omitted IDs are not rewritten by this update.
