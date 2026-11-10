# Compute watch

Read-only visibility across registered compute pools, agent observations and
committed workload history. The viewer never dispatches work, acknowledges agent
delivery, changes leases or repairs a service.

Source: https://github.com/samtg-core/compute-watch (private).

## What the view means

The top overview discovers visible registry resources of type gpu or compute
(configurable). It shows their reported memory/compute, claim snapshots and source
freshness. One compute selector filters both the current overview and retained
history. Service, agent and thread controls filter history. Historical selection
does not turn the NOW cards into reconstructed past utilisation.

Inference counts come only from connected configured model journals. A pool
without a journal says so; disconnected coverage is unknown, not zero work.
Reported memory is a last telemetry sample, not a guaranteed admission budget.
A lease is reserved capacity, not proof of active inference.

Agent observations are collapsed by default and ordered by last activity. They
remain unjoined to compute unless a source supplies an explicit resource identity.
Selecting a resource does not guess an agent association from its name or seat.

Routine service heartbeats are hidden by default for all hosts. The include
control reveals retained health reports, labelled as health rather than compute
measurements or job completion. Filtering changes the view, not publication or
raw retention.

## Configuration and running

The Python service uses the standard library. Copy config.example.json to a
private deployment path, fill in the existing registry/auth/SSH routes, then run:

    OBSERVATORY_CONFIG=/path/to/private/compute-watch.json python3 server.py

Default URL: http://localhost:8846. The private viewer key is created in
state/viewer-key; enter it in the login form. Do not commit the key or publish an
unlocked URL.

| Setting | Meaning |
| --- | --- |
| OBSERVATORY_CONFIG | Deployment JSON; defaults to ~/.config/samcloud/compute-watch.json |
| OBSERVATORY_WORKSPACE | Workspace containing existing samcloud/bin/sc-ssh; defaults to this checkout's parent |
| OBSERVATORY_STATE | Private retained state directory; defaults to state/ |
| OBSERVATORY_SOURCES | Enabled readers; defaults to plane-events,rail-events,queue,resource |
| OBSERVATORY_PORT | HTTP port; default 8846 |
| OBSERVATORY_BIND | Bind address; default 0.0.0.0; use 127.0.0.1 for local-only |
| OBSERVATORY_PUBLIC_URL | Allowed public login origin; overrides config.public_url |
| SAMCLOUD_API | Registry API URL override; otherwise config.api |

There is no built-in fleet URL, machine ID, service ID, journal location or SSH
route. Missing configuration fails coverage rather than silently using another
instance. Deployment settings and credentials stay outside this repository.

Config fields:

- api, auth_header, public_url: registry endpoint, existing scoped header file and
  viewer login origin.
- resource_types: registry resource types to discover; default gpu and compute.
  Optional resource_ids selects an explicit deployment subset.
- queues: independent journal readers. Each has name, route, absolute journal,
  service_id, resource_ids and optional python path. Each source has its own
  cursor/projection, so one host cannot overwrite another.
- source_id on a queue entry is optional and preserves a pre-existing cursor
  namespace during deployment migration. For new readers, identity derives from
  route plus journal path. Do not reuse an ID for a different journal.
- rails: optional name, route and command_prefix argv for native journal readers.
  Their process route is deployment configuration, not a resource association.
- host: optional existing sample-log route, path and resource_ids. Host pressure
  and swap used appear only on explicitly linked pool cards.
- hosts: optional list of further host sample logs, each with name, route, path
  and resource_ids, for one host lane per machine. Each is its own source
  (`host:<name>`) with its own freshness, so a stale or missing log on one host
  never shows as another host's reading. The log is JSON lines whose
  `host_sample` rows carry `memory_pressure_level` and `swap` text, as written
  by the macOS host-evidence monitor.
- Optional legacy readers use objects, legacy_agent_log and legacy_gateway
  configuration; they are disabled in the normal event-stream deployment.
- log_timezone describes legacy log timestamps; default UTC.

The current deployment map belongs on the plane (doc406), not in source defaults.
Adding a pool requires registration/access; adding detailed lifecycle coverage
requires its reader configuration. Registry visibility alone does not create a
model-journal subscription.

## Sources and retained history

Bundled readers/rail-event-stream.py uses Linux inotify;
readers/queue-event-stream.py uses macOS/BSD kqueue and committed metadata cursors.
They run through the existing SSH helper without importing or changing a worker.
Unsupported notification platforms fail coverage rather than polling a live
journal. Hardware snapshots remain sampled.

History is retained in a private WAL SQLite index, independently of bounded live
cards. Raw metadata JSONL archives are retained too. Import offsets are bound to
archive identity; complete-line replay is idempotent. Existing indexes are not
silently rewritten to invent missing historical IDs.

Resource filtering uses explicit metadata.resource_id; queue source resource
fields are normalized to that name. Unjoined events appear under All compute
resources. Exact filters apply to counts, pagination and exports. Export means
loaded metadata or one authenticated export page; follow the cursor for more.

The default view is Live / last six hours. Named runs and Last measured run come
from runs.json with their recorded evidence/outcomes. Quiet intervals, event
counts and old run reports do not establish current completion or utilisation.
All retained means actual collected bounds, not all time or complete fleet
coverage. Prompts, tool contents, comment bodies and credentials are excluded.

## Development and operation

Core checks:

    python3 -m unittest test_history test_server test_readers -q
    node test_app.js

The synthetic loopback preview is diagnostics/preview-dashboard.py. It starts no
remote readers. Other diagnostics characterize pinned external services code and
require their named source objects/dependencies; they do not qualify a live
provider or cause a model run.

After updating, restart only the viewer via its deployment service manager. Its
own read-only subscriptions close and reconnect from saved cursors; observed
agents, services and claims are unaffected. Verify /health, authenticated
/api/state and /api/history, per-resource source coverage and browser selection.
Reload the browser for updated scripts.

Keep code/readers/tests/config example/docs committed and pushed together when
they change. Update CHANGELOG.md and configuration docs with behaviour changes.
Private state/, databases, logs and credentials stay ignored. Git publication
uses repository-scoped ephemeral tokens from the Samcloud GitHub broker; no
credential is stored in the remote URL or checkout.
