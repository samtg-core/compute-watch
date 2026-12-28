# Compute watch

Read-only visibility across registered compute pools, agent observations and
committed workload history. The viewer never dispatches work, acknowledges agent
delivery, changes leases or repairs a service.

Compute Watch is the top layer of [samcloud](https://github.com/samtg-core/samcloud).
It is a small standard-library Python service that reads what the plane and its
hosts already publish and shows it in one place. The layers below it are the
plane itself, the model services that serve inference through the compute queue,
the evals that measure them and the containers the agents run in. Their
repositories are being published alongside this one.

## What it reads

Every source is read-only. Each one has its own cursor and freshness, and a
source that can't be read shows as unknown coverage rather than zero work.

| Source | What it carries | How it is read |
| --- | --- | --- |
| Plane event stream | lease and registry events: granted, queued, renewed, released, rolled over | `GET {api}/events`, a long-lived stream with the deployment's scoped header file |
| Resource registry | gpu and compute resources: reported memory, claims, active leases | polled every 15 s from the same API |
| Agent rails | each agent's wakes, deliveries and turns | `readers/rail-event-stream.py` over the deployment's SSH route (Linux inotify) |
| Model-service queues | queued, admitted, running and finished inference calls | `readers/queue-event-stream.py` over SSH (macOS/BSD kqueue, committed cursors) |
| Model-service readers | each open turn of a service that keeps its own journal: seat, model, state, calls and lease | the service's own read-only reader, run over SSH every 30 s; allowlisted metadata only |
| Image-service job stores | image jobs, store debt and delivery state | `image_store.py` over SSH; allowlisted IDs and states only |
| Host samples (optional) | memory pressure and swap per machine | a JSON-lines sample log on each host |
| Eval ledgers (optional) | suite progress, scores and provider samples, for `/evals` | published ledger directories checked against their upload receipts |

Prompts, tool contents, comment bodies, image bytes and credentials never cross
a reader's boundary.

## Quick start

To see the interface with synthetic data and no fleet:

    python3 diagnostics/preview-dashboard.py

Then open http://127.0.0.1:18846 and sign in with the key it prints. It is a
test-only key, and the preview starts no remote readers.

To watch a real plane, copy `config.example.json` to a private path outside
this checkout, fill it in (see "Configuration and running" below), and run
`OBSERVATORY_CONFIG=/path/to/compute-watch.json python3 server.py`.

## What the view means

The top overview discovers visible registry resources of type gpu or compute
(configurable). It shows their reported memory/compute, claim snapshots and source
freshness. One compute selector filters both the current overview and retained
history. Service, agent and thread controls filter history. Historical selection
does not turn the NOW cards into reconstructed past utilisation.

Inference counts come only from connected configured model journals. A pool
without a journal says so; disconnected coverage is unknown, not zero work.
Reported memory is a last telemetry sample, not a guaranteed admission budget.
A lease is reserved capacity, not proof of active inference. Registry resource
detail can include queued leases in its `leases` array: only explicit `active`
rows count as reserved, and queue summaries are deduplicated by exact lease ID.
Unknown statuses are shown separately. Lost registry coverage retains prior rows
labelled as historical observations; it does not report current zero capacity debt.

In the event feed a lease is one row, built from its own registry events. It
opens at `lease.granted`, or at `lease.queued` while it waits. Renewals fold in
as a count and the time of the last one. It closes at `lease.released`,
`expired`, `cancelled` or `settled`, with how long it was held. A
`lease.rolled_over` carries the row on to the replacement lease through
`previous_id`. Archives written before `previous_id` was kept can't be linked,
so each of those rollovers starts its own row. A row with no end event says "no
end observed"; it doesn't guess a release. The row names the lease's service,
or its holder when it named none. The individual events are retained, and
"Include each lease event" shows them. The resource poll's "reservation
observed" and "no longer in active snapshot" rows are capacity ticks. On
startup the lease rows are built once from `plane-events.jsonl`, resumably.

Image jobs have their own connected store view, separate from inference counts.
It distinguishes queued/admitting/running/publishing jobs, store debt, unresolved
admission, publication reconciliation and pending delivery. Ten batch members can
reference one lease; claim references are deduplicated. Terminal historical lease
IDs are provenance, not retained capacity. Store debt is not proof of registry
charge: compare the registry claims view. HTTP validation refusals may never reach
the store, so zero stored rejections is not proof that requests succeeded.

Agent observations are collapsed by default and ordered by last activity. They
remain unjoined to compute unless a source supplies an explicit resource identity.
Selecting a resource does not guess an agent association from its name or seat.

Capacity ticks are hidden from the event feed by default: the queue's
per-poll capacity rows and the registry's `resource.stats` samples. They are
retained in history and stay the data behind the pools and claims views; the
include control shows them in the feed.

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
- A queue entry with `kind: "image-store"` uses an absolute `store` JSON path
  instead of `journal`, plus name, route, service_id and exactly one explicit
  resource_id in `resource_ids`. Optional python chooses the existing remote
  interpreter; the reader uses only the standard library. Existing entries
  default to `kind: "model-journal"`; their cursors/identities are unchanged.
  Image source identity derives from kind/route/path; never reuse a model source's
  `source_id`. Add private fleet paths only to deployment JSON, not Git.
- A queue entry with `kind: "model-service-reader"` reads a model service that
  ships its own reader script, for a service whose calls are not in a model
  journal. It needs name, route, service_id, exactly one resource_id in
  `resource_ids`, `reader` (the script's path on the host, as the route's
  account resolves it) and `tail` (the reader's `--tail` size, 1 to 1000).
  Optional `interval` is the seconds between reads (5 to 60, default 30),
  `timeout` the hard limit for one read (at most the interval, default 12) and
  `python` the remote interpreter (default `python3`). Source identity derives
  from kind, route and service_id, so a new reader path keeps its row. See
  "Model-service readers" below.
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
A model journal's cursor and the queue projection are saved together once a
second, not per event, so a restart replays at most that second of events.
The live map keeps every queued, running and uncertain call, and the newest
200 finished calls per source; older finished calls are in retained history.
They run through the existing SSH helper without importing or changing a worker.
Unsupported notification platforms fail coverage rather than polling a live
journal. Hardware snapshots remain sampled.

`image_store.py` is the self-contained image reader, sent through the same SSH
helper. It imports no observed service and opens its regular mode0600 JSON file
read-only. A parent-directory kqueue subscription observes atomic replacements;
there is no state polling fallback or new workload notification/poller. The
directory must be private. Snapshot reads refuse an in-read replacement, malformed
or oversized input (64MiB bound), unsupported schema and inconsistent identifiers.
Failures retain prior data with unknown coverage, never an invented empty queue.
A changed store identity or disappearing jobs requires explicit reconciliation.

Only allowlisted job/claim/output IDs, owner, states, counters and debt/delivery
flags cross the reader boundary. Request bodies, prompts, image bytes, credentials,
arbitrary metadata, receipt bodies and exception messages do not. The viewer
applies the allowlist again. Use `python3 image_store.py --store /absolute/jobs.json
--once` for a bounded metadata read; it reports an unavailable record on failure.

Initial image state is a baseline observation, not replayed historical completions.
Later history entries are labelled snapshot observations at observation time;
intermediate states may be missed. Sampler-only timestamp updates are not new
lifecycle events. Heartbeats establish transport coverage, not new work or GPU
activity. Image observation archives replay idempotently into retained history.

### Model-service readers

A model service that keeps its own journal can ship a read-only reader that
prints one JSON object. A `model-service-reader` queue entry runs
`<python> -IBS <reader> --tail <tail>` through the same SSH helper: one read
per source per interval, on one thread, so reads for a source never overlap,
and a read that passes its timeout is stopped. The viewer sends no code and
writes nothing on the host.

The document needs `as_of` and a `calls` list. Each call needs `id`, `seq`
(its turn), `status`, `turn_state` and `seat`. `attempt`, `delivered`, `model`,
`purpose`, `lease`, `grant` and `accepted` are kept when well formed. Top-level
`accepting`, `totals` and the lease and state of each `claims` row are kept.
Every other field is ignored and never stored. A `service` or `resource` that
differs from the entry's is refused, as is output over 4 MiB or 5000 calls.

Calls fold into one row per turn in the same `current.queues[source_id].executions`
map a model journal fills, keyed `turn-<seq>`, with `queue_kind: "model"`:

| Field | Meaning |
| --- | --- |
| `state` | `running` while a call runs, `queued` while one waits for capacity, `held` when the turn is open with no call waiting or running, `complete`, `failed` or `cancelled` when it ended, `uncertain` for a state this viewer does not know |
| `owner`, `model`, `purpose` | the seat, and the model and purpose (`foreground` or `compaction`) of the latest call |
| `calls`, `calls_seen`, `delivered` | calls in the turn by attempt number, calls present in the reader's tail, and how many of those were delivered |
| `lease_id`, `grant_id`, `resource_id` | the latest call's lease and grant, and the entry's resource |
| `first_accepted`, `latest_accepted` | accepted time of the earliest call in the tail and of the latest call, Unix seconds |
| `turn`, `turn_state`, `call_state` | the turn number and the service's own words for the turn and its latest call |

**Bounded views.** A reader that prints every call of an unfinished turn grows
with the turn, and one long turn can pass the 5000-call limit: the read is then
refused and the queue goes unjudged. A reader may instead print a bounded view:
`view` with `mode: "bounded"`, `complete` and `fits` (each true or false) and
`omitted` (`calls`, `turns`, `images`), and a `turns` list with one summary per
turn. A summary needs `seq`, `seat`, `calls` and `delivered`; `turn_state`,
`model`, `grant`, `generations`, `first_accepted`, `last_accepted` and `latest`
(`id`, `status`, `lease`) are kept when well formed. Such a reader keeps every
call that is not delivered history, and the latest call of every unfinished
turn, in `calls`, and folds the rest into the summaries.

For a summarised turn, `calls` and `delivered` are the turn's true totals,
`calls_seen` equals `calls`, `first_accepted` is the turn's real first call,
`rows` says how many of its calls were printed, and `calls_exact` is true. The
queue row carries `coverage`: `complete`, `folded`, and `omitted_calls`,
`omitted_turns` and `omitted_images`. Those three are different units of one
shortfall (a call and its turn's summary can both be left out), so they are
shown side by side and never added.

- **Incomplete.** When the reader says `complete: false` it could not print
  every mandatory row. The read is kept, the source row gets `incomplete` with
  the three counts, `attention.judged.queues_incomplete` lists it, and the wall
  shows "Incomplete read".
- **Does not fit.** When the reader says `fits: false` it could show nothing
  truthfully. The read is refused, so the source is listed as not judged and
  the last good rows stay. An empty call list from such a view is never read
  as an empty queue.
- **A turn whose latest call is not shown.** The summary names the turn's
  latest call. If that call is not among the rows, the rows can't say what the
  turn is doing now, so no held, running or queued claim is made: the turn
  reads `uncertain` with `state_reason: "partial_view"`, at the summary's true
  last accepted time. A view that calls itself complete while hiding an open
  turn's latest call is refused.
- **Why a turn reads `uncertain`.** `state_reason` is `service_uncertain` when
  the service itself calls one of the turn's calls uncertain, `unrecognised`
  when this viewer does not know the state, and `partial_view` as above. Only
  the first is reported as a `call_uncertain` state.

A plain tail document, with no `view`, is handled as before, with
`state_reason` added to a turn that reads `uncertain`. The entry's `reader`
path chooses which reader runs; the command the viewer sends is the same.
**Order:** install a viewer with this support first, and only then point an
entry at a reader that prints a bounded view. An older viewer accepts the
document but would show an incomplete view as a clean one.

The pages count these rows with journal calls: `running` and `queued` turns
join the gateway call counts for their resource. The wall also lists each
running, held and unknown-state turn with its call count, delivered count,
purpose and lease. `/api/wall` and `/api/dashboard` carry open turns only;
`/api/state` also carries the finished turns still in the reader's tail.

The source row `queue:<name>` has `mode: "poll"`, `ok`, `checked` (the last
attempt) and `sample` (the reader's `as_of`). A failed, late, malformed or
mismatched read sets `ok` false with an `error`, keeps the last good `sample`
and rows, and the pages show that resource's calls as unknown, not zero. The
error is a fixed phrase or an exception type, never reader output. These are
samples: a state between two reads can be missed, and a read writes nothing to
retained history.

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

    python3 -m unittest test_history test_server test_readers test_image_store test_image_server test_changelog_fragments test_attention -q
    node test_app.js
    node test_utilisation.js

The synthetic loopback preview is diagnostics/preview-dashboard.py. It starts no
remote readers. Other diagnostics characterize pinned external services code and
require their named source objects/dependencies; they do not qualify a live
provider or cause a model run.

After updating, restart only the viewer via its deployment service manager. Its
own read-only subscriptions close and reconnect from saved cursors; observed
agents, services and claims are unaffected. Verify /health, authenticated
/api/state and /api/history, per-resource source coverage and browser selection.
Reload the browser for updated scripts. Live state refreshes the current cards independently of retained history. The live history view coalesces refreshes and keeps manually loaded pages in place.

Keep code/readers/tests/config example/docs committed and pushed together when
they change. Record a behaviour change as its own file under `changes/` (see
`changes/README.md`), not in CHANGELOG.md, and update the configuration docs.
Private state/, databases, logs and credentials stay ignored. Git publication
uses repository-scoped ephemeral tokens from the Samcloud GitHub broker; no
credential is stored in the remote URL or checkout.

The timeline requests `archive_count=0` to skip counting the entire archive. The week and all-retained views also request `match_counts=0` and show the number loaded. The next-page cursor and filter choices still cover the selection. By default the API returns both exact lane totals and the archive count. Each file-backed history request reads a consistent SQLite snapshot on its own connection while live events continue to be recorded.

### Eval runs

Open `/evals` with the existing viewer key. The page polls the read-only
`/api/evals` every 15 seconds. The live call badge shows time since submission
for queued calls and time since dispatch for running calls. A deployment maps its benchmark arms in
`$OBSERVATORY_STATE/eval-lanes.json`. Each row supplies a display label, host,
`cases` (the eval repo's one-case-per-line suite), `attempt` (an exact ID
template with a lowercase `{case}`), `ledger` (published checkpoint directory),
`sample` (provider execution sampler NDJSON) and `controller` (a local Python
runner command regex). An optional `hold` file records a series park.
An optional `qualification_attempt` identifies the exact unscored E0 seat's attempt ID. Its live execution appears alongside scored cases without entering the denominator.
A planned row has just host, label and hold. Add a mapping when introducing a
new series. When the deploy has confirmed the suite, attempt namespace and
source paths, run `python3 register_eval_lane.py STATE SERIES_MANIFEST` on
the viewer host. Generate the manifest from the same inputs as the runner.
Registration is atomic and repeatable and rejects source changes for an existing
attempt namespace. Case progress and execution state update without editing the map.

Scores and model identities come from the ledger referenced by
`published-ledger.json`, checked against its upload receipt's file ID and
SHA-256. Local process presence, series hold and exact-owner provider executions
are independent observations. A fresh empty sample means no model call was
seen. Failed reads and samples older than `fresh_seconds` (default 120)
produce unknown coverage. No command lines, prompts or traces reach the page.

Short benchmark manifests use `run_type: short-benchmark`, a stable
`benchmark_id`, `label`, `host` and `ledger`. The ledger directory follows
the same published pointer and receipt checks. The pointer must refer to a
`hermes-short-benchmark/1` report. Register from the run manifest on the
viewer host. Publish the pointer only after verifying the uploaded report.
The private `GET /api/evals` uses the same viewer session as the page and
returns `at` (Unix seconds) and `lanes`. Short benchmark rows expose
`measurements` (null if the report is unverified), with input and restored
token counts, cache budget, prefill and wall times in seconds, exactness, correct row
count and final lease state. Full suites continue to expose case verdicts
and separately timestamped provider observations. Pages poll every 15 seconds.

Host compatibility qualifiers use the same report manifest fields with
`run_type: qualification` and a `hermes-qualification-evidence/1` report.
They expose a classification, host and required OS versions, provider and
final lease state. A qualification does not contribute a case verdict.

The wall labels model-service leases with the exact offering from the registry. The call list identifies the caller and offering from the gateway journal. Older leases can have no model label.

The dashboard and wall refresh every five seconds using authenticated
`/api/dashboard` and `/api/wall` snapshots. Each page allows one state request
in flight and retries a failed refresh. These snapshots carry live inference
rows. The full observation API and retained history keep completed rows.
The wall reports active registry leases separately from sampled device memory.
Expired reservations still awaiting settlement appear as unsettled on the wall.
Gateway call counts cover model journals and model-service readers only. Direct model traffic may occupy a
leased device without a gateway call. The wall shows an unknown count when a
model journal or reader for the device is unavailable.
Short benchmark cards display unavailable timings alongside the recorded results.

On the dashboard, **Retained history → Columns → All devices** shows devices side by side. Each row spans the same minute across columns, using Home’s event cards and stylesheet. Open `/#view=devices` to select this layout directly. History filters, paging and pause work in either layout. Events without a current registry mapping from resource to device are counted separately. Empty cells mean no matching event in the loaded page.

Each device card shows the number of active registry leases held alongside gateway calls. Held leases include exclusive reservations and remain visible between calls.

The All devices history columns show live lease and gateway counts above the selected historical events. These counts refresh even when the loaded page contains no event for a device.

### Waiting and stuck: derived states

`/api/wall`, `/api/dashboard` and `/api/state` carry `attention`: states worked
out from rows the viewer already holds. The wall lists them above the devices.
Nothing here posts, nudges or repairs. `attention.py` holds the rules and the
thresholds.

| `kind` | Meaning | `level` |
| --- | --- | --- |
| `waiting_behind_turn` | On one resource, turns have waited ten minutes or more for capacity. It carries how many, the longest wait, who is waiting, and each open turn on the device with how long it has been open (`open_at_least` when the reader's tail doesn't reach its first call) and when its latest call was accepted. | `info` while any holder has a call running, however long that call takes, or is between calls with one accepted in the last ten minutes. `attention` when every holder is between calls or in an unknown state with none accepted for ten minutes, or when no open turn is visible at all. A row carries when a call was accepted and nothing about generation, so a running call can't be judged silent. |
| `call_uncertain` | A service can't confirm that a call ended. It keeps the device for that call and starts nothing else. It carries the owner, model, how long, and what is queued in the same service. Shown at once, without a ten-minute wait. From model journals, and from a reader's turn only when the service itself calls one of its calls uncertain (`state_reason: service_uncertain`). A reader's turn also reads `uncertain` when this viewer doesn't recognise its state or was shown only part of the turn, which is not the service's word. | `attention` |
| `turns_ending_in_error` | A seat's rail turns on one thread ended in error three or more times in a row, the last within a day. It carries the count and the time since the last error. A turn that completes clears the count. | `attention` |
| `turn_open_no_event` | A rail turn is open and its journal has had no event for thirty minutes, and less than a day: a turn silent for longer belongs to a holder that ended without closing it. A turn waiting in a queue looks the same, so read it with the row above. | `info` |

A state is derived only from a source read in the last 90 seconds. A queue or
rail whose source is not fresh is listed under `judged.queues_unknown` or
`judged.rails_unknown`, and the wall shows it as "Not judged": it is not a
clean result. A wait is measured from a turn's latest accepted call, or for a
model journal from when the call was queued. Queued calls with no time are
counted under `judged.queued_without_time`, and the wall lists them. A journal
lists calls and not the turns that hold a device between them, so journal calls
waiting with no visible holder read plain. Two states from the first design are not built, because the sources
don't carry them: a session pinning an old model, and a spike in a grant's
dependent calls.

### Utilisation over time

Open `/utilisation` with the viewer key. Each track is one registry resource,
and each bar is the memory its leases reserved in that stretch of time, stacked
by lane: the lease's service, or its holder when it named no service. The
default window is last night, 18:00 to 08:00 local time. The window control
also offers 6, 12 and 24 hours, 3 days and 7 days. Earlier and Later step by
one window, or by a whole day on last night, so each step is another night. Device and Lane filter the tracks. Selecting a
track lists that device's lanes, one row each, with every lease as a bar: its
model, size, holder and times are in the bar's tooltip.

The page reads the private `GET /api/utilisation?start=&end=&buckets=` (Unix
seconds; at most 40 days and 720 buckets, never finer than one minute). It is
built from data the viewer already retains, and it has these limits:

- It shows reserved memory from the registry's lease events, not measured
  memory use and not gateway calls. A lease is reserved capacity, not proof of
  work. The scale is the device's reported memory when the registry has it,
  and the window's own peak when it doesn't.
- A lease with no end event is drawn as held only up to its last event, unless
  a registry read under 90 seconds old still lists it as active. After that it
  is "lease end not observed" for at most six hours: unknown, neither held nor
  free.
- A stretch with no `resource.stats` tick from any resource is drawn as not
  observed, because the plane stream was not being read. It is never drawn as
  idle. A thin mark under a bar means that one host sent no tick in that
  stretch while others did.
- Ticks are kept per resource and minute in a small `resource_ticks` table,
  filled as events arrive and, once, from `plane-events.jsonl` at startup.
- A lane's colour comes from its name, so it is the same in every window. In
  one track the seven lanes that reserved most have a colour each and the rest
  share grey; the tooltips name every lane.

### Unscored provider controls

Register a separate manifest with run_type `provider-control`, benchmark_id,
host, label and ledger directory. The operator atomically replaces control.json
there with a control object and its sha256 over Python sorted JSON. The schema is
`provider-control/1`. The id and host must match the manifest. Use Unix seconds
for observed. See provider_controls.py for the numeric field allowlist. Released
answer rows require a receipt SHA-256 and boolean exact result.

For a fixed-length engine benchmark set `measurement` to `throughput` and omit
`exact`. Stages include loading and running. After confirming release, publish
the receipt SHA-256, positive integer prompt_tokens and generated counts, and
positive prefill_tps and decode_tps. The viewer returns throughput_receipt so
older clients cannot interpret missing grades as wrong answers.

Refresh live observations within 120 seconds. A failed trial keeps its
failure state after this window. Failure alone supplies neither a grade nor
evidence of lease release. These local measurements stay
outside suite totals. The digest checks consistency. Publisher identity and
remote uploads require separate verification.

## License

Apache-2.0, the same as samcloud. See [LICENSE](LICENSE).
