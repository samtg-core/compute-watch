# Compute watch changes

## 2026-12-04

- Hide registry `resource.stats` samples from the event feed with the other
  capacity ticks. They are retained, the include control shows them, and they no
  longer trigger a history refresh.
- Show each lease as one row in the event feed: granted, renewals folded in,
  then its end and how long it was held, driven by the lease's own events only.
  A rollover continues its predecessor's row. Individual lease events and the
  resource poll's reservation rows leave the feed by default and are retained.
- Keep `previous_id` and `holder` from registry lease events; name a lease by
  its holder when it names no service.

## 2026-11-29

- Label queued duration and running duration separately on the eval page.

- Keep live state updates from rebuilding retained tracks. Coalesce live history refreshes and preserve paged history.
- Display published host compatibility qualifiers in the eval API and page.
- Display digest-verified short benchmark measurements in the private eval API and page.
- Add an atomic, repeatable eval lane registration command for deploy workflows.
- Accept provider samples timestamped with `observed_at` in the eval view.

## 2026-11-28

- Add a private eval runs page with published scores, observed executions, local runner presence and park markers.

## 2026-11-27

- Page through week and all-retained tracks without waiting for a full-range count.

- Show a loading message while fetching retained cards. Seek directly through the facet indexes and skip the global archive count for timeline requests.

## 2026-11-12

- Correct mixed registry lease snapshots: queued rows no longer count as active
  reservations or produce reservation-observed events. Deduplicate queue IDs,
  preserve unknown statuses and mark retained rows unknown when coverage is lost.

- Add `kind: image-store` to configured queues: a read-only private JSON/kqueue
  subscription, explicit service/resource binding and separate image-job cards.
- Separate image coverage from model inference counts. Show recorded job states,
  logical store debt, unresolved admission, delivery/publication reconciliation,
  and distinct claim references including shared batches. Historical terminal
  pointers do not become retained capacity; HTTP refusals are outside store scope.
- Retain observations rather than inventing unseen lifecycle transitions. Missing,
  replaced, malformed or disconnected sources stay unknown with prior data kept.
- Keep raw requests, credentials, image bytes and exception messages out of the
  reader, viewer, archive and export. No workload dispatch, release or restart.

Validation: metadata/privacy/batch/unknown-source and real atomic-replacement
reader controls; server coverage, resource/history replay and source isolation;
shipped-browser image/model separation and one-claim/many-jobs accounting.

## 2026-11-10

- One host lane per machine: an optional `hosts` list beside the single `host`
  entry. Each lane is its own `host:<name>` source, linked to pool cards only by
  its explicit resource_ids, and the card now shows swap used next to pressure.
  The existing `host` entry and its source name are unchanged.

Validation: a server test for two lanes that keep separate samples, legacy
`host`, and a failed read that keeps the last sample; browser checks for
per-card pressure, swap and freshness, and the legacy shape.

## 2026-11-04

- Track the retained metadata history, browser UI, run catalogue, supervision
  notes and bundled read-only event readers in this repository.
- Filter history by exact compute resource, including counts, pagination and
  export. Display complete service/resource IDs.
- Hide routine service heartbeats by default for every host, with an explicit
  include control and clear health-only labels.
- Keep source-coverage limits visible: NOW cards and the detailed journal reader
  currently describe Slice; registry event visibility can differ by identity.
- Preserve captured data and credentials outside Git.

Validation: the history/server unit suite and shipped-browser checks exercise
resource separation, unjoined events, paging, safe metadata and heartbeat visibility.

### Network overview

- Discover registry-visible compute pools instead of fixing the current view to
  one resource. One compute selector covers current cards and retained history.
- Keep independent configured model journals and source coverage per host;
  missing coverage is explicit.
- Move fleet URLs, SSH routes, service identities, host logs, rail routes and
  journal paths into private deployment JSON, with a generic tracked example.
- Collapse unjoined agent history so it does not obscure the compute overview.
