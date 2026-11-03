# Compute watch changes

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
