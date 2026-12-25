## 2026-12-25 — A utilisation view: one track per device, zoom out to a night

- **`/utilisation`** shows each device as one track of the memory its leases reserved over time, stacked by lane (the lease's service or holder). The window defaults to last night and goes from 6 hours to 7 days, with Earlier and Later to step through. Device and Lane filter the tracks, and selecting a device lists its lanes with every lease as a bar (samcloud task 1814; Sam's ask of 3 Dec).
- It reads the new private `GET /api/utilisation`, built from retained lease events. It shows reserved memory, not measured use and not gateway calls.
- Unknown is never drawn as idle. Time with no `resource.stats` tick from any resource is "not observed". A lease with no end event is held only to its last event, unless a fresh registry read still lists it; after that it is "lease end not observed" for at most six hours.
- A new `resource_ticks` table records which minutes each resource reported. It fills as events arrive and once from `plane-events.jsonl` at startup (6 s for 220,000 ticks on the Wafer deployment).
- The dashboard and the wall link to it.
