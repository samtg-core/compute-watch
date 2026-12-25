## 2026-12-25 — Queue lanes keep up with their journals

- A model journal's events are read as fast as the journal writes them again. The viewer saved the whole queue projection and the journal cursor on every event, and finished calls never left the live map, so the projection grew with every call a journal had run. On 25 Dec it was 29 MB, each source advanced about 30 events a minute against 100 to 400 written, and the Obelisk lane was 243 hours behind (samcloud task 1812).
- Finished calls beyond the newest 200 per source leave the live map. Queued, running and uncertain calls always stay. History keeps every event, as before.
- The projection and the cursors are saved together once a second, and when a subscription ends or the viewer stops. A restart replays at most that second; replay stays idempotent by source and sequence, and an old event can't bring back a call that was dropped.
- A projection saved by an earlier version is trimmed when the viewer starts.
- A capacity tick more than a day old is kept in history but not added to the live cards, so reading a backlog doesn't push current plane and rail rows out of the bounded table.
