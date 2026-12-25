## 2026-12-25 — The wall shows what is waiting and what is stuck

- **Derived states.** `/api/wall`, `/api/dashboard` and `/api/state` now carry `attention`, and the wall lists it above the devices (samcloud task 1812). Nothing posts or repairs; the viewer stays read-only.
- **Turns waiting behind another turn:** on one device, turns that have waited ten minutes or more, with the longest wait, who is waiting, and each open turn with when it last made a call. A holder with a call running, or between calls with one accepted in the last ten minutes, is the queue working and reads plain. A holder with no call for ten minutes while not running, or no visible holder, is marked. On 25 Dec four crew seats waited up to 110 minutes on Obelisk behind one active turn, and the wall had no line for it.
- **Turns ending in error in a row:** three or more on one seat and thread, the last within a day. On 3 Dec a seat failed five deliveries in a row and the only record was its own log.
- **An open turn with no event for thirty minutes.**
- A state comes only from a source read in the last 90 seconds. Anything else is listed as "Not judged", never as clear.
