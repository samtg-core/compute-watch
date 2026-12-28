## 2026-12-28 — The wall shows an uncertain call, and waits in a model journal

- **An uncertain call is shown at once,** with its owner, its model, how long, and what is queued behind it in the same service. On 27 Dec a failed transcription on Slice went uncertain at 21:18:38 UTC and the gateway started nothing after it for hours. The wall listed that queue as judged and showed nothing (samcloud task 1812).
- **Waits in a model journal are judged.** The journal reader now sends when each open call was created and last changed state, and the viewer keeps the time of each state change. Before, a journal call had no time and was left out without saying so.
- A queued call that still has no time is counted and listed as "Queued, wait unknown".
- A journal lists calls, not the turns that hold a device between them. Journal calls waiting with no visible holder are shown but not marked.
