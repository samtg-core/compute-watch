## 2026-12-28 — A long open turn can't push a service's queue out of view

- **A reader may print a bounded view.** A model-service reader that lists every call of an unfinished turn grows with the turn. Past 5000 calls the viewer refuses the read and that service's queue goes unjudged, at the moment a long turn has others waiting behind it. The viewer now also accepts a view that keeps every undelivered call and each open turn's latest call as rows, with one summary per turn for the rest (samcloud task 1812).
- **Counts from a summary are exact.** The turn's total calls, delivered count and real first call come from the summary, so the wall no longer says "open at least" for a turn its tail doesn't reach.
- **Incomplete coverage is said.** If a reader could not print even its mandatory rows it says so, and the wall shows "Incomplete read" with how many were left out. A summarised turn with none of its calls shown reads as uncertain and stays listed.
- A plain tail document is handled exactly as before, and the limits are unchanged.
