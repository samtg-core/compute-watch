## 2026-12-28 — A long open turn can't push a service's queue out of view

- **A reader may print a bounded view.** A model-service reader that lists every call of an unfinished turn grows with the turn. Past 5000 calls the viewer refuses the read and that service's queue goes unjudged, at the moment a long turn has others waiting behind it. The viewer now also accepts a view that keeps every call that is not delivered history, and each open turn's latest call, as rows, with one summary per turn for the rest (samcloud task 1812).
- **Counts from a summary are exact.** The turn's total calls, delivered count and real first call come from the summary, so the wall no longer says "open at least" for a turn its tail doesn't reach.
- **Incomplete coverage is said, in its own units.** A reader that could not print its mandatory rows says how many calls, turn summaries and image jobs it left out. The wall shows "Incomplete read" with the three counts side by side. They are never added: a call and its turn's summary are the same shortfall counted twice.
- **A view that could not fit at all is not an empty queue.** That read is refused, the source is listed as not judged, and the last good rows stay.
- **No claim from part of a turn.** When a turn's latest call is not among the rows shown, the turn reads as unknown at its true last time, not as held or silent.
- **Uncertain has a reason.** A turn reads `uncertain` because the service says so of a call, because this viewer doesn't recognise the state, or because it saw only part of the turn. Only the first is reported as an uncertain call.
- Plain tail documents and both limits are unchanged. Install this viewer before pointing an entry at a reader that prints a bounded view.
