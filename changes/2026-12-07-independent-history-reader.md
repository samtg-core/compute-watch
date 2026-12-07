## 2026-12-07 — Keep archive queries independent of live ingestion

- Read retained history on a separate read-only SQLite connection so a large request can run while the event feed and wall keep updating.
