## 2026-12-25 — A journal's baseline doesn't reload every finished call

- When a queue subscription reconnects, the reader sends a baseline listing every call the journal still holds. The viewer loaded all of them into the live map, so one reconnect undid the bound on finished calls: after the 25 Dec deploy the Obelisk map went from 200 calls back to 96,796, all finished. The baseline now keeps open calls and the newest 200 finished ones, like the event path (samcloud task 1812).
