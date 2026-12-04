# Compute watch maintenance

- Keep changes committed and pushed to the canonical core repository; update README.md when behaviour or configuration changes, and record the change as its own file under `changes/` (not in CHANGELOG.md; see `changes/README.md`).
- Keep fleet URLs, resource/service IDs, SSH routes and journal locations in deployment configuration outside Git. Use generic examples in source.
- Preserve read-only observation: this viewer must not dispatch, release leases, acknowledge delivery or restart observed workloads.
- Keep private runtime captures, credentials, viewer keys, databases and logs outside commits.
- Verify history/server and shipped-browser checks for relevant changes. Unknown or disconnected coverage must not become an invented zero or successful outcome.
