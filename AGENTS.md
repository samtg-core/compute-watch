# Compute watch maintenance

- Keep changes committed and pushed to the canonical core repository; update README.md and CHANGELOG.md when behaviour or configuration changes.
- Keep fleet URLs, resource/service IDs, SSH routes and journal locations in deployment configuration outside Git. Use generic examples in source.
- Preserve read-only observation: this viewer must not dispatch, release leases, acknowledge delivery or restart observed workloads.
- Keep private runtime captures, credentials, viewer keys, databases and logs outside commits.
- Verify history/server and shipped-browser checks for relevant changes. Unknown or disconnected coverage must not become an invented zero or successful outcome.
