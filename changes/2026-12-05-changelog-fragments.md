## 2026-12-05 — The changelog is one file per change

- A pull request's changelog entry is now its own file, `changes/YYYY-MM-DD-<slug>.md`, headed `## YYYY-MM-DD — <what changed>`, not an edit at the top of `CHANGELOG.md`, so two open pull requests no longer conflict there. This is the same convention samcloud adopted on 3 Dec (samcloud #66, ticket 1216).
- `scripts/changelog.py` (samcloud's script) checks the entries (`check`), prints the changelog with them folded in (`show`), and moves them into `CHANGELOG.md` (`fold`), which the maintainer runs in a pull request of its own. `test_changelog_fragments.py` tests it and checks this repository's entries. `README.md`, `AGENTS.md` and `changes/README.md` say where an entry goes.
