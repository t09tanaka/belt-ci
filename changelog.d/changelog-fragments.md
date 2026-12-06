### Changed

- Changelog entries are written as fragments: a PR adds `changelog.d/<slug>.md` (next to `CHANGELOG.md`, in the root and in each crate) instead of editing `## [Unreleased]`, so PRs no longer conflict there. `scripts/changelog-fragments.py fold` merges the fragments into the changelog at release time and `--check` (run by the `fmt and clippy` job on ubuntu) validates them. See `changelog.d/README.md`.
