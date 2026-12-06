# Changelog fragments

A PR does not edit `CHANGELOG.md`. It adds one file here, named after the PR or
branch (`changelog.d/<slug>.md`), so PRs never conflict in `## [Unreleased]`.
Each crate has its own `crates/<crate>/changelog.d/` for its own
`CHANGELOG.md`. Write the entry where the change is: the root one for belt, a
crate's for that crate (both when both change).

A fragment holds one or more sections, each a `### <Section>` heading followed
by entries (same style as in `CHANGELOG.md`). Sections: Added, Changed,
Deprecated, Removed, Fixed, Security. No other headings, no empty files.

```markdown
### Fixed

- `belt wait` no longer ...
```

CI runs `python3 scripts/changelog-fragments.py --check`. At release time:

```sh
python3 scripts/changelog-fragments.py fold                      # into ## [Unreleased]
python3 scripts/changelog-fragments.py fold --release 0.5.0 --date 2026-12-07
```

`fold` merges the fragments (by file name) into the changelog, sections in the
order above, and deletes them. `--changelog PATH` limits it to one changelog.
