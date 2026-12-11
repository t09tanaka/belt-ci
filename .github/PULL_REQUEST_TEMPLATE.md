## What and why

<!-- What this pull request changes, and the problem it solves. Link the issue, if any. -->

## How it was checked

<!-- The commands you ran (see CONTRIBUTING.md) and what they showed. -->

- [ ] `cargo fmt --all --check` and `cargo clippy --all-targets -- -D warnings`
- [ ] The tests for what changed (`cargo test --lib`, `cargo test --test it`, `cargo test -p <crate>`)
- [ ] A changed pure module (`scripts/pure-modules.txt`) keeps 100% line coverage and no surviving mutant
- [ ] A dependency change passes `cargo deny check` and `cargo audit --deny warnings`, and the MSRV check

## Changelog

- [ ] A fragment in `changelog.d/` (and `crates/<crate>/changelog.d/` for each member crate changed), checked with `python3 scripts/changelog-fragments.py --check`; or no user-visible change

## Notes for the reviewer

<!-- Anything that needs attention: compatibility, a migration, a follow-up left out on purpose. -->
