# Contributing

Thank you for helping. This document says how to build and test the
repository and what a pull request needs. Everyone taking part follows the
[code of conduct](CODE_OF_CONDUCT.md). Report vulnerabilities privately, as
[SECURITY.md](SECURITY.md) describes, never in an issue.

## The repository

A Cargo workspace. The root package is `belt-ci` (the `belt` CLI and library);
the crates under `crates/` (`fast-worktree`, `local-ci`, `portool`,
`task-traffic-controller`) are members with their own versions and changelogs.
Cargo commands without `-p` or `--workspace` act on `belt-ci` only.

## Development environment

- Rust: the current stable toolchain for building, formatting and linting
  (`rustup component add rustfmt clippy llvm-tools-preview`). The minimum
  supported Rust version is 1.89 (1.85 for `portool`); CI checks both.
- Git LFS: some source tests use the real `git lfs`.
- Node.js 20 and npm: the `local-ci` sharding tests run Vitest and Jest from
  `crates/local-ci/examples/sharding/node` (`npm ci` there first).
- For the coverage and mutation gates: `cargo-llvm-cov` and
  `cargo-schemata` 0.8.0 (`cargo install cargo-schemata --locked --version 0.8.0`).
- For the dependency checks: `cargo-deny` and `cargo-audit`.

macOS and Linux are supported; the CI runs on both.

## Checks

CI (`.github/workflows/ci.yml`) runs all of these; the `all checks passed` job
succeeds only when every other job did. Run the ones your change touches
before you open a pull request.

```sh
cargo fmt --all --check
cargo clippy --all-targets -- -D warnings
cargo clippy -p local-ci --all-targets --all-features -- -D warnings

cargo test --lib                       # belt unit tests
cargo test --test it                   # belt integration tests
cargo test -p local-ci                 # a member crate (likewise -p portool, ...)
cargo nextest run --workspace          # everything, as CI runs it

cargo +1.89 check --all-targets        # MSRV
(cd crates/portool && cargo +1.85 check -p portool --all-targets)

cargo deny check advisories licenses bans sources
cargo audit --deny warnings
```

### Coverage and mutation gates

Modules listed in `scripts/pure-modules.txt` are pure (no I/O) and must keep
100% line coverage and no surviving mutant:

```sh
scripts/coverage-gate.sh
python3 scripts/mutation-run.py --shard 0/4   # then 1/4, 2/4 and 3/4
```

A change to a listed module comes with the tests that keep both gates green.
Do not lower a gate, exclude a mutant or skip a test to make a change pass.
`local-ci` and `task-traffic-controller` have their own gates
(`crates/<crate>/scripts/coverage-gate.sh` and the `cargo schemata` jobs in
CI).

### Dependencies

`deny.toml` (cargo-deny) and `.cargo/audit.toml` (cargo-audit) refuse RustSec
advisories, unmaintained crates, yanked versions, licenses outside the allow
list and sources other than crates.io. An exception needs its advisory id and
a reason, in both files. Update a single crate with `cargo update -p <crate>`
and check the MSRV afterwards; a blanket `cargo update` can raise it.

## Changelog fragments

A pull request does not edit `CHANGELOG.md`. It adds
`changelog.d/<branch-name>.md` for the root crate, and
`crates/<crate>/changelog.d/<branch-name>.md` for each member crate it
changes, with `### Added`, `### Changed`, `### Deprecated`, `### Removed`,
`### Fixed` or `### Security` sections. See `changelog.d/README.md`, then
check them with:

```sh
python3 scripts/changelog-fragments.py --check
```

## Pull requests

- Branch from `main` and open the pull request against `main`.
- One change per pull request: a fix, a feature or a refactoring, with its
  tests. Separate unrelated clean-ups.
- Say what changed and why, and how you checked it (the commands above).
- Keep commits readable; history is kept with merge commits, so do not
  rewrite commits others may have pulled.
- New CI steps use actions pinned to a full commit SHA, with the tag in a
  comment (`uses: owner/action@<40 hex> # v1.2.3`); Dependabot keeps them
  current.
- By contributing, you agree that your contribution is licensed under the
  MIT license of the repository.
