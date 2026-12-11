### Added

- `belt ci` and `belt ci plan` on a machine where `belt init` was never run
  no longer refuse: they plan and run the commit (`HEAD`, or `--ref`) here
  with the embedded local-ci, say so on stderr, and create no state of
  belt's own. A worktree snapshot or another `--status-context` still needs
  `belt init`, as do `ci plan --run`, `ci plan --placement` and `ci status`.
- `belt ci` and `belt ci plan` take `-w`/`--workflow`, `-j`/`--job`,
  `--include-disabled` and `--workflows-dir`, as local-ci does. A run of
  part of the plan (`-w` or `-j`) posts no GitHub status and records why;
  `ci status <run> --post` refuses such a run.
- `belt ci` follows each job that did not pass with the step that failed,
  its exit code, the last `--tail N` lines (30 by default, 0 for none) of
  each output stream of its task, and the `belt logs` and `belt retry`
  commands for it. `--json` output is unchanged.
- `belt ci --junit <PATH>` writes the result as JUnit XML, one test suite
  per workflow and one test case per job.
- `belt hook install | status | uninstall`: a `pre-push` (or `pre-commit`)
  hook that runs `belt ci` (or `belt ci --all`) first. A shell hook that is
  there keeps all it had; another kind is refused unless `--force`, which
  moves it aside and runs it after `belt ci`. `uninstall` takes out belt's
  block alone. A `core.hooksPath` outside the repository or of Husky is not
  written to.
- `belt init` names three next steps on stderr (`belt doctor`, `belt ci`,
  `belt hook install`); its result line and `--json` output are unchanged.

### Changed

- Without `--json`, `belt ls` prints an aligned table of runs and `belt show`
  a summary of the run or task with its tasks or attempts, instead of pretty
  JSON. `--json` prints the same envelope as before.

### Fixed

- An error of `belt ci`, `ci plan` or `ci status` while reading the
  coordinator configuration or the project's planning configuration keeps
  its own code (and exit code), such as `NOT_FOUND` for a coordinator that
  was never initialized, instead of becoming `INVALID_INPUT`.
- A test of the toolchain profile no longer fails under load: it counts the
  profile's measurements instead of the lines a probe that may time out
  writes.
