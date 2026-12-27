# Changelog

All notable changes to belt are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/), and this project adheres to
[Semantic Versioning](https://semver.org/) (pre-1.0: a breaking change bumps
the minor version).

## [Unreleased]

## [0.7.6] - 2026-12-27

### Fixed

- After a reboot, `belt init` and the resident could refuse their own files,
  and the source store could refuse to delete, retain or restore in place:
  records kept the device number of a file, which the system assigns again at
  each boot. These records still keep it but no longer compare it.
- After a reboot, a pending Vault deletion claim could no longer be replayed. A
  claim that keeps failing no longer stops the deletion of other runs, and the
  classification pin is written atomically.
- An upgrade interrupted by a clock jump, a reboot or a CLI that died could be
  left unfinished or restored wrongly: the trial deadline now uses the
  monotonic clock of its boot, each trial is fenced to its own CLI, database
  copies are checked before a restore, and the drain control is restored.
- Worker rekey and worker-service install, upgrade, refresh-env and rollback
  now recover from an interruption, and a database is replaced without its log
  only when it is broken.
- Toolchain profile fingerprints, setup caches, workspace IDs and execution
  receipts no longer change or get refused after a reboot because of `st_dev`.
- Through `fast-worktree` 0.10.1: a reused install PID no longer makes waiting
  for a background install hang.
- Through `local-ci` 0.28.3: lock errors other than contention are no longer
  retried forever.
- On macOS, a running agent was rejected when `launchctl print` showed nested
  `LWCR` blocks.

## [0.7.5] - 2026-12-16

### Fixed

- A worker that had been sent 256 different frozen plans (or 1 GiB of them)
  within the retention time refused every further one with `OVERLOADED`, even
  with nothing running, until the GC removed old ones. A delivery that does
  not fit now evicts the plans used longest ago. A plan an unfinished attempt
  names, or one delivered or accepted within the last minute, stays; the
  delivery is refused only when nothing else can make room.

## [0.7.4] - 2026-12-16

### Changed

- A CI task of a source with a `[[post_add]]` hook, which keeps the npm preset,
  now gets `node_modules` from the `node_modules` cache for its job's `npm ci`
  from the second attempt on: the cache puts its entry in place of the
  `node_modules` the preparation installed, as long as no step before the
  install changed it (spec 22.1). Before, `npm ci` deleted it and installed
  everything again on every attempt.
- The `node_modules` cache also stands in for installs whose lifecycle scripts
  set variables in front of `prisma generate` or `husky`, run a `husky` script
  of the package above (`cd .. && npm run prepare`), or run `prisma generate`
  with a `prisma.config.*` file or a generator of their own, as long as the
  install leaves every file outside `node_modules` with what it held (see the
  local-ci changelog).

- `actions/download-artifact` no longer moves one 640 KiB chunk per parent
  tick. A worker and parent that both offer the new `hello` feature
  `ci_workflow_artifact_batch_v1` hand the step's next request back with each
  answer, so one pass answers up to 64 requests (for at most a second). With a
  worker or parent that lacks it, a pass answers one request, as before.
- A worker keeps each artifact file it downloaded and verified in
  `artifact-cache/` of its state directory, by SHA-256. The next step on the
  same worker that downloads the same bytes (another shard of the job, a later
  job of the run) places that copy without asking the parent, hashes it, and
  fetches the file again if it does not match. A step that downloads a file
  another step on the worker is fetching waits for it instead of fetching it
  twice (for up to 10 minutes). A cache that fails only costs the fetch. The
  cache keeps a file for 24 hours after its last use and at most 4 GiB or
  4,096 files, least recently used first; the bounds are applied at the end
  of each download step that kept a file and when the worker starts.

- A worker that uploads a workflow artifact keeps the files the parent
  accepted in its `artifact-cache/`, like the files it downloads. A later step
  on the same worker that downloads the same bytes (another shard of the job,
  a later job) places them from there, hashed, instead of fetching back what
  the worker just sent. What is kept is a new copy, made like a fetched file,
  so a file placed from it has the same mode as the same file fetched (not
  the uploaded file's executable bits). The cache's bounds are applied after
  the upload too.
- The resident parent answers the chunks of an `actions/download-artifact`
  step from a task of its own, one after another for as long as the step asks
  them, instead of one pass of at most a second per tick. Between two passes
  a download waited for the rest of the tick (every worker looked at, every
  attempt followed, tasks placed), and no chunk moved meanwhile. Each stream
  logs one line when it ends: chunks, bytes, time, the time spent reading and
  calling the worker, and why it ended. It needs a worker that agreed
  `ci_workflow_artifact_batch_v1`; with any other worker, and in a parent that
  only ticks, a download moves on in the tick's passes as before.
- A step that waits for the parent's answer to an artifact action looks for it
  at most every 8 ms (40 ms before), so a chunk that arrived over the network
  is taken a few milliseconds later instead of up to 40.

- A CI task whose step the task's own matrix keeps from running (an
  `if: matrix.os == 'ubuntu-latest'` step on the macOS leg) is now forecast
  from the runtimes its workers recorded. Before, that step was asked for as
  one more command, no run ever measured it, and every worker answered with
  the fallback figure for the whole task (see the local-ci changelog). The
  same holds for a step that `runner.os` and the matrix together keep from
  running on a worker's OS (`runner.os != 'macOS' || matrix.os ==
  'macos-latest'` for the `ubuntu-latest` leg on a macOS worker).
- A worker that measured a task but answers `fallback` only because
  unmeasured work is queued ahead of it now keeps its own runtime (its start
  plus what it measured). Before, it was given the runtime the other workers
  measured, and a worker that runs the task faster than they do lost its
  advantage.
- A worker that never ran a task is now given the runtime the others measured
  scaled by cores: their runtimes times their cores (the lower median),
  divided by its own. An 8-core worker no longer ties with a 12-core one that
  measured the task and wins on its id; a worker with more cores is given
  less. Placement, `belt estimate` and the placement preview read the cores
  each worker reported at `inspect`, and the placement reason says
  `scaled to N cores` (`baseline_cores` in the decision). When a worker that
  measured the task, or the one given the runtime, did not report its cores,
  the plain median is given as before.
- The tasks of a run whose chains have no measured duration (the first run of
  a workflow, or one whose durations aged out), and those whose chains are
  equally long, are now queued with the task more tasks wait for first: a
  build that test shards need goes before jobs nothing needs, instead of in
  the workflow's order.

### Fixed

- Work-stealing no longer takes an attempt off its worker once it has begun a
  step that starts no command (an `actions/download-artifact` or
  `actions/upload-artifact` step): such an attempt is working, not waiting,
  and taking it off threw away what it had fetched. The worker reports when
  the first such step began (`in_process_step_at_ms` in the attempt status;
  an older worker does not, and its attempts are handled as before).
- The placement right after a steal now goes to the worker work-stealing
  chose whenever that worker is compared with a usable forecast (decision
  reason `stolen`), instead of being decided again by earliest finish and
  often going back to the worker it was taken off. When that worker cannot
  take it any more, the task is placed as usual.
- A task is no longer given to the only worker compared when the source of
  the run reached another worker while the placement waited for forecasts:
  the delivery no longer counted as under way, and that worker had not been
  compared. The task now waits for the next tick, which compares both.

## [0.7.3] - 2026-12-13

### Fixed

- A CI task whose own job runs `npm ci` (one plain install step) no longer
  has its workspace preparation install the npm preset's `node_modules`
  first. `npm ci` deleted them and installed everything again on every
  attempt, and the `node_modules` cache, which stands in for an install
  only where there is no `node_modules`, never applied. Such a task now
  leaves the npm preset out (`--skip-preset npm`, spec 22.1), still requires
  node and npm, and its second attempt with the same lock file gets
  `node_modules` from the cache without running `npm ci`. Jobs that use npm
  without installing (`npm run lint` alone), plain commands (`belt run`,
  `belt exec`) and sources with a `[[post_add]]` hook prepare the preset as
  before.

- A new coordinator or worker database now takes all of its schema steps in one commit instead of one commit per step. Each commit is a full flush of the drive cache (`F_FULLFSYNC` on macOS), so creating the two databases cost about 45 flushes at the first start of a resident. On a machine busy with other writes each flush waits behind those of other processes, and the start could pass its 20-second limit (`resident startup timed out`). An existing database still migrates one committed step at a time.

## [0.7.2] - 2026-12-12

### Added

- `belt init` and `belt workers add <name>` give a new worker a random,
  permanent id (`wrk_<ULID>`, like run, task and attempt ids) and record the
  name as its display name (`local_worker_display_name` /
  `display_name`). A retired machine's name can be given to its replacement
  right away: the replacement's id is new, so the old id's retired identity
  and learned timings do not apply to it.
- `belt workers add <name>` run again after a failed `--install` sends the
  same generated id (kept in the coordinator state until the worker is
  registered; at most 32, none older than 30 days). `workers add <name>
  --id <id>` (or `workers add wrk_<ULID>`) adds a host that already has a
  worker by its id, for example a member set up by 0.7.1 or earlier.
- `belt group join` carries both members' display names (with a member of an
  earlier version it joins without them), and `belt init --json` and
  `belt group --json` report `display_name`.

### Changed

- `belt workers` lists each worker by its display name alone (its id when it
  has none); `--json` keeps `id` and `display_name`.
- `belt workers add <name>` re-adds the registered worker that `<name>` names
  by id or display name, instead of refusing a display name.
- A display name may not have the form of a generated id (`wrk_<ULID>`).
- `belt init --name` run again accepts the recorded display name as well as
  the id. Workers registered by 0.7.1 or earlier keep their names as ids;
  nothing is migrated.

## [0.7.1] - 2026-12-12

### Added

- Workers can carry a display name beside their id: `display_name` in
  `[[workers]]` and `local_worker_display_name` in `[coordinator]`. A display
  name follows the worker id rules and may not be another worker's id or
  display name.
- `belt workers rename <target> <new_name>` gives a worker (the local one or a
  registered one, named by id or current display name) a display name. Only
  the user configuration changes, in place and atomically, keeping comments
  and layout; the worker id, its learned timings and its attempt history stay,
  and nothing is restarted. The worker's own id removes the alias. Recorded
  as `admin.workers.rename` when `[audit]` is enabled.
- Every `belt workers` subcommand that names an existing worker (all but
  `add`) takes a display name for the worker id. `workers forget` refuses a
  name that is both a display name and the id of a worker the coordinator
  still knows; `workers rename` refuses such an id as a display name, and
  `workers add` refuses an id that is already a display name, before any
  remote step. `belt workers`, `belt top`, `belt show`, the text of
  `belt ci plan --placement` and the blocked, stalled and source-delivery
  notices of `belt ci` show the display name. `--json` keeps the id in `id` and
  `worker_id`; `belt workers --json` adds `display_name` and `belt top --json`
  adds `display_names` for the workers that have one.

- `inspect` answers a `traffic` window (the task-traffic-controller budget, the running weight, and how many commands wait and their weight), read from the worker's ledger without writing; it is left out when the ledger cannot be read in a moment, and an older worker never sends it.

### Changed

- A configuration with `display_name` or `local_worker_display_name` is
  refused by belt 0.7.0 and earlier (unknown keys are errors): upgrade belt on
  the machine whose configuration it is before giving a worker a display name.
- `docs/github-actions-compatibility.md`, `README.md` and
  `docs/getting-started.md` describe what 0.7.0 shipped (`container:`, local
  composite actions and reusable workflows, the added setup actions,
  `hashFiles()`, `concurrency:`, `belt hook install`, the installers,
  `self-update` and `completions`) without the old *unreleased* markers.

- The resident now brings the inputs of up to four runs to a worker side by side instead of one after another, so runs submitted together are no longer staggered by each other's delivery. Runs of one source still go in order (the second finds the first one's files on the worker), and each run's ordering, retries and failure counts are as before.

- The coordinator follows workers every 250 ms while an attempt is being placed, prepared or started and while a task waits in the queue, about once a second while commands run or an accepted attempt waits for a free slot, and at the heartbeat otherwise. A queue-only wait, or a placement the worker does not acknowledge, stops the early ticks after 40 in a row.
- The `running` and `terminal` receipts and the attempt's state edges are recorded with the worker's own times, kept between what the coordinator already knew and the time it received them, so a short job is no longer rounded to the follow interval.
- The idle-sleep inhibition is settled while the supervisor's setup runs instead of before it, and a worker's prepare wakes the moment a permit or a result is ready instead of at the next poll.

- Within one placement tick a worker is no longer asked again for a forecast it already answered: the same workload (beside the same pending work, on the same worker boot) is answered from the first reply while it is young. A placement on the worker changes its pending work, so the next question to it is asked anew; decisions are those of asking every time.

- The resident now builds the source bundles of different sources side by side (up to four at once) instead of one at a time, so several projects submitted together no longer wait for each other's bundle. Transfers of one source still make its bundle once, and the sweep of old bundles runs only when no transfer holds the bundles (it is skipped otherwise and done by the next one).

- Placement adds the time a worker's waiting task-traffic-controller commands would delay the task (the waiting weight's share of the budget, at most the task's own run time) to the contention it already counts, so a worker with a deep queue loses to an otherwise equal idle one. A worker that does not report a queue is compared as before.

### Fixed

- A CI task's CPU share (threads and task-traffic-controller step weight) is now the CPU divided by the larger of the attempts running commands and the attempts the worker holds (up to `max_active_task`). With staggered arrivals the old count gave the first steps large weights that together exceeded the budget, so only 2 or 3 of 6 placed tasks were admitted at once; now all of them are. A lone task is still not limited.

## [0.7.0] - 2026-12-12

### Added

- `belt ci` reuses results unit by unit when no earlier run stands for the
  whole plan: the jobs that need one another (or share a job, artifacts or a
  local action) form a unit, keyed by what it runs and what it reads (with
  `paths` / `paths-ignore`: the files they take in, every file at the root,
  `.github/`, the workflow directories, every `package.json` and the base;
  without them, the whole source). A unit an earlier run passed with the
  same key within a day is reported from that run (`"reused_from"` on its job
  lines, `[reused from <run>]` in text) and only the rest of the plan is
  queued; the GitHub status and exit code cover every job, and when every
  unit is reused the status is posted for the commit at hand. A newer
  failure of a unit is never hidden by an older pass (nor by a whole run
  reused), advisory checks (`audit`) are never reused alone, `--no-cache`
  runs every job, and a `[ci] no_cache` entry runs only the unit of the job
  it names. Plans with a matrix are still reused only whole.

- An append-only audit log: with `[audit] enabled = true` in the user config, belt appends one JSON line per
  event to `audit.jsonl` in the coordinator's state directory (or `[audit] path`), mode 0600: runs created,
  completed, cancelled and reused, attempts started, finished, retired and stolen (the resident follows the
  coordinator's committed event journal), and the administrative commands `init`, `upgrade`,
  `workers add|forget|upgrade` and `group rotate-key`. A line names the user, host, cluster, run, task, attempt,
  worker, outcome, exit code, duration and the names of the run's secret files, never a secret value, a run's
  spec, argv or environment. The file is rotated at `[audit] max_bytes` (10 MiB) keeping `max_files` (5)
  rotated files. A failed audit write is a warning and never fails what it records.
- `belt audit export [--since ISO|DURATION] [--limit N] [--source log|db]` prints the audit records as JSON
  lines (`--json`: one envelope); `--source db` builds them from the runs the coordinator database still holds,
  without a resident.
- `belt metrics [--format prometheus|json]` prints a read-only snapshot as Prometheus text (0.0.4) or JSON:
  workers by connection state, current tasks, runs by outcome, reuse hits, attempt durations and each worker's
  CPU cores and memory.
- `belt doctor --bundle <PATH>` also writes a diagnostic `.tar.gz` (mode 0600, never overwriting): the redacted
  doctor report, version and OS, workers, the redacted user config, the end of `resident.log` and the database's
  table sizes. The cluster key, the secrets vault, SSH keys and environment values are never put in it; home
  paths, secret-looking values and the known secret values in any encoding are replaced.
- The supervisor honours GitHub Actions' `::add-mask::<value>` in command output: the spool and the step-log copy
  show the command as `::add-mask::***`, and the value is masked in the rest of the attempt's output and its job
  errors. Like on GitHub, such a value only masks output: an artifact holding it is not refused.

- `belt ci` runs jobs with `container:`, local composite actions, local reusable workflows, the common setup
  actions (pnpm, bun, uv, mise, rust-toolchain) and `hashFiles()` anywhere, as local-ci does; a task with a job
  container is placed only on a worker whose Docker engine answers, as one with services is.

- `[policy] allowed_repos` in the user config limits which repositories runs
  may come from: `github:<owner>/<name>`, `github:<owner>/*` and
  `root:<commit>`. Without it (or with an empty list) every run is allowed, as
  before. With it, a run whose repository identity does not match is refused
  with `INVALID_INPUT`: by the CLI right after the capture of `submit` and
  `ci`, and again by the resident on enqueue (which then drops the capture).
  A run with no identity, or one the patterns cannot name, is refused; a bad
  pattern refuses the config; a project's `.belt.toml` cannot set it. The
  identity is taken from the submitter's own `origin` remote path and does not
  prove the host: the policy guards against running work nobody meant to run,
  it is not a sandbox (spec 5.0).
- `workers add --install --download` and `workers upgrade --download` send a
  worker of another OS or architecture the release build of the parent's
  version for its target, downloaded with `curl` and checked against the
  release's `.sha256` before it is opened, without running it on the parent.
  `--binary` still wins and is the way for a parent without network access
  or one built from unreleased source (the download is the release of the
  version number, not a copy of the parent); when the release cannot be had,
  nothing is sent and the message names `--binary`.
- `packaging/systemd/50-belt-worker.rules`: a polkit rule template that allows
  a Linux system worker's account `systemctl --system start` and `stop` on its
  own unit only (polkit 0.106 or later; belt does not go through sudo).
  `doctor` states this requirement for a Linux system service
  (`system_service`) in place of the lingering check.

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

- The worker's pinned runs restore and save the `node_modules` of plain install steps (`npm ci`, and `pnpm`,
  yarn 1 and `bun` installs of the lock file) in a cache next to the build cache, scoped by the repository and
  the OS and architecture as the build cache is: an install with the same lock files, manifests, node, package
  manager, flags and variables as an earlier one on that worker gets its `node_modules` as a copy-on-write clone
  and does not run (see local-ci's changelog for what counts). It is off for a source that names no repository,
  and with `LOCAL_CI_NO_NODE_CACHE` or `LOCAL_CI_NO_BUILD_CACHE` in the worker's environment.

- Prebuilt `belt` for macOS and Linux on arm64 and x86_64: a tag `vX.Y.Z` runs the new `belt release` workflow,
  which attaches `belt-vX.Y.Z-<target>.tar.gz` with its `.sha256`, a CycloneDX SBOM (`belt-vX.Y.Z.cdx.json`) and
  a Homebrew formula (`belt.rb`) to the release, each with a SLSA build provenance attestation
  (`gh attestation verify <file> --repo t09tanaka/belt-ci`). The crate carries `[package.metadata.binstall]`, so
  `cargo binstall belt-ci` takes the same archives.
- `scripts/install.sh` (`curl -fsSL https://raw.githubusercontent.com/t09tanaka/belt-ci/main/scripts/install.sh | sh`)
  installs the newest published belt release that has this machine's archive (or `BELT_VERSION`) into `~/.local/bin` (or `BELT_INSTALL_DIR`): it checks the
  archive against its `.sha256`, accepts only an archive that holds the regular file `belt` alone, checks that the
  executable reports the version asked for, and moves it into place with one rename.
- `belt completions <bash|zsh|fish|powershell|elvish>` prints the shell's completion script.
- `belt self-update` replaces the running executable with the newest published belt release that has this
  machine's archive (`--version X.Y.Z` for another one, older ones included): it downloads with `curl` over HTTPS only, checks the archive against the release's
  `.sha256`, unpacks its one regular file `belt` into a private directory next to the executable, checks that it
  reports the version asked for and renames it over the executable. `--check` only says whether a newer release
  exists; without a terminal it needs `--yes`. An executable under Homebrew or Nix, or in a directory every user
  may write without the sticky bit, is not replaced. The resident keeps running its own copy; `belt upgrade`
  moves it to the new build.

### Changed

- The README is rewritten in English for new users: what belt is, a quick
  start (`cargo install`, `belt init`, `belt ci`, a `pre-push` hook written
  by hand), an architecture diagram, a feature comparison with
  GitHub-hosted runners and `act`, the measured numbers the repository holds,
  and links to the embedded tools under `crates/`. Stale text (the "in
  development" status, `NOT_IMPLEMENTED` commands, follow-up work that has
  since shipped, and a library note after the license) is gone.
- New English guides in `docs/`: `getting-started.md`, `architecture.md`,
  `security.md` (trust model, keys, SSH, secrets, policy, audit, supply
  chain, and a SOC 2 / ISO 27001 mapping that states belt is not certified),
  `enterprise-deployment.md` (systemd and launchd, firewall and SSH, key
  rotation, metrics, audit export, upgrades), `github-actions-compatibility.md`
  (what `belt ci` runs, skips and refuses) and `wsl2.md` (the Linux build in
  WSL2, which the project does not test).

- Without `--json`, `belt ls` prints an aligned table of runs and `belt show`
  a summary of the run or task with its tasks or attempts, instead of pretty
  JSON. `--json` prints the same envelope as before.

- A worker now divides its CPU between the CI tasks it runs at once. Before each step, the supervisor counts
  the other attempts on the worker that are running commands (of every member; a prefetched attempt that has
  not started its first command is not counted) and gives the step the smaller of task-traffic-controller's
  budget and the logical cores divided by that number plus one, at least 1: in `CARGO_BUILD_JOBS`,
  `NEXTEST_TEST_THREADS` and `RUST_TEST_THREADS` (unless the environment, workflow, job or step sets them) and
  as the step's weight in task-traffic-controller. A task that runs alone, such as the last job of a run, is
  not limited, and gets the whole CPU for its next step as soon as the others end. A task-traffic-controller
  pattern that matches the step's command keeps its fixed `weight`, and its `min_weight` stays a floor; otherwise
  the share is an explicit weight, taking precedence over the learned one.
- The parent now moves a task that waits on a busy worker to an idle one (work-stealing). After each tick's
  placements, when no queued task is left waiting, an attempt that has waited at least 30 seconds before its
  first command (accepted or ready, not in the middle of its preparation) on a worker whose active slots are
  taken, or whose first command waits in the worker's task-traffic-controller admission, is retired (reason `steal`, event `stolen_for_idle_worker`) for a worker with a free active slot that
  has the run's input, meets the task's requirements by the placement's rule (frozen toolchains: it is asked
  `ResolveToolchains` as a placement would) and was not left out of the task for a lasting reason; once the worker confirms the retire, the task is placed again as usual. An attempt the
  parent has seen start a command is never chosen, one that starts before the retire arrives is stopped before
  the task moves, a task is moved at most once, and nothing more is moved while a move (asked for within the
  last 10 minutes) waits for its confirmation.

- The release build optimizes for size (`opt-level = "s"`), keeping `opt-level = 3` for `sha2`,
  `libsqlite3-sys` and `zstd-sys`. `panic` stays `unwind`.

- Placement now counts the slowdown of running beside the tasks the parent already holds on a worker. A
  worker's forecast counts the wait for an active slot but not that tasks sharing its CPU and disk run
  longer, so the heavy tasks of a run piled up on the slightly faster worker while another sat idle. The
  predicted completion now adds, for each task held there up to the worker's `max_active_task`, `1 / slots`
  of the task's run and setup time (about twice as long with every slot taken, nothing on an idle worker or
  one whose slots are not known); the placement reason shows the amount and the busy slots.
- A worker that has never run a task and answers only a fallback ranking with a start is compared with the
  runtime the other candidates measured (the lower median) in place of the configured per-step figure, so a
  fixed 60 s step no longer beats a job measured at 180 s elsewhere. The reason shows the runtime it was given.
- The tasks of a submission are queued by the longest chain of work each one starts (its own measured
  duration plus the longest chain of the tasks that `needs` it), so a short job that a long one waits on
  starts before a longer job that nothing waits on.
- The time a transfer takes is learned per repository (and secret bundle and in-place), not per source, so
  the next commit's run finds the time of the last. Sources without a repository, readiness and collection
  stay keyed by the exact source.
- A task's acceptance no longer measures every tool again once the profile is 30 seconds old: with unchanged
  tool files it is accepted against the cached profile while the profile is measured again in the
  background; only drift or a profile older than 10 minutes is measured before the answer.
- The check of a toolchain before each launch no longer reads a sealed install whole: a file without a write
  bit whose metadata (device, inode, size, modification and change time, mode) is unchanged since this process
  last hashed it, within 10 minutes, is not read again; any other file is hashed and its drift seen.
- A capture no longer reads every object it finds in the source store whole: an object whose metadata is
  unchanged since it was read whole, within 24 hours, is reused as it is (see local-ci). Its records are kept
  in `sources/verified-objects`.

- The release workflows of fast-worktree, local-ci, portool and task-traffic-controller pin every action to a
  commit and attest the build provenance of each archive. The build no longer holds write access: it hands the
  archives to a separate job that checks them, attests them and attaches them. A run whose tag is not the commit
  the run started on is refused (run them from the tag: `gh workflow run <workflow> --ref <tag> -f tag=<tag>`),
  runs of one tag no longer overlap, and the builds no longer save a Rust cache that no other tag could read.
- The published crate leaves out the design documents (`docs/spec.md`, `docs/plan.md`,
  `docs/performance-0.1.0.md`), the S26 trial scripts, the workflows and the changelog fragments: 444 files and
  3.5 MiB compressed become 421 files and 3.0 MiB.

- Toolchain declaration files are parsed with `serde_norway`, a maintained
  fork of the deprecated `serde_yaml` (whose `unsafe-libyaml` parser is
  unmaintained, RUSTSEC-2024-0449). Parsing behaves the same.

- Bulk bytes travel as binary between a coordinator and a worker of this version: blob chunks
  (`blob_put`, `blob_put_batch`), log bytes (`read_log`), artifact chunks (`blob_get`) and workflow
  artifact chunks go beside the JSON of their frame instead of inside it as base64, which was a
  third larger. Each one of at least 1 KiB that does not start like a compressed format (gzip,
  zstd, zip, PNG, JPEG, xz, bzip2, 7z, lz4, GIF, a Git pack or bundle) is compressed with zstd
  when that makes it smaller, so logs and source text cross a slow link in a fraction of the
  bytes. Both sides offer `binary_frame_v1` and `zstd_frame_v1` in `hello`; with a peer of an
  earlier version (or one that offers only the first), frames are JSON with base64 (or binary
  without compression) both ways, as before. A frame may not decode to more than the frame limit
  (2 MiB); a compressed section that claims more, or decompresses to another length than it
  claims, closes the connection before anything of that size is allocated. Secret bundles stay
  JSON and are never compressed.
- Collecting reads an artifact with up to four `blob_get`s in flight, and a log step with its
  batch of four `read_log`s in flight, once a first chunk came back whole, instead of waiting for
  each answer before asking for the next chunk, so a worker with a long round trip no longer
  costs a round trip per chunk. A worker that answers with an error is still asked once per pass.
  This needs nothing new of a worker.

### Fixed

- On Linux, `init` no longer refuses a configuration path or service
  environment value that a systemd unit can hold (quotes, braces, backslashes,
  edge whitespace): only launchd's observer needs that rule. A systemd unit
  refuses only control characters, and the unit's start and stop no longer
  check its file path against launchd's rule either.
- `systemctl` is looked up on the absolute directories of `PATH`, then in
  `/usr/bin` and `/bin`, instead of only `/usr/bin/systemctl`, so the Linux
  service works on NixOS and on systems without a merged `/usr`.
- Each systemd unit's `Description=` names what it runs (`belt coordinator and
  local worker`, `belt worker`, `belt upgrade guard`) instead of `belt worker`
  for all of them. Units an earlier version wrote are still recognized and are
  rewritten by the next upgrade.
- A Linux system-user worker unit's `PATH` no longer lists Homebrew's macOS
  prefix `/opt/homebrew/bin`; it is the account's `~/.cargo/bin` and
  `~/.local/bin`, then `/usr/local/bin:/usr/bin:/bin:/usr/local/sbin:/usr/sbin:/sbin`.
  A unit registered by an earlier version is still accepted; remove it and
  register again to take the new `PATH`.

- An error of `belt ci`, `ci plan` or `ci status` while reading the
  coordinator configuration or the project's planning configuration keeps
  its own code (and exit code), such as `NOT_FOUND` for a coordinator that
  was never initialized, instead of becoming `INVALID_INPUT`.
- A test of the toolchain profile no longer fails under load: it counts the
  profile's measurements instead of the lines a probe that may time out
  writes.

- The private Git repositories of captured sources (`sources/git/<key>.git`) no longer pile up. Versions before
  the reuse of commit-capture repositories made one per `--snapshot commit` capture, and none was ever removed
  (on one machine, well over a hundred repositories and several GB). The source page of the input retention
  now removes, under the exclusive source lock, the repositories none of whose refs names a published manifest
  and that were not used for 24 hours: at most 4 per page, looking at 16 for up to 1 second, from a cursor; a
  repository is taken out under the lock and deleted after it is released (spec 25.5, step 4). Repositories
  kept because their refs cannot be read are logged once, as a count. The `.git.tmp-<pid>-<n>` directories a
  removal that stopped part-way leaves in `sources/tmp/` are swept with the other temporaries.

### Security

- The log mask of secret files also covers `.npmrc` `_authToken`/`_auth`/`_password` values, the body lines of
  PEM private keys, and the string values of secret-looking keys in JSON files (such as `token`, `password`,
  `api_key`, `client_secret`, `private_key`), with the same minimum length (8 bytes) and common-value rules as
  dotenv values. These values are only masked in output; as before, only `KEY=VALUE` values make belt refuse an
  artifact as secret material.

- The `ssh` that links a worker passes `ForwardAgent=no` and `ForwardX11=no`.
  `ClearAllForwardings=yes` covers neither, so a `ForwardAgent yes` in the
  user's ssh config handed the worker access to the user's agent keys for as
  long as the link lived. A link that reuses an existing `ControlPath` master
  (a `ControlMaster auto` setup the user opened earlier) still gets whatever
  forwarding that master has.
- What these types hold is cleared from memory when they are dropped
  (`zeroize`): the cluster key (`ClusterKey`, and the buffers that read and
  write its file), the files of a held secret bundle (`HeldBundle`, also while
  a bundle is decoded and checked), and the mask patterns and held-back log
  bytes (`Masker`, `StreamMasker`, `StreamFinder`). Other copies are not:
  the key or bundle files sent to a worker or a capture, mask values handed to
  a supervisor, files read back on a worker, memory freed when a buffer grew,
  and memchr's own copy of each mask pattern.
- The lockfile no longer pins yanked releases (`serde`, `serde_core`,
  `serde_derive` 1.0.229, `pin-project-lite` 0.2.17), and `serde_json`
  1.0.157 is the minimum (it fixes RUSTSEC-2026-0649, -0650 and -0659).
- `deny.toml` and `.cargo/audit.toml` define the dependency policy: RustSec
  advisories (including unmaintained crates) and yanked versions fail, licenses
  are limited to the ones in use, and only crates.io is an allowed source. The
  one exception, chrono being unmaintained (RUSTSEC-2026-0543), is listed with
  its reason in both files.

## [0.6.0] - 2026-12-11

### Added

- `belt ci` reuses a run that passed. When an earlier run was submitted with the same inputs (the
  same source, the same frozen plan, the same tasks as queued with their requirements, frozen
  toolchains and timeout, and the same `belt` build) and passed as `belt ci status` decides it, and
  no newer run with the same inputs failed, ended in error or cannot be read, `belt ci` reports that run and starts
  nothing. stderr says `belt ci: reusing run <run id>`, the
  run id is the earlier run's, and the `--json` result has `"reused": true`. A run that failed, was
  cancelled, is still going, is being pruned or cannot be read again is never reused. The GitHub
  status of the reused run is posted as the options of this `belt ci` say; a post that is skipped
  (`--no-status`) is shown and not kept with the earlier run.
- `belt ci --no-cache` runs again whatever passed before. `[ci] no_cache` (and `no-cache` in
  `.local-ci.toml`) does the same for a plan with a workflow or a job it lists: a workflow by its
  path from the root of the repository or by its last components (`ci.yml` names
  `.github/workflows/ci.yml`), a job as `ci.yml:e2e`, as local-ci reads them.

- `belt top --all` shows every open run, with its tasks, failures and successes, as `belt top` did before.

### Changed

- `belt top` shows only the open runs that have a task running or waiting. A run whose tasks all ended
  (it stays open because one failed) is no longer listed, and neither is a run that has only a joined
  matrix origin left: once every variant of a dynamic matrix ended, the origin stays `held` without an
  attempt and nothing releases it, so it is no longer shown or counted as waiting. A job that needs a
  failed one is still shown while it is held, since it is released to evaluate its `if:`. The heading's
  counts, the failure and success lines and `belt --json top` follow the same selection (the JSON keys
  are unchanged), and the run, failure and success bounds are counted after it, so old runs no longer
  push a run going on out of the view. When nothing is going on, the screen says so and points to
  `--all`.

- A workflow artifact upload no longer reads and hashes every file a second time when it is published.
  The files the parent hashed to their digests in the same pass (as they arrived, or when it found
  them already published) are checked only to be the same, unchanged file of the declared length (not
  removed, replaced, written or cut since); files published by an earlier pass are hashed again as before. Their
  directory is synced once for all of them instead of once per file.
- The check before a collection's acknowledgement still reads every artifact back against its
  digest, but syncs their directory once instead of once per artifact.
- A worker serves the chunks of an artifact (`blob_get`) from the file it opened for the first chunk,
  without looking up and parsing the attempt's stored result again for each chunk. At most 8 files
  are kept open; a file that was removed, replaced or cut is opened again from its name, and the
  files of an attempt are closed when it is acknowledged, released or retired. A `read_log` chunk
  opens the log file once instead of twice.
- The messages of a workflow artifact step (`pending.json`, the answers, the copy of a large receipt)
  and the files of the step's scratch area are no longer synced to disk one by one: they live only as
  long as the step, and are still written whole and renamed into place. The receipt a worker keeps in
  the run's artifact area is still synced.
- The `worker --stdio` bridge copies in 256 KiB pieces instead of 8 KiB, and a frame is encoded into
  one buffer instead of being built twice.
- A streamed source upload reads its chunks without three seeks each: the size is checked before a
  read that does not continue from where the file is, after the last chunk and on a short read. A
  file that grows or shrinks while it is sent is still refused with the same size error.
- ssh to a worker passes `ControlMaster=no` (a long-lived worker link does not become the master
  connection that a `ControlMaster auto` config would share; an existing `ControlPath` master is
  still used) and `IPQoS=throughput` (bulk traffic is not marked for the background class that
  OpenSSH before 10.1 used by default; newer versions read it as `none`, best effort).
- `belt workers upgrade` (and `workers add`) stage the binary faster. It is streamed from disk to
  ssh instead of being held in memory twice, and it is gzip-compressed on the wire when both the
  worker host and the parent have `gzip` (the SHA-256 is still checked over the unpacked bytes). The
  staged binary's `--version` check runs in the same ssh connection as the staging, so a fresh stage
  needs one connection fewer.
- A worker whose embedded portool is its own executable runs the per-job port `sync`
  in-process instead of starting belt again for each job (belt keeps the workspace and its block,
  so it does not release one per job).

- belt and its embedded fast-worktree, portool and task-traffic-controller use toml 1 (and fast-worktree
  toml_edit 0.25), the version local-ci already used: one generation of the toml crates is built instead
  of two.

- `belt wait`, `belt exec` and `belt ci` no longer validate the whole binding (for a managed service, the receipts with a SHA-256 of the binary) and open the coordinator database again at every poll, five times a second. A wait keeps its read-only handle and opens it again, which validates again, after a transient read error, as soon as a file the validation reads changed (the input, the configuration, the managed journal and the files it holds receipts of, the cluster key, the binary, the mode of a state directory, or which file `coordinator.db` is), and at least every 2 seconds. The stop wait after a cancel does the same.
- `belt top` keeps the validated input, the read-only database, the configuration and its runtime from refresh to refresh while none of the same files changed (stamped before the validation), and reads them all again at least every 30 seconds and after any error.
- `belt cancel` connects to a managed resident once instead of twice. One health check of a managed resident validates its journal twice instead of three times, reads each `launchctl print` once instead of twice, and a managed daemon's start hashes its receipts once instead of twice (again after a settled key switch). `belt workers upgrade` without `--binary` hashes this binary once.
- A submit that freezes no toolchain no longer probes this host's tools, and a profile report probes its tools four at a time instead of one after the other.
- `belt logs --follow` delivers output that is already committed without a 200 ms pause after each 64 KiB chunk (about 320 KiB/s a stream before), keeps the log files open for the invocation, and its private cursor database no longer waits for the disk at every chunk.

- The parent's live log collection no longer fsyncs or writes the database when a stream has nothing
  new. Before, every poll of a running `belt exec` appended an empty chunk (an `F_FULLFSYNC` of the log
  and its directory) and took two write transactions, 30 to 40 full syncs a second for one quiet command.
  A poll whose answer matches the committed progress now only reads the database; one that brings bytes
  or a new end, truncation or drop count is committed as before.
- A log collection step reads up to four `read_log` chunks (up to 256 KiB each, before 64 KiB) and then
  appends them with one fsync and one commit. The committed length still never passes what was synced,
  and a crash before the commit is repaired from the committed offset as before.
- The worker's supervisor syncs a running command's log spool at most every second (five looks, never
  less than one), instead of every 200 ms look; the cancel, lease and timeout checks keep their pace, a
  1 MiB tail is still synced at once and the end of each node always syncs. A stream with nothing new
  since its last sync is not synced again, and the positions of both streams are stored in one commit,
  only for a stream that moved. A short tail of a running command's output (below 1 MiB) can therefore take up to about a
  second, before 200 ms, to show in `belt logs --follow`.
- The supervisor records a started command (its identity, `active` and the `running` receipt) in one
  commit instead of three, and the end of an attempt (both final log positions, the references of the
  logs and each artifact, and the result) in one commit instead of `4 + artifacts`. A step that fails
  still leaves the steps before it committed, as the separate commits did. Appending an empty list of
  events no longer opens a write transaction.

- Sources are delivered to several workers at once. The resident held one lock (and an exclusive
  `transfer.lock`) for the whole of every delivery, so a slow worker, up to the 30-second cap, held up
  every other. Deliveries now hold both shared; a `retry` still holds them alone, behind the
  deliveries in front of it. Making, reusing and removing a bundle still goes one at a time (in the
  resident, and across processes by the `flock` of `sources/bundles/`).
- A bundle is kept for the next transfer that needs the same one (another worker that holds the same
  commits, or the rest of an attempt cut at 30 seconds) instead of being removed after each attempt:
  for 10 minutes since it was written, and 16 files in the store at most. Two transfers that need it
  at once make it once. A bundle the worker refuses (`INVALID_INPUT`, `bundle_base_missing`) is
  removed.
- A delivery attempt no longer asks the worker again whether it has the source when the delivery loop
  has just been told it does not, and asks which files it holds in questions of 4096 (the limit of
  every worker version) instead of 256 when the worker agreed on `blob_batch` (and looks the files up
  in one go): each question also makes the worker look at its clone.
- The parent reads the next batch of small files while the batch before is sent.
- A worker unpacks a received bundle once. It still tries it in a scratch repository first, so a
  refused bundle never touches the clone; what the bundle brought there is then moved into the clone
  and the refs are taken from it, all or none, instead of unpacking the bundle into the clone again.
- A worker moves the received files into its store instead of copying them: they were synced when
  they arrived and are on the store's file system, so each is read once to check its hash and size and
  then renamed into place, without a second copy and sync.
- Fewer source-store lookups: a worker looks up which received files its store holds a slice at a time
  (one lock and one connection to the index each) instead of one file at a time, a publication asks
  the index about every file of a manifest on one connection, a `blob_put_batch` lists the source's
  staged files once instead of once per file, and the check of a retried run's source looks up each
  manifest's files at once.

- The Forecast request no longer waits for a CPU sampling interval when the last CPU figure is only
  stale, and no longer reads and decodes the whole CI step history (`history.jsonl`) on every request:
  an unchanged file costs nothing and a grown one is read from where the last request stopped.
- When local-ci gives a step a weight, that weight now reaches task-traffic-controller as the step's
  weight. belt does not set a job CPU share yet, so admission is unchanged.
- The Forecast request keeps the frozen plans it has verified (up to 16, the least recently used goes
  first) between requests, so it no longer reads and hashes every task's plan from disk and rebuilds its
  planner each time.
- The Forecast request now also fills a step's weight and peak memory from the CI step history by the
  rule task-traffic-controller admits the step with (configured pattern weights, minimum and initial
  weights, and the budget ceiling included), wherever the request or the accepted attempt leaves
  them unknown (a figure the request carries is kept; failed runs are ignored). Before, those steps were
  simulated with the default weight and no memory.
- The parent now lets the shards of a test discovery and the members of a dynamic matrix into the queue
  in the same pass that made them (it reads the run again, up to 4 times per pass), instead of a
  heartbeat later.
- The parent lets CI runs go on soon (at most every 250 ms, the same gap as the ticks woken for
  placement: running attempts write to those tables often, and each pass reads every open run) after a
  commit that changed a run, a task or an attempt, instead of only on its heartbeat; closing complete
  runs and removing old frozen plans stay on the heartbeat.
- A task let into the queue (a submission, or a CI task whose needs ended) is now placed by a tick soon
  after (ticks woken this way are at least 250 ms apart) instead of at the next heartbeat. The heartbeat,
  and with it leases and the other periodic work, is unchanged.

- `--snapshot commit` captures of one repository share one private Git repository in the source store
  (`sources/git/<key>.git`). Before, every capture made a new one, with a copy of the whole history,
  because its key named the scratch checkout; a store could hold one per capture of the same
  repository, and the export of a source then asked Git of each of them in turn. Repositories that
  earlier versions made are left as they are.
- `--snapshot commit` no longer copies the original's `.git/lfs` into the scratch checkout: the capture
  reads the LFS payloads from the original's LFS store, which is only read.

- The parent database gains the column `attempt.collection_closed`, kept by triggers on `collection`,
  and two partial indexes: the terminal attempts whose collection is still open, and the attempts of a
  worker whose live log may still be followed. The result collection pass and the live log walk seek
  them instead of reading every attempt kept for seven days, ten times a second. Whether a member has
  placed work that is not terminal is read from the live attempts. The worker database gains an index
  on `worker_attempt(attempt_id)`, so finding the member of an attempt no longer reads every row. Both
  are new schema versions: a previous binary refuses the migrated files, and a rollback restores both
  databases from the backup taken before the upgrade, as for every schema change.
- A read-only handle reads which tables and columns an older file has once, when it opens, instead of
  before each query (`belt tasks` asked SQLite's schema up to three times per task). Metadata queries
  sent to the resident (`belt runs`, `belt tasks`, `belt top`) are answered on up to four read-only
  handles kept between queries, instead of a new connection, thread and schema read for each.
- The resident's read-write connections keep temporary tables in memory and cache up to 16 MiB of
  pages. `synchronous`, `fullfsync` and `checkpoint_fullfsync` are unchanged.
- The input and secret delivery loops of each worker wake only on commits that change a run, a task,
  an attempt or another table they read, instead of on every commit (each live log chunk woke every
  loop of every worker). They still look once a second without a wake.
- A result collection pass that finds nothing to collect and no live log to follow doubles the wait
  before the next pass, from 100 ms up to one second; a change of a run, a task or an attempt starts
  the next pass at once.
- The source store lock and its checks before an input is delivered, and the probe's read of the
  connections file, no longer block the resident's async threads.
- A worker's tick sweeps ended attempts and collects garbage on its first tick, on the tick after an
  attempt ended (or after an attempt it gave up on ended, a cleanup could not start, or a release
  queued files for deletion), and otherwise once a minute, instead of every tick. The time-driven deletions (the
  acknowledgement wait, rows acknowledged before the start, events of no attempt) are one write
  transaction instead of three, and none when a read finds nothing due.

- `belt traffic` and `belt exec --in-place --local` start the embedded task-traffic-controller's own
  stderr lines with `belt:` (`belt: waiting ...`, `belt: cleanup: ...`) instead of
  `task-traffic-controller:`. Run through a link named `task-traffic-controller`, the
  tool keeps its own name.
- The supervisor's admission rounds no longer work out a wait estimate and the holders on every attempt
  (`managed::try_admit_lean`); it never used them.

- The parent's Vault retention page no longer reads and validates the manifest of every secret-free run
  again on each sweep while it holds the source and Vault locks. The resident remembers, per source, the
  stamp (device, inode, size, modification and change times) of a manifest it validated as secret-free and
  skips the read while the file keeps that stamp; it still looks for an unexpected Vault bundle of the run.
  At most 4096 sources are remembered per sweep. A remembered manifest no longer counts against the page's
  64 MiB validation budget.
- Source manifests and the small state files belt parses as JSON are read through a buffer. Before, each
  byte was one `read(2)`: a manifest of a few MiB took that many system calls, 32 manifests per Vault page.
- Abandoning a capture and pruning a run fsync each parent directory once per batch of at most 32 deleted
  files (members in object order share directories), instead of once per file. Every claim is still
  completed only after its directory was synced.
- Release builds use thin LTO, one codegen unit and strip symbols: the `belt` executable on macOS (arm64)
  went from 40.5 MiB to 28.8 MiB. `panic` stays `unwind`.
- The build script reads `Cargo.lock` with the standard library only; the `toml` build dependency is gone.

- The worker's pinned runs restore and save the `target/` of Rust jobs in the build cache next to its
  `actions/cache`, scoped by repository, OS and architecture, and off when the source names no
  repository or `LOCAL_CI_NO_BUILD_CACHE` is set.

- A preparation's `node_modules`, `.dart_tool` and bundler caches are keyed by the tools their preset
  runs with (node, npm, pnpm and yarn for npm, dart and flutter for dart, ruby for bundler) and not by
  the whole activation: a change of Rust or of another preset's tool, or another preset's
  `--skip-preset`, no longer discards them. A `FAST_WORKTREE_KEY_IDENTITY_<PRESET>` in the worker's own
  environment is not passed on. An execution binding recorded by an earlier worker, which has no list of
  tools, is still accepted by the one that reads it. The skip set stays in the identity of `[[clone]]` projects that have no preset.

- Detaching a workspace from its clone starts fewer `git` processes (the three settings that block it are
  read in one, and the object format, `HEAD` and its branch in another, and the two final checks in one),
  and the loops that wait for a `git` to end poll from 100 microseconds up to the old 5 milliseconds
  instead of always sleeping 5 milliseconds.

- A managed toolchain is verified fewer times per attempt: the activation checked before a launch
  stands on the receipt its `detect` verified just before it, the activation of the preparation reads
  the installed tree again but not the version manager and other files outside it that the poll hashed
  a moment ago (unchanged device, inode, size, modification and change time and mode, within 10 s; a
  file changed within 2 s of the start of its hash is not remembered), and
  one verification no longer hashes a probe program in the tree twice.

- The profile tools are measured four at a time when the startup bounds apply (at the start, and when
  admission measures a profile that is 30 s old or drifted), and callers that find it stale together
  share one measurement.

- A new attempt whose acceptance measures the profile again does so before the worker's acceptance
  lock: resends and other submits no longer wait for the probes.

- On macOS a setup template's output is copied into a workspace with one `clonefile(2)` of the tree
  (copy-on-write, so the workspace's copy shares no writes with the template) instead of a copy of each
  file, and is still checked against the receipt's tree digest before it is applied; a clone that fails
  falls back to the copy. Sealing a new template no longer gives its top directory a plain `fsync` on
  top of the full flush that covers it.

## [0.5.7] - 2026-12-09

### Fixed

- A worker that refuses a source bundle with `bundle_base_missing` and names
  the same commits again, or still refuses it on the last rebuild, now gets a
  bundle with the whole history of the execution commit. Before, the parent
  built the same thin bundle three times and failed the transfer with
  `source bundle rebuild limit reached`. The limit of the first bundle and two
  rebuilds is unchanged.

- A source that keeps failing to reach a worker no longer makes `belt ci`
  wait with nothing said while the resident retries it every second. Each
  failure is now written to `resident.log` with the worker, run, source, how
  many failures in a row, and why (`source bundle rebuild limit reached`, a
  transport or storage error). The run is tried again after 0.1 s, doubling
  up to 30 s, so a broken delivery no longer spins the resident; the first
  delivery that arrives resets the wait.
- Once a run's input has failed to reach a worker at least three times in a
  row over at least 10 seconds, and again each time the count doubles, the
  run records the event `source_delivery_failed` (`worker`, `source`,
  `failures`, `reason`), and `belt ci` prints a line on stderr naming the
  worker and the reason. A short failure, such as a few seconds of a busy
  source store, is only logged.

- A failed workspace preparation now shows both what `fast-worktree add`
  printed on stdout and what it printed on stderr. Before, any line on stderr
  (a hook's `hint: run 'portool init' ...`) replaced the whole report, so the
  `FAILED <project>:` lines on stdout that said why the add failed were lost.
- The embedded fast-worktree waits about 15 seconds, instead of under one,
  for a repository `.git/config` that another git has locked while a project's
  install script writes it, and says how old the lock file is when it gives up.

- A worker no longer refuses a source bundle as `bundle_base_missing` when the
  commit the bundle is built on is below a snapshot ref only. A snapshot
  commit has a fixed date in 2001, and the check (`git rev-list <commit> --not
  --all`) stopped walking a few commits below newer refs, before it reached
  the snapshot. The coordinator then rebuilt the same bundle over and over, and
  the run waited with no placement. The check now asks
  `git for-each-ref --contains`, which does not depend on commit dates. A Git
  that cannot be asked is now an internal error that keeps the bundle staged,
  instead of a "does not hold" answer.

## [0.5.6] - 2026-12-09

### Fixed

- `belt ci` and `belt ci plan` without `--all` now plan workflows with `paths:` or `paths-ignore:` filters instead of failing with `pinned changed files are required by a workflow filter`. The changed files are those of the captured source against its merge base with `origin/<base>` (`--base`, else the branch `origin/HEAD` names), as `git diff --name-only origin/<base>...HEAD` answers in a job's workspace: a worktree capture includes its uncommitted and untracked changes, `--ref` the commit alone. When they cannot be told (no `origin/<base>`, no common history such as in a shallow clone, a directory source), a filtered workflow still refuses the plan rather than guess; `--all` plans every workflow as before.

## [0.5.5] - 2026-12-08

### Added

- A pass that holds the source store lock exclusively for 1 second or more now writes one line when it releases it, naming the pass, how long it held the lock, and its pid (`source store lock held exclusively for 6.3s by a source retention page (pid 123)`; in the resident, to `resident.log`), so the next wait for the lock can be traced to what held it.

### Fixed

- `belt ci` and `belt submit` no longer fail with "captured inputs are temporarily busy" right after capturing the source when a retention pass of the resident holds the source store lock for a few seconds. The capture in the command, and the resident's acceptance of that capture, now wait up to 30 seconds for the lock instead of 2. Control requests that must answer within 5 seconds (`cancel`, `retry`) still wait 2 seconds.

- Two jobs of one run that publish the same fixed host port from `services:` (a database on `127.0.0.1:3307`) no longer fail with "port is already allocated" when they land on one worker. Their port locks now live in the worker's `ci-locks` directory, shared by every attempt, instead of in each attempt's own directory where they never met.
- The repository lock (taken by an exclusive job that binds something fixed, or that has `services:` and no portool) now holds across the attempts of a worker too: it is `ci-locks/repository-<hash>.lock`, one per repository (by the capture's repository id; a source without one keeps the lock in the attempt), and an attempt that waits for it can be cancelled. The `--containers` slot stays in the attempt's own directory, so the exclusive jobs of different attempts are not run one at a time.
- A task spec without `shared_locks` (written by an earlier worker) still reads, with its locks in the attempt's directory as before.

- When one worker already holds a run's source and the source is still being sent to another worker, a task of that run now waits for that delivery instead of going straight to the first worker. The wait lasts at most 30 s from the first attempt to send the source to that worker, the same limit as the wait for a worker whose transfer time is measured. Before, every task of the run was placed at once on the worker that had the source, and the other worker stayed idle even when the delivery was only seconds from finishing. Workers that are not being sent the source at that moment (including between retries of a failed delivery), that refused the input, or whose wait for the task has already run out are not waited for. While the task waits, its placement record lists the other worker as `source_pending`, and `belt estimate --task` notes that a placement may wait for the delivery. `belt ci` no longer prints a task as blocked while a worker has been chosen for it and it only waits for the source to arrive (this wait, or the existing wait for a worker whose transfer is measured), even if other workers lack what the task needs.

## [0.5.4] - 2026-12-07

### Changed

- A connected worker that does not hold the source of a run yet is now left out of a placement as `source_pending` ("source not delivered yet"), not as `unreached`, so `belt ci`, `belt top` and the recorded decision no longer read as if it were down. `unreached` stays for a worker that did not answer.
- The `attempt_placed` event now carries a `decision` summary: why the winner won, whether it held the source, each compared worker with its priority and compared value, and each worker left out with its reason (at most 16 of each).
- A task pinned to the submitting member's local worker (`in_place`, `exec --local`) does not name the other workers as `source_pending`, and the estimate of a queued task now lists the workers a placement would leave out as `source_pending`, so the two agree.
- `decision.more` of the `attempt_placed` event is now `more_compared` and `more_excluded`.
- An exclusion reason this version does not know (written by a newer one) now reads as `unknown` instead of failing the parse of a task list.

- A worker now moves a received source's files into its store in groups of up to 256 files or 64 MiB (a larger file goes alone): one database transaction binds the group to the transfer, the files are synced together before any is renamed into place, and one more transaction counts them. Before, every file cost two database commits and its own full sync. On a synthetic directory of 3,000 small files, the final batch that publishes the source went from 21 s to 2.9 s.
- The `ci_input_delivered` event now has `source_phases_ms`: how long the delivery attempt spent reading manifests, sending them, asking which files the worker holds, sending the files, and sending the bundle.
- A worker's store sweep now also removes the temporary object files (`.obj.tmp-<pid>-<n>`) that a process killed in the middle of a group left in `sources/tmp/`.

### Fixed

- `belt retry` no longer ends with `parent request timeout` while a source delivery holds the transfer, even though the retry was accepted later. The resident now runs the retry as one waiting task that keeps its place behind the delivery (it no longer leaves the queue every few seconds, so a run of deliveries cannot starve it), and answers `SOURCE_BUSY` after 3 seconds while it waits. `belt retry` sends the same request again (same id, same expected revision, so it is never accepted twice) when it gets `SOURCE_BUSY` or no answer at all, for up to 5 minutes, and says on stderr after 30 seconds that it is waiting. At the limit it now ends as `COMMUNICATION_UNKNOWN` (77), saying the retry may still be accepted and to check with `belt show <id>` (it no longer ends as `SOURCE_BUSY`, which reads as "nothing was accepted"). A waiting retry that no request has asked for in 30 seconds (the CLI was interrupted) is dropped without accepting anything, a stopped resident is started again instead of being retried for 5 minutes, a busy source lock no longer costs the retry its place in line, and a panic in the waiting task stops the resident as a request panic does.

## [0.5.3] - 2026-12-07

### Fixed

- A CI task whose job ended in an error of its own (a service that did not start, an environment that could not be built) now says why. `belt logs` shows `belt: the job failed before any step ran: <reason>` on stderr (or `belt: the job failed: <reason>` when steps ran and their logs do not hold it), and `belt show` gives the reason as the failure reason of the attempt. Before, the reason was only in the `belt-ci-task-result.json` output.

- Jobs whose `services:` publish the same fixed host port (a port the steps do not reference as `job.services.<id>.ports[...]`) no longer fail at `docker run` when they run at once on one machine: each takes a lock on the host port, keeps it until its service containers are removed, and the later job waits (printing `waiting for host port N held by another job`). Ports are not renumbered.

- The bundled task-traffic-controller (0.15.2) no longer fails a step with `ledger: timed out after 10s waiting for .../ledger.lock` when many steps start at once on a loaded machine, and its automatic cleanup sweep now finishes on a state directory with thousands of files. local-ci 0.26.2 also shows the safe first lines of a failed `docker` control command (lines that may hold credentials, and the lines after them, are withheld).

## [0.5.2] - 2026-12-07

### Fixed

- `actions/cache` and `setup-*` `cache:` restores no longer fail with `cp: ... clonefile failed: File exists` when jobs restore into the same directory (such as `~/.npm`) at once: restores into one directory now take turns, and what is there is overwritten as GitHub's restore does.
- A failed restore's note keeps the first three lines of `cp`'s message and a count of the rest, not all of it (it was close to 1 MB).

- `belt ci` no longer fails a run whose jobs all succeeded because a step note was too long to read. A failed cache restore puts the whole stderr of `cp` in a note (900 KB in one run); the receiver refused notes over 64 KiB, so every matrix job was joined as a failure and the run exited 1 while each job line said `success`. A worker now cuts a note to the limit before sending it, and a job joined as a failure names the reason on its lines.

- A task that needs a Python (or other mise-installed) toolchain no longer breaks the user's own mise shims. The install-time `MISE_*` variables (private data directory, no config, no auto-install) were carried into the activation, so `fast-worktree add` and every step ran `node` through a mise that looked in the empty private directory and failed with "node is not a valid shim".
- The same holds for a nodenv or fvm install: its `NODENV_*` / `FVM_*` install-time variables no longer reach the activation either.

- Attempts of one repository running side by side no longer fail now and then with `git worktree list --porcelain: fatal: failed to read .git/worktrees/<attempt>/commondir`. Git does not lock its worktree directories against each other, and the check for an attempt's leftover registration listed every worktree of the clone while another attempt's `git worktree add` or removal was half done. The check now reads the `gitdir` file of the entries under `.git/worktrees` itself, without running Git, and skips the ones that are not complete yet. It also finds a worktree taken from the pool (whose entry keeps its first name) and one with a relative `gitdir`.

## [0.5.1] - 2026-12-06

### Changed

- Masking secrets in command output is faster. Each secret is now searched with a prebuilt `memchr` searcher instead of comparing at every byte, which matters for large output chunks with many secrets. What is masked is unchanged: overlapping and adjacent occurrences still become one mask.

- A running command's output reader no longer wakes 200 times a second while the command is silent. Once the command has the output FIFO open, the reader waits with `select(2)` and wakes when output arrives (no longer up to 5 ms late) or at most every 50 ms to notice that the command is over. The log's content, order, masking, limits and end conditions are unchanged.

### Fixed

- A task whose workspace could not be prepared (`fast-worktree add`) now says what failed. The failure reason and the journal keep the lines that report an error (`npm error ...`, `error:`, `FAILED`), the last ones when they do not all fit, instead of the first 2000 characters of the output, which were the warnings before the error. The whole output (the last 16 KiB the workspace layer keeps, with a `[earlier output dropped]` mark when it was cut) is stored as the attempt's stderr log, so `belt logs <task>` shows it; it counts against the task's log limit and is removed with the attempt's logs. The log is written while the attempt is settled, so an agent that stops half way settles the attempt on restart and does not prepare it again, and ends it as failed. A log that cannot be kept three settles in a row is given up (`spool_failed`) so that the attempt can end; a log whose spool is closed already is kept. The note of a failed cleanup is shortened the same way. No wire change.

- A setup step under an `if:` that depends only on the task's own matrix (`matrix.project == 'root'`, with `==`, `!=`, `&&`, `||`, `!` and literals) is now decided when the task is planned: a step that runs requires its toolchain version like any other step, with no warning, and a step that does not run requires nothing. Before, every such step was an alternative whose version was dropped, so a task could land on a worker with an older interpreter than its step installs. A condition that reads anything else (`runner`, `needs`, `steps`, `github`, a function) is unchanged. When the matrix is only known when the run discovers it (`fromJSON(needs.discover.outputs.matrix)`), every leg shares one frozen bundle, so such a step is required by all legs unless another step of the same job sets up the same tool (then the steps stay alternatives as before); a leg that does not run it only gets the toolchain as well. A step that is true for a leg stays an alternative (as before) when another step of its job sets up the same tool and is not known to be false, so a workflow that has `setup-node` 20 always and `setup-node` 14 `if: matrix.legacy` is not newly rejected. A condition no matrix value changes and that is false (`if: false`, `matrix.x == 'a' && false`) requires nothing for any matrix, and one without any `matrix.<key>` is not read as decided by the matrix. Migration risk: because the legs of a dynamic matrix share one bundle, a toolchain a leg does not run is still required of all of them, and one the worker cannot provide (an old Python, say) now blocks the whole task at submission; split the conditional step into its own job, or put it beside another setup of the same tool so that they stay alternatives.

- A Python (or any tool) installed from an archive with group-writable files no longer fails preparation with `unsafe_installation_owner_or_mode`. An install is now sealed (write bits cleared) before its tree identity is taken, so the check that refuses group and other write passes. An install that failed this way has no receipt and is cleared and installed again by the next request. A Flutter SDK install (fvm) also has group and other write cleared, without entering Flutter's own cache.

## [0.5.0] - 2026-12-06

### Changed

- An idle resident no longer polls its database: the input and secret delivery loops of each connected worker wake on a committed change or a change of the connection (and, as a fallback, once a second; a source that failed is retried after 100 ms, doubling up to that second) instead of every 100 ms. With two idle workers the database thread ran 80 jobs a second, now 10. The input check of up to 64 ready inputs is one round trip instead of one each, and the task spec is no longer parsed and written back to build its cost key.
- A placement tick asks the workers about a frozen toolchain together, inside the round's deadline, instead of one after the other (three workers taking 300 ms each: 914 ms, now 365 ms), and reads each worker's load once a round instead of once a task, again only after a placement on it.

### Fixed

- Complete runs are now closed even when many older runs stay open on purpose (failed or cancelled runs are kept for a retry): each heartbeat examines the next window of runs and wraps at the end, instead of always the oldest 64.
- The coordinator and worker databases now use `fullfsync` and `checkpoint_fullfsync`, so a commit survives power loss on macOS like the files written beside it.
- Several failures no longer drop their cause (error codes unchanged): `group join` and `group rotate-key` say when ssh could not reach the peer or `belt` was not found there (and that nothing changed), keep the helper's parse error and the last 4 KiB of its stderr, and read the last non-empty stdout line; `belt ci` and `group join` pass the configuration error through instead of "initialize first"; a failed toolchain install prints the end of the installer's stderr; a supervisor that cannot start leaves its reason in `supervisor-failure.txt` beside its spec, which goes into `agent_supervisor_exit` and the give-up reason (a malformed spec is now "spec unreadable", not "conflicting output names"); `belt init` keeps launchctl's refusal and the resident's own start error.
- A run with a matrix job no longer stays unfinished until cancelled: once the matrix joined, its placeholder task counts as computed and collected in the run facts (`belt ls`/`show`), as the completion check already did, and a joined placeholder that failed counts as a non-success. Runs stuck this way finish by the same rule, without a cancel.
- Runs are now closed (`closed_at_ms`): the resident closes a run once every task ended and was collected with nothing failed, cancelled or uncertain, and the run was quiet for 60 s. A failed or cancelled run stays open so it can be retried.
- `belt ci` and `belt exec` treat SIGHUP (terminal closed, ssh dropped) like SIGTERM: they cancel the run instead of leaving it going.
- `belt wait` and `belt ci` no longer retry a failing read forever and silently: after 30 s of `COMMUNICATION_UNKNOWN`/`OVERLOADED` they say so once on stderr, and after 5 minutes they fail with the last error.
- A toolchain root that a task modified is no longer installed into while another remover (another consumer's discard, or a pass) keeps it from being claimed: the consumer looks again at its next poll, instead of starting an installer that failed with `installation_tree_drift` and failed the preparation.

### Changed

- CI: no test runs twice on one OS. `member crates` and `local-ci browser tests` run only what the `test` job (nextest, whole workspace) does not: the doctests of the member crates and the tests that need the `browser-tests` feature. `rustfmt --check` and the mutation selection policy test run on ubuntu only.
- CI: the `test` matrix runs four partitions per OS instead of two, and the `fmt and clippy` job is split into three parallel jobs per OS (`fmt and clippy`, `member crates clippy and test`, `local-ci browser tests`). Every command, test and OS leg is unchanged; only the wall-clock time of the longest macOS job drops.
- Workflow artifact uploads, result collection and downloads are much faster for many or large files, with the same durability. The parent flushed a file after every 128 KiB chunk of an artifact, then read each file back (hashing it again) to publish it, and every pass of an upload hashed and flushed all the files published before it again (200 files of 512 KiB: 3057 flushes, 22.7 s in the store alone). Now a file is flushed once, right before it is named, and nothing is acknowledged or recorded for it earlier; the digest of a file that this process received in order is computed while it arrives (a file begun by another process is read and hashed as before); an upload's passes skip files that an earlier pass of the process published; and the pass that takes the last chunk publishes the receipt instead of leaving it to one more pass. Log chunks are still flushed one by one, as the database records each as committed. The resident now asks for the next pass after 2 ms (backing off to 100 ms while nothing moves) instead of a fixed 200 ms, a step polls its reply file from 1 ms (up to 40 ms) instead of every 40 ms.

- A source is sent to a worker much faster over a link with some latency. A coordinator sent it in 64 KiB chunks, one per round trip (about 3 MB/s for a 140 MB git bundle on a LAN that carries 16 MB/s). When both sides offer the new hello feature `blob_window_v1`, it now sends chunks of 256 KiB with up to 4 in flight, at contiguous offsets, and the worker handles the `blob_put`s of a connection in the order it took them. Chunks in flight are bounded (about 1.4 MiB on the wire, inside the worker's inbound limits of 16 bulk requests and 8 MiB); a chunk the worker could not take at its offset makes the sender wait for the chunks in flight and start again from the furthest offset reported, so the digest check, resume of a partial upload and the stall limits are as before. With a peer that does not offer the feature (an older coordinator or worker) nothing changes: 64 KiB, one at a time.

- Many small source files are sent to a worker much faster. A coordinator sent each file in its own request (about 25 ms each over a LAN: a round trip, a full disk sync on the worker, and a new index connection and lock on both ends), so a source of thousands of files took a minute or more. With the new hello feature `blob_batch_v1`, files of up to 128 KiB go up to 32 (and 512 KiB) to a request; the worker checks each digest, makes the batch durable with one full sync, and answers per file, so one bad file is refused alone. Both ends also look up the store once per batch instead of once per file, and the worker's `blob_verify` does the same for its 256 files. A peer without the feature gets the old one-file-per-request behaviour.

- Changelog entries are written as fragments: a PR adds `changelog.d/<slug>.md` (next to `CHANGELOG.md`, in the root and in each crate) instead of editing `## [Unreleased]`, so PRs no longer conflict there. `scripts/changelog-fragments.py fold` merges the fragments into the changelog at release time and `--check` (run by the `fmt and clippy` job on ubuntu) validates them. See `changelog.d/README.md`.

- CI: the test binaries are built once per OS (`build test binaries`, `cargo nextest archive`) and the four `test` partitions run from that archive instead of each building the same workspace (a partition spent about 5 of its 8 to 15 minutes building even with a warm cache). The archive is extracted at the checkout path it was built at, which tests that embed `CARGO_BIN_EXE_*` need; `scripts/with-embedded-tools.sh --nextest-workspace` runs it with `BELT_NEXTEST_ARCHIVE` set. `fmt and clippy` and `member crates clippy and test` are one job per OS sharing one target directory, `MSRV (1.89)` uses the Rust cache, the merging mutation gate restores `cargo-schemata` from a cache keyed on its version (the build took 43 to 48 s on the critical path), and jobs that never run `rustfmt` or `clippy` no longer install them. Every command, test and OS leg is unchanged. `scripts/with-embedded-tools.sh` uses the archive only when it exists and was built at the checkout it runs in (read from the archive), otherwise it builds as before and prints which mode ran.

- Sending a source to a worker no longer reads each large file twice. A coordinator hashed every file over 128 KiB end to end and then rewound and read it again to send; it now opens the file (size and link checks unchanged) and sends it, since the worker already compares the SHA-256 of the whole staged file with the digest before it keeps anything and refuses and drops a corrupt one. A corrupt local file is therefore refused by the worker (as before) rather than before the first byte is sent. For a 200 MiB file the send takes about 375 ms instead of 480 ms in the in-process test. Git bundles are still hashed first: their digest is not known beforehand and names every chunk. Batches of small files also move their bytes into the request instead of copying them.

- Preparing a Git workspace no longer unpacks the whole captured source into a scratch directory and compares it with the checkout. Each manifest entry is checked where it is in the worktree (kind, mode, size and a streamed SHA-256) and only a missing or different one is written from the store (a dirty, untracked or LFS file the checkout cannot produce); the old file is removed first, never written through. On a repository of 4000 files the source step went from 2.1-2.8 s to 0.26 s (debug build) and the whole create from 3.3-4.3 s to about 1.0 s, with the same result: every manifest entry has the captured bytes. A checkout that already holds them needs nothing from the source store.

### Fixed

- `workers add`, `workers diff` and `doctor` now say what ssh said. The last line of the remote stderr (bounded, without control characters) is in the message when a worker cannot be reached, gives no answer, cannot be probed, staged or asked for its version, so a changed host key, a refused key and a timeout read differently. A failed spawn of ssh or of the service manager keeps the operating system's error.
- The version check of a staged binary no longer fails because the remote login shell printed something first: the version is what the last lines say, line for line, so a wrong version still fails.
- `doctor`: a docker client with no engine now says whether `docker info` hung (engine hung or starting) or the engine is not running, with the last line docker printed and what to do; the probe's result is a new optional fact `engine_problem`. A command that exits while a helper it started holds its output no longer makes `doctor` (or the worker's docker probe) wait for that helper, and a command that runs past its deadline is stopped together with the helpers it started.
- `doctor`: the report of a worker with an unknown extra field is read instead of reported as damaged (the schema number still gates real breaks), and the cause of an unreadable answer is kept in the message. The parent's own free disk is checked with the rule workers are held to, which is now derived from the free space a source delivery keeps. An upgrade of the parent that was begun and never committed, or whose rollback has not finished, is reported. Failing checks of the group, the service, the traffic scope and a remote docker engine now name the next command.
- The macOS service observer no longer refuses a `launchctl print` that carries a field it does not use. It rejected any field outside a whitelist (`unknown field`), so a field a new macOS prints (`bundle id` and `dynamic endpoints` already appear for Apple's own agents) broke `belt cancel`, `wait`, `retry` and `belt doctor`. It now skips unknown scalar fields and unknown nested blocks, still requires the brace and indentation structure to parse, and still requires and checks what belt relies on (path, program, domain, user, working directory, arguments, environment, pid, state); a duplicate or contradictory value for those still fails. A service is also recognised as absent by launchctl's "could not find service" exit status (113) and the service's name in its message, not by the exact English text (launchctl now runs with `LC_ALL=C`), and a failed query keeps launchctl's exit status, a bounded copy of its stderr, or the runner's own error after the unchanged first line, where it was discarded before.
- Tests no longer leave anything behind on the machine that runs them (tests only; the product is unchanged). The shell fixtures that looped until a signal or a fixture directory disappeared (`direct_exec`, the fake git and the busy probes of the unit tests, `portool exec`) now also end when the test process is gone, so a failed or killed test cannot leave a process running with no parent. The test directories under `CARGO_TARGET_TMPDIR` that host toolchain installs (read-only once finished) get their write access back before they are removed, and the per-process tool-bin directory moved under the process's own removed root. A test process root under `/tmp/belt-t-*` now also holds a lock for as long as its process lives, so the next test process removes the root of a killed one even where no owner marker can be written (a sandbox that hides the machine identity, which left such roots forever).
- `belt doctor` made no check of the parent's own service, so it said `ok` while `belt cancel`, `wait` and `retry` refused it. It now runs the check they depend on (`managed_service`) and, when it fails, reports a FAIL with the whole cause chain and the remedy.
- `belt cancel`, `belt wait` and `belt retry` no longer fail with `managed runtime binding unconfirmed; no detached fallback` against a healthy resident that was once stopped by a signal (restarted with `launchctl kickstart -k`, say). `launchctl print` then lists `last terminating signal = Terminated: 15`, which the strict service observer did not know, so it refused the job as unconfirmed while `belt exec` (which does not check the service) kept working. The field is now accepted. The error also keeps its underlying cause after the unchanged first line (`...no detached fallback: managed service is not confirmed running; ...: launchctl not applied: unknown field`), where it was discarded before.
- A worker whose capability report is unavailable (after `brew upgrade git` its profile no longer matched the one measured at start, so it refused every submit) is no longer offered tasks one at a time, each refused and retired about 5 seconds later while the run made no progress. The coordinator now leaves out of every placement, requirements or not, a worker that reported in its boot and no longer does, and one that refuses a submit for its environment while it has no report; they come back when their `inspect` carries a report again (or the worker starts again). `belt top`, `belt estimate` and the wait of a task show it as `unreported` with the worker's reason. A worker that has not reported yet (still starting, or with no capability profile) is placed on as before. A refusal for the environment from a worker that does report is still about the task alone.
- `belt doctor` fails a worker (`capability_report`) that the coordinator offers no task because it reports no capabilities, with the worker's reason and the command to restart it (`belt workers refresh-env <name>` for a member, `belt upgrade --refresh-env` for the coordinator's own worker), where it used to report every check as ok.
- A worker whose tool was updated on its machine (`brew upgrade git`, say) no longer refuses every submit until someone restarts it by hand. Its profile had drifted from the baseline it reported in hello, which cannot be taken again in the same process. Once nothing is accepted or running on it and the coordinator in the same process has no open runs or tasks (nothing is ever interrupted), the worker process now ends, so that its service manager starts it again with a fresh baseline and a new hello; it keeps refusing submits until then. The restart is journaled (`agent_profile_drift_restart`, with the reason). The time of the last such restart is kept in the state directory and the next one waits at least 10 minutes (`agent_profile_drift_restart_held` is journaled meanwhile), so a tool that keeps changing cannot restart the worker in a loop. A worker run in the foreground, without a service manager, still has to be started again by hand.
- A source that takes longer than one delivery attempt (cut at 30 seconds and resumed, as with a large source sent to a freshly installed worker) is now recorded as a transfer-time measurement: the sum of the attempts, counted from after the transfer leases as for a single attempt, without the pauses between them. Before, only a transfer that finished within one attempt was measured, so the scheduler never learned the cost of sending a large source to a worker and never placed work on a worker that did not hold it yet. The sum starts over when the worker's connection identity changes, is not recorded when an attempt was an increment on commits the worker already had, and holds at most 16 sources per connection in memory.
- Several `belt exec` (or `belt ci`) started at the same time no longer fail with `database is locked`. The steps of a capture that publish its roots in the source index (`pending`, `complete`, the registration of the roots, `copy_root`, the hand-off) and those of a source import took a connection with the 1 second budget of a maintenance page, so a capture that met another writer for longer than that gave up. They now wait the 5 second foreground budget the rest of foreground work already used; maintenance keeps its 1 second.
- After a macOS reboot belt no longer refuses to manage its own installed service (`managed service identity/digest changed`, so `belt workers add --install`, upgrade, stop and remove failed on every member). The service receipt also pinned the device number of the volume, which the kernel numbers anew at every boot. The device is no longer compared (the path, inode, owner and digest still are), and receipts already on disk are read as before. The same goes for the receipt of a worker's socket, which stopped a restart from removing a dead socket left across a reboot (`foreign worker socket ownership`).
- The capture test `a_request_that_loses_to_the_abandonment_is_refused_and_everything_is_gone` no longer fails now and then with `SOURCE_BUSY` under load. It held the abandonment paused for a fixed 200 milliseconds while the request waited for the source lock, and the request's own wait is bounded (2 seconds), so a loaded machine could outlast it. The test now resumes the abandonment as soon as the request is seen blocked on the lock. The test only; the product answers `SOURCE_BUSY` there by design.
- Test and CI hangs and load-dependent test failures. CI jobs now have a `timeout-minutes` (about twice the slowest recent run, instead of GitHub's 6 hours), nextest ends a test that runs past 5 minutes with its name (`slow-timeout`), and the supervisor tests wait for the `belt supervise` processes they start with a deadline that kills the process and fails the test, where a plain `wait()` could hold a run for hours. Tests only, except the first item. `a_silent_command_that_uses_cpu_is_never_stalled` demanded half a core for 5 seconds because its 2 second test window kept the production CPU threshold of 1 second; the threshold is now the same share of the window as in production (1 second per 10 minutes, `cpu_threshold_ms`), so production behaviour is unchanged. `durable_acceptance_survives_stalled_source_and_shutdown` waits for completion (60 seconds) instead of asserting a 2 second shutdown; the stalled source never finishes, so a shutdown that waited on it still fails. "A second tick returns at once" (worker agent) holds the first pass open with a gate and asserts the second returned meanwhile, and the slow-attestation round budget test runs on paused time, instead of comparing elapsed time with 300 ms and 1 second. The `toolchain-install` refusal test runs `belt` with a throw-away `HOME` and no `XDG_*` variables instead of the developer's own.
- Stopping a group whose leader had already ended could end as `IdentityUnknown` (and leave the stop unrecorded) when the group's last members had just died but were not reaped yet. On macOS probing such a group answers EPERM, which the stop read as "members it may not signal" and gave up on at once. After a signal of the stop's own, that answer is now waited for like members that are still ending (within the same grace and kill windows, no further signal); before any signal it still ends at once. Seen as a rare failure of `stop::a_leader_that_was_never_read_is_not_signalled_while_it_lives`.

- The CPU-time test no longer fails on a loaded machine: it computes until 300 ms of CPU were used instead of for a fixed 400 ms of wall time.

- A worker whose tools changed after it started (profile drift) no longer leaves a lasting exclusion behind. Its two identical `environment_mismatch` refusals of one task wrote a `worker_cannot_run` tombstone that nothing cleared, so after the worker restarted the task was still never placed there, and a task left out of every worker waited forever. The attempt is now retired with the new reason `worker_drifted`, which excludes nobody (the worker is already held until it reports again). A task whose every worker keeps refusing it is now failed with a reason, like a task no worker is capable of, instead of waiting. Existing `worker_cannot_run` tombstones written by earlier versions stay: they are the task's own record and are not cleared by an upgrade; cancel and re-run those tasks.
- The profile-drift restart of the worker that hosts the coordinator no longer waits for tasks that have no attempt (queued, nowhere to place them, possibly because of this very drift). It waits only while an attempt is in flight, so such a worker no longer stays unreported until someone cancels the queued tasks.
- `belt doctor` reports a worker whose tools changed since it started (`profile_drift`, with the restart command), by comparing the fingerprint it recorded at start with a fresh measurement.

- On macOS the resident's stderr no longer goes to /dev/null: the error that ends it, retention-held lines and "remote worker unavailable" are kept in `resident.log` beside the service input (`~/.config/belt`). The process owns the file: when it passes 4 MiB (checked at start and every 10 s) it becomes `resident.log.1`, replacing the one before, so the two hold at most about 8 MiB and nothing older is kept. No plist change: an upgrade that restarts the service starts logging. Linux keeps using journald.

- Errors keep their causes. The resident logs every client-connection failure and answers a request it cannot decode, or will not serve (an unserved schema version), with the reason instead of a closed socket; the worker logs its connection errors. A required CI result that cannot be read says why. `belt retry` names the failure when the retained source cannot be read. An unreadable group-member list keeps the known workers instead of shrinking the set. `belt ci` warns when its job report cannot be read, and fails when the verdict cannot be settled instead of posting no GitHub status. A non-git directory on its own mount is no longer reported as a failed Git preflight, and git's own message is kept. Worktree gits have no standard input and a deadline, and a failed `git worktree list` or branch lookup is an error, not "not registered".

- An attempt whose lease ran out (the coordinator could not renew it in time) no longer ends its task as `interrupted`, which `belt ci` reported as a failure. If the lease ran out before the command started, the attempt is retired and the task is placed again as its next generation, up to 3 times; if it stopped a running command, the task is placed again once. A further loss ends the task as before. `belt ci` and `belt wait` print one line each time, and the retired attempt keeps the lease reason in `belt show`. Needs a worker of this version to say why the lease ran out; an older worker still ends the task as `interrupted`. Only a lease that really ran out counts: a rekey, `send-key` or a retired identity still ends the attempt as `interrupted`. What a retired attempt uploaded with `upload-artifact` is no artifact of the workflow, so its next generation can upload the same name.

- Source and Vault retention no longer stops for good after `belt upgrade` rolls back. The index bound itself to the inode of `coordinator.db`, which a rollback replaces, so every later pass was refused ("owner identity changed"), the cause was dropped, and nothing was deleted again (a live install grew by several GB in 11 days, with runs stuck in pruning and secret bundles left on disk). The binding is now the coordinator ID and the state directory, an index written by an older version is accepted when those match and rewritten, and a different coordinator or state directory is still refused and deletes nothing. The refusal names its cause in the log and `belt doctor` (`run_pruning` fails after an hour).
- One abandoned capture that cannot finish its cleanup (a busy Vault, a file that is not provably belt's) no longer holds back the deletion of every object of every run: its roots stop counting as "membership unknown" as soon as its owner is known to be gone, before its files are removed. `belt doctor` (`unsubmitted_captures`) no longer says "ok" while an abandoned capture is not deleted yet.
- The macOS service observer no longer refuses a `launchctl print` that carries a field it does not use. It rejected any field outside a whitelist (`unknown field`), so a field a new macOS prints (`bundle id` and `dynamic endpoints` already appear for Apple's own agents) broke `belt cancel`, `wait`, `retry` and `belt doctor`. It now skips unknown scalar fields and unknown nested blocks, still requires the brace and indentation structure to parse, and still requires and checks what belt relies on (path, program, domain, user, working directory, arguments, environment, pid, state); a duplicate or contradictory value for those still fails. A service is also recognised as absent by launchctl's "could not find service" exit status (113) and the service's name in its message, not by the exact English text (launchctl now runs with `LC_ALL=C`), and a failed query keeps launchctl's exit status, a bounded copy of its stderr, or the runner's own error after the unchanged first line, where it was discarded before.
- Tests no longer leave anything behind on the machine that runs them (tests only; the product is unchanged). The shell fixtures that looped until a signal or a fixture directory disappeared (`direct_exec`, the fake git and the busy probes of the unit tests, `portool exec`) now also end when the test process is gone, so a failed or killed test cannot leave a process running with no parent. The test directories under `CARGO_TARGET_TMPDIR` that host toolchain installs (read-only once finished) get their write access back before they are removed, and the per-process tool-bin directory moved under the process's own removed root. A test process root under `/tmp/belt-t-*` now also holds a lock for as long as its process lives, so the next test process removes the root of a killed one even where no owner marker can be written (a sandbox that hides the machine identity, which left such roots forever).
- `belt doctor` made no check of the parent's own service, so it said `ok` while `belt cancel`, `wait` and `retry` refused it. It now runs the check they depend on (`managed_service`) and, when it fails, reports a FAIL with the whole cause chain and the remedy.

## [0.4.4] - 2026-12-05

### Fixed

- `belt ci` and `belt exec` stopped with SIGTERM (by a supervisor, `timeout` or `kill`) now cancel their run, as Ctrl-C already did, instead of dying and leaving the run and its tasks going with no one waiting for them. This changes `belt exec` too: on SIGTERM it no longer exits at once but cancels its run and waits up to 30 seconds for the stop to be confirmed before it exits. The first signal says on stderr that it cancels the run. Another signal detaches only once the cancel has been acknowledged; one that comes before (Ctrl-C, then SIGTERM from a parent) no longer detaches before the cancel was sent. `belt ci` says which run it cancelled.
- After its run has ended, `belt ci` (reading the results, posting the GitHub status) and `belt exec` end at once on SIGINT or SIGTERM, instead of ignoring them until SIGKILL while `gh` hangs.
- `belt cancel` says how many tasks of the run (or the task) had not ended when it asked: `cancel requested (1 active task at the time)`, or `no active tasks in this run at the time (it had already ended)`, so cancelling the wrong run no longer looks like it did something; a run that was not accepted yet says so. `--json` has it as `active_tasks` (absent for a run not accepted yet).
- Each line of `belt ci` that did not succeed ends with `[belt logs <task_id>]`, the task to read the logs of; a line of a split job leaves it to the lines of its shards.
- `belt show <task>`, and each task of `belt show <run>`, gives the job of the CI plan it is (`plan_task`, as `belt ci --json` names it), to map a task ID back to its job.
- A belt-managed toolchain install that fails now says why. Its reason was only how the installer ended (`a setup step exited with 1`), shown through its Rust type (`PreparationFailure("...")`), and what the installer wrote was removed with its directory. The reason now ends with the last 160 characters of that output (stdout and stderr) on one line (read, at most 2 KiB, before the directory is removed), and is shown as text: `belt ci` prints it on the task's line, for example `agent_prepare_failed: BLOCKED toolchain preparation failed: a setup step exited with 1; output: private tool preparation: <code>`.
- What looks like a credential in that output is replaced by `***` before it goes into a reason: the user info of a URL (`://user:pass@`), the value of a credential key (`token=`, `password:`, `Authorization: Bearer ...`), tokens of a well-known format (`ghp_`, `github_pat_`, `npm_`, `glpat-`, ...) and runs of 32 or more letters and digits. These reasons are kept by the coordinator and printed by `belt ci` and `belt show`; they are not part of the GitHub commit status, which only counts jobs.
- A failure reason longer than its bound (400 characters) keeps its start and its end, with ` ... ` between them, instead of losing its end.
- `belt show <task>` gives each attempt's `failure_reason` (why it ended before its command started, the same reason `belt ci` prints) when its worker gave one.
- Commands run by a worker no longer inherit launchd's soft open-file limit of 256, which made real test suites hang (a Flutter test suite with coverage keeps a pipe per test process, ran out of descriptors and deadlocked). The worker agent and every attempt supervisor now raise their soft `RLIMIT_NOFILE` at start to 65536, bounded by the hard limit and, on macOS, `kern.maxfilesperproc`; the hard limit is not changed, a higher soft limit is not lowered, and a failure to raise it is a warning on stderr, not a refused start. The generated LaunchAgent plist and systemd unit are unchanged. `belt exec` direct execution keeps the caller's limit.
- The frozen toolchain integration test no longer fails now and then with `NotFound` when it checks the accepted execution binding of the recovered attempt. It read the binding after restarting the worker, but the restarted worker refuses that attempt as soon as it recovers it, before any setup runs, and removes the attempt directory once the parent acknowledges the refusal. The binding is now read while nothing can remove it: before the restart, and, for the attempt that is not restarted, while its setup still holds it. The test only; the worker is unchanged.

### Added

- belt now notices a running command that has stopped making progress, and says so instead of waiting silently for hours (a `flutter test` whose processes sat at 0% CPU used to hold a job until the 6-hour default timeout). A command is stalled when for 10 minutes it wrote no output and its process tree used less than 1 s of CPU. `belt ci` prints `belt ci: <task> (<task id>) has made no progress for 10 min (no output, no CPU) on <worker>` to stderr, repeats it every further 10 minutes with the total time, and says once when the command makes progress again; `belt exec` and `belt wait` print the same for what they wait on. `belt top` shows `no progress for <time>` on the task's row, `belt top --json` gives `stalled_since_ms`, and `belt show <task> --json` gives `stalled` (`since_ms`, `worker_id`) on the current attempt. Nothing is stopped or cancelled for it. The worker measures (its supervisor samples the spool and the CPU time of the command's processes) and reports `stalled_for_ms` with the attempt's status; a worker of an older version never reports a stall.
- belt now also says when a running CI job takes far longer than it usually does, which the stall notice misses when the command is busy (a busy loop, an abnormally slow run). A running attempt is unusually slow once its command has run more than twice, and at least a minute more than, the 90th percentile of the durations of the job's newest 20 successful runs in the last 30 days, from the attempt records the coordinator already keeps for placing the longest job first; a job with fewer than 3 successes is never said slow. Both are counted from when the coordinator saw the command running (the `running` receipt, at its status polls, 5 s by default) to when it saw it end, so waiting for admission on a busy worker or preparing does not count, and an attempt that has not started is not judged; the minute keeps jobs shorter than a few polls, which measure as 0 s or a few seconds, from ever being called slow. A record of an older version without that receipt is counted from the attempt's creation, waits included, which only makes a job less likely to be called slow. `belt ci`, `belt exec` and `belt wait` print `belt ci: <task> (<task id>) is unusually slow: running for <time>, usually done in <p90> (p90 of <n> successful runs)` once per attempt, `belt top` shows `slow, usually <p90>` on the task's row (a stall takes precedence), and `belt top --json` and `belt show <task> --json` give `overrun` (`elapsed_ms`, `usual_p90_ms`, `samples`). It is decided where the records are read; the worker and the wire are unchanged, and nothing is stopped for it. The job's earlier runs are found through a new index on the task's duration key; this adds a coordinator database migration, so an older version refuses the upgraded database.

## [0.4.3] - 2026-12-05

### Fixed

- A task that requires a Flutter version can be placed on a worker whose Flutter is exactly that version. The probe never ran `flutter` (its launcher may download and rebuild the SDK cache even for `--version`) and so always reported it unknown: the worker refused such tasks (`toolchain cannot be served: Unconfigured`) and no native fallback could match. Flutter is now measured without running anything, from the checkout's `bin/cache/flutter.version.json`, when its `frameworkRevision` is the checkout's current commit (read from `.git`: HEAD, the loose ref or `packed-refs`, or a detached HEAD); a missing, stale or malformed stamp, or a checkout without a `.git` directory, still leaves `flutter` unknown. The PATH entry may be a symlink to the checkout.
- A `belt ci` task that selects a flutter toolchain no longer waits for ever when every member refuses it for good. A worker never runs flutter to measure it (it reads the checkout's version stamp, see above, and says `Unknown` while that stamp is missing or stale), and the placement did not count any toolchain answer for a bundle with an `Unknown` tool as lasting, not even the worker's own `toolchain cannot be served: ...`. Such a task kept printing `is blocked` and the run waited until it was killed. That refusal now counts over an `Unknown` of a tool measured only from such a stamp (only flutter), which stays so until a person runs the tool, so once every configured member has answered with what only a person fixes, the task fails with each worker's reason and its fix, its dependents do not start, and `belt ci` ends non-zero. A tool whose probe may answer next time, the Docker engine, a worker of an older build and a member that has not answered still keep the task waiting.
- The `is blocked` notice of `belt ci`, and the reason of a task that fails for it, no longer list tools the task's frozen toolchain provides (`Prepare("node") unavailable` for a job that sets up node) as what a worker lacks; such a worker shows its answer for the toolchain instead.
- While a task waits for a member that has not answered, the `is blocked` notice names it: a configured member that is not connected is listed as `not connected`, and the notice ends with `waiting for <worker> to answer`.
- A belt-managed toolchain install that a task wrote into no longer fails every later task that needs it with `installation_tree_drift`. A finished install is now made read-only (every write bit cleared in what its receipt names; the root keeps 0700), so a task cannot change it (npm's bundled node-gyp ran Python, which wrote `__pycache__` into the managed node install). Installs made by earlier versions are made read-only when they are next verified; only modes change, so this is not drift. An install that is found modified anyway is discarded and installed again, once per preparation, unless another task still uses it (then the preparation fails with a reason to retry); setup templates made on it are discarded with it. Several tasks that find the same install modified at once share one reinstall instead of all failing (also when they were waiting for the same install and had not been given it yet), and a reinstall that waits for an unfinished removal finishes it instead of failing after a minute. A removal that comes late can no longer delete an install made since (each claim of a removal now carries a number, checked under the install lock before the rename; this adds a worker database migration, so an older version refuses the upgraded database), and two removals that overlap no longer put the root back as installed without its directory. An I/O error while verifying (other than a file that is gone) fails the preparation without discarding the install. The worker logs the tool and version it discarded. Flutter SDKs are not made read-only, because `flutter` writes its own cache on every command; what is in that cache (`bin/cache` of each SDK) is also no longer part of what is verified, so running `flutter` does not make the SDK look modified (receipts from earlier versions are compared the same way and stay valid); the cache directory itself must still be a real directory of the install (a link, FIFO or file there is a modified install; one that cannot be opened for another reason, such as permissions or no free descriptors, is unreadable). A cleaning pass of the roots that finds another removal at work runs again at the next tick instead of a minute later, and a removal that finds the root already removed and its row already forgotten by another is not counted as a removal (nor does it clear the count of failed removals).
- Tests: the test that `belt estimate --task` reads the same measured collection cost from a changed checkout no longer fails when the last `exec`'s collection timing lands between its two estimates. `exec` returns once the collection is durable, and the timing of that collection reaches the parent's cost writer only afterwards; both runs share one cost key, so the later sample replaced the earlier one. The test now waits until the estimate reads the last run's own sample before comparing.

### Added

- `belt ci plan --placement` lists, before anything runs, which members would take each task of the plan and, for each member that would not, why and how to fix it: one line per task (`placeable on: a, b` or `UNPLACEABLE`), the reasons per member (tools a member has no measured version of are named as not measured), then the counts and the distinct fixes per member. The tasks are built as `belt ci` submits them (requirements, setup and preparation tools, frozen toolchains) and judged by the same function placement uses, so the list and dispatch agree. It is read-only: the source goes to a private draft that is removed, no run is recorded, no resident is started (it says so when none runs), and members are only inspected and asked the toolchain question. Offline, not measured and draining members are listed, not counted as refusals. Exits 0 when every task is placeable on a member, 68 otherwise; `--json` gives the placement and its summary.

### Changed

- CI: the gates of fast-worktree, local-ci, portool and task-traffic-controller moved from four path-filtered workflows into `ci.yml` and run on every pull request. Their macOS checks run in the existing `fmt and clippy (macos-latest)` job, so no macOS job is added.

## [0.4.2] - 2026-12-04

### Fixed

- A worker busy preparing several attempts no longer loses their leases. Every `Inspect` (the first thing the coordinator asks a worker on each tick, within the same budget as the lease renewals that follow) probed every tool of the capability profile again: a process and a full disk flush per tool. On a machine busy with workspace setups that took the whole budget, so every attempt of the worker was reported `unknown` and its renewals were not sent, and attempts that finished preparing found their lease gone and ended `interrupted` without starting. Hello and `Inspect` now send the measured profile, which is measured again in the background once it is 30 s old and at once when a tool file changes; no request probes a tool.
- The `exec --in-place --local` stop-signal test no longer hangs now and then on macOS: its command tree's child was a bash loop, and the macOS `/bin/sh` (bash 3.2) loses a SIGINT it traps when the signal lands while it forks the loop's next command, with or without belt. The child is now a process the kernel ends on the signal. belt's own signal relay was not at fault.
- Tests: the test that a child holding an inherited `ephemeral.lock` keeps the state from being cleared no longer fails when another test thread forks at the same moment. That fork kept a copy of the lock description until its exec, so the clearing after the child ended still found the lock held; the child now releases the lock explicitly before it ends.
- An attempt is shown active, and each of its commands is seen ended, as soon as it happens instead of up to one poll (`poll_ms`, 200 ms by default) later: the supervisor's watch is woken by the end of the command and looks for its identity every 10 ms until it is recorded.
- Tests: the worker agent integration tests no longer fail on a busy machine when an attempt is slow but never stops moving. Their wait for an attempt to end was bounded by 20 s in total; it is now bounded by 20 s without a step of the attempt (a new state or a command started).
- A Dart project no longer fails `belt ci` at capture with `toolchain baseline unknown` when `dart` on the resident's PATH is a Flutter checkout's `bin/dart` launcher (a script that may download and rebuild the SDK cache before it answers, so it is never run). The probe now measures the Dart SDK that launcher would run from the checkout's cache, `bin/cache/dart-sdk`, without running anything, when its `bin/dart` is native and the cache was built for the checkout's engine (`bin/cache/engine-dart-sdk.stamp` matches `bin/internal/engine.version`); otherwise `dart` stays unknown. The PATH entry may be a symlink to the checkout.
- `toolchain baseline unknown` now says, for each tool, whether it is missing from the resident's PATH (captured from a non-interactive login shell, so a directory set only in `~/.zshrc` is not on it; set it in the login profile and run `belt upgrade --refresh-env`) or found there but not measurable (and to run its version query once in a terminal so its SDK is in place).
- A `belt ci` task whose attempt ended without running to its end is no longer reported as `no_result (required output belt-ci-task-result.json is missing: the result does not report it)`, which read as a result the worker forgot. Its line says how the attempt ended: an attempt that failed or timed out is a `failure`; one that was interrupted or cancelled stays `no_result` with that reason. A worker's own reason still comes first: an attempt whose lease ran out while its workspace was being prepared (the coordinator's renewals did not reach the worker in time) now says `lease_expired: the lease ran out before the command started ...` in its status (`failure_reason`) and on the job line, as a failed preparation already did.
- A task that no worker can resolve the toolchains of says why, per worker, and how to fix it. `toolchain resolve required: no coherent worker proposal (<requirements>)` is now followed by ` | <worker>: <reason>` for each worker asked (at most 4): the requirement it could not meet, what it has of that tool (its rustup toolchains, the versions its version managers installed, the version on its PATH) and the command that gives it one, such as `mise install python@3.13` or `rustup toolchain install 1.100.0` (with how to get mise or rustup first when the worker has none), then a restart of its resident, which counts installed versions only from its start. A worker that did not answer in time, that gave no confirmed answer or whose proposal did not match says so instead of being counted as lacking. The same text is the job's `reason` in `belt ci --json`. A pinned version that neither the worker's tools nor an installer serves (`toolchain cannot be served: ...`) names its fix too, for tools other than those mise installs.
- A workflow-scoped `actions/upload-artifact` of many small files (a jest coverage report) no longer takes one heartbeat per chunk. The coordinator took one 128 KiB chunk from the worker per pass and ran one pass per heartbeat (5 s by default), so a report of 1222 chunks kept its task running about 6100 s after its last step. A pass now takes up to 64 chunks, and a pass that wrote chunks asks for the next tick after 200 ms, as an acknowledged download already did. Each chunk is still read once, synced and verified against its digest, and the receipt is still published only by a pass that finds every file published.
- A workflow-scoped `actions/upload-artifact` whose receipt (the list of its files with their sizes and digests) is over 1 MiB no longer fails with `artifact message is too large`, and its `actions/download-artifact` is no longer refused with `selected artifact catalog exceeds transfer limit` once the selected receipts pass 512 KiB. The receipt travelled in one artifact exchange message, so a coverage report of a few thousand files with long paths could not be uploaded, and one of about 3000 could not be downloaded. A receipt that does not fit is now sent as an object of its own: the worker stages its bytes next to the files, named by their SHA-256, and the coordinator reads them in 128 KiB chunks like a file's (counted against the pass's 64 chunks, resumed across passes and restarts from `<attempt>/tmp/<sha256>.receipt`), checks them against the digest before it parses them, and verifies and publishes the files and the receipt as before. A download catalog lists such a receipt by its digest and size, and the worker fetches it with `fetch` and checks it before it uses it. A receipt is at most 16 MiB (one at the transfer limits, 4096 files of 1024-byte paths, is under 9 MiB). Receipts that fit are sent as before, so a worker and a coordinator of different versions work together as they did; only a receipt too large for the old message needs both sides on this version (with an older coordinator the step fails with `invalid artifact receipt`, with an older worker the download is refused as before). The agent no longer parses the receipt for every chunk it serves: it serves what the step staged under the action's key.
- A workflow upload whose file or receipt the coordinator had partly received before it stopped (between a chunk's write and its sync) no longer fails with `uploaded artifact digest mismatch` or `uploaded artifact receipt digest mismatch` when the resumed bytes do not hash to their digest. The torn bytes are discarded and fetched again from the start, as the collection of a result already did. A worker that sends other bytes than its digest names still fails the action, at the latest after two fetches again from the start, and the reason says how many times.
- A workflow `actions/download-artifact` no longer parses its receipt again (and, for a receipt fetched as an object, hashes it again) for each chunk it fetches. The coordinator keeps the last receipt it parsed and uses it only for the same bytes.
- A workflow upload no longer syncs the coordinator's `artifacts/` and `tmp/` directories for each file it publishes (two of the five syncs a small file cost, about 17 of 72 ms on a loaded Mac). Each file's bytes are still synced before it is renamed into `artifacts/`; the pass that publishes the receipt syncs both directories once, and `publish_workflow_artifact` still checks and syncs every file before the receipt is recorded, so no receipt names a file whose name or bytes could be lost. A file whose rename is lost with the machine is a whole `.part` again and is published again without being transferred again. Terminal collection is unchanged.

### Added

- A worker gives a version range its own concrete version through the user's mise, as GitHub Actions' `setup-*` actions do, with no configuration: a job that needs python 3.13 (`>=3.13.0 <3.14.0-0`) on a worker that has no python 3.13 and no recipe for it now runs there, with the highest stable 3.13 that `mise ls-remote python` lists installed into belt's private root. A version belt already installed that way is chosen first, so a new patch release does not cause a new install each time, and it is found again from its receipt without restarting the resident. Applies to node, python, go and ruby; aliases (`lts/*`) and expressions are not resolved this way, and Rust ranges still resolve only from installed rustup toolchains (an exact Rust version is installed with rustup as before). The listing runs with none of the user's mise configuration, under `<state>/toolchain-listing/`, is kept for 6 hours (a failure for 60 seconds) and is fetched when the resident starts; a question never waits more than 1.5 seconds for it. A worker that cannot list says why (`this worker installs it with mise once it can list mise's python versions (...)`), and a range mise lists nothing in is said as such.
- `belt workers sync <worker>` without `--project` syncs the project in the current directory when it has a version file or a workflow directory. A project range that nothing on the worker meets is installed through the worker's mise (sent as `3.13`, `22` or the range itself; the worker chooses the version), and the installed version shows in the worker's report.

### Changed

- `belt workers sync` no longer fails on differences from the parent that no install closes (Xcode, a helper's version, the platform, disk, Docker, a tool the project does not declare): they are printed as `notice: <difference>: <steps>` and returned as `notices` in `--json`. It fails only when a project requirement cannot be met, an install fails, or an installed version is not seen afterwards. A tool a project's scripts call directly (such as `actionlint`) has no declaration belt reads, and is not checked.
- The supervisor test of the attempt's command limit capping a step no longer fails under load. The limit (600 ms in the test) caps every step, the `failure()` and `always()` steps that follow included, so the test now checks that the core started those steps rather than that their commands finished within 600 ms.

## [0.4.1] - 2026-12-04

Uses local-ci 0.24.0 (`SourceManifest::origin_base`, `CaptureOptions::exclude_paths`) and task-traffic-controller 0.15.0 (`exec::command_key_in`, `Opts::key_repo`).

### Added

- `origin/<base>` in a `belt ci` workspace is the submitter's: a workflow that runs `git merge-base HEAD origin/main` or `git diff --name-only origin/$GITHUB_BASE_REF...HEAD` gets the answer it gets in the checkout it was sent from. The capture records the commit of the submitter's `refs/remotes/origin/<base>` (`<base>` is `--base`, else the branch `origin/HEAD` names; a local branch alone records nothing), and a tip that HEAD's history does not hold travels in the bundle. The worker gives each such attempt a repository of its own (`<clone>/.git/worktrees/<name>/belt-repo`, borrowing the clone's objects) holding the attempt's branch, `refs/remotes/origin/<base>` and, for the default branch, `origin/HEAD`, and points the workspace's `.git` at it: concurrent attempts with different base tips do not see each other's, and what a job commits or names never reaches the clone. `origin` has no URL there, so nothing reaches the network through belt. A command there keeps the clone's history in task-traffic-controller. `belt exec`, `--in-place` and directory sources are unchanged. That repository does not inherit the clone's local settings (`user.*`, `filter.*`, `core.hooksPath`, `submodule.*`, `remote.origin.url`), hooks, or `info/` files other than `exclude` and `attributes`; a clone or worktree with a sparse checkout, per-worktree settings (`extensions.worktreeConfig`) or a split index keeps the linked worktree, without `origin/<base>` and with a warning.
- Workers report `origin_base_v1`. Every task of a run whose source records an origin base is placed only on such a worker, and, as with `docker_engine_v1`, a task that no worker reports it for at submit is not placed and says why. A source records one whenever the base branch's remote-tracking ref exists, so its source id now changes when `origin/<base>` moves (its results can depend on it). Downgrade note: a worker of an older version that meets a workspace of this kind left by a newer one (after a downgrade, say) removes its directory but leaves the attempt's branch and worktree registration in the clone.

### Fixed

- A running attempt's execution commit no longer depends on reflogs to survive a gc of the clone. A gc run in the clone does not count another worktree's `refs/worktree/*` as roots, so once the attempt's branch moved to the original HEAD and the clone's main checkout moved on, the execution commit of a worktree capture was held only by reflogs (the branch's, which the clone's gc never expires). Without them (`core.logAllRefUpdates=false`, a reflog removed) it could be pruned once the source's own refs were gone and the 14-day grace had passed, and the workspace's removal could no longer reset to it. Each attempt now pins its commits in the clone's shared namespace (`refs/belt/attempts/<attempt>/head`), dropped when the workspace is removed; the sweep at the worker's start drops the pins of attempts that have neither a workspace nor a record, best effort: a clone whose pins cannot be listed or dropped is logged and tried again at the next start, and does not keep the worker from starting.
- A CI task whose job has `services:` is placed again. The worker checked the toolchains of the task against a report without `docker_engine_v1`, refused every such task although placement had found it compatible, and the task waited for ever. Both now read the answer of the last Docker engine probe that completed.
- A worker left out of a placement because it refused the task's frozen toolchains is shown with its own reason (`worker refused: ...`) instead of `toolchain <tool>=<version> unavailable` for every requirement, which named tools the worker had. That line now appears only when the worker answered with another bundle; a worker not asked before the placement deadline reads `not answered in time`. `belt estimate` shows the worker's reason too, a refusal names the tool and version, and a worker whose report it cannot vouch for writes why to its journal (`agent_capabilities_unavailable`).
- A CI task that no worker will ever take fails, with each worker and what it lacks as its reason, instead of waiting silently for ever. That happens only when every configured worker and every recorded group member is connected and left the task out for a lasting reason it reported or answered (its OS, architecture or profile, a tool or toolchain it does not have and does not install, not a feature its build lacks); a worker that is not connected, of an older build without the CI protocol features, still receiving the input, full, silent, or lacks only a Docker engine keeps the task waiting.
- `belt ci` no longer waits in silence for a task no worker can take (each lacks something, kept refusing it, or did not answer): it prints the task to stderr as blocked, with each worker and why, once, and again only when a worker or a kind of reason appears that it has not said yet. A read that fails is retried at the same interval and said once.
- On macOS, `npm ci` and other node commands in a CI task no longer abort now and then (SIGABRT, exit 134) when they set `process.title`: every step gets `UV_PROCESS_TITLE_USE_LAUNCH_SERVICES=0` (unless it is set already) and a preload appended to `NODE_OPTIONS` that keeps `process.title` in JavaScript, so it never reaches libuv's LaunchServices calls (libuv #5300). `belt exec` is unchanged. Comes from local-ci (unreleased).
- `belt ci` runs repositories whose `.worktreeinclude` names ignored files (a local `.env`, for example) or that declare `[source] secret_files`. Before, every such run was refused at submit, `--snapshot commit` too. As on GitHub Actions, a CI job's workspace is the captured source alone: those files are left out of the CI source (neither sent as secret files nor taken as content, also when `[source] include` names them), the source identity does not depend on whether they exist locally, and one note on stderr says how many were left out. A worktree snapshot leaves them out by their exact path, whatever characters the name has; a file that appears during the capture and is taken anyway refuses the run, naming it. A `--snapshot commit` run never looks at the local files. `belt ci plan` captures the same source. `belt exec` and `submit` carry them as before.
- Attempts of one repository that start or end at the same time no longer fail now and then with `cannot lock ref 'refs/belt/attempts/<attempt>/...': unable to create directory`. Git removes the `refs/belt/attempts/` directories a deleted pin leaves empty while another attempt's Git may be making them for its own pin; the pins of an attempt, and the deletion of its branch, are now made and dropped under a lock of the clone's own (`.git/belt-refs.lock`).

## [0.4.0] - 2026-12-03

Uses local-ci 0.23.0 (`Opts::container_labels`).

### Added

- Run CI tasks whose jobs have `services:` (service containers). They used to be refused at submit. Each container carries the labels `belt.worker`, `belt.run`, `belt.task` and `belt.attempt` besides local-ci's own, and the worker removes the containers of its own ended attempts: when it cleans an attempt, again on later ticks when the engine did not answer (a pending record is dropped with a journal warning after 7 days), before a supervisor runs an attempt whose earlier supervisor died, and when the agent starts. It never touches a container without its label, another worker's, or one of an attempt its store does not know, so standalone local-ci containers are left alone.
- Workers report `docker_engine_v1` while a Docker engine on their host answers in their environment. A task with services is placed only on such a worker; when none reports it at submit, the task fails with the reason and the rest of the run goes on.

### Fixed

- belt never runs a separately installed `fast-worktree`, `portool` or `task-traffic-controller`. A worker prepares and removes workspaces through the `fast-worktree` link of its own tool-bin directory, run by its absolute path, and that directory comes first on the `PATH` of the tool, of the project's hooks and of the steps of a CI task, also on a worker without a profile. Before, the worker looked `fast-worktree` up on its `PATH`, so a standalone copy found there was run, and its hooks found a standalone `portool` the same way.
- The Git hooks written by `belt port init` (and by `portool init` run through belt's `portool` link) run belt as portool through `~/.belt/bin/portool`, a link that names no version: it points at the installed belt through `<config>/bin/current` (so it follows `belt upgrade`), or at the belt that last ran. If that link is missing, the hook says so and does nothing; it never runs a `portool` found on `PATH`. Before, they named the belt executable, so every checkout ran `belt sync --quiet`, which failed with "unrecognized subcommand", and the hook only printed that the sync failed. Run `belt port init` again in a repository whose hooks belt 0.3.0 wrote. The embedded portool is 0.15.0.

### Removed

- `belt traffic submit|wait|jobs|cancel` are gone with task-traffic-controller 0.14.0's background jobs; run several `belt exec --in-place --local -- <command>` in parallel from a shell instead.

## [0.3.0] - 2026-12-03

belt 0.3.0 uses task-traffic-controller 0.13.1, published with it; local-ci 0.22.0, fast-worktree 0.9.1 and portool 0.14.0 are unchanged. After installing it, run `belt upgrade` and `belt workers upgrade` so the residents run the same build.

### Added

- `belt worktree`, `belt port` and `belt traffic` run the embedded fast-worktree, portool and task-traffic-controller as `fast-worktree`, `portool` and `task-traffic-controller` do, so the standalone binaries are no longer needed. Every argument after the subcommand (including `--help`, `--version` and `hook create` / `hook remove`) goes to the tool unchanged, and the exit code is the tool's. `belt worktree` creates the helper link its pool helpers re-execute under `~/.belt/tool-bin` and refuses, with the reason, when it cannot.
- `belt exec --in-place --local -- <command>` now replaces `task-traffic-controller exec -- <command>`, with or without a resident running: it runs the command here, in your directory and environment with your stdin, streams its output, passes its exit code (128 plus the signal for a killed command), waits for the shared machine budget, and makes no run. Before, with a resident it queued an in-place run whose output went to the task log, and without one it was refused. The whole command tree stops when the caller receives SIGTERM, SIGINT or SIGHUP or is killed with SIGKILL, which `task-traffic-controller exec` does not do for a tree that has left the command's own process; when stdin is a terminal the terminal's own delivery is used instead. `--in-place` without `--local` is unchanged.

## [0.2.1] - 2026-12-03

belt 0.2.1 uses local-ci 0.22.0, published with it; fast-worktree 0.9.1, task-traffic-controller 0.13.0 and portool 0.14.0 are unchanged. After installing it, run `belt upgrade` and `belt workers upgrade` so the residents run the same build.

### Fixed

- `belt ci` and `belt ci plan` no longer refuse a workflow whose `pull_request` trigger has a `branches` filter. They now take the pull request target branch from the new `--base <branch>`, or else from the default branch of the checkout's `origin` (`refs/remotes/origin/HEAD`), and pass it to planning, so `github.base_ref` matches what the plan was filtered with. When neither is known, nothing is guessed and such a workflow is still refused.
- A CI task now runs local-ci with the portool belt embeds, so a workflow in a repository with a `.portool.toml` gets its own port block per job, as it does under standalone local-ci, instead of colliding on fixed ports. A worker with no usable embedded portool keeps running tasks without port blocks, except for a workspace that has a `.portool.toml`: that task fails with a message naming the missing portool. The blocks are given back with the other ports when the task's workspace is removed.
- `belt ci plan` no longer syncs every captured file to disk. Its capture goes into a private draft that is removed when the command ends, so nothing in it has to survive a crash, yet each object was synced (a full flush on macOS, milliseconds each). On a Node.js monorepo with about 10,000 tracked files the capture took 88 s, of which reading the files was 57 s; it is now about 42 s, with the file read at 7 s. A run's own capture (`belt ci`) still syncs as before.

## [0.2.0] - 2026-12-02

The four tools belt links in (fast-worktree, local-ci, task-traffic-controller and portool) now live in this repository as workspace members under `crates/`, and each is published from here. belt 0.2.0 uses fast-worktree 0.9.1, local-ci 0.21.0 and task-traffic-controller 0.13.0, which are published with it, and portool 0.14.0.

Upgrade note: a request from the CLI to the resident now carries an `origin` (see below), and an old resident refuses a request with a field it does not know. After installing 0.2.0, run `belt upgrade` (and `belt workers upgrade` for the other members) so the resident is replaced too; until then the new CLI's `exec`, `submit` and `ci` are refused by a 0.1.0 resident.

### Added

- `belt ci --all` runs every workflow the event selects, ignoring changed-path filters, so one command runs the whole workspace's CI on the group.
- A run records where it was thrown from: `project` (the origin remote's last path element, or the main checkout's name in a worktree), `branch` (or the checkout's directory name when detached) and `host` (the member that submitted it), each null when unknown and cut to 128 characters. The CLI decides them in its own working directory and sends them to the resident in an optional `origin` field of the submit request, because the resident does not know the caller's directory. Runs recorded before 0.2.0 read as before.
- `belt top --json` gains `local_worker`, `runs`, `failures`, `succeeded` and `waiting`, and `attempt_created_at_ms` on each task. Existing keys are unchanged.
- `actions/cache` (and `actions/cache/restore` and `actions/cache/save`) now restores and saves for real, by `key` and `restore-keys` as on GitHub, in `belt ci` and in local-ci 0.21.0. Before, these steps were skipped and every job started with cold tool caches (incremental type checks, formatter and test transform caches, framework build caches). Entries are kept on each member's own disk, per repository and OS, with a 10 GB LRU cap. A cache a workflow restores is used as written, so a cache whose results do not follow changes in other files (ESLint's, for example) is best left out of `path`.
- A step that has finished within a few seconds in its recent runs no longer waits minutes behind a full CPU budget: task-traffic-controller 0.13.0 starts it at once through a short lane, one such step at a time per machine, while the memory guard still applies.

### Changed

- `belt top` is redrawn around members and per-project runs. A header shows the time and the running, waiting and failed counts (a read error shows there in red). `members` lists each member with its connection, cores, memory, running tasks and the tasks per project. `runs` groups the runs by project, newest first, with one line per task: where it runs, what it runs, how long, why a waiting task waits (from its latest placement decision) and what failed. A narrow terminal drops the executable name, then the elapsed time, then the member column, and cuts text by display width.
- Distributed CI places jobs using each worker's capabilities, the step history of earlier runs and queue position. When both workers are full, the first waiting task keeps its place in line. The coordinator is told how long each step spent preparing and waiting for admission. Steps that cannot run on a worker (a guard on another OS, a system package install) are left out of its forecast.
- Source delivery skips the content a worker already has, a CI matrix that opts in is spread over the available workers, and mutation shard artifacts are compressed before they cross between workers.
- Waits during workflow artifact downloads are shorter, and a download the worker has acknowledged is followed before the next heartbeat.
- The mutation checks in the repository's own CI use cargo-schemata 0.8.0 (documented in the README).

### Fixed

- A stopped clone `git gc` could leave `objects/info/commit-graph.lock` behind, and then every later `git gc` of that clone failed with exit 128, because lock files in the clone are never removed. The clone gc now runs with `gc.writeCommitGraph=false`, and a failure includes the tail of git's stderr.
- Reading a run's source index while another process was committing to it could answer `INTERNAL` ("database is locked") after one second. Acceptance now waits up to the foreground budget (5 s), and an index still busy after that answers `OVERLOADED`, which the caller may send again.
- On Linux, a process whose leader thread had exited while its other threads still ran looked like a zombie and was treated as gone, so a survivor of a stopped job could be waited for instead of stopped. Such a process is now signalled and probed as running.

Also in this release: the move of the four tools into the workspace, and tests and CI for the above.

## [0.1.0] - 2026-11-28

First release. The package is `belt-ci` on crates.io; the command is `belt`.

### Added

- `belt ci` plans and runs a repository's GitHub Actions workflows on your own machines and can post the result as a GitHub commit status. The tools a workflow sets up are detected and installed by version, as `setup-*` actions do on GitHub.
- A group of machines shares the work with no extra setup per run. `belt init` starts a group and `belt group join <host>` adds a machine. Every member can submit, and jobs are placed on the members that have room, longest first.
- `belt exec` and `belt submit` run one command on the group, with `ls`, `show`, `logs`, `wait`, `cancel`, `retry`, `outputs` and `top` to follow it.
- Resource admission (task-traffic-controller), fast worktrees with ready dependencies (fast-worktree) and per-worktree ports and local resources (portool) are linked in, so one install covers all of them.
- `belt upgrade` and `belt workers upgrade` replace a resident with a health check and roll back if the new version does not answer. `belt doctor` checks the setup, including PATH folders that macOS privacy protection guards.
- On macOS the resident runs as a launchd agent with `ProcessType` Interactive, so its jobs are not throttled as background work.
