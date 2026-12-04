# Changelog

All notable changes to belt are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/), and this project adheres to
[Semantic Versioning](https://semver.org/) (pre-1.0: a breaking change bumps
the minor version).

## [Unreleased]

### Fixed

- A worker busy preparing several attempts no longer loses their leases. Every `Inspect` (the first thing the coordinator asks a worker on each tick, within the same budget as the lease renewals that follow) probed every tool of the capability profile again: a process and a full disk flush per tool. On a machine busy with workspace setups that took the whole budget, so every attempt of the worker was reported `unknown` and its renewals were not sent, and attempts that finished preparing found their lease gone and ended `interrupted` without starting. Hello and `Inspect` now send the measured profile, which is measured again in the background once it is 30 s old and at once when a tool file changes; no request probes a tool.
- A Dart project no longer fails `belt ci` at capture with `toolchain baseline unknown` when `dart` on the resident's PATH is a Flutter checkout's `bin/dart` launcher (a script that may download and rebuild the SDK cache before it answers, so it is never run). The probe now measures the Dart SDK that launcher would run from the checkout's cache, `bin/cache/dart-sdk`, without running anything, when its `bin/dart` is native and the cache was built for the checkout's engine (`bin/cache/engine-dart-sdk.stamp` matches `bin/internal/engine.version`); otherwise `dart` stays unknown. The PATH entry may be a symlink to the checkout.
- `toolchain baseline unknown` now says, for each tool, whether it is missing from the resident's PATH (captured from a non-interactive login shell, so a directory set only in `~/.zshrc` is not on it; set it in the login profile and run `belt upgrade --refresh-env`) or found there but not measurable (and to run its version query once in a terminal so its SDK is in place).
- A `belt ci` task whose attempt ended without running to its end is no longer reported as `no_result (required output belt-ci-task-result.json is missing: the result does not report it)`, which read as a result the worker forgot. Its line says how the attempt ended: an attempt that failed or timed out is a `failure`; one that was interrupted or cancelled stays `no_result` with that reason. A worker's own reason still comes first: an attempt whose lease ran out while its workspace was being prepared (the coordinator's renewals did not reach the worker in time) now says `lease_expired: the lease ran out before the command started ...` in its status (`failure_reason`) and on the job line, as a failed preparation already did.
### Added

- A worker gives a version range its own concrete version through the user's mise, as GitHub Actions' `setup-*` actions do, with no configuration: a job that needs python 3.13 (`>=3.13.0 <3.14.0-0`) on a worker that has no python 3.13 and no recipe for it now runs there, with the highest stable 3.13 that `mise ls-remote python` lists installed into belt's private root. A version belt already installed that way is chosen first, so a new patch release does not cause a new install each time, and it is found again from its receipt without restarting the resident. Applies to node, python, go and ruby; aliases (`lts/*`) and expressions are not resolved this way, and Rust ranges still resolve only from installed rustup toolchains (an exact Rust version is installed with rustup as before). The listing runs with none of the user's mise configuration, under `<state>/toolchain-listing/`, is kept for 6 hours (a failure for 60 seconds) and is fetched when the resident starts; a question never waits more than 1.5 seconds for it. A worker that cannot list says why (`this worker installs it with mise once it can list mise's python versions (...)`), and a range mise lists nothing in is said as such.
- `belt workers sync <worker>` without `--project` syncs the project in the current directory when it has a version file or a workflow directory. A project range that nothing on the worker meets is installed through the worker's mise (sent as `3.13`, `22` or the range itself; the worker chooses the version), and the installed version shows in the worker's report.

### Changed

- `belt workers sync` no longer fails on differences from the parent that no install closes (Xcode, a helper's version, the platform, disk, Docker, a tool the project does not declare): they are printed as `notice: <difference>: <steps>` and returned as `notices` in `--json`. It fails only when a project requirement cannot be met, an install fails, or an installed version is not seen afterwards. A tool a project's scripts call directly (such as `actionlint`) has no declaration belt reads, and is not checked.

### Fixed

- A task that no worker can resolve the toolchains of says why, per worker, and how to fix it. `toolchain resolve required: no coherent worker proposal (<requirements>)` is now followed by ` | <worker>: <reason>` for each worker asked (at most 4): the requirement it could not meet, what it has of that tool (its rustup toolchains, the versions its version managers installed, the version on its PATH) and the command that gives it one, such as `mise install python@3.13` or `rustup toolchain install 1.100.0` (with how to get mise or rustup first when the worker has none), then a restart of its resident, which counts installed versions only from its start. A worker that did not answer in time, that gave no confirmed answer or whose proposal did not match says so instead of being counted as lacking. The same text is the job's `reason` in `belt ci --json`. A pinned version that neither the worker's tools nor an installer serves (`toolchain cannot be served: ...`) names its fix too, for tools other than those mise installs.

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
