# Changelog

## [Unreleased]

## [0.28.3] - 2026-12-27

### Fixed

- A reboot no longer invalidates setup caches and workspace IDs, or makes
  execution receipts be refused: the persisted values no longer include or
  compare the device number (`st_dev`) of a file, which the system assigns
  again at each boot.
- Host port and concurrency locks are retried only on contention
  (`EWOULDBLOCK`/`EAGAIN`). Other I/O errors are returned instead of being
  retried forever.

## [0.28.2] - 2026-12-16

### Changed

- The `node_modules` cache now stands in for `npm ci` where the `node_modules`
  that a pinned workspace's preparation put in place (a path its
  `WorkspaceOverlay` declares) is still there as it was before the first step:
  a hit moves it to the cache's trash and puts the entry in its place (`npm ci`
  empties it too), a miss runs the install and saves what it made. A
  `node_modules` that an earlier step replaced or added to, any other install,
  and a package with a `node_modules` of its members are left to the install as
  before, with a note that says why.
- Lifecycle scripts the cache knows may set variables in front of a command
  (`DATABASE_URL=${DATABASE_URL:-...} prisma generate`). The values may only be
  literals and `$NAME`, `${NAME}` or `${NAME:-literal}`; the variables they
  read (none that npm sets itself) are a part of the key. A variable that makes
  the tools load something else (`PATH`, `HOME`, `NODE_*` but `NODE_ENV`,
  `npm_*`, `PRISMA_*`, `LD_*`, `DYLD_*`, `BASH_ENV`, ...) may not be set.
- A lifecycle script may run, after `cd ..`, `npm run <script>` of a package
  above in the workspace whose `pre`, main and `post` scripts only set up git
  hooks (`husky`). That `package.json` is a part of the key.
- `prisma generate` with a `prisma.config.*` file, or with a generator of its
  own (a package, with an `output` in the workspace outside any other
  `node_modules`), no longer turns the cache off. What is at such an `output`
  before the install is a part of the key, and so are the configuration file
  and every schema of the package (a configuration that names a path above the package, reads the
  environment or loads a module of the checkout still turns it off). Such an
  install is watched down to the content of the files outside its own
  `node_modules`: one it writes again with what it held is noted in the entry,
  which is restored only into a workspace whose files hold the same; any other
  change keeps it from being saved.
- `local_ci::node_cache::pure::SCHEMA` is 2: entries of the old key are not
  used.

- `plan_task_demand` (and `DemandPlanner::demand` / `worker_demand`) no
  longer lists a step whose `if:` the task's own matrix values decide false
  (`matrix.os == 'ubuntu-latest'` on a `macos-latest` leg), nor one whose
  `if:` no matrix value can make true (`if: false`): such a step starts no
  command, so no run ever records its runtime, and a forecast that asked for
  it had nothing measured for the task. A condition that reads anything but
  the matrix is still listed and marked `conditional`. The step of a shard is
  always listed.
- `DemandPlanner::skipped_on` (and so `worker_demand`) also skips, on an OS,
  a step with a part of its top-level `&&` chain that reads nothing but
  `runner.os` and the task's matrix values and is false there:
  `runner.os != 'macOS' || matrix.os == 'macos-latest'` for the
  `ubuntu-latest` leg on macOS, also when `&& steps.x.outputs.hit != 'true'`
  follows. Before, only a leading `runner.os ==`/`!=` guard was read.

## [0.28.1] - 2026-12-12

### Changed

- The node_modules cache's check that an install wrote nothing outside `node_modules` walks the workspace in parallel (by up to 8 threads once the tree has enough directories to share out), so it costs less on large monorepos. What it finds is unchanged.

## [0.28.0] - 2026-12-12

### Added

- New public module `output_mask`: a masker for output arriving in pieces that replaces fixed values and the
  values a step registers with the GitHub Actions command `::add-mask::<value>` (the command line itself is
  rewritten to `::add-mask::***`).
- `StepExecutor::registered_masks` (default: none): the values an executor's own output masking registered from
  `::add-mask::`, asked after each step it ran; the job masks them in its later texts and does not pass on a job
  output that holds one.

- Jobs with `container:` (an image, or a map with `image`, `env`, `ports`, `volumes`, `options` and `credentials`)
  run: the steps run with `docker exec` in the job container, on a network of the job's own where the services
  answer at their names; the workspace and the tools directory are mounted at the same paths, and the container,
  the services and the network are removed when the job ends. Volumes are named ones or paths in the workspace;
  `--network`, `--net`, `--pid`, `--rm`, `--name`, `--detach`, `-v`, `--volume`, `--mount` and `--volumes-from` in
  `options` are refused; credentials go into the `auths` of a throwaway docker config (no `docker login`, so no
  credential store keeps them). Setup actions are passed over in a container, and a step whose script would hold a secret is refused there.
- Local composite actions (`uses: ./path` with `action.yml` or `action.yaml`, `runs.using: composite`) are expanded
  before planning, with their inputs and defaults, outputs, nested `run:` and `uses:` steps and
  `github.action_path` (10 deep, 1000 steps a job). A path out of the workspace is refused.
- Local reusable workflows (`jobs.<id>.uses: ./.github/workflows/x.yml`) run: the called jobs join the DAG as
  `<caller>--<job>`, with `with:` (types, defaults, required), `secrets:` (`inherit` or a map), `needs` and the
  `workflow_call` outputs. The caller's `if:` is read before every called job, with the caller's needs; a called
  job's own `if:` reads the jobs it needs in the called workflow. A cycle, a call out of the workspace, more than 4
  levels, more than 256 jobs or a matrix of calls is the calling job's error.
- `pnpm/action-setup`, `oven-sh/setup-bun`, `astral-sh/setup-uv`, `jdx/mise-action` and `dtolnay/rust-toolchain`
  (`toolchain`, `components`, `targets`) check that the version asked for is there; `actions/checkout` takes a
  `path` in the workspace and `submodules` that are in the source.
- `hashFiles()` in `if:`, `run:`, `env:`, `with:` and job `outputs:`, from the files of the workspace (a link out of
  it is not read).
- Workflow commands: `::error::`, `::warning::` and `::notice::` (with `file` and `line`) are kept as annotations in
  the step's notes; `::group::`, `::endgroup::`, `::stop-commands::` and `::add-mask::` are read.
- `$GITHUB_STEP_SUMMARY` is kept beside the step's log as `<log>.summary.md` (masked, at most 1 MiB).
- `local-ci run --secrets-file <dotenv>` gives `secrets.<NAME>`: the values are masked in the step output as it
  is written (with the token and the `::add-mask::` values), in notes and job outputs, and never reach `with:` or
  the plan; an `actions/cache` key that holds one (through `env` or an input) is not used. `--var KEY=VAL` gives
  `vars.*`, and `--event workflow_dispatch` with `--input KEY=VAL` gives `inputs.*` (defaults from the trigger). A
  run given any of them neither reuses results nor keeps its own.
- `concurrency:` of a job: jobs of the same group run one after another on a machine; the wait counts as queue.

- A cache of the `node_modules` that install steps make, shared by the runs of a machine (`local_ci::node_cache`).
  A step that is one plain install of the lock file (`npm ci`, `pnpm install --frozen-lockfile`, `yarn install
  --frozen-lockfile` with yarn 1, `bun install --frozen-lockfile`, with the flags the cache knows), in a directory
  with the lock file and no `node_modules`, gets the `node_modules` of an earlier install with the same key as a
  copy-on-write clone (`clonefile` on APFS, `cp --reflink` on Linux) and is not run; the step's note says so. An
  install that passes is saved right after it, unless it changed anything in the workspace outside
  `node_modules` (and `.husky`). The key holds the repository and OS, the directory, the install and its flags,
  node's version, architecture and ABI and `<pm> -v` as the step's `PATH` finds them, the lock files, the
  `package.json` of the package and of every package under it when it declares workspaces (or has
  `pnpm-workspace.yaml`), `.npmrc` and the other configuration files beside them and in the directories above,
  `patches/`, `prisma/` and `schema.prisma`, and the variables that change an install (`NODE_ENV`,
  `NODE_OPTIONS`, `npm_config_*`, `yarn_*`, `pnpm_config_*`, `PRISMA_*`, the download switches of Playwright,
  Cypress, Electron and Puppeteer, `HUSKY`). The step runs as it is for a chained command, an unknown flag, a
  custom shell, yarn 2 or later, a dependency that is a directory or file of the checkout (`file:`, `link:`,
  `portal:`, a path) or is injected, or that an `overrides`, `resolutions`, `pnpm.overrides` or
  `pnpm-workspace.yaml` makes one, `inject-workspace-packages` in `.npmrc`, and, unless the install passes `--ignore-scripts`, a `binding.gyp` or a
  lifecycle script of the package or a member (`preinstall`, `install`, `postinstall`, `prepublish`, `prepare`
  and theirs, `dependencies`, `pnpm:devPreinstall`) other than `husky`, `patch-package` and `prisma generate`
  (only with the default client and no `output` of its own). A `node_modules` with a link into the workspace by
  an absolute path is not saved. Nothing of the cache fails a step. The entries are in `<cache
  dir>/node_modules`, 8 GiB and the newest 2 generations of one repository, OS, directory, install, node and set
  of variables by default (`LOCAL_CI_NODE_CACHE_MAX_GB`, `LOCAL_CI_NODE_CACHE_COPY_LIMIT_MB`,
  `LOCAL_CI_NODE_CACHE_GENERATIONS`, `LOCAL_CI_NODE_CACHE_PROBE_TIMEOUT_SECS`). `LOCAL_CI_NO_NODE_CACHE`,
  `LOCAL_CI_NO_BUILD_CACHE` and `--no-build-cache` turn it off. `local-ci cache status` shows it and `local-ci
  cache prune --build` empties it.
- `PinnedExecution::with_node_cache`: the pinned runs restore and save `node_modules` with these settings.

- `StepExecutor::job_threads()` lets an executor give the job its CPU share at each step: the variables in
  `cpu::JOB_THREAD_ENV` (unless the caller, workflow, job or step sets them) and the step's weight, as
  `Runner::job_threads` does. It is asked before each step, so a job that becomes the only one running gets
  more threads for its next step; a step that has started keeps what it was given. A share set on the runner
  (`PinnedExecution::with_job_threads`, `local-ci run`) still wins. The default, `None`, is as before.

- `local_ci::source::sweep_private_repos()` (with `RepoSweepLimits` and `RepoSweep`): removes the private
  repositories of a store (`git/<key>.git`) that no published manifest names any more and that were not used
  for a given idle period, a bounded number per call (and optionally within a time) from a cursor. A
  repository stays when Git lists a `refs/local-ci/snapshots/`, `index/` or `base/` ref of a source whose
  manifest is in the store or cannot be told about, when its refs or modification times cannot be read, or
  when it holds a `refs/local-ci/` ref of a kind it does not know (`heads/*` and `bases/*` name no source). A
  repository that goes is renamed into the store's `tmp/` as `.git.tmp-<pid>-<n>` and listed in
  `RepoSweep::trash`, for the caller to delete after it lets captures in again. The caller keeps every capture
  and export of the store out for the call.

- `local_ci::source::verify_reused_objects_fully()`: the next capture of the process reads every object it
  reuses whole.

### Changed

- README: the library sections that had ended up after `## License` are
  moved next to the other library sections, and the notes on work in
  progress (verified scheduling source, verified Git dynamic execution,
  native execution ownership) are removed.

- `wire::JobSpec`, `wire::StepSpec` and `wire::WorkflowSpec` carry the container, the concurrency group, the
  expanded calls and frames and the dispatch inputs; a plan without them keeps its digest.

- A prune of the build cache, the node_modules cache or `actions/cache` leaves an entry that a restore of the
  node_modules cache is copying out of (with a warning), instead of moving it to the trash under the copy. The entry just
  saved is then kept, even when the cache is over its cap.

- A capture sets the modification time of the private repository it opens to now, so that the sweep counts
  the idle period from the last use.

- A staged capture no longer reads every object it finds in the store whole to verify it. An object read
  whole has its metadata (device, inode, size, modification and change time, mode) kept when it had not
  changed for at least 2 seconds before the read and no one else can write it; while that metadata holds and
  the record is under 24 hours old the object is reused without reading it, and any change is read whole at
  once. The records are also kept in `verified-objects` at the root of the store (a bounded cache of at most
  131,072 lines, written only when it changed), so the next process finds them.

- Workflow YAML is parsed with `serde_norway` instead of the deprecated
  `serde_yaml`, whose `unsafe-libyaml` parser is unmaintained
  (RUSTSEC-2024-0449). `serde_norway` is a fork of `serde_yaml` 0.9.34 on a
  maintained libyaml port, so parsing behaves the same. Library users: the
  YAML types in the public API (`matrix::yaml_to_json`,
  `wire::MatrixValue::{from_yaml, to_yaml}`, the `workflow` job and matrix
  fields) are now `serde_norway::Value`, a breaking change for code that
  passes `serde_yaml::Value`: the next release is a new minor version.

### Security

- Step output is masked on its way to the log: the GitHub token and values registered with `::add-mask::` never
  reach the log file, even while the step runs (before, the token was only replaced once the step was over).
  Registered values are also masked in the job's later steps and in its recorded errors.
- A job output that holds a value registered with `::add-mask::` is not passed on, as one holding the GitHub
  token is not.
- The output of a process a step leaves running for later steps is still read and masked into the step's log
  after the step ends, so the process does not get a broken pipe.

- `serde_json` 1.0.157 is the minimum (it fixes RUSTSEC-2026-0649, -0650 and
  -0659), and the lockfile no longer pins a yanked `serde`.

## [0.27.0] - 2026-12-11

### Added

- `artifact_io::upload_checked_to_scratch`: an upload into an area that does not outlive the step,
  whose files are not synced one by one (the receipt is still written last).
- `PortoolHook` and `ExecContext::set_portool_hook`: a host whose executable is the portool binary
  can run `sync` and `release` in-process; without a hook the binary is started as before. A hook
  release keeps the 5 second bound.

- `ObjectStore::put_files_checked`: `put_readers_checked` for files on the store's file system that
  are durable already. Each is read once to check its hash and size, then moved to its name in the
  store, without a second copy or sync of its bytes; one that cannot be moved is copied.
- `basis_bundle_name`: the file name `export_with_basis` gives the bundle of a source cut at some
  commits, so a caller that keeps bundles finds the one it wrote before.

- `PinnedExecution::with_job_threads(Option<usize>)` gives the jobs of a pinned run a thread share, as
  `local-ci run` does for its own jobs: the variables in `cpu::JOB_THREAD_ENV` (unless the caller,
  workflow, job or step sets them) and the weight of each step. The default, `None`, is as before.

- `CaptureOptions::checkout_of`: for the capture of a scratch checkout made from another repository (a
  commit captured as it is), that repository's common Git directory. Every such checkout of one
  repository then shares one private repository in the store (`git/<key>.git`), apart from the one of
  the worktree captures of it, so the history is copied in once instead of once per checkout; and LFS
  payloads are read, only read, from that directory's `lfs/objects`, so the checkout needs no copy of
  the LFS store. Submodules are captured as without it.

- `PinnedExecution::with_build_cache(Option<build_cache::Settings>)` lets a pinned run restore and save
  the `target/` of its Rust jobs, as `local-ci run` does. The default, `None`, is as before.

### Changed

- `download-artifact` reads and hashes each file once: the buffer checked against the receipt
  before anything is placed is the one written (up to 256 MiB held in all; a file past that is read
  and checked again when it is placed, as before).
- Files placed in the job's workspace by `download-artifact` are no longer synced to disk one by
  one; they are still written whole and renamed into place.

- `export_with_basis` asks Git a few questions for the basis of a bundle instead of one per ref, per
  entry of `have` and per (tip, entry) pair (hundreds of processes for 64 entries): the tips in one
  `rev-parse`, which entries are commits in one `cat-file --batch-check`, which entries lie above each
  tip in one `rev-list --ancestry-path` per tip, and the parents of the covered tips in one `rev-list`.
  An answer that is not understood falls back to the questions one by one, so results and errors are
  unchanged.
- A bundle is synced before it gets its name, so a power cut never leaves a short file under the name
  of a whole one.

- `StepRequest` has a new field, `weight`: the weight the step would be given with
  `task-traffic-controller exec --weight` (the job's thread share), or `None`. A step executor passes
  it on to its own admission control.
  This is a breaking change for external code: because the field is public, every struct literal of
  `StepRequest` outside this crate must add `weight` (`None` keeps the old behaviour) to keep compiling.

- The export of a source finds the private repository that holds its snapshot ref by asking Git only
  of those whose files name the ref (a loose ref, or a ref line of `packed-refs`), normally one. Before,
  it ran `git rev-parse` in every private repository of the store, one after the other, until one
  answered. A ref store that is not files (reftable) is still found: the others are asked when none of
  the named ones holds the ref.
- A durable staged capture no longer syncs the staged copy of an object the store has already: the
  install reads the store's copy whole and reuses it, as before, and syncs the staged bytes before it
  links them only when the store's copy is gone by then. A capture whose files are all in the store no
  longer pays one full sync per file. The directories of reused objects are still synced before the
  manifest is linked, since whoever linked such an object may not have synced its directory.
- A capture no longer looks at the stat of every file a third time after it read them: the second look
  of the working tree compares those stats already.

- Saves of one build-cache key from several threads or processes take turns (a lock per key, removed
  when the writer is done): the one that waits finds the entry and copies nothing, where each used to
  copy `target/` and lose the rename.
- Restores of `actions/cache` take locks named by the paths they write, with the directories above
  them shared, so `~/.npm` and `~/.cargo` no longer wait for each other on the home directory, while
  a restore into a directory and one into a place inside it still take turns. The lock files of
  restores that are over are removed by the next restore (those nobody holds; a lock checks, once it
  has the lock, that its file is still at its path), so one per path ever restored to no longer piles up.
- On macOS the build cache and `actions/cache` clone a tree to a name that is not there with one
  `clonefile(2)` call instead of starting `cp -c -pR`; a name that exists, or a clone that fails,
  goes on to `cp` as before.
- Verifying a materialized workspace (`verify_materialized_from` / `verify_materialized_except`, and
  so `PinnedExecution::verify_workspace` and `verify_workspace_with_overlay`) hashes its files on up to
  `available_parallelism` threads, each reading in a stream with one buffer, instead of reading each
  file whole on one thread. Every file is still read and hashed in full when the workspace is bound.
  Each is opened without following a link and must be the (device, inode) the scan found, so a file
  swapped for a link or another file after the scan is refused; an interrupted `read` is read again.

### Fixed

- Two captures that make the same private repository at once no longer fail with `git init: ... File
  exists`: the repository is made under a temporary name and renamed into place. A capture that loses
  the lock of a ref to another capture of the same commit or source takes the ref when it already has
  the value its name fixes, and tries once more when it does not.

## [0.26.5] - 2026-12-09

### Added

- `source::SourceSnapshot` has a new `changed_files`: the files the captured content changes since its merge base with the recorded `origin_base`, for `PinnedPlanOptions::changed_files`. `None` when unknown (no `origin_base`, no common history, a directory capture). It is not part of the manifest, so source ids are unchanged.

## [0.26.4] - 2026-12-08

### Changed

- The build cache keeps much less: out of each profile's `deps` and `.fingerprint` go the workspace's own crates (the root package and the members of `Cargo.toml`), the test binaries and other executables in `deps`, and `*.dSYM`, as `Swatinem/rust-cache` does. The next job builds the workspace again anyway; the dependencies, their proc-macros and `build/` stay, and stay Fresh. With the layout of cargo 1.100, which has everything in `build/<package>/`, the directories of the workspace's packages go. The cap only counts what is kept, so a `target/` over the cap whose dependencies fit is now saved. Entries of the earlier layout are not used again and go by the size cap.
- The build cache keeps only the newest 2 entries (by last use) of one repository, OS, job and matrix entry, and the `actions/cache` entries keep only the newest 2 of one key family (the keys of one repository, OS and `path` list that differ only by their last hash). The older go as soon as a new one is saved. `LOCAL_CI_BUILD_CACHE_GENERATIONS` and `LOCAL_CI_ACTIONS_CACHE_GENERATIONS` change the count (`0` keeps them all).
- The default caps are 8 GiB for the build cache (was 50) and 4 GiB for `actions/cache` (was 10). `LOCAL_CI_BUILD_CACHE_MAX_GB` and `LOCAL_CI_ACTIONS_CACHE_MAX_GB` still set them.

- `exec::Workspace` has a new `shared_locks` directory for the locks that hold across every run and attempt of the machine: the fixed host port locks. They used the parent of `lock_file`, which a host that gives each attempt its own `lock_file` (belt) turned into a per-attempt directory. `local-ci run` passes `cache/locks`, the directory they were in, so its behavior is unchanged. The `--containers` slots stay beside `lock_file`.
- `exec::Workspace` has a new `repository_lock`: the repository lock, when it is not `lock_file`. A host that gives each attempt its own `lock_file` names one shared by every attempt of the repository. `None` (what `local-ci run` passes) keeps `lock_file`.
- Waiting for the repository lock stops when the run is cancelled, as waiting for a container slot or a host port does.
- A worker receipt written before these fields restores a workspace whose `shared_locks` is the directory of `lock_file` and that has no `repository_lock`.

### Fixed

- A failed docker control command no longer loses its cause when the stderr line is long (for example `Bind for 127.0.0.1:3307 failed: port is already allocated` after a 64-digit container id): the line is cut in the middle, keeping its start and end, instead of being withheld whole. A long line is still withheld whole when it holds something shaped like a secret (a JWT, base64, a key) other than a hex id or a `local-ci-` container name, and so is any line with a secret word (now also `pass`, `pwd`, `private_key`, `access_key`, `cookie`, `session`).
- A value given to the command is now also hidden when the daemon echoes it quoted (`\"`, `\\`, `\n`) or percent-encoded. A URL whose credentials hold a `/` (`mysql://u:pa/ss@host`) and a scheme-less DSN (`user:pass@tcp(host)/db`) are withheld too.
- Hardened the hiding further: only a 12- or 64-digit hex run (a docker id) is exempt from the long-line secret check (a 32- or 40-digit hex key is withheld), the check runs after the values the command was given are hidden (so its own container name no longer needs an exemption, and the `local-ci-` one is gone), the JSON `\uXXXX`, `+`-for-space and lower-case percent-encoded forms of a given value are hidden, and a line of any length with a JWT or a token of a well-known prefix (`ghp_`, `github_pat_`, `glpat-`, `xox?-`, `AKIA`, `ASIA`, `sk-`) is withheld. Known limit: a secret split by separators into pieces of 20 characters or fewer, with no secret word, known prefix or given value near it, is still shown.

## [0.26.3] - 2026-12-07

### Added

- `ObjectStore::put_readers_checked` stores several readers as objects and makes them durable together: each is written and checked to a temporary file, all are synced (on macOS, one full sync flushes the drive's cache for the group), and only then renamed into place.
  A process killed part-way leaves up to one `.obj.tmp-<pid>-<n>` file per reader in the store's `tmp/` for the caller to sweep; a failure while renaming removes the temporary file of the object it was on.

## [0.26.2] - 2026-12-07

### Changed

- When a docker control command fails, the error now carries up to three lines of its stderr, for example `Error response from daemon: ... port is already allocated`. The first line that may hold a secret (`password`, `token`, `auth`, `secret`, `credential`, `bearer`, an API-key word, `private key`, `begin`, a URL with credentials or with a `?key=value` query) is withheld together with everything after it, since a secret can run over several lines. A line longer than 200 characters is withheld whole rather than cut. Every value the command was given (`-e`, `--env`, the words of a service's `options:`, the lines of a multi-line value) is hidden where it stands, also when two of them overlap. Starting or pulling a service image names the service in the error (`start service <id>`, `pull <image> for service <id>`).

### Fixed

- Jobs whose `services:` publish the same fixed host port (a port the steps do not reference as `job.services.<id>.ports[...]`) no longer fail at `docker run` when they run at once on one machine: each takes a lock on the host port, keeps it until its service containers are removed, and the later job waits (printing `waiting for host port N held by another job`). Ports are not renumbered.

## [0.26.1] - 2026-12-07

### Fixed

- `actions/cache` and `setup-*` `cache:` restores no longer fail with `cp: ... clonefile failed: File exists` when jobs restore into the same directory (such as `~/.npm`) at once: restores into one directory now take turns, and what is there is overwritten as GitHub's restore does.
- A failed restore's note keeps the first three lines of `cp`'s message and a count of the rest, not all of it (it was close to 1 MB).

- A step result whose note is longer than the 64 KiB a reader accepts is now cut to that limit (at a character boundary, marked `[note truncated]`) when it is written, so the result stays readable. Readers still refuse longer notes.

## [0.26.0] - 2026-12-06

### Added

- `expr::static_matrix_condition` decides an `if:` that reads only `matrix.<key>` of a key the matrix holds, literals, `==`, `!=`, `&&`, `||`, `!` and parentheses, and answers nothing for any other condition.
- `expr::depends_on_matrix_only` tells whether an `if:` is of that form for any key and some matrix value changes its result, for a matrix whose values are not known yet; `expr::constant_matrix_condition` gives the value of one that no matrix value changes (`false`, `matrix.x == 'a' && false`).

## [0.25.0] - 2026-12-06

### Added

- Add `source::materialize_onto` (and `source::LaidSource`): make an existing directory, usually a fresh checkout of the source's commit, hold the captured bytes without unpacking the whole source first. An entry that already has the captured kind, mode, size and SHA-256 (read in one pass with one buffer) is left untouched; any other is removed and written from the store after its hash and size are checked, never through a link. A directory where a file or link belongs, and a link or file above an entry, are errors; extra files stay; submodule directories that exist are accepted and filled from their own manifests.

### Fixed

- Tests: the traffic-controller pipe test finds the tool through `BELT_TEST_EMBEDDED_TOOLS` and `PATH` and fails when `BELT_REQUIRE_TTC_CLI=1` and none is found; the Docker service test fails instead of skipping when `BELT_REQUIRE_DOCKER=1`.

## [0.24.1] - 2026-12-05

- The npm wrapper in `tools/bin` no longer runs a version-manager shim (an `npm` in a directory named `shims`: mise, asdf, rbenv-style; an install under some `shims/` ancestor is an ordinary one). When the first `npm` on PATH is one, its `node -p process.execPath` is asked at the workspace root with the run's own environment, once per run (frozen plan), PATH and shim directory, a failure included, and the `npm` beside that node is run. That directory goes on the npm's PATH right after the wrapper's directory (matched as a file, so another spelling counts too), or first when PATH does not have it, so the `node` it starts is the real one and an `npm` it starts still meets the wrapper. Before, a step that ran npm under another HOME (a test with a fake `HOME`) made the shim find no configuration and fall back to the next `npm` on PATH, the wrapper, and fail with mise's "shim fallback recursion detected". When the shim cannot be resolved it is still run, with the wrapper's directory taken out of its PATH, so its fallback cannot come back to the wrapper. The paths are written into the wrapper in single quotes, so a quote, `$` or backtick in them is kept as it is. Resolving once at the workspace root means a subdirectory with a node version of its own gets the root's npm, as with `setup-node`.

## [0.24.0] - 2026-12-04

- Add `source::SourceManifest::origin_base` (`OriginBase { branch, commit, default }`) and `CaptureOptions::origin_base`. A capture of a repository given a branch records the commit of the submitter's `refs/remotes/origin/<branch>` (exactly that ref: a local branch of the name is not used; nothing when the ref is not there) and whether `refs/remotes/origin/HEAD` names it. A tip that the history of HEAD does not hold is copied into the private repository (`refs/local-ci/bases/<commit>`), and an export carries it under `refs/local-ci/base/<source>`; the import takes that ref only at the commit the manifest names, checks that the commit is in the clone afterwards, and `remove_imported_refs` drops it. The export and the import refuse a branch outside `[A-Za-z0-9._/-]` (or with `..`, an empty or dot-led component, a leading `-`, a trailing `.lock`, more than 255 bytes), a commit that is not 40 lowercase hex digits, and an origin base on a source without a commit. The field is left out of the JSON when `None`, so the digest and source id of a manifest without it are unchanged; a manifest with it does not verify on an older local-ci. A caller that builds a `SourceManifest` or `CaptureOptions` must set the field (`None` keeps the behavior so far).
- On macOS, every `run:` step gets `UV_PROCESS_TITLE_USE_LAUNCH_SERVICES=0` (a value already set stays) and `--require "<tools>/node/process-title.cjs"` appended to its `NODE_OPTIONS`. The preload keeps `process.title` in JavaScript, so node no longer aborts now and then (SIGABRT, exit 134) in libuv's LaunchServices calls when npm sets the title (libuv #5300). Remove it once node bundles libuv #5370.
- Add `source::CaptureOptions::exclude_paths`: files to leave out by their exact path (the bytes of a repository-root relative path, or directory relative for a directory capture), tracked or not, as `exclude` does for globs. No character is special, so a name with `\`, `*`, `[` or bytes that are not UTF-8 is left out exactly, and nothing else with it. A directory leaves its content out. It is not part of the manifest. A caller that builds a `CaptureOptions` without `..Default::default()` must set the field (`Vec::new()` keeps the behavior so far); this is why the version is a minor one.

## [0.23.0] - 2026-12-03

- Add `exec::Opts::container_labels`: labels (`key`, `value`) added to every service container a run starts, after `local-ci=1`. A host that runs tasks for others marks its containers with them, so it can find and remove the containers of a run whose process was killed. The command line passes none, so its containers, the frozen plan and the result wire are unchanged. A caller that builds an `Opts` must set the field (`Vec::new()` keeps the behavior so far); this is why the version is a minor one.

## [0.22.0] - 2026-12-03

- Add `source::Staging::durable`. `false` skips the sync of each staged file and of the directories of the install, for a source store that is thrown away with the process (a plan draft). A sync costs milliseconds per object (a full flush on macOS), minutes for a large source. `true` is the behavior so far; a caller that builds a `Staging` must set the field.

## [0.21.0] - 2026-12-02

- Run `actions/cache`, `actions/cache/restore` and `actions/cache/save` for real, as GitHub's action does, instead of skipping them. Each job runs in a worktree of its own, so what a tool keeps between runs (tsc's incremental data, Prettier's, Next.js's and jest's caches in a Node.js monorepo, `~/.npm`) was cold every time. A job restores the entry for `key` (`cache-hit` is `true`), else the most recently created entry whose key starts with one of `restore-keys`, tried in order (`cache-hit` is `false`, `cache-matched-key` is its key), else nothing. `cache-hit`, `cache-matched-key` and `cache-primary-key` are in `steps.<id>.outputs`. `fail-on-cache-miss` fails the job when nothing matches and `lookup-only` only looks. A job that passed saves its `path` when it ends, unless `key` was restored exactly; an entry is never overwritten. `actions/cache/save` saves where it stands.
- An entry belongs to one repository, one OS and architecture, and one `path` list, so another repository never gets it. A `path` may be inside the workspace or inside the home directory (`~`), with globs and `!` lines (a `!` also cuts what it matches inside a directory another line names, as on GitHub); a path with `..`, or outside both, is not saved, and a path that is or lies under a link is neither saved nor written through. A restore merges over what exists and deletes nothing. Entries are in `<cache dir>/actions/`, under a cap of 10 GB of their own (`LOCAL_CI_ACTIONS_CACHE_MAX_GB`; `0` turns the cache off) and least recently used first; `LOCAL_CI_NO_ACTIONS_CACHE=1` turns it off. `local-ci cache status` lists them and `local-ci cache prune --build` removes them with the build cache. `*/rust-cache` is still skipped: the build cache does its job. A library caller turns the cache on with `Runner::actions_cache`, and for pinned execution with the new `PinnedExecution::with_actions_cache(Option<action_cache::Settings>)` (`Opts` is unchanged); without either the steps are skipped as before.
- `hashFiles()` is evaluated in the `with:` of a cache step as GitHub does: the files of the workspace the patterns match (`!` removes), in path order, the SHA-256 of their SHA-256 digests, empty when none match. It was always empty. Elsewhere in a workflow it is still empty.
- Add `exec::StepTime` (`prepare_secs`, `wait_queue_secs`) and a field `time: Option<StepTime>` on `exec::StepResult` and on the step of the task result wire (`result_wire`). A shell step now records how long it took to prepare and how long it waited in the executor's queue, so a coordinator can tell waiting from running. The field is optional in the JSON (`default`, left out when `None`), so an older result still reads; a caller that builds a `StepResult` itself must set it (`None` is fine). This is why the version is a minor one.
- Add `demand::DemandPlanner`, which decodes the frozen plan and its hoisted setup once and answers `recipe`, `demand`, `worker_demand` and `skipped_on` for any number of tasks. `demand::plan_task_demand` is unchanged and uses it. `worker_demand` leaves out the steps that cannot run on this worker: a step whose leading `runner.os` guard is false here, and a step that only installs system packages (for example `apt-get`), which the executor never runs. A placement forecast no longer counts them.
- Add `source::ObjectStore::put_reader_checked`, which hands the content hash and size to a callback while the object is still a private file. A rejected object is never published or staged, so a caller that knows the expected hash can refuse a wrong or truncated blob before it becomes visible. `put_reader` is unchanged and calls it with a check that accepts everything. A duplicate object that is validated and discarded is no longer flushed to disk first.
- A native step that finishes within milliseconds is noticed at once. The poll interval starts at 5 ms and doubles up to the old 200 ms, so a long command and an admission wait poll as before. Before, every step took at least one 200 ms sleep.
- Canonical JSON for digests (frozen plan, config, source and receipt digests) sorts the value in place instead of rebuilding the tree. The output is the same string, so no digest changes.

## [0.20.1] - 2026-11-28

- Writing a private worker receipt waits for the receipt writer lock instead of failing at once with `Resource temporarily unavailable` (EAGAIN). A process forked on another thread shares the lock's open file description until it execs, so a second write could fail while nothing was wrong. Holders are brief, so the write now blocks.

## [0.20.0] - 2026-11-24

- Add `source::GitOptions` and `source::import_objects_with`, `import_objects_for_with` and `remove_imported_refs_with`, for a caller that holds a lock of its own around these calls. `GitOptions::new().hermetic()` runs Git without the context's `GIT_*` variables (an inherited `GIT_DIR` no longer points Git at another repository), without system or global configuration (`GIT_CONFIG_NOSYSTEM=1`, `GIT_CONFIG_GLOBAL=/dev/null`), without hooks (`core.hooksPath=/dev/null`), and with `GIT_CEILING_DIRECTORIES` at the clone's parent. `.deadline(at)` bounds each Git process. Under these functions each Git process runs in a process group of its own and is ended on the deadline or when the context's `cancel` handle is cancelled: SIGTERM to that group, SIGKILL after two seconds, then it is reaped, and the call fails. No other process or group is signalled. The existing functions are unchanged.
- The fetch of an import (`import_objects`, `import_objects_for` and the new ones) passes `-c gc.auto=0 -c maintenance.auto=false`. An auto gc could detach and go on packing refs in the clone after the import returned, outside any lock the caller held.
- The capture's own writes into the private repository, the fetch of HEAD's history and the unpack of staged blobs, pass `-c gc.auto=0 -c maintenance.auto=false` too.
- A staged capture releases the `flock` on its scratch directory explicitly when it ends. Closing the descriptor alone left the directory locked while a child that any thread of the process had forked in the meantime was still between fork and exec, so the next capture in the same directory could be refused as "in use by another capture".

## [0.19.0] - 2026-11-23

- Add opt-in staged publication of a capture for the library. `source::capture_source_staged` and `capture_directory_staged` take a `Staging { scratch_dir, before_install }`, write every new file of the source store (objects, manifests, secret bundle, temporary files) under `scratch_dir` on the store's file system, and install them only after the capture is stable: `before_install` sees the full list once, and each file is installed by a link that never replaces; an existing destination is verified in full and reused, different content is an error. `StagedSnapshot` says which destinations were installed and which reused. An unstable attempt leaves nothing in the store. An install that stops part-way returns a `StagedInstallError` (downcastable) with the destinations it installed and reused, and undoes nothing. The objects and the secret bundle are synced to disk before the manifests are linked. One scratch directory serves one capture at a time (a capture holds a `flock` on it; a second one is refused). The existing entry points and `CaptureOptions` are unchanged; the private Git repository under `git/` and a secret bundle at `CaptureOptions::secret_bundle` are not staged (the caller's path is written before `before_install` and removed if the capture fails).
- The HMAC of a secret file stays over the path and the content. The bundle's mode is the constant 0600, not read from the file, so a `chmod` changes neither the source id nor the bundle; nothing changes for existing stores.

## [0.18.5] - 2026-11-23

- Record in each build cache entry what made its key. Beside the marker, an entry now holds `.local-ci-inputs.json` with the SHA-256 of each part of the key (schema, toolchain, OS, job, each lock, each build-affecting variable by name, each config file, the matrix), never the values, which can hold secrets. When a run saves an entry that an earlier run could have reused, two such files show which input made the keys differ. The file is for reading only: listing, pruning and restoring ignore it, an entry without it is as good, and it is not copied into `target/`. The key itself is unchanged.
- Raise the default cap of the build cache from 20 GB to 50 GB. An entry for a mid-sized Rust workspace is 2 to 3 GB and one run of such a workspace needs about eight of them (test legs, an MSRV job, mutation shards), so the old cap was the whole of what one run needed and the entries were evicted by the run that needed them and saved again on the next. `LOCAL_CI_BUILD_CACHE_MAX_GB` still sets the cap.

## [0.18.4] - 2026-11-23

- Fix the build cache's entries never being deleted from the trash. An entry that the cache evicts, or a temporary one it gives up, is moved to `<cache>/trash`, but the trash was emptied only of the names a worktree gets there, so neither a run nor `local-ci cache prune` deleted them and they piled up (on one machine to over a hundred GB). They are now deleted like the rest, and what is already there goes at the start of the next run. Nothing else in the trash is touched.
- Expire the reusable results of every worktree, not only the one being run. A run removed the results older than a day only for its own worktree, so those of a worktree that was gone stayed for good. A run now removes them for every worktree, and the directory of one that saved nothing for a day. The first run after the upgrade removes what has piled up.
- Keep only the last run of each worktree under `runs/`, instead of the last 20, and drop the runs of a worktree that is gone. Only `local-ci status` reads a run, the one `last` names; reusing a result does not read earlier runs. A run records its worktree's path to tell when it is gone; a run directory without `result.json` is left for a day, as another run may still be writing it, and the runs an earlier version recorded no path for go once unused for a week.

## [0.18.3] - 2026-11-18

- Fix a step's clock starting while it still waited for task-traffic-controller, so that a step that runs for seconds timed out with only the controller's "waiting" lines in its log (`timed out after 599s (what was left of the job's 10 min)`). The log was read up to its end, and task-traffic-controller writes a line and its newline apart: a read that came between them left a bare newline for the next one, and that blank line was taken for the command's output. A line is now read again from its start until it is finished, and a line not finished yet is the command's output unless it is, or may still become, one of task-traffic-controller's (so a progress line with no newline still starts the clock). A job's `timeout-minutes` still counts only the running of its setup and steps, as since 0.17.2.
- For distributed step executors (library API, additive): an optional synchronous artifact action hook, whose default still uses the local artifact store; per-test shard timings kept in receipts; and a check of the runner's version at the shard step before dispatch. `local-ci run` is unchanged.

## [0.18.2] - 2026-11-17

- Post the `local-ci` commit status only when origin is on github.com, or on the host named by `GH_HOST`. Before, `owner/name` was taken from any origin URL, so a GitLab, GitHub Enterprise or local-path origin could post to an unrelated repository on github.com. Any other origin is skipped with the reason, not a failure of the run.
- A failed status post says "not on GitHub yet" only for GitHub's "No commit found" reply. Any other HTTP 422 is reported as a `gh api` error with its first line.

## [0.18.1] - 2026-11-17

- Fix the driver refusing to release a claim for want of state capacity. `Input::Fence` and `Input::AbortBeforeExecution` were refused with `DriverStorageError` when the jobs they made ready (each with a copy of the outputs it needs) did not fit the driver's bounded state, so the claim kept its permit and the host could not end it. Such a release now commits like a settlement that does not fit: the claim is released with its host failure, `infrastructure_failure()` is `DriverCapacity`, the tasks nobody claimed are `InfrastructureBlocked` and nothing more is made ready. A release that fits is decided exactly as before, so the records of a 0.18.0 journal replay unchanged and `DRIVER_VERSION` stays 8; a journal that holds such a release cannot be replayed by 0.18.0, which refuses that record.
- The driver refuses a plan that holds a task named where the members of a dynamic matrix are named (`<the id of the matrix job's task>#...`), with `task id is reserved for the members of a dynamic matrix`, when it is built. The planner takes any key of `jobs:` as a job id, so a job `build#0` beside a job `build` whose matrix is an expression made such a plan; the matrix job then failed in the middle of the run. GitHub does not accept `#` in a job id, so no workflow that runs there is affected. A journal that 0.18.0 wrote for such a plan cannot be loaded again: the plan itself is refused.
- Add `requested_at_ms`, `started_at_ms` and `finished_at_ms` (UNIX epoch milliseconds) to a job's `time`, so that a reader can tell whether a job was slow because it waited or because it ran long, and line jobs up against other runs and the task-traffic-controller ledger. Additive: a result without them still reads (as 0); the human report is unchanged.

## [0.18.0] - 2026-11-17

- Add `local_ci::driver::Driver`, a host-neutral state machine that advances a run over a frozen plan: the order of the job graph, the members of a matrix (static, or named by another job's output and derived from verified source), `max-parallel`, `fail-fast`, matrix and shard joins, and run cancellation. A host proposes each input, stores the returned `Transition`, then applies it; replaying the stored records gives the same state. The driver keeps its state within a fixed size and settles a result it cannot hold as a typed infrastructure failure, never as invented outputs. See "Driving a run from another host" in the README and `tests/driver_host.rs`.
- A claimed task holds a permit until its real result (`Input::Settle`), a host abort before dispatch (`Input::AbortBeforeExecution`), or a host fence (`Input::Fence`). A fence releases a claim whose worker will not answer, fails the job with no outputs, and makes the driver refuse a result that arrives later under that token. A cancel request or its acknowledgement never releases a permit.
- The Runner and the driver evaluate a job (`if:`, the matrix, names) with the same code. The Runner alone decides which legs of another OS a leg of the host's OS stands in for; what `local-ci run` does is unchanged.
- Add `execute_git_dispatch` and `source_execute::execute_pinned_dispatch`, which run one member of a dynamic matrix after deriving its dispatch again from verified source, and `source_execute::git_evaluation_source`, which reads the scheduling facts of a plan from its exact commit with bounded reads.
- Planning from Git keeps the exact bytes of a workflow (the trailing newline of a block scalar is no longer trimmed), needs a Git with `--no-lazy-fetch`, and reads at most 4096 workflows and 4 MiB of them. A plan frozen by an earlier version from a workflow that ends in a block scalar has to be frozen again.
- Native steps stay owned until their matrix entry ends, and are drained before the entry's services and Compose projects are removed. A Compose project named by `COMPOSE_PROJECT_NAME` from outside, or by a script local-ci did not rewrite, is no longer brought down by cleanup. A container is removed by the full id its creation returned.
- Add `PinnedExecution::verify_workspace_with_overlay`, which binds a workspace the host has already put files into. The host declares the paths (`WorkspaceOverlay`: files or directories, and secret files the manifest declares); they and what lies below them are left out, every other byte must match the captured source, and the bound workspace lists what was left out (`PinnedWorkspace::unverified_paths`). A declared path that is not a normalized relative path, is or leads through a symbolic link, or touches a submodule is refused. `verify_workspace` is unchanged.
- Timing floats keep their exact bits across a receipt replay (`serde_json`'s `float_roundtrip`).
- Not in this version: `local-ci run` does not schedule through the driver yet; retrying a shard under a new attempt and moving artifacts between workers remain the host's work, with no driver API.

## [0.17.2] - 2026-11-17

- Fix a job's `timeout-minutes` (and `--job-timeout`) being used up by its steps waiting for task-traffic-controller. The time left for a step was the job's limit minus the wall-clock time since the job started, so on a busy machine the steps of a job could wait longer than the job may run, and the next step was started with nothing left and stopped at once (`timed out after 0s`, no output). The time left is now the limit minus the time since the job started without the waits for task-traffic-controller (the job's `work_secs`); a job whose setup and steps really run for longer than its limit times out as before.
- A step that is stopped at the job's limit, not at its own `timeout-minutes`, says so: `timed out after 4.0s (what was left of the job's 0.1 min)` (under 10 seconds the figure has a decimal).
- A step that would start when the job's time is used up (a step with `if: always()` or `if: failure()` after the one that timed out) is no longer started with a timeout of 0 seconds, where it ran only if it was over within a fraction of a second. It is not started, and reported as `not started: the job timed out (0.1 min)`.

## [0.17.1] - 2026-11-16

- Fix worktree registrations left in the repository when the checkout a run was started from (a linked worktree) is removed while the run goes on. The run ran `git worktree prune` in that checkout, which failed once it was gone, and the failure was not reported; the files were deleted, so nothing in the cache said whose the registration was and `local-ci cache prune` could not drop it. A run now unregisters each worktree in the repository the worktree itself is registered in.
- `local-ci cache prune`, run in a repository, also drops the registrations there of local-ci worktrees under the cache directory whose files are gone (left by an earlier version, or by a run killed between deleting and unregistering), and says how many. Locked registrations are left alone; like a run, it does so with `git worktree prune`.

## [0.17.0] - 2026-11-16

- Do not run the same job twice on one machine. The legs of a matrix job that differ only in an OS label (`os: [ubuntu-latest, macos-latest]`) run the same steps on the host, so when one leg is of the host's OS family (`ubuntu-*` and `linux` are Linux, `macos-*` is macOS, `windows-*` is Windows) only that leg runs. The others are listed under `not covered` with the reason (`runs-on ubuntu-latest: Linux is not reproduced on this macOS host; the same steps ran as test (macos-latest)`); they are neither a pass nor a failure, so the run is `incomplete`. Legs are twins only when their other matrix values are equal and nothing the job evaluates reads the differing value. `needs.<id>.result` and the outputs of the matrix job are those of the legs that ran. Self-hosted and unknown labels are run as before.
- A job whose `runs-on` names another OS and that has no twin runs on the host as before, and says so: the summary line has `[ran on macOS, not Linux (runs-on ubuntu-latest)]` and `result.json` has the optional `os_note` on the job (`JobResult`, `WireJobResult`).
- Add `--all-os-legs` (or `LOCAL_CI_ALL_OS_LEGS=1`) to run every leg anyway; `RunOptions::all_os_legs`, `exec::Opts::all_os_legs` (library). A cached result of a run without it is not reused by one with it.
- `Job` (and the wire `JobSpec`) has an optional `runs_on`, left out of the serialized plan when absent; plans made before still verify.
- Library (breaking for code that builds these structs with a literal or an exhaustive pattern): new fields `Job::runs_on`, `Job::job_exprs` (the job-level expressions that twin detection reads), `JobSpec::runs_on` and `JobSpec::job_exprs` (wire; left out of the serialized plan when empty), `JobResult::os_note`, `WireJobResult::os_note`, `RunOptions::all_os_legs`, `exec::Opts::all_os_legs`; new `cache::Inputs::with_all_os_legs`. New public module `os_legs`.
- Tests: the Node sharding example installs its dependencies on demand (`npm ci` when `node_modules` is missing or stale) instead of failing, and a listing failure says why.

## [0.16.0] - 2026-11-16

- Add a build cache for Rust jobs. A job whose checkout has a `Cargo.toml` and `Cargo.lock` at its root gets the `target/` of an earlier passing job with the same key (toolchain, OS, the root `Cargo.lock`, workflow and job, build-affecting variables) cloned into its worktree before its first step, so its dependencies are not built again; a job that passes saves what cargo owns in its `target/` (`deps`, `build`, `.fingerprint` of each profile directory; nothing else) when the key has no entry. The key also holds `.cargo/config.toml`, `rust-toolchain.toml`, the evaluated environment and the matrix values. The toolchain is asked within 20 s and without installing anything; if that fails the job goes without the cache. Entries are immutable, written under a temporary name (held by a lock) and renamed, and deleted only by moving them to the trash. The cache is capped at 20 GB (`LOCAL_CI_BUILD_CACHE_MAX_GB`, `0` turns it off), least recently used first, temporary entries counted, and an entry that alone is over the cap is not kept. Off with `--no-build-cache` or `LOCAL_CI_NO_BUILD_CACHE=1`; `local-ci cache status` lists it and `local-ci cache prune --build` empties it. The summary says `build cache  restored 2 · saved 1`, and `result.json` has an optional `build_cache` on the job. See "The build cache for Rust jobs" in the README.
- `Runner::build_cache` (library) turns it on, `RunOptions` has `no_build_cache`, `JobResult` and `WireJobResult` have an optional `build_cache`.

## [0.15.0] - 2026-11-16

- Jobs that run at once divide the CPU between them instead of each using every core. Each job gets a share of the budget (task-traffic-controller's budget, or the logical cores without it), by default 4 threads or more with task-traffic-controller. Its steps get the share as `CARGO_BUILD_JOBS`, `NEXTEST_TEST_THREADS` and `RUST_TEST_THREADS` (each only when it is not set already) and ask task-traffic-controller for it as their weight (`exec --weight <share>`). `--parallel <n>` divides the budget between `n` jobs. A run whose jobs run one at a time is unchanged. The entries of a matrix that run together divide the budget even under `--parallel 1`; those of an exclusive job that holds the repository lock do not count as together. An empty `CARGO_BUILD_JOBS` (or the other two) counts as not set. When task-traffic-controller's budget cannot be read (`inspect` fails or has no budget), no share is given and a warning says so. The summary says how the CPU was divided, and `result.json` has it as `cpu`. See "The CPU share of a job" in the README.
- Document running `local-ci` under task-traffic-controller: it needs 0.9 or later (a nested `exec` is gated there), and the outer command should have a small weight (`task-traffic-controller exec --weight 1 -- local-ci run`).
- `Runner::job_threads` (library) sets the share; `RunResult` has a `cpu` field, and `WireRunResult` carries it (left out when none). `execute_plan` does not work out a share.

## [0.14.0] - 2026-11-15

- Stop leaking worktrees in the cache directory. A run now also removes its worktrees, copies and tools directory when it is stopped with `SIGTERM` or `SIGHUP` (before, only Ctrl-C was handled, and only once the checkout was made) or when it panics. Each run holds a lock on `wt/.owner-<pid>`, and every run starts by removing the entries whose owner is gone (killed, crashed), dropping their `git worktree` registration and deleting what earlier deletions left in `trash/`. Entries of a live run are never touched; age is not used.
- A run stopped with `SIGTERM` or `SIGHUP` cleans up and then ends by that signal, so whoever waits for it sees the signal and not an exit code. Ctrl-C still exits with 130. A signal that was ignored when local-ci started (`nohup local-ci run …`) stays ignored.
- Deletions run in their own process group, so stopping local-ci's group no longer stops them halfway, and a tree with read-only directories is deleted too. The tools directory is deleted in the background like the worktrees. Only names local-ci gave are deleted from `trash/`; anything else there is left alone.
- Add `local-ci cache status` and `local-ci cache prune [--kept] [--legacy]`.
- Worktrees kept with `--keep` are marked as kept, each with a mark of its own (`wt/.kept-<entry>`), and stay until `local-ci cache prune --kept`. The mark is written when the run ends: a run with `--keep` that is killed before that is treated like any killed run, and its worktrees are removed by the next run.
- Worktrees left by an earlier version have no owner file, and no run removes them: they may have been kept with `--keep`. A run that finds some says how many, `local-ci cache status` counts them apart, and `local-ci cache prune --legacy` removes those whose pid no process has.
- `LOCAL_CI_HOME` must be an absolute path; an empty or relative one is refused. `ExecContext::cache_dir` returns a `Result` for that reason.
- A run fails at its start when another live process with the same pid holds its owner file: the cache directory is then shared between pid namespaces (containers that mount it, a network file system), which is not supported. Give each its own `LOCAL_CI_HOME`.
- `Observer::executing` is now called before the worktree is created (it was called after the checkout), so a signal during the checkout is handled. An observer that took the call to mean that the worktree exists has to stop doing so.

## [0.13.0] - 2026-11-14

- Execute frozen tasks from verified captured workspaces with source-aware Git HEAD/index checks and recursive submodule payload verification.
- Isolate concurrent captured invocations, matrix workspaces, scripts and Compose resources while preserving setup state across task execution and trusted worker recovery.
- Bind worker workspace receipts to immutable source, plan, accepted attempt and root identity in private worker state.
- Read only verified planning inputs when building captured plans; verify all execution payloads at materialization instead of repeatedly copying source trees.

## [0.12.1] - 2026-11-14

- Bound internal Docker probes, control and cleanup commands by time and output size. Only successful, validated project queries can trigger cleanup; timeout or invalid output leaves an explicit cleanup-incomplete warning. Owned helper processes are terminated and reaped. Read-only Compose cleanup queries have a 5-second budget; cleanup actions retain their 30-second budget.
- Preserve test outcomes, step counts and existing notes when cleanup is unavailable, including on hosts without Docker. Keep failed-step details visible alongside warnings.
- Remove global orphan-container scanning at startup; cleanup acts only on resources tracked by the current run.
- Isolate executor test fixtures from the host Docker CLI.

## [0.12.0] - 2026-11-14

- Add `build_frozen_plan_from_source` for verified captured inputs, including
  non-Git directories, without recapture, commands, network access or secret
  restoration. Required but unavailable event metadata produces typed static
  errors. Submodule inputs are explicitly unsupported.
- Breaking library change: `SourceRef.execution_commit` and `base` are
  `Option<String>`. Captured plans use schema 7 with pinned provenance;
  ordinary Git plans keep schema 6 and unchanged JSON/digests. Legacy Git
  execution entry points reject captured plans before side effects. Public
  `exec::Runner` execution methods and `report::assemble` now return `Result`
  so unsupported captured execution is a typed error, including direct calls.

## [0.11.1] - 2026-11-12

- Each step run under task-traffic-controller gets a name for its `top` screen
  in `TASK_TRAFFIC_CONTROLLER_LABEL`: `workflow / job (matrix) / step`, at most
  60 characters (the step is cut first). It is an environment variable, so a
  controller that does not know the name ignores it.

## [0.11.0] - 2026-11-11

- `source::export_with_basis(ctx, store, m, have)` writes the bundle of a
  capture cut at the commits the receiving host has (`have`, 40-digit hex
  ids, anything else is refused before Git runs) instead of at the merge base
  with origin; an empty `have` gives the whole history of the execution
  commit, for a host with no origin. `have` holds at most
  `source::MAX_HAVE` = 256 entries (more are refused); an entry given twice
  counts once. Dirty submodules inside dirty submodules are in the bundle as
  with `export_from`, which is unchanged.
  - A ref whose tip lies below a `have` (an unchanged dirty submodule's
    snapshot) is kept: that `have` is not used and the parents of the tip
    are excluded instead. The exclusions of a bundle are not per ref, so the
    unused `have` cuts nothing for the other refs either, and the bundle is
    larger than that `have` alone would suggest.
  - If a ref is still missing after that, the bundle is written once more
    with no basis (the whole history) instead of the export failing.
  - A Git failure while a `have` is compared with a tip is an error; it is
    not taken for "not an ancestor".
  - A Git failure while the refs of the written bundle are listed is an
    error too; it is not taken for a bundle that lacks a ref.
  - The bundle's file name depends on the set of `have` (not on its order):
    the source id, `-`, and 32 hex digits of the SHA-256 of the set. Every
    distinct set leaves one file in `bundles/` of the store; nothing prunes
    them, the caller owns the cleanup, and a caller that takes `have` from a
    network peer should bound how many distinct sets it accepts for one
    source.
- `source::import_objects_for(ctx, clone_dir, bundle, m, nested)` is
  `import_objects` for a receiving host that has no store: `nested` holds
  the manifests (`&[SourceManifest]`, at most `source::MAX_NESTED` = 256) of
  the dirty submodules below `m`, at every depth. They are trusted no more
  than the bundle:
  - each must hold its ids and its digest; every dirty submodule of `m` and
    of each manifest reached from it must have its manifest in the list, and
    a manifest that is not reached that way is refused;
  - a nested snapshot ref is fetched without force and must be the execution
    commit its manifest names, in the bundle and in the clone: a ref that is
    already in the clone with another value is refused and left as it is;
  - the tree of that commit must be the manifest's worktree tree, and the
    gitlink of every dirty submodule, at every level, must be the execution
    commit of that submodule's manifest.

  `import_objects` still learns of nested submodules from this host's store,
  as far as the store has their manifests.
- `source::import_objects` and `import_objects_for` are stricter about what
  they write to the clone. For a bundle that `export_*` made of the manifest
  it is imported with, into a clone that holds no ref of the source with
  another value, nothing changes.
  - The snapshot ref of the source must be the execution commit of its
    manifest, in the bundle and afterwards in the clone; before, a bundle
    could bind it to a descendant. The index ref is held to the commit the
    bundle lists for it; that commit must have the index tree of the
    manifest and no parent (its author, dates and message are not checked:
    the manifest names the tree, not the commit).
  - All refs are fetched without force, all or none (`git fetch --atomic`,
    which needs Git 2.31 or later). A ref of the source that is already in
    the clone with another value is refused before anything is fetched and
    left as it is; before, it was overwritten. A ref that is there with the
    same value is fine, so a source can be imported again. A ref the bundle
    lists twice is refused.
  - An import that is refused leaves no ref under `refs/local-ci/` that the
    clone did not hold before the call (the objects stay until the next
    `git gc`); before, a bundle that failed the tree or gitlink check left
    its refs behind.
  - The path of a dirty submodule in a manifest must be a plain relative
    path (not empty, no `/` at its end, no `..`, no NUL or newline) and must
    be a gitlink in the tree of its commit: a path that names a directory, a
    file or nothing is refused. One path of one commit is read once.
  - `source::MAX_DIRTY_SUBMODULES` = 1024 is the most dirty submodule
    entries an import walks, over the manifest and all nested ones; more are
    refused before Git runs.
  - A Git failure while a ref is looked for in the clone is an error; it is
    not taken for a ref that is not there. The same holds for
    `remove_imported_refs`.
  - The digest of a manifest is unkeyed: it shows that the manifest holds
    together, not who made it. Where a manifest and a bundle come from is
    for the caller to establish.

## [0.10.1] - 2026-11-11

- `source::capture_source` starts about half as many git processes, and the
  number no longer grows with the number of files. Nothing about what a
  capture contains changes: the manifest, the digests, the commits and refs
  of the private repository, the secret bundle, the warnings and the errors
  are the same (a test pins them for a fixture with a bit of everything,
  against a golden file made by 0.10.0). On the fixture of that test, a dirty
  working tree with two submodules went from 187 git processes to 105 (164 to
  88 once the history is in the store), and a clean checkout that takes its
  secret files from another working tree from 59 to 31. Starting git costs
  more here than what it does, so the time goes down with the count, though
  by less: on a busy macOS machine the three captures took 15 to 30% less.
  - What was asked of Git once per file is asked once per capture: the blobs
    of changed files that an attribute or a setting touches (`git hash-object
    --stdin-paths` instead of one `hash-object` each), the pointers of LFS
    files (with the other blobs that go in as they are), and staged blobs
    that are only in the original (`pack-objects` into `unpack-objects`
    instead of a `cat-file` and a `hash-object` each).
  - What does not move during a capture is asked once and together: where
    the repository, its common directory and its index are, whether it is
    shallow, its object format (one `rev-parse` instead of five and more);
    the settings that decide how content becomes a blob (one `git config`
    instead of eight).
  - What Git can answer in one process is asked in one: `HEAD`, its tree and
    its branch; the index entries and their skip-worktree / assume-unchanged
    flags; the tracked and untracked files of a `secret_root`; the candidate
    base branches; the two refs a capture leaves.
  - Each of these has the questions it replaces behind it: when git fails or
    answers in an unexpected shape (a path with a line break in it, for
    one), they are asked the way they were, so the result and the error are
    the same ones.
  - A file is hashed by a process of its own, its content on standard input
    as before, whenever reading it from a scratch directory could give
    another blob:
    - its `filter` is a program that is given the path of the file (`%f` in
      `filter.<name>.clean`, or a `filter.<name>.process`). Such a program
      can look for the file, and where it runs there has never been one at
      that path. The blob does not depend on how many files changed.
    - its name cannot be held there as it is: a second name that differs
      from another by case only, on a store whose filesystem does not tell
      them apart (two `.gitattributes` among them), or a name that this
      filesystem reads as `.gitattributes` when it is not (`.GITATTRIBUTES`),
      which would have become the attributes of its directory.

## [0.10.0] - 2026-11-10

Breaking changes for external code (library API; the CLI is unchanged). Each
is described in full below:

- `source::CaptureOptions` has the new public fields `secret_root` and
  `secret_bundle`; `source::SourceError` has the new variants
  `SecretBundlePath` and `SecretTooLarge`. A capture whose secret files are
  above the new size limits now fails.
- `exec::Opts` has the new field `executor`.
- The plan schema version is 6: a plan of version 5 is refused, and every
  digest changed. `ExecutionTask` and `JobGraph` carry `schema_version`, and
  `SetupRecipe`, `PreparedReceipt`, `TaskInputs` and `TaskResult` have the
  new field `schema_version: u32`; `SetupRecipe`, `TaskInputs` and `JobGraph`
  no longer derive `Default`.
- `task::TaskResult` has the new field `shard`, `ExecutionTask` has `shard`,
  and `NotSplit` has more reasons.
- `Playwright::new` and `Cypress::new` (and `from_command`) take an
  `Isolation` instead of a `Safety`; `Safety::e2e()` is gone;
  `shard::Discovered` has the new field `blocked`.

- Secret files of a captured source (`source::CaptureOptions::secret_files`)
  can now come with every kind of capture, not only that of a working tree:
  - `source::capture_directory` keeps the files a `secret_files` declaration
    matches out of the object store and the manifest's entries and writes
    them to the secret bundle, as `capture_source` does. Before, the
    declarations were ignored there and such a file became plain content.
    The checks are the same (`SecretKeyTooShort`, `RequiredSecretMissing`, a
    warning for an optional declaration that matches nothing). `exclude` is
    applied first: what it leaves out is not looked into.
  - `CaptureOptions::secret_root: Option<PathBuf>` takes the secret files
    from another working tree than the one that is captured: the tree a
    commit was checked out from, when the capture runs in a clean checkout of
    that commit. The files are chosen there (untracked files of that tree,
    ignored or not, that a declaration matches), read there and checked again
    after the read, so a file that changes meanwhile is retried and then
    `SOURCE_BUSY`. A file of that tree which the captured index tracks is
    commit content and is left out with the usual warning. Files of the
    checkout itself that a declaration matches are still kept out of the
    source, and are not the secret. `capture_directory` refuses the option.
    A file that tree tracks and the captured commit does not (added after
    the commit, or on another branch) is in neither place: not content, and
    not a secret file since it is tracked where it is. The warning of an
    optional declaration names it and says so instead of "matches no file";
    a `required` declaration that matches nothing else is still
    `RequiredSecretMissing`.
  - `CaptureOptions::secret_bundle: Option<PathBuf>` writes the secret bundle
    to a path of the caller's (one per run) instead of
    `<store>/secrets/<source_id>.json`. The file is created at 0600 and never
    replaces anything: a path that exists (a dangling symlink included) or
    whose directory does not exist is the new
    `SourceError::SecretBundlePath { path, why }`, said before anything is
    read and checked again at the write. When the capture fails after the
    file was written, it is removed. `SecretBundle::save_new` is that write.
    With the option unset nothing changes. Two caveats of that write: the
    content goes through a temporary `.secrets.tmp-<pid>-<n>` (0600, the
    secret files in plain) in the same directory, which a process killed
    mid-write leaves behind, so a caller that keeps the directory sweeps
    `.secrets.tmp-*`; and the directory has to be on a filesystem with hard
    links (the error says so where there are none).
  - A secret file is now read only when every directory above it, below the
    root, is a real directory (`SourceError::UnsafePath` otherwise), and
    through a descriptor that does not follow a symlink; a symlink, a FIFO or
    a device at the path was an error before and still is, now also for a
    FIFO, socket or device inside an ignored directory, which used to pass
    for a file that is not there. The directories are opened one by one from
    the root (`openat`, no symlink followed) and the file is opened in the
    last of them, so a directory swapped for a symlink between the check and
    the read is not gone through; the opened file has to have the whole stat
    of the one that was listed.
  - A secret file is at most 1 MiB (`source::MAX_SECRET_FILE_BYTES`) and
    those of one capture together at most 8 MiB
    (`source::MAX_SECRET_TOTAL_BYTES`). Above either, the capture fails with
    the new `SourceError::SecretTooLarge { path, size, limit }` before the
    file is opened; it is never skipped. `limit` says which of the two was
    passed; for the total, `size` is the sum up to and including `path`.
    A file is read to at most one byte past the size it was listed with, so
    one that grows meanwhile is a change (retried, then `SOURCE_BUSY`), not
    an unbounded read. Before, a secret file of any size was read into memory.
  This is a breaking change for external code: `CaptureOptions` has two new
  public fields, so a struct literal without `..CaptureOptions::default()`
  adds `secret_root: None, secret_bundle: None`, and an exhaustive `match` on
  `SourceError` adds the `SecretBundlePath` and `SecretTooLarge` arms. A
  capture whose secret files are above the new limits now fails.
- `exec::Opts` has a new field `executor: Option<Arc<dyn StepExecutor>>`
  (`src/step_executor.rs`). When set, every step is handed to it as a
  `StepRequest` (key, argv, cwd, env, log, timeout, script pipe, cancel
  handle) instead of being started by local-ci, and the `StepExit` it returns
  (exit, run time, queue wait) is what the result reports; the contract an
  implementation keeps is in the trait's documentation. `exec::Exit` and
  `CancelHandle::track_pgid` / `untrack_pgid` are now public for this. With no
  executor nothing changes. Code that builds `Opts` by hand adds
  `executor: None`.
  This is a breaking change for external code: because the field is public,
  every struct literal of `exec::Opts` outside this crate must add
  `executor: None` to keep compiling.
- New `shard` module: a `RunnerAdapter` contract (`discover`, `partition`,
  `invoke`, `collect`, `merge`) and `partition_tests`, which divides a job's
  tests among shards (longest first, evened out by estimated load, with a
  stable name-hash fallback when there is no history), checks that every test
  is in exactly one shard, and says why a job cannot be split. Adapters for
  `cargo test`, Vitest and Jest.
- `FrozenPlan::with_shards` / `new_with_shards` turn a job into one task per
  shard on request; nothing is split by default. A split job's `ShardGroup`
  carries the runner, the listed tests and `fail_fast`, and
  `complete::aggregate_shard_group` puts the shard results together by job,
  shard and test. `NotSplit` has more reasons, and `ExecutionTask` a `shard`.
- Breaking changes for external code that builds or matches on the plan and
  task types (all fields are public; the `shard` module itself is new, so its
  types are new and break nothing):
  - `task::TaskResult` has a new field `shard: Option<ShardOutcome>` (what the
    shard's tests reported, read from the log of the step that ran them; `None`
    for any other task). It is `#[serde(default)]`, so older results still
    read, but every struct literal of `TaskResult` outside this crate must add
    `shard: None`.
  - `dag::ExecutionTask` has a new field `shard: Option<dag::TaskShard>`; a
    struct literal adds `shard: None`.
  - `dag::ShardGroup` (it existed in 0.9.0) has the new fields `runner`,
    `manifest`, `fail_fast`, `assignments` and `manifest_exact`; a struct
    literal adds them (`runner: None`, `manifest: vec![]`, `fail_fast: false`,
    `assignments: vec![]`, `manifest_exact: false`). `manifest_exact` says the
    manifest is all the tests there are (false for a native split whose
    listing may be partial: every listed test must be reported, others may be).
  - `dag::NotSplit` (it existed in 0.9.0, with four variants) has new variants
    (`NotRequested`, `NoEnumeration`, `DiscoveryFailed`, `IncompleteDiscovery`,
    `NoShardTarget`, `SharedState`, `NoIsolation`, `InexactAggregation`,
    `TooSmall`, `ManifestMismatch`, `JobFilter`, `UnreadableArgs`,
    `NotConnectable`, `PathOverlap`, `ArgvTooLarge`, `CoverageNotMerged`,
    `ProjectDependencies`, `RunnerTooOld`) and derives `Eq`; an
    exhaustive `match` adds arms. `dag::OutputAggregation` has the new variant
    `TestIdentity`.
  - New and required: `dag::ShardRequest` (the request to split a job) has the
    required fields `step` (the index of the step whose `run` the plan's runner
    was made from; the shard's command replaces that step) and `dir` (the
    directory, relative to the plan root, the tests were listed in; it must be
    the step's own `working-directory`, otherwise the job is not split,
    `NotConnectable`). `dag::TaskShard` (a task's part of a split job) carries
    the `runner` and `step` its command is built from, and `dir`. A task whose
    step no longer is that command (changed runner or arguments, a filter, a
    shell that does not read one command, `continue-on-error`, another
    directory) is refused when it is run.
  - `shard::Discovered.complete` means the listing is every test there is. For
    `cargo test` it is false when a target prints what it likes
    (`harness = false`), when a doctest or a name listed twice is there, when
    the listing shows no target (a quiet cargo) or the number of targets and
    summaries differ; the listing is made with `--color never` and
    `CARGO_TERM_QUIET=false` so that a user's cargo settings do not decide it.
    Escape codes are removed before it is read.
  - A job split into shards is run by `exec` (one task per shard, one after
    the other: a local run takes the sum of the shards' times, the load
    balancing pays where shards run side by side) and has one outcome: it
    fails when a shard could not be run, did not report, reported tests it was
    not given, or when the shards gave different values for an output. With
    `fail-fast`, the shards after a failed one end `cancelled`.
- End-to-end suites can be split. New adapters `shard::adapters::Playwright`
  and `shard::adapters::Cypress`, and `parse_command` reads `playwright test`
  and `cypress run`.
  - Playwright is divided by file (`[project] › file`) unless the suite is
    fully parallel (`fullyParallel` in the listing's config), where a test is
    the unit (`[project] › file › title`); a spec file that declares serial
    tests (`describe.serial`, `mode: 'serial'`, found by text) stays whole.
    A shard names its units in a `--test-list` file (Playwright 1.56 and later;
    an older or unreadable version is `NotSplit::RunnerTooOld`); the runner's
    own `--shard` is not used because it can leave a shard with no test.
    Because a unit can be a file, read a shard's report with the new
    `RunnerAdapter::collect_given` (`exec` does), which reports one result per
    unit the shard was given; `collect` still reports per test.
  - `Playwright::discover_command` is a small `node` script, not the bare
    `playwright test --list`: it lists every project with and without its
    dependencies (`--project P` against `--project P --no-deps`) and reads the
    configuration file and the spec files by text. A difference, or a
    `dependencies` or `teardown` in the configuration, is
    `NotSplit::ProjectDependencies`. A listing the script did not make is
    refused. The listing also stops a split when the configuration has a
    `webServer`, a global setup or teardown, `repeatEach` or a `shard`, when the
    listing has errors, and when two units cannot be told apart by a test list.
    A flaky test is a failed one where the runner has `failOnFlakyTests`.
  - Cypress is divided by spec file. A shard runs Cypress through its module
    API with a small `node` script (`require('cypress').run`), which prints
    one JSON line with a result per spec file and exits non-zero when a test
    failed (the module API itself resolves whatever the tests did). The table
    `cypress run` prints is no longer read (it cuts long spec paths).
    `--config-file`, `--project` and `-P` make the job `UnreadableArgs`.
  - Breaking: `Playwright::new` and `Cypress::new` (and `from_command`) take an
    `Isolation` instead of a `Safety`, and `Cypress` no longer takes a root.
    `Isolation::None` (the default) means nothing says each shard has its own
    server, database and browser profile: the job is not split
    (`NoIsolation`). `Isolation::Declared { evidence }` is the caller's
    declaration; a blank `evidence` is none. `Safety::e2e()` is gone and
    `Safety::default()` is for the unit test runners only. An adapter made by
    `from_info` claims no isolation.
  - Breaking: `shard::Discovered` has a new field `blocked: Vec<NotSplit>`
    (`#[serde(default)]`, not written when empty): reasons the listing itself
    gave, which `not_split_reasons` adds to the plan's. A struct literal adds
    `..Default::default()`. `NotSplit` has the new variants
    `ProjectDependencies` and `RunnerTooOld`. The `Vitest` and `Jest` listing
    commands now run a small `sh` wrapper around the runner's own.
  - The problem the merge reports for a shard that failed with no failed test
    says what else can fail a run.
- Jobs that start something their shards would share are not split:
  `shard::isolation::reason_in` reads the steps and env of a job and of its
  workflow for containers (`docker`, `podman`, `kubectl`, ...), servers and
  ports (`npm start`, `pnpm dev`, `npx serve`, `pm2`, `next dev`,
  `localhost:3000`, a `PORT` variable, `cypress-io/github-action` with
  `start`, a command sent to the background), databases (`psql`, `createdb`,
  `prisma migrate`, `supabase start`, `firebase emulators`, `brew services`)
  and service actions, and `connection_reason` and `exec` refuse such a job
  (`NoIsolation`). It is a list of words and sees only what the workflow says;
  the main defence is the `Isolation` type of the end-to-end adapters.
- A job that collects coverage is not split (`NotSplit::CoverageNotMerged`; it
  used to be `UnreadableArgs`): each shard would measure only its own tests
  and `exec` does not collect the reports. It is read from `--coverage`,
  `--collectCoverage`, `--cov`, `nyc`, `c8`, a `COVERAGE=1` kind of variable
  in the workflow, job, step or command, and, for Vitest and Jest, from the
  configuration files and `package.json` by text (`collectCoverage`,
  `coverageThreshold`, `coverage: { enabled: true }`).
- New `shard::coverage`, a library function that nothing in this crate calls:
  `exec` does not collect the shards' reports, so a coverage job is never split
  here, and the caller that collects them (remote-task-runner) wires the merge.
  It merges Istanbul `coverage-final.json` (including `bT`) and LCOV, adding hit
  counts (saturating) only for files whose statements, functions, branches and
  lines are the same in every shard; duplicate `FN`, `FNDA`, `DA` and `BRDA`
  lines in a record add up (a generic function is emitted once per
  instantiation) and a function on two lines is malformed. Paths are resolved
  (root and file) and an absolute path outside the root is
  `CoverageError::Malformed`. Input is bounded (`MAX_SHARDS`, `MAX_BYTES`,
  `MAX_FILES`; `CoverageError::TooLarge`). Vitest's `v8` provider stops at
  `Mismatch` (it maps each shard's file differently); other formats
  (`cargo llvm-cov` profile data, Cobertura, ...) are `Unsupported`.
- `exec` refuses a shard task whose runner cannot divide its tests the way the
  task says (a listed split for a runner that cannot target tests, a native
  split for one without a shard feature of its own).
- The plan schema version is 6; a plan of an earlier version is refused by
  name (`plan schema version N is not supported (this is 6)`).
- New `plan_task_demand(&FrozenPlan, task_id)` (`demand` module): the commands
  a task will start, as plain data that depends on no scheduler: for each
  `run` step its id, label, working directory (relative to the workspace, in
  its plain form), `argv`, the key its history is kept under (the `key` a run
  hands an executor; `None` when the label holds an expression), a weight
  hint, the node before it, and `conditional: true` where the step may not
  run (an `if:`, a matrix that is an expression, an install a receipt may have
  done, an install skipped where its tool is missing). `argv` is what the
  executor is asked to start: the step's shell with `{script}` (`SCRIPT`) in
  place of the script file, for the step that runs the tests of a shard as
  for any other (a shard's command is its script; `weight.tests` counts the
  tests). It fails for a task that could not run (unknown task, a shell that
  cannot be run, a shard without a command or whose directory is not the
  step's) and for a working directory that is absolute or holds `..`, a
  backslash or a NUL.
- `schema_version` (`#[serde(default)]`, reading as 1 when absent) is on
  `SetupRecipe`, `PreparedReceipt`, `TaskInputs`, `TaskResult`,
  `ExecutionTask` and `JobGraph`, and `wire::Digested::digest` gives each of
  them (and the wire results below) a `sha256:` digest of its canonical JSON.
  The digest is not a field: the sender sends it next to the document and the
  reader checks it with `verify_digest`. `execute_task`, `execute_setup` and
  `verify_task_result` refuse a version other than `wire::WIRE_SCHEMA_VERSION`.
- New `result_wire` module: `WireRunResult` and `WireTaskResult` are
  `RunResult` and `TaskResult` as they cross between hosts: logs are paths
  relative to the directory of the run or task, and there is no `run_dir`.
  They read back (`into_run_result(run_dir)`, `into_task_result(dir)`) with a
  directory of the receiver's, and refuse a log path that is absolute, holds
  `..`, a backslash or a control character, or leaves the directory; a version
  this build does not read; an artifact name that is not one file name (the
  rule of the artifact area: not `.` or `..`, at most 200 bytes, no
  separator); JSON over 64 MiB; more than 100 000 units, jobs and steps
  together (`MAX_WIRE_ITEMS`); and a string over 4 KiB (`MAX_WIRE_STRING`; a
  step note, 64 KiB). `schema_version` is required in them (the types the
  engine reads from its own disk still read a missing one as the first), and a
  key they do not know is refused, except in the step and job results, which
  hold a flattened field serde cannot refuse a key of.
  `validate_wire_run_result` is `validate_run_result` for such a result.
  `complete::Verdict` and `Completeness` now also derive `Deserialize`. The
  JSON `local-ci run` and `local-ci status` write is unchanged (pinned
  byte for byte by a test, for the saved `result.json` and the task result
  too).
- `wire::Digested::from_json_checked(text, digest)` reads a document the way a
  receiver must (parse, version, digest, in that order); `Digested` types
  report their `schema_version`. A digest is defined only for what this
  implementation's serializer writes (a duration is a floating-point number),
  so another implementation may not reproduce it.
- `source::export_objects` also puts the index tree (what is staged) in the
  bundle, as a parentless commit of its own under
  `refs/local-ci/index/<source id>`, and `import_objects` takes that ref (and
  the snapshot refs of the source and its dirty submodules, by name, not by
  pattern) and refuses a bundle that lacks it, carries another tree than the
  manifest names, or an index commit with a history, so a worker can tell what
  was staged (`git diff --cached`). A capture now keeps that ref next to the
  snapshot ref, so a prune of the store does not take the tree; an export
  writes it only when it is not the same already (two exports at once do not
  fight over the ref's lock). A source captured by the previous build and
  pruned since cannot be exported (its index tree is gone), and a bundle made
  by the previous build is refused by an import.
  `source::remove_imported_refs(ctx, clone_dir, source_id)` removes the two
  refs an import made; the worker that owns the clone calls it from its own
  garbage collection.
- `.local-ci.toml`: a `secret_files` entry written as a table refuses a key it
  does not know (`requird = true` was read as `required = false`).
- Breaking changes for external code:
  - The plan schema version is 6 (a plan of version 5 is refused by name):
    `ExecutionTask` and `JobGraph` carry `schema_version`, so every digest
    changed.
  - `SetupRecipe`, `PreparedReceipt`, `TaskInputs`, `TaskResult`,
    `ExecutionTask` and `JobGraph` have the new field `schema_version: u32`.
    A struct literal outside this crate adds it
    (`schema_version: local_ci::wire::WIRE_SCHEMA_VERSION`, or
    `..Default::default()` for the types that have a `Default`).
  - `SetupRecipe`, `TaskInputs` and `JobGraph` no longer derive `Default`;
    they implement it by hand (the current version, nothing else).
  - `TaskResult` and `ExecutionTask` literals add `schema_version` too (as
    named above), and `wire::Digested` has the required method
    `schema_version`.
  - `source::export_objects` writes `refs/local-ci/index/<source id>` in the
    store and fails when the index tree of the source is not in the store.
    `import_objects` needs the index ref in the bundle (a bundle made by the
    previous build is refused) and imports only the named refs.
  - `export_objects` and `import_objects` (`check_ids`) refuse a manifest
    whose index or worktree tree is not 40 hexadecimal digits, as they
    already did for the commits.
  - A plan of an earlier schema version is refused with the one message
    `plan schema version N is not supported (this is 6)`.
  - `demand::WORKSPACE` does not exist: a shard's step is listed as its shell
    on `{script}`.

## [0.9.0] - 2026-11-10

- CLI breaking change: the tool that queues heavy steps, canirun, is now
  task-traffic-controller, and local-ci no longer uses the old name. It looks
  for `task-traffic-controller` on PATH and reads only that tool's output
  prefix (including the ledger lock timeout retry). `--no-canirun` is replaced
  by `--no-traffic-controller`; the old flag is removed. The `canirun` field of
  `exec::Opts` is `traffic_controller`.

## 0.8.0 - 2026-11-10

- CLI behaviour change: a run that has skipped work now ends `incomplete`,
  exits 3 and has the commit status `error`, where it used to be `success`
  and exit 0 (see the entry on completeness below; the spec intends this).
  `--json` and `result.json` have a new state `no_work` for a run whose changes
  trigger no workflow, which exits 0 and is still posted as `success`.
- `actions/upload-artifact@v4` and `actions/download-artifact@v4` run within a
  run instead of being skipped (`src/artifact.rs`, `src/artifact_io.rs`):
  `name`, `path` (lines, globs, exclusions), `if-no-files-found`, `overwrite`
  (a new version), `pattern`, `merge-multiple`. An upload fixes its files
  read-only in the run directory and writes a receipt (path, size, SHA-256,
  plan digest, attempt, job) before the step completes; a download needs the
  receipt only, verifies the hashes and then places the files, refusing
  absolute paths, `..` and symlinks. Cross-run options (`run-id`,
  `repository`, `github-token`, ...), another major version and a matrix upload
  whose name does not read every key of the matrix (or `strategy.job-index`;
  keys that `include` only adds to a variant are not asked for) or holds the
  whole matrix (`${{ matrix }}`, `toJSON(matrix)`) are errors of the jobs of their workflow, reported
  before anything of it runs and only for it: planning and the other
  workflows go on. Jobs a job filter leaves out are not looked at. A
  40-character commit SHA runs as v4, with one warning. `compression-level`
  (0 to 9) is accepted, recorded in the receipt and has no effect. A task's
  required artifacts (`verification.artifacts`) and needed ones (`artifacts`)
  are filled in from the plan (an `if:` that is only `always()`, `success()`,
  `!cancelled()` or `true` does not make an upload optional), `TaskResult.artifacts`
  from the receipts, and a run is not a success while a required one has none.
  Units that use them stay in the results cache: a kept result carries the
  artifacts its unit uploaded and restores them into the run (each file checked
  against its receipt, which gets the new plan digest and attempt, and
  `restored_from`; a mismatch is a cache miss), and a unit that downloads is
  reused only against the same upstream artifact digests. `strategy.job-index`
  and `strategy.job-total` are set in a matrix job's expressions.
  `execute_task` refuses the same workflows (its jobs are errors, nothing is
  started), a run's directory is never shared by two runs of one commit in the
  same second, and a failed restore leaves no artifact of a unit that runs again.
  Artifacts belong to a workflow run, as on GitHub: they are laid out per
  workflow file (`artifacts/<workflow>/<name>/v<N>/`), so two workflows may
  upload the same name and a job cannot download what another workflow
  uploaded; the results cache keeps and restores them per workflow too.
  `validate_run_result` takes what a task published from the receipts of the
  task's own jobs, as `execute_task` does. Library: `execute_plan` needs a new,
  unique `Workspace::run_dir` (`claim_run_dir` makes one) and refuses one that
  already has artifacts; `TaskResult`, `JobResult` and what they hold are
  `Deserialize`.
- Library: `source::capture_source` fixes the input of a run (staged and
  unstaged changes, untracked files, deletions, modes, symlinks, submodules,
  LFS payloads) in a private content-addressed store and describes it in a
  `SourceManifest` (schema 2). The synthetic commit holds Git's canonical
  blobs, so a clean repository has the tree of `HEAD`; a worker writes the raw
  bytes into a `--no-checkout` worktree (`source::add_worktree`). When the
  repository already reads the settings the manifest records (`core.autocrlf`
  / `eol` / `safecrlf`, `info/attributes`, the filters in use; compared in the
  new worktree itself, unset `autocrlf` / `eol` being their defaults), as the
  original does in a local run, no config is written; otherwise a worker
  repeats them in that worktree only, and the original is never written to
  (`OriginalConfigChanged` when its settings changed after the capture). It
  fails with a typed `SourceError` when it lacks a filter program
  (`FilterMissing`) or Git still sees a change (`WorkspaceNotClean`; also what
  an `info/attributes` / `.gitattributes` conflict ends in). A
  shallow clone and a SHA-256 repository are refused up front. Skip-worktree
  and assume-unchanged files are hashed from the disk, and attributes come from
  the captured `.gitattributes` files, not from the original's working tree.
  The first capture copies the history of `HEAD` into the private repository.
- Library: planning and executing are separate. `build_frozen_plan` returns a
  `FrozenPlan` (serde, schema version and sha256 digest, no host paths) and
  `execute_plan` runs it in a given `Workspace`; `run` composes them with the
  results cache, the worktree and the saved result. The process environment is
  read only by the binary: the library takes an `ExecContext` (env map, cancel
  handle). Process and container tracking for cancelling moved from
  process-global statics into the context's `CancelHandle`, so concurrent runs
  do not stop each other. No change to the command line.
- Library: a plan is cut into a job graph (`needs` as edges; a matrix as one
  node per variant plus the node later jobs depend on) and tasks that can be
  placed on a host: a job, or a matrix variant, each in a checkout of its own,
  except jobs that write the same files, which stay one task with the reason
  recorded. `execute_task` runs one task from the results and outputs of the
  jobs it needs (`TaskInputs`) and returns a `TaskResult`; a matrix job's
  outputs are merged in matrix order, not in the order the variants finish.
  The plan carries its own wire types (`wire`) instead of the
  engine's, and records the disabled-workflow list it was made with;
  `build_frozen_plan_with` takes that list so planning needs no network.
  `ExecContext` is no longer `Clone` (`fresh_attempt` makes a second one), and
  the docker, compose and python commands run with the context's environment.
  A workflow with a dependency cycle, a `needs` of a job that does not exist or
  a matrix with two keys that print alike is left out of the plan and listed
  under "not triggered" with the reason, as GitHub does not start it; the other
  workflows are planned and run. A job cancelled while it ran counts as
  `cancelled` for the jobs that need it (`cancelled()`, `needs.<id>.result`),
  and a matrix is `failure` if any entry failed, else `cancelled` if any was.
  No other change to the command line.
- Library: setup is per task. `derive_setup_recipe` gives each task the install
  steps it starts with, in order, with their directory, resolved shell (step,
  job, workflow) and combined env, the toolchain versions its jobs ask for, and
  the preparation that stays in its job with the reason (`setup` module). The
  plan no longer records an `execute` flag or an owning job for hoisted
  installs (wire schema version 3). `execute_setup` does a recipe and returns a
  `PreparedReceipt`; `execute_task` takes an optional receipt, skips the steps
  it names and runs every other one itself, so a task placed away from the
  host that did the installs misses nothing. A `TemplateKey` (source, steps,
  directory, shell, env, toolchain, OS, arch, profile, cache schema, run or
  persistent scope, freshness, secret digests) says when prepared work may be
  reused, and `TemplateStore` keeps finished templates read-only and hands out
  copies. git, cp, portool and the version probes now start with the context's
  environment too. A receipt is believed only in the workspace it was made in
  (`execute_setup` keeps an id in the workspace's own git dir, outside the working tree, recorded with the workspace's path; a copy made by any other means is another workspace and has no id until it is prepared itself;
  what local-ci derives itself is bound explicitly: a unit's copy gets an id of its own and the setup's receipts are rebound to it, and `PreparedTemplate::materialize` gives `dest` an id and returns the template's receipt bound to it),
  only while the top-level entries the setup made are still in the workspace,
  for the same commit and under the template key the task's recipe has with
  the `TemplateContext` given to `execute_task`; otherwise the task does its
  setup itself and `TaskResult::receipt_ignored` says why. A local run changes
  as follows: setup goes through canirun when it is installed; a step that
  writes `GITHUB_ENV`/`GITHUB_PATH`/`GITHUB_OUTPUT`/`GITHUB_STATE`, builds a
  Python venv (`pip install` included), has an env that depends on
  `needs`/`matrix`/`steps`, or runs with a shell local-ci cannot start
  (`defaults.run.shell: pwsh`) is no longer hoisted and runs in its job (the
  steps after it in that job stay too); an install that two jobs run in one
  directory with another env or shell is not hoisted either, so each job gets
  the result of its own install; setup uses the resolved shell and env
  (workflow, job, step) instead of the step's own only; a step that comes up
  again after others in a job runs again; `shell: bash` and no shell are the
  same shell. A job that differs in any `env:` value (job env included) no
  longer shares an install with the others, so its install is not hoisted: job
  env that differs without mattering (`DATABASE_URL`, `CI`) can be left out of
  the keys with `[setup] ignore-env = ["DATABASE_URL"]` in `.local-ci.toml`;
  the install still runs with the first job's value. `local-ci plan` lists the
  setup it could not work out instead of leaving it out.
- Job-level `success()`, `failure()`, `cancelled()` and `always()` and
  `needs` now follow GitHub. A job without a status function is skipped unless
  every job it needs succeeded; a skipped job does not count as a failure, so
  `if: failure()` after a job that was only skipped no longer runs (it ran
  before). `failure()` is true when a job it needs failed or any job above that
  did, also through jobs that were skipped for it. `cancelled()` is true when
  the run was cancelled, not when a job it needs was. A skipped job says why:
  `needs failed`, `needs cancelled`, `needs skipped` or `if: false`. Library:
  `JobOutcome` has `ancestor_failed`, `TaskInputs` has `run_cancelled` (both
  default to false when missing), and `TaskInputs::new` builds the inputs of a
  task from the outcomes finished so far.
- A result is checked against everything the plan expects before it counts as
  a success. `validate_run_result(&FrozenPlan, &RunResult)` lists the units,
  the job entries (a matrix job once per variant) and the steps of the whole
  plan (a unit reused from the cache counts as its result) and reports what is
  missing, there twice, not in the plan, or without a reason (a skip), and
  what the plan requires of a task's result (the outputs its jobs declare, the
  artifacts it must publish; `verify_task_result` does this for one
  `TaskResult`). `result.json` and `--json` have a `completeness` object, and
  `state` can now also be `no_work`, `incomplete` or, for a result that lacks
  or doubles something, `error`. Behaviour changes:
  - A run whose changes trigger no workflow has the state `no_work`, not
    `success` (it says `NO WORK`, and its commit status description starts
    with `no_work`). The exit code stays 0, and the commit status is still
    posted as `success`, so a required `local-ci` check can pass on a commit
    that triggers nothing, as before.
  - A run that skipped what local-ci cannot reproduce (a step that uses an
    action it does not know, a `secrets` step, an install of system
    packages, a push or deploy) has the state `incomplete` and exits 3 (it used to be a `success` with a
    "not covered" note and exit 0; exit 2 stays for `error`). Its commit
    status is `error`, never `success`, and its description names the first
    steps that were left out; `local-ci status` does the same. A workflow that
    was selected but cannot be run (a dependency cycle, a `needs` of a job that
    does not exist, a matrix with keys that print alike) makes the run
    `incomplete` too, with the reason under `completeness.incomplete`; a
    workflow the changes simply do not trigger does not. `checkout`, `cache` and the
    setup actions are not gaps.
    `upload-artifact` and `download-artifact` are not gaps either: they run.
    Only a form that `artifact::parse_uses` refuses (another major version, a
    sub-action such as `upload-artifact/merge`), or an option local-ci cannot
    run, is not run, and then as an `error` of the jobs of its workflow.
  - A task that cannot be run (not a step that fails: the task itself)
    counts as a failure for the jobs that need it. Before, those jobs saw a
    need that was not there.
- A setup receipt holds the content digest of what the setup made. The
  artifacts of `PreparedReceipt` were a digest of names and sizes; they are now
  the tree digest (`tree::tree_digest`: path, kind, executable bit and content
  hash of every entry, symlinks by their link value, in a fixed order). A task
  skips its installs only when the tree is still what the setup made: a file
  gone or changed in `node_modules` makes it ignore the receipt and install
  again (`receipt_ignored` says so). Receipts made before this have a digest
  that never matches and are ignored. Library: `PreparedReceipt` has `notes`.
- When jobs that share one install have other values of an `ignore-env`
  variable, the install ran with the values of the first. The setup step's
  note, the run's warnings and the receipt's `notes` now say which job's
  value it ran with and which other jobs differ. Only the name and the jobs
  are shown, not a value or a fingerprint of one (a short value can be guessed
  from a fingerprint).
- What is left out is decided from the commands a `run:` script runs, not from
  words in it. The script is cut into simple commands (at `;`, `&&`, `||`,
  `|`, `&` and newlines; comments and heredoc bodies are dropped; `bash -c`
  scripts are read too), the command is found past `sudo`, `env`, `command`
  and the like, and its subcommand decides. `git push --dry-run`,
  `echo using aws sdk`, `grep x vercel.json`, `kubectl kustomize`,
  `gh pr list`, `aws sts get-caller-identity` and `sudo -n true` are run;
  `git push`, `npm publish`, `gh pr merge|create|comment|edit`,
  `gh api -X POST`, `aws s3 cp|sync|rm` to a bucket, `aws ... deploy`,
  `kubectl apply|delete|create|replace|patch|rollout`, `vercel`/`netlify`/
  `wrangler` deploys, `docker push` / `image push` / `compose push` /
  `buildx build --push`, `curl`/`wget` with a writing method or a body, the
  same commands behind `npx`, `bunx`, `pnpm dlx|exec`, `yarn dlx|exec` and
  `npm exec`, a `publish` of npm/pnpm/yarn/bun wherever it stands among the
  options, and installs of system packages (`sudo apt-get install`, `brew
  install`) are left out. A `brew install` of formulae that are on the PATH
  already is run.
- A step that reads `github.token` or `secrets.GITHUB_TOKEN` is run with this
  machine's token (`gh auth token`, asked once, only when a step needs it);
  without a token it is skipped as before (`incomplete`). As on GitHub, the
  value is the result of the expression, put into the script text (and into
  `env`, `if:` and `with:`) wherever the expression stands, so no reading of
  the shell's quoting is involved. The value is never written to a file of the
  run: a step whose script or env holds it (also through a step output or
  `GITHUB_ENV`) is handed its script over a pipe, file descriptor 3, and the
  shell is started with `/dev/fd/3` (`bash --noprofile --norc -eo pipefail
  /dev/fd/3`, `python3 /dev/fd/3`), so neither a file nor the argument list
  shows it. bash and sh read such a script one byte at a time, so the lines not
  run yet stay in the pipe, and fd 3 is inherited by everything the script
  starts: the script therefore begins with `exec 3<&-;` (on its first line, so
  line numbers do not move), which the shell does not mind, as it reads the
  script through a descriptor of its own; a child that reads fd 3 gets EBADF.
  Python parses the whole script before it runs a line, so nothing is left in
  the pipe. A custom shell (`shell: bash {0}`, `shellcheck {0} && bash {0}`) may
  open the script twice and cannot be told to close fd 3, so a step of one
  whose script holds the token is not run: it is an `error` that says to use
  bash, sh or python (a custom shell is still run when only its `env` holds the
  token). On macOS the pipe is a FIFO opened with `O_CLOEXEC`, whose name is
  removed at once, not `pipe()` plus a later `fcntl` (two calls there), so no
  command started by another thread can inherit an end; elsewhere it is
  `std::io::pipe()` (one `pipe2(O_CLOEXEC)` call), as a FIFO would make
  `/dev/fd/3` block on Linux once the writer has finished. Its writer thread ends with the
  step even if a process that outlived the step holds the read end. canirun
  passes the descriptor on to its child, so such a step is still queued by
  canirun. The notes and errors of `uses:` steps and of `if:` are
  hidden the same way. A value changed into another form (base64, say) is not
  hidden. Other steps are
  written to a file as before (mode 0600). The value is replaced by `***` in
  step logs and labels. A later step of the job gets a step output's real
  value (in memory only); a job output that holds the token is not passed on
  to the jobs that need it, as on GitHub: it is recorded as empty (the name
  stays, since a plan expects the job to set it) and the run's warnings name
  it. The files behind `GITHUB_ENV`, `GITHUB_OUTPUT`,
  `GITHUB_PATH` and `GITHUB_STEP_SUMMARY` are private (directory 0700, files
  0600) and removed when the step ends. Other secrets are still never
  supplied.
- A receipt is believed without hashing the tree again in the workspace the
  run's own setup made, and in a unit's copy of it (checked once, when the copy
  is made, before any task wrote in it), so a job that writes next to the
  install (`node_modules/.cache`) does not make the next job install again. A
  receipt that comes from elsewhere (`execute_task`) is checked right before it
  is used, and `PreparedTemplate::materialize` checks the copy it made against
  the receipt (an altered template is an error). The tree digest takes file
  names and link targets as bytes, so names that are not UTF-8 are told apart.
- A task that cannot be run fails every entry of a matrix job (with the
  reason), not one entry in its place, so the result no longer also lists the
  other entries as missing.
- Library, breaking: `report::assemble` no longer takes the `no_work` flag and
  takes the whole plan; `report::warnings` and `report::description` have new
  signatures (`description` takes the list of what was left out, not a count);
  `UnitResult` has `unit` and `outcomes`; `RunResult` has `completeness`;
  `PreparedReceipt` has `notes`; `SkippedWorkflow` has `unrunnable`;
  `TaskResult` has `artifacts`; `status()` returns the state a commit status
  can have (`success`, `failure` or `error`), not the run's state; `Ctx` of
  `expr` has `with_token`; `ExecContext::github_token`. The
  exit code of an `incomplete` run is 3.

## 0.7.0

- Each job that ran has a `time` in `result.json` and `--json`: how long its
  steps ran (`work_secs`) and how long it waited for the repository lock, a
  container slot, canirun and a `--parallel` place (`wait_lock_secs`,
  `wait_slot_secs`, `wait_queue_secs`, `wait_parallel_secs`). The report names
  the waits of a job that waited a second or more. The step's own time
  (`secs`) is as before. With canirun, a `bash` or `sh` step's script now
  begins by noting the moment it got its turn (on its own first line, so the
  command canirun sees and the line numbers are unchanged); a step that prints
  nothing no longer counts as still waiting. Steps of other shells still
  count as waiting until their first line of output.

## 0.6.2

- Units' copies clone `node_modules` again, as up to 0.5.1. Linking to
  setup's packages (0.6.0) is now opt-in with `link-node-modules = true` in
  `.local-ci.toml`. Tools that follow a link to where the package really is
  and then refuse a path outside the project broke with it: after
  TypeScript emitting declarations (0.6.1), a Next.js build with Turbopack
  did not find `next` outside its workspace root.

## 0.6.1

- A project whose `tsconfig*.json` (or one it extends by a relative path)
  sets `declaration` or `composite` gets a copy of its `node_modules` again
  instead of links. TypeScript follows a link to where the package really
  is, outside the unit's copy, and a declaration that would have to name
  that path failed with TS2742 ("cannot be named without a reference to
  ...") even under `tsc --noEmit`.

## 0.6.0

- A unit whose jobs passed in the last 24 hours is not run again when
  nothing it depends on has changed: the files its workflow's `paths` (or all
  but its `paths-ignore`) cover, every file at the repository root, the
  workflows and local actions, the merge base and branch, the versions of
  Node and of the tools its steps name, and local-ci itself. This trusts
  `paths` to name what the workflow depends on. The report marks such jobs
  `cached (abc1234, 2h ago)` and keeps what they did not cover; when every
  unit is reused, nothing is checked out or installed. Units running
  `npm audit` or other advisory checks, also from a `package.json` script,
  always run, as do workflows and jobs listed in the new `no-cache` key of
  `.local-ci.toml`. `--no-cache` runs everything.
- In a unit's copy of the worktree, each `node_modules` is a directory of
  links to what is in setup's instead of a clone of it. A clone is still one
  new file per file, so a run of twenty units made and then deleted twenty
  copies of every project's dependencies (several hundred thousand files
  each time in a mid-sized monorepo), and fseventsd checked each deletion.
  Now a copy holds one link per package. Before a step that may write into
  `node_modules` (an install, `npm rebuild`, `prisma generate`, `yarn`,
  `pnpm`, `patch-package`, also from a `package.json` script or an npm
  command inside one), the copy gets its own. A `node_modules` linking out of
  itself (workspaces, `file:` dependencies), `.dart_tool` and everything else
  is cloned as before.
- Service containers left by a run that was killed are removed by the next
  run. One holding a service's declared port made every later run's
  services fail to start.
- `--job` works out the setup again for the jobs it keeps, instead of
  filtering it: an install could stay marked not to run while its twin that
  did was dropped.

## 0.5.1

- The copies of finished units are deleted one at a time, across runs, at the
  lowest CPU priority (`nice -n 19`; the turns are taken with `lockf` on
  macOS). Many units ended at once and a dozen `rm -rf` of copies holding
  `node_modules` ran side by side, taking several cores, and as many again in
  fseventsd and the kernel, from the jobs still running.

## 0.5.0

- `.local-ci.toml` at the repository root, read from the commit under test like
  the workflows. `workflows-dirs = [".ci/workflows"]` reads the workflows from
  those directories instead of `.github/workflows`, so a repository can move
  its workflows where GitHub Actions does not look and run its checks with
  local-ci alone. `--workflows-dir` still adds to them. The workflows of the
  first directory are named by their file name in the output, as those of
  `.github/workflows` were. An absolute path, a path outside the repository,
  an empty list, a directory with no `.yml` / `.yaml` file at the commit, and
  an unknown key are errors. Without the file nothing changes.

## 0.4.1

- Worktree copies are registered one at a time per repository, across runs.
  When many units made their copies at the same moment, `git worktree add`
  read another copy's half-written entry and the unit ended in `error`
  ("failed to read .git/worktrees/.../commondir").

## 0.4.0

- A `services:` host port that the workflow never names (no `localhost:<port>`,
  no `*_PORT` value, no `${{ job.services... }}`) is bound as declared instead
  of moved to a free port. The code reaching the service by that port as its
  default could not find it before.
- Exclusive jobs no longer bind the fixed ports a workflow writes down. A number
  in a `*_PORT` variable of the job's `env`, or `TEST_DB_PORT=15432` in a
  script, is given a free port and rewritten everywhere the job uses it.
  `KEY_PORT=<port>` in a script is now rewritten for `services:` ports too.
- `docker compose -p <name>` and `COMPOSE_PROJECT_NAME=<name>` (in a script or
  in `env:`) in exclusive jobs get a suffix of the run, so the clean-up no
  longer stops a project of the same name that you started yourself. Only a
  `-p` before the subcommand counts, so `docker compose exec db mkdir -p tmp`
  is left alone, and every `docker compose` command of a line is seen, not just
  the first.
- With portool and a `.portool.toml`, exclusive jobs without `services:` get a
  port block of their own copy (`.env.portool` in their environment) and give
  it back afterwards; the block portool's hook takes for the run's worktree is
  given back too. Jobs with `services:` get none: their database is the
  service, and a script that honours portool's ports would look for its own.
  `--no-portool` turns it off.
- With canirun, the entries of a matrix run at once, each in its own copy of
  the workspace, instead of one after another, up to `strategy.max-parallel`.
  With `fail-fast`, once an entry fails or errors the others skip their
  remaining steps (`if: always()` steps still run) and are reported as skipped.
  Entries whose names come out the same get ` #<n>`, so their logs stay apart.
- With portool and a `.portool.toml`, exclusive jobs without `services:` no
  longer take the per-repository lock, so integration and e2e jobs that start
  their own containers run beside each other and beside another run of the
  same repository. Units with a `services:` job keep the lock. A job that still pins something
  rewriting cannot reach takes the lock: a Compose file with `container_name:`
  or a literal host port, a Compose file named by a variable, or
  `docker run --name` / `-p <host port>:`.
- `--containers <n>` (default 2): exclusive jobs that may run at once on the
  machine, across all runs, so their databases do not pile up while the tests
  wait for CPU.
- Jobs whose scripts run Playwright, Cypress or `test:e2e` / `test:int` are
  exclusive even when their name does not say so.
- A step whose `canirun` call failed on its ledger lock timeout, before the
  command started, is tried again (up to three times).

## 0.3.0

- `--workflows-dir <dir>` also reads the workflows in another directory of the
  repository, for checks that should only run locally. They are named by their
  path in the output, so a file name used in both places stays distinct.
- Each unit runs in its own copy of the worktree, cloned after setup, instead
  of all units sharing one. A job that edits tracked files for a while (a
  negative control, a formatter, mutation testing) made the jobs running beside
  it fail; `--parallel 1` was the only way around it.
- The `npm` wrapper keys its "installed once" marks by the directory relative to
  the workspace, so the copies keep the installs done in setup.

## 0.2.0

- `--include-disabled` runs workflows that are disabled on GitHub while keeping
  the `paths` / `paths-ignore` filter (`--all` already did both).

## 0.1.0

First release.

- `local-ci plan` / `local-ci run` / `local-ci status`.
- Picks workflows the way GitHub does for a pull request (`types`, `branches`,
  `paths`, `paths-ignore`, workflows disabled on GitHub), or all of them with
  `--all`.
- Runs in a throwaway worktree of the commit; install steps run once; units of
  jobs run in parallel, exclusive ones under a per-repository lock.
- Expressions, matrices (including ones computed from `needs`), file commands,
  job outputs, `services:` on free host ports, `docker compose` projects
  isolated and cleaned up.
- Wraps steps in `canirun exec` when canirun is installed.
- Short text report, JSON result, logs per step, `local-ci` commit status.
