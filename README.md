# belt

Run CI and development commands on one machine or share work with other members of your LAN. Each initialized member can submit work. The resident manages queued runs, cancellation and crash recovery.

Status: in development. The specification (Japanese) is in [docs/spec.md](docs/spec.md), with progress and remaining acceptance work in [docs/plan.md](docs/plan.md).

## What you get on one machine

You do not need a LAN to use belt. A single `belt` install gives one machine all of the following:

- **Run your CI locally.** `belt ci` plans and runs your repository's GitHub Actions workflows on your machine. It can post the result as a GitHub commit status.
- **No overload from parallel work.** Builds and tests wait for a share of the machine's CPU and memory, so several at once take turns.
- **Fast, isolated worktrees.** Each run gets its own Git worktree with dependencies ready in seconds.
- **No port collisions.** Each worktree gets its own ports and local resources, such as the Compose project name and database, so dev servers and integration tests in parallel worktrees do not collide.

Each feature also exists as a standalone tool. belt links all four, so you do not need to install them:

| Feature | Standalone tool |
|---|---|
| Local CI | [local-ci](https://github.com/t09tanaka/local-ci) |
| Resource admission | [task-traffic-controller](https://github.com/t09tanaka/task-traffic-controller) |
| Fast worktrees | [fast-worktree](https://github.com/t09tanaka/fast-worktree) |
| Per-worktree ports | [portool](https://github.com/t09tanaka/portool) |

Workspace hooks and commands can call `fast-worktree` and `portool` directly. `belt workers diff` shows the version of each linked tool. Embedded fast-worktree and portool are copyright © 2026 Takuto Tanaka and distributed under the [MIT license](LICENSE).

## Install

Install the package `belt-ci` from crates.io with the stable Rust toolchain:

```sh
cargo install --locked belt-ci
belt --version
```

To build from a checkout instead, run `cargo install --locked --path .` from the repository root. Cargo installs the executable as `belt` (normally in `~/.cargo/bin`).

### Prebuilt binaries

Releases after 0.6.0 carry `belt` built for macOS and Linux on arm64 and x86_64
(`belt-vX.Y.Z-<target>.tar.gz`, each with a `.sha256`), a CycloneDX SBOM and a
Homebrew formula (`belt.rb`). Any of these installs one, without building:

```sh
# into ~/.local/bin (BELT_INSTALL_DIR to change it, BELT_VERSION=vX.Y.Z for another release)
curl -fsSL https://raw.githubusercontent.com/t09tanaka/belt-ci/main/scripts/install.sh | sh
# with cargo-binstall
cargo binstall belt-ci
```

The installer and `belt self-update` check the archive against the release's
`.sha256` before unpacking it. That checksum comes from the same release, so it
proves the download intact; the build provenance attested by the release
workflow shows which commit and workflow built it:

```sh
gh attestation verify belt-vX.Y.Z-aarch64-apple-darwin.tar.gz --repo t09tanaka/belt-ci
```

### Shell completion and updates

```sh
belt completions zsh > "${fpath[1]}/_belt"   # also bash, fish, powershell, elvish
belt self-update --check                     # is there a newer release?
belt self-update                             # replace this executable with it
```

`belt self-update` replaces only the executable it runs from; on a machine that
runs the resident, `belt upgrade` then moves the resident to the new build. An
executable installed by Homebrew or Nix is left to that package manager.

## First run on one machine

### Run in the current directory

On a Mac with no belt coordinator or worker agent running, run a command in your current directory:

```sh
belt exec -- /usr/bin/printf 'hello from belt\n'
```

This prints `hello from belt` on stdout. Belt reports direct execution on stderr and uses the same host admission budget as `task-traffic-controller exec`. A direct command creates no snapshot or run ID.

```sh
belt --json exec --local -- /usr/bin/true
```

The JSON result includes `"mode":"direct"` and `"exit_code":0`. Once a coordinator is running, `--local` pins execution to your own worker and the command follows the normal snapshot and run lifecycle.

### Replace `task-traffic-controller exec`

`belt exec --in-place --local -- <command>` is a drop-in replacement for `task-traffic-controller exec -- <command>`, with or without a resident running. The command runs in your current directory, on the live files, with your own environment (your `PATH` and every variable you set), your stdin, and stdout and stderr streamed as they come. The exit code is the command's, or 128 plus the signal that ended it. It waits for the machine budget in the same ledger as other belt tasks and the standalone CLI (a waiting notice goes to stderr), and creates no snapshot, run, log or `belt top` entry.

Unlike `task-traffic-controller exec`, the whole command tree stops with its caller. When the `belt` process receives SIGTERM, SIGINT or SIGHUP, or is killed with SIGKILL, the command and everything it started stop at once (a process still running 3 seconds after the SIGTERM is killed). This is for commands run as background jobs that a harness kills later. The command runs in a process group of its own, so a terminal's Ctrl-C reaches it through belt; when stdin is a terminal belt stays in the terminal's group instead and the terminal delivers the signals itself, which stops a tree on Ctrl-C and hangup but not when belt is killed with SIGKILL. A signal that the caller started with ignored (SIGINT in a background job of a non-interactive shell) stays ignored. The command gets each stop signal once. Because it runs in its own session without a controlling terminal, it cannot prompt through `/dev/tty` (this is not the case when stdin is a terminal, where belt is not used this way). A background process the command leaves running after a normal exit is not stopped, as with `task-traffic-controller exec`; only a stop signal or the death of the caller stops the tree.

Differences from `task-traffic-controller exec`: it needs the `belt` binary rather than the smaller standalone one (it needs no resident, and runs the same with or without one); the first line of stderr says where the command ran; `--profile`, `--requires`, `--snapshot` and `--ref` still need a run, so with `--in-place --local` they go to the resident (or are refused when none runs); `--in-place` without `--local` still makes an in-place run on the resident's local worker.

### Run CI before you push

`belt ci` runs right away, even before `belt init`: on a machine that was never initialized it plans and runs the commit with the embedded local-ci and says so on stderr. Pick workflows and jobs with `-w`/`--workflow` and `-j`/`--job` (repeatable), add `--junit report.xml` for a JUnit report, and `--tail N` to change how many log lines of a failed job are shown under it (30 by default). A run of part of the plan posts no GitHub status.

```sh
belt ci -j test --junit report.xml
belt hook install      # a pre-push hook that runs belt ci (an earlier pass is reused at once)
belt hook status
belt hook uninstall    # takes out belt's block; the rest of your hook stays
```

`belt ls` and `belt show <run|task>` print tables for a person; `--json` prints the same envelope as before.

### Run with a durable queue

To use the durable queue, initialize the resident for your user, then check its status:

```sh
belt init
belt doctor
```

From a Git project you want to run a command in, try:

```sh
belt exec -- pwd
```

With no remote workers configured, the local worker runs the command. Use `belt top` in a second terminal to follow longer jobs.

## Watch workers and tasks

Run `belt top` in a terminal to follow the work. The top line shows the time and how many tasks are running, waiting and failed (a read error shows there in red). The `members` section lists each member with its connection, cores, memory, how many tasks it is running and which projects they belong to. The `runs` section groups the open runs that have a task running or waiting by project, newest first; `belt top --all` shows every open run, including those whose tasks all ended (a run with a failure stays open) and a matrix job whose variants all ended. Each run shows its project, branch, kind (the workflow name such as `ci.yml`, or `exec`), run ID, how many tasks are done, how many failed, and its elapsed time. On a wide terminal it also shows when and from which member the run was thrown. Under it, each task has one line with its job, member, executable name, state and elapsed time; a waiting task also says why no member took it (for example `mac full`), and a task that failed is kept in its run with its exit code. Tasks whose state is uncertain are listed apart in `uncertain`. Task details show the executable name. Commands wrapped in `portool exec` show the inner executable followed by `[portool]`. Runs recorded before the origin was kept show `-` for project and branch. The view refreshes every second. Set the period with `--interval 2`, scroll with the arrow keys, and quit with `q`, Esc, or Ctrl-C. Use `belt --json top` for one snapshot in a pipeline; it adds `runs`, `failures`, `succeeded`, `waiting` and `local_worker` to the task list, and each task carries `attempt_created_at_ms`.

### When no worker can run a job

A task is placed only on a worker that has what it needs: its OS and architecture, the tools and toolchains it sets up (or can install), and for a job with `services:` a Docker engine that answers on the worker's host (`docker_engine_v1`). When no worker takes a task of `belt ci` because each lacks something, kept refusing the task, or did not answer (and not because they are full), `belt ci` prints the task once to stderr as blocked, with each worker and why, and again only when a worker or a kind of reason appears that it has not said yet (not when only the wording changes); `belt top` shows the same reason.

The task fails, with that list as its reason, only when the answer is final: every configured worker and every group member this machine has recorded (until `belt group forget`; a member that is down keeps the task waiting) is connected, was looked at for the task, and lacks something it reported or refused for its own lasting reason (its OS, architecture or profile, a tool or toolchain it does not have and does not install; not a feature its build lacks, which an upgrade brings). It keeps waiting while any worker is not connected, runs an older build without the CI protocol features (a rolling upgrade brings them), still receiving the run's input, full, draining or silent, while a tool's probe gave no answer or the report has no entry for it, while a worker refused a toolchain for anything but what it measured (a baseline version that differs, a version neither its own tool nor any install can serve, said as `toolchain cannot be served: ...`; a refusal that may pass, such as a failed install, says `toolchain unavailable: ...`), and while only the Docker engine is missing: the engine is a live observation, probed once a minute, and a task with services waits until one answers.

## Embedded tools

Belt carries fast-worktree, portool and task-traffic-controller, so a machine with only belt installed can run them. Each subcommand passes every argument after it to the tool unchanged, including `--help` and `--version`, and exits with the tool's exit code:

```sh
belt worktree <args...>   # as fast-worktree <args...>, including belt worktree hook create
belt port <args...>       # as portool <args...>
belt traffic <args...>    # as task-traffic-controller <args...>
```

The Git hooks that `belt port init` writes run `~/.belt/bin/portool`, a link to the installed belt that follows `belt upgrade`. If the link is missing, the hook prints so and does nothing; it never runs a `portool` found on `PATH`. Any `belt port` command recreates the link.

## Development

The CLI surface is defined, but public orchestration commands remain under development. Unimplemented commands return `NOT_IMPLEMENTED` (exit code 70; with `--json`, an envelope with `schema_version` on stdout).

Use the current stable Rust toolchain for formatting and linting. The minimum supported compiler is Rust 1.89. Workers include fast-worktree and portool. Workspace hooks and commands use the versions shown by `belt workers diff`. The coexistence tests also exercise standalone installations. Resource admission uses task-traffic-controller 0.12.x (the worker shares the ledger of the same user's CLI, and another minor may change its format). The worker also reads that CLI's configuration file, so a key or value the 0.12 library rejects there fails every command the worker starts until the file is corrected. Initialize and check the worktree's portool allocation before starting services or integration tests.

Run the configured CI against committed HEAD:

```sh
local-ci run --include-disabled
```

Pure mutation and line coverage share `scripts/pure-modules.txt`. Mutation uses
`python3 scripts/mutation-run.py --shard 0/4` (repeat shards 1–3), selecting
module library tests plus the existing `config::` integration tests. Shared
toolchain parser tests live under `toolchain::tests::`; substring matches also
include a few library consumers such as `service::outputs::`. Actual integration
discovery fails if any selected test is outside `config::`. Normal CI on both
platforms and the coverage gate still execute the full test suite.

The runner pins cargo-schemata 0.8.0, limits baseline/test execution to 60 seconds
per binary/mutant (compilation is separate), and rejects missing, empty, surviving,
timed-out or unknown results. `python3 scripts/mutation-policy-test.py` checks the
real runner's Cargo arguments and rejects workflow bypasses and accidental extra
integration tests. Each shard uploads selected test names, `selection.json`
(run identity, counts and timings), `run.log` and the mutation report. Use the
repository's resource admission and portool entry when running locally.

## What a CI job sees

A `belt ci` job's workspace is the captured source alone, as on GitHub
Actions: ignored local files never reach it. Files that `belt exec` carries
into its workspace (the ignored files `.worktreeinclude` names, such as a
local `.env`, and `[source] secret_files`) are left out of a CI run and do not
change its source identity; `belt ci` says once on stderr how many it left
out. A job that needs such a file creates it in a step, as it would on GitHub
Actions.

## Pull request branch filters

`belt ci --base <branch>` (also accepted by `belt ci plan`) names the pull
request target branch that `pull_request` `branches` filters and
`github.base_ref` see. Without it, belt uses the default branch of the
checkout's `origin`; with no `origin/HEAD` and no `--base`, a workflow with a
branch filter is refused.

The same branch is the job's `origin/<base>`: a worker gives the workspace a
repository of its own holding the submitter's `refs/remotes/origin/<base>`,
so `git merge-base HEAD origin/main` answers as it does in the checkout the
run was sent from. That repository borrows the worker clone's objects but not
its local settings (`user.*`, `filter.*`, `core.hooksPath`, `submodule.*`,
`remote.origin.url`), its hooks, or its `info/` files other than `exclude`
and `attributes`; `origin` has no URL. When the clone or the worktree uses a
sparse checkout, per-worktree settings (`extensions.worktreeConfig`) or a
split index, the workspace stays a linked worktree of the clone without
`origin/<base>`, and the attempt carries a warning that says why.

## Distributed test jobs

`belt ci plan` identifies jobs that a worker can enumerate.
`belt ci plan --placement` (with `--all`, `--base` and `--json`) asks the
running resident, without running, recording or installing anything, which
members would take each task of the plan, and for every member that would
not, why and how to fix it, using the same decision as placement. Members that
are offline or not measured yet are listed as such, and tools a member has no
measured version of are named. It exits 0 when every task is placeable on some
member and 68 otherwise.
`belt ci plan --run <run-id>` reads the stored plan, including
the shard task IDs, test counts and reasons a job stayed whole. Discovery runs against the
captured source with the job's setup. After the parent receives the listing,
it releases the tests to run and keeps each shard's identity for retries.

Playwright and Cypress projects can declare their independent fixtures for
a specific job in the captured `.belt.toml`. Set `allow_retry`
when running a failed shard again is safe for the external resources it uses.

```toml
[[ci.sharding]]
workflow = ".github/workflows/browser.yml"
job = "browser"
isolation = "Each attempt creates a private database and browser profile."
allow_retry = true
```

## License

MIT

A separately provisioned persistent worker can run in the foreground with
`belt worker --input "$WORKER_INPUT"`. The retained input is private
and binds the cluster, worker identity, executable, key and captured configuration.
Its HOME and canonical worker state must match the `worker --stdio` bridge. The
bridge may disconnect while accepted work and its independent supervisor continue.
The parent snapshots explicitly registered workers from its private user
`config.toml` at startup. Each `[[workers]]` entry's `id` is the expected worker
identity; `ssh` is its SSH destination. The parent verifies cluster, identity and
protocol before attachment, forwards captured source and secrets on that link,
and reconnects without creating a replacement attempt. The remote executable is
`belt` on the remote PATH, through the fixed `worker --stdio` bridge.
SSH connection failures stay isolated from local work and other peers.

Registration changes require a parent restart. Automatic enrollment, worker
add/install and a Linux parent remain required follow-up work. The Linux systemd
user service backend and `worker --ephemeral` exist on the worker side; see
`docs/linux-and-ephemeral-workers.md`. Cluster keys and worker inputs are provisioned privately
out of band; a hello never enrolls an unknown identity.


Worker-link attachment is asynchronous: `Coordinator::attach(...).await` installs
a verified connection after any in-flight placement commit. `detach` and source
session resets use the same placement ordering. Forecasts remain outside this
fence, so a worker may still join during a running tick. Synchronous construction
and cost callbacks can use checked `try_attach`; a busy result installs nothing
and must be retried or handled, never treated as a successful attachment.
