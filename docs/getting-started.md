# Getting started

This guide takes you from nothing to a two-machine group:

1. [Install belt](#1-install)
2. [Run a command without a resident](#2-run-a-command-without-a-resident)
3. [Register the resident with `belt init`](#3-register-the-resident)
4. [Run your CI with `belt ci`](#4-run-your-ci)
5. [Run CI before every push](#5-run-ci-before-every-push)
6. [Watch, wait and fetch results](#6-watch-wait-and-fetch-results)
7. [Add a second machine](#7-add-a-second-machine)

belt runs on macOS and Linux, on arm64 and x86_64. Windows is not supported.
On Windows, see [wsl2.md](wsl2.md).

## 1. Install

Pick one. All four give you the same `belt` executable.

| Method | Command | Needs |
| --- | --- | --- |
| Homebrew | `brew install t09tanaka/tap/belt` | Homebrew (macOS, Linux) |
| Prebuilt script | `curl -fsSL https://raw.githubusercontent.com/t09tanaka/belt-ci/main/scripts/install.sh \| sh` | `curl` |
| cargo-binstall | `cargo binstall belt-ci` | [cargo-binstall](https://github.com/cargo-bins/cargo-binstall) |
| From source | `cargo install --locked belt-ci` | Stable Rust 1.89 or newer |

Check the install:

```sh
belt --version
```

**Prebuilt binaries** (0.7.0 and later). Each release carries
`belt-vX.Y.Z-<target>.tar.gz` archives for `aarch64-apple-darwin`,
`x86_64-apple-darwin`, `aarch64-unknown-linux-gnu` and
`x86_64-unknown-linux-gnu`, each with a `.sha256`, plus a CycloneDX SBOM and
the Homebrew formula file (`belt.rb`). Releases before 0.7.0 have no archives;
use the source install for those. The script installs into `~/.local/bin`; set
`BELT_INSTALL_DIR` to change it, or `BELT_VERSION=vX.Y.Z` for a specific
release. The installer checks the archive against the release's `.sha256`
before it unpacks it. To check who built the archive, verify its build
provenance (see [security.md](security.md#supply-chain)):

```sh
gh attestation verify belt-vX.Y.Z-aarch64-apple-darwin.tar.gz --repo t09tanaka/belt-ci
```

**From source.** Cargo installs the executable as `belt`, normally in
`~/.cargo/bin`. To build from a checkout, run
`cargo install --locked --path .` at the repository root.

**Shell completion and updates** (0.7.0 and later):

```sh
belt completions zsh > "${fpath[1]}/_belt"   # also bash, fish, powershell, elvish
belt self-update --check                     # is a newer release out?
belt self-update                             # replace this executable with it
```

`belt self-update` replaces only the executable you run. On a machine with a
resident, `belt upgrade` then moves the resident to the new build. An
executable managed by Homebrew or Nix is left to that package manager.

## 2. Run a command without a resident

Without `belt init`, `belt exec` runs a command directly in the current
directory, under the machine's CPU and memory budget:

```sh
belt exec -- /usr/bin/printf 'hello from belt\n'
belt --json exec --local -- /usr/bin/true     # JSON result with "mode":"direct"
```

A direct command creates no snapshot and no run ID. Belt says on stderr where
the command ran.

`belt exec --in-place --local -- <command>` is a drop-in replacement for
`task-traffic-controller exec -- <command>`, with or without a resident. The
command runs in the current directory, on the live files, with your
environment and stdin. Output is streamed and the command's exit code is
returned (or 128 plus the signal that ended it). It waits for the machine
budget in the same ledger as other belt tasks and the standalone
task-traffic-controller. Unlike `task-traffic-controller exec`, the whole
command tree stops when belt receives SIGTERM, SIGINT or SIGHUP, or is
killed. The command runs in a process group of its own.

## 3. Register the resident

`belt init` configures this machine as a coordinator with a local worker. It
creates a one-member group with its own key, registers a per-user service and
starts it:

```sh
belt init                 # member name defaults to the short host name
belt init --name studio   # or choose one (workers rename changes it later)
belt doctor
```

`belt init` gives this machine's worker a random, permanent id such as
`wrk_01JH3Q8Z4V6X2M9K7T5R1B0C3D`, and records the name you chose as its
display name (`local_worker_display_name` in `config.toml`). Output for people
shows the name; `--json` output carries the id as well. A group set up with
belt 0.7.1 or earlier keeps the names it was given as ids; nothing has to be
migrated.

| | macOS | Linux |
|---|---|---|
| Service | LaunchAgent in `~/Library/LaunchAgents` | systemd user unit in `~/.config/systemd/user/` |
| Label | `io.github.t09tanaka.belt.local.<uid>.<hash>` | same name, `.service` |
| Configuration directory | `~/.config/belt/` (or `$XDG_CONFIG_HOME/belt/`) | same |
| Coordinator state | `~/.local/state/belt/coordinator/` (or `$XDG_STATE_HOME/belt/coordinator/`) | same |
| Worker state | `~/.belt/` | same |

No configuration file is needed. `~/.config/belt/config.toml` is optional;
`belt init` creates it only to record the display name.

The service takes its `PATH` from your login shell when it is registered. If
you install a tool later, run `belt upgrade --refresh-env`.

On macOS, `belt doctor` warns when `PATH` holds directories under
`~/Documents`, `~/Desktop`, `~/Downloads` or iCloud Drive (`protected_path`).
A background service may not be allowed to read them.

On Linux, keep the resident running after you log out:

```sh
loginctl enable-linger "$USER"
```

`belt doctor` reports the `linger` check until this is set.

With a resident, `belt exec` sends the command to the queue:

```sh
belt exec -- pwd          # runs on the local worker from a snapshot of your checkout
```

## 4. Run your CI

From a Git repository with workflows in `.github/workflows`:

```sh
belt ci plan              # what would run, without running
belt ci                   # capture, plan, run, report
```

- `belt ci` captures the working tree by default, including uncommitted
  changes. `--snapshot commit --ref <rev>` tests a commit instead.
- Workflows triggered by `push` and `pull_request` are planned. `paths` and
  `paths-ignore` filters compare your changes with the merge base of
  `origin/<base>`. `--all` ignores those filters.
- `--base <branch>` names the pull request target branch. Without it, belt
  uses the default branch of `origin`.
- The result is posted as a GitHub commit status (context `local-ci`) through
  your `gh` login. This happens only when the tested tree is a commit of the
  GitHub repository you captured from. `--no-status` turns it off, and
  `belt ci status <run> --post` posts it later.
- When an earlier run with the same source and plan passed, belt prints
  `belt ci: reusing run <run id>` and runs nothing. `--no-cache` runs anyway.
- On a machine where `belt init` was never run, `belt ci` and `belt ci plan`
  plan and run the commit (`HEAD`, or `--ref`) here with the embedded
  local-ci, and say so on stderr. A working-tree snapshot, `ci plan --run`,
  `ci plan --placement` and `ci status` need `belt init`.

A CI job sees the captured source only, as on GitHub Actions. Ignored local
files (such as `.env`) never reach it. Read
[github-actions-compatibility.md](github-actions-compatibility.md) before you
rely on a result. Steps that use unknown actions or secrets are skipped, not
run, and the job can still pass.

**When no worker can run a job.** A task goes only to a worker that has what
it needs: the OS and architecture the project requires (`[execution] requires`
in `.belt.toml`; `runs-on` is not used), the tools and toolchains (or the ability
to install them), and, for `services:`, a Docker engine that answers. To ask
the resident which members would take each task, and why the others would
not, without running anything:

```sh
belt ci plan --placement   # exits 68 when some task fits no member
```

## 5. Run CI before every push

`belt hook install` writes a `pre-push` hook that runs `belt ci` first.
`--hook pre-commit` writes a `pre-commit` hook instead, and `--all` makes the
hook run `belt ci --all`:

```sh
belt hook install
belt hook status
belt hook uninstall
```

A shell hook that is already there keeps all it had. Another kind of hook is
refused unless you pass `--force`, which moves it aside and runs it after
`belt ci`. `uninstall` removes only belt's block. A `core.hooksPath` outside
the repository, or one that belongs to Husky, is not written to.

The push goes ahead only when `belt ci` exits 0. A run that matches an earlier
passed run is reported without running, so pushing the same commit again is
quick. A push whose changes trigger no workflow (for example, every workflow
is left out by its `paths` filter) makes `belt ci` fail with "the plan has no
task", so the hook stops that push too. To skip the hook once, use
`git push --no-verify`.

## 6. Watch, wait and fetch results

```sh
belt top                  # live view of members, runs and tasks (q to quit)
belt top --all            # also open runs with nothing running or waiting
belt ls                   # runs and tasks
belt show <id>            # one run or task
belt logs <task> --follow # stream a task's log
belt wait <id>            # block until it ends
belt cancel <id>
belt retry <task>         # retry a terminal attempt
belt outputs <task> --dir out/
belt submit -- make test  # enqueue without waiting
```

`belt --json <command>` prints a structured result on stdout and keeps
progress on stderr. `belt --json top` prints one snapshot.

## 7. Add a second machine

Members talk over SSH. The machine that sends work must be able to log in to
the other one with a key and no password prompt (belt runs `ssh` with
`BatchMode=yes`). On macOS, turn on **Remote Login** on the machine you add.
belt never edits `~/.ssh`.

### Send work to another machine

From the machine you already set up:

```sh
belt workers add mini-1 --ssh me@mini.local --install
belt workers              # list the workers by name
belt workers rename mini-1 mini-2   # show it as mini-2; its id does not change
belt doctor               # checks that each worker is reachable
```

`workers add mini-1` gives the new worker a random id (`wrk_...`) and records
`mini-1` as its display name. If `--install` fails part way, run the same
command again: it sends the same id. Adding `mini-1` again later re-adds that
worker; adding a different name is a new worker. A machine that already has a
worker (one set up with belt 0.7.1 or earlier, whose id is its name, or one
another machine added) is added by that id: `belt workers add mac --ssh
me@mac.local --id mac`. When such a host refuses a new id, the error names
its id.

`--install` does not need belt on the other machine. It streams this machine's
own binary over SSH, checks its SHA-256 and version, installs the worker
service there, and adds a `[[workers]]` entry to your `config.toml`. The other
machine needs `sh`, and `sha256sum` or `shasum`.

This works only when both machines have the same OS and architecture. For a
different platform, name a build of the same version:

```sh
belt workers add linux-box --ssh ci@linux-box.local --install \
    --binary target/x86_64-unknown-linux-gnu/release/belt
```

From 0.7.0 you can use `--download` instead. It fetches that
release's archive for the target and checks it against the `.sha256`. On a Linux worker, enable lingering for the worker's user (see
above).

`belt workers rename <target> <new_name>` gives a worker a display name.
`<target>` is the worker id or its current display name. The other
`belt workers` commands that name an existing worker then take either, and `belt workers`, `belt top` and `belt show` show
the display name; `--json` output keeps the id. The worker id and its learned
history do not change, and nothing is restarted. The name is kept as
`display_name` in the worker's `[[workers]]` entry (`local_worker_display_name`
in `[coordinator]` for this machine's own worker). Giving the worker its own id
removes the display name.

When you retire a machine (forget it and remove its `[[workers]]` entry, or
remove it with `belt group rotate-key --remove`), you can register its
replacement under the same name right away. The replacement gets a new id, so
nothing recorded for the old machine (its retired identity, its learned
timings) applies to it.

### Let both machines submit work

To let the second machine send work too, install belt there, run `belt init`
on it, and join the group through the first machine:

```sh
# on the second machine
belt init
belt group join me@studio.local
belt group               # group id, key generation and members
```

`belt group join` registers both directions. Each machine must be able to
reach the other over SSH. `--ssh <dest>` tells the others how to reach the
joining machine; the default is `<user>@<hostname>`.

### Next steps

- [architecture.md](architecture.md): what runs where, and why.
- [enterprise-deployment.md](enterprise-deployment.md): system workers, key
  rotation, metrics, audit and upgrades.
- [linux-and-ephemeral-workers.md](linux-and-ephemeral-workers.md): workers
  that live only for one session, such as a laptop or a container.
