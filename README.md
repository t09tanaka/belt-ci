# belt

[![CI](https://github.com/t09tanaka/belt-ci/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/t09tanaka/belt-ci/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/belt-ci.svg)](https://crates.io/crates/belt-ci)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![MSRV](https://img.shields.io/badge/MSRV-1.89-orange.svg)](Cargo.toml)

**Run your GitHub Actions CI on your own machines before you push. Start with
one machine and no configuration file. Add the other Macs and Linux boxes on
your LAN when you want more.**

`belt` is a single binary for macOS and Linux (arm64 and x86_64). It reads the
workflows in `.github/workflows`, runs their jobs on your machine or on the
other members of your group, and can post the result as a GitHub commit
status. A durable queue keeps runs across restarts. Each machine admits work
against its own CPU and memory budget, so parallel builds take turns instead
of overloading it. A passed run with the same inputs is reported again without
running anything.

- **Zero configuration on one machine.** `belt init` registers a per-user
  service (a LaunchAgent on macOS, a systemd user unit on Linux). No
  configuration file is needed.
- **From one machine to a LAN group.** Every member runs the same binary and
  can submit work. Workers are reached over SSH, and belt opens no network
  port of its own.
- **Pre-push CI.** `belt ci` captures your working tree (or a commit), plans
  the workflows that the event would trigger, and runs the jobs on your
  machines.
- **No rerun of a passed run.** A run whose source, plan and toolchains match
  an earlier passed run is reported from that run. `--no-cache` turns this
  off.

> belt is pre-1.0. The command line, the configuration and the on-disk
> formats can still change between minor versions. See [CHANGELOG.md](CHANGELOG.md).
> This README and `docs/` describe the `main` branch, which is at 0.7.5.

## Quick start

**Install** with any one of these (macOS and Linux, arm64 and x86_64):

```sh
# Homebrew
brew install t09tanaka/tap/belt

# Prebuilt binary (installs into ~/.local/bin; checks the release's .sha256)
curl -fsSL https://raw.githubusercontent.com/t09tanaka/belt-ci/main/scripts/install.sh | sh

# Prebuilt binary through cargo-binstall
cargo binstall belt-ci

# From source (stable Rust 1.89 or newer)
cargo install --locked belt-ci
```

Then:

```sh
# 1. Register the resident for your user (coordinator + local worker)
belt init
belt doctor

# 2. Run your repository's workflows locally
cd your-repo
belt ci
```

Output from this repository's own workflow (belt 0.7.3, five jobs of
`.github/workflows/ci.yml`; the second command has the same inputs, so the
earlier passed run is reported again):

```text
$ belt ci -j lint -j security -j msrv -j msrv-portool --snapshot commit --ref HEAD --no-status --no-cache
lint: success
msrv: success
lint: success
security: success
msrv-portool: success
run_01M9T80H0QDRXCSY7TCW2Y2X94 settled

$ belt ci -j lint -j security -j msrv -j msrv-portool --snapshot commit --ref HEAD --no-status
belt ci: reusing run run_01M9T80H0QDRXCSY7TCW2Y2X94: it passed with the same source and plan (--no-cache runs it again)
lint: success
msrv: success
lint: success
security: success
msrv-portool: success
run_01M9T80H0QDRXCSY7TCW2Y2X94 settled
```

`belt ci` exits with a non-zero code when the run fails, and also when no
workflow is triggered by the changes. To run it before
every push, install a Git `pre-push` hook:

```sh
belt hook install
```

The hook runs `belt ci` first. `belt hook status` and `belt hook uninstall`
show and remove it. On a machine where `belt init` was never run, `belt ci`
still works: it plans and runs the commit (`HEAD`, or `--ref`) here with the
embedded local-ci. With `belt init` done, `belt ci` tests the working tree,
including uncommitted changes, unless you pass `--snapshot commit --ref HEAD`.

The prebuilt archives (`belt-vX.Y.Z-<target>.tar.gz`, each with a `.sha256` and a
SLSA build provenance attestation) are attached to every release from 0.7.0 on;
earlier releases are source-only (`cargo install`).

See [docs/getting-started.md](docs/getting-started.md) for the full
walk-through, including adding a second machine.

## How it works

```mermaid
flowchart LR
    subgraph you["Your machine (member)"]
        CLI["belt ci / belt exec"] -->|Unix socket| R["resident<br/>coordinator + local worker"]
        R --> DB[("SQLite<br/>coordinator.db")]
        R --> S1["belt supervise<br/>(one per attempt)"]
    end
    subgraph peer["Another member"]
        W["resident<br/>worker"] --> S2["belt supervise"]
        W --> WDB[("SQLite<br/>worker.db")]
    end
    R -->|"ssh … belt worker --stdio<br/>group-key proof, sources, logs"| W
```

- **Group of equal members.** Each machine runs one resident that is both a
  coordinator (for the runs its user submits) and a worker (for anyone in the
  group). The machine that submitted a run keeps that run's record in its own
  SQLite database. There is no central server and no consensus protocol.
- **Source capture.** A run starts from a verified snapshot of your working
  tree or of a commit. Workers receive only the Git objects and files they do
  not already have.
- **Placement.** The coordinator asks each eligible worker for a forecast and
  places each task where it is predicted to finish first. A task that has
  waited too long on a busy worker can move to an idle one.
- **Admission.** On each worker, every step waits for a share of that
  machine's CPU and memory budget (the embedded task-traffic-controller).
- **Transport.** Members talk only over SSH (`belt worker --stdio`). belt
  opens no TCP or UDP listener; local clients use Unix sockets.

Details: [docs/architecture.md](docs/architecture.md).

## Compared with other ways to run CI

| | belt | GitHub-hosted runners | `act` |
|---|---|---|---|
| Where jobs run | Directly on your machines (macOS and Linux), as your user | Fresh GitHub-managed VMs | Docker containers on one machine |
| Several machines | Yes: LAN group, placement by predicted finish time | Yes: GitHub's fleet | No |
| Uses your local caches and toolchains | Yes (missing versions are installed through your `mise` and `rustup`) | No (`actions/cache` over the network) | No (runner images in containers) |
| Reports a passed run again without running | Yes (same source, plan and toolchains) | No | No |
| Third-party JavaScript, Docker and composite actions | Not run (the step is skipped); local composite actions and reusable workflows run | Yes | Yes |
| `secrets.*` | Only `GITHUB_TOKEN` (from `gh auth token`) | Yes | Yes (passed in by you) |
| Job `container:` | Yes, with Docker on the worker | Yes | Yes |
| Isolation between jobs and the host | None: not a sandbox | VM per job | Container per job |
| GitHub commit status | Yes, through your `gh` login | Yes (checks) | No |
| Cost | Your hardware | Billed minutes on private repositories | Your hardware |

belt is for fast feedback before you push, on hardware you trust. It does not
replace a hosted runner when you need clean-room isolation, arbitrary
marketplace actions or workflow secrets. Every difference is listed in
[docs/github-actions-compatibility.md](docs/github-actions-compatibility.md).

## Measured numbers

A selection of the measurements in the repository. Each is one sample, so
read them as orders of magnitude and not as guarantees.

| What | Result | Conditions | Source |
|---|---|---|---|
| A 13-job CI commit on two machines, 0.1.0 compared with the final 0.1.0 candidate | 1465.5 s → 1043.3 s (28.8% shorter) | 12-core Mac and 8-core Mac mini; runs back to back; load not identical | [docs/performance-0.1.0.md](docs/performance-0.1.0.md) |
| Gap between the two machines' last finish in the same comparison | 705.4 s → 70.8 s | as above | [docs/performance-0.1.0.md](docs/performance-0.1.0.md) |
| Release binary size, macOS arm64 | 40.5 MiB → 28.8 MiB (0.6.0: thin LTO, one codegen unit, stripped) | | [CHANGELOG.md](CHANGELOG.md) |
| Frozen-toolchain checks across three workers at 300 ms each | 914 ms → 365 ms (0.5.0: asked in parallel) | | [CHANGELOG.md](CHANGELOG.md) |
| Five jobs of this repository's `ci.yml` (`lint` twice, `security`, `msrv`, `msrv-portool`), belt 0.7.3, `--no-cache` | 77.2 s, all five succeeded | Commit `a2afc01b`; 12-core Apple Silicon Mac with warm cargo and toolchain caches; a second machine was connected, but placement predicted the local one would finish sooner | [ci.yml](.github/workflows/ci.yml) |
| The same five jobs run again with unchanged inputs (result reuse) | 5.5 s, nothing executed | as above | as above |
| The same five jobs on GitHub-hosted runners | `security` 18 s, `portool MSRV` 23 s, `MSRV` 93 s, `lint (ubuntu-latest)` 94 s, `lint (macos-latest)` 349 s of execution; 17 min 42 s from start to finish, 11 min 53 s of it queued | Same commit; run `49257337326` | [Actions run](https://github.com/t09tanaka/belt-ci/actions/runs/49257337326) |

The belt and GitHub figures are not like for like. belt ran on a warm local
machine, and both `lint` jobs, including the one that runs on `ubuntu-latest`
on GitHub, ran on macOS. The hosted run started from clean VMs and waited in
a queue. It is one sample of each. No measured comparison against `act` is
published here yet.

## What is in the binary

belt embeds four tools, each also published as its own crate. You do not need
to install them separately:

| Tool | What it does | belt subcommand |
|---|---|---|
| [local-ci](crates/local-ci) | Plans and runs GitHub Actions workflows locally | used by `belt ci` |
| [task-traffic-controller](crates/task-traffic-controller) | CPU and memory admission for heavy commands | `belt traffic <args>` |
| [fast-worktree](crates/fast-worktree) | Git worktrees with dependencies ready in seconds | `belt worktree <args>` |
| [portool](crates/portool) | Per-worktree ports, Compose project names and databases | `belt port <args>` |

`belt worktree`, `belt port` and `belt traffic` pass every argument to the
tool unchanged and exit with its exit code. `belt workers diff` shows the
version of each tool a worker runs.

## Documentation

| Document | For |
|---|---|
| [Getting started](docs/getting-started.md) | One machine, the resident, a pre-push hook, a second machine |
| [Architecture](docs/architecture.md) | Roles, persistence, source capture, scheduling, wire protocol |
| [Security](docs/security.md) | Trust model, keys, SSH, secrets, policy, audit log, supply chain |
| [Enterprise deployment](docs/enterprise-deployment.md) | systemd and launchd, firewall and SSH, key rotation, metrics, audit, upgrades |
| [GitHub Actions compatibility](docs/github-actions-compatibility.md) | What `belt ci` runs, skips and refuses |
| [WSL2](docs/wsl2.md) | Using the Linux build on Windows through WSL2 |
| [Linux and ephemeral workers](docs/linux-and-ephemeral-workers.md) | systemd units, system workers, workers that exist for one session |
| [SECURITY.md](SECURITY.md) | Reporting a vulnerability |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Building, testing and changelog fragments |

The full design specification ([docs/spec.md](docs/spec.md)) and the
implementation plan ([docs/plan.md](docs/plan.md)) are in Japanese.

## License

MIT. See [LICENSE](LICENSE). The embedded fast-worktree and portool are
copyright © 2026 Takuto Tanaka and distributed under the same license.
