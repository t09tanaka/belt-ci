# Architecture

This document describes how belt is built: the roles a machine plays, where
state lives, how sources reach workers, how tasks are placed and admitted, and
what goes over the wire. It describes the `main` branch, which is at 0.7.4.
The full specification, in Japanese, is [spec.md](spec.md).

## Roles

```mermaid
flowchart TB
    subgraph A["Member A (submits a run)"]
        CLI["belt CLI"] -->|"request.sock"| RA["resident<br/>coordinator role + worker role"]
        RA --- CDB[("coordinator.db")]
        RA --- WDBA[("worker.db")]
        RA --> SA["belt supervise<br/>(one per attempt)"]
    end
    subgraph B["Member B"]
        RB["resident<br/>coordinator role + worker role"] --- WDBB[("worker.db")]
        RB --> SB["belt supervise"]
    end
    RA -->|"ssh -T … belt worker --stdio<br/>→ ~/.belt/agent.sock"| RB
```

| Component | What it is |
|---|---|
| **Member** | A machine in a group. Every member runs the same `belt` binary and one resident. |
| **Resident** | A long-running process, registered as a LaunchAgent or a systemd user unit. It holds the coordinator role and the worker role. |
| **Coordinator** | The role that accepts runs from this machine's user, plans them, places tasks on workers and collects the results. The member that submitted a run is that run's coordinator. |
| **Worker** | The role that accepts tasks from any member of the group, prepares a workspace and runs them. It shares one admission budget across all members' work. |
| **Supervisor** | `belt supervise`, one separate process per attempt. It runs the steps, masks secrets in the output and writes the logs. It is not tied to the SSH session, so a dropped link does not kill the command. |
| **Upgrade guard** | A second service entry, registered during `belt upgrade`. It runs the previous build and rolls back if the new build does not commit in time. |
| **Ephemeral worker** | `belt worker --ephemeral`: a worker with no service that lives only as long as its process. It starts with a fresh identity and removes its state on exit. See [linux-and-ephemeral-workers.md](linux-and-ephemeral-workers.md). |

### A group of equals

There are no server and client machine types. Every member can submit work
and run work. Membership is holding the group key. Each member's
`[[workers]]` list in its `config.toml` says where *it* sends work. There is
no automatic discovery.

Each run has exactly one source of truth: the SQLite database of the member
that submitted it. Records are not replicated to other members, and there is
no consensus protocol such as Raft. If a member goes down, the runs it
submitted stop until it comes back. Runs of other members go on with the
remaining workers. A task held by a worker that cannot be reached stays
`unknown`. It is never placed again just because time passed.

### Attempt lifecycle

A task runs as one or more attempts. An attempt goes through `accepted →
preparing → ready → starting → active → finalizing → terminal`. It can reach
`cancelling` from any state that is not final. Terminal outcomes are
`succeeded`, `failed`, `cancelled`, `timed_out` and `interrupted`. Whether the
coordinator currently knows an attempt's state (`known`, `reconciling` or
`unknown`) is tracked apart from the execution state. A lost connection is
neither a failure nor "not run".

Each attempt holds a lease (`lease_seconds`, 60 by default) that its
coordinator renews. When the lease is not renewed, the worker stops the
attempt as `interrupted`.

## Persistence

Each member has two SQLite databases:

| Database | Path | Holds |
|---|---|---|
| Coordinator | `~/.local/state/belt/coordinator/coordinator.db` | Runs this member submitted: tasks, attempts, placements, events, group membership |
| Worker | `~/.belt/worker.db` | Attempts this member accepted from any member |

Both run in WAL mode with `synchronous=FULL` and `fullfsync`; belt refuses to
open a database that is not in WAL mode. Next to the coordinator database, the
state directory holds:

- `sources/`: captured manifests, objects and Git bundles.
- `results/<attempt>/`: results, logs and artifacts.
- `secrets/`: the secret bundles of open runs.
- `ci-plans/`: frozen CI plans.
- `parent/stats/`: measured costs used for forecasts.

Runs, events and results are deleted `retention_days` (7 by default) after a
run ends. On workers, caches have their own limits. For example, setup
templates are kept 14 days up to 20 GiB, and unused toolchains go after
14 days or above 20 GiB in total.

## Source capture and delivery

Every run starts from a captured, verified source:

- **Worktree** (default): tracked files with their staged and unstaged
  changes, deletions, the executable bit, symlinks, and untracked files that
  are not ignored. The original worktree, index and refs are never modified.
  If files change while they are captured, belt retries up to three times,
  and otherwise fails with `SOURCE_BUSY`.
- **Commit** (`--snapshot commit --ref <rev>`): the commit is checked out in a
  private repository. Since 0.6.0, all captures of one repository share one
  private Git repository.

A capture produces a manifest (path, mode, size and hash of each file) and a
`source_id`. Retries and re-placements reuse the same `source_id`. Files named
by `[source] secret_files` and `.worktreeinclude` are not part of the
snapshot. They travel separately and only for `belt exec` and `belt submit`
(see [security.md](security.md#secrets)).

Delivery sends a worker only what it lacks:

- The Git history goes as a Git bundle that leaves out commits the worker
  already has. The worker never fetches from a moving `origin`.
- Small files go in batches (up to 64 objects or 1 MiB per request). Larger
  ones go in 256 KiB chunks, with up to four in flight, and resume where they
  stopped.
- A bundle is kept 10 minutes and reused for other workers.

On the worker, the embedded fast-worktree builds the attempt's workspace. It
follows the project's `.fast-worktree.toml` and `.worktreeinclude`, or
`[prepare]` in `.belt.toml`. For CI, the workspace also gets the submitter's
`refs/remotes/origin/<base>`, so `git merge-base HEAD origin/main` answers as
it does in your checkout.

## Caching

| Cache | Key | Notes |
|---|---|---|
| Whole-run reuse (0.6.0) | belt build + source + every task as queued (plan, requirements, frozen toolchains, timeout) | A passed run is reported again (`belt ci: reusing run …`) unless a newer run with the same key failed. `--no-cache` or `[ci] no_cache` turns it off. |
| Job-level reuse | What a group of linked jobs runs and reads | A unit that passed within the last 24 hours is reported from that run (`[reused from <run>]`), and only the rest is queued. Plans with a matrix are reused only whole. Jobs whose `run:` scripts look like audits are never reused on their own. |
| `actions/cache` | The workflow's `key` and `restore-keys` | Kept on the worker's disk, by repository, OS and architecture. |
| Rust `target/` (0.6.0) | Repository, OS and architecture | Restored and saved automatically for pinned runs. |
| `node_modules` | Repository, OS and architecture | Plain `npm ci`, pnpm, yarn 1 and bun installs are restored as copy-on-write clones. |
| Source clones | Repository | `git gc` at most once a day per clone; unused private repositories are removed after 24 hours. |

## Scheduling and admission

Placement runs in one scheduler that serializes placement decisions:

1. Queued tasks are ordered by critical path: the longest
   chain of measured durations through the tasks that depend on them.
2. Workers are filtered by OS and architecture (`[execution] requires`; a
   workflow's `runs-on` is not used), profile, tools, toolchains, disk
   and, for `services:`, a Docker engine that answers (`docker_engine_v1`).
3. Each remaining worker is asked for a forecast, limited to one second. A
   worker that does not answer in time is left out for that round.
4. The task goes where the predicted finish is earliest. The prediction
   covers transfer, setup, queueing, running and collection. Workers within
   one second of the best are compared by priority, then by shorter wait,
   fewer held tasks, warmer cache and less transfer.

`strategy = "earliest_finish"` is the only strategy. A worker's `priority`
(-100 to 100) adds `priority_step_seconds` (60 by default) per step of
difference.

**Slots.** By default a worker runs `max_active_task` tasks at once: the
lower of half its logical cores and its memory divided by 4 GiB, and at least
2. It accepts `prefetch_per_worker` (1) more, so the next task can prepare
while one runs.

**Admission.** On the worker, every step waits for a share of the machine's
CPU and memory in the embedded task-traffic-controller. It uses the same
ledger as the standalone `task-traffic-controller` CLI of the same OS user
(`~/.local/state/task-traffic-controller`). Work from all members, belt tasks
and direct `task-traffic-controller exec` commands therefore share one
budget. The ledger is per machine and is never shared over the network.

**Dynamic job threads**. Before each step, the supervisor
counts the other attempts running on the worker. It gives the step its share
of the logical cores in `CARGO_BUILD_JOBS`, `NEXTEST_TEST_THREADS` and
`RUST_TEST_THREADS`, unless the workflow sets them. A task running alone is
not limited.

**Work stealing**. When no queued task is waiting, an attempt
that has waited at least 30 seconds before its first command on a busy worker
can be retired (reason `steal`) and placed on a worker with a free slot. This
happens at most once per task. The placement after the retire goes to the
worker work-stealing chose whenever that worker is compared with a usable
forecast, so the task does not go back. An attempt that has begun a step that
starts no command (an artifact download) is working, not waiting, and is never
taken off.

`belt estimate -- <command>` and `belt ci plan --placement` preview placement
without running or recording anything.

## Wire protocol

All traffic between members goes over one SSH connection per link:

```
ssh -T -o BatchMode=yes -o ClearAllForwardings=yes -o ForwardAgent=no \
    -o ForwardX11=no -o ControlMaster=no -o IPQoS=throughput \
    -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=3 \
    -- <destination> 'belt' 'worker' '--stdio'
```

`belt worker --stdio` bridges the SSH session to the worker's Unix socket
`~/.belt/agent.sock`. The link sets `ForwardAgent=no` and
`ForwardX11=no`. A dead link is noticed in about 45 seconds.

**Frames.** Each frame is a 4-byte big-endian length followed by the payload,
at most 2 MiB. Control frames never wait behind log or blob frames.

**Handshake.** `hello` settles the protocol version and the optional
features. The protocol version is 1. Then both sides prove they hold the
group key (`group_proof`, HMAC-SHA256 over a nonce from each side). Only after
that does the worker reveal its identity and accept work. A peer missing a
required feature gets `PROTOCOL_INCOMPATIBLE`, and the connection is closed.

**Binary frames and compression** (hello features `binary_frame_v1` and
`zstd_frame_v1`):

- Bulk data (`blob_put`, `blob_put_batch`, `blob_get`, `read_log`, workflow
  artifact chunks) is sent as raw bytes instead of base64 JSON, which is a
  third larger.
- A section of 1 KiB or more is compressed with zstd level 1, when that makes
  it smaller. Data that is already compressed (gzip, zstd, zip, PNG, JPEG,
  Git packs and bundles, and so on) is left alone.
- Each section's declared length is checked before anything is allocated.
- Secret bundles stay JSON and are never compressed.

**Read window**. When results are collected, up to four
`blob_get` and four `read_log` requests are in flight at once.

**Versions.** Members of versions N and N+1 work together in either
direction. New operations are tied to optional hello features and sent only
to peers that offered them. A feature becomes required no earlier than the
version after the one that first offered it.

## Processes and services

| | macOS | Linux |
|---|---|---|
| Resident (coordinator + local worker) | LaunchAgent `io.github.t09tanaka.belt.local.<uid>.<hash>` | systemd user unit of the same name |
| Worker only (`workers add --install`) | LaunchAgent `io.github.t09tanaka.belt.worker.<uid>.<hash>` | systemd user unit of the same name |
| Worker before login (`register-system-worker`) | LaunchDaemon, run as a non-root account | system unit, run as a non-root account |
| Upgrade guard | `<resident label>.upgrade` | same |

The resident's stderr goes to `resident.log` in the configuration directory.
It rotates at 4 MiB and keeps one previous file. On Linux the journal also has
it. Operations are covered in
[enterprise-deployment.md](enterprise-deployment.md).
