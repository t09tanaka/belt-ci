# Enterprise deployment

This guide is for running belt for a team: dedicated worker machines, service
management on Linux and macOS, network and SSH settings, key rotation,
monitoring, audit, and upgrades. It covers the `main` branch. Items marked
*(unreleased)* are not in 0.6.0. Read [security.md](security.md) first: belt
trusts every member of a group and does not sandbox jobs.

## Planning a group

- **Groups are small and trusted.** The design assumes 2 to 5 machines that
  trust each other. Every member can run commands as the others' worker
  accounts. Use separate groups for teams that should not run code on each
  other's machines.
- **Every member is equal.** A developer laptop and a rack-mounted build
  machine run the same binary. The member that submits a run keeps its record,
  so a run stops if its submitter goes away. Dedicated workers that only
  accept work are members whose users never submit.
- **Use a dedicated non-root account** on each worker host, such as `build`.
  belt refuses to run its resident as root.
- **Supported platforms.** macOS (arm64, x86_64) and Linux (arm64, x86_64,
  glibc; release builds are made on Ubuntu 22.04). Windows is not supported;
  see [wsl2.md](wsl2.md).
- **Worker prerequisites:**
  - Git 2.31 or newer.
  - A POSIX `sh`, and `sha256sum` or `shasum`.
  - `mise` and `rustup`, to install missing toolchain versions automatically.
  - A Docker engine for jobs with `services:`.

## Network and firewall

belt opens **no TCP or UDP listening port** and does no discovery. All traffic
between members is SSH.

| Direction | Protocol | Needed for |
|---|---|---|
| Submitting member → each worker | SSH (port 22 or as in your `ssh_config`) | All work: frames, sources, secrets, logs, results |
| Submitting member → `api.github.com` | HTTPS, through the `gh` CLI | Commit statuses (`belt ci`; turn off with `--no-status`) |
| Any member → `api.github.com`, `github.com` and GitHub's release-asset host; `raw.githubusercontent.com` for `install.sh` | HTTPS, through `curl` | `belt self-update`, `install.sh`, `workers … --download` *(releases after 0.6.0)* |
| Worker → package registries | as the tools use them | Toolchain installs through `mise`, `rustup` and `cargo install` |

A worker host needs inbound SSH only from the members that send it work.
`belt group join` sets up both directions.

## SSH configuration

belt runs the system `ssh` in batch mode (no prompts), with forwarding turned
off (see [security.md](security.md#ssh)). On each worker account:

1. Add the submitting members' public keys to `~/.ssh/authorized_keys`. belt
   never edits this file.
2. On macOS, turn on **Remote Login** for the account.
3. On the submitting members, put the workers' host keys in `known_hosts`.
   With batch mode, an unknown host key fails instead of prompting.
4. If you use `ControlMaster`, avoid agent forwarding on connections to worker
   hosts. A link that reuses an existing master keeps that master's
   forwarding.

Set host aliases, ports and identities in `~/.ssh/config`. belt passes the
destination you give it (`--ssh build@ci-1`) straight to `ssh`.

## Linux: systemd

### Per-user service (default)

`belt init` (resident) and `belt workers add --install` (worker only) write a
systemd **user** unit to `~/.config/systemd/user/<label>.service` with
`Restart=always`, then run `systemctl --user daemon-reload`, `enable` and
`start`.

- The command must run in a session that reaches the user's systemd manager
  (`XDG_RUNTIME_DIR` set, or `/run/user/<uid>` present).
- Keep the service running without a login session:

  ```sh
  sudo loginctl enable-linger build
  ```

  `belt doctor` reports the `linger` check until it is on.
- A host without systemd (such as a container) cannot hold a resident. Use an
  ephemeral worker there; see
  [linux-and-ephemeral-workers.md](linux-and-ephemeral-workers.md#ephemeral-worker-notebook).

### System service (starts at boot, before login)

For a dedicated worker that must run before anyone logs in:

1. **Mark the worker as a system worker.** In the submitting member's
   `config.toml`, set `service_mode = "system-user"` on the worker's entry.
2. **Stage the worker.** Run `belt workers add <name> --ssh build@host --install`.
   It reports the configuration directory and the expected service file.
3. **Register the unit.** On the worker host, an administrator registers the
   unit with an administrator-owned copy of belt:

   ```sh
   sudo /usr/local/sbin/belt register-system-worker \
       --account build --config-dir /home/build/.config/belt
   sudo systemctl daemon-reload
   sudo systemctl enable --now <printed-unit-filename>
   ```

4. **Allow the account to start and stop its own unit.** Upgrades need this.
   Install the polkit rule template *(unreleased)*
   [`packaging/systemd/50-belt-worker.rules`](../packaging/systemd/50-belt-worker.rules)
   after you replace `ACCOUNT` and `UNIT`:

   ```sh
   sudo install -m 0644 -o root -g root 50-belt-worker.rules /etc/polkit-1/rules.d/
   ```

   The rule needs polkit 0.106 or later. With polkit 0.105 (for example
   Ubuntu 22.04 or Debian 11), an administrator stops and starts the unit
   around each upgrade instead. belt runs `systemctl` itself and never uses
   `sudo`.
5. **Finish enrollment.** Run the `workers add … --install` command again.
   It checks the running worker and finishes enrollment.

`belt doctor` reports the `system_service` check for such a worker
*(unreleased)*. The full
procedure is in
[linux-and-ephemeral-workers.md](linux-and-ephemeral-workers.md#dedicated-worker-available-before-login).

## macOS: launchd

- **Per-user.** `belt init` and `workers add --install` register a
  LaunchAgent in `~/Library/LaunchAgents`. It runs while the user is logged
  in. For an always-on Mac, set the build account to log in automatically.
  Alternatively, use a system worker.
- **System worker.** The same `register-system-worker` command writes a
  LaunchDaemon in `/Library/LaunchDaemons` that runs as the non-root account:

  ```sh
  sudo /usr/local/sbin/belt register-system-worker \
      --account build --config-dir <configuration directory reported by the install>
  sudo launchctl bootstrap system <printed-plist-path>
  ```

- **`PATH`.** A service takes its `PATH` from the account's login shell when
  it is registered. After you install tools, run `belt upgrade --refresh-env`
  on the machine, or `belt workers refresh-env <name>` from a submitter.

## Configuration

User configuration: `~/.config/belt/config.toml` (or
`$XDG_CONFIG_HOME/belt/config.toml`). It is optional. Unknown keys are
errors.

```toml
schema_version = 1

[coordinator]
local_worker = true          # this machine also runs work
local_worker_priority = 0    # -100..100
retention_days = 7           # runs, events and results after a run ends
lease_seconds = 60

[scheduler]
prefetch_per_worker = 1
priority_step_seconds = 60

[[workers]]
id = "ci-1"                  # the member name
ssh = "build@ci-1.internal"
priority = 10                # prefer this worker
# service_mode = "system-user"
# labels = ["gpu"]

[policy]                     # unreleased
allowed_repos = ["github:acme/*"]

[audit]                      # unreleased
enabled = true
```

The resident reads `[[workers]]` when it starts. `belt workers add` tells the
running resident about a new worker. After you edit the file by hand, restart
the resident. Project settings live in `.belt.toml` at the repository root
(see [github-actions-compatibility.md](github-actions-compatibility.md#project-configuration)).

## Day-to-day operations

```sh
belt workers                       # registered workers
belt workers drain ci-1            # stop new placement; finish accepted work
belt workers resume ci-1
belt workers stop ci-1             # refuses while others have live work on it
belt workers stop ci-1 --cancel-running --all-submitters
belt workers diff                  # tool and toolchain versions vs. the project
belt workers sync ci-1
belt top                           # live view
belt doctor                        # health checks, with an id per check
```

## Key rotation

Rotate the group key when a machine leaves, and on your regular schedule.
Run it on any member whose `[[workers]]` list holds every remaining member:

```sh
belt group                                  # current generation and members
belt group rotate-key                       # distribute, then switch
belt group rotate-key --remove old-laptop   # leave a machine out
```

- **A member that is offline** stops the rotation. Pass `--skip <member>`,
  and later run `belt group send-key <member>`. This also regenerates that
  member's worker identity, which stops its live attempts.
- **Running work** continues. Runs whose secret bundle was captured under the
  old key and is not yet placed must be submitted again.
- **SSH access is not revoked.** After `--remove`, delete the removed
  machine's SSH key from every `authorized_keys` by hand. `belt group` and
  `belt doctor` warn while it can still connect.
- **A machine that will not come back.** On each worker, run
  `belt group forget <member>` after you remove it from that worker's list.
  The worker then refuses it for good.

## Monitoring with `belt metrics` *(unreleased)*

`belt metrics` prints a snapshot in the Prometheus text format (or JSON with
`--format json` or `--json`). It reads the coordinator database without
taking its lock and works without a running resident. It serves no HTTP
endpoint. To collect it, write it to a node-exporter textfile collector on a
schedule:

```sh
# crontab of the belt user, every minute
* * * * * belt metrics > /var/lib/node_exporter/textfile/belt.prom.$$ && mv /var/lib/node_exporter/textfile/belt.prom.$$ /var/lib/node_exporter/textfile/belt.prom
```

| Metric | Type | Labels |
|---|---|---|
| `belt_workers_total` | gauge | `state` = `connected`, `disconnected`, `unknown` |
| `belt_tasks_current` | gauge | `state` = `running`, `waiting`, `uncertain` |
| `belt_runs_total` | gauge | `outcome` = `succeeded`, `failed`, `cancelled`, `open` (runs still in the database) |
| `belt_runs_reused_total` | counter | |
| `belt_attempts_duration_seconds` | summary (`_sum`, `_count`) | |
| `belt_worker_cpu_cores` | gauge | `worker` |
| `belt_worker_memory_bytes` | gauge | `worker` |

Every label value is written, even at zero.

## Audit export *(unreleased)*

Turn on `[audit] enabled = true` on each member (see
[security.md](security.md#audit-log-unreleased)), then export the records:

```sh
belt audit export --since 24h > audit-$(date +%F).jsonl
belt audit export --source db --since 7d   # from the runs the database still holds
```

The output is JSON lines, oldest first; `--json` wraps them in one envelope.
Ship the file to your log system on a schedule. The local file is not
tamper-evident.

## Support bundles *(unreleased)*

```sh
belt doctor --bundle /tmp/belt-doctor.tar.gz
```

The bundle (mode 0600) holds the doctor report, the version and OS, the
workers, your configuration with secrets redacted, the end of `resident.log`,
and database table sizes. It never holds the group key, secret files, SSH
keys or the values of environment variables other than `PATH`. Review it before you share it.

## Upgrades

### One machine

```sh
belt self-update      # replace the executable you run (releases after 0.6.0)
belt upgrade          # move this machine's resident to that build
belt upgrade --binary /path/to/belt
```

`belt upgrade` replaces the resident of this machine, both roles:

1. It stops new placement and waits up to 10 minutes for accepted work to
   finish. Ctrl-C aborts.
2. It installs the new build in its own version directory and checks that the
   build can read both databases.
3. It backs up both databases, registers the upgrade guard and starts the new
   build.
4. It checks the new build's health. When the check passes, the CLI commits
   the upgrade.

If the CLI does not commit within **45 seconds**, the guard stops the new
build. It then restores both databases and starts the previous build. Either
the commit or the rollback happens, never both.

While the new build is on trial, other members' state-changing requests are
answered with a resendable `OVERLOADED`, and their attempts continue within
their leases. A new version may migrate the database schema. The previous
build then refuses the migrated files, which is why a rollback restores the
backup.

### Rolling upgrade of a group

Members of versions N and N+1 work together in either direction, so you can
upgrade one machine at a time, in any order:

1. Check the release notes ([CHANGELOG.md](../CHANGELOG.md)) for migration
   notes.
2. Upgrade one worker:

   ```sh
   belt workers upgrade ci-1
   belt workers upgrade ci-l --download   # another OS or architecture, releases after 0.6.0
   belt workers upgrade ci-l --binary target/x86_64-unknown-linux-gnu/release/belt
   ```

   This sends the build over SSH and runs the same trial and commit on that
   host.
3. Run `belt doctor` and `belt workers diff`, and watch `belt top`.
4. Continue with the next worker. Upgrade the submitting members last, with
   `belt upgrade`.

Only one upgrade runs on a machine at a time. A worker with a system unit
needs the polkit rule above, or an administrator, to stop and start its unit.

### Runbook: a failed upgrade

1. Run `belt doctor`. The `upgrade_trial` and `version` checks say what was
   committed or rolled back.
2. Read the end of `resident.log` in the configuration directory. On Linux,
   also read `journalctl --user -u <label>`.
3. If the guard rolled back, the previous build is running with its
   databases. Fix the cause and run the upgrade again.
4. If a worker is left draining, run `belt workers resume <name>`. An upgrade
   hold cannot be lifted this way; finish or roll back the upgrade.
5. Before you ask for help, collect a support bundle with
   `belt doctor --bundle`.
