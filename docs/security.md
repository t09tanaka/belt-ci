# Security

This document describes what belt protects, what it does not, and how. It
covers the `main` branch. Items marked *(unreleased)* are not in 0.6.0. To
report a vulnerability, follow [SECURITY.md](../SECURITY.md).

**In short:** belt is a tool for running CI and development commands on
machines you trust, as your own user. It authenticates group members, keeps
secret files out of logs and storage where it can, and leaves a record of
what ran. It is **not a sandbox**: a job can do anything the worker's OS user
can do, and every group member can run commands on every other member.

## Threat model

### What belt is designed to prevent

| Threat | Control |
|---|---|
| A machine that is not in the group connects as a worker or a submitter | Mutual group-key proof before any work, source or secret is exchanged |
| A member's identity is reused by mistake (a copied state directory, a restored backup) | Each member name is pinned to its `coordinator_id`; a mismatch is refused |
| A forgotten member comes back | `belt group forget` records it as refused for good |
| A removed member keeps working with the old key | `belt group rotate-key --remove` switches every remaining member to a new key |
| Secret files leak into logs, caches, artifacts or the source store | Secret files travel and are stored apart from the source. Their values are masked in output, and artifacts that contain them are refused. |
| A job's workspace receives local files nobody meant to send (CI) | `belt ci` sends the captured source only, never `secret_files` or `.worktreeinclude` files |
| Work from a repository nobody meant to run *(unreleased)* | `[policy] allowed_repos` |
| A tampered release download *(unreleased)* | `.sha256` checks in the installer, `self-update` and `--download`; build provenance you can verify |
| SSH agent or X11 forwarding exposing your keys to a worker *(unreleased)* | `ForwardAgent=no` and `ForwardX11=no` on every link |

### What belt does not protect against

- **A malicious group member.** Holding the group key makes a machine a
  member, and members are trusted ("honest members"). A member can run any
  command as the other member's OS user, because joining also needs SSH login
  as that user. The name pinning guards against mistakes, not against a
  member that lies about its identity. Put only machines you trust in a
  group.
- **A malicious workflow or command.** Jobs run directly on the host as the
  worker's OS user, with no container, namespace, seccomp or chroot. A job can
  read whatever that user can read, including belt's own key file and that
  user's SSH keys. Workflow `container:` jobs are not supported (they are
  skipped). `services:` containers run through Docker, and access to Docker
  generally amounts to root on that host.
- **Someone who controls your user account** on a member. They can read the
  key, the state directories and the audit log.
- **Network attackers, beyond what SSH provides.** belt adds no encryption of
  its own (no TLS, no per-frame MAC). Confidentiality and integrity of traffic
  between members come from SSH.

## Trust boundaries

```mermaid
flowchart LR
    U["Your OS user<br/>(CLI)"] -- "Unix socket 0600<br/>in a 0700 directory" --> R["Resident<br/>(same user)"]
    R -- "SSH as the peer's OS user<br/>+ group-key proof" --> P["Peer member<br/>(its OS user)"]
    P --> J["Job processes<br/>(peer's OS user, no sandbox)"]
    R -. "gh (your login)" .-> GH["GitHub API<br/>(commit status)"]
```

1. **Local user ↔ resident.** Unix sockets only (`request.sock` under
   `parent/` in the coordinator state directory, `~/.belt/agent.sock` for the worker). The
   socket's directory must be mode 0700. belt creates it that way, refuses an
   existing one that is not private, and never changes its mode. Each socket
   is set to 0600 right after it is bound.
2. **Member ↔ member.** One SSH connection per link, as the peer's OS user,
   running `belt worker --stdio`. To be accepted, a machine needs both SSH
   access to that account and the group key.
3. **Worker ↔ job.** None beyond the OS user. See above.
4. **belt ↔ GitHub.** Commit statuses are posted through your own `gh` login
   on the submitting machine. The token is not sent to workers for this.

belt opens no TCP or UDP listening port and does no network discovery
(no mDNS).

## Authentication

- **Group key.** 32 random bytes from the operating system, stored as 64 hex
  characters in `~/.config/belt/cluster.key` (or `$XDG_CONFIG_HOME/belt/`).
  `belt init` creates it once. The file is written with mode 0600, synced and
  published without replacing an existing file. Its directory is 0700.
  - On load, belt opens it without following symlinks and checks the open
    file. It must be a regular file owned by you, with no group or other
    access. Otherwise it is refused, never fixed.
  - Its fingerprint (generation ID) is a one-way HMAC of the key.
- **Handshake.** After `hello`, each side sends a 32-byte random nonce. Each
  proves the key with HMAC-SHA256 over distinct labels and length-prefixed
  fields, so a proof cannot be replayed as the other side's answer or as a
  secret-bundle digest. Proofs are compared in constant time.
  - Nothing else is accepted on a connection before the proof checks out.
  - The proof authenticates the start of the connection. Later frames rely on
    SSH for integrity.
- **Refusals.** `group_mismatch`, `group_key_mismatch`,
  `member_identity_mismatch`, `member_forgotten` and `identity_retired`.
- **One key per group.** There are no keys per member or per pair. The key
  travels only inside SSH sessions, on the stdin of a fixed helper command,
  and never in arguments or logs.

### Key rotation

```sh
belt group rotate-key                       # new key for every member
belt group rotate-key --remove old-laptop   # and leave one member out
belt group rotate-key --skip offline-box    # postpone one member
belt group send-key offline-box             # bring a postponed member up to date
belt group forget old-laptop                # on a worker: refuse it for good
```

Rotation has two stages:

1. **Distribute.** The next-generation key is sent to every member. During
   this stage the current and the next key are both accepted, and running
   work is not touched.
2. **Switch.** Each member makes the next key current, drops the old one and
   reconnects. Attempts continue within their leases.

Running the command again resumes an interrupted rotation.

- **Secret bundles.** A bundle captured under the old key but placed after
  the switch is refused. Submit the run again.
- **`send-key`.** It also regenerates the member's worker identity, which
  stops that member's live attempts.
- **SSH access is not revoked.** `--remove` prints the steps to delete the
  removed machine's public key from `authorized_keys`, but belt never edits
  `~/.ssh`. `belt group` and `belt doctor` keep warning while a removed member
  can still be reached over SSH.

### SSH

belt runs the system `ssh` with these options and nothing else:

```
-T -o BatchMode=yes -o ClearAllForwardings=yes -o ForwardAgent=no -o ForwardX11=no
-o ControlMaster=no -o IPQoS=throughput -o ConnectTimeout=15
-o ServerAliveInterval=15 -o ServerAliveCountMax=3
```

- `BatchMode=yes`: a missing key or password prompt fails instead of
  waiting.
- `ForwardAgent=no` and `ForwardX11=no` *(unreleased)*: before them, a
  `ForwardAgent yes` in your SSH configuration exposed your agent to the
  worker. A link that reuses a `ControlMaster` connection you opened
  earlier still gets that connection's forwarding.
- belt does not set `StrictHostKeyChecking`, `UserKnownHostsFile` or
  `IdentityFile`. Host keys and identities follow your own SSH configuration.
  With `BatchMode=yes`, OpenSSH fails on an unknown host key instead of
  asking.
- Destinations that look like options or contain shell metacharacters,
  whitespace or control characters are refused. The remote command is built
  from constants and quoted, validated values.
- belt never creates SSH keys and never edits `~/.ssh` or `authorized_keys`.
  It uses no forced commands.

## Secrets

### Secret files (`belt exec`, `belt submit`)

`[source] secret_files` in `.belt.toml`, and the ignored files that
`.worktreeinclude` names, are captured as a **secret bundle** apart from the
source:

- **Manifest.** It records only paths and HMAC digests (keyed with the group
  key), never a plain hash of the contents.
- **Limits.** 256 files, 512 KiB per file, 8 MiB in total.
- **On the submitting machine.** The bundle is held in
  `secrets/<run>.json` (0600) in the coordinator state directory. It is
  deleted when the run ends and its results are collected.
- **Transfer.** The bundle is sent over the authenticated SSH link in
  `secret_bundle_put` requests. The worker checks every digest before writing
  anything.
- **On the worker.** The files are placed in the attempt workspace with mode
  0600, without following symlinks. They are erased when the attempt ends,
  and again when the worker starts.
- **Where secrets are never stored.** The databases, the worker's object
  store, caches, prepared templates, log spools, artifacts and outputs.
- **Retries.** A retry reuses the same bundle. A run whose bundle is gone is
  blocked (`secret_unavailable`), never run with empty or current files.

`belt ci` does **not** send secret files. A CI job sees the captured source
only, as on GitHub Actions. belt says on stderr how many files it left out.

### `secrets.*` in workflows

Only `secrets.GITHUB_TOKEN` and `github.token` have a value. It is the
worker's `gh auth token`:

- It is handed to the script over a pipe, never written to a file of the run.
- It is masked as `***`.
- A job output that contains it is dropped.

Every other `secrets.NAME` evaluates to empty, and a step whose `run:` or
`env:` uses it is **skipped** (`uses secrets`). belt has no store of workflow
secrets. See [github-actions-compatibility.md](github-actions-compatibility.md#secrets-and-tokens).

### Masking

The supervisor masks known values before output reaches the log spool, the
terminal or the step log:

- **Secret files.** The values of `KEY=VALUE` lines, with optional `export`,
  quotes and multi-line values.
- **More formats** *(unreleased)*:
  - `.npmrc` `_authToken`, `_auth` and `_password`.
  - The body lines of PEM private keys.
  - String values of secret-looking JSON keys, in any case and in
    snake_case, kebab-case or camelCase: `token`, `secret`, `password`,
    `passwd`, `auth`, `api_key`, `private_key`, `client_secret`,
    `access_token`, `refresh_token`, and keys ending in `_token`, `_secret`,
    `_password` or `_key`. The exceptions are `public_key`, `primary_key`,
    `foreign_key`, `sort_key`, `partition_key`, `cache_key` and `page_token`.
- **`::add-mask::<value>`** *(unreleased)*. The value is masked in the rest of
  the attempt's output. The command line itself is stored as
  `::add-mask::***`.

Limits:

- For values from secret files only: values shorter than 8 bytes are not masked.
- For values from secret files only: common words are never masked: `true`, `false`, `null`, `none`, `test`,
  `testing`, `development`, `production`, `staging`, `localhost`,
  `undefined`, `enabled`, `disabled` and `debug`.
- `::add-mask::` and the GitHub token mask any non-empty value.
- Transformed copies are not detected: base64, URL-encoded or split values.

Masking is a safety net, not a guarantee.

**Artifact guard.** The worker refuses to store an artifact when any of these
holds:

- Its path is a secret file's path.
- It is the same file as a secret file (same device and inode, which catches
  renames and hard links).
- Its content contains a maskable `KEY=VALUE` value.

Values from `.npmrc`, PEM, JSON and `::add-mask::` only mask logs; they do
not refuse artifacts.

### In memory

These are zeroed when dropped *(unreleased)*:

- The group key.
- Held secret bundles, including while they are decoded and checked.
- Mask patterns, and log bytes held back while they are matched.

Copies made elsewhere are not zeroed: a bundle being sent or captured, mask
values handed to a supervisor, files read back on a worker, memory freed when
a buffer grew, and the search library's own copy of each mask pattern.

The worker turns off core dumps when it starts (`RLIMIT_CORE=0`, soft and
hard, and `PR_SET_DUMPABLE=0` on Linux). The supervisors it starts inherit
the core limit. On Linux they are not marked non-dumpable, so another process
of the same user can attach to them with a debugger.

## Repository policy *(unreleased)*

`[policy] allowed_repos` in the **user** configuration
(`~/.config/belt/config.toml`) limits which repositories runs may come from:

```toml
[policy]
allowed_repos = [
  "github:acme/api",       # one repository
  "github:acme/*",         # every repository of an owner
  "root:0123456789abcdef0123456789abcdef01234567",  # a repository with no origin, by its first commit
]
```

- **No list or an empty list:** every run is allowed.
- **A non-empty list:** a run whose repository identity matches no pattern is
  refused with `INVALID_INPUT`. A run with no identity, or an identity the
  patterns cannot name, is refused too.
- **Where it is checked:** by the CLI right after the capture of
  `belt submit`, `belt ci` and `belt exec` (through the resident), and again
  by the resident before it queues the run. The resident
  reads the policy when it starts, so restart it after a change.
- **Not checked:** `belt retry` of an accepted run, `belt ci plan`,
  `belt estimate`, and `belt exec` run directly without a resident or with
  `--in-place --local`.
- **Pattern syntax.** Patterns match without regard to ASCII case, and one
  trailing `.git` is ignored. A malformed pattern makes the configuration
  invalid.
- **Project configuration.** A `.belt.toml` cannot set `[policy]`.

The identity comes from the last two path segments of the submitter's
`origin` remote (the host is not checked). Without an `origin`, it is the
repository's first commit. It is the submitter's own claim. The policy guards
against running work nobody meant to run; it is not a sandbox. Each member
applies its own policy to the runs it submits, so to enforce one policy
everywhere, set the same `[policy]` on every member.

## Audit log *(unreleased)*

Turn it on in the user configuration:

```toml
[audit]
enabled = true          # default: false
# path = "audit.jsonl"  # default: in the coordinator state directory
# max_bytes = 10485760  # rotate at 10 MiB (4096 to 1 GiB)
# max_files = 5         # rotated files kept (0 to 100)
```

**Format.** One JSON object per line. Every line has `schema_version`, `ts`
(UTC, milliseconds) and `event`. When known, it also has `os_user`, `host`,
`cluster_id`, `run_id`, `task_id`, `attempt_id`, `repo`, `branch`, `commit`,
`worker_id`, `outcome`, `exit_code` or `signal`, `reason`, `duration_ms`,
`reused_from` and `secret_names` (the paths of secret files, never their
values). Lines never contain secret values, the run spec, arguments or
environment.

**Events:**

- `run.created`, `run.completed`, `run.cancelled` and `run.reused`.
- `attempt.started`, `attempt.finished`, `attempt.retired` and
  `attempt.stolen`.
- `admin.init` and `admin.upgrade`.
- `admin.workers.add`, `admin.workers.remove` (`workers forget`) and
  `admin.workers.upgrade`.
- `admin.group.rotate_key`.

A failed run has `run.created` but no completion record; read the outcome of
`attempt.finished`. Only the commands listed above are recorded. For example,
`self-update`, `register-system-worker`, `group send-key`, `group join`,
`group forget` and the other `workers` subcommands are not.

**Writing.**

- Each line is a single append, made while holding a lock file.
- The log, its lock and its cursor are 0600, and symlinks are refused.
- Delivery is at least once: a crash can repeat a few lines.
- A failed write is a warning and never fails the operation it records.
- Rotation keeps at most `max_bytes × (max_files + 1)` bytes (60 MiB by
  default).

**Not tamper-evident.** There is no hash chain or signature. The same OS user
can edit the file. If you need an immutable record, ship the lines to a
separate system.

```sh
belt audit export --since 7d            # JSON lines, oldest first
belt audit export --since 2026-12-01T00:00:00Z --limit 1000
belt audit export --source db           # rebuilt from runs the database still holds
```

Each member keeps its own log of its own view.

## Diagnostic bundles *(unreleased)*

`belt doctor --bundle <path>` writes a `.tar.gz` (mode 0600, never
overwriting) for a support request.

**Contents:**

- The doctor report, the version and the OS.
- The workers.
- Your configuration, with secrets redacted.
- The end of `resident.log`.
- Database table sizes.
- The names of environment variables, and the value of `PATH`.

**Never included:** the group key, the secret vault, `~/.ssh` and the values of
environment variables other than `PATH`.

**Redaction:**

- Known secrets are replaced in raw, base64 and hex form.
- So are values under secret-looking names, credentials after
  `Bearer`/`Basic`/`token`, and URL user information.
- Home directories become `~`.

The redaction is a safety net. Review a bundle before you share it.

## Supply chain *(unreleased)*

**Release builds** come from `.github/workflows/belt-release.yml`, run on a
`vX.Y.Z` tag:

- **Build job.** It builds four targets with `cargo build --release --locked`.
  It has read-only access and no OIDC token. It checks that the built commit
  is the tagged one and that the crate version equals the tag.
- **SBOM.** A CycloneDX 1.5 JSON document (`belt-vX.Y.Z.cdx.json`), made by
  `cargo-cyclonedx`.
- **Release job.** It checks every `.sha256`, renders the Homebrew formula,
  and signs [SLSA build provenance](https://slsa.dev/) attestations with
  `actions/attest-build-provenance` for the archives, the SBOM and
  `belt.rb`.
- **Pinned actions.** Every action in the workflows is pinned to a full
  commit SHA. The Rust toolchain itself follows `stable`.

**Checking a download.**

- `scripts/install.sh`, `belt self-update` and `workers … --download` check
  each archive against its release's `.sha256` before they open it. The
  archive must hold exactly one regular file, `belt`. The new binary must
  report the expected version.
- The `.sha256` comes from the same release, so it proves the download is
  intact, not who built it. To check provenance:

  ```sh
  gh attestation verify belt-vX.Y.Z-<target>.tar.gz --repo t09tanaka/belt-ci
  ```

- `belt self-update` refuses to replace an executable managed by Homebrew or
  Nix, or one in a directory that every user can write without the sticky
  bit.

**Dependencies.** CI runs `cargo deny check advisories licenses bans sources`
and `cargo audit --deny warnings` (configuration in
[`deny.toml`](../deny.toml)):

- **Sources.** Crates come only from crates.io; Git and other registries are
  denied.
- **Licenses.** An allow-list of permissive licenses.
- **Advisories.** Yanked crates are denied. Unmaintained and unsound
  advisories fail CI. The one advisory that is ignored has its
  reason in the file.

The minimum supported Rust version (1.89) is checked in CI (also in 0.6.0).

belt contains `unsafe` code in places (for example, calls into `libc`).

## Data at rest

| Location | Contents | Protection |
|---|---|---|
| `~/.config/belt/` | `config.toml`, `cluster.key` (`worker-cluster.key` on a worker-only host; `cluster.key.next` during a rotation), service input and journal, `resident.log`, database backups of an upgrade (`upgrade/`) | Directory 0700, key 0600 |
| `~/.local/state/belt/coordinator/` | `coordinator.db`, captured sources (your repository's files), results and logs, secret bundles of open runs, audit log | Directories created 0700, files 0600. No symlinks are allowed in the path. |
| `~/.belt/` | `worker.db`, workspaces, received sources, caches, toolchains | Created by the worker for its user |

Plaintext secret files exist on disk (0600) only while they are needed:

- In the submitting machine's vault until the run ends.
- In the worker's workspace until the attempt ends.
- In the supervisor's spec file (mask values) until the attempt ends.

Leftover temporary files from a crash are swept when the retention pass runs
or the worker starts. Data on disk is not encrypted by belt; use full-disk
encryption.

## Compliance mapping

belt is not certified against SOC 2 or ISO/IEC 27001, and using it does not
make a system compliant. This is an informal mapping, not an audit. The table shows which belt features can support
common controls, and what you must add.

| Control area | SOC 2 (TSC 2017) | ISO/IEC 27001:2022 Annex A | What belt provides | What you add |
|---|---|---|---|---|
| Logical access | CC6.1, CC6.2 | 5.15, 5.17, 8.5 | Mutual group-key proof; one key file, 0600; member pinning | SSH key management, who may log in to worker accounts, a dedicated non-root worker user |
| Access removal | CC6.2, CC6.3 | 5.18 | `group rotate-key --remove`, `group forget` | Removing SSH keys from `authorized_keys` (belt does not) |
| Key management | CC6.1 | 8.24 | Key rotation in two stages; key zeroed in memory *(unreleased)* | A rotation schedule; backup and protection of `cluster.key` |
| Encryption in transit | CC6.7 | 8.20, 8.24 | Provided by SSH; belt adds none of its own | SSH server hardening and host key management |
| Encryption at rest | CC6.1 | 8.24 | None | Full-disk encryption |
| Change control of what runs | CC8.1 | 8.32 | `[policy] allowed_repos` *(unreleased)* | Branch protection and review in your Git host |
| Logging and monitoring | CC7.2, CC7.3 | 8.15, 8.16 | Audit log *(unreleased, off by default)*; `belt metrics` *(unreleased)* | Turning the log on; shipping it to tamper-evident storage; alerting |
| Secret handling | CC6.1, C1.1 | 5.17, 8.11, 8.12 | Secret bundles apart from the source; masking; artifact guard | Not relying on masking alone; a secret store for workflow secrets (belt has none) |
| Software supply chain | CC8.1 | 5.21 | SBOM, SLSA build provenance, pinned actions, cargo-deny *(unreleased)* | Verifying attestations before rollout |
| Vulnerability management | CC7.1 | 8.8 | [SECURITY.md](../SECURITY.md) process; `cargo audit` in CI *(unreleased)* | Tracking releases and upgrading members |
| Isolation of workloads | CC6.8 | 8.7, 8.31 | None (not a sandbox) | Separate machines or accounts for untrusted code |

## Hardening checklist

- Run workers under a dedicated non-root account (`belt init` and system
  workers refuse root). Give it only the access jobs need.
- Put only machines you trust in a group. Keep the group small.
- Use SSH keys with restricted scope on worker accounts, and pin host keys in
  `known_hosts`.
- Avoid `ControlMaster` sharing with agent forwarding to worker hosts.
- Set `[policy] allowed_repos` on every member.
- Turn on the audit log and ship it off the machine.
- Rotate the group key when a machine leaves the group, and remove its SSH
  key by hand.
- Verify release provenance with `gh attestation verify` before you deploy a
  new version.
- Do not run untrusted pull requests with belt.
