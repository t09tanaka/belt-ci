# belt on Windows with WSL2

belt does not run on Windows itself. `scripts/install.sh` refuses any OS but
macOS and Linux, and the code relies on Unix sockets, `flock`, launchd and
systemd. On a Windows machine, you can run the **Linux build of belt inside a
WSL2 distribution**.

> **Not tested by the project.** belt's CI runs on macOS and Ubuntu, and its
> Linux acceptance tests run in a Linux container with systemd. Nothing runs
> on WSL2. The steps below apply belt's documented Linux requirements to WSL2.
> Statements about WSL2 itself come from Microsoft's documentation and are
> marked *(WSL)*; check them against your Windows version. Reports of what
> works and what does not are welcome as issues.

## What belt needs on Linux

These are belt's own requirements, the same on any Linux host:

| Requirement | Why |
|---|---|
| Linux on x86_64 or arm64 with glibc | The release archives are `x86_64-unknown-linux-gnu` and `aarch64-unknown-linux-gnu`, built on Ubuntu 22.04. You can also use `cargo install --locked belt-ci`. |
| A systemd **user** manager | `belt init` registers the resident as a systemd user unit. A host without systemd cannot hold a resident. |
| `XDG_RUNTIME_DIR` set, or `/run/user/<uid>` present | `systemctl --user` must reach the user's manager. |
| Lingering (`loginctl enable-linger <user>`) | Keeps the resident running when no session is open; `belt doctor` checks it. |
| Git 2.31 or newer | Workers refuse to start with an older Git. |
| A Docker engine that answers `docker info` | Only for jobs with `services:`. |

## 1. Turn on systemd in the distribution *(WSL)*

Recent WSL versions can start systemd as PID 1. In the distribution, edit
`/etc/wsl.conf`:

```ini
[boot]
systemd=true
```

Then, from Windows (PowerShell), restart WSL:

```powershell
wsl --shutdown
```

Open the distribution again and check that systemd and your user manager
run:

```sh
systemctl is-system-running     # "running" or "degraded"
systemctl --user status         # must not fail
echo "$XDG_RUNTIME_DIR"         # usually /run/user/<uid>
```

## 2. Install belt and register the resident

Inside the distribution:

```sh
cargo install --locked belt-ci   # or install.sh with a release after 0.6.0
belt init
loginctl enable-linger "$USER"
belt doctor
```

*(WSL)* WSL can stop a distribution when nothing from Windows uses it any
more. Lingering keeps the resident alive only while the distribution is
running. If runs stop when you close the last terminal, keep a terminal open,
or look up the idle settings (`.wslconfig`) for your WSL version.

## 3. Keep repositories and belt's state on the Linux filesystem

Work in your Linux home directory (for example `~/src/app`), not under
`/mnt/c/...`:

- *(WSL)* Windows drives appear under `/mnt/<drive>` through a file-sharing
  mount between Windows and the VM. File access there is much slower than on
  the distribution's own ext4 disk. belt captures, hashes and checks every
  file of a source, so a repository there makes every run slower.
- belt's state lives in `~/.config/belt`, `~/.local/state/belt` and `~/.belt`.
  Keep `$HOME` on the Linux filesystem.
- An [ephemeral worker](linux-and-ephemeral-workers.md#ephemeral-worker-notebook)
  cleans up its own state only on a local filesystem (ext4, xfs, btrfs, zfs,
  tmpfs, overlayfs and others). It does not clean up on filesystems shared
  between a host and a guest (NFS, SMB, 9p, virtiofs, FUSE).
- Line endings: belt captures files byte for byte. Clone inside the
  distribution with Linux Git, so that `core.autocrlf` from Windows does not
  change what your workflows see.

## 4. Docker for `services:`

Jobs with `services:` need a Docker engine that answers `docker info` in the
worker's environment. belt places such jobs only on workers where it does. You
can use either of these:

- *(WSL)* **Docker Desktop with WSL integration.** Turn on integration for
  your distribution in Docker Desktop's settings (**Resources → WSL
  integration**). The `docker` command in the distribution then talks to
  Docker Desktop's engine.
- **Docker Engine installed in the distribution**, managed by its systemd.

The resident takes its `PATH` from your login shell when it is registered. If
you set up Docker after `belt init`, run `belt upgrade --refresh-env` so that
the resident finds `docker`. `belt doctor` fails the `docker_resource_domain`
check when the Docker client points at a remote engine (`DOCKER_HOST` or a
remote context).

## 5. Use it with other machines

belt talks to other members only over SSH.

- **Sending work from WSL2 to Macs or Linux machines** needs only outbound
  SSH from the distribution. That is usually the easiest way to add a Windows
  developer to a group:

  ```sh
  belt workers add studio --ssh me@studio.local --install --binary /path/to/belt-for-that-host
  ```

  `--install` sends the build of the same OS and architecture as the
  submitting machine. For a Mac, name a macOS build with `--binary`, or use
  `--download` with a release after 0.6.0.
- **Using the WSL2 machine as a worker** needs the other members to reach an
  SSH server *inside* the distribution. *(WSL)* By default WSL2 sits behind
  NAT, so this needs either mirrored networking (Windows 11) or a port
  forward on Windows, plus a firewall rule. This setup has not been tried
  with belt.

## Troubleshooting

| Symptom | Check |
|---|---|
| `belt init` fails to talk to systemd | `systemctl --user status`; `XDG_RUNTIME_DIR`; systemd turned on in `/etc/wsl.conf` and WSL restarted |
| `belt doctor` reports `linger` | `loginctl enable-linger "$USER"` |
| Runs are slow to start | The repository is under `/mnt/<drive>`; move it to the Linux home |
| Jobs with `services:` never start | `docker info` in the distribution, then `belt upgrade --refresh-env`; `belt ci plan --placement` shows why no worker takes the task |
