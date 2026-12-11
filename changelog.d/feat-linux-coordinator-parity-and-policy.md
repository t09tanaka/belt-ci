### Added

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
