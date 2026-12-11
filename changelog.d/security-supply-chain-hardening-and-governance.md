### Changed

- Toolchain declaration files are parsed with `serde_norway`, a maintained
  fork of the deprecated `serde_yaml` (whose `unsafe-libyaml` parser is
  unmaintained, RUSTSEC-2024-0449). Parsing behaves the same.

### Security

- The `ssh` that links a worker passes `ForwardAgent=no` and `ForwardX11=no`.
  `ClearAllForwardings=yes` covers neither, so a `ForwardAgent yes` in the
  user's ssh config handed the worker access to the user's agent keys for as
  long as the link lived.
- The cluster key, the contents of a held secret bundle (and its decoded
  file while it is checked) and the mask patterns and held-back log bytes are
  cleared from memory when dropped (`zeroize`). Not covered: copies made to
  send a bundle to a worker, memory freed when a buffer grew, and memchr's own
  copy of each mask pattern in its prebuilt searchers.
- The lockfile no longer pins yanked releases (`serde`, `serde_core`,
  `serde_derive` 1.0.229, `pin-project-lite` 0.2.17) or a vulnerable
  `serde_json` (1.0.157 fixes RUSTSEC-2026-0649, -0650 and -0659).
- `deny.toml` and `.cargo/audit.toml` define the dependency policy: RustSec
  advisories (including unmaintained crates) and yanked versions fail, licenses
  are limited to the ones in use, and only crates.io is an allowed source. The
  one exception, chrono being unmaintained (RUSTSEC-2026-0543), is listed with
  its reason in both files.
