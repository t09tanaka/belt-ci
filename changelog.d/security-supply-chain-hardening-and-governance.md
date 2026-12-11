### Changed

- Toolchain declaration files are parsed with `serde_norway`, a maintained
  fork of the deprecated `serde_yaml` (whose `unsafe-libyaml` parser is
  unmaintained, RUSTSEC-2024-0449). Parsing behaves the same.

### Security

- The `ssh` that links a worker passes `ForwardAgent=no` and `ForwardX11=no`.
  `ClearAllForwardings=yes` covers neither, so a `ForwardAgent yes` in the
  user's ssh config handed the worker access to the user's agent keys for as
  long as the link lived. A link that reuses an existing `ControlPath` master
  (a `ControlMaster auto` setup the user opened earlier) still gets whatever
  forwarding that master has.
- What these types hold is cleared from memory when they are dropped
  (`zeroize`): the cluster key (`ClusterKey`, and the buffers that read and
  write its file), the files of a held secret bundle (`HeldBundle`, also while
  a bundle is decoded and checked), and the mask patterns and held-back log
  bytes (`Masker`, `StreamMasker`, `StreamFinder`). Other copies are not:
  the key or bundle files sent to a worker or a capture, mask values handed to
  a supervisor, files read back on a worker, memory freed when a buffer grew,
  and memchr's own copy of each mask pattern.
- The lockfile no longer pins yanked releases (`serde`, `serde_core`,
  `serde_derive` 1.0.229, `pin-project-lite` 0.2.17), and `serde_json`
  1.0.157 is the minimum (it fixes RUSTSEC-2026-0649, -0650 and -0659).
- `deny.toml` and `.cargo/audit.toml` define the dependency policy: RustSec
  advisories (including unmaintained crates) and yanked versions fail, licenses
  are limited to the ones in use, and only crates.io is an allowed source. The
  one exception, chrono being unmaintained (RUSTSEC-2026-0543), is listed with
  its reason in both files.
