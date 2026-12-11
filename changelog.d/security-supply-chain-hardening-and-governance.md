### Changed

- Toolchain declaration files are parsed with `serde_norway`, a maintained
  fork of the deprecated `serde_yaml` (whose `unsafe-libyaml` parser is
  unmaintained, RUSTSEC-2024-0449). Parsing behaves the same.

### Security

- The lockfile no longer pins yanked releases (`serde`, `serde_core`,
  `serde_derive` 1.0.229, `pin-project-lite` 0.2.17) or a vulnerable
  `serde_json` (1.0.157 fixes RUSTSEC-2026-0649, -0650 and -0659).
- `deny.toml` and `.cargo/audit.toml` define the dependency policy: RustSec
  advisories (including unmaintained crates) and yanked versions fail, licenses
  are limited to the ones in use, and only crates.io is an allowed source. The
  one exception, chrono being unmaintained (RUSTSEC-2026-0543), is listed with
  its reason in both files.
