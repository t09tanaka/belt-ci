### Changed

- Workflow YAML is parsed with `serde_norway` instead of the deprecated
  `serde_yaml`, whose `unsafe-libyaml` parser is unmaintained
  (RUSTSEC-2024-0449). `serde_norway` is a fork of `serde_yaml` 0.9.34 on a
  maintained libyaml port, so parsing behaves the same. Library users: the
  YAML types in the public API (`matrix::yaml_to_json`,
  `wire::MatrixValue::{from_yaml, to_yaml}`, the `workflow` job and matrix
  fields) are now `serde_norway::Value`, a breaking change for code that
  passes `serde_yaml::Value`: the next release is a new minor version.

### Security

- `serde_json` 1.0.157 is the minimum (it fixes RUSTSEC-2026-0649, -0650 and
  -0659), and the lockfile no longer pins a yanked `serde`.
