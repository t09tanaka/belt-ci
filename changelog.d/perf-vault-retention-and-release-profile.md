### Changed

- The parent's Vault retention page no longer reads and validates the manifest of every secret-free run
  again on each sweep while it holds the source and Vault locks. The resident remembers, per source, the
  stamp (device, inode, size, modification and change times) of a manifest it validated as secret-free and
  skips the read while the file keeps that stamp; it still looks for an unexpected Vault bundle of the run.
  At most 4096 sources are remembered per sweep. A remembered manifest no longer counts against the page's
  64 MiB validation budget.
- Source manifests and the small state files belt parses as JSON are read through a buffer. Before, each
  byte was one `read(2)`: a manifest of a few MiB took that many system calls, 32 manifests per Vault page.
- Abandoning a capture and pruning a run fsync each parent directory once per batch of at most 32 deleted
  files (members in object order share directories), instead of once per file. Every claim is still
  completed only after its directory was synced.
- Release builds use thin LTO, one codegen unit and strip symbols: the `belt` executable on macOS (arm64)
  went from 40.5 MiB to 28.8 MiB. `panic` stays `unwind`.
- The build script reads `Cargo.lock` with the standard library only; the `toml` build dependency is gone.
