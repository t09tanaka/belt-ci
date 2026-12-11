### Added

- Prebuilt `belt` for macOS and Linux on arm64 and x86_64: a tag `vX.Y.Z` runs the new `belt release` workflow,
  which attaches `belt-vX.Y.Z-<target>.tar.gz` with its `.sha256`, a CycloneDX SBOM (`belt-vX.Y.Z.cdx.json`) and
  a Homebrew formula (`belt.rb`) to the release, each with a SLSA build provenance attestation
  (`gh attestation verify <file> --repo t09tanaka/belt-ci`). The crate carries `[package.metadata.binstall]`, so
  `cargo binstall belt-ci` takes the same archives.
- `scripts/install.sh` (`curl -fsSL https://raw.githubusercontent.com/t09tanaka/belt-ci/main/scripts/install.sh | sh`)
  installs the newest published belt release that has this machine's archive (or `BELT_VERSION`) into `~/.local/bin` (or `BELT_INSTALL_DIR`): it checks the
  archive against its `.sha256`, accepts only an archive that holds the regular file `belt` alone, checks that the
  executable reports the version asked for, and moves it into place with one rename.
- `belt completions <bash|zsh|fish|powershell|elvish>` prints the shell's completion script.
- `belt self-update` replaces the running executable with the newest published belt release that has this
  machine's archive (`--version X.Y.Z` for another one, older ones included): it downloads with `curl` over HTTPS only, checks the archive against the release's
  `.sha256`, unpacks its one regular file `belt` into a private directory next to the executable, checks that it
  reports the version asked for and renames it over the executable. `--check` only says whether a newer release
  exists; without a terminal it needs `--yes`. An executable under Homebrew or Nix, or in a directory every user
  may write without the sticky bit, is not replaced. The resident keeps running its own copy; `belt upgrade`
  moves it to the new build.

### Changed

- The release workflows of fast-worktree, local-ci, portool and task-traffic-controller pin every action to a
  commit and attest the build provenance of each archive. The build no longer holds write access: it hands the
  archives to a separate job that checks them, attests them and attaches them. A run whose tag is not the commit
  the run started on is refused (run them from the tag: `gh workflow run <workflow> --ref <tag> -f tag=<tag>`),
  runs of one tag no longer overlap, and the builds no longer save a Rust cache that no other tag could read.
- The published crate leaves out the design documents (`docs/spec.md`, `docs/plan.md`,
  `docs/performance-0.1.0.md`), the S26 trial scripts, the workflows and the changelog fragments: 444 files and
  3.5 MiB compressed become 421 files and 3.0 MiB.
