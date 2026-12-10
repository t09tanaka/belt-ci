### Changed

- The worker's pinned runs restore and save the `target/` of Rust jobs in the build cache next to its
  `actions/cache`, scoped by repository, OS and architecture, and off when the source names no
  repository or `LOCAL_CI_NO_BUILD_CACHE` is set.

- A preparation's `node_modules`, `.dart_tool` and bundler caches are keyed by the tools their preset
  runs with (node for npm, dart and flutter for dart, ruby for bundler) and not by the whole
  activation: a change of Rust or of another preset's tool, or another preset's `--skip-preset`, no
  longer discards them. The skip set stays in the identity of `[[clone]]` projects that have no preset.
