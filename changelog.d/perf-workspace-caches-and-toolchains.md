### Changed

- The worker's pinned runs restore and save the `target/` of Rust jobs in the build cache next to its
  `actions/cache`, scoped by repository, OS and architecture, and off when the source names no
  repository or `LOCAL_CI_NO_BUILD_CACHE` is set.

- A preparation's `node_modules`, `.dart_tool` and bundler caches are keyed by the tools their preset
  runs with (node for npm, dart and flutter for dart, ruby for bundler) and not by the whole
  activation: a change of Rust or of another preset's tool, or another preset's `--skip-preset`, no
  longer discards them. The skip set stays in the identity of `[[clone]]` projects that have no preset.

- Detaching a workspace from its clone starts fewer `git` processes (the three settings that block it are
  read in one, and the object format, `HEAD` and its branch in another, and the two final checks in one),
  and the loops that wait for a `git` to end poll from 100 microseconds up to the old 5 milliseconds
  instead of always sleeping 5 milliseconds.
