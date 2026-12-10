### Changed

- The worker's pinned runs restore and save the `target/` of Rust jobs in the build cache next to its
  `actions/cache`, scoped by repository, OS and architecture, and off when the source names no
  repository or `LOCAL_CI_NO_BUILD_CACHE` is set.

- A preparation's `node_modules`, `.dart_tool` and bundler caches are keyed by the tools their preset
  runs with (node, npm, pnpm and yarn for npm, dart and flutter for dart, ruby for bundler) and not by
  the whole activation: a change of Rust or of another preset's tool, or another preset's
  `--skip-preset`, no longer discards them. A `FAST_WORKTREE_KEY_IDENTITY_<PRESET>` in the worker's own
  environment is not passed on. An execution binding recorded by an earlier worker, which has no list of
  tools, is still accepted by the one that reads it. The skip set stays in the identity of `[[clone]]` projects that have no preset.

- Detaching a workspace from its clone starts fewer `git` processes (the three settings that block it are
  read in one, and the object format, `HEAD` and its branch in another, and the two final checks in one),
  and the loops that wait for a `git` to end poll from 100 microseconds up to the old 5 milliseconds
  instead of always sleeping 5 milliseconds.

- A managed toolchain is verified fewer times per attempt: the activation checked before a launch
  stands on the receipt its `detect` verified just before it, the activation of the preparation reads
  the installed tree again but not the version manager and other files outside it that the poll hashed
  a moment ago (unchanged device, inode, size, modification and change time and mode, within 10 s; a
  file changed within 2 s of the start of its hash is not remembered), and
  one verification no longer hashes a probe program in the tree twice.

- The profile tools are measured four at a time when the startup bounds apply (at the start, and when
  admission measures a profile that is 30 s old or drifted), and callers that find it stale together
  share one measurement.

- A new attempt whose acceptance measures the profile again does so before the worker's acceptance
  lock: resends and other submits no longer wait for the probes.

- On macOS a setup template's output is copied into a workspace with one `clonefile(2)` of the tree
  (copy-on-write, so the workspace's copy shares no writes with the template) instead of a copy of each
  file, and is still checked against the receipt's tree digest before it is applied; a clone that fails
  falls back to the copy. Sealing a new template no longer gives its top directory a plain `fsync` on
  top of the full flush that covers it.
