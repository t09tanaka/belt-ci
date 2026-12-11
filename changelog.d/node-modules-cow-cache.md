### Added

- The worker's pinned runs restore and save the `node_modules` of plain install steps (`npm ci`, and `pnpm`,
  yarn 1 and `bun` installs of the lock file) in a cache next to the build cache, scoped by the repository and
  the OS and architecture as the build cache is: an install with the same lock files, manifests, node, package
  manager, flags and variables as an earlier one on that worker gets its `node_modules` as a copy-on-write clone
  and does not run (see local-ci's changelog for what counts). It is off for a source that names no repository,
  and with `LOCAL_CI_NO_NODE_CACHE` or `LOCAL_CI_NO_BUILD_CACHE` in the worker's environment.
