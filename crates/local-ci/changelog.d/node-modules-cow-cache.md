### Added

- A cache of the `node_modules` that install steps make, shared by the runs of a machine (`local_ci::node_cache`).
  A step that is one plain install of the lock file (`npm ci`, `pnpm install --frozen-lockfile`, `yarn install
  --frozen-lockfile` with yarn 1, `bun install --frozen-lockfile`, with the flags the cache knows), in a directory
  with the lock file and no `node_modules`, gets the `node_modules` of an earlier install with the same key as a
  copy-on-write clone (`clonefile` on APFS, `cp --reflink` on Linux) and is not run; the step's note says so. An
  install that passes is saved right after it, unless it changed anything in the workspace outside
  `node_modules` (and `.husky`). The key holds the repository and OS, the directory, the install and its flags,
  node's version, architecture and ABI and `<pm> -v` as the step's `PATH` finds them, the lock files, the
  `package.json` of the package and of every package under it when it declares workspaces (or has
  `pnpm-workspace.yaml`), `.npmrc` and the other configuration files beside them and in the directories above,
  `patches/`, `prisma/` and `schema.prisma`, and the variables that change an install (`NODE_ENV`,
  `NODE_OPTIONS`, `npm_config_*`, `yarn_*`, `pnpm_config_*`, `PRISMA_*`, the download switches of Playwright,
  Cypress, Electron and Puppeteer, `HUSKY`). The step runs as it is for a chained command, an unknown flag, a
  custom shell, yarn 2 or later, a dependency that is a directory or file of the checkout (`file:`, `link:`,
  `portal:`, a path) or is injected, or that an `overrides`, `resolutions`, `pnpm.overrides` or
  `pnpm-workspace.yaml` makes one, `inject-workspace-packages` in `.npmrc`, and, unless the install passes `--ignore-scripts`, a `binding.gyp` or a
  lifecycle script of the package or a member (`preinstall`, `install`, `postinstall`, `prepublish`, `prepare`
  and theirs, `dependencies`, `pnpm:devPreinstall`) other than `husky`, `patch-package` and `prisma generate`
  (only with the default client and no `output` of its own). A `node_modules` with a link into the workspace by
  an absolute path is not saved. Nothing of the cache fails a step. The entries are in `<cache
  dir>/node_modules`, 8 GiB and the newest 2 generations of one repository, OS, directory, install, node and set
  of variables by default (`LOCAL_CI_NODE_CACHE_MAX_GB`, `LOCAL_CI_NODE_CACHE_COPY_LIMIT_MB`,
  `LOCAL_CI_NODE_CACHE_GENERATIONS`, `LOCAL_CI_NODE_CACHE_PROBE_TIMEOUT_SECS`). `LOCAL_CI_NO_NODE_CACHE`,
  `LOCAL_CI_NO_BUILD_CACHE` and `--no-build-cache` turn it off. `local-ci cache status` shows it and `local-ci
  cache prune --build` empties it.
- `PinnedExecution::with_node_cache`: the pinned runs restore and save `node_modules` with these settings.

### Changed

- A prune of the build cache, the node_modules cache or `actions/cache` leaves an entry that a restore of the
  node_modules cache is copying out of (with a warning), instead of moving it to the trash under the copy. The entry just
  saved is then kept, even when the cache is over its cap.
