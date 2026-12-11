### Added

- A cache of the `node_modules` that install steps make, shared by the runs of a machine (`local_ci::node_cache`).
  A step that is one plain install of the lock file (`npm ci`, `pnpm install --frozen-lockfile`, `yarn install
  --frozen-lockfile` with yarn 1, `bun install --frozen-lockfile`, with the flags the cache knows), in a directory
  with the lock file and no `node_modules`, gets the `node_modules` of an earlier install with the same key as a
  copy-on-write clone (`clonefile` on APFS, `cp --reflink` on Linux) and is not run; the step's note says so. An
  install that passes is saved right after it. The key holds the directory, the install and its flags, `node -v`
  and `<pm> -v` as the step's `PATH` finds them, the lock files, the `package.json` of the package and of every
  package under it when it declares workspaces (or has `pnpm-workspace.yaml`), `.npmrc` and the other
  configuration files beside them, `patches/`, `prisma/` and `schema.prisma`, and the variables that change an
  install (`NODE_ENV`, `npm_config_*`, the download switches of Playwright, Cypress, Electron and Puppeteer,
  `HUSKY`). A chained command, an unknown flag, a custom shell, yarn 2 or later, or a lifecycle script of the
  package or a member (`preinstall`, `install`, `postinstall`, `prepare` and theirs) other than `husky`,
  `patch-package` and `prisma generate` (with its client in `node_modules`) runs the step as it is, unless the
  install passes `--ignore-scripts`. A `node_modules` with a link into the workspace by an absolute path is not
  saved. Nothing of the cache fails a step. The entries are in `<cache dir>/node_modules`, 8 GiB and the newest
  2 generations of one repository, OS, directory, install, node and set of variables by default
  (`LOCAL_CI_NODE_CACHE_MAX_GB`, `LOCAL_CI_NODE_CACHE_COPY_LIMIT_MB`, `LOCAL_CI_NODE_CACHE_GENERATIONS`,
  `LOCAL_CI_NODE_CACHE_PROBE_TIMEOUT_SECS`). `LOCAL_CI_NO_NODE_CACHE`, `LOCAL_CI_NO_BUILD_CACHE` and
  `--no-build-cache` turn it off. `local-ci cache status` shows it and `local-ci cache prune --build` empties it.
- `PinnedExecution::with_node_cache`: the pinned runs restore and save `node_modules` with these settings.
