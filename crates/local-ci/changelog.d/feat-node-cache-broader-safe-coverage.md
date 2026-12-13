### Changed

- The `node_modules` cache now stands in for `npm ci` where the `node_modules`
  that a pinned workspace's preparation put in place (a path its
  `WorkspaceOverlay` declares) is still there as it was before the first step:
  a hit moves it to the cache's trash and puts the entry in its place (`npm ci`
  empties it too), a miss runs the install and saves what it made. A
  `node_modules` that an earlier step replaced or added to, any other install,
  and a package with a `node_modules` of its members are left to the install as
  before, with a note that says why.
- Lifecycle scripts the cache knows may set variables in front of a command
  (`DATABASE_URL=${DATABASE_URL:-...} prisma generate`). The values may only be
  literals and `$NAME`, `${NAME}` or `${NAME:-literal}`; the variables they
  read (none that npm sets itself) are a part of the key. A variable that makes
  the tools load something else (`PATH`, `HOME`, `NODE_*` but `NODE_ENV`,
  `npm_*`, `PRISMA_*`, `LD_*`, `DYLD_*`, `BASH_ENV`, ...) may not be set.
- A lifecycle script may run, after `cd ..`, `npm run <script>` of a package
  above in the workspace whose `pre`, main and `post` scripts only set up git
  hooks (`husky`). That `package.json` is a part of the key.
- `prisma generate` with a `prisma.config.*` file, or with a generator of its
  own (a package, with an `output` in the workspace outside any other
  `node_modules`), no longer turns the cache off. What is at such an `output`
  before the install is a part of the key, and so are the configuration file
  and every schema of the package (a configuration that names a path above the package, reads the
  environment or loads a module of the checkout still turns it off). Such an
  install is watched down to the content of the files outside its own
  `node_modules`: one it writes again with what it held is noted in the entry,
  which is restored only into a workspace whose files hold the same; any other
  change keeps it from being saved.
- `local_ci::node_cache::pure::SCHEMA` is 2: entries of the old key are not
  used.
