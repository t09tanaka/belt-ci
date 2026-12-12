### Fixed

- A CI task whose own job runs `npm ci` (one plain install step) no longer
  has its workspace preparation install the npm preset's `node_modules`
  first. `npm ci` deleted them and installed everything again on every
  attempt, and the `node_modules` cache, which stands in for an install
  only where there is no `node_modules`, never applied. Such a task now
  leaves the npm preset out (`--skip-preset npm`, spec 22.1), still requires
  node and npm, and its second attempt with the same lock file gets
  `node_modules` from the cache without running `npm ci`. Jobs that use npm
  without installing (`npm run lint` alone), plain commands (`belt run`,
  `belt exec`) and sources with a `[[post_add]]` hook prepare the preset as
  before.
