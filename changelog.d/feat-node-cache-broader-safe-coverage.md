### Changed

- A CI task of a source with a `[[post_add]]` hook, which keeps the npm preset,
  now gets `node_modules` from the `node_modules` cache for its job's `npm ci`
  from the second attempt on: the cache puts its entry in place of the
  `node_modules` the preparation installed, as long as no step before the
  install changed it (spec 22.1). Before, `npm ci` deleted it and installed
  everything again on every attempt.
- The `node_modules` cache also stands in for installs whose lifecycle scripts
  set variables in front of `prisma generate` or `husky`, run a `husky` script
  of the package above (`cd .. && npm run prepare`), or run `prisma generate`
  with a `prisma.config.*` file or a generator of their own, as long as the
  install leaves every file outside `node_modules` with what it held (see the
  local-ci changelog).
