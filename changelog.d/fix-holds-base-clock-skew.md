### Fixed

- A worker no longer refuses a source bundle as `bundle_base_missing` when the
  commit the bundle is built on is below a snapshot ref only. A snapshot
  commit has a fixed date in 2001, and the check (`git rev-list <commit> --not
  --all`) stopped walking a few commits below newer refs, before it reached
  the snapshot. The coordinator then rebuilt the same bundle over and over, and
  the run waited with no placement. The check now asks
  `git for-each-ref --contains`, which does not depend on commit dates. A Git
  that cannot be asked is now an internal error that keeps the bundle staged,
  instead of a "does not hold" answer.
