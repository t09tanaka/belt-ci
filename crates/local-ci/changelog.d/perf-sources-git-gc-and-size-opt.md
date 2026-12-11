### Added

- `local_ci::source::sweep_private_repos()` (with `RepoSweepLimits` and `RepoSweep`): removes the private
  repositories of a store (`git/<key>.git`) that no published manifest names any more and that were not used
  for a given idle period, a bounded number per call from a cursor. A repository stays when Git lists a
  `refs/local-ci/snapshots/`, `index/` or `base/` ref of a source whose manifest is in the store, when its refs
  or modification times cannot be read, or when it holds a `refs/local-ci/` ref of a kind it does not know. A
  repository that goes is first renamed into the store's `tmp/` as `.git.tmp-<pid>-<n>`, so one whose removal
  stopped part-way is left only there. The caller keeps every capture and export of the store out for the
  call.

### Changed

- A capture sets the modification time of the private repository it opens to now, so that the sweep counts
  the idle period from the last use.
