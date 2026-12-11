### Fixed

- The private Git repositories of captured sources (`sources/git/<key>.git`) no longer pile up. Versions before
  the reuse of commit-capture repositories made one per `--snapshot commit` capture, and none was ever removed
  (on one machine, well over a hundred repositories and several GB). The source page of the input retention
  now removes, under the exclusive source lock, the repositories none of whose refs names a published manifest
  and that were not used for 24 hours: at most 4 per page, looking at 16 for up to 1 second, from a cursor; a
  repository is taken out under the lock and deleted after it is released (spec 25.5, step 4). Repositories
  kept because their refs cannot be read are logged once, as a count. The `.git.tmp-<pid>-<n>` directories a
  removal that stopped part-way leaves in `sources/tmp/` are swept with the other temporaries.

### Changed

- The release build optimizes for size (`opt-level = "s"`), keeping `opt-level = 3` for `sha2`,
  `libsqlite3-sys` and `zstd-sys`. `panic` stays `unwind`.
