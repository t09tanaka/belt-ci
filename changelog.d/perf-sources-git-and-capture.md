### Changed

- `--snapshot commit` captures of one repository share one private Git repository in the source store
  (`sources/git/<key>.git`). Before, every capture made a new one, with a copy of the whole history,
  because its key named the scratch checkout; a store could hold one per capture of the same
  repository, and the export of a source then asked Git of each of them in turn. Repositories that
  earlier versions made are left as they are.
- `--snapshot commit` no longer copies the original's `.git/lfs` into the scratch checkout: the capture
  reads the LFS payloads from the original's LFS store, which is only read.
