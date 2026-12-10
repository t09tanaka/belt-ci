### Added

- `ObjectStore::put_files_checked`: `put_readers_checked` for files on the store's file system that
  are durable already. Each is read once to check its hash and size, then given its name in the store
  by a hard link, without a second copy or sync of its bytes; one that cannot be linked is copied.
- `basis_bundle_name`: the file name `export_with_basis` gives the bundle of a source cut at some
  commits, so a caller that keeps bundles finds the one it wrote before.

### Changed

- `export_with_basis` asks Git a few questions for the basis of a bundle instead of one per ref, per
  entry of `have` and per (tip, entry) pair (hundreds of processes for 64 entries): the tips in one
  `rev-parse`, which entries are commits in one `cat-file --batch-check`, which entries lie above each
  tip in one `rev-list --ancestry-path` per tip, and the parents of the covered tips in one `rev-list`.
  An answer that is not understood falls back to the questions one by one, so results and errors are
  unchanged.
- A bundle is synced before it gets its name, so a power cut never leaves a short file under the name
  of a whole one.
