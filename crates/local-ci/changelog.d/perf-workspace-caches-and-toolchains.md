### Added

- `PinnedExecution::with_build_cache(Option<build_cache::Settings>)` lets a pinned run restore and save
  the `target/` of its Rust jobs, as `local-ci run` does. The default, `None`, is as before.

### Changed

- Saves of one build-cache key from several threads or processes take turns (a lock per key, removed
  when the writer is done): the one that waits finds the entry and copies nothing, where each used to
  copy `target/` and lose the rename.
- Restores of `actions/cache` take locks named by the paths they write, with the directories above
  them shared, so `~/.npm` and `~/.cargo` no longer wait for each other on the home directory, while
  a restore into a directory and one into a place inside it still take turns. The lock files of
  restores that are over are removed by the next restore (those nobody holds; a lock checks, once it
  has the lock, that its file is still at its path), so one per path ever restored to no longer piles up.
- On macOS the build cache and `actions/cache` clone a tree to a name that is not there with one
  `clonefile(2)` call instead of starting `cp -c -pR`; a name that exists, or a clone that fails,
  goes on to `cp` as before.
- Verifying a materialized workspace (`verify_materialized_from` / `verify_materialized_except`, and
  so `PinnedExecution::verify_workspace` and `verify_workspace_with_overlay`) hashes its files on up to
  `available_parallelism` threads, each reading in a stream with one buffer, instead of reading each
  file whole on one thread. Every file is still read and hashed in full when the workspace is bound.
  Each is opened without following a link and must be the (device, inode) the scan found, so a file
  swapped for a link or another file after the scan is refused; an interrupted `read` is read again.
