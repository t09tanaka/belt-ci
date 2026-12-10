### Added

- `PinnedExecution::with_build_cache(Option<build_cache::Settings>)` lets a pinned run restore and save
  the `target/` of its Rust jobs, as `local-ci run` does. The default, `None`, is as before.

### Changed

- Saves of one build-cache key from several threads or processes take turns (a lock per key, removed
  when the writer is done): the one that waits finds the entry and copies nothing, where each used to
  copy `target/` and lose the rename.
- Restores of `actions/cache` take locks named by the paths they write, with the directories above
  them shared, so `~/.npm` and `~/.cargo` no longer wait for each other on the home directory, while
  a restore into a directory and one into a place inside it still take turns.
- On macOS the build cache and `actions/cache` clone a tree to a name that is not there with one
  `clonefile(2)` call instead of starting `cp -c -pR`; a name that exists, or a clone that fails,
  goes on to `cp` as before.
