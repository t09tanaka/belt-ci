### Added

- `Worktree::allocate_without_hook_advice`, for library callers that discard the post-checkout hook
  advice (it skips the hook check and its git calls), and `Context::from_env_exact` (git processes
  run with exactly the given environment).

### Changed

- Repository discovery runs one combined `git rev-parse` and reads the branch in parallel (about one
  git process of wall time instead of three); errors for bare repositories and a cwd inside the git
  directory are unchanged.
- `Registry::from_json` parses the common schema versions in a single pass.
- The ledger lock waits 2, 5, 10, 25, then 50 ms between attempts instead of a fixed 50 ms.
- A ledger save no longer flushes the backup's file data and flushes the directory once for both
  renames (two flushes instead of four); the ledger itself is flushed as before.
- Address listing (`getifaddrs`) happens once per command or library call instead of once per busy
  port.
- `release` removes a project from the ledger when its last worktree is released.

### Fixed

- `Worktree::open_in` and `release_removed_in` resolve the repository inside the given `Context`.
