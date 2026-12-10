### Added

- `FAST_WORKTREE_KEY_IDENTITY_<PRESET>` (and `Repository::with_preset_identity` for the library): the toolchain
  identity of one preset, which replaces `FAST_WORKTREE_KEY_IDENTITY` in the cache keys of that
  preset's projects, so that a change in a tool the preset does not use keeps its caches valid. Set but
  empty, the preset has no identity. Without it nothing changes.
