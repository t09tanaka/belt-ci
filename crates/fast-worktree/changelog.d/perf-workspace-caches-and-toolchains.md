### Added

- `FAST_WORKTREE_KEY_IDENTITY_<PRESET>` (and `Repository::with_preset_identity` for the library): the toolchain
  identity of one preset, which replaces `FAST_WORKTREE_KEY_IDENTITY` in the cache keys of that
  preset's projects, so that a change in a tool the preset does not use keeps its caches valid. Set but
  empty, the preset has no identity. Without it nothing changes.

### Changed

- `git worktree list` takes the registration lock shared instead of exclusive: lists run side by side,
  and still wait for a `worktree add`, `remove` or `prune` that is under way (and those for them), so
  a list never sees a half-made entry.
- Directories are cloned on Linux too, file by file with the `FICLONE` ioctl, where the file system
  reflinks (Btrfs, XFS with reflinks): the cache and clone stages that were macOS-only run there. Whether
  a directory can be cloned is asked of its file system (a probe file, once per device) and not taken
  from the platform, so on ext4 and tmpfs nothing changes. Only a refusal of `FICLONE` itself
  (`EOPNOTSUPP`, `EXDEV`, `EINVAL`, `ENOTTY`) is remembered as "no"; a probe that could not be written is
  asked again. A tree is cloned beside its destination and renamed into place, so a clone that fails
  leaves nothing at its destination, read-only directories included.
