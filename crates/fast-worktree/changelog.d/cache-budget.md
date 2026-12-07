### Added

- Caps on the cache's size besides the 7 days. In each project, for each
  runtime (the Node version, or the key commands' output), only the 2 most
  recently used entries are kept (`FAST_WORKTREE_CACHE_MAX_GENERATIONS`,
  `0` keeps all); the others go right after an entry of that project is
  stored, and by the hourly walk. Past 6 GiB for the whole cache
  (`FAST_WORKTREE_CACHE_MAX_GB`, fractions allowed, `0` is no cap), the
  hourly walk and `cache prune` remove the least recently used entries.
  Neither cap takes an entry used in the last 10 minutes, nor one of a
  project whose store lock a run holds (the size cap then stops, rather
  than take a more recently used entry). Before, every lockfile change left
  a whole `node_modules` in the cache for 7 days.
- `<entry>.size` next to a cache entry records the disk space it took when
  stored, so that the size cap does not walk every entry. An entry stored
  by an older version is measured once by a walk (at most 4 per walk).
