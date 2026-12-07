### Added

- `ObjectStore::put_readers_checked` stores several readers as objects and makes them durable together: each is written and checked to a temporary file, all are synced (on macOS, one full sync flushes the drive's cache for the group), and only then renamed into place.
  A process killed part-way leaves up to one `.obj.tmp-<pid>-<n>` file per reader in the store's `tmp/` for the caller to sweep; a failure while renaming removes the temporary file of the object it was on.
