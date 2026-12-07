### Added

- `ObjectStore::put_readers_checked` stores several readers as objects and makes them durable together: each is written and checked to a temporary file, all are synced (on macOS, one full sync flushes the drive's cache for the group), and only then renamed into place.
