### Fixed

- On macOS the resident's stderr no longer goes to /dev/null: the error that ends it, retention-held lines and "remote worker unavailable" are kept in `resident.log` beside the service input (`~/.config/belt`). The process owns the file: when it passes 4 MiB (checked at start and every 10 s) it becomes `resident.log.1`, replacing the one before, so the two hold at most about 8 MiB and nothing older is kept. No plist change: an upgrade that restarts the service starts logging. Linux keeps using journald.
