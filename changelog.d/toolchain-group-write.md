### Fixed

- A Python (or any tool) installed from an archive with group-writable files no longer fails preparation with `unsafe_installation_owner_or_mode`. An install is now sealed (write bits cleared) before its tree identity is taken, so the check that refuses group and other write passes. An install that failed this way has no receipt and is cleared and installed again by the next request. A Flutter SDK install (fvm) also has group and other write cleared, without entering Flutter's own cache.
