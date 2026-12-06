### Fixed

- Registering a command no longer holds the ledger lock while it starts `git`
  for the worktree, reads the process table for its start time and writes and
  syncs the new sidecar. All of that is done before the lock is waited for, so
  the lock is held for the ledger's own read, check and replacement only. On a
  loaded machine with many commands starting together, this removes the
  `ledger: timed out after 10s waiting for .../ledger.lock` failure.
