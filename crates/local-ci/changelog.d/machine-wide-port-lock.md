### Changed

- `exec::Workspace` has a new `shared_locks` directory for the locks that hold across every run and attempt of the machine: the fixed host port locks and the `--containers` slots. They used the parent of `lock_file`, which a host that gives each attempt its own `lock_file` (belt) turned into a per-attempt directory. `local-ci run` passes `cache/locks`, the directory they were in, so its behavior is unchanged.
