### Changed

- `exec::Workspace` has a new `shared_locks` directory for the locks that hold across every run and attempt of the machine: the fixed host port locks. They used the parent of `lock_file`, which a host that gives each attempt its own `lock_file` (belt) turned into a per-attempt directory. `local-ci run` passes `cache/locks`, the directory they were in, so its behavior is unchanged. The `--containers` slots stay beside `lock_file`.
- `exec::Workspace` has a new `repository_lock`: the repository lock, when it is not `lock_file`. A host that gives each attempt its own `lock_file` names one shared by every attempt of the repository. `None` (what `local-ci run` passes) keeps `lock_file`.
- Waiting for the repository lock stops when the run is cancelled, as waiting for a container slot or a host port does.
- A worker receipt written before these fields restores a workspace whose `shared_locks` is the directory of `lock_file` and that has no `repository_lock`.
