### Added

- `belt init` and `belt workers add <name>` give a new worker a random,
  permanent id (`wrk_<ULID>`, like run, task and attempt ids) and record the
  name as its display name (`local_worker_display_name` /
  `display_name`). A retired machine's name can be given to its replacement
  right away: the replacement's id is new, so the old id's retired identity
  and learned timings do not apply to it.
- `belt workers add <name>` run again after a failed `--install` sends the
  same generated id (kept in the coordinator state until the worker is
  registered; at most 32, none older than 30 days). `workers add <name>
  --id <id>` (or `workers add wrk_<ULID>`) adds a host that already has a
  worker by its id, for example a member set up by 0.7.1 or earlier.
- `belt group join` carries both members' display names (with a member of an
  earlier version it joins without them), and `belt init --json` and
  `belt group --json` report `display_name`.

### Changed

- `belt workers` lists each worker by its display name alone (its id when it
  has none); `--json` keeps `id` and `display_name`.
- `belt workers add <name>` re-adds the registered worker that `<name>` names
  by id or display name, instead of refusing a display name.
- A display name may not have the form of a generated id (`wrk_<ULID>`).
- `belt init --name` run again accepts the recorded display name as well as
  the id. Workers registered by 0.7.1 or earlier keep their names as ids;
  nothing is migrated.
