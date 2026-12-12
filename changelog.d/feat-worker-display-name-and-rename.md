### Added

- Workers can carry a display name beside their id: `display_name` in
  `[[workers]]` and `local_worker_display_name` in `[coordinator]`. A display
  name follows the worker id rules and may not be another worker's id or
  display name.
- `belt workers rename <target> <new_name>` gives a worker (the local one or a
  registered one, named by id or current display name) a display name. Only
  the user configuration changes, in place and atomically, keeping comments
  and layout; the worker id, its learned timings and its attempt history stay,
  and nothing is restarted. The worker's own id removes the alias. Recorded
  as `admin.workers.rename` when `[audit]` is enabled.
- Every `belt workers` subcommand that names an existing worker (all but
  `add`) takes a display name for the worker id. `workers forget` refuses a
  name that is both a display name and the id of a worker the coordinator
  still knows; `workers rename` refuses such an id as a display name, and
  `workers add` refuses an id that is already a display name, before any
  remote step. `belt workers`, `belt top`, `belt show`, the text of
  `belt ci plan --placement` and the blocked, stalled and source-delivery
  notices of `belt ci` show the display name. `--json` keeps the id in `id` and
  `worker_id`; `belt workers --json` adds `display_name` and `belt top --json`
  adds `display_names` for the workers that have one.

### Changed

- A configuration with `display_name` or `local_worker_display_name` is
  refused by belt 0.7.0 and earlier (unknown keys are errors): upgrade belt on
  the machine whose configuration it is before giving a worker a display name.
- `docs/github-actions-compatibility.md`, `README.md` and
  `docs/getting-started.md` describe what 0.7.0 shipped (`container:`, local
  composite actions and reusable workflows, the added setup actions,
  `hashFiles()`, `concurrency:`, `belt hook install`, the installers,
  `self-update` and `completions`) without the old *unreleased* markers.
