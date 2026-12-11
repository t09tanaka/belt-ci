### Added

- `belt ci` reuses results unit by unit when no earlier run stands for the
  whole plan: the jobs that need one another (or share a job, artifacts or a
  local action) form a unit, keyed by what it runs and what it reads (with
  `paths` / `paths-ignore`: the files they take in, every file at the root,
  `.github/`, the workflow directories, every `package.json` and the base;
  without them, the whole source). A unit an earlier run passed with the
  same key within a day is reported from that run (`"reused_from"` on its job
  lines, `[reused from <run>]` in text) and only the rest of the plan is
  queued; the GitHub status and exit code cover every job, and when every
  unit is reused the status is posted for the commit at hand. A newer
  failure of a unit is never hidden by an older pass (nor by a whole run
  reused), advisory checks (`audit`) are never reused alone, `--no-cache`
  runs every job, and a `[ci] no_cache` entry runs only the unit of the job
  it names. Plans with a matrix are still reused only whole.
