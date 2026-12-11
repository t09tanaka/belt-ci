### Added

- An append-only audit log: with `[audit] enabled = true` in the user config, belt appends one JSON line per
  event to `audit.jsonl` in the coordinator's state directory (or `[audit] path`), mode 0600: runs created,
  completed, cancelled and reused, attempts started, finished, retired and stolen (the resident follows the
  coordinator's committed event journal), and the administrative commands `init`, `upgrade`,
  `workers add|forget|upgrade` and `group rotate-key`. A line names the user, host, cluster, run, task, attempt,
  worker, outcome, exit code, duration and the names of the run's secret files, never a secret value, a run's
  spec, argv or environment. The file is rotated at `[audit] max_bytes` (10 MiB) keeping `max_files` (5)
  rotated files. A failed audit write is a warning and never fails what it records.
- `belt audit export [--since ISO|DURATION] [--limit N] [--source log|db]` prints the audit records as JSON
  lines (`--json`: one envelope); `--source db` builds them from the runs the coordinator database still holds,
  without a resident.
- `belt metrics [--format prometheus|json]` prints a read-only snapshot as Prometheus text (0.0.4) or JSON:
  workers by connection state, current tasks, runs by outcome, reuse hits, attempt durations and each worker's
  CPU cores and memory.
- `belt doctor --bundle <PATH>` also writes a diagnostic `.tar.gz` (mode 0600, never overwriting): the redacted
  doctor report, version and OS, workers, the redacted user config, the end of `resident.log` and the database's
  table sizes. The cluster key, the secrets vault, SSH keys and environment values are never put in it; home
  paths, secret-looking values and the known secret values in any encoding are replaced.
- The supervisor honours GitHub Actions' `::add-mask::<value>` in command output: the spool and the step-log copy
  show the command as `::add-mask::***`, and the value is masked in the rest of the attempt's output and its job
  errors. Like on GitHub, such a value only masks output: an artifact holding it is not refused.

### Security

- The log mask of secret files also covers `.npmrc` `_authToken`/`_auth`/`_password` values, the body lines of
  PEM private keys, and the string values of secret-looking keys in JSON files (such as `token`, `password`,
  `api_key`, `client_secret`, `private_key`), with the same minimum length (8 bytes) and common-value rules as
  dotenv values. These values are only masked in output; as before, only `KEY=VALUE` values make belt refuse an
  artifact as secret material.
