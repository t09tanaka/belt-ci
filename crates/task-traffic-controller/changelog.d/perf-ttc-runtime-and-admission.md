### Added

- `managed::try_admit_lean`: one admission attempt whose `Wait` carries no estimate and no holders
  (neither is worked out), for a caller that does not show them. `managed::wait_details` works both out
  from the ledger as it is, without its lock, for a caller that shows them now and then.
- `Context::program` (`Context::with_program`) and `run_cli_as`: a host that embeds the tool can have
  its own stderr lines (`waiting ...`, `cleanup: ...`, errors, hints and warnings) start with its name
  instead of `task-traffic-controller:`. `run_cli`, `run_cli_from` and the tool run by its own name are
  unchanged. `history::append_as` is `history::append` with that name on its warning.

### Changed

- `try_admit` and `try_admit_in` work out the wait estimate (cubic in the queue) and the holders after
  the ledger lock is released, not while they hold it. `exec` uses the lean attempt and works both out
  only when a progress line is due, instead of on every attempt (every 200 ms).
- A managed command's step ends about 100 ms sooner: the marker scan that confirms a clear one follows
  at once instead of after a 100 ms pause. A clear answer is still believed only twice in a row, and an
  unknown one still waits before each rescan. After a managed `/usr/bin/true` the work went from 186 ms
  to 82 ms (median of 10, release build).
- The retention sweep looks at `managed/` with less work: the sidecars the cursor has passed are neither
  kept nor sorted, and the rest are ordered only as far as the sweep gets. The stray-file stage reads the
  time of temporary and legacy job files only, not of every sidecar in `managed/` again.
