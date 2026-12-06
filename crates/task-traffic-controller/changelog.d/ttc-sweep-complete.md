### Fixed

- The automatic cleanup sweep now finishes on a state directory with thousands
  of files in `managed/`. It used to look at the same oldest files first in
  every sweep, run out of its 200 ms looking at files that were not due, and
  never be recorded as complete, so it was retried every 10 minutes for ever.
  `last-sweep` now keeps a `managed_cursor` and each sweep goes on after the
  file the last one looked at; the sweep that reaches the end is recorded as
  complete. `gc` is unchanged.
