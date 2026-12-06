### Fixed

- The automatic cleanup sweep now finishes on a state directory with thousands
  of files in `managed/`. It used to look at the same oldest files first in
  every sweep, run out of its 200 ms looking at files that were not due, and
  never be recorded as complete, so it was retried every 10 minutes for ever.
  `last-sweep` now keeps a `managed_cursor` and each sweep goes on after the
  file the last one looked at, also past a due file that cannot be removed
  (its lease is held, or it cannot be deleted), so that a round always gets
  further; the sweep that reaches the end is recorded as complete. When
  `managed/` was looked at to its end but another stage kept the sweep from
  finishing, `last-sweep` records that (`managed_done`) and the next sweep
  skips `managed/` instead of starting again from the oldest file. `gc` is
  unchanged.
