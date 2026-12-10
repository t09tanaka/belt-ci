### Changed

- The CPU figure of a live snapshot no longer holds a process-wide lock across its 300 ms sampling wait.
  A caller that finds the last figure merely stale (older than 5 seconds, up to a minute) gets it at once
  and a fresh measurement runs on a thread of its own; only a caller with no usable figure waits, and the
  callers arriving meanwhile wait for that one measurement (or take the older figure) instead of queueing
  behind a lock or sampling on their own.
- `history::for_argv_prefix` and `history::for_key` keep what they read, for a few files and queries per
  process. A call that finds the file unchanged reads and decodes nothing; one that finds it grown reads
  only the new whole lines (a line still being written is read again, never counted as done); one that
  finds it replaced (a trim), shorter, or no longer continuing what was read reads it all again. The
  records returned are the same as before. `history::read_all` is not kept.
