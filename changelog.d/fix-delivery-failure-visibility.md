### Fixed

- A source that keeps failing to reach a worker no longer makes `belt ci`
  wait with nothing said while the resident retries it every second. Each
  failure is now written to `resident.log` with the worker, run, source, how
  many failures in a row, and why (`source bundle rebuild limit reached`, a
  transport or storage error). The run is tried again after 0.1 s, doubling
  up to 30 s, so a broken delivery no longer spins the resident; the first
  delivery that arrives resets the wait.
- At the third failure in a row, and each time the count doubles, the run
  records the event `source_delivery_failed` (`worker`, `source`, `failures`,
  `reason`), and `belt ci` prints a line on stderr naming the worker and the
  reason.
