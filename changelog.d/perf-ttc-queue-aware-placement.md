### Added

- `inspect` answers a `traffic` window (the task-traffic-controller budget, the running weight, and how many commands wait and their weight), read from the worker's ledger without writing; it is left out when the ledger cannot be read in a moment, and an older worker never sends it.

### Changed

- Placement adds the time a worker's waiting task-traffic-controller commands would delay the task (the waiting weight's share of the budget, at most the task's own run time) to the contention it already counts, so a worker with a deep queue loses to an otherwise equal idle one. A worker that does not report a queue is compared as before.
