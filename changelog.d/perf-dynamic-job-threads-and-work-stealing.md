### Changed

- A worker now divides its CPU between the CI tasks it runs at once. Before each step, the supervisor counts
  the other attempts on the worker that are running commands (of every member; a prefetched attempt that has
  not started its first command is not counted) and gives the step the smaller of task-traffic-controller's
  budget and the logical cores divided by that number plus one, at least 1: in `CARGO_BUILD_JOBS`,
  `NEXTEST_TEST_THREADS` and `RUST_TEST_THREADS` (unless the environment, workflow, job or step sets them) and
  as the step's weight in task-traffic-controller. A task that runs alone, such as the last job of a run, is
  not limited, and gets the whole CPU for its next step as soon as the others end.
- The parent now moves a task that waits on a busy worker to an idle one (work-stealing). After each tick's
  placements, when no queued task is left waiting, an attempt that has waited at least 30 seconds before its
  first command on a worker whose active slots are taken is retired (reason `steal`, event
  `stolen_for_idle_worker`) for a worker with a free active slot that has the run's input and was not left out
  of the task for a lasting reason; once the worker confirms the retire, the task is placed again as usual. An
  attempt that has started a command is never chosen, one that starts before the retire arrives is stopped
  before the task moves, a task is moved at most once, and nothing more is moved while a move waits for its
  confirmation.
