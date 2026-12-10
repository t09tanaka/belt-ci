### Changed

- A worker now divides its CPU between the CI tasks it runs at once. Before each step, the supervisor counts
  the other attempts on the worker that are running commands (of every member; a prefetched attempt that has
  not started its first command is not counted) and gives the step the smaller of task-traffic-controller's
  budget and the logical cores divided by that number plus one, at least 1: in `CARGO_BUILD_JOBS`,
  `NEXTEST_TEST_THREADS` and `RUST_TEST_THREADS` (unless the environment, workflow, job or step sets them) and
  as the step's weight in task-traffic-controller. A task that runs alone, such as the last job of a run, is
  not limited, and gets the whole CPU for its next step as soon as the others end. A task-traffic-controller
  pattern that matches the step's command keeps its fixed `weight`, and its `min_weight` stays a floor; otherwise
  the share is an explicit weight, taking precedence over the learned one.
- The parent now moves a task that waits on a busy worker to an idle one (work-stealing). After each tick's
  placements, when no queued task is left waiting, an attempt that has waited at least 30 seconds before its
  first command (accepted or ready, not in the middle of its preparation) on a worker whose active slots are
  taken, or whose first command waits in the worker's task-traffic-controller admission, is retired (reason `steal`, event `stolen_for_idle_worker`) for a worker with a free active slot that
  has the run's input, meets the task's requirements by the placement's rule (frozen toolchains: it is asked
  `ResolveToolchains` as a placement would) and was not left out of the task for a lasting reason; once the worker confirms the retire, the task is placed again as usual. An attempt the
  parent has seen start a command is never chosen, one that starts before the retire arrives is stopped before
  the task moves, a task is moved at most once, and nothing more is moved while a move (asked for within the
  last 10 minutes) waits for its confirmation.
