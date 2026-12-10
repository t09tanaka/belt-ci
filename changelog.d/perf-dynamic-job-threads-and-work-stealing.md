### Changed

- A worker now divides its CPU between the CI tasks it runs at once. Before each step, the supervisor counts
  the other attempts on the worker that are running commands (of every member; a prefetched attempt that has
  not started its first command is not counted) and gives the step the smaller of task-traffic-controller's
  budget and the logical cores divided by that number plus one, at least 1: in `CARGO_BUILD_JOBS`,
  `NEXTEST_TEST_THREADS` and `RUST_TEST_THREADS` (unless the environment, workflow, job or step sets them) and
  as the step's weight in task-traffic-controller. A task that runs alone, such as the last job of a run, is
  not limited, and gets the whole CPU for its next step as soon as the others end.
