### Changed

- A CI task whose step the task's own matrix keeps from running (an
  `if: matrix.os == 'ubuntu-latest'` step on the macOS leg) is now forecast
  from the runtimes its workers recorded. Before, that step was asked for as
  one more command, no run ever measured it, and every worker answered with
  the fallback figure for the whole task (see the local-ci changelog).
- A worker that never ran a task is now given the runtime the others measured
  scaled by cores: their runtimes times their cores (the lower median),
  divided by its own. An 8-core worker no longer ties with a 12-core one that
  measured the task and wins on its id; a worker with more cores is given
  less. Placement, `belt estimate` and the placement preview read the cores
  each worker reported at `inspect`, and the placement reason says
  `scaled to N cores` (`baseline_cores` in the decision). When a worker that
  measured the task, or the one given the runtime, did not report its cores,
  the plain median is given as before.
- The tasks of a run whose chains have no measured duration (the first run of
  a workflow, or one whose durations aged out), and those whose chains are
  equally long, are now queued with the task more tasks wait for first: a
  build that test shards need goes before jobs nothing needs, instead of in
  the workflow's order.
