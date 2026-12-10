### Changed

- `StepRequest` has a new field, `weight`: the weight the step would be given with
  `task-traffic-controller exec --weight` (the job's thread share), or `None`. A step executor passes
  it on to its own admission control. Code that builds a `StepRequest` must set it.

### Added

- `PinnedExecution::with_job_threads(Option<usize>)` gives the jobs of a pinned run a thread share, as
  `local-ci run` does for its own jobs: the variables in `cpu::JOB_THREAD_ENV` (unless the caller,
  workflow, job or step sets them) and the weight of each step. The default, `None`, is as before.
