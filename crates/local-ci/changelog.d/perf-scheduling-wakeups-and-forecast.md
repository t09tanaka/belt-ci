### Changed

- `StepRequest` has a new field, `weight`: the weight the step would be given with
  `task-traffic-controller exec --weight` (the job's thread share), or `None`. A step executor passes
  it on to its own admission control.
  This is a breaking change for external code: because the field is public, every struct literal of
  `StepRequest` outside this crate must add `weight` (`None` keeps the old behaviour) to keep compiling.

### Added

- `PinnedExecution::with_job_threads(Option<usize>)` gives the jobs of a pinned run a thread share, as
  `local-ci run` does for its own jobs: the variables in `cpu::JOB_THREAD_ENV` (unless the caller,
  workflow, job or step sets them) and the weight of each step. The default, `None`, is as before.
