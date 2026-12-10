### Added

- `StepExecutor::job_threads()` lets an executor give the job its CPU share at each step: the variables in
  `cpu::JOB_THREAD_ENV` (unless the caller, workflow, job or step sets them) and the step's weight, as
  `Runner::job_threads` does. It is asked before each step, so a job that becomes the only one running gets
  more threads for its next step; a step that has started keeps what it was given. A share set on the runner
  (`PinnedExecution::with_job_threads`, `local-ci run`) still wins. The default, `None`, is as before.
