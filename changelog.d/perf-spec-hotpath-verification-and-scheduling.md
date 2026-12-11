### Changed

- Placement now counts the slowdown of running beside the tasks the parent already holds on a worker. A
  worker's forecast counts the wait for an active slot but not that tasks sharing its CPU and disk run
  longer, so the heavy tasks of a run piled up on the slightly faster worker while another sat idle. The
  predicted completion now adds, for each task held there up to the worker's `max_active_task`, `1 / slots`
  of the task's run and setup time (about twice as long with every slot taken, nothing on an idle worker or
  one whose slots are not known); the placement reason shows the amount and the busy slots.
- A worker that has never run a task and answers only a fallback ranking with a start is compared with the
  runtime the other candidates measured (the lower median) in place of the configured per-step figure, so a
  fixed 60 s step no longer beats a job measured at 180 s elsewhere. The reason shows the runtime it was given.
- The tasks of a submission are queued by the longest chain of work each one starts (its own measured
  duration plus the longest chain of the tasks that `needs` it), so a short job that a long one waits on
  starts before a longer job that nothing waits on.
- The time a transfer takes is learned per repository (and secret bundle and in-place), not per source, so
  the next commit's run finds the time of the last. Sources without a repository, readiness and collection
  stay keyed by the exact source.
- A task's acceptance no longer measures every tool again once the profile is 30 seconds old: with unchanged
  tool files it is accepted against the cached profile while the profile is measured again in the
  background; only drift or a profile older than 10 minutes is measured before the answer.
- The check of a toolchain before each launch no longer reads a sealed install whole: a file without a write
  bit whose metadata (device, inode, size, modification and change time, mode) is unchanged since this process
  last hashed it, within 10 minutes, is not read again; any other file is hashed and its drift seen.
- A capture no longer reads every object it finds in the source store whole: an object whose metadata is
  unchanged since it was read whole, within 24 hours, is reused as it is (see local-ci). Its records are kept
  in `sources/verified-objects`.
