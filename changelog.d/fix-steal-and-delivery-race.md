### Fixed

- Work-stealing no longer takes an attempt off its worker once it has begun a
  step that starts no command (an `actions/download-artifact` or
  `actions/upload-artifact` step): such an attempt is working, not waiting,
  and taking it off threw away what it had fetched. The worker reports when
  the first such step began (`in_process_step_at_ms` in the attempt status;
  an older worker does not, and its attempts are handled as before).
- The placement right after a steal now goes to the worker work-stealing
  chose whenever that worker is compared with a usable forecast (decision
  reason `stolen`), instead of being decided again by earliest finish and
  often going back to the worker it was taken off. When that worker cannot
  take it any more, the task is placed as usual.
- A task is no longer given to the only worker compared when the source of
  the run reached another worker while the placement waited for forecasts:
  the delivery no longer counted as under way, and that worker had not been
  compared. The task now waits for the next tick, which compares both.
