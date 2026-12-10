### Changed

- The Forecast request no longer waits for a CPU sampling interval when the last CPU figure is only
  stale, and no longer reads and decodes the whole CI step history (`history.jsonl`) on every request:
  an unchanged file costs nothing and a grown one is read from where the last request stopped.
- When local-ci gives a step a weight, that weight now reaches task-traffic-controller as the step's
  weight. belt does not set a job CPU share yet, so admission is unchanged.
- The Forecast request keeps the frozen plans it has verified (up to 16, the least recently used goes
  first) between requests, so it no longer reads and hashes every task's plan from disk and rebuilds its
  planner each time.
- The Forecast request now also fills a step's weight and peak memory from the CI step history by the
  rule task-traffic-controller admits the step with (configured pattern weights, minimum and initial
  weights, and the budget ceiling included), wherever the request or the accepted attempt leaves
  them unknown (a figure the request carries is kept; failed runs are ignored). Before, those steps were
  simulated with the default weight and no memory.
- The parent now lets the shards of a test discovery and the members of a dynamic matrix into the queue
  in the same pass that made them (it reads the run again, up to 4 times per pass), instead of a
  heartbeat later.
- The parent lets CI runs go on soon (at most every 250 ms, the same gap as the ticks woken for
  placement: running attempts write to those tables often, and each pass reads every open run) after a
  commit that changed a run, a task or an attempt, instead of only on its heartbeat; closing complete
  runs and removing old frozen plans stay on the heartbeat.
- A task let into the queue (a submission, or a CI task whose needs ended) is now placed by a tick soon
  after (ticks woken this way are at least 250 ms apart) instead of at the next heartbeat. The heartbeat,
  and with it leases and the other periodic work, is unchanged.
