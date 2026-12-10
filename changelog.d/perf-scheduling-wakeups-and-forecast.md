### Changed

- The Forecast request no longer waits for a CPU sampling interval when the last CPU figure is only
  stale, and no longer reads and decodes the whole CI step history (`history.jsonl`) on every request:
  an unchanged file costs nothing and a grown one is read from where the last request stopped.
- A task a worker runs now gives its jobs the same CPU share `local-ci run` does: when the worker runs
  several tasks at once, each job gets the cores divided between them in `CARGO_BUILD_JOBS`,
  `NEXTEST_TEST_THREADS` and `RUST_TEST_THREADS` (what the caller, workflow, job or step sets stays), and
  its steps are admitted by task-traffic-controller with that weight instead of the weight learned
  earlier. A worker that runs one task at a time is unchanged.
- The shards a test discovery splits a job into, and the members of a dynamic matrix, now queue where
  the task they come from was submitted instead of behind every task submitted since; among themselves
  they keep the order they were made in.
- The Forecast request keeps the frozen plans it has verified (up to 16, the least recently used goes
  first) between requests, so it no longer reads and hashes every task's plan from disk and rebuilds its
  planner each time.
- The Forecast request now also fills a step's weight and peak memory from the CI step history, the way
  task-traffic-controller learns them for admission, wherever the request or the accepted attempt leaves
  them unknown (a figure the request carries is kept; failed runs are ignored). Before, those steps were
  simulated with the default weight and no memory.
- The parent now lets the shards of a test discovery and the members of a dynamic matrix into the queue
  in the same pass that made them (it reads the run again, up to 4 times per pass), instead of a
  heartbeat later.
- The parent lets CI runs go on soon (at most every 50 ms) after a commit that changed a run, a task or
  an attempt, instead of only on its heartbeat; closing complete runs and removing old frozen plans stay
  on the heartbeat.
- A task let into the queue (a submission, or a CI task whose needs ended) is now placed by a tick soon
  after (ticks woken this way are at least 250 ms apart) instead of at the next heartbeat. The heartbeat,
  and with it leases and the other periodic work, is unchanged.
