### Changed

- A worker that uploads a workflow artifact keeps the files the parent
  accepted in its `artifact-cache/`, like the files it downloads. A later step
  on the same worker that downloads the same bytes (another shard of the job,
  a later job) places them from there, hashed, instead of fetching back what
  the worker just sent. What is kept is a new copy, made like a fetched file,
  so a file placed from it has the same mode as the same file fetched (not
  the uploaded file's executable bits). The cache's bounds are applied after
  the upload too.
- The resident parent answers the chunks of an `actions/download-artifact`
  step from a task of its own, one after another for as long as the step asks
  them, instead of one pass of at most a second per tick. Between two passes
  a download waited for the rest of the tick (every worker looked at, every
  attempt followed, tasks placed), and no chunk moved meanwhile. Each stream
  logs one line when it ends: chunks, bytes, time, the time spent reading and
  calling the worker, and why it ended. It needs a worker that agreed
  `ci_workflow_artifact_batch_v1`; with any other worker, and in a parent that
  only ticks, a download moves on in the tick's passes as before.
- A step that waits for the parent's answer to an artifact action looks for it
  at most every 8 ms (40 ms before), so a chunk that arrived over the network
  is taken a few milliseconds later instead of up to 40.
