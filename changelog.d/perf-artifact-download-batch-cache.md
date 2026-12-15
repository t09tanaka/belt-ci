### Changed

- `actions/download-artifact` no longer moves one 640 KiB chunk per parent
  tick. A worker and parent that both offer the new `hello` feature
  `ci_workflow_artifact_batch_v1` hand the step's next request back with each
  answer, so one pass answers up to 64 requests (for at most a second). With a
  worker or parent that lacks it, a pass answers one request, as before.
- A worker keeps each artifact file it downloaded and verified in
  `artifact-cache/` of its state directory, by SHA-256. The next step on the
  same worker that downloads the same bytes (another shard of the job, a later
  job of the run) places that copy without asking the parent, hashes it, and
  fetches the file again if it does not match. A step that downloads a file
  another step on the worker is fetching waits for it instead of fetching it
  twice (for up to 10 minutes). A cache that fails only costs the fetch. The
  cache keeps a file for 24 hours after its last use and at most 4 GiB or
  4,096 files, least recently used first; the bounds are applied at the end
  of each download step that kept a file and when the worker starts.
