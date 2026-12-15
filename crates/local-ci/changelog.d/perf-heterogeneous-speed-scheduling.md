### Changed

- `plan_task_demand` (and `DemandPlanner::demand` / `worker_demand`) no
  longer lists a step whose `if:` the task's own matrix values decide false
  (`matrix.os == 'ubuntu-latest'` on a `macos-latest` leg), nor one whose
  `if:` no matrix value can make true (`if: false`): such a step starts no
  command, so no run ever records its runtime, and a forecast that asked for
  it had nothing measured for the task. A condition that reads anything but
  the matrix is still listed and marked `conditional`. The step of a shard is
  always listed.
