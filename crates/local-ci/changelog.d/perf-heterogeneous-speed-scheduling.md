### Changed

- `plan_task_demand` (and `DemandPlanner::demand` / `worker_demand`) no
  longer lists a step whose `if:` the task's own matrix values decide false
  (`matrix.os == 'ubuntu-latest'` on a `macos-latest` leg), nor one whose
  `if:` no matrix value can make true (`if: false`): such a step starts no
  command, so no run ever records its runtime, and a forecast that asked for
  it had nothing measured for the task. A condition that reads anything but
  the matrix is still listed and marked `conditional`. The step of a shard is
  always listed.
- `DemandPlanner::skipped_on` (and so `worker_demand`) also skips, on an OS,
  a step with a part of its top-level `&&` chain that reads nothing but
  `runner.os` and the task's matrix values and is false there:
  `runner.os != 'macOS' || matrix.os == 'macos-latest'` for the
  `ubuntu-latest` leg on macOS, also when `&& steps.x.outputs.hit != 'true'`
  follows. Before, only a leading `runner.os ==`/`!=` guard was read.
