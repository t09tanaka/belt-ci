### Fixed

- A task whose workspace could not be prepared (`fast-worktree add`) now says what failed. The failure reason keeps the lines that report an error (`npm error ...`, `error:`, `FAILED`) instead of the first 2000 characters of the output, which were the warnings before the error. The whole output (the last 16 KiB the workspace layer keeps) is stored as the attempt's stderr log, so `belt logs <task>` shows it; it counts against the task's log limit and is removed with the attempt's logs. No wire change.
