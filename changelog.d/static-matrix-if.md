### Fixed

- A setup step under an `if:` that depends only on the task's own matrix (`matrix.project == 'root'`, with `==`, `!=`, `&&`, `||`, `!` and literals) is now decided when the task is planned: a step that runs requires its toolchain version like any other step, with no warning, and a step that does not run requires nothing. Before, every such step was an alternative whose version was dropped, so a task could land on a worker with an older interpreter than its step installs. A condition that reads anything else (`runner`, `needs`, `steps`, `github`, a function) is unchanged.
