### Added

- `belt top --all` shows every open run, with its tasks, failures and successes, as `belt top` did before.

### Changed

- `belt top` shows only the open runs that have a task running or waiting. A run whose tasks all ended
  (it stays open because one failed) is no longer listed, and neither is a run that has only a joined
  matrix origin left: once every variant of a dynamic matrix ended, the origin stays `held` without an
  attempt and nothing releases it, so it is no longer shown or counted as waiting. A job that needs a
  failed one is still shown while it is held, since it is released to evaluate its `if:`. The heading's
  counts, the failure and success lines and `belt --json top` follow the same selection (the JSON keys
  are unchanged), and the run, failure and success bounds are counted after it, so old runs no longer
  push a run going on out of the view. When nothing is going on, the screen says so and points to
  `--all`.
