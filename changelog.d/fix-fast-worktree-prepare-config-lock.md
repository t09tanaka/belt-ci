### Fixed

- A failed workspace preparation now shows both what `fast-worktree add`
  printed on stdout and what it printed on stderr. Before, any line on stderr
  (a hook's `hint: run 'portool init' ...`) replaced the whole report, so the
  `FAILED <project>:` lines on stdout that said why the add failed were lost.
- Workspace preparation on a worker no longer fails with `could not lock
  config file` when many tasks of one repository prepare at once: the
  embedded fast-worktree waits longer for the repository's `.git/config`.
