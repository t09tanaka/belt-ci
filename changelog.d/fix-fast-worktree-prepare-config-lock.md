### Fixed

- A failed workspace preparation now shows both what `fast-worktree add`
  printed on stdout and what it printed on stderr. Before, any line on stderr
  (a hook's `hint: run 'portool init' ...`) replaced the whole report, so the
  `FAILED <project>:` lines on stdout that said why the add failed were lost.
- The embedded fast-worktree waits about 15 seconds, instead of under one,
  for a repository `.git/config` that another git has locked while a project's
  install script writes it, and says how old the lock file is when it gives up.
