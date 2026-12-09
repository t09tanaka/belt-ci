### Fixed

- An install script (`prepare` running `husky`, say) that finds the
  repository's `.git/config` locked is now tried again for up to about 15
  seconds, with a wait that doubles, instead of for under a second. Writers
  that fast-worktree does not serialize (another worktree's `git branch -d`,
  a hook, the user's git) could keep the lock taken longer than that on a
  machine running many adds of one repository at once, and the add failed
  with `could not lock config file`. When it still fails, the output says
  how old the lock file is, or that it is gone, so that a lock file left by
  a killed git can be told from a busy writer.
