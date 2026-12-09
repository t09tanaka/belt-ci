### Fixed

- An install script (`prepare` running `husky`, say) that finds the
  repository's `.git/config` locked is now tried again for about 15 seconds,
  with a wait that doubles, instead of for under a second. Writers that
  fast-worktree does not serialize (`git branch -d`, a hook, the user's git)
  write that file too, and a lock that stayed taken longer than the old
  tries failed adds that ran many at once in one repository. When it still
  fails, the output says how old the lock file is, or that it is gone, so
  that a lock file left by a killed git can be told from a busy writer.
