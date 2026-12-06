### Fixed

- `actions/cache` and `setup-*` `cache:` restores no longer fail with `cp: ... clonefile failed: File exists` when jobs restore into the same directory (such as `~/.npm`) at once: restores into one directory now take turns, and what is there is overwritten as GitHub's restore does.
- A failed restore's note keeps the first three lines of `cp`'s message and a count of the rest, not all of it (it was close to 1 MB).
