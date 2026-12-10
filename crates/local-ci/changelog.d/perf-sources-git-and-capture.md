### Added

- `CaptureOptions::checkout_of`: for the capture of a scratch checkout made from another repository (a
  commit captured as it is), that repository's common Git directory. Every such checkout of one
  repository then shares one private repository in the store (`git/<key>.git`), apart from the one of
  the worktree captures of it, so the history is copied in once instead of once per checkout; and LFS
  payloads are read, only read, from that directory's `lfs/objects`, so the checkout needs no copy of
  the LFS store. Submodules are captured as without it.

### Changed

- The export of a source finds the private repository that holds its snapshot ref by asking Git only
  of those whose files name the ref (a loose ref, or a ref line of `packed-refs`), normally one. Before,
  it ran `git rev-parse` in every private repository of the store, one after the other, until one
  answered. A ref store that is not files (reftable) is still found: the others are asked when none of
  the named ones holds the ref.
- A durable staged capture no longer syncs the staged copy of an object the store has already: the
  install reads the store's copy whole and reuses it, as before, and syncs the staged bytes before it
  links them only when the store's copy is gone by then. The install syncs the directory of an object
  only when it linked the object (or made the directory), not for one it reused. A capture whose files
  are all in the store no longer pays one full sync per file and one per `objects/<aa>` directory.
- A capture no longer looks at the stat of every file a third time after it read them: the second look
  of the working tree compares those stats already.

### Fixed

- Two captures that make the same private repository at once no longer fail with `git init: ... File
  exists`: the repository is made under a temporary name and renamed into place. A capture that loses
  the lock of a ref to another capture of the same commit or source takes the ref when it already has
  the value its name fixes, and tries once more when it does not.
