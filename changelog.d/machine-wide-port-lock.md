### Fixed

- Two jobs of one run that publish the same fixed host port from `services:` (a database on `127.0.0.1:3307`) no longer fail with "port is already allocated" when they land on one worker. Their port locks now live in the worker's `ci-locks` directory, shared by every attempt, instead of in each attempt's own directory where they never met.
- The repository lock (taken by an exclusive job that binds something fixed, or that has `services:` and no portool) now holds across the attempts of a worker too: it is `ci-locks/repository-<hash>.lock`, one per repository (by the capture's repository id; a source without one keeps the lock in the attempt), and an attempt that waits for it can be cancelled. The `--containers` slot stays in the attempt's own directory, so the exclusive jobs of different attempts are not run one at a time.
- A task spec without `shared_locks` (written by an earlier worker) still reads, with its locks in the attempt's directory as before.
