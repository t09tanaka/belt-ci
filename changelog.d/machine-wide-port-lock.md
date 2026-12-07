### Fixed

- Two jobs of one run that publish the same fixed host port from `services:` (a database on `127.0.0.1:3307`) no longer fail with "port is already allocated" when they land on one worker. Their port locks and `--containers` slots now live in the worker's `ci-locks` directory, shared by every attempt, instead of in each attempt's own directory where they never met.
