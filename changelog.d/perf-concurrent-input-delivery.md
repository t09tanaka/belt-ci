### Changed

- The resident now brings the inputs of up to four runs to a worker side by side instead of one after another, so runs submitted together are no longer staggered by each other's delivery. Runs of one source still go in order (the second finds the first one's files on the worker), and each run's ordering, retries and failure counts are as before.
