### Changed

- The worker's pinned runs restore and save the `target/` of Rust jobs in the build cache next to its
  `actions/cache`, scoped by repository, OS and architecture, and off when the source names no
  repository or `LOCAL_CI_NO_BUILD_CACHE` is set.
