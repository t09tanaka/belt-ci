### Added

- `belt ci` runs jobs with `container:`, local composite actions, local reusable workflows, the common setup
  actions (pnpm, bun, uv, mise, rust-toolchain) and `hashFiles()` anywhere, as local-ci does; a task with a job
  container is placed only on a worker whose Docker engine answers, as one with services is.
