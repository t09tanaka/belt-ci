### Changed

- The node_modules cache's check that an install wrote nothing outside `node_modules` walks the workspace in parallel (by up to 8 threads once the tree has enough directories to share out), so it costs less on large monorepos. What it finds is unchanged.
