### Changed

- `ratatui` is built with only its `crossterm` backend (`default-features = false`), as belt already
  builds it. The termwiz and termina backends, `ratatui-macros` and their dependencies are no longer
  compiled: the workspace lock file lists 58 fewer packages. `task-traffic-controller top` is unchanged.
