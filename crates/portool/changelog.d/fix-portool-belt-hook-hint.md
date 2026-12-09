### Fixed

- A hook that runs `belt port sync` (also `"$BELT" port sync`) now counts as
  invoking portool: `sync` no longer prints the `portool init` hint and
  `doctor` no longer reports it as not invoking portool. `unhook` and `deinit`
  report it as a hook they could not remove.
