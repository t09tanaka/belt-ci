### Fixed

- A worker that refuses a source bundle with `bundle_base_missing` and names
  the same commits again, or still refuses it on the last rebuild, now gets a
  bundle with the whole history of the execution commit. Before, the parent
  built the same thin bundle three times and failed the transfer with
  `source bundle rebuild limit reached`. The limit of the first bundle and two
  rebuilds is unchanged.
