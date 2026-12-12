### Changed

- The resident now builds the source bundles of different sources side by side (up to four at once) instead of one at a time, so several projects submitted together no longer wait for each other's bundle. Transfers of one source still make its bundle once, and the sweep of old bundles runs only when no transfer holds the bundles (it is skipped otherwise and done by the next one).
