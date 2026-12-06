### Fixed

- Of several `add`s that find the same npm cache entry missing at once, one now makes it and the others wait for it, then clone it. Before, each ran its own `npm ci` for the same lockfile at the same time.
