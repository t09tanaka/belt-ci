### Added

- A pass that holds the source store lock exclusively for 1 second or more now writes one line when it releases it, naming the pass, how long it held the lock, and its pid (`source store lock held exclusively for 6.3s by a source retention page (pid 123)`; in the resident, to `resident.log`), so the next wait for the lock can be traced to what held it.

### Fixed

- `belt ci` and `belt submit` no longer fail with "captured inputs are temporarily busy" right after capturing the source when a retention pass of the resident holds the source store lock for a few seconds. The capture in the command, and the resident's acceptance of that capture, now wait up to 30 seconds for the lock instead of 2. Control requests that must answer within 5 seconds (`cancel`, `retry`) still wait 2 seconds.
