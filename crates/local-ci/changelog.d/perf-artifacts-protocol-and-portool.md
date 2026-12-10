### Added

- `artifact_io::upload_checked_to_scratch`: an upload into an area that does not outlive the step,
  whose files are not synced one by one (the receipt is still written last).
- `PortoolHook` and `ExecContext::set_portool_hook`: a host whose executable is the portool binary
  can run `sync` and `release` in-process; without a hook the binary is started as before. A hook
  release keeps the 5 second bound.

### Changed

- `download-artifact` reads and hashes each file once: the buffer checked against the receipt
  before anything is placed is the one written (up to 256 MiB held in all; a file past that is read
  and checked again when it is placed, as before).
- Files placed in the job's workspace by `download-artifact` are no longer synced to disk one by
  one; they are still written whole and renamed into place.
