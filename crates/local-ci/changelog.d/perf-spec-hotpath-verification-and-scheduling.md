### Changed

- A staged capture no longer reads every object it finds in the store whole to verify it. An object read
  whole has its metadata (device, inode, size, modification and change time, mode) kept when it had not
  changed for at least 2 seconds before the read and no one else can write it; while that metadata holds and
  the record is under 24 hours old the object is reused without reading it, and any change is read whole at
  once. The records are also kept in `verified-objects` at the root of the store (a bounded cache of at most
  131,072 lines, written only when it changed), so the next process finds them.

### Added

- `local_ci::source::verify_reused_objects_fully()`: the next capture of the process reads every object it
  reuses whole.
