### Changed

- The Forecast request no longer waits for a CPU sampling interval when the last CPU figure is only
  stale, and no longer reads and decodes the whole CI step history (`history.jsonl`) on every request:
  an unchanged file costs nothing and a grown one is read from where the last request stopped.
