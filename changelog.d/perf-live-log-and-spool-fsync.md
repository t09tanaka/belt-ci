### Changed

- The parent's live log collection no longer fsyncs or writes the database when a stream has nothing
  new. Before, every poll of a running `belt exec` appended an empty chunk (an `F_FULLFSYNC` of the log
  and its directory) and took two write transactions, 30 to 40 full syncs a second for one quiet command.
  A poll whose answer matches the committed progress now only reads the database; one that brings bytes
  or a new end, truncation or drop count is committed as before.
- A log collection step reads up to four `read_log` chunks (up to 256 KiB each, before 64 KiB) and then
  appends them with one fsync and one commit. The committed length still never passes what was synced,
  and a crash before the commit is repaired from the committed offset as before.
- The worker's supervisor syncs a running command's log spool at most every second (five looks, never
  less than one), instead of every 200 ms look; the cancel, lease and timeout checks keep their pace, a
  1 MiB tail is still synced at once and the end of each node always syncs. A stream with nothing new
  since its last sync is not synced again, and the positions of both streams are stored in one commit,
  only for a stream that moved. A short tail of a running command's output (below 1 MiB) can therefore take up to about a
  second, before 200 ms, to show in `belt logs --follow`.
- The supervisor records a started command (its identity, `active` and the `running` receipt) in one
  commit instead of three, and the end of an attempt (both final log positions, the references of the
  logs and each artifact, and the result) in one commit instead of `4 + artifacts`. A step that fails
  still leaves the steps before it committed, as the separate commits did. Appending an empty list of
  events no longer opens a write transaction.
