### Changed

- The parent database gains the column `attempt.collection_closed`, kept by triggers on `collection`,
  and two partial indexes: the terminal attempts whose collection is still open, and the attempts of a
  worker whose live log may still be followed. The result collection pass and the live log walk seek
  them instead of reading every attempt kept for seven days, ten times a second. Whether a member has
  placed work that is not terminal is read from the live attempts. The worker database gains an index
  on `worker_attempt(attempt_id)`, so finding the member of an attempt no longer reads every row. Both
  are new schema versions: a previous binary refuses the migrated files, and a rollback restores both
  databases from the backup taken before the upgrade, as for every schema change.
- A read-only handle reads which tables and columns an older file has once, when it opens, instead of
  before each query (`belt tasks` asked SQLite's schema up to three times per task). Metadata queries
  sent to the resident (`belt runs`, `belt tasks`, `belt top`) are answered on up to four read-only
  handles kept between queries, instead of a new connection, thread and schema read for each.
- The resident's read-write connections keep temporary tables in memory and cache up to 16 MiB of
  pages. `synchronous`, `fullfsync` and `checkpoint_fullfsync` are unchanged.
- The input and secret delivery loops of each worker wake only on commits that change a run, a task,
  an attempt or another table they read, instead of on every commit (each live log chunk woke every
  loop of every worker). They still look once a second without a wake.
- A result collection pass that finds nothing to collect and no live log to follow doubles the wait
  before the next pass, from 100 ms up to one second; a change of a run, a task or an attempt starts
  the next pass at once.
- The source store lock and its checks before an input is delivered, and the probe's read of the
  connections file, no longer block the resident's async threads.
- A worker's tick sweeps ended attempts and collects garbage on its first tick, on the tick after an
  attempt ended (or after an attempt it gave up on ended, a cleanup could not start, or a release
  queued files for deletion), and otherwise once a minute, instead of every tick. The time-driven deletions (the
  acknowledgement wait, rows acknowledged before the start, events of no attempt) are one write
  transaction instead of three, and none when a read finds nothing due.
