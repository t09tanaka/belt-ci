### Changed

- A workflow artifact upload no longer reads and hashes every file a second time when it is published.
  The files the parent hashed to their digests in the same pass (as they arrived, or when it found
  them already published) are checked only to be the same, unchanged file of the declared length (not
  removed, replaced, written or cut since); files published by an earlier pass are hashed again as before. Their
  directory is synced once for all of them instead of once per file.
- The check before a collection's acknowledgement still reads every artifact back against its
  digest, but syncs their directory once instead of once per artifact.
- A worker serves the chunks of an artifact (`blob_get`) from the file it opened for the first chunk,
  without looking up and parsing the attempt's stored result again for each chunk. At most 8 files
  are kept open; a file that was removed, replaced or cut is opened again from its name, and the
  files of an attempt are closed when it is acknowledged, released or retired. A `read_log` chunk
  opens the log file once instead of twice.
- The messages of a workflow artifact step (`pending.json`, the answers, the copy of a large receipt)
  and the files of the step's scratch area are no longer synced to disk one by one: they live only as
  long as the step, and are still written whole and renamed into place. The receipt a worker keeps in
  the run's artifact area is still synced.
- The `worker --stdio` bridge copies in 256 KiB pieces instead of 8 KiB, and a frame is encoded into
  one buffer instead of being built twice.
- A streamed source upload reads its chunks without three seeks each: the size is checked before a
  read that does not continue from where the file is, after the last chunk and on a short read. A
  file that grows or shrinks while it is sent is still refused with the same size error.
- ssh to a worker passes `ControlMaster=no` (a long-lived worker link does not become the master
  connection that a `ControlMaster auto` config would share; an existing `ControlPath` master is
  still used) and `IPQoS=throughput` (bulk traffic is not marked for the background class that
  OpenSSH before 10.1 used by default; newer versions read it as `none`, best effort).
- `belt workers upgrade` (and `workers add`) stage the binary faster. It is streamed from disk to
  ssh instead of being held in memory twice, and it is gzip-compressed on the wire when both the
  worker host and the parent have `gzip` (the SHA-256 is still checked over the unpacked bytes). The
  staged binary's `--version` check runs in the same ssh connection as the staging, so a fresh stage
  needs one connection fewer.
- A worker whose embedded portool is its own executable runs the per-job port `sync`
  in-process instead of starting belt again for each job (belt keeps the workspace and its block,
  so it does not release one per job).
