### Changed

- Bulk bytes travel as binary between a coordinator and a worker of this version: blob chunks
  (`blob_put`, `blob_put_batch`), log bytes (`read_log`), artifact chunks (`blob_get`) and workflow
  artifact chunks go beside the JSON of their frame instead of inside it as base64, which was a
  third larger. Each one of at least 1 KiB that does not start like a compressed format (gzip,
  zstd, zip, PNG, JPEG, xz, bzip2, 7z, lz4, GIF, a Git pack or bundle) is compressed with zstd
  when that makes it smaller, so logs and source text cross a slow link in a fraction of the
  bytes. Both sides offer `binary_frame_v1` and `zstd_frame_v1` in `hello`; with a peer of an
  earlier version (or one that offers only the first), frames are JSON with base64 (or binary
  without compression) both ways, as before. A frame may not decode to more than the frame limit
  (2 MiB); a compressed section that claims more, or decompresses to another length than it
  claims, closes the connection before anything of that size is allocated. Secret bundles stay
  JSON and are never compressed.
- Collecting reads an artifact with up to four `blob_get`s in flight, and a log step with its
  batch of four `read_log`s in flight, once a first chunk came back whole, instead of waiting for
  each answer before asking for the next chunk, so a worker with a long round trip no longer
  costs a round trip per chunk. A worker that answers with an error is still asked once per pass.
  This needs nothing new of a worker.
