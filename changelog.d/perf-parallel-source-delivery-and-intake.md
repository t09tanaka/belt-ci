### Changed

- Sources are delivered to several workers at once. The resident held one lock (and an exclusive
  `transfer.lock`) for the whole of every delivery, so a slow worker, up to the 30-second cap, held up
  every other. Deliveries now hold both shared; a `retry` still holds them alone, behind the
  deliveries in front of it. Making, reusing and removing a bundle still goes one at a time (in the
  resident, and across processes by the `flock` of `sources/bundles/`).
- A bundle is kept for the next transfer that needs the same one (another worker that holds the same
  commits, or the rest of an attempt cut at 30 seconds) instead of being removed after each attempt:
  for 10 minutes since it was written, and 16 files in the store at most. Two transfers that need it
  at once make it once. A bundle the worker refuses (`INVALID_INPUT`, `bundle_base_missing`) is
  removed.
- A delivery attempt no longer asks the worker again whether it has the source when the delivery loop
  has just been told it does not, and asks which files it holds in questions of 4096 (the limit of
  every worker version) instead of 256 when the worker agreed on `blob_batch` (and looks the files up
  in one go): each question also makes the worker look at its clone.
- The parent reads the next batch of small files while the batch before is sent.
- A worker unpacks a received bundle once. It still tries it in a scratch repository first, so a
  refused bundle never touches the clone; what the bundle brought there is then moved into the clone
  and the refs are taken from it, all or none, instead of unpacking the bundle into the clone again.
- A worker moves the received files into its store instead of copying them: they were synced when
  they arrived and are on the store's file system, so each is read once to check its hash and size and
  then renamed into place, without a second copy and sync.
- Fewer source-store lookups: a worker looks up which received files its store holds a slice at a time
  (one lock and one connection to the index each) instead of one file at a time, a publication asks
  the index about every file of a manifest on one connection, a `blob_put_batch` lists the source's
  staged files once instead of once per file, and the check of a retried run's source looks up each
  manifest's files at once.
