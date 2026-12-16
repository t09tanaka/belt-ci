### Fixed

- A worker that had been sent 256 different frozen plans (or 1 GiB of them)
  within the retention time refused every further one with `OVERLOADED`, even
  with nothing running, until the GC removed old ones. A delivery that does
  not fit now evicts the plans used longest ago. A plan an unfinished attempt
  names, or one delivered or accepted within the last minute, stays; the
  delivery is refused only when nothing else can make room.
