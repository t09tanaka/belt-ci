### Fixed

- `belt ci` no longer fails a run whose jobs all succeeded because a step note was too long to read. A failed cache restore puts the whole stderr of `cp` in a note (900 KB in one run); the receiver refused notes over 64 KiB, so every matrix job was joined as a failure and the run exited 1 while each job line said `success`. A worker now cuts a note to the limit before sending it, and a job joined as a failure names the reason on its lines.
