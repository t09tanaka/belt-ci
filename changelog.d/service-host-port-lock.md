### Fixed

- Jobs whose `services:` publish the same fixed host port (a port the steps do not reference as `job.services.<id>.ports[...]`) no longer fail at `docker run` when they run at once on one machine: each takes a lock on the host port, keeps it until its service containers are removed, and the later job waits (printing `waiting for host port N held by another job`). Ports are not renumbered.
