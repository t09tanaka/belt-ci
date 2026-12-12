### Fixed

- A new coordinator or worker database now takes all of its schema steps in one commit instead of one commit per step. Each commit is a full flush of the drive cache (`F_FULLFSYNC` on macOS), so creating the two databases cost about 45 flushes at the first start of a resident. On a machine busy with other writes each flush waits behind those of other processes, and the start could pass its 20-second limit (`resident startup timed out`). An existing database still migrates one committed step at a time.
