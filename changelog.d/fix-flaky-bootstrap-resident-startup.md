### Fixed

- A new coordinator or worker database now takes all of its schema steps in one commit instead of one commit per step. Each commit is a full flush of the drive cache (`F_FULLFSYNC` on macOS), so creating the coordinator database cost about 30 flushes; on a machine busy with other writes, the first start of a resident spent most of its time waiting on them and could pass its 20-second startup limit (`resident startup timed out`). An existing database still migrates one committed step at a time.
