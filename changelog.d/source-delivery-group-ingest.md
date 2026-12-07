### Changed

- A worker now moves a received source's files into its store in groups of up to 256 files or 64 MiB (a larger file goes alone): one database transaction binds the group to the transfer, the files are synced together before any is renamed into place, and one more transaction counts them. Before, every file cost two database commits and its own full sync. On a synthetic directory of 3,000 small files, the final batch that publishes the source went from 21 s to 2.9 s.
- The `ci_input_delivered` event now has `source_phases_ms`: how long the delivery attempt spent reading manifests, sending them, asking which files the worker holds, sending the files, and sending the bundle.
- A worker's store sweep now also removes the temporary object files (`.obj.tmp-<pid>-<n>`) that a process killed in the middle of a group left in `sources/tmp/`.
