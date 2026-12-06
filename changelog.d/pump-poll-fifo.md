### Changed

- A running command's output reader no longer wakes 200 times a second while the command is silent. Once the command has the output FIFO open, the reader waits with `select(2)` and wakes when output arrives (no longer up to 5 ms late) or at most every 50 ms to notice that the command is over. The log's content, order, masking, limits and end conditions are unchanged.
