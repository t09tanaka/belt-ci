### Changed

- Masking secrets in command output is faster. Each secret is now searched with a prebuilt `memchr` searcher instead of comparing at every byte, which matters for large output chunks with many secrets. What is masked is unchanged: overlapping and adjacent occurrences still become one mask.
