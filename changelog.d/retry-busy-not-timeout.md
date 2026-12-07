### Fixed

- `belt retry` no longer ends with `parent request timeout` while a source delivery holds the transfer, even though the retry was accepted later. The resident now answers `SOURCE_BUSY` after 3 seconds, having accepted nothing, and `belt retry` sends the same request again until the inputs are free (up to 5 minutes).
