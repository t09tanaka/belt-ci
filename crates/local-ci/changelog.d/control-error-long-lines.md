### Fixed

- A failed docker control command no longer loses its cause when the stderr line is long (for example `Bind for 127.0.0.1:3307 failed: port is already allocated` after a 64-digit container id): the line is cut in the middle, keeping its start and end, instead of being withheld whole. Lines with secrets are still withheld and given values are still hidden.
