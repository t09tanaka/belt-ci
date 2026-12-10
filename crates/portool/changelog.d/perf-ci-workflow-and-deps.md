### Changed

- Depends on toml 1 (from 0.8), which needs Rust 1.85, portool's minimum. `portool::Error` now
  converts from toml 1's `toml::de::Error` (`From`); a library caller that used `?` on a toml 0.8 error
  in a function returning `portool::Result` has to convert it, or move to toml 1 as well.
