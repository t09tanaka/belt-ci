//! `[audit]` of the user config, resolved. Pure: the caller reads the file
//! and knows the coordinator's state directory.

use crate::config::model::Audit;
use std::path::{Path, PathBuf};

/// The live file when `path` is not set, in the coordinator state directory.
pub const DEFAULT_FILE: &str = "audit.jsonl";
pub const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024;
pub const MIN_MAX_BYTES: u64 = 4096;
pub const MAX_MAX_BYTES: u64 = 1024 * 1024 * 1024;
pub const DEFAULT_MAX_FILES: u32 = 5;
/// The most rotated files kept (and the most an export looks for).
pub const MAX_MAX_FILES: u32 = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    pub enabled: bool,
    /// The live file; the rotated ones are `<path>.1` .. `<path>.<max_files>`.
    pub path: PathBuf,
    /// The live file is rotated before a line would take it past this.
    pub max_bytes: u64,
    /// Rotated files kept: the log takes at most
    /// `max_bytes * (max_files + 1)` (one line longer than `max_bytes` is
    /// kept whole, alone in its file).
    pub max_files: u32,
}

/// `audit` resolved against `state_dir`, the coordinator state directory
/// (`None` on a machine that is not initialized). A relative `path` is
/// relative to `state_dir`. Disabled unless `enabled = true`.
pub fn resolve(audit: Option<&Audit>, state_dir: Option<&Path>) -> Result<Settings, String> {
    let empty = Audit::default();
    let audit = audit.unwrap_or(&empty);
    let max_bytes = audit.max_bytes.unwrap_or(DEFAULT_MAX_BYTES);
    if !(MIN_MAX_BYTES..=MAX_MAX_BYTES).contains(&max_bytes) {
        return Err(format!(
            "[audit] max_bytes must be {MIN_MAX_BYTES}..={MAX_MAX_BYTES}, not {max_bytes}"
        ));
    }
    let max_files = audit.max_files.unwrap_or(DEFAULT_MAX_FILES);
    if max_files > MAX_MAX_FILES {
        return Err(format!(
            "[audit] max_files must be 0..={MAX_MAX_FILES}, not {max_files}"
        ));
    }
    let file = match audit.path.as_deref() {
        Some("") => return Err("[audit] path must not be empty".into()),
        Some(path) => PathBuf::from(path),
        None => PathBuf::from(DEFAULT_FILE),
    };
    let path = if file.is_absolute() {
        file
    } else {
        match state_dir {
            Some(dir) => dir.join(file),
            None => {
                return Err(
                    "[audit] path is relative to the coordinator state directory, \
                     and belt is not initialized here (run belt init)"
                        .into(),
                )
            }
        }
    };
    Ok(Settings {
        enabled: audit.enabled.unwrap_or(false),
        path,
        max_bytes,
        max_files,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn audit(f: impl FnOnce(&mut Audit)) -> Audit {
        let mut a = Audit::default();
        f(&mut a);
        a
    }

    #[test]
    fn defaults_to_disabled_in_the_state_directory() {
        let state = Path::new("/state");
        let s = resolve(None, Some(state)).unwrap();
        assert_eq!(
            s,
            Settings {
                enabled: false,
                path: state.join("audit.jsonl"),
                max_bytes: DEFAULT_MAX_BYTES,
                max_files: DEFAULT_MAX_FILES,
            }
        );
        let on = audit(|a| a.enabled = Some(true));
        assert!(resolve(Some(&on), Some(state)).unwrap().enabled);
        // the bounds the spec states: 10 MiB live, 4 KiB..=1 GiB
        assert_eq!(DEFAULT_MAX_BYTES, 10_485_760);
        assert_eq!(MAX_MAX_BYTES, 1_073_741_824);
    }

    #[test]
    fn a_relative_path_needs_the_state_directory() {
        let rel = audit(|a| a.path = Some("logs/audit.jsonl".into()));
        assert_eq!(
            resolve(Some(&rel), Some(Path::new("/state"))).unwrap().path,
            Path::new("/state/logs/audit.jsonl")
        );
        assert!(resolve(Some(&rel), None).unwrap_err().contains("belt init"));
        assert!(resolve(None, None).is_err());
        let abs = audit(|a| a.path = Some("/var/audit.jsonl".into()));
        assert_eq!(
            resolve(Some(&abs), None).unwrap().path,
            Path::new("/var/audit.jsonl")
        );
        let empty = audit(|a| a.path = Some(String::new()));
        assert!(resolve(Some(&empty), None).unwrap_err().contains("empty"));
    }

    #[test]
    fn bounds_are_checked() {
        let state = Some(Path::new("/s"));
        for (bytes, ok) in [
            (MIN_MAX_BYTES - 1, false),
            (MIN_MAX_BYTES, true),
            (MAX_MAX_BYTES, true),
            (MAX_MAX_BYTES + 1, false),
        ] {
            let a = audit(|a| a.max_bytes = Some(bytes));
            let got = resolve(Some(&a), state);
            assert_eq!(got.is_ok(), ok, "{bytes}");
            if ok {
                assert_eq!(got.unwrap().max_bytes, bytes);
            } else {
                assert!(got.unwrap_err().contains("max_bytes"));
            }
        }
        for (files, ok) in [(0, true), (MAX_MAX_FILES, true), (MAX_MAX_FILES + 1, false)] {
            let a = audit(|a| a.max_files = Some(files));
            let got = resolve(Some(&a), state);
            assert_eq!(got.is_ok(), ok, "{files}");
            if ok {
                assert_eq!(got.unwrap().max_files, files);
            } else {
                assert!(got.unwrap_err().contains("max_files"));
            }
        }
    }
}
