//! Appending to the log. Several processes write it (the resident and CLI
//! commands), so every append holds an exclusive lock on a sibling file
//! (`<path>.lock`), rotates inside it when needed ([`super::rotation`]) and
//! writes the whole line with one `write` on an `O_APPEND` descriptor.
//! The log and its lock are created 0600, a missing directory 0700.

use super::rotation::{self, Step};
use super::settings::Settings;
use std::fs::{DirBuilder, File, OpenOptions, Permissions};
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// The lock file beside the live file.
pub fn lock_path(live: &Path) -> PathBuf {
    let mut name = live.as_os_str().to_os_string();
    name.push(".lock");
    PathBuf::from(name)
}

fn ignore_missing(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

/// How long an append waits for the lock: a holder that was stopped must not
/// block the resident (or `belt ci`) for good. The caller treats the timeout
/// as any write failure (said once, retried on the next pass).
const LOCK_WAIT: Duration = Duration::from_secs(5);

fn private_open() -> OpenOptions {
    let mut options = OpenOptions::new();
    options
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW);
    options
}

/// Open `options` at `path` (a symlink there is refused) and make the file
/// 0600 even when it already existed with another mode.
fn open_private(options: &OpenOptions, path: &Path) -> io::Result<File> {
    let file = options.open(path)?;
    if file.metadata()?.permissions().mode() & 0o777 != 0o600 {
        file.set_permissions(Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

/// Append `line` (one record, `\n` included) to the log of `settings`.
pub fn append(settings: &Settings, line: &str) -> io::Result<()> {
    append_within(settings, line, LOCK_WAIT)
}

fn append_within(settings: &Settings, line: &str, wait: Duration) -> io::Result<()> {
    let live = &settings.path;
    if let Some(dir) = live.parent().filter(|d| !d.as_os_str().is_empty()) {
        if !dir.exists() {
            DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
        }
    }
    let lock = open_private(
        private_open().read(true).write(true).truncate(false),
        &lock_path(live),
    )?;
    let _held = crate::platform::flock::HeldLock::lock_within(lock, wait)?;
    // Opened under the lock: another process may have just rotated.
    let size = match std::fs::metadata(live) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
        Err(e) => return Err(e),
    };
    if rotation::must_rotate(size, line.len() as u64, settings.max_bytes) {
        for step in rotation::plan(settings.max_files) {
            ignore_missing(match step {
                Step::Remove(i) => std::fs::remove_file(rotation::file(live, i)),
                Step::Rename { from, to } => {
                    std::fs::rename(rotation::file(live, from), rotation::file(live, to))
                }
            })?;
        }
    }
    let mut file = open_private(private_open().append(true), live)?;
    let written = file.write(line.as_bytes())?;
    if written != line.len() {
        return Err(io::Error::new(
            io::ErrorKind::WriteZero,
            format!("short write: {written} of {} bytes", line.len()),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn settings(dir: &Path, max_bytes: u64, max_files: u32) -> Settings {
        Settings {
            enabled: true,
            path: dir.join("logs").join("audit.jsonl"),
            max_bytes,
            max_files,
        }
    }

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn appends_private_lines_in_a_private_directory() {
        let dir = tempfile::tempdir().unwrap();
        let s = settings(dir.path(), 4096, 2);
        append(&s, "{\"a\":1}\n").unwrap();
        append(&s, "{\"a\":2}\n").unwrap();
        assert_eq!(
            std::fs::read_to_string(&s.path).unwrap(),
            "{\"a\":1}\n{\"a\":2}\n"
        );
        assert_eq!(mode(&s.path), 0o600);
        assert_eq!(mode(&lock_path(&s.path)), 0o600);
        assert_eq!(mode(s.path.parent().unwrap()), 0o700);
    }

    #[test]
    fn rotation_keeps_the_bound_and_the_mode() {
        let dir = tempfile::tempdir().unwrap();
        let s = settings(dir.path(), 100, 2);
        let line = format!("{}\n", "x".repeat(39)); // 40 bytes
        for _ in 0..20 {
            append(&s, &line).unwrap();
        }
        let files: Vec<_> = (0..=3).map(|i| rotation::file(&s.path, i)).collect();
        assert!(files[0].exists() && files[1].exists() && files[2].exists());
        assert!(!files[3].exists());
        let mut total = 0;
        for f in &files[..3] {
            let len = std::fs::metadata(f).unwrap().len();
            assert!(len <= s.max_bytes, "{}", f.display());
            assert_eq!(mode(f), 0o600);
            total += len;
        }
        assert!(total <= s.max_bytes * (u64::from(s.max_files) + 1));
        assert_eq!(std::fs::metadata(&files[1]).unwrap().len(), 80);
    }

    #[test]
    fn a_stuck_lock_holder_times_out_the_append_without_a_write() {
        let dir = tempfile::tempdir().unwrap();
        let s = settings(dir.path(), 4096, 2);
        append(&s, "{\"a\":1}\n").unwrap();
        let holder = crate::platform::flock::HeldLock::try_lock(
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(lock_path(&s.path))
                .unwrap(),
        )
        .unwrap();
        let err = append_within(&s, "{\"a\":2}\n", Duration::from_millis(80)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        drop(holder);
        append_within(&s, "{\"a\":3}\n", Duration::from_secs(5)).unwrap();
        assert_eq!(
            std::fs::read_to_string(&s.path).unwrap(),
            "{\"a\":1}\n{\"a\":3}\n"
        );
    }

    #[test]
    fn an_existing_file_is_made_private_and_a_symlink_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let s = settings(dir.path(), 4096, 2);
        append(&s, "{\"a\":1}\n").unwrap();
        for file in [s.path.clone(), lock_path(&s.path)] {
            std::fs::set_permissions(&file, Permissions::from_mode(0o644)).unwrap();
        }
        append(&s, "{\"a\":2}\n").unwrap();
        assert_eq!(mode(&s.path), 0o600);
        assert_eq!(mode(&lock_path(&s.path)), 0o600);

        let target = dir.path().join("elsewhere");
        std::fs::write(&target, "keep\n").unwrap();
        std::fs::remove_file(&s.path).unwrap();
        std::os::unix::fs::symlink(&target, &s.path).unwrap();
        assert!(append(&s, "{\"a\":3}\n").is_err());
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "keep\n");
        std::fs::remove_file(&s.path).unwrap();
        let lock = lock_path(&s.path);
        std::fs::remove_file(&lock).unwrap();
        std::os::unix::fs::symlink(&target, &lock).unwrap();
        assert!(append(&s, "{\"a\":4}\n").is_err());
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "keep\n");
    }

    #[test]
    fn keeping_no_rotated_file_starts_the_live_one_again() {
        let dir = tempfile::tempdir().unwrap();
        let s = settings(dir.path(), 10, 0);
        append(&s, "123456\n").unwrap();
        append(&s, "abcdef\n").unwrap();
        assert_eq!(std::fs::read_to_string(&s.path).unwrap(), "abcdef\n");
        assert!(!rotation::file(&s.path, 1).exists());
        // a line longer than the bound is written whole, alone
        append(&s, "a long line over ten\n").unwrap();
        assert_eq!(
            std::fs::read_to_string(&s.path).unwrap(),
            "a long line over ten\n"
        );
    }

    #[test]
    fn concurrent_appends_never_interleave() {
        let dir = tempfile::tempdir().unwrap();
        let s = settings(dir.path(), 64 * 1024, 3);
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let s = s.clone();
                std::thread::spawn(move || {
                    for i in 0..50 {
                        let line =
                            format!("{{\"t\":{t},\"i\":{i},\"pad\":\"{}\"}}\n", "p".repeat(500));
                        append(&s, &line).unwrap();
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let mut count = 0;
        for i in 0..=3 {
            let Ok(text) = std::fs::read_to_string(rotation::file(&s.path, i)) else {
                continue;
            };
            for line in text.lines() {
                let v: serde_json::Value = serde_json::from_str(line).unwrap();
                assert_eq!(v["pad"].as_str().unwrap().len(), 500);
                count += 1;
            }
        }
        assert_eq!(count, 400);
    }

    #[test]
    fn an_unwritable_place_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("file");
        std::fs::write(&blocker, "").unwrap();
        let s = Settings {
            enabled: true,
            path: blocker.join("audit.jsonl"),
            max_bytes: 4096,
            max_files: 1,
        };
        assert!(append(&s, "x\n").is_err());
    }
}
