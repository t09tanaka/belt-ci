//! A bounded file for the stderr of a service that its manager keeps no output
//! of. launchd sends it to /dev/null unless the plist names a path, and a path
//! in the plist would grow forever, so the process owns its log instead.
//!
//! The log is `<name>` beside the service's input file, one previous file
//! `<name>.1` beside it. A file that has passed `CAP` is moved over the
//! previous one at start and every `CHECK` while running, so the two files
//! together hold at most about `2 * CAP` bytes, and nothing older than them is
//! kept. A start below the cap appends (after a marker line), so the error of
//! a crash loop is not rotated out by the empty runs after it.

use std::fs::{File, OpenOptions};
use std::io::Write as _;
use std::os::fd::AsRawFd as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Size at which the current file becomes the previous one.
pub(crate) const CAP: u64 = 4 * 1024 * 1024;
/// How often a running process looks at its log's size.
const CHECK: Duration = Duration::from_secs(10);

/// The two files of log `name` beside `input`.
fn paths(input: &Path, name: &str) -> Option<(PathBuf, PathBuf)> {
    let dir = input.parent()?;
    Some((dir.join(name), dir.join(format!("{name}.1"))))
}

/// Whether `path` is a regular file of more than `cap` bytes; it is then
/// moved over `previous`. A link or other kind of entry at `path` is moved
/// away as well, never followed.
fn rotate_if_over(path: &Path, previous: &Path, cap: u64) -> std::io::Result<bool> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    if meta.is_file() && meta.len() <= cap {
        return Ok(false);
    }
    std::fs::rename(path, previous)?;
    Ok(true)
}

/// The log opened for appending, private to the account, never through a link.
fn open_log(path: &Path) -> std::io::Result<File> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
}

/// A fresh log, when the current one passed `cap` and was moved over the
/// previous one.
fn rotated(path: &Path, previous: &Path, cap: u64) -> Option<File> {
    match rotate_if_over(path, previous, cap) {
        Ok(true) => open_log(path).ok(),
        _ => None,
    }
}

/// Point stderr at the log `name` beside `input`, keep it bounded, and write
/// the start marker. Best effort: when the log cannot be used, stderr stays as
/// it was.
pub(crate) fn capture(input: &Path, name: &str) {
    let Some((path, previous)) = paths(input, name) else {
        return;
    };
    let _ = rotate_if_over(&path, &previous, CAP);
    let Ok(mut file) = open_log(&path) else {
        return;
    };
    let _ = writeln!(file, "--- start pid {}", std::process::id());
    // SAFETY: both descriptors are open; dup2 replaces stderr atomically.
    if unsafe { libc::dup2(file.as_raw_fd(), libc::STDERR_FILENO) } < 0 {
        return;
    }
    drop(file);
    let _ = std::thread::Builder::new()
        .name("stderr-log".into())
        .spawn(move || loop {
            std::thread::sleep(CHECK);
            if let Some(file) = rotated(&path, &previous, CAP) {
                // SAFETY: as above.
                unsafe { libc::dup2(file.as_raw_fd(), libc::STDERR_FILENO) };
            }
        });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt as _;

    fn dir() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    #[test]
    fn the_files_sit_beside_the_input() {
        let (a, b) = paths(Path::new("/c/coordinator.json"), "resident.log").unwrap();
        assert_eq!(a, Path::new("/c/resident.log"));
        assert_eq!(b, Path::new("/c/resident.log.1"));
        assert!(paths(Path::new("/"), "x").is_none());
    }

    #[test]
    fn a_log_over_the_cap_replaces_the_previous_one_and_no_more() {
        let d = dir();
        let (log, prev) = (d.path().join("l"), d.path().join("l.1"));
        assert!(!rotate_if_over(&log, &prev, 10).unwrap(), "no file");
        std::fs::write(&log, [b'a'; 10]).unwrap();
        assert!(
            !rotate_if_over(&log, &prev, 10).unwrap(),
            "at the cap stays"
        );
        assert!(log.exists() && !prev.exists());
        std::fs::write(&log, [b'b'; 11]).unwrap();
        std::fs::write(&prev, "old").unwrap();
        assert!(rotate_if_over(&log, &prev, 10).unwrap());
        assert!(!log.exists());
        assert_eq!(std::fs::read(&prev).unwrap(), [b'b'; 11]);
    }

    #[test]
    fn a_link_in_the_log_place_is_moved_away_not_followed() {
        let d = dir();
        let (log, prev) = (d.path().join("l"), d.path().join("l.1"));
        let target = d.path().join("target");
        std::fs::write(&target, "t").unwrap();
        std::os::unix::fs::symlink(&target, &log).unwrap();
        assert!(rotate_if_over(&log, &prev, 10).unwrap());
        assert!(std::fs::symlink_metadata(&log).is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"t");
        assert!(open_log(&log).is_ok());
    }

    #[test]
    fn a_running_process_gets_a_fresh_file_only_after_a_rotation() {
        let d = dir();
        let (log, prev) = (d.path().join("l"), d.path().join("l.1"));
        std::fs::write(&log, "12345").unwrap();
        assert!(rotated(&log, &prev, 5).is_none());
        std::fs::write(&log, "123456").unwrap();
        let mut fresh = rotated(&log, &prev, 5).unwrap();
        fresh.write_all(b"new").unwrap();
        assert_eq!(std::fs::read(&log).unwrap(), b"new");
        assert_eq!(std::fs::read(&prev).unwrap(), b"123456");
    }

    #[test]
    fn the_log_is_private_appends_and_refuses_a_link() {
        let d = dir();
        let log = d.path().join("l");
        open_log(&log).unwrap().write_all(b"one").unwrap();
        open_log(&log).unwrap().write_all(b"two").unwrap();
        assert_eq!(std::fs::read(&log).unwrap(), b"onetwo");
        assert_eq!(std::fs::metadata(&log).unwrap().mode() & 0o777, 0o600);
        let link = d.path().join("k");
        std::os::unix::fs::symlink(&log, &link).unwrap();
        assert!(open_log(&link).is_err());
    }

    /// Runs in a child process: it redirects its own stderr.
    #[test]
    fn capture_points_stderr_at_the_log_and_marks_the_start() {
        if let Ok(input) = std::env::var("STDERR_LOG_CHILD") {
            capture(Path::new(&input), "svc.log");
            eprintln!("hello from the child");
            return;
        }
        let d = dir();
        let input = d.path().join("in.json");
        // A previous run's log below the cap is appended to, not rotated.
        std::fs::write(d.path().join("svc.log"), "earlier\n").unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "--nocapture",
                "service::stderr_log::tests::capture_points_stderr_at_the_log_and_marks_the_start",
            ])
            .env("STDERR_LOG_CHILD", &input)
            .status()
            .unwrap();
        assert!(status.success());
        let text = std::fs::read_to_string(d.path().join("svc.log")).unwrap();
        assert!(text.starts_with("earlier\n--- start pid "), "{text}");
        assert!(text.ends_with("hello from the child\n"), "{text}");
        assert!(!d.path().join("svc.log.1").exists());
    }

    #[test]
    fn an_unusable_place_creates_nothing_and_leaves_stderr_alone() {
        let d = dir();
        capture(&d.path().join("missing/dir/in.json"), "svc.log");
        assert!(!d.path().join("missing").exists());
    }
}
