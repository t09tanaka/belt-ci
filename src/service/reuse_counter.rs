//! How many times `belt ci` reported an earlier run instead of running
//! (spec 第8章「計算結果のreuse」): a whole run, or a unit of the plan. The
//! coordinator database never sees a reuse (nothing is submitted for it), so
//! the count is kept in one small file of the state directory,
//! `reuse-hits` (mode 0600, one decimal number, replaced by rename), that `belt metrics` reads
//! as `belt_runs_reused_total`. It only grows; it is never rotated.

use std::fs::OpenOptions;
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

pub const FILE: &str = "reuse-hits";

fn path(state_dir: &Path) -> PathBuf {
    state_dir.join(FILE)
}

/// The number in `text`; a file that is empty, torn or not a number counts
/// as zero, so that a broken counter never stops `belt ci`.
fn parse(text: &str) -> u64 {
    text.trim().parse().unwrap_or(0)
}

/// Add `n` to the count. Several `belt ci` may report a reuse at once, so
/// the read-modify-write holds an exclusive lock of a separate file
/// (`reuse-hits.lock`); the new value goes to a temporary file that is
/// renamed over `reuse-hits`, so a reader without the lock (`belt metrics`)
/// sees the old or the new number, never an empty file, and a crash loses
/// nothing.
pub fn record(state_dir: &Path, n: u64) -> io::Result<()> {
    if n == 0 {
        return Ok(());
    }
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(state_dir.join(format!("{FILE}.lock")))?;
    let _held = crate::platform::flock::HeldLock::lock(lock)?;
    let current = match std::fs::read_to_string(path(state_dir)) {
        Ok(text) => parse(&text),
        Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
        Err(e) => return Err(e),
    };
    let temporary = state_dir.join(format!("{FILE}.tmp"));
    let _ = std::fs::remove_file(&temporary);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)?;
    file.write_all(format!("{}\n", current.saturating_add(n)).as_bytes())?;
    file.sync_all()?;
    std::fs::rename(&temporary, path(state_dir))
}

/// The count so far: zero when no reuse was ever recorded.
pub fn read(state_dir: &Path) -> io::Result<u64> {
    match std::fs::read_to_string(path(state_dir)) {
        Ok(text) => Ok(parse(&text)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn counts_up_from_nothing_in_a_private_file() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read(dir.path()).unwrap(), 0);
        record(dir.path(), 0).unwrap();
        assert!(!dir.path().join(FILE).exists());
        record(dir.path(), 2).unwrap();
        record(dir.path(), 3).unwrap();
        assert_eq!(read(dir.path()).unwrap(), 5);
        let mode = std::fs::metadata(dir.path().join(FILE))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn a_broken_file_counts_as_zero_and_is_repaired() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(FILE), "not a number").unwrap();
        assert_eq!(read(dir.path()).unwrap(), 0);
        record(dir.path(), 1).unwrap();
        assert_eq!(read(dir.path()).unwrap(), 1);
    }

    #[test]
    fn an_unreadable_counter_is_an_error_to_read() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join(FILE)).unwrap();
        assert!(read(dir.path()).is_err());
        assert!(record(dir.path(), 1).is_err());
    }

    #[test]
    fn the_file_is_replaced_whole_and_a_reader_never_sees_it_empty() {
        let dir = tempfile::tempdir().unwrap();
        record(dir.path(), 1).unwrap();
        let file = dir.path().join(FILE);
        let inode = |p: &Path| std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(p).unwrap());
        let before = inode(&file);
        // Keep the original file open so the filesystem cannot recycle its
        // inode across the 200 atomic renames below.
        let _held = std::fs::File::open(&file).unwrap();
        let reader = {
            let dir = dir.path().to_path_buf();
            std::thread::spawn(move || {
                let mut last = 0;
                for _ in 0..2000 {
                    let now = read(&dir).unwrap();
                    assert!(now >= last, "the count went back: {now} < {last}");
                    last = now;
                }
            })
        };
        for _ in 0..200 {
            record(dir.path(), 1).unwrap();
        }
        reader.join().unwrap();
        assert_eq!(read(dir.path()).unwrap(), 201);
        assert_ne!(inode(&file), before);
        assert!(!dir.path().join("reuse-hits.tmp").exists());
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir.path().join("reuse-hits.lock")), 0o600);
        assert_eq!(mode(&file), 0o600);
    }
}
