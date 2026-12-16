//! The files of workflow artifacts this worker downloaded or uploaded (and
//! the parent accepted), kept by their
//! SHA-256 for the next step on the worker that downloads the same bytes
//! (the second shard of a job, the next job of the run). Nothing here is
//! trusted: whoever takes a file from the cache hashes what it placed, and a
//! file that does not hash to its name is removed and fetched again.
//!
//! What it keeps is bounded (spec 25.10): a file not used for [`KEEP`] goes,
//! and past [`CAP_BYTES`] or [`CAP_FILES`] the least recently used go first.
//! The bounds are applied at the end of every download or upload step that
//! kept a file, and when the worker starts.
use crate::platform::flock::HeldLock;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// The cache's directory in the worker's state directory.
pub(crate) const DIR: &str = "artifact-cache";
/// The files, each named by the hex SHA-256 of its bytes.
const OBJECTS: &str = "objects";
/// The fixed lock files ([`STRIPES`] of them), never removed: the one of a
/// digest is held while that digest is taken or fetched, so a step that
/// downloads what another step on this worker is fetching waits for it and
/// takes it from the cache.
const LOCKS: &str = "locks";
const STRIPES: u8 = 16;
/// How long a file is kept after it was last placed.
pub(crate) const KEEP: Duration = Duration::from_secs(24 * 60 * 60);
/// The most bytes the cache holds: four of the largest artifact bundle.
pub(crate) const CAP_BYTES: u64 = 4 * crate::outputs::MAX_BUNDLE_BYTES;
/// The most files the cache holds.
pub(crate) const CAP_FILES: usize = 4096;
/// How long a step waits for another step's fetch of the same digest before
/// it fetches the bytes itself: longer than a fetch of the largest file.
pub(crate) const LOCK_WAIT: Duration = Duration::from_secs(10 * 60);
/// How often a step looks again at a lock another step holds.
const LOCK_RETRY: Duration = Duration::from_millis(20);

pub(crate) struct Cache {
    dir: PathBuf,
}

/// A hex SHA-256: the only names the cache makes or reads.
fn valid(sha256: &str) -> bool {
    sha256.len() == 64
        && sha256
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn private_dir(path: &Path) -> io::Result<()> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
}

impl Cache {
    /// The cache of the worker whose state directory is `state_dir`.
    pub(crate) fn of_worker(state_dir: &Path) -> Cache {
        Cache {
            dir: state_dir.join(DIR),
        }
    }

    fn object(&self, sha256: &str) -> PathBuf {
        self.dir.join(OBJECTS).join(sha256)
    }

    /// Hold the lock of `sha256`'s stripe, waiting while another step holds
    /// it, for at most `wait`. `None` when `cancelled` says so first or the
    /// wait is over: the caller goes on without the lock (taking and keeping
    /// are safe without it; it only saves a second fetch). A holder that
    /// stops lets the lock go with its process.
    pub(crate) fn lock(
        &self,
        sha256: &str,
        wait: Duration,
        cancelled: impl Fn() -> bool,
    ) -> io::Result<Option<HeldLock>> {
        let deadline = std::time::Instant::now() + wait;
        if !valid(sha256) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "not a sha256"));
        }
        let locks = self.dir.join(LOCKS);
        private_dir(&locks)?;
        let stripe = u8::from_str_radix(&sha256[..1], 16).expect("hex") % STRIPES;
        let path = locks.join(format!("{stripe:x}"));
        loop {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&path)?;
            match HeldLock::try_lock(file) {
                Ok(held) => return Ok(Some(held)),
                Err(fs::TryLockError::WouldBlock) => {}
                Err(fs::TryLockError::Error(e)) => return Err(e),
            }
            if cancelled() || std::time::Instant::now() >= deadline {
                return Ok(None);
            }
            std::thread::sleep(LOCK_RETRY);
        }
    }

    /// Put the kept bytes of `sha256` at `dest`, a name that does not exist
    /// yet, when the cache holds a file of `size` bytes for it: `false` when
    /// it does not. The caller hashes what is at `dest` before it uses it.
    pub(crate) fn place(&self, sha256: &str, size: u64, dest: &Path) -> io::Result<bool> {
        if !valid(sha256) {
            return Ok(false);
        }
        let src = self.object(sha256);
        match fs::symlink_metadata(&src) {
            Ok(meta) if meta.is_file() && meta.len() == size => {}
            // Not what was kept under that name: it goes.
            Ok(_) => {
                self.evict(sha256);
                return Ok(false);
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e),
        }
        // A link: nothing writes either name after it is made (the step only
        // reads the files it places from), and it costs no copy. Another
        // file system, a copy (a clone where the file system can).
        match fs::hard_link(&src, dest) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(_) => match fs::copy(&src, dest) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
                Err(e) => return Err(e),
            },
        }
        // Last used now: the bounds remove the least recently used first.
        let _ = File::open(&src).and_then(|f| f.set_modified(SystemTime::now()));
        Ok(true)
    }

    /// Whether the cache holds a file of `size` bytes named `sha256` (which
    /// a step hashes before it uses it, like any other).
    pub(crate) fn holds(&self, sha256: &str, size: u64) -> bool {
        valid(sha256)
            && fs::symlink_metadata(self.object(sha256))
                .is_ok_and(|meta| meta.is_file() && meta.len() == size)
    }

    /// Forget the kept bytes of `sha256` (they did not hash to their name).
    pub(crate) fn evict(&self, sha256: &str) {
        if valid(sha256) {
            let _ = fs::remove_file(self.object(sha256));
        }
    }

    /// Keep the file at `path`, whose bytes the caller hashed to `sha256`,
    /// for the next step. The caller applies the bounds ([`Self::sweep`])
    /// once it has kept what it fetched.
    pub(crate) fn keep(&self, sha256: &str, path: &Path) -> io::Result<()> {
        if !valid(sha256) {
            return Ok(());
        }
        let objects = self.dir.join(OBJECTS);
        private_dir(&objects)?;
        let dest = self.object(sha256);
        match fs::hard_link(path, &dest) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
        let _ = File::open(&dest).and_then(|f| f.set_modified(SystemTime::now()));
        Ok(())
    }

    /// Apply the bounds at `now`: remove the files not used for [`KEEP`],
    /// then the least recently used while there are more than [`CAP_BYTES`]
    /// or [`CAP_FILES`]. Names the cache does not make are removed too.
    pub(crate) fn sweep(&self, now: SystemTime) -> io::Result<()> {
        let objects = self.dir.join(OBJECTS);
        let entries = match fs::read_dir(&objects) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        let mut kept = Vec::new();
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            let named = entry.file_name().to_str().is_some_and(valid);
            if !named || !meta.is_file() {
                let _ = if meta.is_dir() {
                    fs::remove_dir_all(&path)
                } else {
                    fs::remove_file(&path)
                };
                continue;
            }
            let used = meta.modified().unwrap_or(now);
            // A use in the future (the clock went back) counts as now.
            let idle = now.duration_since(used).unwrap_or_default();
            if idle > KEEP {
                let _ = fs::remove_file(&path);
                continue;
            }
            kept.push((used.min(now), meta.len(), path));
        }
        kept.sort();
        let mut bytes: u64 = kept.iter().map(|(_, len, _)| len).sum();
        let mut files = kept.len();
        for (_, len, path) in kept {
            if bytes <= CAP_BYTES && files <= CAP_FILES {
                break;
            }
            let _ = fs::remove_file(&path);
            bytes -= len;
            files -= 1;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest as _, Sha256};

    fn sha(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    #[test]
    fn a_kept_file_is_placed_again_and_a_missing_or_resized_one_is_not() {
        let tmp = crate::test_tmp::tempdir().unwrap();
        let cache = Cache::of_worker(tmp.path());
        let body = b"artifact bytes".to_vec();
        let id = sha(&body);
        let fetched = tmp.path().join("fetched");
        fs::write(&fetched, &body).unwrap();
        assert!(!cache
            .place(&id, body.len() as u64, &tmp.path().join("a"))
            .unwrap());
        cache.keep(&id, &fetched).unwrap();
        let again = tmp.path().join("again");
        assert!(cache.place(&id, body.len() as u64, &again).unwrap());
        assert_eq!(fs::read(&again).unwrap(), body);
        // Another size under the name: not what was kept, and it goes.
        assert!(!cache.place(&id, 1, &tmp.path().join("b")).unwrap());
        assert!(!cache.object(&id).exists());
        // A name that is not a digest is never looked up.
        assert!(!cache.place("../x", 1, &tmp.path().join("c")).unwrap());
    }

    #[test]
    fn the_sweep_removes_idle_files_then_the_least_recently_used_over_the_caps() {
        let tmp = crate::test_tmp::tempdir().unwrap();
        let cache = Cache::of_worker(tmp.path());
        let objects = tmp.path().join(DIR).join(OBJECTS);
        fs::create_dir_all(&objects).unwrap();
        let now = SystemTime::now();
        let put = |i: u8, age: Duration| {
            let id = sha(&[i]);
            let path = objects.join(&id);
            fs::write(&path, [i]).unwrap();
            File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(now - age)
                .unwrap();
            id
        };
        let idle = put(0, KEEP + Duration::from_secs(1));
        let fresh = put(1, Duration::from_secs(1));
        fs::write(objects.join("stray"), b"x").unwrap();
        cache.sweep(now).unwrap();
        assert!(!cache.object(&idle).exists());
        assert!(cache.object(&fresh).exists());
        assert!(!objects.join("stray").exists());

        // Over the file cap, the least recently used go first.
        fs::remove_file(cache.object(&fresh)).unwrap();
        for i in 0..CAP_FILES + 2 {
            let id = format!("{:064x}", i);
            let path = objects.join(&id);
            fs::write(&path, b"").unwrap();
            File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(now - Duration::from_secs(10 + i as u64))
                .unwrap();
        }
        cache.sweep(now).unwrap();
        let left = fs::read_dir(&objects).unwrap().count();
        assert_eq!(left, CAP_FILES);
        // The two oldest (the largest ages) are the ones gone.
        assert!(!objects.join(format!("{:064x}", CAP_FILES + 1)).exists());
        assert!(!objects.join(format!("{:064x}", CAP_FILES)).exists());
        assert!(objects.join(format!("{:064x}", 0)).exists());

        // Over the byte cap (sparse files: only their length counts), too.
        for entry in fs::read_dir(&objects).unwrap() {
            fs::remove_file(entry.unwrap().path()).unwrap();
        }
        for i in 0..3u64 {
            let path = objects.join(format!("{:064x}", i));
            let file = File::create(&path).unwrap();
            file.set_len(CAP_BYTES / 2).unwrap();
            file.set_modified(now - Duration::from_secs(10 + i))
                .unwrap();
        }
        cache.sweep(now).unwrap();
        assert!(!objects.join(format!("{:064x}", 2)).exists());
        assert!(objects.join(format!("{:064x}", 1)).exists());
        assert!(objects.join(format!("{:064x}", 0)).exists());
    }

    #[test]
    fn a_held_lock_makes_another_taker_wait_until_cancelled() {
        let tmp = crate::test_tmp::tempdir().unwrap();
        let cache = Cache::of_worker(tmp.path());
        let id = sha(b"x");
        let long = Duration::from_secs(60);
        let held = cache.lock(&id, long, || false).unwrap().unwrap();
        assert!(cache.lock(&id, long, || true).unwrap().is_none());
        // A holder that keeps it past the wait: the taker goes on without.
        let start = std::time::Instant::now();
        let short = Duration::from_millis(50);
        assert!(cache.lock(&id, short, || false).unwrap().is_none());
        assert!(start.elapsed() >= short);
        drop(held);
        assert!(cache.lock(&id, long, || true).unwrap().is_some());
    }
}
