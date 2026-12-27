//! Locks on the fixed host ports that `services:` publish.
//!
//! A service whose port the job's code finds by its number (nothing to
//! rewrite) is published as `127.0.0.1:<port>:<container port>`. Two jobs of
//! one machine that publish the same number would make the second
//! `docker run` fail at once, where GitHub Actions gives each job its own
//! machine. So such a job takes a lock per host port first and keeps it until
//! its service containers are gone; the second job waits.
//!
//! The lock is a file lock (the OS drops it with the process), one file per
//! port number under the locks directory, left in place: at most 65535.

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// How often a waiting job tries the lock again.
const POLL: Duration = Duration::from_millis(250);

/// Call `try_lock` until it succeeds, waiting as long as another holds the
/// lock. Only contention is waited out: any other failure (a file system
/// without locks, EIO...) would never pass, and is returned at once.
/// `Ok(false)` when `cancelled()` became true while waiting.
fn wait_for_lock(
    mut try_lock: impl FnMut() -> std::io::Result<()>,
    cancelled: &dyn Fn() -> bool,
    waiting: &mut dyn FnMut(),
) -> std::io::Result<bool> {
    let contended = fs2::lock_contended_error().kind();
    let mut told = false;
    loop {
        match try_lock() {
            Ok(()) => return Ok(true),
            Err(e) if e.kind() == contended => {}
            Err(e) => return Err(e),
        }
        if cancelled() {
            return Ok(false);
        }
        if !told {
            waiting();
            told = true;
        }
        std::thread::sleep(POLL);
    }
}

/// The lock file of a host port: one per number, on the loopback address the
/// service is published on.
pub(crate) fn lock_path(dir: &Path, port: u16) -> PathBuf {
    dir.join(format!("host-port-127.0.0.1-{port}.lock"))
}

/// The ports to lock, in the order to take them: ascending and without
/// repeats, so two jobs that want 3307 and 3308 in either order cannot each
/// hold one and wait for the other.
pub(crate) fn lock_order(ports: &[u16]) -> Vec<u16> {
    let mut v = ports.to_vec();
    v.sort_unstable();
    v.dedup();
    v
}

/// The host ports held while a job's services run. Dropping it releases them.
#[derive(Debug)]
pub(crate) struct HostPortLocks {
    _files: Vec<File>,
}

impl HostPortLocks {
    /// Take the locks for `ports`, waiting for each as long as another holds
    /// it. `waiting(port)` is called once for each port that has to be
    /// waited for. `Ok(None)` when `cancelled()` became true while waiting.
    pub(crate) fn acquire(
        dir: &Path,
        ports: &[u16],
        cancelled: &dyn Fn() -> bool,
        waiting: &mut dyn FnMut(u16),
    ) -> std::io::Result<Option<HostPortLocks>> {
        use fs2::FileExt;
        std::fs::create_dir_all(dir)?;
        let mut files = Vec::new();
        for port in lock_order(ports) {
            let f = OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(lock_path(dir, port))?;
            if !wait_for_lock(|| f.try_lock_exclusive(), cancelled, &mut || waiting(port))? {
                return Ok(None);
            }
            files.push(f);
        }
        Ok(Some(HostPortLocks { _files: files }))
    }
}

/// The lock files `concurrency:` groups are spread over. Groups whose hashes
/// meet share a file and so wait for each other too (never the other way):
/// the directory holds at most this many, whatever the groups are named.
pub(crate) const CONCURRENCY_BUCKETS: u64 = 1024;

/// The lock file of the `concurrency:` group `group`.
pub(crate) fn concurrency_path(dir: &Path, group: &str) -> PathBuf {
    use sha2::{Digest, Sha256};
    let d = Sha256::digest(group.as_bytes());
    let n = u64::from_be_bytes(d[..8].try_into().expect("8 bytes")) % CONCURRENCY_BUCKETS;
    dir.join(format!("concurrency-{n:04}.lock"))
}

/// A job's `concurrency:` group, held while the job runs. Dropping it
/// releases it.
#[derive(Debug)]
pub(crate) struct GroupLock {
    _file: File,
}

impl GroupLock {
    /// Take the lock of `group`, waiting as long as another job holds it.
    /// `waiting()` is called once if it has to wait. `Ok(None)` when
    /// `cancelled()` became true while waiting.
    pub(crate) fn acquire(
        dir: &Path,
        group: &str,
        cancelled: &dyn Fn() -> bool,
        waiting: &mut dyn FnMut(),
    ) -> std::io::Result<Option<GroupLock>> {
        use fs2::FileExt;
        std::fs::create_dir_all(dir)?;
        let f = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(concurrency_path(dir, group))?;
        if !wait_for_lock(|| f.try_lock_exclusive(), cancelled, waiting)? {
            return Ok(None);
        }
        Ok(Some(GroupLock { _file: f }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_group_waits_for_its_holder_and_names_stay_bounded() {
        let t = tempfile::tempdir().unwrap();
        let dir = t.path().join("locks");
        let a = concurrency_path(&dir, "deploy-main");
        assert_eq!(a, concurrency_path(&dir, "deploy-main"));
        let name = a.file_name().unwrap().to_string_lossy().into_owned();
        let n: u64 = name["concurrency-".len()..name.len() - ".lock".len()]
            .parse()
            .unwrap();
        assert!(n < CONCURRENCY_BUCKETS);
        let held = GroupLock::acquire(&dir, "deploy-main", &never, &mut || panic!("free"))
            .unwrap()
            .unwrap();
        let mut told = 0;
        let stop = AtomicBool::new(false);
        let cancelled = || {
            // give up on the second look
            stop.swap(true, Ordering::SeqCst)
        };
        let got = GroupLock::acquire(&dir, "deploy-main", &cancelled, &mut || told += 1).unwrap();
        assert!(got.is_none());
        assert_eq!(told, 1);
        drop(held);
        // Released with its holder. A child another test thread forks
        // keeps a copy of the descriptor until it execs, so the lock may
        // take a moment to come free: wait for it, within a bound.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let late = || std::time::Instant::now() > deadline;
        assert!(GroupLock::acquire(&dir, "deploy-main", &late, &mut || {})
            .unwrap()
            .is_some());
        // a file where the directory would be
        let file = t.path().join("file");
        std::fs::write(&file, "").unwrap();
        assert!(GroupLock::acquire(&file, "g", &never, &mut || {}).is_err());
    }
    use std::sync::atomic::{AtomicBool, Ordering};

    fn never() -> bool {
        false
    }

    #[test]
    fn a_failure_that_is_not_contention_is_returned_at_once() {
        let mut tries = 0;
        let got = wait_for_lock(
            || {
                tries += 1;
                Err(std::io::ErrorKind::Unsupported.into())
            },
            // bounded, should it be retried
            &|| true,
            &mut || panic!("waited"),
        );
        assert_eq!(got.unwrap_err().kind(), std::io::ErrorKind::Unsupported);
        assert_eq!(tries, 1);
    }

    #[test]
    fn the_lock_file_is_named_by_the_port() {
        let p = lock_path(Path::new("/d"), 3307);
        assert_eq!(p, Path::new("/d/host-port-127.0.0.1-3307.lock"));
        assert_ne!(p, lock_path(Path::new("/d"), 3308));
    }

    #[test]
    fn ports_are_taken_in_ascending_order_once() {
        assert_eq!(lock_order(&[3308, 3307, 3308, 80]), vec![80, 3307, 3308]);
        assert!(lock_order(&[]).is_empty());
    }

    #[test]
    fn free_ports_are_taken_without_waiting() {
        let d = tempfile::tempdir().unwrap();
        let mut told = Vec::new();
        let l =
            HostPortLocks::acquire(d.path(), &[3307, 3306], &never, &mut |p| told.push(p)).unwrap();
        assert!(l.is_some());
        assert!(told.is_empty());
        assert!(lock_path(d.path(), 3306).is_file());
        assert!(lock_path(d.path(), 3307).is_file());
    }

    #[test]
    fn a_second_holder_waits_until_the_first_drops() {
        let d = tempfile::tempdir().unwrap();
        let first = HostPortLocks::acquire(d.path(), &[3307], &never, &mut |_| {})
            .unwrap()
            .unwrap();
        let waiting = AtomicBool::new(false);
        let got = AtomicBool::new(false);
        std::thread::scope(|s| {
            let h = s.spawn(|| {
                let l = HostPortLocks::acquire(d.path(), &[3307, 3308], &never, &mut |p| {
                    assert_eq!(p, 3307);
                    waiting.store(true, Ordering::SeqCst);
                })
                .unwrap();
                got.store(true, Ordering::SeqCst);
                l.is_some()
            });
            // the second holder has said it waits, and does not have the lock
            while !waiting.load(Ordering::SeqCst) {
                std::thread::yield_now();
            }
            assert!(!got.load(Ordering::SeqCst));
            drop(first);
            assert!(h.join().unwrap());
        });
        assert!(got.load(Ordering::SeqCst));
    }

    #[test]
    fn a_waiter_gives_up_when_cancelled() {
        let d = tempfile::tempdir().unwrap();
        let _held = HostPortLocks::acquire(d.path(), &[3307], &never, &mut |_| {})
            .unwrap()
            .unwrap();
        let told = std::cell::Cell::new(0);
        let polls = std::cell::Cell::new(0);
        let cancelled = || {
            polls.set(polls.get() + 1);
            polls.get() > 2
        };
        let got = HostPortLocks::acquire(d.path(), &[3307], &cancelled, &mut |_| {
            told.set(told.get() + 1)
        })
        .unwrap();
        assert!(got.is_none());
        // told once however long it waited
        assert_eq!(told.get(), 1);
    }

    #[test]
    fn a_directory_that_cannot_be_made_is_an_error() {
        let d = tempfile::tempdir().unwrap();
        let file = d.path().join("f");
        std::fs::write(&file, "").unwrap();
        assert!(HostPortLocks::acquire(&file.join("x"), &[1], &never, &mut |_| {}).is_err());
    }
}
