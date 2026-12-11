//! A held `flock` that is released when it is dropped, not when the last
//! copy of its open file description closes.
//!
//! `flock` belongs to the open file description. Every `fork` copies the
//! descriptor table, so a child that a thread of this process forks while the
//! lock is held keeps the description open until its `exec` closes the
//! close-on-exec descriptor. `std::process::Command` forks (instead of
//! `posix_spawn`) whenever it has a `pre_exec` closure or sets `PATH` for a
//! bare program name, and even `posix_spawn` on Linux copies the table for a
//! moment. Closing our descriptor alone then leaves the lock held for that
//! window: on a loaded machine long enough that the next owner sees "busy".
//! An explicit `LOCK_UN` releases the lock on the shared description at once.

use std::fs::File;

/// A file whose (shared or exclusive) `flock` the caller has taken.
#[derive(Debug)]
pub struct HeldLock(File);

impl HeldLock {
    /// Wrap a file whose lock is already held.
    pub fn new(locked: File) -> Self {
        HeldLock(locked)
    }

    /// Hand the still-locked file to an owner that releases it itself (for
    /// example a [`crate::storage::lock::ProcessLock`]).
    pub fn into_file(self) -> File {
        let this = std::mem::ManuallyDrop::new(self);
        // SAFETY: `this` is never dropped, so the file is moved out once.
        unsafe { std::ptr::read(&this.0) }
    }

    /// The locked file, to read and write while the lock is held.
    pub fn file(&self) -> &File {
        &self.0
    }

    /// Take `file` exclusively, waiting.
    pub fn lock(file: File) -> std::io::Result<Self> {
        file.lock()?;
        Ok(HeldLock(file))
    }

    /// Take `file` exclusively without waiting.
    pub fn try_lock(file: File) -> Result<Self, std::fs::TryLockError> {
        file.try_lock()?;
        Ok(HeldLock(file))
    }

    /// Take `file` exclusively, retrying for at most `wait`; a lock still
    /// held by then is an [`std::io::ErrorKind::TimedOut`] error (a holder
    /// that was stopped must not block the caller for good).
    pub fn lock_within(file: File, wait: std::time::Duration) -> std::io::Result<Self> {
        let deadline = std::time::Instant::now() + wait;
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(HeldLock(file)),
                Err(std::fs::TryLockError::Error(e)) => return Err(e),
                Err(std::fs::TryLockError::WouldBlock) => {
                    if std::time::Instant::now() >= deadline {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            format!("the lock is still held after {}s", wait.as_secs_f32()),
                        ));
                    }
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
            }
        }
    }
}

/// The lock of a borrowed file, released explicitly when this is dropped,
/// for a caller that keeps using the file (for example as a directory
/// descriptor) while it holds the lock.
#[derive(Debug)]
pub struct HeldBorrow<'a>(&'a File);

impl<'a> HeldBorrow<'a> {
    /// Take `file` exclusively without waiting.
    pub fn try_lock(file: &'a File) -> Result<Self, std::fs::TryLockError> {
        file.try_lock()?;
        Ok(HeldBorrow(file))
    }
}

impl Drop for HeldBorrow<'_> {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

impl std::ops::Deref for HeldLock {
    type Target = File;
    fn deref(&self) -> &File {
        &self.0
    }
}

impl Drop for HeldLock {
    fn drop(&mut self) {
        // Drop cannot report an unlock failure; closing stays the fallback.
        let _ = self.0.unlock();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dropping_releases_the_lock_while_a_copy_of_the_description_lives() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let path = dir.path().join("x.lock");
        let open = || {
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(&path)
                .unwrap()
        };
        let file = open();
        file.try_lock().unwrap();
        // dup shares the open file description, as a forked child does
        let inherited = file.try_clone().unwrap();
        let held = HeldLock::new(file);
        assert!(open().try_lock().is_err());
        drop(held);
        open().try_lock().unwrap();
        drop(inherited);
    }

    #[test]
    fn lock_within_waits_for_a_release_and_times_out_on_a_stuck_holder() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let path = dir.path().join("x.lock");
        let open = || {
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(&path)
                .unwrap()
        };
        let holder = HeldLock::try_lock(open()).unwrap();
        let started = std::time::Instant::now();
        let err = HeldLock::lock_within(open(), std::time::Duration::from_millis(100)).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        assert!(started.elapsed() >= std::time::Duration::from_millis(100));
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(60));
            drop(holder);
        });
        HeldLock::lock_within(open(), std::time::Duration::from_secs(10)).unwrap();
        releaser.join().unwrap();
    }

    #[test]
    fn a_borrowed_hold_releases_on_drop_while_the_file_and_a_copy_live() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let path = dir.path().join("x.lock");
        let open = || {
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(&path)
                .unwrap()
        };
        let file = open();
        let inherited = file.try_clone().unwrap();
        let held = HeldBorrow::try_lock(&file).unwrap();
        assert!(open().try_lock().is_err());
        drop(held);
        open().try_lock().unwrap();
        drop((file, inherited));
    }

    #[test]
    fn into_file_keeps_the_lock_for_the_next_owner() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let path = dir.path().join("x.lock");
        let open = || {
            std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(&path)
                .unwrap()
        };
        let file = HeldLock::try_lock(open()).unwrap().into_file();
        assert!(open().try_lock().is_err());
        // The next owner releases it explicitly, as `ProcessLock` does: a
        // plain close would leave it held while a child that another test
        // thread forks meanwhile still has the description, until its exec.
        file.unlock().unwrap();
        open().try_lock().unwrap();
    }
}
