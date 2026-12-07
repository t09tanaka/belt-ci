//! Bounded foreground Source SH acquisition, only outside actor/admission IO.
use super::{open_permanent_file, Guard, Index, LockedFile, SourceStore};
use anyhow::{ensure, Context, Result};
use std::fs::{File, TryLockError};
use std::os::unix::fs::MetadataExt;
use std::sync::Arc;
use std::time::{Duration, Instant};

// Ordinary control replies have a 5s deadline. Leave time to report busy,
// rather than waiting until the client itself loses the response.
pub(super) const WAIT: Duration = Duration::from_secs(2);
/// A capture for `belt ci` and `belt submit` (the command itself, and the
/// resident's enqueue of it, whose answer the command awaits for 300 s) waits
/// longer: a collection pass may hold the lock exclusively for seconds, and
/// giving up then throws a finished capture away.
pub(super) const CAPTURE_WAIT: Duration = Duration::from_secs(30);
#[derive(Debug, thiserror::Error)]
#[error("captured inputs are temporarily busy; retry the request")]
pub(crate) struct ForegroundBusy;

impl Index {
    pub(super) fn foreground_guard(&self) -> Result<Guard> {
        self.foreground_guard_for(WAIT, || false)
    }
    /// The shared lock for a capture, waiting up to [`CAPTURE_WAIT`], or
    /// [`ForegroundBusy`] as soon as `stop` says nobody waits any more.
    pub(super) fn capture_guard(&self, stop: impl Fn() -> bool) -> Result<Guard> {
        #[cfg(test)]
        if let Some(wait) = *self.capture_wait.lock().unwrap() {
            return self.foreground_guard_for(wait, stop);
        }
        self.foreground_guard_for(CAPTURE_WAIT, stop)
    }
    pub(super) fn foreground_guard_for(
        &self,
        timeout: Duration,
        stop: impl Fn() -> bool,
    ) -> Result<Guard> {
        self.current()
            .context("check source root for foreground lock")?;
        // Retain this exact candidate inode throughout the wait. Reopening a
        // name after WouldBlock would accept a replaced permanent lock.
        let (file, created) = open_permanent_file(&self.root, "mutation.lock")
            .context("open foreground source mutation lock")?;
        let deadline = Instant::now() + timeout;
        #[cfg(test)]
        let mut observed_busy = false;
        loop {
            self.check_foreground_lock(&file)?;
            if Instant::now() >= deadline || stop() {
                return Err(ForegroundBusy.into());
            }
            match file.try_lock_shared() {
                Ok(()) => {
                    // Explicit unlock on every error too: a concurrent fork
                    // may retain the open description until its exec completes.
                    // A shared hold is not timed (see `Held`).
                    let locked = LockedFile(file, None);
                    self.check_foreground_lock(&locked.0)?;
                    // Synced once, by the take that created the file (see `guard`).
                    if created {
                        self.sync_lock_created(&locked.0)?;
                    }
                    return Ok(Guard {
                        _file: Arc::new(locked),
                        root: self.path.clone(),
                        index: self.clone(),
                    });
                }
                Err(TryLockError::WouldBlock) => {
                    #[cfg(test)]
                    if !observed_busy {
                        self.foreground_waits
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        observed_busy = true;
                    }
                    std::thread::sleep(
                        deadline
                            .saturating_duration_since(Instant::now())
                            .min(Duration::from_millis(10)),
                    );
                }
                Err(TryLockError::Error(error)) => return Err(error.into()),
            }
        }
    }
    fn check_foreground_lock(&self, file: &File) -> Result<()> {
        self.current().context("check foreground source root")?;
        let root = self.root.metadata()?;
        let named_root = std::fs::symlink_metadata(&self.path)?;
        ensure!(
            named_root.is_dir()
                && (root.dev(), root.ino()) == (named_root.dev(), named_root.ino())
                && root.uid() == rustix::process::geteuid().as_raw()
                && named_root.uid() == rustix::process::geteuid().as_raw()
                && root.mode() & 0o077 == 0
                && named_root.mode() & 0o077 == 0,
            "unsafe foreground source root"
        );
        let opened = file.metadata()?;
        ensure!(
            opened.is_file()
                && opened.nlink() == 1
                && opened.uid() == rustix::process::geteuid().as_raw()
                && opened.mode() & 0o077 == 0,
            "unsafe foreground source lock"
        );
        let named = rustix::fs::statat(
            &*self.root,
            "mutation.lock",
            rustix::fs::AtFlags::SYMLINK_NOFOLLOW,
        )
        .context("stat foreground source mutation lock")?;
        // st_dev differs between macOS and Linux.
        #[allow(clippy::unnecessary_cast)]
        let named_device = named.st_dev as u64;
        ensure!(
            (opened.dev(), opened.ino()) == (named_device, named.st_ino),
            "foreground source lock changed"
        );
        Ok(())
    }
}
impl SourceStore {
    /// Caller must be in blocking input/preflight work without an actor or
    /// admission lock. Best-effort/actor-sensitive callers keep mutation_guard.
    pub(crate) fn foreground_guard(&self) -> Result<Guard> {
        self.retention.foreground_guard()
    }
    /// [`Self::foreground_guard`] for a capture of `belt ci` or `belt submit`:
    /// waits up to [`CAPTURE_WAIT`] (30 s), unless `stop` says nobody waits
    /// any more. Not for a control request, which is answered within 5 s.
    pub(crate) fn capture_guard(&self, stop: impl Fn() -> bool) -> Result<Guard> {
        self.retention.capture_guard(stop)
    }
    /// Make [`Self::capture_guard`] wait `wait` instead (tests only).
    #[cfg(test)]
    pub(crate) fn set_capture_wait_for_test(&self, wait: Duration) {
        *self.retention.capture_wait.lock().unwrap() = Some(wait);
    }
    #[cfg(test)]
    pub(crate) fn foreground_wait_count(&self) -> usize {
        self.retention
            .foreground_waits
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    fn store() -> (tempfile::TempDir, SourceStore) {
        let root = crate::test_tmp::tempdir().unwrap();
        let store = SourceStore::open(root.path()).unwrap();
        (root, store)
    }
    fn entered(store: &SourceStore) {
        // Only a bound for a broken test: the waiter thread may need a long
        // time to be scheduled under load, and a pass returns at once.
        let until = Instant::now() + Duration::from_secs(30);
        while store.foreground_wait_count() == 0 {
            assert!(
                Instant::now() < until,
                "foreground did not reach real lock contention"
            );
            std::thread::yield_now();
        }
    }
    #[test]
    fn foreground_wait_retains_shared_guard_after_actual_exclusive_drain() {
        let (_root, store) = store();
        let exclusive = store.retention.guard(true).unwrap();
        assert!(store.mutation_guard().is_err()); // Existing try API is unchanged.
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| store.foreground_guard());
            entered(&store);
            drop(exclusive);
            let shared = waiting.join().unwrap().unwrap();
            assert!(store.retention.guard(true).is_err());
            let clone = shared.clone();
            drop(shared);
            assert!(store.retention.guard(true).is_err());
            drop(clone);
            assert!(store.retention.guard(true).is_ok());
        });
        let (_opened, shared) =
            SourceStore::open_foreground(store.root().parent().unwrap()).unwrap();
        assert!(store.retention.guard(true).is_err());
        drop(shared);
        assert!(store.retention.guard(true).is_ok());
    }
    #[test]
    fn a_control_request_waits_2s_and_a_capture_30s() {
        assert_eq!(WAIT, Duration::from_secs(2));
        assert_eq!(CAPTURE_WAIT, Duration::from_secs(30));
    }
    /// A capture waits out an exclusive hold that a control request gives up
    /// on after its 2 s: the 2 s wait, run out while the capture waits, is the
    /// clock (no sleep).
    #[test]
    fn a_capture_outwaits_an_exclusive_hold_that_a_control_request_gives_up_on() {
        let (_root, store) = store();
        let exclusive = store.retention.exclusive_guard("a test pass").unwrap();
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| store.capture_guard(|| false));
            entered(&store);
            let started = Instant::now();
            let error = store.foreground_guard().unwrap_err();
            assert!(error.is::<ForegroundBusy>());
            assert!(started.elapsed() >= WAIT);
            assert!(
                !waiting.is_finished(),
                "the capture gave up with the request"
            );
            drop(exclusive);
            let shared = waiting.join().unwrap().unwrap();
            assert!(store.retention.guard(true).is_err());
            drop(shared);
        });
        assert!(store.retention.guard(true).is_ok());
    }
    /// The command's own capture (`open_capture`) waits past a control
    /// request's 2 s too, and holds the shared guard it opened with.
    #[test]
    fn a_capture_opened_by_the_command_outwaits_a_control_request() {
        let (_root, store) = store();
        let state = store.root().parent().unwrap().to_owned();
        let exclusive = store.retention.exclusive_guard("a test pass").unwrap();
        let (started, ready) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| {
                let start = Instant::now();
                started.send(()).unwrap();
                (SourceStore::open_capture(&state), start.elapsed())
            });
            ready.recv().unwrap();
            // Two control waits run out after the capture began: it has
            // waited more than twice what a control request waits.
            for _ in 0..2 {
                assert!(store.foreground_guard().unwrap_err().is::<ForegroundBusy>());
            }
            drop(exclusive);
            let (opened, waited) = waiting.join().unwrap();
            let (_opened, shared) = opened.unwrap();
            assert!(waited >= 2 * WAIT, "{waited:?}");
            assert!(store.retention.guard(true).is_err());
            drop(shared);
        });
        assert!(store.retention.guard(true).is_ok());
    }
    /// A stop ends a capture's wait at once, as busy.
    #[test]
    fn a_stop_ends_the_wait_of_a_capture_as_busy() {
        let (_root, store) = store();
        let _exclusive = store.retention.exclusive_guard("a test pass").unwrap();
        let stopped = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| {
                store.capture_guard(|| stopped.load(std::sync::atomic::Ordering::SeqCst))
            });
            entered(&store);
            stopped.store(true, std::sync::atomic::Ordering::SeqCst);
            let error = waiting.join().unwrap().unwrap_err();
            assert!(error.is::<ForegroundBusy>());
        });
    }
    fn long_holds() -> Vec<String> {
        super::super::LONG_HOLDS.with(|lines| std::mem::take(&mut *lines.borrow_mut()))
    }
    /// `guard` taken by `by`, as if it had been held for `held`.
    fn backdated(mut guard: Guard, held: Duration) -> Guard {
        let locked = Arc::get_mut(&mut guard._file).expect("one guard");
        let since = &mut locked.1.as_mut().expect("an exclusive hold").since;
        *since = since.checked_sub(held).unwrap();
        guard
    }
    #[test]
    fn a_long_hold_line_names_the_holder_and_the_time_from_one_second() {
        use super::super::long_hold_line;
        assert_eq!(long_hold_line("a pass", Duration::from_millis(999)), None);
        let line = long_hold_line("a source retention page", Duration::from_millis(6_300))
            .expect("a hold of 6.3 s is reported");
        assert_eq!(
            line,
            format!(
                "source store lock held exclusively for 6.3s by a source retention page (pid {})",
                std::process::id()
            )
        );
        assert!(long_hold_line("a pass", Duration::from_secs(1)).is_some());
    }
    /// An exclusive hold of 1 s or more is reported when its last guard ends,
    /// with what held it; a shorter one, and a shared one, are not.
    #[test]
    fn an_exclusive_hold_of_a_second_is_reported_with_its_holder_when_it_ends() {
        let (_root, store) = store();
        long_holds();
        let short = store.retention.exclusive_guard("a short pass").unwrap();
        drop(short);
        assert_eq!(long_holds(), Vec::<String>::new());
        let shared = store.foreground_guard().unwrap();
        drop(shared);
        assert_eq!(long_holds(), Vec::<String>::new());
        let long = backdated(
            store.retention.exclusive_guard("a long pass").unwrap(),
            Duration::from_secs(3),
        );
        let clone = long.clone();
        drop(long);
        assert_eq!(long_holds(), Vec::<String>::new(), "a clone still holds it");
        drop(clone);
        let lines = long_holds();
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].starts_with("source store lock held exclusively for 3.")
                && lines[0].contains(" by a long pass (pid "),
            "{lines:?}"
        );
        // The lock is free once reported.
        assert!(store.retention.guard(true).is_ok());
    }
    #[test]
    fn foreground_wait_expiry_is_typed_and_never_bypasses_exclusion() {
        let (_root, store) = store();
        let _exclusive = store.retention.guard(true).unwrap();
        let started = Instant::now();
        let error = store
            .retention
            .foreground_guard_for(Duration::from_millis(30), || false)
            .unwrap_err();
        assert!(error.is::<ForegroundBusy>());
        assert!(started.elapsed() >= Duration::from_millis(30));
        assert_eq!(
            crate::source::classify::api_error_of(&error).code,
            crate::error::ErrorCode::SourceBusy
        );
        assert!(store.mutation_guard().is_err());
    }
    #[test]
    fn foreground_busy_stays_typed_through_secret_aware_capture() {
        let (root, store) = store();
        let input = root.path().join("original");
        std::fs::create_dir(&input).unwrap();
        std::fs::write(input.join("sentinel"), b"unchanged").unwrap();
        let vault = crate::secrets::vault::Vault::open(root.path()).unwrap();
        let key = crate::secrets::key::ClusterKey::from_bytes(vec![7; 32]).unwrap();
        let run = crate::ids::RunId::generate();
        let exclusive = store.retention.guard(true).unwrap();
        let error = crate::secrets::capture::capture_run(
            &Default::default(),
            &store,
            &vault,
            &crate::secrets::capture::SecretInputs {
                key: &key,
                declared: &[],
            },
            &run,
            &crate::source::SourceRequest::Directory { dir: input.clone() },
            &Default::default(),
        )
        .unwrap_err();
        assert_eq!(error.code, crate::error::ErrorCode::SourceBusy);
        drop(exclusive);
        assert!(store.source_of_run(&run).unwrap().is_none());
        assert!(!vault.has(&run));
        assert_eq!(std::fs::read(input.join("sentinel")).unwrap(), b"unchanged");
    }
    /// The tests that change the lock while a waiter holds the old inode give
    /// the waiter far more than the production [`WAIT`]: the budget there is
    /// meant for a request, while here the test thread must first be scheduled
    /// (coverage-instrumented, many tests in parallel) before it changes the
    /// lock, and a waiter that timed out first would fail for a reason that has
    /// nothing to do with the lock check under test.
    const TEST_WAIT: Duration = Duration::from_secs(60);
    #[test]
    fn foreground_wait_rejects_replaced_permanent_lock_instead_of_reopening() {
        let (_root, store) = store();
        let _exclusive = store.retention.guard(true).unwrap();
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| store.retention.foreground_guard_for(TEST_WAIT, || false));
            entered(&store);
            let lock = store.root().join("mutation.lock");
            let replacement = store.root().join("replacement-mutation.lock");
            let file = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(&replacement)
                .unwrap();
            drop(file);
            // One atomic swap: the name is never absent, so the waiter cannot
            // observe a half-replaced lock and fail with some other error.
            let swap = || {
                rustix::fs::renameat_with(
                    rustix::fs::CWD,
                    &lock,
                    rustix::fs::CWD,
                    &replacement,
                    rustix::fs::RenameFlags::EXCHANGE,
                )
                .unwrap()
            };
            swap();
            let error = waiting.join().unwrap().unwrap_err();
            assert!(!error.is::<ForegroundBusy>());
            assert!(format!("{error:#}").contains("source lock changed"));
            swap();
            std::fs::remove_file(&replacement).unwrap();
        });
    }
    #[test]
    fn foreground_wait_rejects_root_and_mode_drift() {
        for drift in ["root replacement", "lock mode", "root mode"] {
            let (root, store) = store();
            let _exclusive = store.retention.guard(true).unwrap();
            std::thread::scope(|scope| {
                let waiting =
                    scope.spawn(|| store.retention.foreground_guard_for(TEST_WAIT, || false));
                entered(&store);
                if drift == "root replacement" {
                    std::fs::rename(store.root(), root.path().join("old-sources")).unwrap();
                    std::fs::create_dir(store.root()).unwrap();
                } else if drift == "lock mode" {
                    std::fs::set_permissions(
                        store.root().join("mutation.lock"),
                        std::fs::Permissions::from_mode(0o644),
                    )
                    .unwrap();
                } else {
                    std::fs::set_permissions(store.root(), std::fs::Permissions::from_mode(0o755))
                        .unwrap();
                }
                let error = waiting.join().unwrap().unwrap_err();
                assert!(!error.is::<ForegroundBusy>());
                if drift == "root replacement" {
                    std::fs::remove_dir(store.root()).unwrap();
                    std::fs::rename(root.path().join("old-sources"), store.root()).unwrap();
                } else if drift == "lock mode" {
                    std::fs::set_permissions(
                        store.root().join("mutation.lock"),
                        std::fs::Permissions::from_mode(0o600),
                    )
                    .unwrap();
                } else {
                    std::fs::set_permissions(store.root(), std::fs::Permissions::from_mode(0o700))
                        .unwrap();
                }
            });
        }
    }
}
