//! Where tests put their temporary directories: all under one root that this
//! test process owns (`/tmp/belt-t-XXXXXX/d`).
//!
//! Each directory is still an RAII guard. The root is removed when the
//! process exits, which also takes what a guard could not remove. A test
//! process that is killed (a harness timeout) runs neither, so the first use
//! in every test process removes the roots whose recorded owner is proven
//! gone. See `platform::owned_temp` for that proof.
//!
//! That proof needs the machine identity, which a sandboxed process may be
//! unable to read (then no marker is written and nothing is ever swept). So
//! every root also holds an `flock` on `<root>/held` for the life of its
//! process: the kernel drops it when the process dies, however it dies, and
//! a later test process that can take the lock knows the owner is gone.
//!
//! Shared by the unit tests and, through `#[path]`, the integration tests.

use belt::platform::owned_temp::{sweep, OwnedTemp};
use std::path::Path;
use std::sync::{Mutex, OnceLock};

const PREFIX: &str = "belt-t-";
const HELD: &str = "held";
/// How long a root is left alone after its lock file was made.
const MAKING: std::time::Duration = std::time::Duration::from_secs(10);

struct Root {
    owner: u32,
    // Held (never read) until the process ends.
    _held: Option<std::fs::File>,
    // Taken, and so removed, by `remove_root` at exit.
    owned: Mutex<Option<OwnedTemp>>,
    path: std::path::PathBuf,
}

static ROOT: OnceLock<Root> = OnceLock::new();

extern "C" fn remove_root() {
    let Some(root) = ROOT.get() else {
        return;
    };
    // A forked copy of this process does not own the root.
    if std::process::id() != root.owner {
        return;
    }
    if let Ok(mut owned) = root.owned.try_lock() {
        owned.take();
    }
}

/// Take the lock of the root `inside` (`<outer>/d`): `<outer>/held`, closed
/// on exec so only this process (and a copy of it not yet exec'd) holds it.
fn hold(inside: &Path) -> Option<std::fs::File> {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .custom_flags(libc::O_CLOEXEC)
        .open(inside.parent()?.join(HELD))
        .ok()?;
    // SAFETY: plain syscall on a descriptor this function owns.
    (unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0).then_some(file)
}

/// Remove the roots in `parent` whose lock nobody holds any more: their
/// owner is gone. A root without the lock file is kept (it is being made, or
/// an older one that proves nothing). Only this user's directories.
fn sweep_unlocked(parent: &Path) {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::MetadataExt;
    let Ok(entries) = std::fs::read_dir(parent) else {
        return;
    };
    // SAFETY: plain syscall without arguments.
    let me = unsafe { libc::geteuid() };
    for entry in entries.flatten() {
        let outer = entry.path();
        let named = entry
            .file_name()
            .to_str()
            .is_some_and(|n| n.starts_with(PREFIX));
        let own = std::fs::symlink_metadata(&outer)
            .is_ok_and(|m| m.is_dir() && !m.file_type().is_symlink() && m.uid() == me);
        if !named || !own {
            continue;
        }
        let Ok(lock) = std::fs::File::open(outer.join(HELD)) else {
            continue;
        };
        // Its owner creates the file and then locks it: not within that gap.
        let fresh = lock
            .metadata()
            .and_then(|m| m.modified())
            .map_or(true, |t| t.elapsed().map_or(true, |age| age < MAKING));
        if fresh {
            continue;
        }
        // SAFETY: plain syscall on a descriptor this function owns.
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
            belt::platform::owned_temp::make_writable(&outer);
            let _ = std::fs::remove_dir_all(&outer);
        }
    }
}

/// This process's root for temporary directories.
pub fn root() -> &'static Path {
    &ROOT
        .get_or_init(|| {
            let parent = match std::env::var_os("BELT_MUTATION_FIXTURE_PARENT") {
                // The mutation driver removes its private parent after the shard.
                // PID classification itself can be under mutation here.
                Some(private) => std::fs::canonicalize(private).expect("mutation fixture parent"),
                None => {
                    let shared = std::fs::canonicalize("/tmp").expect("/tmp exists");
                    sweep(&shared, PREFIX);
                    sweep_unlocked(&shared);
                    shared
                }
            };
            let owned = OwnedTemp::new_in(&parent, PREFIX).expect("test root");
            let path = owned.path().to_path_buf();
            let held = hold(&path);
            // The test harness ends through `exit`, which runs this.
            unsafe { libc::atexit(remove_root) };
            Root {
                owner: std::process::id(),
                _held: held,
                owned: Mutex::new(Some(owned)),
                path,
            }
        })
        .path
}

/// A temporary directory under [`root`].
pub fn tempdir() -> std::io::Result<tempfile::TempDir> {
    tempfile::tempdir_in(root())
}

/// A temporary directory under [`root`] whose name starts with `prefix`.
pub fn prefixed(prefix: &str) -> std::io::Result<tempfile::TempDir> {
    tempfile::Builder::new().prefix(prefix).tempdir_in(root())
}

/// A temporary directory under the integration tests' `CARGO_TARGET_TMPDIR`
/// (see [`target_tmp`]). Belt makes the toolchains and other trees it
/// finishes read-only, which `TempDir` cannot remove: this one restores the
/// owner's write access first, so no test leaves such a tree behind.
#[allow(dead_code)]
pub struct TargetTmp(tempfile::TempDir);

impl std::ops::Deref for TargetTmp {
    type Target = tempfile::TempDir;
    fn deref(&self) -> &tempfile::TempDir {
        &self.0
    }
}

impl Drop for TargetTmp {
    fn drop(&mut self) {
        belt::platform::owned_temp::make_writable(self.0.path());
    }
}

/// A directory named `<prefix>XXXXXX` under `parent` (`CARGO_TARGET_TMPDIR`),
/// for the tests that must outlive a system temp directory sweep.
#[allow(dead_code)]
pub fn target_tmp(parent: &str, prefix: &str) -> TargetTmp {
    TargetTmp(
        tempfile::Builder::new()
            .prefix(prefix)
            .tempdir_in(parent)
            .expect("test directory under CARGO_TARGET_TMPDIR"),
    )
}

/// How long a test waits for a run's GC lock that only a forked child of
/// another test can still hold.
const GC_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// Retry `try_once` while it fails with `WouldBlock` (the lock is held).
///
/// The run lock is an `flock` and the guard's descriptor is close-on-exec,
/// but a test thread that forks (to start a child process) hands a copy of
/// every descriptor to the child until its `exec`. A lock dropped by one test
/// therefore stays held for that short moment, and the next non-blocking
/// acquisition sees `WouldBlock`. Production still declines and moves on;
/// only a test that never meant to contend waits here. Other errors and a
/// lock that stays held for [`GC_LOCK_WAIT`] still fail the test.
fn until_free<T>(
    mut try_once: impl FnMut() -> Result<T, belt::storage::StorageError>,
) -> Result<T, belt::storage::StorageError> {
    use belt::storage::StorageError;
    let start = std::time::Instant::now();
    loop {
        match try_once() {
            Err(StorageError::Io(e))
                if e.kind() == std::io::ErrorKind::WouldBlock && start.elapsed() < GC_LOCK_WAIT =>
            {
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            other => return other,
        }
    }
}

/// `result_gc_guard` for a test that does not itself hold the lock: waits
/// out a copy of it that a forked child of another test still holds.
pub fn gc_guard(
    store: &belt::storage::CoordinatorStore,
    run: &belt::ids::RunId,
) -> belt::results::pin::RunPin {
    until_free(|| store.result_gc_guard(run)).unwrap()
}

// Shared with the integration tests through `#[path]`, which do not page.
#[allow(dead_code)]
/// One retention page with a fresh cursor, retried while its run's lock is
/// held by such a copy (the page reports `skipped` then, and did nothing).
pub fn settled_page(
    store: &belt::storage::CoordinatorStore,
    files: &belt::results::ResultStore,
    retention_days: u32,
) -> belt::results::retention::PageReport {
    let start = std::time::Instant::now();
    loop {
        let mut cursor = belt::results::retention::Cursor::default();
        let report =
            belt::results::retention::page(store, files, &mut cursor, retention_days).unwrap();
        if !report.skipped || start.elapsed() >= GC_LOCK_WAIT {
            return report;
        }
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
}
