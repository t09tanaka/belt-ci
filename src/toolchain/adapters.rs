//! Private installation plans and durable activation contracts.
//! No process execution or admission grant lives here. Private preparation connects
//! the trusted helper to setup admission, singleflight and supervised child ownership.
use super::versions::{Constraint, FrozenToolchains, ToolId};
use crate::ids::Digest;
use node_semver::Version;
use rustix::fd::{AsFd, BorrowedFd, OwnedFd};
use rustix::fs::{
    fchmod, fstat, mkdirat, openat, renameat, statat, unlinkat, AtFlags, Dev, Dir, FileType, Mode,
    OFlags, Stat, CWD,
};
use rustix::io::Errno;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{CStr, CString};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};
type Result<T> = std::result::Result<T, &'static str>;
const MAX_RECEIPT: u64 = 32 * 1024 * 1024;
const MAX_FILES: usize = 131072;
const MAX_TOTAL: u64 = 8 * 1024 * 1024 * 1024;
/// The largest version manager executable a read-only probe hashes (spec
/// 22.1). The shared probe budget (16 MiB a file, 64 MiB in all) does not
/// count it.
pub(crate) const MAX_PROBE_MANAGER_BYTES: u64 = 256 * 1024 * 1024;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdapterKind {
    Nodenv,
    Rustup,
    Mise,
    Fvm,
    Corepack,
    /// A `cargo-*` tool a setup step of the job installs (spec 22.1):
    /// `cargo install --locked` with the job's rust into a private root.
    Cargo,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Availability {
    Installed(Box<InstallationReceipt>),
    Missing,
    Unknown(&'static str),
    ManualRequired(&'static str),
}
pub fn manual_requirement(tool: &str) -> Option<&'static str> {
    match tool {
        "xcode" => Some("install_xcode_and_accept_license_manually"),
        "docker-desktop" => Some("install_and_start_docker_desktop_manually"),
        "system-package" => Some("administrator_system_package_installation_required"),
        _ => None,
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileIdentity {
    pub path: PathBuf,
    pub digest: Digest,
    pub size: u64,
    pub executable: bool,
}
/// One finite budget for both resolver passes and complete artifact validation.
/// The read-only verifier retains descriptor identities until its final sweep.
pub(crate) struct IdentityReadBudget {
    per_file: u64,
    remaining: std::cell::Cell<u64>,
    /// The separate pool of the version manager's executable.
    manager_remaining: std::cell::Cell<u64>,
    /// The manager identities this probe already read.
    managers: std::cell::RefCell<Vec<FileIdentity>>,
    reads: std::cell::Cell<u64>,
    snapshot: std::cell::RefCell<probe::Snapshot>,
    limited: bool,
    started: u64,
    #[cfg(test)]
    total: u64,
}
impl IdentityReadBudget {
    pub(crate) fn probe() -> Self {
        Self::limited(16 * 1024 * 1024, 64 * 1024 * 1024)
    }
    fn limited(per_file: u64, total: u64) -> Self {
        Self {
            per_file,
            remaining: std::cell::Cell::new(total),
            // One full read, plus the growth sentinel.
            manager_remaining: std::cell::Cell::new(MAX_PROBE_MANAGER_BYTES + 1),
            managers: std::cell::RefCell::new(Vec::new()),
            reads: std::cell::Cell::new(0),
            snapshot: std::cell::RefCell::new(probe::Snapshot::default()),
            limited: true,
            started: crate::platform::monotonic_ms(),
            #[cfg(test)]
            total,
        }
    }
    fn admission() -> Self {
        let mut b = Self::limited(MAX_TOTAL, u64::MAX);
        b.limited = false;
        b
    }
    fn capture(&self, path: &Path) -> Result<FileIdentity> {
        if self.limited {
            probe::capture(path, self)
        } else {
            FileIdentity::capture(path)
        }
    }
    /// [`Self::capture`] of the version manager's executable (a real mise
    /// is about 50 MB): its own cap, outside the shared byte budget.
    fn capture_manager(&self, path: &Path) -> Result<FileIdentity> {
        if self.limited {
            probe::capture_manager(path, self)
        } else {
            FileIdentity::capture(path)
        }
    }
    pub(crate) fn finish(&self) -> Result<()> {
        self.snapshot.borrow().finish()
    }
}
#[cfg(test)]
thread_local! { static PROBE_STATISTICS: std::cell::Cell<(u64,u64,usize,usize)> = const { std::cell::Cell::new((0,0,0,0)) }; }
#[cfg(test)]
impl Drop for IdentityReadBudget {
    fn drop(&mut self) {
        if self.limited {
            let snapshot = self.snapshot.borrow();
            PROBE_STATISTICS.with(|s| {
                s.set((
                    self.total - self.remaining.get(),
                    self.reads.get(),
                    snapshot.paths_len(),
                    snapshot.visits(),
                ))
            });
        }
    }
}
#[cfg(test)]
pub(crate) fn probe_statistics() -> (u64, u64, usize, usize) {
    PROBE_STATISTICS.with(std::cell::Cell::get)
}
mod probe;
pub(crate) use probe::{inspect_installation, prospective_activation, VerifiedInstallation};
impl FileIdentity {
    pub fn capture(path: &Path) -> Result<Self> {
        Self::capture_bounded(path, MAX_TOTAL)
    }
    fn capture_bounded(path: &Path, max_bytes: u64) -> Result<Self> {
        Self::capture_bounded_checked(path, max_bytes, || {})
    }
    fn capture_bounded_checked(
        path: &Path,
        max_bytes: u64,
        after_metadata: impl FnOnce(),
    ) -> Result<Self> {
        Self::capture_keyed(path, max_bytes, after_metadata).map(|(identity, _)| identity)
    }
    /// The identity, and the metadata key of the file when it stayed the
    /// same (ctime included) from before the first read to after the last
    /// and was not changed within [`recent::MARGIN`] of the start (git's
    /// racy-clean rule: on a coarse clock a rewrite of the same size in the
    /// same tick would leave the key as it was).
    fn capture_keyed(
        path: &Path,
        max_bytes: u64,
        after_metadata: impl FnOnce(),
    ) -> Result<(Self, Option<recent::Key>)> {
        #[cfg(test)]
        FULL_HASHES.with(|n| n.set(n.get() + 1));
        let begun = std::time::SystemTime::now();
        if !path.is_absolute() {
            return Err("absolute_identity_required");
        }
        let mut f = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
            .open(path)
            .map_err(|e| match e.raw_os_error() {
                Some(libc::ENOENT | libc::ENOTDIR | libc::ELOOP) => IDENTITY_GONE,
                _ => "identity_open",
            })?;
        let m = f.metadata().map_err(|_| "identity_metadata")?;
        if !m.is_file() || m.len() > max_bytes {
            return Err("identity_not_bounded_regular");
        }
        after_metadata();
        let mut h = Sha256::new();
        let mut buf = [0u8; 65536];
        let mut size = 0;
        loop {
            // One sentinel byte detects growth; never read an unbounded chunk
            // after a stale metadata size check.
            let left = max_bytes.saturating_sub(size).saturating_add(1);
            let length = buf.len().min(usize::try_from(left).unwrap_or(usize::MAX));
            let n = f.read(&mut buf[..length]).map_err(|_| "identity_read")?;
            if n == 0 {
                break;
            }
            size += n as u64;
            if size > max_bytes {
                return Err("identity_too_large");
            }
            h.update(&buf[..n]);
        }
        let after = f.metadata().map_err(|_| "identity_metadata")?;
        if size != m.len()
            || m.len() != after.len()
            || m.mtime() != after.mtime()
            || m.mtime_nsec() != after.mtime_nsec()
        {
            return Err("identity_changed");
        }
        let digest =
            Digest::parse(&format!("sha256:{:x}", h.finalize())).map_err(|_| "identity_digest")?;
        let key = recent::Key::of(&m);
        let identity = Self {
            path: path.into(),
            digest,
            size,
            executable: m.mode() & 0o111 != 0,
        };
        let stable = key == recent::Key::of(&after) && key.settled(begun);
        Ok((identity, stable.then_some(key)))
    }
    pub(crate) fn validate(&self) -> Result<()> {
        self.validate_with(Recheck::Full)
    }
    /// [`Self::validate`]; with [`Recheck::Recent`] a file this process
    /// hashed completely a moment ago, unchanged since, is not read again.
    fn validate_with(&self, check: Recheck) -> Result<()> {
        let now = match check {
            Recheck::Full => Self::capture_remembered(&self.path)?,
            // A file outside an install has no receipt to stand on.
            Recheck::Recent | Recheck::Unchanged | Recheck::Sealed => {
                Self::capture_recent(&self.path)?
            }
        };
        if now != *self {
            Err("tool_identity_drift")
        } else {
            Ok(())
        }
    }
    /// A complete capture that the next [`Self::capture_recent`] of the same
    /// unchanged file may stand on.
    fn capture_remembered(path: &Path) -> Result<Self> {
        let (identity, key) = Self::capture_keyed(path, MAX_TOTAL, || {})?;
        if let Some(key) = key {
            recent::remember(&identity, key);
        }
        Ok(identity)
    }
    /// The identity a complete capture of this process gave within
    /// [`recent::TTL`], when the file still has that capture's metadata key;
    /// otherwise a complete capture.
    fn capture_recent(path: &Path) -> Result<Self> {
        match recent::lookup(path) {
            Some(identity) => Ok(identity),
            None => Self::capture_remembered(path),
        }
    }
}
/// How much of a verification a check repeats.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recheck {
    /// Every byte is read again.
    Full,
    /// The installed tree is read again; a file outside it (the version
    /// manager and its dependencies, a probe program) that this process
    /// hashed completely within [`recent::TTL`] and whose metadata key is
    /// unchanged is not. For a check that follows a complete one.
    Recent,
    /// The receipt is the one a complete verification just returned
    /// ([`receipt_still`]): for the activation made right after `detect`.
    Unchanged,
    /// For the check before each launch: a file of a sealed install (no
    /// write bit) whose metadata key (device, inode, size, modification
    /// and change time, mode) is the one this process recorded when it last
    /// hashed it completely, within [`recent::SEALED_TTL`], is not read
    /// again; any other file of the tree is. To change the bytes of such a
    /// file a process has to give it a write bit, which moves its change
    /// time (no system call sets that to a chosen value), so a changed file
    /// is hashed and its drift seen. The files outside the tree are taken
    /// as [`Recheck::Recent`] takes them. An install that is not sealed
    /// (Flutter's SDK) is read whole.
    Sealed,
}
#[cfg(test)]
thread_local! { static FULL_HASHES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }
/// How many files this thread hashed completely.
#[cfg(test)]
pub(crate) fn full_hashes() -> u64 {
    FULL_HASHES.with(std::cell::Cell::get)
}
/// The identities of files this process hashed completely a moment ago.
///
/// A heuristic, so it is used only where a complete verification of the same
/// files has just run ([`Recheck::Recent`]), never for the first look. The key
/// holds the change time: the kernel sets it on every write to the file (and
/// on every change of its mode, owner or links), and no system call sets it
/// to a chosen value, so new content under the same key needs a changed
/// clock. The size, the modification time, the inode and the device are in
/// the key too, and the entry lives [`TTL`] at most.
mod recent {
    use super::FileIdentity;
    use std::collections::VecDeque;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    use std::path::Path;
    use std::sync::Mutex;
    use std::time::{Duration, Instant};
    /// How long a complete hash stands for the file.
    pub(super) const TTL: Duration = Duration::from_secs(10);
    /// The entries kept; the oldest goes first.
    pub(super) const LIMIT: usize = 64;
    /// A file changed this close to the start of its hash is not remembered.
    pub(super) const MARGIN: Duration = Duration::from_secs(2);
    /// The margin in force: the tests of the entries themselves set it to
    /// nothing, as the files they make are new by construction.
    #[cfg(not(test))]
    fn margin() -> Duration {
        MARGIN
    }
    #[cfg(test)]
    thread_local! { static TEST_MARGIN: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) }; }
    #[cfg(test)]
    fn margin() -> Duration {
        TEST_MARGIN.with(std::cell::Cell::get)
    }
    #[cfg(test)]
    pub(super) fn set_test_margin(margin: Duration) {
        TEST_MARGIN.with(|m| m.set(margin));
    }
    /// Whether a file last changed at `ctime` and `mtime` (seconds,
    /// nanoseconds) was changed before `begun` by at least `margin`.
    pub(super) fn is_settled(
        ctime: (i64, i64),
        mtime: (i64, i64),
        begun: std::time::SystemTime,
        margin: Duration,
    ) -> bool {
        let Ok(since_epoch) = begun.duration_since(std::time::UNIX_EPOCH) else {
            return false;
        };
        let limit = since_epoch.as_nanos() as i128 - margin.as_nanos() as i128;
        let nanos = |t: (i64, i64)| t.0 as i128 * 1_000_000_000 + t.1 as i128;
        nanos(ctime) <= limit && nanos(mtime) <= limit
    }
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) struct Key {
        dev: u64,
        ino: u64,
        size: u64,
        mtime: (i64, i64),
        ctime: (i64, i64),
        mode: u32,
    }
    impl Key {
        pub(super) fn of(m: &std::fs::Metadata) -> Self {
            Self {
                dev: m.dev(),
                ino: m.ino(),
                size: m.len(),
                mtime: (m.mtime(), m.mtime_nsec()),
                ctime: (m.ctime(), m.ctime_nsec()),
                mode: m.mode(),
            }
        }
        pub(super) fn settled(&self, begun: std::time::SystemTime) -> bool {
            is_settled(self.ctime, self.mtime, begun, margin())
        }
    }
    struct Entry {
        identity: FileIdentity,
        key: Key,
        at: Instant,
    }
    static SHARED: Mutex<VecDeque<Entry>> = Mutex::new(VecDeque::new());
    #[cfg(not(test))]
    fn entries() -> std::sync::MutexGuard<'static, VecDeque<Entry>> {
        SHARED.lock().unwrap_or_else(|p| p.into_inner())
    }
    // Each test thread has its own: tests running side by side do not push
    // each other's entries out. A test of the process-wide cache asks for it.
    #[cfg(test)]
    thread_local! { static ENTRIES: std::cell::Cell<&'static Mutex<VecDeque<Entry>>> = std::cell::Cell::new(Box::leak(Box::default())); }
    #[cfg(test)]
    pub(super) fn use_process_wide_cache() {
        ENTRIES.with(|e| e.set(&SHARED));
    }
    #[cfg(test)]
    fn entries() -> std::sync::MutexGuard<'static, VecDeque<Entry>> {
        ENTRIES
            .with(std::cell::Cell::get)
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }
    pub(super) fn remember(identity: &FileIdentity, key: Key) {
        let mut entries = entries();
        entries.retain(|e| e.identity.path != identity.path);
        while entries.len() >= LIMIT {
            entries.pop_front();
        }
        entries.push_back(Entry {
            identity: identity.clone(),
            key,
            at: Instant::now(),
        });
    }
    /// How long a complete hash of a file of a sealed install stands for it
    /// ([`super::Recheck::Sealed`]): after this, the next check before a
    /// launch reads the file whole again (a scrub of what was not changed
    /// through its metadata).
    pub(super) const SEALED_TTL: Duration = Duration::from_secs(10 * 60);
    /// The entries kept for sealed installs. Once full, those older than
    /// [`SEALED_TTL`] go; if that frees nothing, all go (each file is then
    /// hashed again once).
    pub(super) const SEALED_LIMIT: usize = super::MAX_FILES;
    /// The write bits of everybody: a file with one is never taken on its key.
    const WRITE: u32 = 0o222;
    #[cfg(not(test))]
    static SEALED: Mutex<Option<Sealed>> = Mutex::new(None);
    type Sealed = std::collections::HashMap<std::path::PathBuf, Entry>;
    #[cfg(not(test))]
    fn sealed<T>(f: impl FnOnce(&mut Sealed) -> T) -> T {
        let mut slot = SEALED.lock().unwrap_or_else(|p| p.into_inner());
        f(slot.get_or_insert_with(Default::default))
    }
    #[cfg(test)]
    thread_local! { static SEALED_ENTRIES: std::cell::RefCell<Sealed> = std::cell::RefCell::default(); }
    #[cfg(test)]
    fn sealed<T>(f: impl FnOnce(&mut Sealed) -> T) -> T {
        SEALED_ENTRIES.with(|e| f(&mut e.borrow_mut()))
    }
    #[cfg(test)]
    pub(super) fn sealed_len() -> usize {
        sealed(|s| s.len())
    }
    #[cfg(test)]
    pub(super) fn age_sealed(by: Duration) {
        sealed(|s| {
            for e in s.values_mut() {
                e.at = e.at.checked_sub(by).expect("the clock is past the age");
            }
        })
    }
    /// Keep a complete hash of a file without a write bit for
    /// [`super::Recheck::Sealed`].
    pub(super) fn remember_sealed(identity: &FileIdentity, key: Key) {
        if key.mode & WRITE != 0 {
            return;
        }
        sealed(|s| {
            if s.len() >= SEALED_LIMIT && !s.contains_key(&identity.path) {
                s.retain(|_, e| e.at.elapsed() < SEALED_TTL);
                if s.len() >= SEALED_LIMIT {
                    s.clear();
                }
            }
            s.insert(
                identity.path.clone(),
                Entry {
                    identity: identity.clone(),
                    key,
                    at: Instant::now(),
                },
            );
        })
    }
    /// The identity a complete hash gave `path` within [`SEALED_TTL`], when
    /// its metadata `m` (not following a link) still has that hash's key
    /// and no write bit.
    pub(super) fn lookup_sealed(path: &Path, m: &std::fs::Metadata) -> Option<FileIdentity> {
        if !m.is_file() || m.mode() & WRITE != 0 {
            return None;
        }
        let key = Key::of(m);
        sealed(|s| {
            s.get(path)
                .filter(|e| e.key == key && e.at.elapsed() < SEALED_TTL)
                .map(|e| e.identity.clone())
        })
    }
    /// The remembered identity of `path`, when its entry is younger than
    /// [`TTL`] and the file, opened as a capture opens it (no link
    /// followed), has the remembered key.
    pub(super) fn lookup(path: &Path) -> Option<FileIdentity> {
        let (identity, key) = {
            let entries = entries();
            let e = entries
                .iter()
                .find(|e| e.identity.path == path && e.at.elapsed() < TTL)?;
            (e.identity.clone(), e.key)
        };
        let f = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
            .open(path)
            .ok()?;
        let m = f.metadata().ok()?;
        (m.is_file() && Key::of(&m) == key).then_some(identity)
    }
    #[cfg(test)]
    pub(super) fn len() -> usize {
        entries().len()
    }
}
/// Trusted operator configuration, never project/wire input. Canonical regular
/// executable paths and complete external runtime dependencies are required.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostTools {
    pub manager: FileIdentity,
    pub dependencies: Vec<FileIdentity>,
    pub search_path: Vec<PathBuf>,
    pub rust_host: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandSpec {
    pub program: PathBuf,
    pub argv: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub cwd: PathBuf,
}
#[derive(Debug, Clone)]
pub struct CommandOutput {
    pub success: bool,
    pub stdout: Vec<u8>,
}
/// Trusted host interface, NOT evidence that TTC admission occurred. Caller
/// clears env, bounds output, enforces deadlines/cancellation and owns drain.
pub trait AdmittedExecutor {
    fn execute(&mut self, command: &CommandSpec) -> Result<CommandOutput>;
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolutionEvidence {
    pub contract: Digest,
    pub tool: ToolId,
    pub concrete: Version,
    pub catalog: Digest,
    pub resolved_inputs: BTreeMap<String, Version>,
}
impl ResolutionEvidence {
    pub fn digest(&self) -> Digest {
        hash(self)
    }
}
pub fn resolve(
    frozen: &FrozenToolchains,
    evidence: &ResolutionEvidence,
) -> Result<FrozenToolchains> {
    frozen.validate()?;
    let mut unselected = frozen.clone();
    unselected.selections.clear();
    if evidence.contract != unselected.digest() || evidence.resolved_inputs.len() > 256 {
        return Err("resolution_contract_mismatch");
    }
    let req = frozen
        .requirements
        .iter()
        .find(|r| r.tool == evidence.tool)
        .ok_or("resolution_tool_missing")?;
    for c in &req.constraints {
        match c {
            Constraint::Resolve(s)
            | Constraint::Expression(s)
            | Constraint::VersionFileExpression(s)
                if evidence.resolved_inputs.get(s) != Some(&evidence.concrete) =>
            {
                return Err("resolution_input_unproven")
            }
            _ => (),
        }
    }
    frozen
        .with_selection(&evidence.tool, evidence.concrete.clone(), evidence.digest())
        .map_err(|_| "resolution_mismatch")
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InstallPlan {
    kind: AdapterKind,
    frozen: FrozenToolchains,
    tool: ToolId,
    version: Version,
    root: PathBuf,
    payload: PathBuf,
    commands: Vec<CommandSpec>,
    probes: Vec<(String, CommandSpec)>,
    external: Vec<FileIdentity>,
    activation_env: BTreeMap<String, String>,
    activation_bin: PathBuf,
}
impl InstallPlan {
    /// Whether `path` is in what the tree identity of this install leaves
    /// out: what is in the cache Flutter manages in each SDK of an fvm
    /// install (`versions/<v>/bin/cache`). Every `flutter` command writes
    /// there (its `lockfile`, version stamps, the artifacts it downloads), so
    /// it is not part of what the receipt names; everything else in the SDK
    /// is. The cache directory itself is ([`Self::flutter_cache`]).
    pub(crate) fn uncovered(&self, path: &Path) -> bool {
        self.in_flutter_cache(path).is_some_and(|inside| inside)
    }
    /// Whether `path` is the cache directory of a Flutter SDK of an fvm
    /// install. It must be an owned directory of the install's device
    /// whenever it is there (not a link to elsewhere, not a FIFO): Flutter
    /// writes through it. Whether it is there is not part of the identity
    /// (Flutter makes it at its first command, and an install made before
    /// it was recorded does not list it).
    pub(crate) fn flutter_cache(&self, path: &Path) -> bool {
        self.in_flutter_cache(path).is_some_and(|inside| !inside)
    }
    /// `Some(false)` for a cache directory itself, `Some(true)` for what is
    /// in one, `None` for any other path.
    fn in_flutter_cache(&self, path: &Path) -> Option<bool> {
        use std::path::Component::Normal;
        if self.kind != AdapterKind::Fvm {
            return None;
        }
        let rel = path.strip_prefix(&self.payload).ok()?;
        let mut parts = rel.components();
        let head: Vec<_> = parts.by_ref().take(4).collect();
        matches!(
            head.as_slice(),
            [Normal(v), Normal(_), Normal(b), Normal(c)]
                if *v == "versions" && *b == "bin" && *c == "cache"
        )
        .then(|| parts.next().is_some())
    }
    pub fn key(&self) -> Digest {
        hash(&(
            self.kind,
            &self.tool,
            &self.version,
            &self.root,
            &self.payload,
            &self.commands,
            &self.probes,
            &self.external,
            &self.activation_env,
            &self.activation_bin,
        ))
    }
    pub fn commands(&self) -> &[CommandSpec] {
        &self.commands
    }
    pub fn root(&self) -> &Path {
        &self.root
    }
    pub fn probes(&self) -> &[(String, CommandSpec)] {
        &self.probes
    }
    pub fn tool(&self) -> &ToolId {
        &self.tool
    }
    /// The directory the activation puts first on PATH.
    pub fn activation_bin(&self) -> &Path {
        &self.activation_bin
    }
}
fn hash(value: &impl Serialize) -> Digest {
    Digest::of_bytes(&serde_json::to_vec(value).expect("serializable contract"))
}
fn text(path: &Path) -> Result<String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or("non_utf8_private_path")
}
fn clean_absolute(path: &Path) -> bool {
    path.is_absolute()
        && path
            .components()
            .all(|c| matches!(c, Component::RootDir | Component::Normal(_)))
        && !path.as_os_str().as_encoded_bytes().contains(&b':')
}
fn owned_dir(path: &Path) -> Result<()> {
    let m = fs::symlink_metadata(path).map_err(|_| "private_directory_missing")?;
    if !m.is_dir() || m.uid() != rustix::process::geteuid().as_raw() || m.mode() & 0o077 != 0 {
        return Err("unsafe_private_directory");
    }
    Ok(())
}
fn mkdir(path: &Path) -> Result<()> {
    match fs::DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => (),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
        Err(_) => return Err("private_directory_create"),
    }
    owned_dir(path)
}
/// Private root exists already, canonical absolute and owned0700. Exact artifact
/// keys support reuse across source contracts, activation binds each run later.
pub fn plan(
    kind: AdapterKind,
    frozen: &FrozenToolchains,
    tool: &ToolId,
    evidence: &ResolutionEvidence,
    state: &Path,
    host: &HostTools,
) -> Result<InstallPlan> {
    if kind == AdapterKind::Cargo {
        return cargo_plan(frozen, tool, &evidence.concrete, state, host);
    }
    plan_with_limit(
        kind,
        frozen,
        tool,
        evidence,
        state,
        host,
        &IdentityReadBudget::admission(),
    )
}

pub(crate) fn plan_with_limit(
    kind: AdapterKind,
    frozen: &FrozenToolchains,
    tool: &ToolId,
    evidence: &ResolutionEvidence,
    state: &Path,
    host: &HostTools,
    budget: &IdentityReadBudget,
) -> Result<InstallPlan> {
    frozen.validate()?;
    if budget.limited {
        probe::private_root(state, budget)?;
    } else {
        owned_dir(state)?;
        if !clean_absolute(state)
            || fs::canonicalize(state).map_err(|_| "private_root_canonical")? != state
        {
            return Err("noncanonical_private_root");
        }
    }
    if host.dependencies.len() > 32
        || host.search_path.len() > 32
        || host.search_path.iter().any(|p| !clean_absolute(p))
    {
        return Err("invalid_host_tools");
    }
    if budget.capture_manager(&host.manager.path)? != host.manager {
        return Err("tool_identity_drift");
    }
    if !host.manager.executable {
        return Err("manager_not_executable");
    }
    for dep in &host.dependencies {
        if budget.capture(&dep.path)? != *dep {
            return Err("tool_identity_drift");
        }
    }
    let selected = frozen
        .selections
        .iter()
        .find(|s| &s.tool == tool)
        .ok_or("concrete_selection_required")?;
    if selected.authority != evidence.digest()
        || evidence.tool != *tool
        || selected.concrete != evidence.concrete
    {
        return Err("resolution_authority_mismatch");
    }
    let mut prior = frozen.clone();
    prior.selections.retain(|s| &s.tool != tool);
    if resolve(&prior, evidence)? != *frozen {
        return Err("resolution_contract_mismatch");
    }
    let version = selected.concrete.to_string();
    if version.len() > 128
        || !version
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-+".contains(&b))
    {
        return Err("unsafe_concrete_version");
    }
    let supported = match kind {
        AdapterKind::Nodenv => tool.as_str() == "node",
        AdapterKind::Rustup => tool.as_str() == "rust",
        AdapterKind::Mise => matches!(tool.as_str(), "node" | "python" | "go" | "ruby"),
        AdapterKind::Fvm => tool.as_str() == "flutter",
        AdapterKind::Corepack => matches!(tool.as_str(), "pnpm" | "yarn" | "npm"),
        AdapterKind::Cargo => false,
    };
    if !supported {
        return Err("manual_required_unsupported_adapter_tool");
    }
    if kind == AdapterKind::Rustup
        && (host.rust_host.is_empty()
            || host.rust_host.len() > 128
            || !host
                .rust_host
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_'))
    {
        return Err("explicit_rust_host_required");
    }
    if kind == AdapterKind::Corepack
        && !host
            .dependencies
            .iter()
            .any(|d| d.path.file_name().is_some_and(|s| s == "node") && d.executable)
    {
        return Err("trusted_node_identity_required");
    }
    let integrity: Vec<_> = frozen
        .requirements
        .iter()
        .filter(|r| &r.tool == tool)
        .flat_map(|r| &r.constraints)
        .filter_map(|c| {
            if let Constraint::Distribution { integrity, .. } = c {
                Some(integrity)
            } else {
                None
            }
        })
        .collect();
    // Restored typed contracts can have been constructed without the parser.
    // Reuse its integrity validator before any descriptor reaches a manager.
    for value in &integrity {
        let parsed = Constraint::parse(&format!("{}+{}", selected.concrete, value))
            .map_err(|_| "invalid_distribution_integrity")?;
        if !matches!(parsed,Constraint::Distribution{ref version,ref integrity} if version==&selected.concrete && integrity==*value)
        {
            return Err("invalid_distribution_integrity");
        }
    }
    let identity = root_identity(kind, &selected.concrete, &integrity, tool, host);
    let root = state.join(&identity.as_str()[7..]);
    let payload = root.join("payload");
    let mut env = BTreeMap::new();
    for (key, sub) in [
        ("HOME", "home"),
        ("XDG_CONFIG_HOME", "config"),
        ("XDG_CACHE_HOME", "cache"),
        ("XDG_DATA_HOME", "data"),
        ("TMPDIR", "tmp"),
    ] {
        env.insert(key.into(), text(&root.join(sub))?);
    }
    env.insert(
        "PATH".into(),
        std::env::join_paths(&host.search_path)
            .map_err(|_| "invalid_host_path")?
            .into_string()
            .map_err(|_| "non_utf8_host_path")?,
    );
    env.insert("CI".into(), "1".into());
    let mut install_argv: Vec<String>;
    let bin;
    let mut programs: Vec<(&str, PathBuf)> = vec![];
    match kind {
        AdapterKind::Nodenv => {
            env.insert("NODENV_ROOT".into(), text(&payload)?);
            env.insert("NODENV_VERSION".into(), version.clone());
            install_argv = vec![
                version.clone(),
                text(&payload.join("versions").join(&version))?,
            ];
            bin = payload.join("versions").join(&version).join("bin");
            programs.push(("node", bin.join("node")));
        }
        AdapterKind::Rustup => {
            env.insert("RUSTUP_HOME".into(), text(&payload)?);
            env.insert("CARGO_HOME".into(), text(&root.join("cargo"))?);
            env.insert("RUSTUP_AUTO_INSTALL".into(), "0".into());
            let exact = format!("{version}-{}", host.rust_host);
            env.insert("RUSTUP_TOOLCHAIN".into(), exact.clone());
            install_argv = vec![
                "toolchain".into(),
                "install".into(),
                exact.clone(),
                "--profile".into(),
                "minimal".into(),
                "--no-self-update".into(),
            ];
            bin = payload.join("toolchains").join(exact).join("bin");
            programs.extend([("rustc", bin.join("rustc")), ("cargo", bin.join("cargo"))]);
        }
        AdapterKind::Mise => {
            env.insert("MISE_DATA_DIR".into(), text(&root.join("mise-data"))?);
            env.insert("MISE_CONFIG_DIR".into(), text(&root.join("config"))?);
            env.insert("MISE_NO_CONFIG".into(), "1".into());
            env.insert("MISE_NO_HOOKS".into(), "1".into());
            env.insert("MISE_NO_ENV".into(), "1".into());
            env.insert("MISE_STATE_DIR".into(), text(&root.join("data"))?);
            env.insert("MISE_TMP_DIR".into(), text(&root.join("tmp"))?);
            env.insert("MISE_CACHE_DIR".into(), text(&root.join("cache"))?);
            env.insert("MISE_AUTO_INSTALL".into(), "false".into());
            install_argv = vec![
                "install-into".into(),
                format!("{}@{version}", tool.as_str()),
                text(&payload)?,
            ];
            bin = payload.join("bin");
            let program = match tool.as_str() {
                "python" => "python3",
                other => other,
            };
            programs.push((program, bin.join(program)));
        }
        AdapterKind::Fvm => {
            env.insert("FVM_CACHE_PATH".into(), text(&payload)?);
            env.insert("FLUTTER_SUPPRESS_ANALYTICS".into(), "true".into());
            env.insert("DART_SUPPRESS_ANALYTICS".into(), "true".into());
            install_argv = vec!["install".into(), version.clone(), "--skip-pub-get".into()];
            bin = payload.join("versions").join(&version).join("bin");
            programs.push(("flutter", bin.join("flutter")));
        }
        AdapterKind::Cargo => return Err("manual_required_unsupported_adapter_tool"),
        AdapterKind::Corepack => {
            env.insert("COREPACK_HOME".into(), text(&payload)?);
            env.insert("COREPACK_ENABLE_AUTO_PIN".into(), "0".into());
            env.insert("COREPACK_DEFAULT_TO_LATEST".into(), "0".into());
            env.insert("COREPACK_ENABLE_PROJECT_SPEC".into(), "0".into());
            env.insert("COREPACK_ENABLE_DOWNLOAD_PROMPT".into(), "0".into());
            env.insert("COREPACK_ENV_FILE".into(), "0".into());
            let req = frozen
                .requirements
                .iter()
                .find(|r| &r.tool == tool)
                .ok_or("missing_requirement")?;
            let hashes: BTreeSet<_> = req
                .constraints
                .iter()
                .filter_map(|c| {
                    if let Constraint::Distribution { integrity, .. } = c {
                        Some(integrity.as_str())
                    } else {
                        None
                    }
                })
                .collect();
            if hashes.len() > 1 {
                return Err("conflicting_distribution_integrity");
            }
            let suffix = hashes.first().map(|h| format!("+{h}")).unwrap_or_default();
            install_argv = vec![
                "install".into(),
                "--global".into(),
                format!("{}@{version}{suffix}", tool.as_str()),
            ];
            bin = root.join("bin");
            programs.push((tool.as_str(), bin.join(tool.as_str())));
        }
    }
    if kind != AdapterKind::Corepack
        && frozen
            .requirements
            .iter()
            .find(|r| &r.tool == tool)
            .is_some_and(|r| {
                r.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Distribution { .. }))
            })
    {
        return Err("distribution_integrity_not_supported");
    }
    let installer = if kind == AdapterKind::Nodenv {
        host.dependencies
            .iter()
            .find(|d| d.path.file_name().is_some_and(|n| n == "node-build") && d.executable)
            .ok_or("trusted_node_build_required")?
            .path
            .clone()
    } else {
        host.manager.path.clone()
    };
    let mut commands = vec![CommandSpec {
        program: installer,
        argv: std::mem::take(&mut install_argv),
        env: env.clone(),
        cwd: root.clone(),
    }];
    if kind == AdapterKind::Corepack {
        commands.push(CommandSpec {
            program: host.manager.path.clone(),
            argv: vec![
                "enable".into(),
                "--install-directory".into(),
                text(&bin)?,
                tool.as_str().into(),
            ],
            env: env.clone(),
            cwd: root.clone(),
        });
    }
    // Go 1.21+ otherwise switches/downloads toolchains from go.mod/go.work
    // or persisted go env settings, violating the captured concrete selection.
    if tool.as_str() == "go" {
        env.insert("GOTOOLCHAIN".into(), "local".into());
    }
    env.insert("COREPACK_ENABLE_NETWORK".into(), "0".into());
    env.insert("RUSTUP_AUTO_INSTALL".into(), "0".into());
    env.insert("MISE_AUTO_INSTALL".into(), "false".into());
    let activated_path = std::iter::once(bin.clone())
        .chain(host.search_path.clone())
        .collect::<Vec<_>>();
    env.insert(
        "PATH".into(),
        std::env::join_paths(activated_path)
            .map_err(|_| "invalid_activation_path")?
            .into_string()
            .map_err(|_| "invalid_activation_path")?,
    );
    let probes = programs
        .into_iter()
        .map(|(name, program)| {
            let argv = if name == "flutter" {
                vec!["--version".into(), "--machine".into()]
            } else if name == "go" {
                vec!["version".into()]
            } else {
                vec!["--version".into()]
            };
            (
                name.to_owned(),
                CommandSpec {
                    program,
                    argv,
                    env: env.clone(),
                    cwd: root.clone(),
                },
            )
        })
        .collect();
    let mut external = vec![host.manager.clone()];
    external.extend(host.dependencies.clone());
    Ok(InstallPlan {
        kind,
        frozen: frozen.clone(),
        tool: tool.clone(),
        version: selected.concrete.clone(),
        root,
        payload,
        commands,
        probes,
        external,
        activation_env: env,
        activation_bin: bin,
    })
}
/// The identity a private root is named by: the installer, the tool and the
/// exact version, never the project or the contract that selected it.
fn root_identity(
    kind: AdapterKind,
    concrete: &Version,
    integrity: &[&String],
    tool: &ToolId,
    host: &HostTools,
) -> Digest {
    hash(&(
        kind,
        concrete,
        integrity,
        tool,
        &host.manager,
        &host.dependencies,
        &host.search_path,
        &host.rust_host,
    ))
}
/// Roots of `toolchains` [`receipted_versions`] looks at, at most.
const MAX_RECEIPTED_ROOTS: usize = 512;
/// Bytes of a receipt [`receipted_versions`] reads: its version comes early.
const RECEIPT_HEAD: u64 = 1024;
/// The exact versions of `tool` that the installer `kind` with `host` put
/// under `toolchains` and that have a receipt (spec 22.1), highest first. A
/// root's name binds the installer, the tool and the version, so only the
/// version is read, from the head of the receipt; nothing else is checked
/// here. An attempt that selects one still validates the whole receipt and
/// installs again if it does not hold. Read-only and bounded.
pub fn receipted_versions(
    toolchains: &Path,
    kind: AdapterKind,
    tool: &ToolId,
    host: &HostTools,
) -> Vec<Version> {
    let Ok(entries) = fs::read_dir(toolchains) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for entry in entries.take(MAX_RECEIPTED_ROOTS).flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name.len() != 64 || !name.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        let Some(version) = receipt_version(&entry.path().join("receipt.json")) else {
            continue;
        };
        if root_identity(kind, &version, &[], tool, host).as_str()[7..] == *name {
            found.push(version);
        }
    }
    found.sort_by(|a, b| b.cmp(a));
    found.dedup();
    found
}
/// The `version` field of a receipt, read from its first bytes.
fn receipt_version(path: &Path) -> Option<Version> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    let mut head = Vec::new();
    file.take(RECEIPT_HEAD).read_to_end(&mut head).ok()?;
    let text = String::from_utf8_lossy(&head);
    let rest = text.split_once("\"version\":\"")?.1;
    Version::parse(rest.split_once('"')?.0).ok()
}
/// Whether belt installs the setup tool `name` with cargo (spec 22.1): a
/// `cargo-*` executable whose crate has the same name.
pub fn cargo_installable(name: &str) -> bool {
    name.strip_prefix("cargo-").is_some_and(|rest| {
        !rest.is_empty()
            && name.len() <= 64
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    })
}
/// The install of the setup tool `tool` (spec 22.1, 25.7 (b)):
/// `cargo install --locked --root <root>/payload <tool>` with the job's rust.
/// `host.manager` is that rust's `cargo`, its `rustc` the one dependency, and
/// the toolchain's `bin` the first entry of `host.search_path`. The root is
/// named by the crate and the identities of that `cargo` and `rustc`, so a
/// different rust installs it again. CARGO_HOME and the target directory are
/// inside the root; the user's `~/.cargo` is never written. `rust` is the
/// version of that rust, the version the receipt records.
pub fn cargo_plan(
    frozen: &FrozenToolchains,
    tool: &ToolId,
    rust: &Version,
    state: &Path,
    host: &HostTools,
) -> Result<InstallPlan> {
    if !cargo_installable(tool.as_str()) {
        return Err("manual_required_unsupported_adapter_tool");
    }
    if !clean_absolute(state)
        || host.dependencies.len() != 1
        || host.search_path.is_empty()
        || host.search_path.len() > 32
        || host.search_path.iter().any(|p| !clean_absolute(p))
        || !host.manager.executable
        || !host.dependencies[0].executable
        || host.manager.path.file_name().is_none_or(|n| n != "cargo")
        || host.dependencies[0]
            .path
            .file_name()
            .is_none_or(|n| n != "rustc")
    {
        return Err("invalid_host_tools");
    }
    let identity = hash(&(
        AdapterKind::Cargo,
        tool,
        rust,
        &host.manager,
        &host.dependencies,
        &host.search_path,
    ));
    let root = state.join(&identity.as_str()[7..]);
    let payload = root.join("payload");
    let mut env = BTreeMap::new();
    for (key, sub) in [
        ("HOME", "home"),
        ("XDG_CONFIG_HOME", "config"),
        ("XDG_CACHE_HOME", "cache"),
        ("XDG_DATA_HOME", "data"),
        ("TMPDIR", "tmp"),
        ("CARGO_HOME", "cargo"),
    ] {
        env.insert(key.into(), text(&root.join(sub))?);
    }
    env.insert(
        "CARGO_TARGET_DIR".into(),
        text(&root.join("tmp").join("target"))?,
    );
    env.insert("RUSTC".into(), text(&host.dependencies[0].path)?);
    env.insert(
        "PATH".into(),
        std::env::join_paths(&host.search_path)
            .map_err(|_| "invalid_host_path")?
            .into_string()
            .map_err(|_| "non_utf8_host_path")?,
    );
    env.insert("CI".into(), "1".into());
    let bin = payload.join("bin");
    let commands = vec![CommandSpec {
        program: host.manager.path.clone(),
        argv: vec![
            "install".into(),
            "--locked".into(),
            "--root".into(),
            text(&payload)?,
            tool.as_str().into(),
        ],
        env: env.clone(),
        cwd: root.clone(),
    }];
    let probes = vec![(
        tool.as_str().to_owned(),
        CommandSpec {
            program: bin.join(tool.as_str()),
            argv: vec![],
            env: env.clone(),
            cwd: root.clone(),
        },
    )];
    let mut external = vec![host.manager.clone()];
    external.extend(host.dependencies.clone());
    Ok(InstallPlan {
        kind: AdapterKind::Cargo,
        frozen: frozen.clone(),
        tool: tool.clone(),
        version: rust.clone(),
        root,
        payload,
        commands,
        probes,
        external,
        activation_env: BTreeMap::new(),
        activation_bin: bin,
    })
}
/// The activation with the setup tools belt installed (spec 22.1): each
/// root's `bin` goes first on PATH, and the receipts are part of the
/// installation identity and so of the execution fingerprint.
pub fn with_setup_tools(
    activation: ActivationReceipt,
    tools: &[(&InstallPlan, &InstallationReceipt)],
) -> Result<ActivationReceipt> {
    with_setup_tools_checked(activation, tools, Recheck::Full)
}
/// [`with_setup_tools`] whose receipts are checked as `check` says.
pub fn with_setup_tools_checked(
    mut activation: ActivationReceipt,
    tools: &[(&InstallPlan, &InstallationReceipt)],
    check: Recheck,
) -> Result<ActivationReceipt> {
    if tools.is_empty() {
        return Ok(activation);
    }
    let mut ordered = tools.to_vec();
    ordered.sort_by(|a, b| a.0.tool.cmp(&b.0.tool));
    let mut paths = Vec::new();
    let mut receipts = Vec::new();
    for (plan, receipt) in ordered {
        if plan.kind != AdapterKind::Cargo {
            return Err("activation_contract_mismatch");
        }
        receipt.validate_with(plan, check)?;
        paths.push(plan.activation_bin.clone());
        receipts.push((plan.tool.clone(), receipt.digest()));
    }
    if let Some(path) = activation.environment.get("PATH") {
        paths.extend(std::env::split_paths(path));
    }
    let mut unique = BTreeSet::new();
    paths.retain(|p| unique.insert(p.clone()));
    activation.environment.insert(
        "PATH".into(),
        std::env::join_paths(paths)
            .map_err(|_| "invalid_activation_path")?
            .into_string()
            .map_err(|_| "invalid_activation_path")?,
    );
    activation.installation = hash(&(&activation.installation, &receipts));
    activation.binding_digest = hash(&(
        &activation.base_profile,
        &activation.frozen,
        &activation.setup_policy,
        &activation.installation,
    ));
    activation.execution_fingerprint = hash(&(
        &activation.base_profile,
        &activation.setup_policy,
        &activation.installation,
        &activation.environment,
        &activation.shell,
    ));
    Ok(activation)
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct LinkIdentity {
    path: PathBuf,
    target: PathBuf,
    resolved: FileIdentity,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TreeIdentity {
    files: Vec<FileIdentity>,
    links: Vec<LinkIdentity>,
    directories: Vec<PathBuf>,
}
/// The error of a look at a path of an install: `gone` when the path (or a
/// link it names) is not there any more (removed, or a directory on the way
/// replaced by something else, or a link made to loop), which a task that
/// wrote into the install did; [`UNREADABLE`] for anything else (EIO,
/// EACCES, ENAMETOOLONG, ...), which says nothing about the content and
/// never discards the install.
fn vanished(e: &std::io::Error, gone: &'static str) -> &'static str {
    match e.raw_os_error() {
        Some(libc::ENOENT | libc::ENOTDIR | libc::ELOOP) => gone,
        _ => UNREADABLE,
    }
}
/// A path of an install could not be looked at (not a sign of a change).
pub const UNREADABLE: &str = "installation_tree_unreadable";
/// [`FileIdentity::capture`] found no file at the path (or a link, or a
/// directory on the way replaced): for a file of an install, the path is
/// gone ([`in_tree`] says so); for another file, it is only not there.
pub const IDENTITY_GONE: &str = "identity_gone";
/// The error of [`FileIdentity::capture`] of a file of an install, in the
/// terms of the tree: a path that is gone is a change of the install, a
/// file that could not be opened for another reason is [`UNREADABLE`].
fn in_tree(e: &'static str) -> &'static str {
    match e {
        IDENTITY_GONE => "installation_tree_missing",
        "identity_open" => UNREADABLE,
        e => e,
    }
}
impl TreeIdentity {
    /// What of this identity the rule of `plan` covers now, as compared:
    /// both a receipt and a fresh walk go through it. A receipt written
    /// before Flutter's cache was left out (it lists `bin/cache` and what was
    /// in it) is compared under the rule of today, without being written
    /// again (its digest is part of the execution fingerprint), so the
    /// change of the rule alone is no drift. The cache directory itself is
    /// recorded by a walk (as a directory: [`tree`] refuses anything else
    /// there) but its presence is not compared: Flutter makes it at its first
    /// command, after the receipt or not, and an older receipt may or may not
    /// list it.
    fn covered(&self, plan: &InstallPlan) -> std::borrow::Cow<'_, TreeIdentity> {
        if plan.kind != AdapterKind::Fvm {
            return std::borrow::Cow::Borrowed(self);
        }
        std::borrow::Cow::Owned(TreeIdentity {
            files: self
                .files
                .iter()
                .filter(|f| !plan.uncovered(&f.path))
                .cloned()
                .collect(),
            links: self
                .links
                .iter()
                .filter(|l| !plan.uncovered(&l.path))
                .cloned()
                .collect(),
            directories: self
                .directories
                .iter()
                .filter(|d| !plan.uncovered(d) && !plan.flutter_cache(d))
                .cloned()
                .collect(),
        })
    }
}
/// What a task did to the cache directory of a Flutter SDK when it is not an
/// owned, real directory of the install's device: replaced it with a link,
/// a FIFO or a file, or mounted something there.
const FLUTTER_CACHE_REPLACED: &str = "installation_flutter_cache_replaced";
fn tree(plan: &InstallPlan) -> Result<TreeIdentity> {
    tree_with(plan, false)
}
/// The identity of a file of the tree: with `sealed`, the one remembered
/// for its unchanged key ([`Recheck::Sealed`]); otherwise (or when there is
/// none) a complete hash, remembered for the next sealed check.
fn tree_file(path: &Path, m: &fs::Metadata, sealed: bool) -> Result<FileIdentity> {
    if let Some(identity) = sealed.then(|| recent::lookup_sealed(path, m)).flatten() {
        return Ok(identity);
    }
    let (identity, key) = FileIdentity::capture_keyed(path, MAX_TOTAL, || {}).map_err(in_tree)?;
    if let Some(key) = key {
        recent::remember_sealed(&identity, key);
    }
    Ok(identity)
}
/// [`tree`]; with `sealed`, the files are taken as [`Recheck::Sealed`] says.
fn tree_with(plan: &InstallPlan, sealed: bool) -> Result<TreeIdentity> {
    let mut out = TreeIdentity {
        files: vec![],
        links: vec![],
        directories: vec![],
    };
    let mut pending = vec![plan.payload.clone()];
    if plan.kind == AdapterKind::Corepack {
        pending.push(plan.activation_bin.clone());
    }
    let mut total = 0u64;
    // The device of the install, for Flutter's cache directory.
    let mut device = None;
    while let Some(path) = pending.pop() {
        // Not looked at, not counted: what is in Flutter's own cache.
        if plan.uncovered(&path) {
            continue;
        }
        if out.files.len() + out.links.len() + out.directories.len() >= MAX_FILES {
            return Err("installation_tree_too_large");
        }
        // Gone (or a directory on its way replaced by a file): removed from
        // the install. Any other failure says nothing about the content.
        let m =
            fs::symlink_metadata(&path).map_err(|e| vanished(&e, "installation_tree_missing"))?;
        if path == plan.payload {
            device = Some(m.dev());
        }
        if plan.flutter_cache(&path) {
            // Recorded, not entered: an owned directory of the install's
            // device, whatever Flutter keeps in it.
            if !m.is_dir()
                || m.uid() != rustix::process::geteuid().as_raw()
                || m.mode() & 0o022 != 0
                || Some(m.dev()) != device
            {
                return Err(FLUTTER_CACHE_REPLACED);
            }
            out.directories.push(path);
            continue;
        }
        if m.uid() != rustix::process::geteuid().as_raw()
            || (!m.file_type().is_symlink() && m.mode() & 0o022 != 0)
        {
            return Err("unsafe_installation_owner_or_mode");
        }
        if m.file_type().is_symlink() {
            let target =
                fs::read_link(&path).map_err(|e| vanished(&e, "installation_tree_missing"))?;
            let resolved =
                fs::canonicalize(&path).map_err(|e| vanished(&e, "installation_link_dangling"))?;
            if !(resolved.starts_with(&plan.root)
                || plan.kind == AdapterKind::Corepack
                    && plan.external.iter().any(|f| f.path == resolved))
            {
                return Err("installation_link_escape");
            }
            let target_meta = fs::symlink_metadata(&resolved)
                .map_err(|e| vanished(&e, "installation_tree_missing"))?;
            let identity = tree_file(&resolved, &target_meta, sealed)?;
            total = total
                .checked_add(identity.size)
                .ok_or("installation_tree_too_large")?;
            out.links.push(LinkIdentity {
                path,
                target,
                resolved: identity,
            });
        } else if m.is_dir() {
            out.directories.push(path.clone());
            let gone = |e: std::io::Error| vanished(&e, "installation_tree_missing");
            for entry in fs::read_dir(&path).map_err(gone)? {
                pending.push(entry.map_err(gone)?.path());
                if pending.len() > MAX_FILES {
                    return Err("installation_tree_too_large");
                }
            }
        } else if m.is_file() && m.nlink() == 1 {
            let identity = tree_file(&path, &m, sealed)?;
            total = total
                .checked_add(identity.size)
                .ok_or("installation_tree_too_large")?;
            out.files.push(identity);
        } else {
            return Err("installation_special_or_hardlink");
        }
        if total > MAX_TOTAL {
            return Err("installation_tree_too_large");
        }
    }
    out.files.sort_by(|a, b| a.path.cmp(&b.path));
    out.links.sort_by(|a, b| a.path.cmp(&b.path));
    out.directories.sort();
    Ok(out)
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallationReceipt {
    schema: u32,
    plan: Digest,
    version: Version,
    root: PathBuf,
    tree: TreeIdentity,
    external: Vec<FileIdentity>,
    probe_outputs: BTreeMap<String, Digest>,
}
impl InstallationReceipt {
    pub fn digest(&self) -> Digest {
        hash(self)
    }
    pub fn version(&self) -> &Version {
        &self.version
    }
    pub fn validate(&self, plan: &InstallPlan) -> Result<()> {
        self.validate_with(plan, Recheck::Full)
    }
    /// [`Self::validate`], repeating as much as `check` says.
    pub fn validate_with(&self, plan: &InstallPlan, check: Recheck) -> Result<()> {
        if check == Recheck::Unchanged {
            return if receipt_still(plan, self) {
                Ok(())
            } else {
                Err("installation_receipt_changed")
            };
        }
        owned_dir(&plan.root)?;
        self.validate_contract(plan)?;
        for dep in &self.external {
            dep.validate_with(check)?;
        }
        let now = tree_with(plan, check == Recheck::Sealed && sealable(plan.kind))?;
        if *now.covered(plan) != *self.tree.covered(plan) {
            return Err("installation_tree_drift");
        }
        for (_, probe) in &plan.probes {
            let actual = fs::canonicalize(&probe.program)
                .map_err(|e| vanished(&e, "installed_tool_missing"))?;
            // A probe program in the tree, or a dependency, was hashed just
            // above (and matched the receipt): its identity is taken from
            // there instead of being read once more.
            let hashed = now
                .files
                .iter()
                .chain(now.links.iter().map(|l| &l.resolved))
                .chain(&self.external)
                .find(|f| f.path == actual)
                .cloned();
            let identity = match hashed {
                Some(identity) => identity,
                None if matches!(check, Recheck::Recent | Recheck::Sealed) => {
                    FileIdentity::capture_recent(&actual)?
                }
                None => FileIdentity::capture_remembered(&actual)?,
            };
            if !identity.executable {
                return Err("installed_tool_not_executable");
            }
            if !actual.starts_with(&plan.root) && !plan.external.contains(&identity) {
                return Err("installed_tool_escape");
            }
        }
        Ok(())
    }
    fn validate_contract(&self, plan: &InstallPlan) -> Result<()> {
        if self.schema != 1
            || self.plan != plan.key()
            || self.version != plan.version
            || self.root != plan.root
            || self.external != plan.external
            || self.probe_outputs.len() != plan.probes.len()
            || plan
                .probes
                .iter()
                .any(|(p, _)| !self.probe_outputs.contains_key(p))
        {
            return Err("installation_receipt_mismatch");
        }

        Ok(())
    }
}
fn read_receipt(plan: &InstallPlan, check: Recheck) -> Result<Option<InstallationReceipt>> {
    let receipt = load_receipt(plan)?;
    if let Some(receipt) = &receipt {
        receipt.validate_with(plan, check)?;
    }
    Ok(receipt)
}
/// Whether the receipt in the root of `plan` is still `receipt` (read, not
/// verified again): a consumer that verified an install before it bound the
/// root knows that what it bound is what it verified.
pub fn receipt_still(plan: &InstallPlan, receipt: &InstallationReceipt) -> bool {
    matches!(load_receipt(plan), Ok(Some(now)) if now == *receipt)
}
fn load_receipt(plan: &InstallPlan) -> Result<Option<InstallationReceipt>> {
    let path = plan.root.join("receipt.json");
    let mut file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
        .open(&path)
    {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err("receipt_open"),
    };
    let m = file.metadata().map_err(|_| "receipt_metadata")?;
    if !m.is_file()
        || m.nlink() != 1
        || m.uid() != rustix::process::geteuid().as_raw()
        || m.mode() & 0o077 != 0
        || m.len() > MAX_RECEIPT
    {
        return Err("unsafe_receipt");
    }
    let mut bytes = vec![];
    (&mut file)
        .take(MAX_RECEIPT + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "receipt_read")?;
    if bytes.len() as u64 != m.len() {
        return Err("receipt_changed");
    }
    let receipt: InstallationReceipt =
        serde_json::from_slice(&bytes).map_err(|_| "receipt_invalid")?;
    Ok(Some(receipt))
}
/// Strictly read-only. Does not create state or execute any manager/native probe.
pub fn detect(plan: &InstallPlan) -> Availability {
    detect_with(plan, Recheck::Full)
}
/// [`detect`], verifying the receipt as `check` says ([`Recheck::Sealed`]
/// for the check before a launch).
pub fn detect_with(plan: &InstallPlan, check: Recheck) -> Availability {
    match fs::symlink_metadata(&plan.root) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Availability::Missing,
        Err(_) => return Availability::Unknown("private_root_unreadable"),
        Ok(_) => (),
    }
    if let Err(e) = owned_dir(&plan.root) {
        return Availability::Unknown(e);
    }
    match read_receipt(plan, check) {
        Ok(Some(r)) => Availability::Installed(Box::new(r)),
        Ok(None) => Availability::Unknown(UNRECEIPTED),
        Err(e) => Availability::Unknown(e),
    }
}
fn output_version(name: &str, bytes: &[u8]) -> Result<Version> {
    if bytes.len() > 8192 {
        return Err("probe_output_limit");
    }
    let s = std::str::from_utf8(bytes)
        .map_err(|_| "probe_output_utf8")?
        .trim();
    let value = if name == "flutter" {
        let json: serde_json::Value =
            serde_json::from_str(s).map_err(|_| "flutter_probe_invalid")?;
        return Version::parse(
            json.get("frameworkVersion")
                .and_then(|v| v.as_str())
                .ok_or("flutter_probe_invalid")?,
        )
        .map_err(|_| "probe_version_invalid");
    } else if matches!(name, "rustc" | "cargo" | "python3" | "ruby") {
        let mut words = s.split_whitespace();
        let prefix = words.next().ok_or("probe_version_invalid")?;
        let expected = if name == "python3" { "Python" } else { name };
        if prefix != expected {
            return Err("probe_prefix_invalid");
        }
        words.next().ok_or("probe_version_invalid")?
    } else if name == "go" {
        s.strip_prefix("go version go")
            .and_then(|s| s.split_whitespace().next())
            .ok_or("probe_prefix_invalid")?
    } else {
        s.strip_prefix('v').unwrap_or(s)
    };
    Version::parse(normalize_probe_version(name, value)).map_err(|_| "probe_version_invalid")
}
/// Ruby before 3.2 prints `X.Y.ZpN` (patchlevel suffix) and Go before 1.21 prints
/// `X.Y` for `X.Y.0`; normalize only those two shapes to a strict three-part version.
fn normalize_probe_version(name: &str, value: &str) -> String {
    match name {
        "ruby" => match value.split_once('p') {
            Some((base, level))
                if !level.is_empty()
                    && level.bytes().all(|b| b.is_ascii_digit())
                    && base.split('.').count() == 3 =>
            {
                base.to_owned()
            }
            _ => value.to_owned(),
        },
        "go" if value.split('.').count() == 2
            && value
                .split('.')
                .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit())) =>
        {
            format!("{value}.0")
        }
        _ => value.to_owned(),
    }
}
/// What `detect` answers for a root that holds no receipt: an installer began
/// there and never published. Only an installer under `install.lock` may clear it.
pub const UNRECEIPTED: &str = "installation_incomplete_or_unreceipted";
/// The three ends of an install that the same version would meet again, and
/// that are remembered for a while (`preparation::install_exit`): a command
/// of the manager failed, a probe of what it installed did not answer the
/// version, or something is mounted where an installer wrote.
pub const COMMAND_FAILED: &str = "installation_command_failed";
pub const VERSION_MISMATCH: &str = "installed_version_mismatch";
pub const OTHER_DEVICE: &str = "installation_cleanup_other_device";

/// A managed root, held by descriptors from the check to the last removal:
/// what is done to it afterwards names nothing by path.
struct ManagedRoot {
    /// The toolchain directory of the worker, the parent of every root.
    toolchains: OwnedFd,
    root: OwnedFd,
    /// The name of the root in `toolchains`: a plan identity.
    name: String,
    /// The device of the root. Nothing on another device is entered.
    dev: Dev,
}

fn open_dir_at(dir: impl AsFd, name: impl rustix::path::Arg) -> rustix::io::Result<OwnedFd> {
    openat(
        dir,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
}

/// The open directory is of this user, closed to everybody else, and is what
/// `path` names now.
fn owned_open_dir(fd: impl AsFd, path: &Path) -> Result<Stat> {
    let st = fstat(fd).map_err(|_| "private_directory_missing")?;
    if FileType::from_raw_mode(st.st_mode) != FileType::Directory
        || st.st_uid != rustix::process::geteuid().as_raw()
        || Mode::from_raw_mode(st.st_mode).intersects(Mode::RWXG | Mode::RWXO)
    {
        return Err("unsafe_private_directory");
    }
    let named = rustix::fs::lstat(path).map_err(|_| "private_directory_missing")?;
    if named.st_dev != st.st_dev || named.st_ino != st.st_ino {
        return Err("private_root_misplaced");
    }
    Ok(st)
}

/// The private root of `plan` is where a managed root must be: a directory of
/// this user, not a link, named by a plan identity, directly inside
/// `toolchains` (the toolchain directory the caller expects, itself owned),
/// and reached through no link. The answer holds both directories open.
fn managed_root(plan: &InstallPlan, toolchains: &Path) -> Result<ManagedRoot> {
    let misplaced = "private_root_misplaced";
    let parent = plan.root.parent().ok_or(misplaced)?;
    let name = plan
        .root
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or(misplaced)?;
    if !clean_absolute(&plan.root)
        || parent != toolchains
        || name.len() != 64
        || !name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(misplaced);
    }
    owned_dir(parent)?;
    owned_dir(&plan.root)?;
    if fs::canonicalize(&plan.root).map_err(|_| misplaced)? != plan.root {
        return Err(misplaced);
    }
    let parent_fd = open_dir_at(CWD, parent).map_err(|_| misplaced)?;
    let root = open_dir_at(&parent_fd, name).map_err(|_| misplaced)?;
    let parent_stat = owned_open_dir(&parent_fd, parent)?;
    let stat = owned_open_dir(&root, &plan.root)?;
    if stat.st_dev != parent_stat.st_dev {
        return Err(misplaced);
    }
    Ok(ManagedRoot {
        toolchains: parent_fd,
        root,
        name: name.to_owned(),
        dev: stat.st_dev,
    })
}

/// The names in an open directory.
fn names_in(dir: impl AsFd) -> rustix::io::Result<Vec<CString>> {
    let mut names = Vec::new();
    for entry in Dir::read_from(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if !matches!(name.to_bytes(), b"." | b"..") {
            names.push(name.to_owned());
        }
    }
    Ok(names)
}

/// Remove `name` in the open directory `parent`, and what is below it, by
/// descriptor: nothing is named by a path, so a name that is replaced by a
/// link while this runs is unlinked or refused, never followed.
/// - A link, a file, anything that is not a directory is unlinked as it is.
///   Its mode is never changed: it may be a hard link to something outside.
/// - A directory is opened without following a link. Only its mode is changed
///   (through the descriptor), to enter and empty a sealed one.
/// - A directory on another device than `dev` (a mount) stops the removal
///   with `EXDEV`, before anything in it is touched.
fn remove_at(parent: BorrowedFd<'_>, name: &CStr, dev: Dev) -> rustix::io::Result<()> {
    let st = statat(parent, name, AtFlags::SYMLINK_NOFOLLOW)?;
    if FileType::from_raw_mode(st.st_mode) != FileType::Directory {
        return unlinkat(parent, name, AtFlags::empty());
    }
    let dir = match open_dir_at(parent, name) {
        Ok(dir) => dir,
        // A directory that cannot be read goes only if it is empty.
        Err(Errno::ACCESS) => return unlinkat(parent, name, AtFlags::REMOVEDIR),
        Err(e) => return Err(e),
    };
    let st = fstat(&dir)?;
    if st.st_dev != dev {
        return Err(Errno::XDEV);
    }
    let mode = Mode::from_raw_mode(st.st_mode);
    if !mode.contains(Mode::RWXU) {
        fchmod(&dir, mode | Mode::RWXU)?;
    }
    for entry in names_in(&dir)? {
        remove_at(dir.as_fd(), &entry, dev)?;
    }
    drop(dir);
    unlinkat(parent, name, AtFlags::REMOVEDIR)
}

/// The write bits of everybody.
const WRITE_BITS: Mode = Mode::WUSR.union(Mode::WGRP).union(Mode::WOTH);

/// Whether the installed tree of `kind` is sealed. Flutter's SDK is not: every
/// `flutter` command opens its own `bin/cache/lockfile` for writing (and
/// downloads artifacts there), so a read-only SDK cannot run at all.
fn sealable(kind: AdapterKind) -> bool {
    kind != AdapterKind::Fvm
}

/// Seal the installed tree of `plan`: clear every write bit of each regular
/// file and directory that [`tree`] walks (the payload, and the activation
/// directory of corepack), so that nothing a task runs can write into the
/// install (a Python that cannot write its `__pycache__` skips it). The root
/// keeps its own mode (0700). Only modes change: the tree identity records no
/// write bit, so a sealed tree is still the one its receipt names, and an
/// install made before sealing existed is sealed by its next verification
/// without being treated as drift. Entries without a write bit are not
/// touched, so sealing a sealed tree writes nothing.
///
/// Walked by descriptor and not following links: a link and anything that is
/// not a regular file or a directory is left as it is ([`tree`] refuses what
/// an install must not have), so is a file with another name elsewhere or of
/// another user, and nothing on another device is entered. A directory is
/// sealed after what is in it, so a sealed top directory is a completely
/// sealed tree and is not walked again.
pub fn seal_installation(plan: &InstallPlan) -> Result<()> {
    // Flutter's SDK keeps its owner write bits, but a mode an archive
    // brought with it (group or other write) is still cleared: the tree
    // check refuses it.
    let clear = if sealable(plan.kind) {
        WRITE_BITS
    } else {
        Mode::WGRP.union(Mode::WOTH)
    };
    let mut tops = vec![&plan.payload];
    if plan.kind == AdapterKind::Corepack {
        tops.push(&plan.activation_bin);
    }
    for top in tops {
        let (Some(parent), Some(name)) = (top.parent(), top.file_name()) else {
            return Err("installation_seal");
        };
        let name = CString::new(std::os::unix::ffi::OsStrExt::as_bytes(name))
            .map_err(|_| "installation_seal")?;
        let parent = open_dir_at(CWD, parent).map_err(|_| "installation_seal")?;
        let dev = fstat(&parent).map_err(|_| "installation_seal")?.st_dev;
        // A directory is sealed after everything in it: a top without a
        // write bit was sealed completely, and the steady state costs one
        // look. That holds only when every write bit is cleared: with a
        // smaller `clear` (fvm) a top its own tool made 0755 says nothing
        // about the group-writable files in it.
        let top_stat = statat(&parent, name.as_c_str(), AtFlags::SYMLINK_NOFOLLOW)
            .map_err(|_| "installation_seal")?;
        if clear == WRITE_BITS
            && FileType::from_raw_mode(top_stat.st_mode) == FileType::Directory
            && !Mode::from_raw_mode(top_stat.st_mode).intersects(clear)
        {
            continue;
        }
        seal_at(parent.as_fd(), &name, dev, clear, plan, top).map_err(|_| "installation_seal")?;
    }
    Ok(())
}

/// What [`SEAL_OPENED`] calls with an entry's name.
#[cfg(test)]
pub(crate) type SealHook = Box<dyn FnMut(&CStr)>;

#[cfg(test)]
thread_local! {
    /// Called by [`seal_at`] between the open and the mode change of each
    /// entry (a test swaps the entry's name for a link there).
    pub(crate) static SEAL_OPENED: std::cell::RefCell<Option<SealHook>> =
        const { std::cell::RefCell::new(None) };
}

fn seal_at(
    parent: BorrowedFd<'_>,
    name: &CStr,
    dev: Dev,
    clear: Mode,
    plan: &InstallPlan,
    path: &Path,
) -> rustix::io::Result<()> {
    // What [`tree`] does not look at (Flutter's own cache) is not entered
    // either: it may be on another device and is not part of the install.
    if plan.uncovered(path) {
        return Ok(());
    }
    // Opened without following a link (a FIFO swapped in does not block the
    // open), and every check and the mode change are on that descriptor:
    // nothing is changed by a name, which could be another file by then.
    let fd = match openat(
        parent,
        name,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => fd,
        // A link (or what cannot be opened as a file or directory): left
        // as it is; the tree identity refuses what an install must not have.
        Err(Errno::LOOP | Errno::NXIO | Errno::OPNOTSUPP) => return Ok(()),
        Err(e) => return Err(e),
    };
    let st = fstat(&fd)?;
    #[cfg(test)]
    SEAL_OPENED.with(|hook| {
        if let Some(hook) = hook.borrow_mut().as_mut() {
            hook(name);
        }
    });
    let mode = Mode::from_raw_mode(st.st_mode);
    let mine = st.st_uid == rustix::process::geteuid().as_raw();
    match FileType::from_raw_mode(st.st_mode) {
        FileType::RegularFile => {
            if mode.intersects(clear) && st.st_nlink == 1 && mine && st.st_dev == dev {
                fchmod(&fd, mode.difference(clear))?;
            }
            Ok(())
        }
        FileType::Directory => {
            if st.st_dev != dev {
                return Err(Errno::XDEV);
            }
            // The cache directory itself is sealed (the tree refuses group
            // and other write there), but not what is in it.
            if !plan.flutter_cache(path) {
                for entry in names_in(&fd)? {
                    let child = path.join(
                        <std::ffi::OsStr as std::os::unix::ffi::OsStrExt>::from_bytes(
                            entry.to_bytes(),
                        ),
                    );
                    seal_at(fd.as_fd(), &entry, dev, clear, plan, &child)?;
                }
            }
            if mode.intersects(clear) && mine {
                fchmod(&fd, mode.difference(clear))?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Give the owner write access to the directory `name` in `parent` (not
/// following a link), so that it can be moved to another directory: moving
/// a directory rewrites its `..`, which a sealed one refuses.
fn unseal_dir_at(parent: BorrowedFd<'_>, name: &CStr) -> rustix::io::Result<()> {
    let st = statat(parent, name, AtFlags::SYMLINK_NOFOLLOW)?;
    if FileType::from_raw_mode(st.st_mode) != FileType::Directory
        || Mode::from_raw_mode(st.st_mode).contains(Mode::WUSR)
    {
        return Ok(());
    }
    let dir = open_dir_at(parent, name)?;
    let mode = Mode::from_raw_mode(fstat(&dir)?.st_mode);
    fchmod(&dir, mode | Mode::WUSR)
}

/// The verification errors that say the installed tree is not what its
/// receipt names any more: something changed, added or removed files in
/// it (a task that wrote into the install). Such an install is discarded and
/// installed again. An unreadable or foreign receipt, an unsafe root, a
/// changed version manager, a receipt of another plan, and a path that
/// could not be looked at ([`UNREADABLE`]: EIO, EACCES, ...) are not:
/// those fail the preparation and never clear anything.
pub fn modified_installation(error: &str) -> bool {
    matches!(
        error,
        // A file's content, or the set of names, differs from the receipt.
        "installation_tree_drift"
            // A path walked a moment ago is gone (ENOENT/ENOTDIR/ELOOP).
            | "installation_tree_missing"
            // A special file or a second name of a file was added.
            | "installation_special_or_hardlink"
            // Flutter's cache directory was replaced by a link, a FIFO, ...
            | FLUTTER_CACHE_REPLACED
            // A link's target was removed, or a link was added or changed
            // to point outside the root.
            | "installation_link_dangling"
            | "installation_link_escape"
            // A mode was changed (made writable by the group or others).
            | "unsafe_installation_owner_or_mode"
            // A probed program was removed or lost its execute bit.
            | "installed_tool_missing"
            | "installed_tool_not_executable"
    )
}

/// What the name of every trash directory of the root `root` begins with.
/// A trash directory is beside its root.
fn trash_prefix(root: &str) -> String {
    format!(".trash-{root}-")
}

/// The root a trash directory name belongs to.
fn trash_owner(name: &str) -> Option<&str> {
    let rest = name.strip_prefix(".trash-")?;
    let (root, unique) = rest.split_at_checked(64)?;
    (root.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        && unique.len() > 1
        && unique.starts_with('-'))
    .then_some(root)
}

/// Remove the trash directories earlier clears of this root left. The caller
/// holds the `install.lock` of the root, so nobody fills one now. What cannot
/// be removed stays for the next time; the root itself is not concerned.
fn sweep_own_trash(toolchains: BorrowedFd<'_>, root: &str, dev: Dev) {
    let prefix = trash_prefix(root);
    for name in names_in(toolchains).unwrap_or_default() {
        if name.to_bytes().starts_with(prefix.as_bytes()) {
            let _ = remove_at(toolchains, &name, dev);
        }
    }
}

/// Take away what an installer that never published a receipt left in the
/// root. The caller holds `install.lock` exclusively and has seen that there
/// is no receipt.
/// - A receipt that is there after all stops it before anything moves.
/// - Every entry but the lock file (its inode is the exclusion) is first
///   renamed into a new trash directory beside the root. A rename that fails
///   is the failure, and nothing is removed. A writer that outlived its
///   installer keeps writing into the trash, not into the new install.
/// - Then the trash is removed by descriptor (`remove_at`). The root is empty
///   by then, so a trash that cannot be removed (a writer still fills it, a
///   directory in it cannot be read) is left for the next clear or the next
///   start of the worker and the install goes on. Only a directory on
///   another device is the failure: something is mounted where an installer
///   wrote, and that is for a person to look at.
fn clear_unreceipted(managed: &ManagedRoot) -> Result<()> {
    let toolchains = managed.toolchains.as_fd();
    sweep_own_trash(toolchains, &managed.name, managed.dev);
    let mut entries = names_in(&managed.root).map_err(|_| "install_directory_read")?;
    if entries
        .iter()
        .any(|name| name.to_bytes() == b"receipt.json")
    {
        return Err("installation_receipt_present");
    }
    entries.retain(|name| name.to_bytes() != b"install.lock");
    if entries.is_empty() {
        return Ok(());
    }
    let failed = |_| "installation_partial_cleanup";
    let other_device = |e| match e {
        Errno::XDEV => OTHER_DEVICE,
        _ => "installation_partial_cleanup",
    };
    let trash = format!("{}{}", trash_prefix(&managed.name), ulid::Ulid::new());
    mkdirat(toolchains, &trash, Mode::RWXU).map_err(failed)?;
    let trash_fd = open_dir_at(toolchains, &trash).map_err(failed)?;
    for name in &entries {
        // A sealed install (a crash between sealing and the receipt):
        // its directories are moved only once writable again.
        // One that cannot be opened is left to the rename to refuse.
        let _ = unseal_dir_at(managed.root.as_fd(), name);
        renameat(&managed.root, name, &trash_fd, name).map_err(other_device)?;
    }
    drop(trash_fd);
    let trash = CString::new(trash).map_err(|_| "installation_partial_cleanup")?;
    match remove_at(toolchains, &trash, managed.dev) {
        Err(e @ Errno::XDEV) => Err(other_device(e)),
        Ok(()) | Err(_) => Ok(()),
    }
}

/// Remove the trash directories that clears left in `toolchains` (an
/// installer died between the rename and the removal). For the start of the
/// worker. The trash of a root is removed only while holding that root's
/// `install.lock`, taken without waiting: an installer that works there now
/// is left alone, and so is its trash. Nothing here is an error.
pub fn sweep_trash(toolchains: &Path) {
    let Ok(dir) = open_dir_at(CWD, toolchains) else {
        return;
    };
    let Ok(stat) = owned_open_dir(&dir, toolchains) else {
        return;
    };
    for name in names_in(&dir).unwrap_or_default() {
        let Some(root) = name.to_str().ok().and_then(trash_owner) else {
            continue;
        };
        let lock = match open_dir_at(&dir, root) {
            Ok(root) => match existing_lock(&root) {
                Some(lock) => match crate::platform::flock::HeldLock::try_lock(lock) {
                    Ok(held) => Some(held),
                    Err(_) => continue,
                },
                None => continue,
            },
            // No root: no installer can be clearing it.
            Err(Errno::NOENT) => None,
            Err(_) => continue,
        };
        let _ = remove_at(dir.as_fd(), &name, stat.st_dev);
        drop(lock);
    }
}

/// Spec 25.7 (b): remove the root `name` of `toolchains`, whose removal the
/// caller has claimed in the worker DB (nothing references it, and no bind
/// or builder starts on it while it is `evicting`). Its `install.lock` is
/// taken without waiting (an installer of a version that records no
/// reference may still work there: then nothing moves), the root is renamed
/// into a trash directory beside it (22.2) and the trash is removed by
/// descriptor. A root that is not there (or that is gone by the rename) is
/// already removed. A trash that cannot be removed now is left to
/// [`sweep_trash`].
///
/// `still_claimed` is asked with the lock held, right before the rename:
/// whether the claim the caller read is still the one in the worker DB. The
/// root is renamed only when it is ([`STALE_CLAIM`] otherwise): a remover
/// that comes after the root was removed, installed again and claimed again
/// leaves the new install alone (its installer's lock is free by then).
///
/// `Ok(true)` when this call renamed the root away, `Ok(false)` when it was
/// not there (removed already, by another).
pub fn evict_root(
    toolchains: &Path,
    name: &str,
    still_claimed: impl FnOnce() -> bool,
) -> Result<bool> {
    if name.len() != 64 || !name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return Err("private_root_misplaced");
    }
    let dir = match open_dir_at(CWD, toolchains) {
        Ok(dir) => dir,
        Err(Errno::NOENT) => return Ok(false),
        Err(_) => return Err("private_directory_missing"),
    };
    let stat = owned_open_dir(&dir, toolchains)?;
    let root = match open_dir_at(&dir, name) {
        Ok(root) => root,
        Err(Errno::NOENT) => return Ok(false),
        Err(_) => return Err("private_root_misplaced"),
    };
    let root_stat = owned_open_dir(&root, &toolchains.join(name))?;
    if root_stat.st_dev != stat.st_dev {
        return Err(OTHER_DEVICE);
    }
    let lock = match existing_lock(&root) {
        Some(lock) => lock,
        None => open_lock(&root)?,
    };
    let lock = crate::platform::flock::HeldLock::try_lock(lock).map_err(|_| "install_lock_busy")?;
    if !still_claimed() {
        return Err(STALE_CLAIM);
    }
    let trash = format!("{}{}", trash_prefix(name), ulid::Ulid::new());
    match renameat(&dir, name, &dir, trash.as_str()) {
        Ok(()) => {}
        // Gone since it was opened: removed already.
        Err(Errno::NOENT) => return Ok(false),
        Err(_) => return Err("root_evict_rename"),
    }
    drop(root);
    drop(lock);
    let trash = CString::new(trash).map_err(|_| "root_evict_rename")?;
    let _ = remove_at(dir.as_fd(), &trash, stat.st_dev);
    Ok(true)
}

/// The claim of a removal is not the one the remover read any more.
pub const STALE_CLAIM: &str = "root_claim_stale";

/// Whether an installer holds the `install.lock` of the root `name` now
/// (a root without one is not being installed into).
pub fn root_install_busy(toolchains: &Path, name: &str) -> bool {
    let Ok(dir) = open_dir_at(CWD, toolchains) else {
        return false;
    };
    let Ok(root) = open_dir_at(&dir, name) else {
        return false;
    };
    existing_lock(&root)
        .is_some_and(|lock| crate::platform::flock::HeldLock::try_lock(lock).is_err())
}

/// The bytes of the files below `root`, not following links and not
/// entering another device. For the size limit of the roots.
pub fn root_bytes(root: &Path) -> std::io::Result<u64> {
    fn walk(dir: &Path, dev: u64, total: &mut u64) -> std::io::Result<()> {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let meta = fs::symlink_metadata(entry.path())?;
            if meta.is_dir() {
                if meta.dev() == dev {
                    walk(&entry.path(), dev, total)?;
                }
            } else {
                *total = total.saturating_add(meta.len());
            }
        }
        Ok(())
    }
    let dev = fs::symlink_metadata(root)?.dev();
    let mut total = 0;
    walk(root, dev, &mut total)?;
    Ok(total)
}

/// The publication lock of an open root is a private regular file of this
/// user with one name.
fn checked_lock(lock: File) -> Result<File> {
    let m = lock.metadata().map_err(|_| "install_lock_metadata")?;
    if !m.is_file()
        || m.nlink() != 1
        || m.uid() != rustix::process::geteuid().as_raw()
        || m.mode() & 0o077 != 0
    {
        return Err("unsafe_install_lock");
    }
    Ok(lock)
}
const LOCK_FLAGS: OFlags = OFlags::RDWR
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC)
    .union(OFlags::NONBLOCK);

/// Open (or create) the publication lock of an open root.
fn open_lock(root: impl AsFd) -> Result<File> {
    let fd = openat(
        root,
        "install.lock",
        LOCK_FLAGS | OFlags::CREATE,
        Mode::RUSR | Mode::WUSR,
    )
    .map_err(|_| "install_lock_open")?;
    checked_lock(File::from(fd))
}

/// The publication lock of an open root, if it has one. Nothing is created.
fn existing_lock(root: impl AsFd) -> Option<File> {
    let fd = openat(root, "install.lock", LOCK_FLAGS, Mode::empty()).ok()?;
    checked_lock(File::from(fd)).ok()
}

/// The prefix of the variables only the install of `kind` needs.
fn install_only_prefix(kind: AdapterKind) -> Option<&'static str> {
    match kind {
        AdapterKind::Mise => Some("MISE_"),
        AdapterKind::Nodenv => Some("NODENV_"),
        AdapterKind::Fvm => Some("FVM_"),
        AdapterKind::Rustup | AdapterKind::Cargo | AdapterKind::Corepack => None,
    }
}

/// Explicit install only. `toolchains` is the toolchain directory of the
/// worker: a plan whose root is not directly inside it is refused before
/// anything is made. The publication lock is not a scheduler or setup
/// singleflight: it says whether another installer works in this root. While
/// one does, this one waits and removes nothing. Holding the lock, a root
/// with a receipt is the answer as it is; a root without one (an installer
/// failed or was stopped) is cleared and installed again, never reused.
pub fn install_admitted(
    plan: &InstallPlan,
    toolchains: &Path,
    executor: &mut impl AdmittedExecutor,
) -> Result<InstallationReceipt> {
    for external in &plan.external {
        external.validate()?;
    }
    if plan.root.parent() != Some(toolchains) {
        return Err("private_root_misplaced");
    }
    mkdir(&plan.root)?;
    let managed = managed_root(plan, toolchains)?;
    let lock = open_lock(&managed.root)?;
    loop {
        match lock.lock() {
            Ok(()) => break,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => (),
            Err(_) => return Err("install_lock_wait"),
        }
    }
    let lock = crate::platform::flock::HeldLock::new(lock);
    let receipt = install_holding(plan, &managed, executor)?;
    drop(lock);
    Ok(receipt)
}
/// The install itself. The caller holds `install.lock` of the root.
fn install_holding(
    plan: &InstallPlan,
    managed: &ManagedRoot,
    executor: &mut impl AdmittedExecutor,
) -> Result<InstallationReceipt> {
    // A receipt that is there but cannot be trusted is an error here: such a
    // root is never cleared.
    if let Some(receipt) = read_receipt(plan, Recheck::Full)? {
        return Ok(receipt);
    }
    clear_unreceipted(managed)?;
    for sub in [
        "home",
        "config",
        "cache",
        "data",
        "tmp",
        "cargo",
        "mise-data",
        "bin",
    ] {
        mkdir(&plan.root.join(sub))?;
    }
    for command in &plan.commands {
        let out = match executor.execute(command) {
            Ok(out) if out.success => out,
            failed => {
                if plan.kind == AdapterKind::Cargo {
                    // A failed build leaves no registry or target behind.
                    for sub in ["cargo", "tmp"] {
                        let _ = fs::remove_dir_all(plan.root.join(sub));
                    }
                }
                failed?;
                return Err(COMMAND_FAILED);
            }
        };
        if out.stdout.len() > 8192 {
            return Err("installer_output_limit");
        }
    }
    if plan.kind == AdapterKind::Cargo {
        // Only the installed executables stay: the registry, the sources
        // and the build directory are not part of the root (spec 25.7 (b)).
        for sub in ["cargo", "tmp"] {
            let dir = plan.root.join(sub);
            fs::remove_dir_all(&dir).map_err(|_| "cargo_build_cleanup")?;
            mkdir(&dir)?;
        }
    }
    let mut probe_outputs = BTreeMap::new();
    for (name, command) in &plan.probes {
        if plan.kind == AdapterKind::Cargo {
            // A cargo subcommand has no common version flag: the receipt
            // stands on the executable's identity in the tree.
            probe_outputs.insert(name.clone(), Digest::of_bytes(b""));
            continue;
        }
        let out = executor.execute(command)?;
        if !out.success || output_version(name, &out.stdout)? != plan.version {
            return Err(VERSION_MISMATCH);
        }
        probe_outputs.insert(name.clone(), Digest::of_bytes(&out.stdout));
    }
    // Sealed after the probes ran the tool and before the tree identity is
    // taken: an archive's own modes (python-build-standalone ships group
    // writable files) would otherwise fail the tree check, which refuses
    // group and other write. Sealing changes no recorded identity: the
    // identity records no mode (`FileIdentity` has none; see the test
    // `an_install_made_before_sealing_is_sealed_without_being_drift`), so the
    // receipt taken after sealing is the one an unsealed tree would give.
    seal_installation(plan)?;
    let receipt = InstallationReceipt {
        schema: 1,
        plan: plan.key(),
        version: plan.version.clone(),
        root: plan.root.clone(),
        tree: tree(plan)?,
        external: plan.external.clone(),
        probe_outputs,
    };
    receipt.validate(plan)?;
    let bytes = serde_json::to_vec(&receipt).map_err(|_| "receipt_encode")?;
    if bytes.len() as u64 > MAX_RECEIPT {
        return Err("receipt_too_large");
    }
    let temporary = plan.root.join("receipt.pending");
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(&temporary)
        .map_err(|_| "receipt_create")?;
    f.write_all(&bytes)
        .and_then(|_| f.sync_all())
        .map_err(|_| "receipt_write")?;
    fs::rename(temporary, plan.root.join("receipt.json")).map_err(|_| "receipt_publish")?;
    File::open(&plan.root)
        .and_then(|f| f.sync_all())
        .map_err(|_| "receipt_directory_sync")?;
    Ok(receipt)
}
/// Internal worker activation, never a TaskSpec PATH override.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivationReceipt {
    pub base_profile: Digest,
    pub frozen: Digest,
    pub setup_policy: Digest,
    pub installation: Digest,
    pub environment: BTreeMap<String, String>,
    pub shell: FileIdentity,
    /// Source/contract binding, separate from actual environment identity.
    pub binding_digest: Digest,
    pub execution_fingerprint: Digest,
    /// The receipt (identity) of each activated tool, by canonical name:
    /// what `installation` is made of, kept apart so that a preparation
    /// cache can be keyed by the tools its preset uses alone. Empty for an
    /// activation recorded before it existed.
    #[serde(default)]
    pub tools: BTreeMap<String, Digest>,
}
impl ActivationReceipt {
    /// Whether this activation, built now, is the one `recorded` earlier.
    /// A record written before `tools` existed has none; it is compared
    /// without them, and every other field stays compared as it is.
    pub fn matches_recorded(&self, recorded: &Self) -> bool {
        if recorded.tools.is_empty() && !self.tools.is_empty() {
            let mut current = self.clone();
            current.tools.clear();
            return current == *recorded;
        }
        self == recorded
    }
}
pub fn activate(
    plan: &InstallPlan,
    receipt: &InstallationReceipt,
    base_profile: Digest,
    base_env: &BTreeMap<String, String>,
    setup_policy: Digest,
    shell: &FileIdentity,
) -> Result<ActivationReceipt> {
    if plan.frozen.selections.len() != 1 || !plan.frozen.baseline.is_empty() {
        return Err("complete_activation_set_required");
    }
    activate_set(
        &plan.frozen,
        &[(plan, receipt)],
        base_profile,
        &BTreeMap::new(),
        base_env,
        setup_policy,
        shell,
    )
}
/// Complete activation preserves operator consumer HOME/XDG/TMP and isolates
/// manager roots only. No submitted command env can choose these overrides.
#[allow(clippy::too_many_arguments)]
pub fn activate_set(
    frozen: &FrozenToolchains,
    installed: &[(&InstallPlan, &InstallationReceipt)],
    base_profile: Digest,
    base_observations: &BTreeMap<ToolId, super::versions::VersionObservation>,
    base_env: &BTreeMap<String, String>,
    setup_policy: Digest,
    shell: &FileIdentity,
) -> Result<ActivationReceipt> {
    activate_with_native(
        frozen,
        installed,
        &[],
        base_profile,
        base_observations,
        base_env,
        setup_policy,
        shell,
    )
}
/// `activate_set` for a contract some of whose selections the profile's own
/// tools serve. A native tool adds no private path: the attempt uses the one
/// on the profile path, and its observed identity stands where an
/// installation receipt would.
#[allow(clippy::too_many_arguments)]
pub fn activate_with_native(
    frozen: &FrozenToolchains,
    installed: &[(&InstallPlan, &InstallationReceipt)],
    native: &[super::contract::NativeTool],
    base_profile: Digest,
    base_observations: &BTreeMap<ToolId, super::versions::VersionObservation>,
    base_env: &BTreeMap<String, String>,
    setup_policy: Digest,
    shell: &FileIdentity,
) -> Result<ActivationReceipt> {
    compose_activation(
        frozen,
        installed,
        native,
        base_profile,
        base_observations,
        base_env,
        setup_policy,
        shell,
        || shell.validate(),
        |plan, receipt| receipt.validate(plan),
    )
}
/// [`activate_with_native`] whose receipts are checked as `check` says:
/// [`Recheck::Unchanged`] for receipts `detect` returned a moment ago,
/// [`Recheck::Recent`] for ones a complete verification returned before.
#[allow(clippy::too_many_arguments)]
pub fn activate_with_native_checked(
    frozen: &FrozenToolchains,
    installed: &[(&InstallPlan, &InstallationReceipt)],
    native: &[super::contract::NativeTool],
    base_profile: Digest,
    base_observations: &BTreeMap<ToolId, super::versions::VersionObservation>,
    base_env: &BTreeMap<String, String>,
    setup_policy: Digest,
    shell: &FileIdentity,
    check: Recheck,
) -> Result<ActivationReceipt> {
    compose_activation(
        frozen,
        installed,
        native,
        base_profile,
        base_observations,
        base_env,
        setup_policy,
        shell,
        || shell.validate(),
        |plan, receipt| receipt.validate_with(plan, check),
    )
}
/// The names a native tool is started by: the profile probes that stand for
/// it (`rust` is `rustc` and `cargo`), or its own name.
fn native_programs(tool: &ToolId) -> Vec<&str> {
    let probes: Vec<&str> = super::capability::TOOLS
        .iter()
        .copied()
        .filter(|name| super::contract::canonical_tool(name) == tool.as_str())
        .map(|name| if name == "xcode" { "xcodebuild" } else { name })
        .collect();
    if probes.is_empty() {
        vec![tool.as_str()]
    } else {
        probes
    }
}
/// Why the activated path would start a native tool from a managed install
/// instead of the one the profile measured: a managed directory, all of which
/// go before the profile path, holds a program of that name (the `npm` next
/// to a managed `node`, the `dart` next to a managed `flutter`). `None` when
/// every native tool resolves to what was measured. Reads file metadata only.
pub fn shadowed_native(
    native: &[super::contract::NativeTool],
    managed: &[&InstallPlan],
) -> Option<String> {
    native.iter().find_map(|tool| {
        native_programs(&tool.tool).into_iter().find_map(|program| {
            managed
                .iter()
                .find(|plan| {
                    fs::metadata(plan.activation_bin.join(program))
                        .is_ok_and(|m| m.is_file() && m.mode() & 0o111 != 0)
                })
                .map(|plan| {
                    format!(
                        "native {} {} is not what would run: the managed {} install has its own {program}",
                        tool.tool.as_str(),
                        tool.version,
                        plan.tool.as_str(),
                    )
                })
        })
    })
}
#[allow(clippy::too_many_arguments)]
fn compose_activation(
    frozen: &FrozenToolchains,
    installed: &[(&InstallPlan, &InstallationReceipt)],
    native: &[super::contract::NativeTool],
    base_profile: Digest,
    base_observations: &BTreeMap<ToolId, super::versions::VersionObservation>,
    base_env: &BTreeMap<String, String>,
    setup_policy: Digest,
    shell: &FileIdentity,
    validate_shell: impl FnOnce() -> Result<()>,
    validate_receipt: impl Fn(&InstallPlan, &InstallationReceipt) -> Result<()>,
) -> Result<ActivationReceipt> {
    use super::versions::{Match, MatchPolicy, VersionObservation};
    if !frozen.is_resolved()
        || installed.len() + native.len() != frozen.selections.len()
        || installed.len() > 256
    {
        return Err("complete_activation_set_required");
    }
    if !base_env
        .get("HOME")
        .is_some_and(|p| clean_absolute(Path::new(p)))
        || !base_env.contains_key("PATH")
    {
        return Err("invalid_base_environment");
    }
    for b in &frozen.baseline {
        if frozen.policy.compare(
            &b.version,
            base_observations
                .get(&b.tool)
                .unwrap_or(&VersionObservation::Unknown),
        ) != Match::Match
        {
            return Err("activation_baseline_mismatch");
        }
    }
    validate_shell()?;
    if !shell.executable {
        return Err("activation_shell_not_executable");
    }
    let mut environment = base_env.clone();
    let mut paths = vec![];
    let mut overrides = BTreeMap::new();
    let mut tools = BTreeSet::new();
    let mut receipts = vec![];
    let mut ordered = installed.to_vec();
    ordered.sort_by(|a, b| a.0.tool.cmp(&b.0.tool));
    for (plan, receipt) in ordered {
        if plan.frozen != *frozen || !tools.insert(plan.tool.clone()) {
            return Err("activation_contract_mismatch");
        }
        validate_receipt(plan, receipt)?;
        if MatchPolicy::Exact.compare(
            &VersionObservation::Known(plan.version.clone()),
            &VersionObservation::Known(receipt.version.clone()),
        ) != Match::Match
        {
            return Err("activation_version_mismatch");
        }
        paths.push(plan.activation_bin.clone());
        for (key, value) in &plan.activation_env {
            // Every XDG_* variable stays the worker's: XDG_STATE_HOME and
            // XDG_CONFIG_HOME decide which task-traffic-controller scope a
            // nested CLI uses.
            if matches!(key.as_str(), "PATH" | "HOME" | "TMPDIR" | "CI") || key.starts_with("XDG_")
            {
                continue;
            }
            // The mise, nodenv and fvm installs leave a plain tree whose
            // programs need none of the variables that steered the install
            // (a private data directory, root or cache, no config, no
            // auto-install). Carried into the activation they make the
            // user's own shim of the same manager, which runs the project's
            // other tools (node), look in the private directory and find
            // nothing.
            if install_only_prefix(plan.kind).is_some_and(|p| key.starts_with(p)) {
                continue;
            }
            if let Some(previous) = overrides.insert(key.clone(), value.clone()) {
                if previous != *value {
                    return Err("conflicting_activation_environment");
                }
            }
        }
        receipts.push((plan.tool.clone(), receipt.digest()));
    }
    for tool in native {
        // The profile has to report the selected version at this moment too.
        let selected = frozen
            .selections
            .iter()
            .find(|s| s.tool == tool.tool)
            .is_some_and(|s| s.concrete == tool.version);
        // A rustup toolchain was matched to the selection by its own probe;
        // a tool on the profile path must still report it.
        if !selected
            || !tools.insert(tool.tool.clone())
            || tool.rustup.is_none()
                && tool.bin.is_none()
                && MatchPolicy::Exact.compare(
                    &VersionObservation::Known(tool.version.clone()),
                    base_observations
                        .get(&tool.tool)
                        .unwrap_or(&VersionObservation::Unknown),
                ) != Match::Match
        {
            return Err("activation_native_mismatch");
        }
        if let Some(bin) = &tool.bin {
            if !clean_absolute(bin) {
                return Err("activation_native_mismatch");
            }
            paths.push(bin.clone());
        }
        if let Some((bin, name)) = &tool.rustup {
            if !clean_absolute(bin) {
                return Err("activation_native_mismatch");
            }
            paths.push(bin.clone());
            if let Some(previous) = overrides.insert("RUSTUP_TOOLCHAIN".into(), name.clone()) {
                if previous != *name {
                    return Err("conflicting_activation_environment");
                }
            }
        }
        receipts.push((tool.tool.clone(), tool.identity.clone()));
    }
    // The probe measured a native tool on the base path; every managed
    // directory goes before that path.
    let managed: Vec<_> = installed.iter().map(|(plan, _)| *plan).collect();
    if shadowed_native(native, &managed).is_some() {
        return Err("activation_native_mismatch");
    }
    if frozen.selections.iter().any(|s| !tools.contains(&s.tool)) {
        return Err("complete_activation_set_required");
    }
    if let Some(path) = base_env.get("PATH") {
        for p in std::env::split_paths(path) {
            if !clean_absolute(&p) {
                return Err("invalid_base_path");
            }
            paths.push(p);
        }
    }
    let mut unique = BTreeSet::new();
    paths.retain(|p| unique.insert(p.clone()));
    environment.extend(overrides);
    environment.insert(
        "PATH".into(),
        std::env::join_paths(paths)
            .map_err(|_| "invalid_activation_path")?
            .into_string()
            .map_err(|_| "invalid_activation_path")?,
    );
    receipts.sort_by(|a, b| a.0.cmp(&b.0));
    let installation = hash(&receipts);
    let tools = receipts
        .iter()
        .map(|(tool, id)| (tool.as_str().to_string(), id.clone()))
        .collect();
    let frozen = frozen.digest();
    let binding_digest = hash(&(&base_profile, &frozen, &setup_policy, &installation));
    let execution_fingerprint = hash(&(
        &base_profile,
        &setup_policy,
        &installation,
        &environment,
        shell,
    ));
    Ok(ActivationReceipt {
        base_profile,
        frozen,
        setup_policy,
        installation,
        environment,
        shell: shell.clone(),
        binding_digest,
        execution_fingerprint,
        tools,
    })
}
#[cfg(test)]
mod tests;
