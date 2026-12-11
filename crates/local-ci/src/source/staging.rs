//! Staged publication of a capture (opt-in).
//!
//! The default entry points ([`capture_source`](super::capture_source),
//! [`capture_directory`](super::capture_directory)) write each object
//! straight into the shared store while they read, before they know the input
//! held still. A caller that has to account for every file a capture creates
//! (to own it, or to remove it after a crash) cannot, with those: an attempt
//! that turns out unstable leaves its objects, and a caller killed between the
//! return and its own bookkeeping does not know which objects the capture
//! made.
//!
//! The staged entry points ([`capture_source_staged`](super::capture_source_staged),
//! [`capture_directory_staged`](super::capture_directory_staged)) write every
//! new file of the store (objects, secret bundle, manifest, and the temporary
//! files that go under the store's `tmp/` otherwise) under a directory the
//! caller names, on the store's file system. Nothing enters the store until
//! the capture is stable and the manifest sealed; then the caller's
//! `before_install` hook sees the full list of what is about to be installed
//! (once), and each file is installed without replacing anything.
//!
//! One scratch directory serves one capture at a time: the staged names are
//! content-derived and a capture clears what it staged, so two captures in
//! the same directory would remove each other's files. A capture holds an
//! exclusive `flock` on the scratch directory itself while it runs (nothing is
//! created for it, and it is released when the process ends, killed or not);
//! a second capture in a directory that is in use is refused.
//!
//! Out of scope: the private Git repository under `git/<key>.git` (objects and
//! refs) is written as before; it has a life cycle of its own. So is a secret
//! bundle at the path of `CaptureOptions::secret_bundle`: the caller named
//! that path, so it already knows it, and it is written before
//! `before_install` (a caller that is killed removes that path, which
//! `save_new` guaranteed did not exist; see `CaptureOptions::secret_bundle`).

use super::store::{write_atomic, ObjectStore};
use super::SourceError;
use anyhow::{bail, Context, Result};
use fs2::FileExt;
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

#[cfg(test)]
thread_local! {
    /// How many staged files this thread synced (a test seam).
    static FILE_SYNCS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many existing objects this thread read whole (a test seam).
    static OBJECT_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The caller's hook, see [`Staging::before_install`].
pub type BeforeInstall = Arc<dyn Fn(&[Intent]) -> Result<()> + Send + Sync>;

/// What the caller supplies to make a capture staged.
#[derive(Clone)]
pub struct Staging {
    /// An existing directory on the file system of the store. Local-ci makes
    /// `objects/`, `manifests/`, `secrets/` and `tmp/` in it and removes the
    /// files it staged; the directory itself is the caller's. It serves one
    /// capture at a time: a capture holds an exclusive `flock` on it while it
    /// runs, and a second one in the same directory is refused.
    pub scratch_dir: PathBuf,
    /// Called once, after the capture is stable and the manifest sealed, with
    /// everything that is about to be installed in the store. An error stops
    /// the capture: nothing is installed and the staged files are removed.
    pub before_install: BeforeInstall,
    /// Whether the staged files and the directories of the install are
    /// synced to disk (the default for a store that outlives the process).
    /// `false` is for a store that is thrown away with the process, such as
    /// a plan draft: nothing there has to survive a crash, and a sync per
    /// object costs milliseconds each (a full flush on macOS), which adds
    /// up to minutes for a large source.
    pub durable: bool,
}

impl std::fmt::Debug for Staging {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Staging")
            .field("scratch_dir", &self.scratch_dir)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntentKind {
    /// `objects/<aa>/<hash>`
    Object { hash: String, size: u64 },
    /// `manifests/<source_id>.json`; `digest` is its `manifest_digest`. A
    /// capture with submodules has one per submodule too.
    Manifest { source_id: String, digest: String },
    /// `secrets/<source_id>.json`, only when the bundle goes to the store
    /// (not when `CaptureOptions::secret_bundle` names a path).
    SecretBundle { source_id: String },
}

/// One file that is about to be installed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Intent {
    pub kind: IntentKind,
    /// Where it is now, under the scratch directory.
    pub staged: PathBuf,
    /// Where it will be in the store.
    pub destination: PathBuf,
}

/// The result of a staged capture.
#[derive(Debug, Clone)]
pub struct StagedSnapshot {
    pub snapshot: super::SourceSnapshot,
    /// Destinations this capture created: the content was not there.
    pub installed: Vec<PathBuf>,
    /// Destinations that were there already, with the same content (checked
    /// in full); the staged copy was dropped. They are not this capture's to
    /// remove.
    pub reused: Vec<PathBuf>,
}

/// An install that stopped part-way. It is attached as context to the error
/// of the install (`err.downcast_ref::<StagedInstallError>()`; the error
/// underneath, such as [`SourceError::Corrupt`], can be downcast as well).
///
/// What was installed is not undone: another capture may be using those files
/// already, and they are the content they say they are. The caller learns what
/// this capture created (`installed`, to account for or remove) and what was
/// there already (`reused`, not its to remove); the files that were not
/// reached are not in the store and the staged ones are removed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedInstallError {
    /// Destinations this capture created before the failure.
    pub installed: Vec<PathBuf>,
    /// Destinations that were there already, with the same content.
    pub reused: Vec<PathBuf>,
}

impl std::fmt::Display for StagedInstallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the install stopped part-way: {} file(s) installed (kept), {} reused",
            self.installed.len(),
            self.reused.len()
        )
    }
}

impl std::error::Error for StagedInstallError {}

/// One step of an install, for a test that checks their order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Step {
    /// A staged file that was not synced when it was staged, synced now.
    SyncFile(PathBuf),
    Link(PathBuf),
    SyncDir(PathBuf),
}

#[derive(Debug)]
enum Item {
    Object {
        hash: String,
        size: u64,
        path: PathBuf,
    },
    Manifest {
        source_id: String,
        digest: String,
        path: PathBuf,
    },
    Secret {
        source_id: String,
        path: PathBuf,
    },
}

impl Item {
    fn path(&self) -> &Path {
        match self {
            Item::Object { path, .. } | Item::Manifest { path, .. } | Item::Secret { path, .. } => {
                path
            }
        }
    }
}

#[derive(Debug, Default)]
struct State {
    items: Vec<Item>,
    objects: HashMap<String, PathBuf>,
    /// The staged objects that were not synced, because the store had them
    /// when they were staged (a durable stage only): the install syncs one
    /// before it links it, should the store no longer have it then.
    unsynced: HashSet<PathBuf>,
}

#[derive(Debug)]
pub(crate) struct Stager {
    scratch: PathBuf,
    /// The root of the store, to see whether it has an object already.
    store_root: PathBuf,
    state: Mutex<State>,
    durable: bool,
    /// The `flock` on the scratch directory, held while the capture runs.
    lock: std::fs::File,
}

impl Drop for Stager {
    /// Release the `flock` explicitly instead of only closing the file: the
    /// lock belongs to the open file description, and a child forked by any
    /// thread of the process keeps a copy of it until its `exec`. Closing our
    /// descriptor alone would leave the directory locked for that long, and
    /// the next capture in it would be refused as "in use".
    fn drop(&mut self) {
        let _ = fs2::FileExt::unlock(&self.lock);
    }
}

fn dev_of(p: &Path) -> std::io::Result<u64> {
    Ok(std::fs::metadata(p)?.dev())
}

/// `scratch` has to be on the file system of `store`: files are installed by
/// a link, which does not cross one. `dev` says which file system a path is
/// on.
pub(crate) fn check_same_filesystem(
    scratch: &Path,
    store: &Path,
    dev: &dyn Fn(&Path) -> std::io::Result<u64>,
) -> Result<()> {
    let a = dev(scratch).with_context(|| format!("cannot stat {}", scratch.display()))?;
    let b = dev(store).with_context(|| format!("cannot stat {}", store.display()))?;
    if a != b {
        bail!(
            "the scratch directory {} is not on the file system of the source store {}: staged files are installed by a link",
            scratch.display(),
            store.display()
        );
    }
    Ok(())
}

impl Stager {
    pub(crate) fn new(staging: &Staging, store: &ObjectStore) -> Result<Arc<Stager>> {
        Self::with_dev(staging, store, &dev_of)
    }

    pub(crate) fn with_dev(
        staging: &Staging,
        store: &ObjectStore,
        dev: &dyn Fn(&Path) -> std::io::Result<u64>,
    ) -> Result<Arc<Stager>> {
        let scratch = &staging.scratch_dir;
        if !std::fs::metadata(scratch)
            .with_context(|| format!("scratch directory {}", scratch.display()))?
            .is_dir()
        {
            bail!("scratch directory {} is not a directory", scratch.display());
        }
        check_same_filesystem(scratch, store.root(), dev)?;
        let scratch = std::fs::canonicalize(scratch)?;
        let lock = std::fs::File::open(&scratch)
            .with_context(|| format!("cannot open scratch directory {}", scratch.display()))?;
        if let Err(e) = lock.try_lock_exclusive() {
            if e.raw_os_error() == fs2::lock_contended_error().raw_os_error() {
                bail!(
                    "the scratch directory {} is in use by another capture: one scratch directory serves one capture at a time",
                    scratch.display()
                );
            }
            return Err(anyhow::Error::from(e).context(format!(
                "cannot lock scratch directory {}",
                scratch.display()
            )));
        }
        for d in ["objects", "manifests", "secrets", "tmp"] {
            let p = scratch.join(d);
            std::fs::create_dir_all(&p)?;
            std::fs::set_permissions(&p, std::os::unix::fs::PermissionsExt::from_mode(0o700))?;
        }
        Ok(Arc::new(Stager {
            scratch,
            store_root: store.root().to_path_buf(),
            state: Mutex::new(State::default()),
            durable: staging.durable,
            lock,
        }))
    }

    pub(crate) fn tmp_dir(&self) -> PathBuf {
        self.scratch.join("tmp")
    }

    fn sync_file(&self, file: &std::fs::File) -> Result<()> {
        #[cfg(test)]
        FILE_SYNCS.with(|c| c.set(c.get() + 1));
        file.sync_all()?;
        Ok(())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Where the staged object is, when this capture staged it.
    pub(crate) fn object_path(&self, hash: &str) -> Option<PathBuf> {
        self.lock().objects.get(hash).cloned()
    }

    /// Stage what `r` yields; returns its hash and size. The bytes are
    /// written even when the store has the object: whether it is a hit is for
    /// the install to say, with the content in hand.
    ///
    /// A durable stage syncs the bytes, unless the store has the object now:
    /// then the install, which reads the store's copy whole, uses that, and
    /// these bytes are never linked (or, should the store's copy be gone by
    /// then, the install syncs them before it links them).
    pub(crate) fn put_reader(
        &self,
        r: &mut impl Read,
        check: impl FnOnce(&str, u64) -> Result<()>,
    ) -> Result<(String, u64)> {
        let tmp = super::store::tmp_name(&self.tmp_dir(), "obj");
        let res = (|| -> Result<(String, u64)> {
            let (hash, n, file) = super::store::write_object(&tmp, r, check)?;
            let unsynced = self.durable
                && std::fs::symlink_metadata(super::store::object_path_in(&self.store_root, &hash))
                    .is_ok();
            if self.durable && !unsynced {
                self.sync_file(&file)?;
            }
            drop(file);
            let mut st = self.lock();
            if st.objects.contains_key(&hash) {
                std::fs::remove_file(&tmp)?;
            } else {
                let path = self.scratch.join("objects").join(&hash);
                // the scratch directory is ours: a leftover of that name
                // from a dead process is replaced, never trusted
                std::fs::rename(&tmp, &path)?;
                if unsynced {
                    st.unsynced.insert(path.clone());
                }
                st.objects.insert(hash.clone(), path.clone());
                st.items.push(Item::Object {
                    hash: hash.clone(),
                    size: n,
                    path,
                });
            }
            Ok((hash, n))
        })();
        if res.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        res
    }

    pub(crate) fn stage_manifest(&self, m: &super::SourceManifest) -> Result<()> {
        let path = self
            .scratch
            .join("manifests")
            .join(format!("{}.json", m.source_id));
        let mut st = self.lock();
        // the name is derived from the content: one that is staged is this
        // one, and moving it to the end would shift the marks of the attempts
        if st.items.iter().any(|i| i.path() == path) {
            return Ok(());
        }
        write_atomic(&path, &serde_json::to_vec_pretty(m)?, 0o644)?;
        st.items.push(Item::Manifest {
            source_id: m.source_id.clone(),
            digest: m.manifest_digest.clone(),
            path,
        });
        Ok(())
    }

    pub(crate) fn stage_secrets(
        &self,
        source_id: &str,
        bundle: &super::SecretBundle,
    ) -> Result<()> {
        let path = self
            .scratch
            .join("secrets")
            .join(format!("{source_id}.json"));
        let mut st = self.lock();
        if st.items.iter().any(|i| i.path() == path) {
            return Ok(());
        }
        bundle.save(&path)?;
        st.items.push(Item::Secret {
            source_id: source_id.to_string(),
            path,
        });
        Ok(())
    }

    /// What has been staged so far.
    pub(crate) fn mark(&self) -> usize {
        self.lock().items.len()
    }

    /// Remove what was staged after `mark` (a failed attempt's files).
    pub(crate) fn reset_to(&self, mark: usize) {
        let mut st = self.lock();
        while st.items.len() > mark {
            let Some(item) = st.items.pop() else { break };
            if let Item::Object { hash, path, .. } = &item {
                st.objects.remove(hash);
                st.unsynced.remove(path);
            }
            let _ = std::fs::remove_file(item.path());
        }
    }

    /// Install what was staged: objects, then secret bundles, then manifests
    /// (a manifest that is there is complete). `before_install` sees the list
    /// first; an error from it installs nothing. An error part-way carries
    /// what was installed and reused so far ([`StagedInstallError`]).
    pub(crate) fn install(
        &self,
        store: &ObjectStore,
        before_install: &(dyn Fn(&[Intent]) -> Result<()> + Send + Sync),
    ) -> Result<(Vec<PathBuf>, Vec<PathBuf>)> {
        let intents = self.intents(store);
        before_install(&intents)?;
        verified::load(store.root());
        let installed = self.install_intents(&intents, &mut |_| {});
        // A cache: a store it cannot be written to only reads more next time.
        let _ = verified::save(store.root());
        installed
    }

    /// The install of `intents`, `observe` told of each link and each sync.
    ///
    /// Durability: the objects and the secret bundle are linked first, their
    /// directories (and the parent of one that was made, or `objects/` for an
    /// `objects/<aa>` that anyone made) are synced, and only then are the
    /// manifests linked and `manifests/` synced. A manifest that survives a
    /// crash therefore names objects that survive it too.
    ///
    /// The directory of an object the store had already (reused) is synced
    /// too, though this install did not link it: whoever linked it may not
    /// have synced it (an object put into the store directly, an install
    /// that stopped part-way or was killed). Only the staged bytes of such an
    /// object are not synced (see [`Stager::put_reader`]): they are not
    /// linked, and the store's copy is read whole.
    fn install_intents(
        &self,
        intents: &[Intent],
        observe: &mut dyn FnMut(Step),
    ) -> Result<(Vec<PathBuf>, Vec<PathBuf>)> {
        let mut installed = vec![];
        let mut reused = vec![];
        let unsynced = self.lock().unsynced.clone();
        let sync = |p: &Path| -> Result<()> {
            let f = std::fs::File::open(p)?;
            self.sync_file(&f)
                .with_context(|| format!("cannot sync {}", p.display()))
        };
        let res = (|| -> Result<()> {
            for manifests in [false, true] {
                let mut dirs: BTreeSet<PathBuf> = BTreeSet::new();
                for i in intents
                    .iter()
                    .filter(|i| matches!(i.kind, IntentKind::Manifest { .. }) == manifests)
                {
                    let sync_first: Option<&SyncFile<'_>> =
                        (self.durable && unsynced.contains(&i.staged)).then_some(&sync);
                    link_one(
                        i,
                        sync_first,
                        &mut installed,
                        &mut reused,
                        &mut dirs,
                        observe,
                    )?;
                }
                for d in dirs.into_iter().filter(|_| self.durable) {
                    observe(Step::SyncDir(d.clone()));
                    std::fs::File::open(&d)
                        .and_then(|f| f.sync_all())
                        .with_context(|| format!("cannot sync {}", d.display()))?;
                }
            }
            Ok(())
        })();
        match res {
            Ok(()) => {
                let mut st = self.lock();
                st.items.clear();
                st.objects.clear();
                st.unsynced.clear();
                Ok((installed, reused))
            }
            Err(e) => Err(e.context(StagedInstallError { installed, reused })),
        }
    }

    fn intents(&self, store: &ObjectStore) -> Vec<Intent> {
        let st = self.lock();
        let mut out = vec![];
        let rank = |want: u8, out: &mut Vec<Intent>| {
            for item in &st.items {
                match (want, item) {
                    (0, Item::Object { hash, size, path }) => out.push(Intent {
                        kind: IntentKind::Object {
                            hash: hash.clone(),
                            size: *size,
                        },
                        staged: path.clone(),
                        destination: store.object_path(hash),
                    }),
                    (1, Item::Secret { source_id, path }) => out.push(Intent {
                        kind: IntentKind::SecretBundle {
                            source_id: source_id.clone(),
                        },
                        staged: path.clone(),
                        destination: store.secrets_path(source_id),
                    }),
                    (
                        2,
                        Item::Manifest {
                            source_id,
                            digest,
                            path,
                        },
                    ) => out.push(Intent {
                        kind: IntentKind::Manifest {
                            source_id: source_id.clone(),
                            digest: digest.clone(),
                        },
                        staged: path.clone(),
                        destination: store.manifest_path(source_id),
                    }),
                    _ => {}
                }
            }
        };
        for want in 0..3 {
            rank(want, &mut out);
        }
        out
    }
}

/// Sync the staged file at a path.
type SyncFile<'a> = dyn Fn(&Path) -> Result<()> + 'a;

/// Install one file: a link that does not replace; an existing destination is
/// verified and reused. The staged name is removed afterwards.
///
/// `sync_first` is for a staged object that was not synced (the store had
/// it when it was staged): when the destination is there it is reused as
/// before, and the staged bytes are never synced; when it is not, they are
/// synced with `sync_first` before they are linked.
fn link_one(
    i: &Intent,
    sync_first: Option<&SyncFile<'_>>,
    installed: &mut Vec<PathBuf>,
    reused: &mut Vec<PathBuf>,
    dirs: &mut BTreeSet<PathBuf>,
    observe: &mut dyn FnMut(Step),
) -> Result<()> {
    let dest = &i.destination;
    let parent = dest.parent().context("no parent directory")?;
    let made = !parent.is_dir();
    if made {
        std::fs::create_dir_all(parent)?;
    }
    dirs.insert(parent.to_path_buf());
    if let Some(grand) = parent.parent() {
        // `objects/` holds an `objects/<aa>` that this or any capture made
        if made || matches!(i.kind, IntentKind::Object { .. }) {
            dirs.insert(grand.to_path_buf());
        }
    }
    let present = sync_first.is_some() && std::fs::symlink_metadata(dest).is_ok();
    if let (Some(sync), false) = (sync_first, present) {
        observe(Step::SyncFile(i.staged.clone()));
        sync(&i.staged)?;
    }
    observe(Step::Link(dest.clone()));
    let linked = if present {
        Err(std::io::ErrorKind::AlreadyExists.into())
    } else {
        std::fs::hard_link(&i.staged, dest)
    };
    match linked {
        Ok(()) => installed.push(dest.clone()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            verify_existing(&i.kind, &i.staged, dest)?;
            reused.push(dest.clone());
        }
        Err(e) => {
            return Err(anyhow::Error::from(e).context(format!(
                "cannot install {} (the scratch directory must be on the file system of the store, with hard links)",
                dest.display()
            )))
        }
    }
    std::fs::remove_file(&i.staged)?;
    Ok(())
}

fn file_digest(p: &Path) -> Result<String> {
    let mut f = std::fs::File::open(p)?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let k = f.read(&mut buf)?;
        if k == 0 {
            break;
        }
        h.update(&buf[..k]);
    }
    Ok(super::store::hex(&h.finalize()))
}

/// The objects of the store that were read whole and found to hold the
/// content their name says, by their metadata at the time.
///
/// An object is content-addressed and never rewritten: a capture that finds
/// it already in the store reuses it after [`verify_existing`] checked it.
/// Reading it whole for that on every capture reads the source twice (the
/// staged copy was hashed while it was written). So the metadata of an object
/// read whole is kept, and an object whose metadata is still that is not read
/// again. The key holds the change time: the kernel sets it on every write
/// (and every change of mode, owner or links), and no system call sets it to
/// a chosen value, so new content under the same key needs a changed clock
/// or a write to the device itself. The device, inode, size, modification
/// time and mode are in the key too. An object changed within [`MARGIN`] of
/// the start of its read is not kept (git's racy-clean rule: on a coarse
/// clock a rewrite in the same tick would keep the key). An object another
/// user may write is never kept. An entry stands for [`TTL`]: after that the
/// object is read whole again, which also checks what changed without its
/// metadata (a scrub).
///
/// A capture runs in a short process (`belt ci`), so what was kept is kept in
/// the store too, in [`FILE`] at its root: read before an install, written
/// after it. It is a cache: a missing, partial or unreadable file (or line)
/// only means more objects are read whole. Two captures that write it at once
/// keep the entries of the last one. It is no defence against a process of
/// the store's user, who can rewrite the objects and this file alike; it is
/// against objects that changed by accident.
mod verified {
    use std::collections::{HashMap, HashSet};
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    use std::path::{Path, PathBuf};
    #[cfg(not(test))]
    use std::sync::Mutex;
    use std::time::{Duration, SystemTime};

    /// How long a complete read stands for an object.
    pub(super) const TTL: Duration = Duration::from_secs(24 * 60 * 60);
    /// A file changed this close to the start of its read is not kept.
    pub(super) const MARGIN: Duration = Duration::from_secs(2);
    /// The entries kept (and written). Once full, those older than [`TTL`]
    /// go; if that frees nothing, all go (each object is then read whole
    /// once more). The file has the newest of them.
    pub(super) const LIMIT: usize = 131_072;
    /// The file at the root of the store.
    pub(super) const FILE: &str = "verified-objects";
    /// The write bits of the group and the others.
    const SHARED_WRITE: u32 = 0o022;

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
        /// Changed at least `margin` before `begun`.
        fn settled(&self, begun: SystemTime, margin: Duration) -> bool {
            let limit = nanos_of(begun) - margin.as_nanos() as i128;
            let nanos = |t: (i64, i64)| t.0 as i128 * 1_000_000_000 + t.1 as i128;
            nanos(self.ctime) <= limit && nanos(self.mtime) <= limit
        }
    }
    fn nanos_of(t: SystemTime) -> i128 {
        t.duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as i128)
    }
    fn now_ms() -> u64 {
        u64::try_from(nanos_of(SystemTime::now()) / 1_000_000).unwrap_or(0)
    }
    /// Read whole at `at` (wall milliseconds) and still standing: not older
    /// than [`TTL`], and not in the future (a clock set back).
    fn fresh(at: u64, now: u64) -> bool {
        now.checked_sub(at)
            .is_some_and(|age| u128::from(age) < TTL.as_millis())
    }
    #[derive(Clone, Copy)]
    struct Entry {
        key: Key,
        at: u64,
    }
    #[derive(Default)]
    struct State {
        entries: HashMap<PathBuf, Entry>,
        /// The stores whose file was read.
        loaded: HashSet<PathBuf>,
        /// Everything was forgotten on request: the files of the stores are
        /// not read any more by this process.
        ignore_files: bool,
        /// Something was kept or forgotten since the file was last written.
        changed: bool,
    }
    #[cfg(not(test))]
    static STATE: Mutex<Option<State>> = Mutex::new(None);
    #[cfg(not(test))]
    fn state<T>(f: impl FnOnce(&mut State) -> T) -> T {
        let mut slot = STATE.lock().unwrap_or_else(|p| p.into_inner());
        f(slot.get_or_insert_with(Default::default))
    }
    #[cfg(not(test))]
    fn margin() -> Duration {
        MARGIN
    }
    // Each test thread has its own entries and margin: the files a test
    // makes are new by construction, so its margin is none unless it says.
    #[cfg(test)]
    thread_local! {
        static STATE: std::cell::RefCell<State> = std::cell::RefCell::default();
        static TEST_MARGIN: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) };
    }
    #[cfg(test)]
    fn state<T>(f: impl FnOnce(&mut State) -> T) -> T {
        STATE.with(|e| f(&mut e.borrow_mut()))
    }
    #[cfg(test)]
    fn margin() -> Duration {
        TEST_MARGIN.with(std::cell::Cell::get)
    }
    #[cfg(test)]
    pub(super) fn set_test_margin(margin: Duration) {
        TEST_MARGIN.with(|m| m.set(margin));
    }
    #[cfg(test)]
    pub(super) fn len() -> usize {
        state(|s| s.entries.len())
    }
    #[cfg(test)]
    pub(super) fn age(by: Duration) {
        let by = u64::try_from(by.as_millis()).unwrap();
        state(|s| {
            for entry in s.entries.values_mut() {
                entry.at = entry.at.saturating_sub(by);
            }
        })
    }
    /// As a new process starts: nothing kept, no store read.
    #[cfg(test)]
    pub(super) fn restart() {
        state(|s| *s = State::default())
    }

    /// Whether the object at `path`, with the metadata `m` (not following a
    /// link), was read whole within [`TTL`] and has not changed since.
    pub(super) fn holds(path: &Path, m: &std::fs::Metadata) -> bool {
        let (key, now) = (Key::of(m), now_ms());
        m.is_file()
            && m.mode() & SHARED_WRITE == 0
            && state(|s| {
                s.entries
                    .get(path)
                    .is_some_and(|entry| entry.key == key && fresh(entry.at, now))
            })
    }

    /// Keep that `path` held its content when it was read whole from
    /// `begun`, with the metadata `before` the read and `after` it.
    pub(super) fn remember(path: &Path, before: Key, after: Key, begun: SystemTime) {
        if before != after || before.mode & SHARED_WRITE != 0 || !before.settled(begun, margin()) {
            return;
        }
        let now = now_ms();
        state(|s| {
            if s.entries.len() >= LIMIT && !s.entries.contains_key(path) {
                s.entries.retain(|_, entry| fresh(entry.at, now));
                if s.entries.len() >= LIMIT {
                    s.entries.clear();
                }
            }
            s.entries.insert(
                path.to_path_buf(),
                Entry {
                    key: before,
                    at: now,
                },
            );
            s.changed = true;
        })
    }

    /// Forget every object: the next capture that reuses one reads it whole.
    pub fn forget() {
        state(|s| {
            s.entries.clear();
            s.ignore_files = true;
            s.changed = true;
        })
    }

    /// Read the file of the store at `root` once per process (what this
    /// process kept already stays). Lines that do not parse, are stale or
    /// name no object are skipped.
    pub(super) fn load(root: &Path) {
        if state(|s| !s.loaded.insert(root.to_path_buf()) || s.ignore_files) {
            return;
        }
        let text = std::fs::read(root.join(FILE)).unwrap_or_default();
        let objects = root.join("objects");
        let now = now_ms();
        let read: Vec<(PathBuf, Entry)> = String::from_utf8_lossy(&text)
            .lines()
            .filter_map(|line| parse(line, &objects))
            .filter(|(_, e)| fresh(e.at, now))
            .collect();
        state(|s| {
            for (path, entry) in read {
                if s.entries.len() < LIMIT {
                    s.entries.entry(path).or_insert(entry);
                }
            }
        })
    }

    /// How old a temporary file of [`save`] is when no writer has it any
    /// more: a write takes well under a second.
    pub(super) const STALE_TEMPORARY: Duration = Duration::from_secs(60 * 60);

    /// Remove the temporary files of [`save`] (`.verified-objects.tmp-*`)
    /// that a process killed between their creation and their rename left,
    /// once they are [`STALE_TEMPORARY`] old.
    pub(super) fn sweep_stale_temporaries(root: &Path) {
        let prefix = format!(".{FILE}.tmp-");
        let Ok(dir) = std::fs::read_dir(root) else {
            return;
        };
        for entry in dir.flatten() {
            let stale = entry
                .metadata()
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .is_some_and(|age| age >= STALE_TEMPORARY);
            if stale && entry.file_name().to_string_lossy().starts_with(&prefix) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }

    /// One line: the object's name under `objects/`, then its key and when
    /// it was read whole.
    fn parse(line: &str, objects: &Path) -> Option<(PathBuf, Entry)> {
        let mut f = line.split(' ');
        let name = f.next()?;
        let safe = |c: char| c.is_ascii_hexdigit() || c == '/';
        if name.is_empty() || !name.chars().all(safe) || name.starts_with('/') {
            return None;
        }
        let mut n = || f.next()?.parse::<i128>().ok();
        let (dev, ino, size) = (n()?, n()?, n()?);
        let mtime = (n()?, n()?);
        let ctime = (n()?, n()?);
        let (mode, at) = (n()?, n()?);
        let key = Key {
            dev: u64::try_from(dev).ok()?,
            ino: u64::try_from(ino).ok()?,
            size: u64::try_from(size).ok()?,
            mtime: (i64::try_from(mtime.0).ok()?, i64::try_from(mtime.1).ok()?),
            ctime: (i64::try_from(ctime.0).ok()?, i64::try_from(ctime.1).ok()?),
            mode: u32::try_from(mode).ok()?,
        };
        let at = u64::try_from(at).ok()?;
        Some((objects.join(name), Entry { key, at }))
    }

    /// Write what is kept about the objects of the store at `root` (the
    /// newest [`LIMIT`] that stand) to its file: a new file renamed over the
    /// old one, not synced (losing it costs reads, nothing else). Nothing
    /// is written when nothing was kept or forgotten since the last write.
    pub(super) fn save(root: &Path) -> std::io::Result<()> {
        if !state(|s| std::mem::take(&mut s.changed)) {
            return Ok(());
        }
        let objects = root.join("objects");
        let now = now_ms();
        let mut lines: Vec<(u64, String)> = state(|s| {
            s.entries
                .iter()
                .filter(|(_, e)| fresh(e.at, now))
                .filter_map(|(path, e)| {
                    let name = path.strip_prefix(&objects).ok()?.to_str()?;
                    let k = e.key;
                    Some((
                        e.at,
                        format!(
                            "{name} {} {} {} {} {} {} {} {} {}\n",
                            k.dev,
                            k.ino,
                            k.size,
                            k.mtime.0,
                            k.mtime.1,
                            k.ctime.0,
                            k.ctime.1,
                            k.mode,
                            e.at
                        ),
                    ))
                })
                .collect()
        });
        lines.sort_unstable_by(|a, b| b.cmp(a));
        let text: String = lines.into_iter().take(LIMIT).map(|(_, l)| l).collect();
        sweep_stale_temporaries(root);
        let tmp = super::super::store::tmp_name(root, FILE);
        let written = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)
            .and_then(|mut f| std::io::Write::write_all(&mut f, text.as_bytes()))
            .and_then(|()| std::fs::rename(&tmp, root.join(FILE)));
        if written.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        written
    }
}

/// Make the next capture of this process read whole every object of the
/// store that it reuses (an explicit, complete verification; otherwise an
/// object read whole within a day whose metadata is unchanged is not read
/// again, see [`verify_existing`]). What the store's file kept is not read
/// again by this process either.
pub fn verify_reused_objects_fully() {
    verified::forget()
}

/// The destination exists: it is a regular file with the content the intent
/// stands for, or an error. Nothing is replaced. An object is read whole
/// unless it was read whole within a day and its metadata
/// (device, inode, size, modification and change time, mode) has not
/// changed since (see [`verified`]); a changed one is read whole at once.
fn verify_existing(kind: &IntentKind, staged: &Path, dest: &Path) -> Result<()> {
    let corrupt = |what: String| -> anyhow::Error { SourceError::Corrupt { what }.into() };
    let meta = std::fs::symlink_metadata(dest)?;
    if !meta.is_file() {
        return Err(corrupt(format!(
            "{} exists and is not a regular file; it was not replaced",
            dest.display()
        )));
    }
    match kind {
        IntentKind::Object { hash, .. } => {
            if verified::holds(dest, &meta) {
                return Ok(());
            }
            let begun = std::time::SystemTime::now();
            #[cfg(test)]
            OBJECT_READS.with(|n| n.set(n.get() + 1));
            let have = file_digest(dest)?;
            if &have != hash {
                return Err(corrupt(format!(
                    "{} has the content {have}, not {hash}; it was not replaced",
                    dest.display()
                )));
            }
            let after = std::fs::symlink_metadata(dest)?;
            verified::remember(
                dest,
                verified::Key::of(&meta),
                verified::Key::of(&after),
                begun,
            );
        }
        IntentKind::Manifest { digest, .. } => {
            let m: super::SourceManifest = serde_json::from_slice(&std::fs::read(dest)?)
                .with_context(|| format!("{} is not a manifest", dest.display()))?;
            super::capture::check_digest(&m)?;
            if &m.manifest_digest != digest {
                return Err(corrupt(format!(
                    "{} is the manifest {}, not {digest}; it was not replaced",
                    dest.display(),
                    m.manifest_digest
                )));
            }
        }
        IntentKind::SecretBundle { .. } => {
            // the bundle is a function of the source (its digest is in the
            // manifest), so an existing one has to equal the staged one
            let (have, want) = (file_digest(dest)?, file_digest(staged)?);
            if have != want {
                return Err(corrupt(format!(
                    "{} differs from the secret bundle of this capture; it was not replaced",
                    dest.display()
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn staging(scratch: &Path) -> Staging {
        Staging {
            scratch_dir: scratch.to_path_buf(),
            before_install: Arc::new(|_| Ok(())),
            durable: true,
        }
    }

    #[test]
    fn rejected_content_never_enters_the_object_store_or_staging_index() {
        let tmp = tempfile::tempdir().unwrap();
        let store = ObjectStore::open(tmp.path().join("store")).unwrap();
        let scratch = tmp.path().join("scratch");
        std::fs::create_dir(&scratch).unwrap();
        let staged = store.with_staging(Stager::new(&staging(&scratch), &store).unwrap());
        let bytes = b"untrusted content";
        let expected = super::super::store::sha256_hex(bytes);
        for target in [&staged, &store] {
            let error = target
                .put_reader_checked(&mut &bytes[..], |hash, size| {
                    assert_eq!(hash, expected);
                    assert_eq!(size, bytes.len() as u64);
                    anyhow::bail!("wrong object")
                })
                .unwrap_err();
            assert_eq!(error.to_string(), "wrong object");
            assert!(!target.has(&expected));
            assert!(std::fs::read_dir(target.tmp_dir())
                .unwrap()
                .next()
                .is_none());
        }
        assert_eq!(staged.stage_mark(), 0);
        store.put_bytes(bytes).unwrap();
        let error = store
            .put_reader_checked(&mut &bytes[..], |_, _| anyhow::bail!("wrong object"))
            .unwrap_err();
        assert_eq!(error.to_string(), "wrong object");
        assert_eq!(store.put_bytes(bytes).unwrap().0, expected);
        assert_eq!(store.read(&expected).unwrap(), bytes);
        assert!(std::fs::read_dir(store.tmp_dir()).unwrap().next().is_none());
    }

    #[test]
    fn a_group_of_readers_is_placed_together_or_not_at_all() {
        let tmp = tempfile::tempdir().unwrap();
        let store = ObjectStore::open(tmp.path().join("store")).unwrap();
        let scratch = tmp.path().join("scratch");
        std::fs::create_dir(&scratch).unwrap();
        let staged = store.with_staging(Stager::new(&staging(&scratch), &store).unwrap());
        let (a, b, c): (&[u8], &[u8], &[u8]) = (b"first", b"second", b"third");
        let hash = super::super::store::sha256_hex;
        for target in [&staged, &store] {
            // the last one is refused: none of the group is visible
            let mut readers = [a, b, c];
            let error = target
                .put_readers_checked(&mut readers, |i, _, _| {
                    if i == 2 {
                        anyhow::bail!("wrong object")
                    }
                    Ok(())
                })
                .unwrap_err();
            assert_eq!(error.to_string(), "wrong object");
            if std::ptr::eq(target, &store) {
                assert!(!target.has(&hash(a)) && !target.has(&hash(b)));
            }
            assert!(!target.has(&hash(c)));
        }
        assert!(std::fs::read_dir(store.tmp_dir()).unwrap().next().is_none());
        // one already held and one twice in the group: each answered, once
        store.put_bytes(a).unwrap();
        let mut readers = [a, b, b, c];
        let seen = std::cell::RefCell::new(vec![]);
        let placed = store
            .put_readers_checked(&mut readers, |i, h, n| {
                seen.borrow_mut().push(i);
                assert_eq!(
                    (h, n as usize),
                    (hash(readers_of(i)).as_str(), readers_of(i).len())
                );
                Ok(())
            })
            .unwrap();
        fn readers_of(i: usize) -> &'static [u8] {
            [b"first" as &[u8], b"second", b"second", b"third"][i]
        }
        assert_eq!(seen.into_inner(), vec![0, 1, 2, 3]);
        for (i, (h, n)) in placed.iter().enumerate() {
            assert_eq!(
                (h.as_str(), *n as usize),
                (hash(readers_of(i)).as_str(), readers_of(i).len())
            );
            assert_eq!(store.read(h).unwrap(), readers_of(i));
        }
        assert!(std::fs::read_dir(store.tmp_dir()).unwrap().next().is_none());
        // an empty group is nothing to do
        let mut none: [&[u8]; 0] = [];
        assert!(store
            .put_readers_checked(&mut none, |_, _, _| Ok(()))
            .unwrap()
            .is_empty());
    }

    /// Files on the store's file system are moved in, not copied: the
    /// object is the same file, with one name. One that fails the check
    /// places nothing, an object that is there already is left as it is
    /// (and so is the file), and a staging store copies (its objects go
    /// into the stage).
    #[test]
    fn files_on_the_stores_file_system_are_moved_in_after_the_check() {
        use std::os::unix::fs::MetadataExt;
        let tmp = tempfile::tempdir().unwrap();
        let store = ObjectStore::open(tmp.path().join("store")).unwrap();
        let hash = super::super::store::sha256_hex;
        let file = |name: &str, bytes: &[u8]| {
            let p = tmp.path().join(name);
            std::fs::write(&p, bytes).unwrap();
            p
        };
        let (a, b) = (file("a", b"first"), file("b", b"second"));
        let error = store
            .put_files_checked(&[a.clone(), b.clone()], |i, _, _| {
                if i == 1 {
                    anyhow::bail!("wrong object")
                }
                Ok(())
            })
            .unwrap_err();
        assert_eq!(error.to_string(), "wrong object");
        assert!(!store.has(&hash(b"first")) && !store.has(&hash(b"second")));
        // the one held already stays the file it was
        store.put_bytes(b"second").unwrap();
        let held = std::fs::metadata(store.object_path(&hash(b"second")))
            .unwrap()
            .ino();
        let first = std::fs::metadata(&a).unwrap().ino();
        let seen = std::cell::RefCell::new(vec![]);
        let placed = store
            .put_files_checked(&[a.clone(), b.clone()], |i, h, n| {
                seen.borrow_mut().push((i, h.to_string(), n));
                Ok(())
            })
            .unwrap();
        let want = vec![(0, hash(b"first"), 5), (1, hash(b"second"), 6)];
        assert_eq!(seen.into_inner(), want);
        assert_eq!(
            placed,
            want.iter()
                .map(|(_, h, n)| (h.clone(), *n))
                .collect::<Vec<_>>()
        );
        let object = |h: &str| std::fs::metadata(store.object_path(h)).unwrap();
        assert_eq!(object(&hash(b"first")).ino(), first);
        assert_eq!(object(&hash(b"first")).nlink(), 1);
        assert!(!a.exists(), "moved");
        assert_eq!(object(&hash(b"second")).ino(), held);
        assert!(b.exists(), "the store held it: left for the caller");
        assert_eq!(store.read(&hash(b"first")).unwrap(), b"first");
        // a store with a staging copies into the stage
        let scratch = tmp.path().join("scratch");
        std::fs::create_dir(&scratch).unwrap();
        let staged = store.with_staging(Stager::new(&staging(&scratch), &store).unwrap());
        let c = file("c", b"third");
        staged
            .put_files_checked(std::slice::from_ref(&c), |_, _, _| Ok(()))
            .unwrap();
        assert!(!store.has(&hash(b"third")));
        assert_eq!(std::fs::metadata(&c).unwrap().nlink(), 1);
    }

    #[test]
    fn a_group_whose_shard_directory_cannot_be_made_leaves_no_temporary_file() {
        let tmp = tempfile::tempdir().unwrap();
        let store = ObjectStore::open(tmp.path().join("store")).unwrap();
        let (a, b): (&[u8], &[u8]) = (b"first", b"second");
        let hash = super::super::store::sha256_hex;
        // a file where the shard directory of the second object belongs
        let shard = store.object_path(&hash(b)).parent().unwrap().to_path_buf();
        assert_ne!(shard, store.object_path(&hash(a)).parent().unwrap());
        std::fs::create_dir_all(shard.parent().unwrap()).unwrap();
        std::fs::write(&shard, b"in the way").unwrap();
        let mut readers = [a, b];
        assert!(store
            .put_readers_checked(&mut readers, |_, _, _| Ok(()))
            .is_err());
        assert!(std::fs::read_dir(store.tmp_dir()).unwrap().next().is_none());
    }

    #[test]
    fn a_scratch_directory_on_another_file_system_is_refused_and_nothing_is_made_in_it() {
        let tmp = tempfile::tempdir().unwrap();
        let store = ObjectStore::open(tmp.path().join("store")).unwrap();
        let scratch = tmp.path().join("scratch");
        std::fs::create_dir(&scratch).unwrap();
        // inject two devices: the real ones are the same here
        let other = scratch.clone();
        let dev = move |p: &Path| -> std::io::Result<u64> { Ok(if p == other { 2 } else { 1 }) };
        let err = Stager::with_dev(&staging(&scratch), &store, &dev).unwrap_err();
        assert!(format!("{err}").contains("not on the file system"), "{err}");
        assert!(std::fs::read_dir(&scratch).unwrap().next().is_none());
        // the same device is accepted
        assert!(Stager::with_dev(&staging(&scratch), &store, &|_| Ok(1)).is_ok());
        // and so is the real check, on one file system
        assert!(Stager::new(&staging(&scratch), &store).is_ok());
    }

    /// A child forked while a capture held the scratch directory (here one
    /// that waits between fork and exec) does not keep it locked after the
    /// capture ends.
    #[test]
    #[allow(clippy::disallowed_methods)]
    fn a_child_forked_during_a_capture_does_not_keep_the_scratch_directory_locked() {
        use std::os::unix::process::CommandExt;
        fn pipe() -> (i32, i32) {
            let mut fds = [0; 2];
            assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
            for fd in fds {
                assert_eq!(
                    unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) },
                    0
                );
            }
            (fds[0], fds[1])
        }
        let tmp = tempfile::tempdir().unwrap();
        let store = ObjectStore::open(tmp.path().join("store")).unwrap();
        let scratch = tmp.path().join("scratch");
        std::fs::create_dir(&scratch).unwrap();
        let first = Stager::new(&staging(&scratch), &store).unwrap();
        let (ready_r, ready_w) = pipe();
        let (go_r, go_w) = pipe();
        let spawner = std::thread::spawn(move || {
            let mut cmd = std::process::Command::new("true");
            unsafe {
                cmd.pre_exec(move || {
                    let b = [1u8];
                    libc::write(ready_w, b.as_ptr().cast(), 1);
                    let mut r = [0u8];
                    libc::read(go_r, r.as_mut_ptr().cast(), 1);
                    Ok(())
                });
            }
            cmd.spawn().unwrap()
        });
        // the child is forked and holds a copy of every descriptor
        let mut b = [0u8];
        assert_eq!(unsafe { libc::read(ready_r, b.as_mut_ptr().cast(), 1) }, 1);
        drop(first);
        let again = Stager::new(&staging(&scratch), &store);
        // let the child exec and reap it before asserting
        assert_eq!(unsafe { libc::write(go_w, [1u8].as_ptr().cast(), 1) }, 1);
        let mut child = spawner.join().unwrap();
        assert!(child.wait().unwrap().success());
        for fd in [ready_r, ready_w, go_r, go_w] {
            unsafe { libc::close(fd) };
        }
        let again = again.unwrap();
        // and the directory is still refused to a second capture while held
        let err = Stager::new(&staging(&scratch), &store).unwrap_err();
        assert!(
            format!("{err}").contains("in use by another capture"),
            "{err}"
        );
        drop(again);
        assert!(Stager::new(&staging(&scratch), &store).is_ok());
    }

    use crate::source::{
        CanonicalConfig, ObjectManifest, SecretBundle, SourceKind, SourceManifest,
    };
    use crate::source::{RelPath, SCHEMA_VERSION};

    fn manifest(id: &str) -> SourceManifest {
        SourceManifest {
            schema_version: SCHEMA_VERSION,
            source_id: id.to_string(),
            manifest_digest: format!("sha256:{id}"),
            repository_id: None,
            source_kind: SourceKind::Directory,
            original_head: None,
            index_tree: None,
            worktree_tree: None,
            execution_commit: None,
            base: None,
            merge_base: None,
            branch: None,
            cwd_relative: RelPath(vec![]),
            object_manifest: ObjectManifest {
                entries: vec![],
                tree_digest: String::new(),
                git_tips: vec![],
            },
            submodules: vec![],
            lfs: vec![],
            canonical: CanonicalConfig::default(),
            secret_files: vec![],
            origin_base: None,
        }
    }

    fn setup() -> (tempfile::TempDir, ObjectStore, Arc<Stager>) {
        let tmp = tempfile::tempdir().unwrap();
        let store = ObjectStore::open(tmp.path().join("store")).unwrap();
        let scratch = tmp.path().join("scratch");
        std::fs::create_dir(&scratch).unwrap();
        let stager = Stager::new(&staging(&scratch), &store).unwrap();
        (tmp, store, stager)
    }

    #[test]
    fn staging_the_same_name_again_does_not_move_it_past_the_mark_of_an_attempt() {
        let (_tmp, _store, stager) = setup();
        let bundle = SecretBundle::new(vec![(RelPath::new("s"), 0o600, b"x".to_vec())]);
        stager.stage_manifest(&manifest("src-one")).unwrap();
        stager.stage_secrets("src-one", &bundle).unwrap();
        let mark = stager.mark();
        assert_eq!(mark, 2);
        let (hash, _) = stager
            .put_reader(&mut &b"attempt"[..], |_, _| Ok(()))
            .unwrap();
        // the same names again, within the attempt: nothing is staged
        stager.stage_manifest(&manifest("src-one")).unwrap();
        stager.stage_secrets("src-one", &bundle).unwrap();
        assert_eq!(stager.mark(), 3);
        // so the reset to the mark removes the attempt's object and only that
        stager.reset_to(mark);
        assert!(stager.object_path(&hash).is_none());
        assert!(stager.scratch.join("manifests/src-one.json").is_file());
        assert!(stager.scratch.join("secrets/src-one.json").is_file());
        assert_eq!(stager.mark(), 2);
    }

    #[test]
    fn a_non_durable_stage_syncs_no_file_and_no_directory_and_still_installs() {
        for durable in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let store = ObjectStore::open(tmp.path().join("store")).unwrap();
            let scratch = tmp.path().join("scratch");
            std::fs::create_dir(&scratch).unwrap();
            let stager = Stager::new(
                &Staging {
                    durable,
                    ..staging(&scratch)
                },
                &store,
            )
            .unwrap();
            FILE_SYNCS.with(|c| c.set(0));
            for i in 0..5u8 {
                stager.put_reader(&mut &[i][..], |_, _| Ok(())).unwrap();
            }
            stager.stage_manifest(&manifest("src-a")).unwrap();
            let intents = stager.intents(&store);
            let mut steps = vec![];
            let (installed, _) = stager
                .install_intents(&intents, &mut |s| steps.push(s))
                .unwrap();
            assert_eq!(installed.len(), 6);
            let syncs = FILE_SYNCS.with(|c| c.get());
            let dir_syncs = steps
                .iter()
                .filter(|s| matches!(s, Step::SyncDir(_)))
                .count();
            if durable {
                assert_eq!(syncs, 5);
                assert!(dir_syncs > 0);
            } else {
                assert_eq!(syncs, 0);
                assert_eq!(dir_syncs, 0);
            }
            assert!(store.has(&super::super::store::sha256_hex(&[3u8])));
        }
    }

    #[test]
    fn the_directories_of_objects_and_secrets_are_synced_before_a_manifest_is_linked() {
        let (_tmp, store, stager) = setup();
        stager.put_reader(&mut &b"one"[..], |_, _| Ok(())).unwrap();
        stager.put_reader(&mut &b"two"[..], |_, _| Ok(())).unwrap();
        stager
            .stage_secrets(
                "src-a",
                &SecretBundle::new(vec![(RelPath::new("s"), 0o600, b"x".to_vec())]),
            )
            .unwrap();
        stager.stage_manifest(&manifest("src-a")).unwrap();
        let intents = stager.intents(&store);
        let mut steps = vec![];
        let (installed, reused) = stager
            .install_intents(&intents, &mut |s| steps.push(s))
            .unwrap();
        assert_eq!(installed.len(), 4);
        assert!(reused.is_empty());
        let pos = |want: &Step| steps.iter().position(|s| s == want).unwrap();
        let manifest_dest = store.manifest_path("src-a");
        let first_manifest_link = pos(&Step::Link(manifest_dest.clone()));
        // every object and the secret bundle is linked, and every directory
        // that holds one synced, before the manifest is linked
        for i in intents
            .iter()
            .filter(|i| !matches!(i.kind, IntentKind::Manifest { .. }))
        {
            assert!(pos(&Step::Link(i.destination.clone())) < first_manifest_link);
            let dir = i.destination.parent().unwrap().to_path_buf();
            assert!(pos(&Step::SyncDir(dir)) < first_manifest_link);
        }
        // `objects/` itself too (its `<aa>` was made by this install), and
        // `secrets/`
        assert!(pos(&Step::SyncDir(store.root().join("objects"))) < first_manifest_link);
        assert!(pos(&Step::SyncDir(store.root().join("secrets"))) < first_manifest_link);
        // and `manifests/` last, after the manifest is linked
        let sync_manifests = pos(&Step::SyncDir(store.root().join("manifests")));
        assert!(first_manifest_link < sync_manifests);
        assert_eq!(sync_manifests, steps.len() - 1);
    }

    fn file_syncs() -> usize {
        FILE_SYNCS.with(|c| c.get())
    }

    #[test]
    fn an_object_the_store_has_is_reused_without_a_sync_of_its_staged_bytes_but_with_its_directory()
    {
        let (_tmp, store, stager) = setup();
        let (had, _) = store.put_reader(&mut &b"one"[..]).unwrap();
        FILE_SYNCS.with(|c| c.set(0));
        stager.put_reader(&mut &b"one"[..], |_, _| Ok(())).unwrap();
        assert_eq!(file_syncs(), 0);
        let (new, _) = stager.put_reader(&mut &b"two"[..], |_, _| Ok(())).unwrap();
        assert_eq!(file_syncs(), 1);
        stager.stage_manifest(&manifest("src-a")).unwrap();
        let intents = stager.intents(&store);
        let mut steps = vec![];
        let (installed, reused) = stager
            .install_intents(&intents, &mut |s| steps.push(s))
            .unwrap();
        assert_eq!(file_syncs(), 1);
        assert_eq!(reused, vec![store.object_path(&had)]);
        assert_eq!(
            installed,
            vec![store.object_path(&new), store.manifest_path("src-a")]
        );
        let (had_dir, new_dir) = (
            store.object_path(&had).parent().unwrap().to_path_buf(),
            store.object_path(&new).parent().unwrap().to_path_buf(),
        );
        assert_ne!(had_dir, new_dir);
        assert!(!steps.iter().any(|s| matches!(s, Step::SyncFile(_))));
        let synced: Vec<&PathBuf> = steps
            .iter()
            .filter_map(|s| match s {
                Step::SyncDir(d) => Some(d),
                _ => None,
            })
            .collect();
        // the directory of the reused object too: whoever linked it may not
        // have synced it
        let mut want = vec![store.root().join("objects"), had_dir, new_dir];
        want.sort();
        want.push(store.root().join("manifests"));
        assert_eq!(synced, want.iter().collect::<Vec<_>>());
        // the staged names are gone, and nothing is left to sync
        assert_eq!(
            std::fs::read_dir(stager.scratch.join("objects"))
                .unwrap()
                .count(),
            0
        );
        assert!(stager.lock().unsynced.is_empty());
    }

    #[test]
    fn an_object_the_store_no_longer_has_at_the_install_is_synced_before_it_is_linked() {
        let (_tmp, store, stager) = setup();
        let (hash, _) = store.put_reader(&mut &b"one"[..]).unwrap();
        FILE_SYNCS.with(|c| c.set(0));
        stager.put_reader(&mut &b"one"[..], |_, _| Ok(())).unwrap();
        assert_eq!(file_syncs(), 0);
        std::fs::remove_file(store.object_path(&hash)).unwrap();
        stager.stage_manifest(&manifest("src-a")).unwrap();
        let intents = stager.intents(&store);
        let mut steps = vec![];
        let (installed, reused) = stager
            .install_intents(&intents, &mut |s| steps.push(s))
            .unwrap();
        assert_eq!(file_syncs(), 1);
        assert!(reused.is_empty());
        assert_eq!(installed[0], store.object_path(&hash));
        assert_eq!(std::fs::read(store.object_path(&hash)).unwrap(), b"one");
        let pos = |want: &Step| steps.iter().position(|s| s == want).unwrap();
        let staged = intents[0].staged.clone();
        let link = pos(&Step::Link(store.object_path(&hash)));
        // synced first, then linked
        assert!(pos(&Step::SyncFile(staged)) < link);
        let dir = store.object_path(&hash).parent().unwrap().to_path_buf();
        assert!(link < pos(&Step::SyncDir(dir.clone())));
        assert!(pos(&Step::SyncDir(dir)) < pos(&Step::Link(store.manifest_path("src-a"))));
    }

    #[test]
    fn a_staged_object_that_an_attempt_drops_is_not_left_to_sync() {
        let (_tmp, store, stager) = setup();
        store.put_reader(&mut &b"one"[..]).unwrap();
        let mark = stager.mark();
        stager.put_reader(&mut &b"one"[..], |_, _| Ok(())).unwrap();
        assert_eq!(stager.lock().unsynced.len(), 1);
        stager.reset_to(mark);
        assert!(stager.lock().unsynced.is_empty());
    }

    #[test]
    fn a_stage_that_is_not_durable_keeps_no_list_of_unsynced_objects() {
        let tmp = tempfile::tempdir().unwrap();
        let store = ObjectStore::open(tmp.path().join("store")).unwrap();
        let scratch = tmp.path().join("scratch");
        std::fs::create_dir(&scratch).unwrap();
        let stager = Stager::new(
            &Staging {
                durable: false,
                ..staging(&scratch)
            },
            &store,
        )
        .unwrap();
        store.put_reader(&mut &b"one"[..]).unwrap();
        stager.put_reader(&mut &b"one"[..], |_, _| Ok(())).unwrap();
        assert!(stager.lock().unsynced.is_empty());
    }

    fn object_reads() -> usize {
        OBJECT_READS.with(std::cell::Cell::get)
    }

    /// An object in the store with `bytes`, its intent, and the staged name.
    fn existing(dir: &Path, bytes: &[u8]) -> (IntentKind, PathBuf, PathBuf) {
        use std::os::unix::fs::PermissionsExt;
        let dest = dir.join("object");
        std::fs::write(&dest, bytes).unwrap();
        std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o600)).unwrap();
        let staged = dir.join("staged");
        std::fs::write(&staged, bytes).unwrap();
        let kind = IntentKind::Object {
            hash: super::super::store::sha256_hex(bytes),
            size: bytes.len() as u64,
        };
        (kind, staged, dest)
    }

    /// Reads whole of the object that one verification made.
    fn reads(kind: &IntentKind, staged: &Path, dest: &Path) -> Result<usize> {
        let before = object_reads();
        verify_existing(kind, staged, dest)?;
        Ok(object_reads() - before)
    }

    #[test]
    fn an_object_read_whole_is_taken_on_its_unchanged_metadata_until_the_bound() {
        let tmp = tempfile::tempdir().unwrap();
        let (kind, staged, dest) = existing(tmp.path(), b"content");
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 1);
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 0);
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 0);
        // Past the bound it is read whole again, once.
        verified::age(verified::TTL);
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 1);
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 0);
        // Asked for: every reused object is read whole again.
        crate::source::verify_reused_objects_fully();
        assert_eq!(verified::len(), 0);
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 1);
    }

    #[test]
    fn an_object_changed_close_to_its_read_is_read_whole_every_time() {
        let tmp = tempfile::tempdir().unwrap();
        let (kind, staged, dest) = existing(tmp.path(), b"content");
        // Under the real margin a file just written is not kept.
        verified::set_test_margin(verified::MARGIN);
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 1);
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 1);
        assert_eq!(verified::len(), 0);
        verified::set_test_margin(std::time::Duration::ZERO);
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 1);
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 0);
    }

    #[test]
    fn a_changed_object_is_read_whole_at_once_and_refused() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let (kind, staged, dest) = existing(tmp.path(), b"content");
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 1);
        // The same size and modification time, other bytes: the change time
        // moved, so it is read and refused.
        let mtime = std::fs::metadata(&dest).unwrap().modified().unwrap();
        let ctime = |p: &Path| {
            use std::os::unix::fs::MetadataExt;
            let m = std::fs::metadata(p).unwrap();
            (m.ctime(), m.ctime_nsec())
        };
        let was = ctime(&dest);
        std::fs::write(&dest, b"CONTENT").unwrap();
        let f = std::fs::OpenOptions::new().write(true).open(&dest).unwrap();
        f.set_times(std::fs::FileTimes::new().set_modified(mtime))
            .unwrap();
        while ctime(&dest) == was {
            // a coarse clock: touch the inode until its change time moves
            std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        assert_eq!(std::fs::metadata(&dest).unwrap().modified().unwrap(), mtime);
        let before = object_reads();
        let err = verify_existing(&kind, &staged, &dest).unwrap_err();
        assert_eq!(object_reads(), before + 1);
        assert!(
            format!("{err:#}").contains("it was not replaced"),
            "{err:#}"
        );
        // Another size: the same.
        std::fs::write(&dest, b"longer content").unwrap();
        assert!(verify_existing(&kind, &staged, &dest).is_err());
        // Its content back but writable by the group: read whole every time.
        std::fs::write(&dest, b"content").unwrap();
        std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o620)).unwrap();
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 1);
        assert_eq!(reads(&kind, &staged, &dest).unwrap(), 1);
        // Nothing new was kept: only the entry of its first read is there,
        // and it no longer matches.
        assert_eq!(verified::len(), 1);
    }

    #[test]
    fn the_objects_kept_are_bounded() {
        let tmp = tempfile::tempdir().unwrap();
        let (_, _, dest) = existing(tmp.path(), b"content");
        let key = verified::Key::of(&std::fs::symlink_metadata(&dest).unwrap());
        let begun = std::time::SystemTime::now();
        for i in 0..verified::LIMIT {
            verified::remember(&tmp.path().join(i.to_string()), key, key, begun);
        }
        assert_eq!(verified::len(), verified::LIMIT);
        // Full and none old: all go, the new one stays.
        verified::remember(&tmp.path().join("new"), key, key, begun);
        assert_eq!(verified::len(), 1);
        for i in 0..verified::LIMIT - 1 {
            verified::remember(&tmp.path().join(i.to_string()), key, key, begun);
        }
        // One that is there already takes no room.
        verified::remember(&tmp.path().join("new"), key, key, begun);
        assert_eq!(verified::len(), verified::LIMIT);
        // Full with old ones: only those go.
        verified::age(verified::TTL);
        verified::remember(&tmp.path().join("fresh"), key, key, begun);
        assert_eq!(verified::len(), 1);
        // A key that moved during the read is not kept.
        let moved = verified::Key::of(&std::fs::symlink_metadata(tmp.path()).unwrap());
        verified::remember(&tmp.path().join("moved"), key, moved, begun);
        assert_eq!(verified::len(), 1);
    }

    /// Each capture is a process of its own: what one read whole is kept in
    /// the store, and the next one, in a new process, reads only the rest.
    #[test]
    fn the_next_process_takes_the_objects_a_capture_read_whole_from_the_store() {
        let (_tmp, store, stager) = setup();
        let (had, _) = store.put_reader(&mut &b"one"[..]).unwrap();
        let capture = |stager: &Stager| {
            stager.put_reader(&mut &b"one"[..], |_, _| Ok(())).unwrap();
            let before = object_reads();
            stager.install(&store, &|_| Ok(())).unwrap();
            object_reads() - before
        };
        assert_eq!(capture(&stager), 1);
        let file = store.root().join(verified::FILE);
        let text = std::fs::read_to_string(&file).unwrap();
        assert_eq!(text.lines().count(), 1);
        assert!(text.starts_with(&format!("{}/{had} ", &had[..2])), "{text}");
        // Nothing new kept: the file is not written again.
        std::fs::remove_file(&file).unwrap();
        assert_eq!(capture(&stager), 0);
        assert!(!file.exists());
        verified::save(store.root()).unwrap();
        assert!(!file.exists());
        // A new process reads the file before its install.
        verified::forget();
        verified::save(store.root()).unwrap();
        assert_eq!(capture(&stager), 1);
        verified::restart();
        assert_eq!(capture(&stager), 0);
    }

    #[test]
    fn a_line_of_the_store_that_does_not_stand_is_skipped() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let (_, _, dest) = existing(root, b"content");
        let key = verified::Key::of(&std::fs::symlink_metadata(&dest).unwrap());
        let objects = root.join("objects");
        std::fs::create_dir(&objects).unwrap();
        let line = |name: &str| {
            // the key of `dest`, written as `save` writes it
            verified::remember(&objects.join(name), key, key, std::time::SystemTime::now());
            verified::save(root).unwrap();
            let text = std::fs::read_to_string(root.join(verified::FILE)).unwrap();
            verified::restart();
            text.lines().next().unwrap().to_string()
        };
        let good = line("aa/bb");
        let fields: Vec<&str> = good.split(' ').collect();
        assert_eq!(fields.len(), 10, "{good}");
        let now: u64 = fields[9].parse().unwrap();
        let with_at = |at: u64| format!("{} {at}", fields[..9].join(" "));
        let day = u64::try_from(verified::TTL.as_millis()).unwrap();
        let lines = [
            good.replacen("aa/bb", "../bb", 1),
            good.replacen("aa/bb", "/aa/bb", 1),
            good.replacen("aa/bb", "", 1),
            good.replacen(&format!(" {}", fields[1]), " x", 1),
            good.replacen(&format!(" {}", fields[8]), " -1", 1),
            fields[..5].join(" "),
            with_at(now - day),
            with_at(now + 60_000),
            "\u{fffd}".to_string(),
            good.replacen("aa/bb", "cc/dd", 1),
        ];
        std::fs::write(root.join(verified::FILE), lines.join("\n")).unwrap();
        verified::load(root);
        assert_eq!(verified::len(), 1);
        // the one that stands is taken
        assert!(verified::holds(
            &objects.join("cc/dd"),
            &std::fs::symlink_metadata(&dest).unwrap()
        ));
        // read once per process
        std::fs::remove_file(root.join(verified::FILE)).unwrap();
        verified::forget();
        verified::load(root);
        assert_eq!(verified::len(), 0);
        // a file the store cannot take is an error to the caller, who drops it
        let blocked = root.join("blocked");
        std::fs::create_dir(&blocked).unwrap();
        std::fs::create_dir(blocked.join(verified::FILE)).unwrap();
        verified::remember(
            &blocked.join("objects/aa/bb"),
            key,
            key,
            std::time::SystemTime::now(),
        );
        assert!(verified::save(&blocked).is_err());
        assert_eq!(std::fs::read_dir(&blocked).unwrap().count(), 1);
    }

    /// Asked before the first capture of a process: the store's file is not
    /// read, so every reused object is read whole.
    #[test]
    fn a_complete_verification_asked_first_does_not_take_the_stores_file() {
        let (_tmp, store, stager) = setup();
        store.put_reader(&mut &b"one"[..]).unwrap();
        let capture = || {
            stager.put_reader(&mut &b"one"[..], |_, _| Ok(())).unwrap();
            let before = object_reads();
            stager.install(&store, &|_| Ok(())).unwrap();
            object_reads() - before
        };
        assert_eq!(capture(), 1);
        verified::restart();
        crate::source::verify_reused_objects_fully();
        assert_eq!(capture(), 1);
        assert_eq!(capture(), 0);
    }

    #[test]
    fn a_temporary_file_left_by_a_killed_writer_goes_once_it_is_old() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let old = root.join(format!(".{}.tmp-1-0", verified::FILE));
        let young = root.join(format!(".{}.tmp-2-0", verified::FILE));
        let other = root.join("retention.db");
        for p in [&old, &young, &other] {
            std::fs::write(p, b"x").unwrap();
        }
        let long_ago = std::time::SystemTime::now() - verified::STALE_TEMPORARY;
        for p in [&old, &other] {
            let f = std::fs::OpenOptions::new().write(true).open(p).unwrap();
            f.set_times(std::fs::FileTimes::new().set_modified(long_ago))
                .unwrap();
        }
        verified::sweep_stale_temporaries(root);
        assert!(!old.exists() && young.exists() && other.exists());
        verified::sweep_stale_temporaries(&root.join("missing"));
    }
}
