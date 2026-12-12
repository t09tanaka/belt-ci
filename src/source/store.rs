//! The runner's private store of captured sources: local-ci's
//! [`ObjectStore`] under the state directory, plus what the runner adds to it
//! (the per-run record, difference planning, and verified receiving).

use super::classify::source_id_of_ci;
use super::commit::{run as git_run, says as git_says};
use super::diff::{check_blob, is_blob_hash, missing_blobs, BlobWant};
use super::safety::{check_entries, check_rel_path};
use crate::ids::RunId;
use anyhow::{bail, Context, Result};
use local_ci::source::{
    export_with_basis, import_objects_for, materialize_from, materialize_onto, seal_manifest,
    LaidSource, ObjectStore, SourceError, SourceKind, SourceManifest as CiManifest, MAX_HAVE,
    SCHEMA_VERSION,
};
use local_ci::ExecContext;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

/// What a peer's store holds: the question a transfer plan asks of it.
pub trait Inventory {
    fn has_blob(&self, hash: &str) -> bool;
    fn has_manifest(&self, ci_source_id: &str) -> bool;
    /// Is the commit among the peer's Git objects (the repository the bundle
    /// is unpacked into)? A manifest says nothing about this.
    fn has_commit(&self, sha: &str) -> bool;
}

/// What to send so that a peer can hold `manifest` complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferPlan {
    /// The sources (the requested one and the submodule captures below it)
    /// the peer lacks, leaf first: a manifest is published after the ones it
    /// names.
    pub manifests: Vec<String>,
    /// Blobs the peer lacks, over all those sources, each once.
    pub blobs: Vec<BlobWant>,
    /// The requested source has an execution commit and the peer's Git
    /// objects do not hold it, or the origin base it records (a bundle goes
    /// with it). Decided on the objects, not on whether the manifest is
    /// there: a manifest can arrive without its commits.
    pub bundle: bool,
}

#[derive(Debug, Clone)]
pub struct SourceStore {
    inner: ObjectStore,
    pub(crate) retention: super::retention::Index,
}

/// A peer as a transfer sees it: its source store, and the Git repository the
/// bundles are unpacked into (the worker's clone of the repository; none when
/// the peer has none yet).
pub struct Peer<'a> {
    pub store: &'a SourceStore,
    pub objects: Option<&'a ObjectsRepo>,
}

impl Inventory for Peer<'_> {
    fn has_blob(&self, hash: &str) -> bool {
        self.store.has_blob(hash)
    }
    fn has_manifest(&self, ci_source_id: &str) -> bool {
        matches!(self.store.manifest(ci_source_id), Ok(Some(_)))
    }
    fn has_commit(&self, sha: &str) -> bool {
        self.objects.is_some_and(|o| o.has_commit(sha))
    }
}

/// Where the commit of a source is kept (local-ci's names).
/// Pages of completed claim rows one call deletes (spec 25.8 5b (h)3).
const CLAIM_PAGES: u32 = 8;
const SNAPSHOTS: &str = "refs/local-ci/snapshots/";
/// Where the commit around the index tree of a source is kept.
const INDEXES: &str = "refs/local-ci/index/";
/// Where the origin base of a source is kept when the history of its
/// execution commit does not hold it.
const BASES: &str = "refs/local-ci/base/";

/// A ref an import of a bundle sets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportRef {
    pub name: String,
    /// The source whose snapshot it is (`None`: the index or base ref).
    pub snapshot_of: Option<String>,
    /// The commit a manifest names for it (`None`: the index ref, which no
    /// manifest names by its commit).
    pub commit: Option<String>,
}

impl ImportRef {
    /// The source the ref is of: the one whose snapshot it is, or whose
    /// index or origin base it is.
    pub fn source(&self) -> Option<&str> {
        self.snapshot_of.as_deref().or_else(|| {
            self.name
                .strip_prefix(INDEXES)
                .or_else(|| self.name.strip_prefix(BASES))
        })
    }
}

fn is_hex40(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}

/// The Git repository on the receiving side that holds the objects of the
/// sources it received: the worker's canonical clone of the repository.
/// Nothing is fetched from the network: a bundle brings the history the
/// clone lacks, and what it is built on has to be in the clone already (the
/// first one is built on nothing).
#[derive(Debug, Clone)]
pub struct ObjectsRepo {
    env: BTreeMap<String, String>,
    dir: PathBuf,
}

impl ObjectsRepo {
    pub fn new(env: BTreeMap<String, String>, dir: PathBuf) -> Self {
        ObjectsRepo { env, dir }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn has_commit(&self, sha: &str) -> bool {
        is_hex40(sha)
            && git_run(
                &self.env,
                &self.dir,
                &["cat-file", "-e", &format!("{sha}^{{commit}}")],
            )
            .is_ok()
    }

    /// Unpack the bundle of `m` into the repository, and check what it
    /// brought against the manifests (local-ci's `import_objects_for`; the
    /// manifests are verified first). `nested` holds the manifests of the
    /// dirty submodules below `m`, at every depth, and no other: the
    /// snapshot ref of each must be the commit its manifest names, with the
    /// tree it names, and the gitlinks at every level must agree. The store
    /// of this host is not asked, so a receiver that has published none of
    /// them yet checks the same as one that has.
    ///
    /// A bundle that is refused leaves no ref behind that was not there.
    /// Imports into one repository must not run at once: the caller holds
    /// the repository's import lock (`Workspaces::import_lock`).
    pub fn receive_bundle(
        &self,
        bundle: &Path,
        m: &CiManifest,
        nested: &[CiManifest],
    ) -> Result<()> {
        verify_manifest(m)?;
        for n in nested {
            verify_manifest(n)?;
        }
        import_objects_for(
            &ExecContext::new(self.env.clone()),
            &self.dir,
            bundle,
            m,
            nested,
        )?;
        Ok(())
    }

    /// The execution commit of `m` is reachable from the snapshot ref the
    /// bundle was unpacked under, and has the recorded tree.
    pub fn check_reachable(&self, m: &CiManifest) -> Result<()> {
        let Some(commit) = &m.execution_commit else {
            return Ok(());
        };
        self.check_snapshot(&m.source_id, commit, m.worktree_tree.as_deref())
    }

    /// [`Self::check_reachable`] from the three things it reads of a manifest.
    ///
    /// The error is a [`SourceError::Corrupt`] when the answer is "no" (the
    /// commit or the ref is not here, the one is not below the other, the
    /// tree is another). A Git that could not be asked is another error.
    pub fn check_snapshot(
        &self,
        ci_source_id: &str,
        commit: &str,
        tree: Option<&str>,
    ) -> Result<()> {
        if !is_hex40(commit) {
            return Err(corrupt(format!("not a commit id: {commit:?}")));
        }
        if source_id_of_ci(ci_source_id).is_none() {
            return Err(corrupt(format!("not a source id: {ci_source_id:?}")));
        }
        let r = format!("{SNAPSHOTS}{ci_source_id}");
        let unreachable = || {
            corrupt(format!(
                "{ci_source_id}: the execution commit {commit} is not reachable in the receiving objects"
            ))
        };
        // Is the commit here, is the ref here, is the one below the other:
        // each a question Git answers with 0 or 1. Whatever else Git fails
        // with says nothing about the source.
        if self.ref_value(&format!("{commit}^{{commit}}"))?.is_none() {
            return Err(unreachable());
        }
        // The commit is here and the ref is not: someone removed the ref
        // (spec 25.8 5b (h)8). The receipt is not refused for it.
        if self.ref_value(&format!("{r}^{{commit}}"))?.is_none() {
            return Err(InputGone {
                source: ci_source_id.to_string(),
                missing: Vec::new(),
            }
            .into());
        }
        let below = git_says(
            &self.env,
            &self.dir,
            &["merge-base", "--is-ancestor", commit, &r],
        )?;
        if below.is_none() {
            return Err(unreachable());
        }
        if let Some(tree) = tree {
            let got = git_run(
                &self.env,
                &self.dir,
                &["rev-parse", &format!("{commit}^{{tree}}")],
            )?;
            if got != tree {
                return Err(corrupt(format!(
                    "commit {commit} has tree {got}, the manifest says {tree}"
                )));
            }
        }
        Ok(())
    }

    /// The refs an import of the bundle of `m` sets (see
    /// [`Self::receive_bundle`]): the snapshot of `m`, those of `nested`,
    /// the index ref when `m` has an index tree, and the base ref when `m`
    /// has an origin base (the bundle carries it only when the history of
    /// the execution commit does not hold it; one that was not set is not
    /// there to remove).
    pub fn import_refs(m: &CiManifest, nested: &[CiManifest]) -> Vec<ImportRef> {
        let mut out: Vec<ImportRef> = vec![];
        for n in std::iter::once(m).chain(nested) {
            if out
                .iter()
                .all(|r| r.snapshot_of.as_deref() != Some(&n.source_id))
            {
                out.push(ImportRef {
                    name: format!("{SNAPSHOTS}{}", n.source_id),
                    snapshot_of: Some(n.source_id.clone()),
                    commit: n.execution_commit.clone(),
                });
            }
        }
        if m.index_tree.is_some() {
            out.push(ImportRef {
                name: format!("{INDEXES}{}", m.source_id),
                snapshot_of: None,
                commit: None,
            });
        }
        if let Some(ob) = &m.origin_base {
            out.push(ImportRef {
                name: format!("{BASES}{}", m.source_id),
                snapshot_of: None,
                commit: Some(ob.commit.clone()),
            });
        }
        out
    }

    /// The commit `rev` names, `None` when it names none here. A Git that
    /// could not be asked is an error.
    pub fn ref_value(&self, rev: &str) -> Result<Option<String>> {
        git_says(
            &self.env,
            &self.dir,
            &["rev-parse", "--verify", "--quiet", rev],
        )
    }

    /// Remove the ref `name`, and only while it is at `commit`.
    pub fn drop_ref(&self, name: &str, commit: &str) -> Result<()> {
        git_run(&self.env, &self.dir, &["update-ref", "-d", name, commit]).map(|_| ())
    }

    /// The snapshots this repository holds: the source id of each snapshot
    /// ref, its tip, and the committer time of the tip's first parent (the
    /// commit the capture was made on; 0 when there is none). At most
    /// `limit` refs are read. The tip itself says nothing about when: a
    /// snapshot commit has a fixed date.
    pub fn snapshot_tips(&self, limit: usize) -> Result<Vec<(String, String, u64)>> {
        let out = git_run(
            &self.env,
            &self.dir,
            &[
                "for-each-ref",
                &format!("--count={limit}"),
                "--format=%(refname) %(objectname) %(parent)",
                SNAPSHOTS,
            ],
        )?;
        let mut tips = vec![];
        for line in out.lines() {
            let mut words = line.split(' ');
            let (Some(name), Some(tip)) = (words.next(), words.next()) else {
                continue;
            };
            let Some(id) = name.strip_prefix(SNAPSHOTS) else {
                continue;
            };
            if !is_hex40(tip) {
                continue;
            }
            let parent = words.next().filter(|p| is_hex40(p)).map(str::to_string);
            tips.push((id.to_string(), tip.to_string(), parent));
        }
        let parents: BTreeSet<&str> = tips.iter().filter_map(|t| t.2.as_deref()).collect();
        let mut when: BTreeMap<String, u64> = BTreeMap::new();
        if !parents.is_empty() {
            let mut args = vec!["log", "--no-walk=unsorted", "--format=%H %ct"];
            args.extend(parents.iter().copied());
            for line in git_run(&self.env, &self.dir, &args)?.lines() {
                if let Some((sha, ct)) = line.split_once(' ') {
                    when.insert(sha.to_string(), ct.trim().parse().unwrap_or(0));
                }
            }
        }
        Ok(tips
            .into_iter()
            .map(|(id, tip, parent)| {
                let at = parent.and_then(|p| when.get(&p).copied()).unwrap_or(0);
                (id, tip, at)
            })
            .collect())
    }

    /// Does a bundle with these prerequisites fit this repository: is every
    /// one of them here, with its whole history, below a ref? (What `git
    /// bundle verify` asks, apart from the bundle itself.)
    ///
    /// A ref is one under `refs/`: what a coordinator builds on comes from
    /// the snapshot refs ([`Self::snapshot_tips`]). `Ok(false)` is "no"; a
    /// Git that could not be asked is an error.
    ///
    /// The directory of the repository's objects (`.git/objects` of a
    /// repository with a work tree, `objects` of a bare one).
    fn objects_dir(&self) -> PathBuf {
        let git = self.dir.join(".git");
        if git.is_dir() {
            git.join("objects")
        } else {
            self.dir.join("objects")
        }
    }

    /// Take into this repository what a bundle brought into `from`, a
    /// scratch repository that borrows this one's objects
    /// (`Workspaces::rehearsal`, where the bundle was unpacked and checked):
    /// the objects `from` holds of its own (its packs and loose objects) are
    /// moved here, not unpacked a second time (both are on one file
    /// system), and then the refs of `names` that `from` has and this
    /// repository does not are fetched from it, all or none. Git finds
    /// every object here already and transfers nothing. (A ref of `names`
    /// this repository has is left as it is: the import into `from` held it
    /// to the commit it is at here.)
    ///
    /// A pack's index is moved last, so Git never sees a pack without it;
    /// an object that is here already stays as it is. On an error, what was
    /// moved stays (objects no ref names, which `git gc` prunes) and no ref
    /// was set: the caller unpacks the bundle here instead.
    pub fn adopt_from(&self, from: &ObjectsRepo, names: &[String]) -> Result<()> {
        move_objects(&from.objects_dir(), &self.objects_dir())?;
        let mut refspecs = vec![];
        for name in names {
            if from.ref_value(name)?.is_some() && self.ref_value(name)?.is_none() {
                refspecs.push(format!("{name}:{name}"));
            }
        }
        if refspecs.is_empty() {
            return Ok(());
        }
        let source = from.dir.to_string_lossy().into_owned();
        let mut args = vec![
            "-c",
            "gc.auto=0",
            "-c",
            "maintenance.auto=false",
            "fetch",
            "-q",
            "--no-tags",
            "--no-write-fetch-head",
            "--atomic",
            // (an absolute path: never taken for an option)
            &source,
        ];
        args.extend(refspecs.iter().map(String::as_str));
        git_run(&self.env, &self.dir, &args).map(|_| ())
    }

    /// Not `rev-list <p> --not --all`: that walk goes by commit date and
    /// stops a few commits after only refs are left to walk. A snapshot
    /// commit has a fixed date in 2001, so a commit below a snapshot ref and
    /// below no newer one was called missing. `for-each-ref --contains` walks
    /// from each ref until the question is settled, whatever the dates.
    pub fn holds_base(&self, prerequisites: &[String]) -> Result<bool> {
        if prerequisites.iter().any(|p| !is_hex40(p)) {
            return Ok(false);
        }
        for p in prerequisites {
            // `--contains` fails alike for a commit that is not here and for
            // a Git that could not be asked: tell the two apart first
            if self.ref_value(&format!("{p}^{{commit}}"))?.is_none() {
                return Ok(false);
            }
            let below = git_run(
                &self.env,
                &self.dir,
                &[
                    "for-each-ref",
                    "--count=1",
                    "--format=%(refname)",
                    "--contains",
                    p,
                ],
            )?;
            if below.is_empty() {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Bundle files one source keeps in the store at a time (one for each set
/// of commits a peer said it has). The oldest make room.
pub const MAX_BUNDLES_PER_SOURCE: usize = 4;

/// How long a bundle is kept for the next transfer that needs the same one
/// (the same source to another worker that holds the same commits, or the
/// next attempt of a transfer that was cut), counted from when it was
/// written. Sending it again does not keep it longer: a bundle that is bad
/// on disk and that no worker refuses in so many words is made anew after
/// this time.
pub const BUNDLE_REUSE: std::time::Duration = std::time::Duration::from_secs(600);

/// Bundle files the store keeps at most, of all sources: beyond this, the
/// ones written first go first.
pub const MAX_KEPT_BUNDLES: usize = 16;

/// A private repository of local-ci (`sources/git/<key>.git`) that no
/// published manifest names stays this long after it was last used (spec
/// 25.5, step 4): the history it holds is copied again by the next capture of
/// its repository otherwise.
pub const PRIVATE_REPO_IDLE: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);
/// The private repositories one retention page looks at, and removes at most.
const PRIVATE_REPOS_EXAMINED: usize = 16;
const PRIVATE_REPOS_REMOVED: usize = 4;
/// How long one retention page spends looking at private repositories (the
/// exclusive lock is held meanwhile; the deletion itself comes after it).
const PRIVATE_REPOS_WITHIN: std::time::Duration = std::time::Duration::from_secs(1);

/// What [`SourceStore::sweep_private_repos`] did.
#[derive(Debug, Default)]
pub(crate) struct PrivateRepoSweep {
    pub removed: u32,
    /// Kept because what they hold could not be read (or the sweep failed).
    pub kept: u32,
    /// The removed repositories, out of `git/` already, for the caller to
    /// delete once it released the lock.
    pub trash: Vec<PathBuf>,
}

/// The commits of `have` a bundle is cut at: the commit ids among them, each
/// once, the first [`MAX_HAVE`] of them.
fn bundle_basis(have: &[String]) -> Vec<String> {
    let mut basis: Vec<String> = vec![];
    for c in have.iter().filter(|c| is_hex40(c)) {
        if basis.len() == MAX_HAVE {
            break;
        }
        if !basis.contains(c) {
            basis.push(c.clone());
        }
    }
    basis
}

/// Is `name` a bundle file of a source cut at some commits (the source id,
/// `-`, 32 hex digits, `.bundle`)?
fn is_basis_bundle_name(name: &str) -> bool {
    name.strip_suffix(".bundle")
        .and_then(|stem| stem.rsplit_once('-'))
        .is_some_and(|(source, hex)| {
            source_id_of_ci(source).is_some()
                && hex.len() == 32
                && hex.bytes().all(|c| c.is_ascii_hexdigit())
        })
}

/// The shared `flock` of the `bundles/` directory itself (no lock file is
/// added): held while a bundle file is found, written, opened or removed
/// (one transfer's own source). Any number of holders, in this process and
/// in others, at once; it excludes [`BundlesExclusive`], so the sweep never
/// removes a file out from under one of them. Released when dropped.
///
/// Two holders that need the same bundle must not both make it: the caller
/// serializes them per source (the resident's per-source slot), and
/// [`SourceStore::export_bundle`] writes a temporary file and renames it,
/// so a holder of another process (a restarted resident's draining
/// export) that makes the same file at once replaces it whole, and a reader
/// that has the old one open keeps reading it.
pub struct BundlesShared(std::fs::File);
impl Drop for BundlesShared {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// The exclusive `flock` of the `bundles/` directory: no one else holds the
/// bundle files, so [`SourceStore::sweep_bundles`] (which removes the files
/// of other transfers) may run. Taken only with a `try` and only after the
/// shared lock is released; a sweep that does not get it is skipped (the
/// next transfer's sweep does it). Released when dropped.
pub struct BundlesExclusive(std::fs::File);
impl Drop for BundlesExclusive {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Move the objects of the object directory `from` into `to` (see
/// [`ObjectsRepo::adopt_from`]): the packs (`pack/pack-*`, the index of
/// each last; a `.keep` stays behind) and the loose objects. A name that is
/// in `to` already is the same object, and is not moved.
fn move_objects(from: &Path, to: &Path) -> Result<()> {
    let names = |dir: &Path| -> Result<Vec<String>> {
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
            Err(e) => return Err(e.into()),
        };
        let mut out = vec![];
        for entry in entries {
            if let Some(name) = entry?.file_name().to_str() {
                out.push(name.to_string());
            }
        }
        Ok(out)
    };
    let move_one = |from: &Path, to: &Path| -> Result<()> {
        if std::fs::symlink_metadata(to).is_err() {
            std::fs::rename(from, to)
                .with_context(|| format!("cannot move the object {}", from.display()))?;
        }
        Ok(())
    };
    let mut packs: Vec<String> = names(&from.join("pack"))?
        .into_iter()
        .filter(|n| n.starts_with("pack-") && !n.ends_with(".keep"))
        .collect();
    if !packs.is_empty() {
        std::fs::create_dir_all(to.join("pack"))?;
        // (the index last: Git uses a pack only when its index is there)
        packs.sort_by_key(|n| (n.ends_with(".idx"), n.clone()));
        for n in packs {
            move_one(&from.join("pack").join(&n), &to.join("pack").join(&n))?;
        }
    }
    let hex = |s: &str, len: usize| s.len() == len && s.bytes().all(|c| c.is_ascii_hexdigit());
    for shard in names(from)?.into_iter().filter(|n| hex(n, 2)) {
        let loose: Vec<String> = names(&from.join(&shard))?
            .into_iter()
            .filter(|n| hex(n, 38) || hex(n, 62))
            .collect();
        if loose.is_empty() {
            continue;
        }
        std::fs::create_dir_all(to.join(&shard))?;
        for n in loose {
            move_one(&from.join(&shard).join(&n), &to.join(&shard).join(&n))?;
        }
    }
    Ok(())
}

/// Remove a file; one that is gone already (another process removed it) is
/// not an error. Returns whether this call removed it.
fn remove_if_there(p: &Path) -> Result<bool> {
    match std::fs::remove_file(p) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

fn corrupt(what: impl Into<String>) -> anyhow::Error {
    SourceError::Corrupt { what: what.into() }.into()
}

/// A publication found something its manifest names gone from the store
/// (spec 25.8 5b (b), (h)8): a blob that is not there or is claimed for
/// deletion, a child source that is not received, or the snapshot ref of a
/// carried source that is not there while its commit is. Not a fault of what
/// was sent: the receipt is kept and the sender delivers again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputGone {
    /// The source (CI id) whose input is gone.
    pub source: String,
    /// The blobs (`sha256:` digests) that are not there.
    pub missing: Vec<String>,
}
impl std::fmt::Display for InputGone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: input is no longer in the store", self.source)?;
        if !self.missing.is_empty() {
            write!(f, " (blobs {})", self.missing.join(", "))?;
        }
        Ok(())
    }
}
impl std::error::Error for InputGone {}

/// The [`InputGone`] in `e`'s chain, if any.
pub fn input_gone(e: &anyhow::Error) -> Option<&InputGone> {
    e.chain().find_map(|c| c.downcast_ref::<InputGone>())
}

/// The largest blob [`SourceStore::read_small_blobs_verified`] reads into
/// memory (and a coordinator sends in a batch rather than on its own).
pub const SMALL_BLOB_MAX_BYTES: u64 = 128 * 1024;

/// Blobs read into memory by [`SourceStore::read_small_blobs_verified`],
/// with the mutation guard that keeps them in the store until this is
/// dropped.
pub struct SmallBlobs {
    pub blobs: Vec<SmallBlob>,
    _guard: super::retention::Guard,
}
impl SmallBlobs {
    /// The blobs, moved out: the guard stays in `self`, so they remain in the
    /// store until it is dropped.
    pub fn take_blobs(&mut self) -> Vec<SmallBlob> {
        std::mem::take(&mut self.blobs)
    }
}

pub struct SmallBlob {
    pub digest: crate::ids::Digest,
    pub data: Vec<u8>,
}

/// Verified descriptor and immutable transfer identity. Hashing never holds the
/// object or bundle in memory; callers must run this synchronous IO off executor threads.
pub struct UploadFile {
    pub file: SourceReader,
    pub digest: crate::ids::Digest,
    pub size: u64,
}

/// An opened reader owns its source lease through its final blocking read.
/// Intentional raw filesystem access by trusted callers is outside this API.
#[derive(Debug)]
pub struct SourceReader {
    file: std::fs::File,
    _guard: super::retention::Guard,
}
impl Read for SourceReader {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        self.file.read(bytes)
    }
}
impl Seek for SourceReader {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        self.file.seek(position)
    }
}
/// Scoped SDK access. No Deref/Clone exposes an unleased ObjectStore.
pub struct GuardedObjectStore<'a> {
    store: &'a SourceStore,
    /// `None` for an accepted attempt's supervisor: each call waits for its
    /// own shared lock instead of one lock held for the task's life.
    guard: Option<super::retention::Guard>,
}
impl GuardedObjectStore<'_> {
    pub fn object_path(&self, hash: &str) -> PathBuf {
        self.store.inner.object_path(hash)
    }
    pub fn manifest_path(&self, id: &str) -> PathBuf {
        self.store.inner.manifest_path(id)
    }
    /// S16 planning's SDK call must execute entirely inside this callback.
    /// Trusted crate code must not return cloned SDK handles from the scope.
    pub(crate) fn with_sdk<T>(
        &self,
        use_store: impl FnOnce(&ObjectStore) -> Result<T>,
    ) -> Result<T> {
        match &self.guard {
            Some(guard) => guard.ensure_sdk_available()?,
            // (spec 25.8 5b (a): the check waits for a deleting pass's step
            // and the lock goes with it; the task's reads after it need no
            // lock, since its source is referenced by its attempt's
            // non-terminal row, which the deleting pass reads, and a blob
            // it shares with another source is kept by that membership)
            None => self
                .store
                .mutation_guard_waiting()?
                .ensure_sdk_available()?,
        }
        use_store(&self.store.inner)
    }
}

impl SourceStore {
    /// `<state_dir>/sources`, private to this user.
    pub fn open(state_dir: &Path) -> Result<Self> {
        let inner = Self::open_root(state_dir)?;
        let retention = super::retention::Index::open(inner.root())?;
        Ok(SourceStore { inner, retention })
    }

    /// Blocking input/preflight only, before actor/admission ownership. The
    /// initial SH guard stays with the caller across all subsequent input IO.
    pub(crate) fn open_foreground(state_dir: &Path) -> Result<(Self, super::retention::Guard)> {
        let inner = Self::open_root(state_dir)?;
        let (retention, guard) = super::retention::Index::open_foreground(inner.root())?;
        Ok((SourceStore { inner, retention }, guard))
    }

    /// [`Self::open_foreground`] for the capture of `belt ci` and `belt
    /// submit` in the command's own process: waits up to 30 s for the shared
    /// guard instead of 2 s, as a collection pass may hold the lock
    /// exclusively for seconds, and nothing there answers within 5 s.
    pub(crate) fn open_capture(state_dir: &Path) -> Result<(Self, super::retention::Guard)> {
        let inner = Self::open_root(state_dir)?;
        let (retention, guard) = super::retention::Index::open_capture(inner.root())?;
        Ok((SourceStore { inner, retention }, guard))
    }

    fn open_root(state_dir: &Path) -> Result<ObjectStore> {
        let root = state_dir.join("sources");
        match std::fs::symlink_metadata(&root) {
            Ok(meta) => anyhow::ensure!(
                meta.is_dir() && !meta.file_type().is_symlink(),
                "unsafe source root"
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        let inner = ObjectStore::open(&root)?;
        std::fs::create_dir_all(root.join("runs"))?;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))?;
        Ok(inner)
    }

    /// Is the blob in the store? (Only a well-formed hash can be.)
    pub fn has_blob(&self, hash: &str) -> bool {
        let Ok(guard) = self.mutation_guard() else {
            return false;
        };
        guard.ensure_blob_available(hash).is_ok() && self.inner.has(hash)
    }

    /// The bytes the store holds under the hash, when it holds the blob.
    pub fn blob_size(&self, hash: &str) -> Option<u64> {
        let guard = self.mutation_guard().ok()?;
        guard.ensure_blob_available(hash).ok()?;
        std::fs::metadata(self.inner.object_path(hash))
            .ok()
            .filter(|m| m.is_file())
            .map(|m| m.len())
    }

    /// [`Self::blob_size`] for many blobs under one mutation guard and one
    /// connection to the index (each call of `blob_size` takes a lock and
    /// opens a connection): the size the store holds under each hash.
    pub fn blob_sizes<'a>(&self, hashes: impl IntoIterator<Item = &'a str>) -> Vec<Option<u64>> {
        let hashes: Vec<&str> = hashes.into_iter().collect();
        // (the guard is held across the reads of the files too)
        let Ok(guard) = self.mutation_guard() else {
            return vec![None; hashes.len()];
        };
        let Ok(available) = guard.blobs_available(hashes.iter().copied()) else {
            return vec![None; hashes.len()];
        };
        hashes
            .iter()
            .zip(available)
            .map(|(hash, available)| {
                available
                    .then(|| std::fs::metadata(self.inner.object_path(hash)).ok())
                    .flatten()
                    .filter(|m| m.is_file())
                    .map(|m| m.len())
            })
            .collect()
    }

    pub fn object_store(&self) -> Result<GuardedObjectStore<'_>> {
        Ok(GuardedObjectStore {
            store: self,
            guard: Some(self.mutation_guard()?),
        })
    }

    /// The SDK view of an accepted attempt's supervisor: no lock is held
    /// between its calls; each [`GuardedObjectStore::with_sdk`] waits for
    /// the shared lock for its check (spec 25.8 5b (a)).
    pub fn object_store_per_call(&self) -> GuardedObjectStore<'_> {
        GuardedObjectStore {
            store: self,
            guard: None,
        }
    }

    pub fn root(&self) -> &Path {
        self.inner.root()
    }

    /// A published manifest. `None` for a capture that never got to publish.
    pub fn manifest(&self, ci_source_id: &str) -> Result<Option<CiManifest>> {
        let guard = self.mutation_guard()?;
        self.manifest_under(&guard, ci_source_id)
    }

    /// [`Self::manifest`] under a shared lock the caller already holds, so
    /// acceptance does not take a second one.
    pub fn manifest_under(
        &self,
        guard: &super::retention::Guard,
        ci_source_id: &str,
    ) -> Result<Option<CiManifest>> {
        guard.ensure_source_available(ci_source_id)?;
        self.inner.load_manifest(ci_source_id)
    }

    /// The sources `m` is made of, leaf first: the captures of its
    /// submodules (nested ones included), then `m`. Each once.
    pub fn closure(&self, m: &CiManifest) -> Result<Vec<CiManifest>> {
        let guard = self.mutation_guard()?;
        guard.ensure_source_available(&m.source_id)?;
        fn walk(
            s: &SourceStore,
            m: &CiManifest,
            seen: &mut BTreeSet<String>,
            out: &mut Vec<CiManifest>,
        ) -> Result<()> {
            if !seen.insert(m.source_id.clone()) {
                return Ok(());
            }
            for sub in &m.submodules {
                if let Some(id) = &sub.source_id {
                    let nested = s.manifest(id)?.ok_or_else(|| {
                        corrupt(format!(
                            "submodule {}: manifest {id} is not in the store",
                            sub.path.display()
                        ))
                    })?;
                    walk(s, &nested, seen, out)?;
                }
            }
            out.push(m.clone());
            Ok(())
        }
        let mut out = vec![];
        walk(self, m, &mut BTreeSet::new(), &mut out)?;
        Ok(out)
    }

    /// What `peer` lacks to hold `ci_source_id` complete. Only a difference is
    /// listed: a peer that has everything gets an empty plan.
    pub fn plan_transfer(&self, ci_source_id: &str, peer: &dyn Inventory) -> Result<TransferPlan> {
        let m = self
            .manifest(ci_source_id)?
            .with_context(|| format!("{ci_source_id} is not in the store"))?;
        let sources = self.closure(&m)?;
        let mut manifests = vec![];
        let mut entries = vec![];
        for s in &sources {
            if !peer.has_manifest(&s.source_id) {
                manifests.push(s.source_id.clone());
            }
            entries.extend(s.object_manifest.entries.iter().cloned());
        }
        Ok(TransferPlan {
            bundle: m.execution_commit.as_deref().is_some_and(|c| {
                !peer.has_commit(c)
                    || m.origin_base
                        .as_ref()
                        .is_some_and(|ob| !peer.has_commit(&ob.commit))
            }),
            blobs: missing_blobs(&entries, |h| peer.has_blob(h)),
            manifests,
        })
    }

    /// Open a captured object without following links, verify SHA-256 with
    /// bounded reads, then rewind the same descriptor for upload.
    pub fn open_blob_verified(&self, hash: &str) -> Result<UploadFile> {
        let guard = self.mutation_guard()?;
        guard.ensure_blob_available(hash)?;
        let file = self.open_upload_file(&["objects", &hash[..2]], hash)?;
        let upload = verify_upload_file(file, guard)?;
        anyhow::ensure!(
            upload.digest == crate::ids::Digest::parse(&format!("sha256:{hash}"))?,
            "source blob digest mismatch"
        );
        Ok(upload)
    }
    /// Open a captured object for upload without reading it: no link is
    /// followed and its size must be `size`, but its bytes are not hashed here.
    /// The receiver stages the upload and compares the SHA-256 of the whole
    /// with `hash` before it keeps anything (`worker::blobs`, `append`), so a
    /// corrupt local object is refused there and never accepted; hashing it
    /// first would read the object twice (once to hash, once to send).
    pub fn open_blob_for_upload(&self, hash: &str, size: u64) -> Result<UploadFile> {
        let guard = self.mutation_guard()?;
        guard.ensure_blob_available(hash)?;
        let digest = crate::ids::Digest::parse(&format!("sha256:{hash}"))?;
        let file = self.open_upload_file(&["objects", &hash[..2]], hash)?;
        anyhow::ensure!(file.metadata()?.len() == size, "source blob size mismatch");
        Ok(UploadFile {
            file: SourceReader {
                file,
                _guard: guard,
            },
            digest,
            size,
        })
    }
    /// Read whole, verified blobs of at most [`SMALL_BLOB_MAX_BYTES`] each
    /// into memory, to be sent in one request. One mutation guard and one
    /// connection to the index serve all of them, and the guard stays in the
    /// result: while it is held no deleting pass (which needs the exclusive
    /// lock) can claim or remove any of them, so what was checked available
    /// here is still there when the bytes are sent. Every blob is read
    /// without following links, hashed, and compared with its name, its
    /// wanted size, and its file as before and after the read (as
    /// [`Self::open_blob_verified`] does). Run it off executor threads.
    pub fn read_small_blobs_verified(&self, wants: &[BlobWant]) -> Result<SmallBlobs> {
        let guard = self.mutation_guard()?;
        let available = guard.blobs_available(wants.iter().map(|w| w.hash.as_str()))?;
        let mut blobs = Vec::with_capacity(wants.len());
        for (want, available) in wants.iter().zip(available) {
            anyhow::ensure!(available, "source blob {} is not available", want.hash);
            anyhow::ensure!(
                want.size <= SMALL_BLOB_MAX_BYTES,
                "source blob is not small"
            );
            let file = self.open_upload_file(&["objects", &want.hash[..2]], &want.hash)?;
            let data = read_verified_small(file, want)?;
            blobs.push(SmallBlob {
                digest: crate::ids::Digest::parse(&format!("sha256:{}", want.hash))?,
                data,
            });
        }
        Ok(SmallBlobs {
            blobs,
            _guard: guard,
        })
    }

    /// Open only an export in this store's private bundles directory.
    pub fn open_bundle_verified(&self, path: &Path) -> Result<UploadFile> {
        let guard = self.mutation_guard()?;
        anyhow::ensure!(
            path.parent() == Some(self.root().join("bundles").as_path()),
            "bundle is outside the source store"
        );
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| corrupt("invalid bundle filename"))?;
        anyhow::ensure!(name.ends_with(".bundle"), "invalid bundle filename");
        verify_upload_file(self.open_upload_file(&["bundles"], name)?, guard)
    }
    fn open_upload_file(&self, dirs: &[&str], name: &str) -> Result<std::fs::File> {
        use rustix::fs::{open, openat, Mode, OFlags};
        let directory = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut dir: std::fs::File = open(self.root(), directory, Mode::empty())?.into();
        let root = dir.metadata()?;
        anyhow::ensure!(
            root.uid() == rustix::process::geteuid().as_raw() && root.mode() & 0o077 == 0,
            "unsafe source store directory"
        );
        for component in dirs {
            dir = openat(&dir, *component, directory, Mode::empty())?.into();
        }
        let file: std::fs::File = openat(
            &dir,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )?
        .into();
        let meta = file.metadata()?;
        anyhow::ensure!(
            meta.is_file()
                && meta.nlink() == 1
                && meta.uid() == rustix::process::geteuid().as_raw(),
            "unsafe source upload file"
        );
        Ok(file)
    }

    /// The bytes of a blob, to send.
    pub fn read_blob(&self, hash: &str) -> Result<Vec<u8>> {
        let guard = self.mutation_guard()?;
        guard.ensure_blob_available(hash)?;
        self.inner.read(hash)
    }

    /// Take in a blob that came from outside. It is stored only when its hash
    /// and size are what was asked for; the hash is computed here, not
    /// believed, and no more than the announced size is read.
    ///
    /// This is where a blob is checked: a blob in the store is under the hash
    /// of its own content, so `publish_received` only has to see that the
    /// blobs a manifest names are there with the size it says (the same hash
    /// cannot hold other content).
    pub fn ingest_blob(&self, want: &BlobWant, r: &mut impl Read) -> Result<()> {
        // Legacy intake cannot prove which publication owns this handoff.
        // Keep an independent durable token/root rather than a hash-global marker.
        let token = self.begin_import()?;
        self.ingest_blob_with_token(&token, want, r)
    }
    pub fn ingest_blob_with_token(
        &self,
        token: &super::retention::ImportToken,
        want: &BlobWant,
        r: &mut impl Read,
    ) -> Result<()> {
        let _mutation = self.mutation_guard()?;
        if !is_blob_hash(&want.hash) {
            return Err(corrupt(format!("not a blob hash: {:?}", want.hash)));
        }
        // import_blob checks the publication claim in the same write
        // transaction that binds the blob to this transfer.
        self.retention.import_blob(token, &want.hash)?;
        let mut r = r.take(want.size.saturating_add(1));
        let (_, n) = self.inner.put_reader_checked(&mut r, |actual, size| {
            if size > want.size {
                return Err(corrupt(format!(
                    "blob {} is longer than the announced {} bytes",
                    want.hash, want.size
                )));
            }
            check_blob(want, actual, size)?;
            Ok(())
        })?;
        // the file is placed: count it (spec 25.8 5b (c))
        self.retention.placed(&format!("b:{}", want.hash), n)?;
        Ok(())
    }

    /// [`Self::ingest_blob_with_token`] for a group of blobs, each read from
    /// its reader: the rows that bind them to the transfer are written in
    /// one transaction, the files are made durable together before any of
    /// them is renamed into place, and their sizes are counted in one more
    /// transaction (the same order as one blob at a time: bound, placed,
    /// counted). Each blob is hashed here, from what its reader yields.
    pub fn ingest_blobs_with_token<R: Read>(
        &self,
        token: &super::retention::ImportToken,
        blobs: &mut [(BlobWant, R)],
    ) -> Result<()> {
        self.ingest_blobs_until(token, blobs, false)
    }

    /// [`Self::ingest_blobs_with_token`]; with `stop_before_count` the
    /// ingest stops with an error after the files are in place and before
    /// their sizes are counted (what a process killed there leaves), so that
    /// a test can look at a resumption from that state.
    pub fn ingest_blobs_until<R: Read>(
        &self,
        token: &super::retention::ImportToken,
        blobs: &mut [(BlobWant, R)],
        stop_before_count: bool,
    ) -> Result<()> {
        let _mutation = self.mutation_guard()?;
        if let Some((want, _)) = blobs.iter().find(|(w, _)| !is_blob_hash(&w.hash)) {
            return Err(corrupt(format!("not a blob hash: {:?}", want.hash)));
        }
        let hashes: Vec<&str> = blobs.iter().map(|(w, _)| w.hash.as_str()).collect();
        self.retention.import_blobs(token, &hashes)?;
        let wants: Vec<BlobWant> = blobs.iter().map(|(w, _)| w.clone()).collect();
        let mut readers: Vec<_> = blobs
            .iter_mut()
            .map(|(w, r)| r.take(w.size.saturating_add(1)))
            .collect();
        let placed = self
            .inner
            .put_readers_checked(&mut readers, |i, actual, size| {
                let want = &wants[i];
                if size > want.size {
                    return Err(corrupt(format!(
                        "blob {} is longer than the announced {} bytes",
                        want.hash, want.size
                    )));
                }
                check_blob(want, actual, size)?;
                Ok(())
            })?;
        if stop_before_count {
            bail!("stopped after the files were placed, before they were counted");
        }
        let counted: Vec<(String, u64)> = wants
            .iter()
            .zip(placed)
            .map(|(w, (_, n))| (format!("b:{}", w.hash), n))
            .collect();
        self.retention.placed_many(&counted)?;
        Ok(())
    }

    /// [`Self::ingest_blobs_until`] for files this host staged and synced
    /// (a worker's received files, `incoming/<source>/files/`), on the file
    /// system of the store: each is read once and checked as a reader is
    /// (hash and size), then moved to its name in the store, without a
    /// second copy or a second sync of its bytes (local-ci's
    /// `put_files_checked`; one that cannot be moved is copied). What is
    /// left of the files is for the caller to remove once this returns. A
    /// process killed in between leaves files in the store that are not
    /// counted, as with readers; the staged names of the ones moved are
    /// gone, and a resumed receipt finds those files in the store.
    pub fn ingest_staged_until(
        &self,
        token: &super::retention::ImportToken,
        blobs: &[(BlobWant, PathBuf)],
        stop_before_count: bool,
    ) -> Result<()> {
        let _mutation = self.mutation_guard()?;
        if let Some((want, _)) = blobs.iter().find(|(w, _)| !is_blob_hash(&w.hash)) {
            return Err(corrupt(format!("not a blob hash: {:?}", want.hash)));
        }
        let hashes: Vec<&str> = blobs.iter().map(|(w, _)| w.hash.as_str()).collect();
        self.retention.import_blobs(token, &hashes)?;
        let paths: Vec<PathBuf> = blobs.iter().map(|(_, p)| p.clone()).collect();
        let placed = self.inner.put_files_checked(&paths, |i, actual, size| {
            let want = &blobs[i].0;
            if size > want.size {
                return Err(corrupt(format!(
                    "blob {} is longer than the announced {} bytes",
                    want.hash, want.size
                )));
            }
            check_blob(want, actual, size)?;
            Ok(())
        })?;
        if stop_before_count {
            bail!("stopped after the files were placed, before they were counted");
        }
        let counted: Vec<(String, u64)> = blobs
            .iter()
            .zip(placed)
            .map(|((w, _), (_, n))| (format!("b:{}", w.hash), n))
            .collect();
        self.retention.placed_many(&counted)?;
        Ok(())
    }

    /// Make a manifest that came from outside visible, after checking it: the
    /// seal, every path, hash and mode, and that everything it names (blobs of
    /// the right size, the submodule captures) is already in the store, and,
    /// for a source with an execution commit, that the commit is reachable in
    /// `objects` (the bundle has been unpacked; see
    /// [`ObjectsRepo::receive_bundle`]). The manifest file is written last, by
    /// rename, so a source that can be loaded is complete; a transfer that
    /// stops earlier leaves nothing visible and can be resumed with the same
    /// plan.
    pub fn publish_received(&self, m: &CiManifest, objects: Option<&ObjectsRepo>) -> Result<()> {
        self.publish_received_as(m, objects, true)
    }
    /// `published` says `m` is the requested source of its receipt, not a
    /// submodule's source the receipt carries: only such a root records the
    /// time and the `clone_ref` rows (spec 25.8 5b (c), (e)).
    fn publish_received_as(
        &self,
        m: &CiManifest,
        objects: Option<&ObjectsRepo>,
        published: bool,
    ) -> Result<()> {
        verify_manifest(m)?;
        if m.execution_commit.is_some() {
            match objects {
                Some(o) => o.check_reachable(m)?,
                None => {
                    return Err(corrupt(format!(
                        "{}: no receiving objects to hold its execution commit",
                        m.source_id
                    )))
                }
            }
        }
        self.publish_checked(m, published)
    }

    /// `publish_received` for the sources of a transfer, in plan order (leaf
    /// first, the requested source last). The objects are required for the
    /// requested source and for the dirty submodules below it: the bundle
    /// carries their commits. A clean submodule's capture has an execution
    /// commit too, but the bundle does not carry it (its files are in the
    /// blobs and its revision is in the parent's tree), so it is not asked
    /// for.
    pub fn publish_received_all(
        &self,
        manifests: &[CiManifest],
        objects: Option<&ObjectsRepo>,
    ) -> Result<()> {
        let mut carried: BTreeSet<&str> = BTreeSet::new();
        if let Some(last) = manifests.last() {
            carried.insert(&last.source_id);
        }
        for m in manifests {
            for sub in m.submodules.iter().filter(|s| s.dirty) {
                if let Some(id) = &sub.source_id {
                    carried.insert(id);
                }
            }
        }
        let last = manifests.last().map(|m| m.source_id.as_str());
        for m in manifests {
            let published = Some(m.source_id.as_str()) == last;
            if carried.contains(m.source_id.as_str()) {
                self.publish_received_as(m, objects, published)?;
            } else {
                self.publish_checked(m, published)?;
            }
        }
        Ok(())
    }

    /// One step of [`Self::publish_received_all`], for a caller that holds
    /// one manifest at a time: `carried` says whether the bundle carries the
    /// commit of `m` (the requested source, or a dirty submodule's capture);
    /// `requested` says `m` is the requested source.
    pub fn publish_received_one(
        &self,
        m: &CiManifest,
        carried: bool,
        requested: bool,
        objects: Option<&ObjectsRepo>,
    ) -> Result<()> {
        if carried {
            self.publish_received_as(m, objects, requested)
        } else {
            self.publish_checked(m, requested)
        }
    }

    pub fn publish_received_with_token(
        &self,
        token: &super::retention::ImportToken,
        m: &CiManifest,
        objects: Option<&ObjectsRepo>,
    ) -> Result<()> {
        let _guard = self.mutation_guard()?;
        let root = self.import_publication_root(token, &m.source_id)?;
        verify_manifest(m)?;
        if m.execution_commit.is_some() {
            objects
                .context("no receiving objects to hold execution commit")?
                .check_reachable(m)?;
        }
        self.publish_checked_root(m, &root, true)?;
        self.finish_import(token, &m.source_id)
    }
    /// Whether source `id` is in the store: the index has the root
    /// `receive:<id>` and its `source` is `id` (spec 25.8 5b (b)). The file
    /// is not looked at, except that while the legacy registration is
    /// pending a manifest file with no `m:` row counts as present (unless
    /// the registration abandoned its root). Call under
    /// a shared mutation lock (`_held`).
    pub fn received(&self, _held: &super::retention::Guard, id: &str) -> Result<bool> {
        if self.retention.received_row_foreground(id)? {
            return Ok(true);
        }
        if !self.retention.legacy_registration_pending_foreground()? {
            return Ok(false);
        }
        // (a manifest the legacy registration has not finished may have its
        // `m:` row already: its file decides, as before the registration)
        if !self.retention.legacy_queued(id)? && self.retention.has_object(&format!("m:{id}"))? {
            return Ok(false);
        }
        // (review round 4, L-B: one the registration abandoned, its
        // manifest invalid or a blob missing, is not here)
        if self.retention.legacy_abandoned(id)? {
            return Ok(false);
        }
        Ok(self.inner.manifest_path(id).is_file())
    }
    /// The acceptance of an attempt that names `id` is committed: its
    /// `received` root gets the time now (spec 25.8 5b (c)). Call under a
    /// shared mutation lock (`_held`).
    pub fn touch_received(&self, _held: &super::retention::Guard, id: &str) -> Result<()> {
        self.retention
            .touch_received(id, crate::platform::clock::wall_ms())
    }
    /// The completed claim rows an older version kept (`done=1`) are
    /// deleted, a page of 1,000 per transaction and at most
    /// [`CLAIM_PAGES`] pages per call (spec 25.8 5b (h)3). They are inert,
    /// so the shared lock is enough. `Ok(true)` when none are left.
    pub fn forget_completed_claims(&self) -> Result<bool> {
        let _held = self.mutation_guard()?;
        let gone = self.retention.forget_completed_claims(1000, CLAIM_PAGES)?;
        Ok(gone < 1000 * u64::from(CLAIM_PAGES))
    }
    /// The worker's periodic pages of the stage 5b fills (spec 25.8 5b (c),
    /// (e), (h)5), under the shared lock taken without waiting (a busy store
    /// leaves them for the next tick): 1,000 object rows of `bytes`, 32
    /// roots of `clone_ref`, 32 manifests of the legacy registration.
    /// Returns whether all three are finished.
    /// `import_lock` tries a clone's import lock (the `clone_ref` fill
    /// writes a clone's rows under it).
    pub fn fill_retention_pages(
        &self,
        import_lock: super::retention::ImportLock<'_>,
    ) -> Result<bool> {
        let _held = self.mutation_guard()?;
        // (each fill goes on its own: one that fails is logged, and the
        // others still run)
        let page = |what: &str, done: Result<bool>| match done {
            Ok(done) => done,
            Err(error) => {
                eprintln!("source store {what} page: {error:#}");
                false
            }
        };
        let bytes = page("bytes fill", self.retention.fill_bytes(1000));
        let recount = page("bytes recount", self.retention.recount_bytes(1000));
        let refs = page(
            "clone_ref fill",
            self.retention.fill_clone_refs(32, 64 << 20, import_lock),
        );
        let legacy = page("legacy registration", self.retention.register_legacy());
        Ok(bytes && recount && refs && legacy)
    }
    /// The total of the counted object files (spec 25.8 5b (c)), `None`
    /// while it waits for the recount.
    pub fn store_bytes(&self) -> Result<Option<u64>> {
        self.retention.store_bytes()
    }
    /// At the worker's start, under `agent.lock` and before anything is
    /// received (spec 25.8 5b (h)1 (ii)): the `receive:%` roots with no
    /// source are settled under the exclusive mutation lock, waited for up
    /// to 120 s. One whose manifest file is there, is that source's and
    /// whose blobs and children are in the store finishes its registration;
    /// any other is abandoned with its graph rows (its members go by the
    /// later passes). Nothing is done when the lock is not had in time (the
    /// gate stays closed while such a root exists, so nothing is deleted
    /// meanwhile) or when the store holds a parent's root. Returns
    /// `(registered, abandoned)`, or `None` when it did not run.
    pub fn settle_empty_receive_roots(&self) -> Result<Option<(u32, u32)>> {
        // (looked at first without the lock: with nothing to settle, or in a
        // store with a parent's root, whose owner may hold its shared lock
        // for long, the start does not wait at all)
        if self.retention.holds_parent_roots()? || self.retention.empty_receive_roots(1)?.is_empty()
        {
            return Ok(None);
        }
        let Some(exclusive) = self.retention.guard_exclusive_waiting(
            std::time::Duration::from_secs(120),
            "the settling of empty receive roots",
        )?
        else {
            return Ok(None);
        };
        if self.retention.holds_parent_roots()? {
            return Ok(None);
        }
        let (mut registered, mut abandoned) = (0, 0);
        let mut seen = BTreeSet::new();
        loop {
            let roots = self.retention.empty_receive_roots(1000)?;
            let fresh: Vec<_> = roots
                .into_iter()
                .filter(|r| seen.insert(r.clone()))
                .collect();
            if fresh.is_empty() {
                break;
            }
            for root in fresh {
                let id = root.trim_start_matches("receive:");
                // (a registration that fails, e.g. on a grandchild manifest
                // gone since, abandons that root only: one root never stops
                // the settlement or the start-up cleanup after it)
                let proven = self.settled_manifest(&exclusive, id).is_some_and(|m| {
                    self.retention
                        .register_published(&root, std::sync::Arc::new(m))
                        .is_ok()
                });
                if proven {
                    registered += 1;
                } else if self.retention.abandon_empty_receive_root(&root)? {
                    abandoned += 1;
                }
            }
        }
        Ok(Some((registered, abandoned)))
    }
    /// The manifest of `id` when its file proves a whole publication: the
    /// file is that source's valid manifest, its blobs are here with their
    /// sizes, and its children are published. Read under the caller's
    /// exclusive lock (no other guard is taken).
    fn settled_manifest(&self, held: &super::retention::Guard, id: &str) -> Option<CiManifest> {
        let path = self.inner.manifest_path(id);
        let meta = std::fs::symlink_metadata(&path).ok()?;
        // (the limit a receipt takes a manifest under)
        let limit = crate::worker::blob_policy::BlobLimits::default().max_manifest_bytes;
        if !meta.is_file() || meta.len() > limit {
            return None;
        }
        let m: CiManifest = serde_json::from_slice(&std::fs::read(&path).ok()?).ok()?;
        if m.source_id != id || verify_manifest(&m).is_err() {
            return None;
        }
        let blobs = m.object_manifest.entries.iter().all(|e| {
            std::fs::symlink_metadata(self.inner.object_path(&e.hash))
                .is_ok_and(|b| b.is_file() && b.len() == e.size)
        });
        let children = m.submodules.iter().all(|s| match &s.source_id {
            // (the predicate publication uses, spec 25.8 5b (b))
            Some(child) => self.received(held, child).unwrap_or(false),
            None => true,
        });
        (blobs && children).then_some(m)
    }
    /// Whether the manifest file of `id` is there (no index looked at).
    pub fn manifest_file_present(&self, id: &str) -> bool {
        std::fs::symlink_metadata(self.inner.manifest_path(id)).is_ok_and(|m| m.is_file())
    }
    fn publish_checked(&self, m: &CiManifest, published: bool) -> Result<()> {
        self.publish_checked_root(m, &format!("receive:{}", m.source_id), published)
    }
    fn publish_checked_root(&self, m: &CiManifest, root: &str, published: bool) -> Result<()> {
        let mutation = self.mutation_guard()?;
        mutation.ensure_sdk_available()?;
        mutation.ensure_source_available(&m.source_id)?;
        verify_manifest(m)?;
        // Blobs that are not there are gathered: the answer names them all
        // (spec 25.8 5b (b)). A pending deletion claim fences the whole
        // publication above (`ensure_sdk_available`), which is retried.
        // (every blob is asked of the index on one connection, not on one
        // each: the answers, and the error of the first that is not
        // available, are the same)
        mutation
            .ensure_blobs_available(m.object_manifest.entries.iter().map(|e| e.hash.as_str()))?;
        let mut missing = Vec::new();
        for e in &m.object_manifest.entries {
            let p = self.inner.object_path(&e.hash);
            match std::fs::metadata(&p) {
                Ok(meta) if meta.len() == e.size => {}
                Ok(meta) => {
                    return Err(corrupt(format!(
                        "blob {} has {} bytes, the manifest says {}",
                        e.hash,
                        meta.len(),
                        e.size
                    )))
                }
                Err(e2) if e2.kind() == std::io::ErrorKind::NotFound => {
                    missing.push(e.hash.clone());
                }
                Err(e2) => {
                    return Err(anyhow::Error::new(e2).context(format!(
                        "blob {} ({})",
                        e.hash,
                        e.path.display()
                    )))
                }
            }
        }
        if !missing.is_empty() {
            return Err(InputGone {
                source: m.source_id.clone(),
                missing,
            }
            .into());
        }
        for s in &m.submodules {
            if let Some(id) = &s.source_id {
                if !self.received(&mutation, id)? {
                    return Err(InputGone {
                        source: id.clone(),
                        missing: Vec::new(),
                    }
                    .into());
                }
            }
        }
        // The root is made only after the checks (spec 25.8 5b (h)1): a
        // publication refused above leaves no empty `receive:<S>` behind. It
        // is still made before the manifest file, which it protects.
        self.retention.pending(root)?;
        publish_fault("after_receive_root")?;
        let bytes = serde_json::to_vec_pretty(m)?;
        let mut tmp = crate::platform::owned_temp::file_in(self.inner.root().join("tmp"))?;
        tmp.write_all(&bytes)?;
        tmp.as_file()
            .set_permissions(std::fs::Permissions::from_mode(0o644))?;
        tmp.as_file().sync_all()?;
        tmp.persist(self.inner.manifest_path(&m.source_id))
            .map_err(|e| e.error)?;
        let m = std::sync::Arc::new(m.clone());
        if published {
            self.retention.register_published(root, m)?;
        } else {
            self.retention.register_held(root, "received", m)?;
        }
        Ok(())
    }

    /// Unpack `m` into `dest` (absent or empty). The paths of every source it
    /// is made of are decided on first; then local-ci writes the files, never
    /// through a symlink, and checks the result against the tree digest.
    pub fn materialize(&self, m: &CiManifest, dest: &Path) -> Result<()> {
        // A workspace is made for an accepted attempt: it waits for a
        // deleting pass's step rather than failing (spec 25.8 5b (a)).
        let mutation = self.mutation_guard_waiting()?;
        mutation.ensure_sdk_available()?;
        for s in self.closure(m)? {
            verify_manifest(&s)?;
        }
        materialize_from(&self.inner, m, dest)?;
        // where the run starts has to be a real directory of the unpacked tree
        let root = std::fs::canonicalize(dest)?;
        let cwd = std::fs::canonicalize(dest.join(m.cwd_relative.to_path())).map_err(|_| {
            corrupt(format!(
                "the working directory {:?} is not in the unpacked source",
                m.cwd_relative.display()
            ))
        })?;
        if !cwd.starts_with(&root) || !cwd.is_dir() {
            return Err(corrupt(format!(
                "the working directory {:?} is not a directory inside the unpacked source",
                m.cwd_relative.display()
            )));
        }
        Ok(())
    }

    /// Make `dest` (a worktree already checked out at the source's commit)
    /// hold the captured bytes of `m`: what is there already is verified in
    /// place and left alone, the rest is written from the store (see
    /// [`materialize_onto`]). The guards and the checks of the closure are
    /// those of [`Self::materialize`], held for the whole lay. The working
    /// directory has to be a directory of the source itself, not only of the
    /// checkout.
    pub fn materialize_onto(&self, m: &CiManifest, dest: &Path) -> Result<LaidSource> {
        let mutation = self.mutation_guard_waiting()?;
        mutation.ensure_sdk_available()?;
        for s in self.closure(m)? {
            verify_manifest(&s)?;
        }
        let laid = materialize_onto(&self.inner, m, dest)?;
        let cwd = m.cwd_relative.to_path();
        let in_source = cwd.as_os_str().is_empty()
            || m.object_manifest
                .entries
                .iter()
                .any(|e| e.path.to_path().starts_with(&cwd))
            || m.submodules.iter().any(|s| {
                let sp = s.path.to_path();
                sp.starts_with(&cwd) || cwd.starts_with(&sp)
            });
        let root = std::fs::canonicalize(dest)?;
        // lstat: a working directory that is itself a symlink is refused
        let is_real_dir = std::fs::symlink_metadata(dest.join(&cwd)).is_ok_and(|md| md.is_dir());
        let real = std::fs::canonicalize(dest.join(&cwd));
        match real {
            Ok(p) if in_source && is_real_dir && p.starts_with(&root) && p.is_dir() => Ok(laid),
            _ => Err(corrupt(format!(
                "the working directory {:?} is not a directory inside the source",
                m.cwd_relative.display()
            ))),
        }
    }

    /// The manifests of the dirty submodules below `m`, at every depth, each
    /// once: what goes with `m` into [`ObjectsRepo::receive_bundle`].
    pub fn dirty_below(&self, m: &CiManifest) -> Result<Vec<CiManifest>> {
        let mutation = self.mutation_guard()?;
        mutation.ensure_source_available(&m.source_id)?;
        let mut out: Vec<CiManifest> = vec![];
        let mut seen = BTreeSet::new();
        let mut todo = vec![m.submodules.clone()];
        while let Some(subs) = todo.pop() {
            for s in subs.iter().filter(|s| s.dirty) {
                let Some(id) = &s.source_id else { continue };
                if !seen.insert(id.clone()) {
                    continue;
                }
                let nested = self.manifest(id)?.with_context(|| {
                    format!(
                        "submodule {}: manifest {id} is not in the store",
                        s.path.display()
                    )
                })?;
                verify_manifest(&nested)?;
                todo.push(nested.submodules.clone());
                out.push(nested);
            }
        }
        Ok(out)
    }

    /// The `git bundle` that carries the Git objects of `m` to a peer that
    /// holds the commits `have` with their whole history (what a worker said
    /// of its clone; see `blob_verify`): the execution commit, the commit
    /// around the index tree, the commits of dirty submodules at every
    /// depth, and all the history below them that is not below a commit of
    /// `have` (local-ci's `export_with_basis`). With an empty `have` that is
    /// the whole history: the peer never fetches from origin, so nothing is
    /// left for it to find elsewhere.
    ///
    /// `have` comes from the peer and only makes the bundle smaller: an
    /// entry that is not a commit id is left out, as are those after the
    /// first 256, and a commit this store does not know cuts nothing.
    ///
    /// The bundle always names every ref the peer will ask it for (a ref
    /// that a commit of `have` covers is kept by cutting at its parents, or
    /// in the end by sending the whole history).
    ///
    /// Each distinct set of `have` is one file under `bundles/`. A source
    /// keeps [`MAX_BUNDLES_PER_SOURCE`] of them: after a bundle is written,
    /// the oldest others of the source are removed. So the file returned
    /// here may be gone by the time it is read, when more than that many
    /// exports of the source with other bases ran meanwhile: whoever sends
    /// it reads it at once and takes a missing file as "export again".
    /// [`Self::remove_bundles`] removes them all once the peer holds the
    /// source; nothing in this crate calls it yet (the sending side of the
    /// coordinator is not written).
    pub fn export_bundle(
        &self,
        ctx: &ExecContext,
        m: &CiManifest,
        have: &[String],
    ) -> Result<PathBuf> {
        let mutation = self.mutation_guard()?;
        mutation.ensure_sdk_available()?;
        mutation.ensure_source_available(&m.source_id)?;
        verify_manifest(m)?;
        let basis = bundle_basis(have);
        let dest = export_with_basis(ctx, &self.inner, m, &basis)?;
        let mut others: Vec<(std::time::SystemTime, PathBuf)> = self
            .bundles_of(&m.source_id)?
            .into_iter()
            .filter(|p| *p != dest)
            .map(|p| {
                let at = std::fs::metadata(&p)
                    .and_then(|meta| meta.modified())
                    .unwrap_or(std::time::UNIX_EPOCH);
                (at, p)
            })
            .collect();
        // Oldest first, by the time each was last written; two written in
        // the same instant go by their names (which say nothing of their
        // age: a file system that keeps whole seconds cannot tell them
        // apart).
        others.sort();
        let excess = (others.len() + 1).saturating_sub(MAX_BUNDLES_PER_SOURCE);
        for (_, p) in others.into_iter().take(excess) {
            // The bundle that was asked for is written: an old one that
            // does not go is said, and does not fail the export. The next
            // export of the source tries it again.
            if let Err(e) = remove_if_there(&p) {
                eprintln!("cannot remove the old bundle {}: {e:#}", p.display());
            }
        }
        Ok(dest)
    }

    /// The bundle files of the source in this store (the ones
    /// [`Self::export_bundle`] wrote: the source id, `-`, 32 hex digits).
    fn bundles_of(&self, ci_source_id: &str) -> Result<Vec<PathBuf>> {
        let dir = self.inner.root().join("bundles");
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
            Err(e) => return Err(e.into()),
        };
        let mut out = vec![];
        for ent in entries {
            let ent = ent?;
            let name = ent.file_name();
            let Some(name) = name.to_str() else { continue };
            let basis = name
                .strip_prefix(ci_source_id)
                .and_then(|rest| rest.strip_prefix('-'))
                .and_then(|rest| rest.strip_suffix(".bundle"));
            if basis.is_some_and(|b| b.len() == 32 && b.bytes().all(|c| c.is_ascii_hexdigit())) {
                out.push(ent.path());
            }
        }
        Ok(out)
    }

    /// Remove the bundle files of the source: the peer holds it now, or the
    /// transfer was given up. Returns how many were removed. One that is
    /// asked for again is written again.
    pub fn remove_bundles(&self, ci_source_id: &str) -> Result<usize> {
        let _mutation = self.mutation_guard()?;
        let mut n = 0;
        for p in self.bundles_of(ci_source_id)? {
            if remove_if_there(&p)? {
                n += 1;
            }
        }
        Ok(n)
    }

    fn open_bundles_dir(&self) -> Result<std::fs::File> {
        let dir = self.inner.root().join("bundles");
        std::fs::create_dir_all(&dir)?;
        Ok(rustix::fs::open(
            &dir,
            rustix::fs::OFlags::RDONLY
                | rustix::fs::OFlags::DIRECTORY
                | rustix::fs::OFlags::NOFOLLOW
                | rustix::fs::OFlags::CLOEXEC,
            rustix::fs::Mode::empty(),
        )?
        .into())
    }

    /// Take the [`BundlesExclusive`] lock if no one holds the bundles
    /// (shared or exclusive); `None` when someone does. Never waits.
    pub fn try_lock_bundles(&self) -> Result<Option<BundlesExclusive>> {
        let file = self.open_bundles_dir()?;
        match file.try_lock() {
            Ok(()) => Ok(Some(BundlesExclusive(file))),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(e)) => Err(e.into()),
        }
    }

    /// Take the [`BundlesShared`] lock if no one holds it exclusively;
    /// `None` when someone does. Never waits.
    pub fn try_lock_bundles_shared(&self) -> Result<Option<BundlesShared>> {
        let file = self.open_bundles_dir()?;
        match file.try_lock_shared() {
            Ok(()) => Ok(Some(BundlesShared(file))),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(e)) => Err(e.into()),
        }
    }

    /// The bundle of `m` cut at `have` (as [`Self::export_bundle`] makes
    /// it), opened to be sent: the file an earlier transfer wrote, when it
    /// is there and was written within [`BUNDLE_REUSE`], or else a new
    /// export. Returns where it is, the open file, and whether it was
    /// reused. Then, when no one else holds the bundles, the bundles of
    /// every source that were not written within [`BUNDLE_REUSE`], and
    /// beyond [`MAX_KEPT_BUNDLES`] the ones written first, are removed
    /// ([`Self::sweep_bundles`]; never the one returned; the open file stays
    /// readable all the same).
    ///
    /// The caller holds the [`BundlesShared`] lock (given up here before the
    /// sweep, which needs the exclusive one and is skipped when it is not
    /// free) and serializes the transfers of one source: so two transfers
    /// that need the same bundle at once make it once, and a file is never
    /// removed by a sweep while it is being found or written. Transfers of
    /// other sources run alongside. An export of another process (a
    /// restarted resident's draining one) of the same source may overlap:
    /// the file is written under a temporary name and renamed whole, and
    /// the one removed for the per-source bound is the oldest, so at worst
    /// a returned path is gone when opened and the transfer fails to be
    /// retried like any other.
    pub fn bundle_for_upload(
        &self,
        ctx: &ExecContext,
        m: &CiManifest,
        have: &[String],
        held: BundlesShared,
    ) -> Result<(PathBuf, UploadFile, bool)> {
        let now = std::time::SystemTime::now();
        let mut basis = bundle_basis(have);
        basis.sort();
        let kept = self
            .inner
            .root()
            .join("bundles")
            .join(local_ci::source::basis_bundle_name(&m.source_id, &basis));
        let fresh = std::fs::symlink_metadata(&kept).is_ok_and(|meta| {
            meta.is_file()
                && meta
                    .modified()
                    .is_ok_and(|at| now.duration_since(at).unwrap_or_default() <= BUNDLE_REUSE)
        });
        let reused = if fresh {
            // (the source is asked for as an export asks for it: a source
            // that is gone is not sent from a file kept of it)
            let mutation = self.mutation_guard()?;
            mutation.ensure_sdk_available()?;
            mutation.ensure_source_available(&m.source_id)?;
            drop(mutation);
            self.open_bundle_verified(&kept).ok()
        } else {
            None
        };
        let (path, upload, reused) = match reused {
            Some(upload) => (kept, upload, true),
            None => {
                let path = self.export_bundle(ctx, m, have)?;
                let upload = self.open_bundle_verified(&path)?;
                (path, upload, false)
            }
        };
        self.sweep_after(held, &path)?;
        Ok((path, upload, reused))
    }

    /// Give up `held` and sweep (keeping `keep`) if no one else holds the
    /// bundles; skipped otherwise, the next sweep does it.
    fn sweep_after(&self, held: BundlesShared, keep: &Path) -> Result<()> {
        let now = std::time::SystemTime::now();
        drop(held);
        if let Some(exclusive) = self.try_lock_bundles()? {
            self.sweep_bundles(keep, now, &exclusive)?;
        }
        Ok(())
    }

    /// Remove the bundle files that were not written within
    /// [`BUNDLE_REUSE`] of `now`, and beyond [`MAX_KEPT_BUNDLES`] (counting
    /// `keep` when it is one) the ones written first; `keep` stays. A file that does not go is said,
    /// and the next sweep tries it again.
    pub fn sweep_bundles(
        &self,
        keep: &Path,
        now: std::time::SystemTime,
        _held: &BundlesExclusive,
    ) -> Result<()> {
        let dir = self.inner.root().join("bundles");
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let mut kept: Vec<(std::time::SystemTime, PathBuf)> = vec![];
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            let named = entry.file_name().to_str().is_some_and(is_basis_bundle_name);
            if !named || path == keep {
                continue;
            }
            let at = entry
                .metadata()
                .and_then(|meta| meta.modified())
                .unwrap_or(std::time::UNIX_EPOCH);
            if now.duration_since(at).unwrap_or_default() > BUNDLE_REUSE {
                if let Err(e) = remove_if_there(&path) {
                    eprintln!("cannot remove the old bundle {}: {e:#}", path.display());
                }
            } else {
                kept.push((at, path));
            }
        }
        // newest first: the ones past the bound (with `keep`, when it is a
        // bundle here) go
        kept.sort_by(|a, b| b.cmp(a));
        let counted = keep.parent() == Some(dir.as_path())
            && keep
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(is_basis_bundle_name)
            && keep.is_file();
        let room = MAX_KEPT_BUNDLES.saturating_sub(usize::from(counted));
        for (_, path) in kept.into_iter().skip(room) {
            if let Err(e) = remove_if_there(&path) {
                eprintln!("cannot remove the old bundle {}: {e:#}", path.display());
            }
        }
        Ok(())
    }

    /// Remove the bundle file at `path` (one [`Self::bundle_for_upload`]
    /// returned): the worker refused it, so it is not sent again.
    pub fn forget_bundle(&self, path: &Path, _held: &BundlesShared) -> Result<bool> {
        anyhow::ensure!(
            path.parent() == Some(self.root().join("bundles").as_path()),
            "bundle is outside the source store"
        );
        remove_if_there(path)
    }

    /// [`Self::remove_bundles`] for a caller that holds the source lock
    /// exclusively (the pruning of the last run of the source, spec 25.5).
    pub(crate) fn remove_bundles_held(&self, ci_source_id: &str) -> Result<usize> {
        let mut n = 0;
        for p in self.bundles_of(ci_source_id)? {
            if remove_if_there(&p)? {
                n += 1;
            }
        }
        Ok(n)
    }

    fn run_record_path(&self, run: &RunId) -> PathBuf {
        self.inner.root().join("runs").join(run.as_str())
    }

    /// Hold the capture of `run` for the life of the returned file: a second
    /// caller (another thread or process) waits, then finds the record the
    /// first one made.
    pub fn lock_run(&self, run: &RunId) -> Result<crate::platform::flock::HeldLock> {
        let f = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.inner.root().join("runs").join(format!("{run}.lock")))?;
        Ok(crate::platform::flock::HeldLock::lock(f)?)
    }

    /// Where local-ci puts the plaintext secret bundle of a capture of this
    /// source (0600), until the parent's vault has taken it.
    pub fn secrets_path(&self, ci_source_id: &str) -> PathBuf {
        self.inner.secrets_path(ci_source_id)
    }

    /// Hold the store's plaintext secret bundles for the life of the returned
    /// file: they are named by source, so two captures of the same source
    /// (two runs) would otherwise write, adopt and remove the same file. The
    /// source id is not known before the capture, so this is one lock for all
    /// captures that carry secret files.
    pub fn lock_secrets(&self) -> Result<crate::platform::flock::HeldLock> {
        let f = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.inner.root().join("secrets.lock"))?;
        Ok(crate::platform::flock::HeldLock::lock(f)?)
    }

    /// Spec 25.4 (a): clear what a killed process left in `tmp/`: single
    /// files named by [`crate::platform::owned_temp::file_in`] and the scratch
    /// checkouts (`commit-*/`, with a marker). Only with the store's mutation
    /// lock taken exclusively without waiting: every writer of `tmp/` holds it
    /// shared. `None` when the lock is busy.
    pub fn sweep_temporaries(&self) -> Result<Option<usize>> {
        match self.retention.exclusive_guard("the sweep of temporaries") {
            Ok(_guard) => Ok(Some(self.sweep_tmp_dir())),
            Err(error)
                if error.chain().any(|cause| {
                    cause
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::WouldBlock)
                }) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// The sweep itself; the caller holds the exclusive mutation lock.
    pub(crate) fn sweep_tmp_dir(&self) -> usize {
        let tmp = self.inner.root().join("tmp");
        crate::platform::owned_temp::sweep_files(&tmp).removed
            + crate::platform::owned_temp::sweep(&tmp, "commit-")
            + sweep_object_tmp(&tmp)
            + sweep_git_tmp(&tmp)
    }

    /// Spec 25.5, step 4: take out of `git/` up to [`PRIVATE_REPOS_REMOVED`]
    /// of the private repositories of local-ci (`git/<key>.git`) that no
    /// published manifest names and that were not used within
    /// [`PRIVATE_REPO_IDLE`] before `now_ms` (wall milliseconds), looking at
    /// up to [`PRIVATE_REPOS_EXAMINED`] of them from `after` on (moved to
    /// where the next call goes on), for up to [`PRIVATE_REPOS_WITHIN`].
    /// They are renamed into `tmp/`; the caller deletes `trash` after it
    /// released the lock (the `tmp/` sweep takes what it does not).
    ///
    /// Only for the holder of the exclusive mutation lock: every capture
    /// (which writes the repositories and publishes its manifest last) and
    /// every export (which reads them) holds it shared, so what the store
    /// holds is all there is. A repository whose refs cannot be read stays;
    /// a failure keeps everything, for a later page.
    pub(crate) fn sweep_private_repos(
        &self,
        after: &mut Option<String>,
        now_ms: u64,
    ) -> PrivateRepoSweep {
        let ctx = ExecContext::new(std::env::vars().collect());
        let limits = local_ci::source::RepoSweepLimits::new(
            PRIVATE_REPO_IDLE,
            std::time::UNIX_EPOCH + std::time::Duration::from_millis(now_ms),
            PRIVATE_REPOS_EXAMINED,
            PRIVATE_REPOS_REMOVED,
        )
        .within(PRIVATE_REPOS_WITHIN);
        match local_ci::source::sweep_private_repos(&ctx, &self.inner, after.as_deref(), &limits) {
            Ok(report) => {
                *after = report.next;
                PrivateRepoSweep {
                    removed: report.removed as u32,
                    kept: report.unknown as u32,
                    trash: report.trash,
                }
            }
            Err(_) => PrivateRepoSweep {
                kept: 1,
                ..Default::default()
            },
        }
    }

    /// Spec 25.4 (a): remove the `.secrets.tmp-*` files local-ci's bundle
    /// write left in `secrets/`, when `secrets.lock` is taken exclusively
    /// without waiting: every writer of one holds that lock, so what is
    /// there is a remnant. Returns how many were removed.
    pub fn sweep_secret_tmp_if_free(&self) -> usize {
        let Ok(lock) = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.inner.root().join("secrets.lock"))
        else {
            return 0;
        };
        let Ok(_held) = crate::platform::flock::HeldLock::try_lock(lock) else {
            return 0;
        };
        let Ok(entries) = std::fs::read_dir(self.inner.root().join("secrets")) else {
            return 0;
        };
        entries
            .flatten()
            .filter(|e| crate::secrets::capture::is_bundle_tmp(&e.file_name().to_string_lossy()))
            .filter(|e| e.file_type().is_ok_and(|t| t.is_file()))
            .filter(|e| std::fs::remove_file(e.path()).is_ok())
            .count()
    }

    /// What a run captured, if anything (spec: one capture per run).
    pub fn run_record(&self, run: &RunId) -> Result<Option<RunRecord>> {
        match std::fs::read(self.run_record_path(run)) {
            Ok(b) => Ok(Some(
                serde_json::from_slice(&b).with_context(|| format!("the record of run {run}"))?,
            )),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// The source a run already captured, if any.
    pub fn source_of_run(&self, run: &RunId) -> Result<Option<String>> {
        let guard = self.mutation_guard()?;
        guard.ensure_run_available(run)?;
        Ok(self.run_record(run)?.map(|r| r.ci_source_id))
    }

    /// Record the capture of `run`, once. Returns the record the run is bound
    /// to: `record`, or the one an earlier call wrote.
    pub fn bind_run(&self, run: &RunId, record: &RunRecord) -> Result<RunRecord> {
        let mutation = self.mutation_guard()?;
        mutation.ensure_run_available(run)?;
        mutation.ensure_sdk_available()?;
        mutation.ensure_source_available(&record.ci_source_id)?;
        if source_id_of_ci(&record.ci_source_id).is_none() {
            bail!("not a source id: {}", record.ci_source_id);
        }
        let dest = self.run_record_path(run);
        let mut tmp = crate::platform::owned_temp::file_in(self.inner.root().join("tmp"))?;
        tmp.write_all(&serde_json::to_vec_pretty(record)?)?;
        tmp.as_file().sync_all()?;
        // a hard link fails when the record exists: the first writer wins
        let bound = match std::fs::hard_link(tmp.path(), &dest) {
            Ok(()) => {
                std::fs::File::open(dest.parent().unwrap())?.sync_all()?;
                Ok(record.clone())
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                self.run_record(run)?.context("the run record disappeared")
            }
            Err(e) => Err(e.into()),
        }?;
        self.retention
            .register(run.as_str(), "run", &bound.ci_source_id)?;
        Ok(bound)
    }
}

/// What a run's capture was, written next to the source it produced. A later
/// call for the same run must ask for the same thing, or it is an error and
/// not a silent reuse of another source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRecord {
    pub ci_source_id: String,
    pub source_kind: SourceKind,
    pub request: RequestSummary,
}

/// The parts of a capture request that decide what is captured. The
/// directory is left out: the same repository can be named by different
/// paths.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestSummary {
    pub kind: SourceKind,
    /// The commit asked for (`Commit` only).
    pub rev: Option<String>,
    pub base: Option<String>,
    pub include: Vec<String>,
    pub exclude: Vec<String>,
}

/// The bytes of `file`, which must be the blob `want` names: exactly
/// `want.size` bytes whose SHA-256 is `want.hash`, and a file that did not
/// change while it was read.
fn read_verified_small(mut file: std::fs::File, want: &BlobWant) -> Result<Vec<u8>> {
    let before = file.metadata()?;
    anyhow::ensure!(
        before.len() == want.size,
        "source blob size mismatch: {} holds {} bytes, {} wanted",
        want.hash,
        before.len(),
        want.size
    );
    let mut data = Vec::with_capacity(usize::try_from(want.size)?);
    // (one byte more than wanted shows a file that grew)
    Read::take(&mut file, want.size + 1).read_to_end(&mut data)?;
    let after = file.metadata()?;
    anyhow::ensure!(
        data.len() as u64 == want.size
            && after.len() == before.len()
            && after.mtime() == before.mtime()
            && after.mtime_nsec() == before.mtime_nsec()
            && after.ctime() == before.ctime()
            && after.ctime_nsec() == before.ctime_nsec(),
        "source upload changed while reading"
    );
    let hash: String = Sha256::digest(&data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    anyhow::ensure!(hash == want.hash, "source blob digest mismatch");
    Ok(data)
}

fn verify_upload_file(
    mut file: std::fs::File,
    guard: super::retention::Guard,
) -> Result<UploadFile> {
    let before = file.metadata()?;
    let mut hasher = Sha256::new();
    let mut count = 0u64;
    let mut buffer = [0; 64 * 1024];
    loop {
        let n = file.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        count = count
            .checked_add(n as u64)
            .ok_or_else(|| corrupt("upload size overflow"))?;
        anyhow::ensure!(count <= before.len(), "source upload grew while hashing");
        hasher.update(&buffer[..n]);
    }
    let after = file.metadata()?;
    anyhow::ensure!(
        count == before.len()
            && after.len() == before.len()
            && after.mtime() == before.mtime()
            && after.mtime_nsec() == before.mtime_nsec()
            && after.ctime() == before.ctime()
            && after.ctime_nsec() == before.ctime_nsec(),
        "source upload changed while hashing"
    );
    let hash: String = hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    file.seek(SeekFrom::Start(0))?;
    Ok(UploadFile {
        file: SourceReader {
            file,
            _guard: guard,
        },
        digest: crate::ids::Digest::parse(&format!("sha256:{hash}"))?,
        size: count,
    })
}

/// A manifest from outside is not taken for what it says: its schema, its
/// seal, and every path and mode are checked.
pub fn verify_manifest(m: &CiManifest) -> Result<()> {
    if m.schema_version != SCHEMA_VERSION {
        return Err(corrupt(format!(
            "manifest schema version {} is not supported (this is {SCHEMA_VERSION})",
            m.schema_version
        )));
    }
    if seal_manifest(m.clone()) != *m {
        return Err(corrupt(format!(
            "manifest {} does not match its digest",
            m.source_id
        )));
    }
    check_entries(
        m.object_manifest
            .entries
            .iter()
            .map(|e| (e.path.0.as_slice(), e.mode)),
    )
    .map_err(|v| SourceError::UnsafePath {
        path: String::from_utf8_lossy(&v.path).into_owned(),
        why: format!("{:?}", v.why),
    })?;
    // where the run starts: empty (the root) or a safe path
    if !m.cwd_relative.is_empty() {
        if let Err(why) = check_rel_path(&m.cwd_relative.0) {
            return Err(SourceError::UnsafePath {
                path: m.cwd_relative.display(),
                why: format!("{why:?}"),
            }
            .into());
        }
    }
    // a hash ends up in a path of the store
    for e in &m.object_manifest.entries {
        if !is_blob_hash(&e.hash) {
            return Err(corrupt(format!(
                "{}: {:?} is not a blob hash",
                e.path.display(),
                e.hash
            )));
        }
    }
    let unsafe_path = |p: &[u8]| check_rel_path(p).err();
    for p in m
        .submodules
        .iter()
        .map(|s| &s.path)
        .chain(m.lfs.iter().map(|l| &l.path))
        .chain(m.secret_files.iter().map(|s| &s.path))
    {
        if let Some(why) = unsafe_path(&p.0) {
            return Err(SourceError::UnsafePath {
                path: p.display(),
                why: format!("{why:?}"),
            }
            .into());
        }
    }
    Ok(())
}

/// Whether `name` is a temporary object file of local-ci's store
/// (`.obj.tmp-<pid>-<n>`, see `put_readers_checked`).
fn is_object_tmp(name: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit());
    name.strip_prefix(".obj.tmp-")
        .and_then(|rest| rest.split_once('-'))
        .is_some_and(|(pid, n)| digits(pid) && digits(n))
}

/// Whether `name` is a temporary Git directory of local-ci's store
/// (`.git.tmp-<pid>-<n>`): a private repository being made, or one being
/// removed by the sweep of the private repositories.
fn is_git_tmp(name: &str) -> bool {
    name.strip_prefix(".git")
        .is_some_and(|rest| is_object_tmp(&format!(".obj{rest}")))
}

/// Remove the `.git.tmp-<pid>-<n>` directories a killed process left in
/// `tmp` (a `git init` that was not renamed into place, or a private
/// repository whose removal stopped part-way). Only for the holder of the
/// exclusive mutation lock, as [`sweep_object_tmp`]. Returns how many went.
fn sweep_git_tmp(tmp: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(tmp) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|e| is_git_tmp(&e.file_name().to_string_lossy()))
        // not a symlink: `file_type` does not follow one
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter(|e| std::fs::remove_dir_all(e.path()).is_ok())
        .count()
}

/// Remove the `.obj.tmp-<pid>-<n>` files a killed process left in `tmp`
/// (up to one per file of a group). Only for the holder of the exclusive
/// mutation lock: every writer of `tmp/` holds it shared, so no such file
/// is in use. Returns how many were removed.
fn sweep_object_tmp(tmp: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(tmp) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|e| is_object_tmp(&e.file_name().to_string_lossy()))
        .filter(|e| e.file_type().is_ok_and(|t| t.is_file()))
        .filter(|e| std::fs::remove_file(e.path()).is_ok())
        .count()
}

#[cfg(test)]
mod temp_sweep_tests {
    use super::*;
    use crate::platform::owned_temp::testing::{dead_name, live_name, marker_dir};

    fn store() -> (tempfile::TempDir, SourceStore) {
        let root = crate::test_tmp::tempdir().unwrap();
        let store = SourceStore::open(root.path()).unwrap();
        (root, store)
    }

    /// The bundles kept for reuse go once they were not written
    /// within `BUNDLE_REUSE`, and beyond `MAX_KEPT_BUNDLES` the ones sent
    /// least recently; the one in use and files that are not bundles stay.
    #[test]
    fn kept_bundles_are_bounded_in_age_and_number() {
        let (_root, store) = store();
        let dir = store.inner.root().join("bundles");
        std::fs::create_dir_all(&dir).unwrap();
        let now = std::time::SystemTime::now();
        let at = |p: &Path, ago: u64| {
            std::fs::File::options()
                .write(true)
                .open(p)
                .unwrap()
                .set_modified(now - std::time::Duration::from_secs(ago))
                .unwrap();
        };
        let bundle = |i: usize, ago: u64| {
            let p = dir.join(format!("src-{:032x}-{:032x}.bundle", i, i));
            std::fs::write(&p, b"b").unwrap();
            at(&p, ago);
            p
        };
        // in use, and old: stays
        let keep = bundle(0, BUNDLE_REUSE.as_secs() * 2);
        // past the reuse time: goes
        let stale = bundle(1, BUNDLE_REUSE.as_secs() + 5);
        // within it, more than may stay: the least recently sent go
        let recent: Vec<PathBuf> = (2..2 + MAX_KEPT_BUNDLES + 2)
            .map(|i| bundle(i, i as u64))
            .collect();
        // not a bundle of a source cut at commits: never touched here
        let other = dir.join("src-00000000000000000000000000000000.bundle");
        std::fs::write(&other, b"x").unwrap();
        at(&other, BUNDLE_REUSE.as_secs() * 3);
        let tmp = dir.join(".tmp-bundle-1");
        std::fs::write(&tmp, b"x").unwrap();
        at(&tmp, BUNDLE_REUSE.as_secs() * 3);
        let held = store.try_lock_bundles().unwrap().unwrap();
        // (no one beside the exclusive holder)
        assert!(store.try_lock_bundles().unwrap().is_none());
        assert!(store.try_lock_bundles_shared().unwrap().is_none());
        store.sweep_bundles(&keep, now, &held).unwrap();
        assert!(keep.exists() && other.exists() && tmp.exists());
        assert!(!stale.exists());
        let left: Vec<bool> = recent.iter().map(|p| p.exists()).collect();
        let mut want = vec![true; MAX_KEPT_BUNDLES - 1];
        want.extend([false; 3]);
        assert_eq!(left, want, "the newest stay, with the one in use");
        // a sweep with no file in use keeps as many as may stay
        let more: Vec<PathBuf> = (100..102).map(|i| bundle(i, 0)).collect();
        store.sweep_bundles(Path::new(""), now, &held).unwrap();
        let bundles = std::fs::read_dir(&dir)
            .unwrap()
            .filter(|e| is_basis_bundle_name(e.as_ref().unwrap().file_name().to_str().unwrap()))
            .count();
        assert_eq!(bundles, MAX_KEPT_BUNDLES);
        assert!(more.iter().all(|p| p.exists()) && !keep.exists());
        drop(held);
        assert!(store.try_lock_bundles().unwrap().is_some());
    }

    /// Transfers of different sources hold the bundles together; a sweep
    /// (exclusive) waits for all of them and none starts under a sweep.
    #[test]
    fn bundles_are_held_shared_by_transfers_and_exclusively_by_a_sweep() {
        let (_root, store) = store();
        let a = store.try_lock_bundles_shared().unwrap().unwrap();
        let b = store.try_lock_bundles_shared().unwrap().unwrap();
        assert!(store.try_lock_bundles().unwrap().is_none());
        drop(a);
        assert!(store.try_lock_bundles().unwrap().is_none());
        drop(b);
        let sweep = store.try_lock_bundles().unwrap().unwrap();
        assert!(store.try_lock_bundles_shared().unwrap().is_none());
        drop(sweep);
        assert!(store.try_lock_bundles_shared().unwrap().is_some());
    }

    /// The sweep after an upload is skipped when another transfer holds the
    /// bundles: what is past its time stays until a sweep gets the lock.
    #[test]
    fn the_sweep_after_an_upload_is_skipped_while_another_transfer_holds_the_bundles() {
        let (_root, store) = store();
        let dir = store.inner.root().join("bundles");
        std::fs::create_dir_all(&dir).unwrap();
        let stale = dir.join(format!("src-{:032x}-{:032x}.bundle", 1, 1));
        std::fs::write(&stale, b"b").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&stale)
            .unwrap()
            .set_modified(
                std::time::SystemTime::now() - BUNDLE_REUSE - std::time::Duration::from_secs(5),
            )
            .unwrap();
        let other = store.try_lock_bundles_shared().unwrap().unwrap();
        let mine = store.try_lock_bundles_shared().unwrap().unwrap();
        store.sweep_after(mine, Path::new("")).unwrap();
        assert!(stale.exists());
        drop(other);
        let mine = store.try_lock_bundles_shared().unwrap().unwrap();
        store.sweep_after(mine, Path::new("")).unwrap();
        assert!(!stale.exists());
    }

    /// Spec 25.4 (a), `sources/tmp/`: files and scratch checkouts of dead
    /// owners go, under the exclusive mutation lock only.
    #[test]
    fn tmp_leftovers_of_dead_owners_are_swept_under_the_exclusive_lock_only() {
        let (_root, store) = store();
        let tmp = store.inner.root().join("tmp");
        std::fs::create_dir_all(&tmp).unwrap();
        let dead_file = tmp.join(dead_name("dddddddddd01"));
        let live_file = tmp.join(live_name("dddddddddd02"));
        let old_style = tmp.join(".recv.AbCdEf");
        // what a killed group ingest leaves (local-ci's names)
        let dead_objects = [".obj.tmp-4242-0", ".obj.tmp-4242-17"].map(|n| tmp.join(n));
        let not_objects = [
            ".obj.tmp-x-1",
            ".obj.tmp-1",
            ".obj.tmp-1-",
            ".write.tmp-1-1",
        ]
        .map(|n| tmp.join(n));
        for f in dead_objects.iter().chain(&not_objects) {
            std::fs::write(f, b"x").unwrap();
        }
        for f in [&dead_file, &live_file, &old_style] {
            std::fs::write(f, b"x").unwrap();
        }
        let dead_dir = marker_dir(&tmp, "commit-0123456789ab-", true);
        let live_dir = marker_dir(&tmp, "commit-0123456789ab-", false);
        {
            // a capture is running: it holds the lock shared
            let _shared = store.retention.guard(false).unwrap();
            assert_eq!(store.sweep_temporaries().unwrap(), None);
            assert!(dead_file.exists() && dead_dir.exists());
        }
        assert_eq!(store.sweep_temporaries().unwrap(), Some(4));
        assert!(dead_objects.iter().all(|f| !f.exists()));
        assert!(not_objects.iter().all(|f| f.exists()));
        assert!(!dead_file.exists() && !dead_dir.exists());
        assert!(live_file.exists() && live_dir.exists() && old_style.exists());
    }

    /// The `.git.tmp-<pid>-<n>` directories local-ci leaves in `tmp/` (a
    /// private repository made but not renamed into place, or one whose
    /// removal stopped part-way) go under the exclusive lock only; other
    /// names, files and symlinks stay.
    #[test]
    fn temporary_git_directories_are_swept_under_the_exclusive_lock_only() {
        let (root, store) = store();
        let tmp = store.inner.root().join("tmp");
        std::fs::create_dir_all(&tmp).unwrap();
        let dead = [".git.tmp-4242-0", ".git.tmp-4242-17"].map(|n| tmp.join(n));
        for d in &dead {
            std::fs::create_dir_all(d.join("objects/pack")).unwrap();
            std::fs::write(d.join("HEAD"), b"ref: refs/heads/main\n").unwrap();
        }
        let not_git =
            [".git.tmp-x-1", ".git.tmp-1", ".git.tmp-1-", ".gitx.tmp-1-1"].map(|n| tmp.join(n));
        for d in &not_git {
            std::fs::create_dir(d).unwrap();
        }
        // a file and a symlink with the name: not a directory of local-ci
        let file = tmp.join(".git.tmp-1-1");
        std::fs::write(&file, b"x").unwrap();
        let target = root.path().join("elsewhere");
        std::fs::create_dir(&target).unwrap();
        std::fs::write(target.join("keep"), b"x").unwrap();
        let link = tmp.join(".git.tmp-1-2");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        {
            let _shared = store.retention.guard(false).unwrap();
            assert_eq!(store.sweep_temporaries().unwrap(), None);
            assert!(dead.iter().all(|d| d.is_dir()));
        }
        assert_eq!(store.sweep_temporaries().unwrap(), Some(2));
        assert!(dead.iter().all(|d| !d.exists()));
        assert!(not_git.iter().all(|d| d.is_dir()));
        assert!(file.is_file() && std::fs::symlink_metadata(&link).is_ok());
        assert!(target.join("keep").is_file());
    }

    /// Spec 25.4 (a), `sources/secrets/.secrets.tmp-*`: removed only by the
    /// pass that takes `secrets.lock` without waiting.
    #[test]
    fn a_plain_secret_tmp_is_removed_only_when_secrets_lock_is_free() {
        let (_root, store) = store();
        let dir = store.inner.root().join("secrets");
        std::fs::create_dir_all(&dir).unwrap();
        let tmp = dir.join(".secrets.tmp-AbC123");
        let bundle = dir.join(format!("{}.json", RunId::generate()));
        std::fs::write(&tmp, b"plain").unwrap();
        std::fs::write(&bundle, b"bundle").unwrap();
        {
            let _writer = store.lock_secrets().unwrap();
            assert_eq!(store.sweep_secret_tmp_if_free(), 0);
            assert!(tmp.exists());
        }
        assert_eq!(store.sweep_secret_tmp_if_free(), 1);
        assert!(!tmp.exists() && bundle.exists());
    }
}

#[cfg(test)]
mod adopt_tests {
    use super::*;
    use std::os::unix::fs::MetadataExt;

    fn env(home: &Path) -> BTreeMap<String, String> {
        [
            ("PATH", std::env::var("PATH").unwrap_or_default()),
            ("HOME", home.to_string_lossy().into_owned()),
            ("GIT_CONFIG_NOSYSTEM", "1".into()),
            ("GIT_AUTHOR_NAME", "t".into()),
            ("GIT_AUTHOR_EMAIL", "t@example.invalid".into()),
            ("GIT_COMMITTER_NAME", "t".into()),
            ("GIT_COMMITTER_EMAIL", "t@example.invalid".into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect()
    }

    /// The files of the packs under `objects/pack` of `dir`, with inodes.
    fn packs(objects: &Path) -> Vec<(String, u64)> {
        let mut out: Vec<(String, u64)> = std::fs::read_dir(objects.join("pack"))
            .into_iter()
            .flatten()
            .map(|e| e.unwrap())
            .filter(|e| e.file_name().to_string_lossy().starts_with("pack-"))
            .map(|e| {
                (
                    e.file_name().to_string_lossy().into_owned(),
                    e.metadata().unwrap().ino(),
                )
            })
            .collect();
        out.sort();
        out
    }

    /// What a bundle brought into a scratch repository that borrows the
    /// clone's objects is moved into the clone (the same files, not a
    /// second unpack), and its refs are set there; a ref the clone has at
    /// another commit refuses them all and leaves the clone's refs as they
    /// were.
    #[test]
    fn what_a_bundle_brought_into_the_scratch_repository_is_moved_into_the_clone() {
        let temp = crate::test_tmp::tempdir().unwrap();
        let env = env(temp.path());
        let run = |dir: &Path, args: &[&str]| git_run(&env, dir, args).unwrap();
        // the sender: a line of 120 commits (enough objects for a pack)
        let sender = temp.path().join("sender");
        std::fs::create_dir(&sender).unwrap();
        run(&sender, &["init", "-q"]);
        let mut line: Vec<String> = vec![];
        for i in 0..120 {
            std::fs::write(sender.join("f"), format!("{i}")).unwrap();
            run(&sender, &["add", "f"]);
            run(&sender, &["commit", "-q", "-m", &format!("c{i}")]);
            line.push(run(&sender, &["rev-parse", "HEAD"]));
        }
        let (old, new) = (&line[0], &line[119]);
        let snapshot = format!("{SNAPSHOTS}s");
        run(&sender, &["update-ref", &snapshot, new]);
        run(&sender, &["update-ref", "refs/local-ci/base/b", old]);
        // the clone holds the first commit only
        let clone = temp.path().join("clone");
        std::fs::create_dir(&clone).unwrap();
        run(&clone, &["init", "-q"]);
        let from = sender.to_string_lossy().into_owned();
        run(
            &clone,
            &["fetch", "-q", &from, &format!("{old}:refs/local-ci/base/b")],
        );
        let clone = ObjectsRepo::new(env.clone(), clone);
        let bundle = temp.path().join("b.bundle");
        let path = bundle.to_string_lossy().into_owned();
        run(
            &sender,
            &[
                "bundle",
                "create",
                "-q",
                &path,
                &snapshot,
                &format!("^{old}"),
            ],
        );
        // the scratch repository: the clone's refs, its objects borrowed
        let scratch = temp.path().join("scratch");
        let (c, s) = (clone.dir().to_string_lossy(), scratch.to_string_lossy());
        run(
            temp.path(),
            &["clone", "-q", "--mirror", "--shared", "--", &c, &s],
        );
        run(
            &scratch,
            &["fetch", "-q", &path, &format!("{snapshot}:{snapshot}")],
        );
        let trial = ObjectsRepo::new(env.clone(), scratch.clone());
        let brought = packs(&scratch.join("objects"));
        assert!(!brought.is_empty(), "the bundle unpacked into a pack");
        let before = packs(&clone.objects_dir());
        let names = vec![
            snapshot.clone(),
            "refs/local-ci/base/b".into(),
            "refs/local-ci/index/none".into(),
        ];
        clone.adopt_from(&trial, &names).unwrap();
        assert_eq!(
            clone.ref_value(&snapshot).unwrap().as_deref(),
            Some(new.as_str())
        );
        let after = packs(&clone.objects_dir());
        for pack in &brought {
            assert!(
                after.contains(pack),
                "moved, not copied: {pack:?} in {after:?}"
            );
        }
        assert_eq!(after.len(), before.len() + brought.len());
        assert!(packs(&scratch.join("objects")).is_empty());
        run(
            clone.dir(),
            &["fsck", "--connectivity-only", "--no-progress"],
        );
        // a ref the clone has stays as it is, whatever the other has it at
        let other = temp.path().join("other");
        let o = other.to_string_lossy();
        run(
            temp.path(),
            &["clone", "-q", "--mirror", "--shared", "--", &c, &o],
        );
        run(&other, &["update-ref", "refs/local-ci/base/b", &line[1]]);
        let other = ObjectsRepo::new(env.clone(), other);
        clone
            .adopt_from(&other, &["refs/local-ci/base/b".into()])
            .unwrap();
        assert_eq!(
            clone.ref_value("refs/local-ci/base/b").unwrap().as_deref(),
            Some(old.as_str())
        );
        // all or none: a ref that cannot be made (a ref of the clone is in
        // its way) and none is
        run(clone.dir(), &["update-ref", "refs/local-ci/x", old]);
        run(other.dir(), &["update-ref", "refs/local-ci/x/y", new]);
        run(other.dir(), &["update-ref", &format!("{SNAPSHOTS}t"), new]);
        let names = vec![format!("{SNAPSHOTS}t"), "refs/local-ci/x/y".into()];
        assert!(clone.adopt_from(&other, &names).is_err());
        assert_eq!(clone.ref_value(&format!("{SNAPSHOTS}t")).unwrap(), None);
    }
}

#[cfg(test)]
mod holds_base_tests {
    use super::*;

    /// A clone with one line of history: 12 commits an hour apart (recent
    /// dates), `refs/local-ci/base/x` at the 6th, and a snapshot ref on a
    /// commit whose parent is the 12th and whose date is the fixed one a
    /// capture gives a snapshot commit (2001-09-09). Plus a commit on the
    /// 12th that no ref reaches.
    struct Fixture {
        _temp: tempfile::TempDir,
        repo: ObjectsRepo,
        line: Vec<String>,
        dangling: String,
    }

    fn fixture() -> Fixture {
        let temp = crate::test_tmp::tempdir().unwrap();
        let dir = temp.path().join("clone");
        std::fs::create_dir(&dir).unwrap();
        let env: BTreeMap<String, String> = [
            ("PATH", std::env::var("PATH").unwrap_or_default()),
            ("HOME", temp.path().to_string_lossy().into_owned()),
            ("GIT_CONFIG_NOSYSTEM", "1".into()),
            ("GIT_AUTHOR_NAME", "t".into()),
            ("GIT_AUTHOR_EMAIL", "t@example.invalid".into()),
            ("GIT_COMMITTER_NAME", "t".into()),
            ("GIT_COMMITTER_EMAIL", "t@example.invalid".into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        git_run(&env, &dir, &["init", "-q"]).unwrap();
        let tree = git_run(&env, &dir, &["write-tree"]).unwrap();
        let commit = |message: &str, parent: Option<&str>, date: u64| {
            let mut env = env.clone();
            for k in ["GIT_AUTHOR_DATE", "GIT_COMMITTER_DATE"] {
                env.insert(k.into(), format!("{date} +0000"));
            }
            let mut args = vec!["commit-tree", tree.as_str(), "-m", message];
            if let Some(p) = parent {
                args.extend(["-p", p]);
            }
            git_run(&env, &dir, &args).unwrap()
        };
        let start = 1_765_000_000;
        let mut line: Vec<String> = vec![];
        for i in 0..12u64 {
            let parent = line.last().map(String::as_str);
            line.push(commit(&format!("c{}", i + 1), parent, start + i * 3600));
        }
        let snapshot = commit("snapshot", Some(&line[11]), 1_000_000_000);
        let dangling = commit("dangling", Some(&line[11]), start + 13 * 3600);
        let set = |name: &str, to: &str| git_run(&env, &dir, &["update-ref", name, to]).unwrap();
        set("refs/local-ci/base/x", &line[5]);
        set(&format!("{SNAPSHOTS}s"), &snapshot);
        Fixture {
            _temp: temp,
            repo: ObjectsRepo::new(env, dir),
            line,
            dangling,
        }
    }

    fn holds(f: &Fixture, prerequisites: &[&str]) -> bool {
        let p: Vec<String> = prerequisites.iter().map(|s| s.to_string()).collect();
        f.repo.holds_base(&p).unwrap()
    }

    /// The 10th commit is below the snapshot ref only, whose commit is
    /// dated years before the others: `rev-list <c> --not --all` stopped
    /// walking the refs a few commits below the newest ones and called it
    /// missing.
    #[test]
    fn a_commit_below_only_an_old_dated_snapshot_ref_is_held() {
        let f = fixture();
        assert!(holds(&f, &[&f.line[9]]));
        assert!(holds(&f, &[&f.line[2]]));
        assert!(holds(&f, &[&f.line[9], &f.line[2]]));
        assert!(holds(&f, &[]));
    }

    #[test]
    fn a_commit_that_is_not_here_or_below_no_ref_is_not_held() {
        let f = fixture();
        let (env, dir) = (&f.repo.env, &f.repo.dir);
        let blob = git_run(env, dir, &["hash-object", "-w", "--", "/dev/null"]).unwrap();
        let tree = git_run(env, dir, &["write-tree"]).unwrap();
        assert!(!holds(&f, &["1111111111111111111111111111111111111111"]));
        assert!(!holds(&f, &[&f.dangling]));
        assert!(!holds(&f, &[&blob]));
        assert!(!holds(&f, &[&tree]));
        assert!(!holds(&f, &[&f.line[9], &f.dangling]));
        assert!(!holds(&f, &["--all"]));
    }
}

#[cfg(test)]
thread_local! { static PUBLISH_FAULT: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) }; }
/// A crash injected at `stage` of a publication (tests only).
#[cfg(test)]
pub(crate) fn set_publish_fault(stage: Option<&'static str>) {
    PUBLISH_FAULT.set(stage);
}
fn publish_fault(stage: &str) -> Result<()> {
    #[cfg(test)]
    if PUBLISH_FAULT.get() == Some(stage) {
        anyhow::bail!("injected {stage}")
    }
    let _ = stage;
    Ok(())
}
