//! The blob operations of the worker (spec chapter 11): receiving a source
//! from the coordinator, and serving an attempt's artifacts back.
//!
//! A source arrives as blobs of three kinds: its manifests (its own first,
//! then the captures of the submodules it names), its files (named by the
//! hash of their content) and, for a Git source, one bundle. A manifest is the
//! authority: only what a staged manifest names is taken, with the size it
//! gives. Everything waits in `<state_dir>/incoming/<source_id>/` until the
//! source is whole:
//!
//! ```text
//! manifest-<hex>-<size>.part|.done   bundle-<hex>-<size>.part|.done
//! parts/content-<hex>-<size>.part    files/content-<hex>-<size>.done
//! reserved                           (the bytes the source may stage in all,
//!                                     and the bytes of the disk it may take)
//! ```
//!
//! The only state of a transfer is those files (the length of a `.part` is
//! what was received), so a transfer that was cut resumes on another
//! connection or after a restart of the agent. The digest is checked when the
//! last byte is there. Once a source has everything, all that can refuse it
//! is checked first (the sizes of the files the store holds already, and the
//! bundle, which is unpacked into a scratch repository beside the clone);
//! then the bundle is unpacked into the repository's clone, the files are
//! moved into the store and the manifests are published (leaf first, the
//! source's own last); only then can an attempt be prepared from it. A
//! source that is refused or dropped before that leaves nothing in the
//! store and nothing in the clone.
//!
//! The worker never asks origin for anything: the clone a bundle is unpacked
//! into has no remote and is made when the first bundle arrives. A
//! `blob_verify` tells the coordinator which commits the clone holds, so the
//! next bundle carries only what is missing.
//!
//! Requests for one source are serialized by a file lock, whichever
//! connection or process they come from; what the sources take together
//! (how many, how many bytes) is decided under one more lock for all of
//! them. The decisions are in [`super::blob_policy`].

use super::blob_policy::{
    bundle_prerequisites, check_content, check_manifest_files, check_put, check_reservation,
    check_stored, content_verdict, displaces, get_range, is_stale, lock_shard, manifest_role,
    may_stage_source, may_start_partial, order_have, outstanding, parse_reservation,
    parse_staged_name, plan_chunk, publish_room, reservation_text, source_total, staged_name,
    staged_verdict, BlobLimits, ChunkStep, Refusal, Reservation, StagedName, Verdict,
    MAX_BUNDLE_HEADER, MAX_HAVE, MAX_SNAPSHOT_REFS,
};
use super::host::Host;
use super::policy::MAX_VERIFY_DIGESTS;
use crate::error::{ApiError, ConflictReason, ErrorCode};
use crate::ids::{Digest, SourceId};
use crate::platform::flock::HeldLock;
use crate::platform::{free_bytes, open_beneath, wall_ms};
use crate::protocol::chunk::clamp_chunk;
use crate::source::classify::{ci_id_of, source_id_of_ci};
use crate::source::diff::{is_blob_hash, BlobWant};
use crate::source::retention::{is_import_token_id, ForgetReport, ImportToken};
use crate::source::store::{verify_manifest, ImportRef, ObjectsRepo};
use crate::source::SourceStore;
use crate::storage::WorkerStore;
use crate::supervisor::spool_plan::relative_path;
use crate::wire::{
    ArtifactRecord, BlobBatchResult, BlobGetRequest, BlobGetResponse, BlobProgress,
    BlobPutBatchRequest, BlobPutBatchResponse, BlobPutRequest, BlobPutResponse, BlobVerifyRequest,
    BlobVerifyResponse, Bytes, RepositoryHave, SchemaVersion, SourceBlobKind,
};
use crate::workspace::plan::clone_dir_name;
use crate::workspace::Workspaces;
use local_ci::source::{SourceError, SourceManifest as CiManifest};
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, TryLockError};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, FileExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant, UNIX_EPOCH};

/// Where a host takes a source in. The agent asks its [`Host`] for one.
pub trait BlobSink: Send + Sync {
    fn put(&self, limits: &BlobLimits, r: &BlobPutRequest) -> Result<BlobPutResponse, ApiError>;
    /// Several whole files of one source in one request (`blob_batch_v1`).
    fn put_batch(
        &self,
        limits: &BlobLimits,
        r: &BlobPutBatchRequest,
    ) -> Result<BlobPutBatchResponse, ApiError>;
    fn verify(
        &self,
        limits: &BlobLimits,
        r: &BlobVerifyRequest,
    ) -> Result<BlobVerifyResponse, ApiError>;
    /// Every tick: drop the sources nobody added to for
    /// [`BlobLimits::stale_ms`] (spec 25.8, 25.10). Waits for no lock.
    fn drop_stale(&self, _limits: &BlobLimits) {}
    /// At the agent's start, under `agent.lock` and before anything is
    /// received: remove the import tokens no receiving directory records
    /// (spec 25.8, 4). `None`: this sink keeps no tokens.
    fn forget_unowned(&self) -> Result<Option<ForgetReport>, ApiError> {
        Ok(None)
    }
}

/// The file in a source's staging directory that holds its reservation.
const RESERVED: &str = "reserved";
const RESERVED_TMP: &str = "reserved.tmp";
/// The file in a source's staging directory that records the import token
/// its publication takes (spec 25.8, 1): the directory owns the token.
const IMPORT_TOKEN: &str = "import-token";
const IMPORT_TOKEN_TMP: &str = "import-token.tmp";
/// The refs an unpacked bundle of the source made in its clone, recorded
/// until the source is published: a directory thrown away before that drops
/// them the way a refusal does (spec 25.8, 3).
const MADE_REFS: &str = "made-refs";
const MADE_REFS_TMP: &str = "made-refs.tmp";
/// Where the files of a source wait: part-way, and whole.
const PARTS: &str = "parts";
const FILES: &str = "files";
/// How many of the files a source still misses `complete` looks up in the
/// store at first, under one lock and one connection; each next slice is
/// twice as many, up to [`COMPLETE_LOOKUP`].
const COMPLETE_LOOKUP_FIRST: usize = 32;
/// The most files `complete` looks up in the store at once.
const COMPLETE_LOOKUP: usize = 4096;

fn invalid(m: impl Into<String>) -> ApiError {
    ApiError::new(ErrorCode::InvalidInput, m)
}

/// A frozen plan is kept apart from the sources ([`super::ci_task::put_plan`]).
fn not_of_a_source() -> ApiError {
    invalid("a frozen plan is not a blob of a source")
}

fn overloaded(m: impl Into<String>) -> ApiError {
    ApiError::new(ErrorCode::Overloaded, m)
}

fn internal(what: &str, e: impl std::fmt::Display) -> ApiError {
    ApiError::new(ErrorCode::Internal, format!("{what}: {e}"))
}

fn io_err(e: io::Error) -> ApiError {
    internal("incoming blobs", e)
}

/// Is the error about what was sent? Only the errors that say so by their
/// type are: a check of the manifests or of the bundle that did not hold
/// ([`SourceError::Corrupt`], [`SourceError::UnsafePath`]). Everything else
/// (Git could not be run, the disk is full, a ref is locked) is taken for a
/// fault of this host: the sender must not throw away a good source for it.
///
/// The limit of this: Git says "the pack is broken" and "the disk is full"
/// the same way (it exits with 128), and local-ci passes both on without a
/// type. The text of an error is never read to tell them apart. So a bundle
/// whose header is whole and whose pack does not unpack is answered
/// `INTERNAL`, and stays staged until another bundle takes its place or the
/// source is dropped.
fn input_fault(e: &anyhow::Error) -> bool {
    e.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<SourceError>(),
            Some(SourceError::Corrupt { .. } | SourceError::UnsafePath { .. })
        )
    })
}

fn is_object_id(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}

/// What unpacking a bundle left for [`Incoming::complete`]: the clone, the
/// refs that were not in it before, whether the clone was made for this
/// bundle, and the import lock of the clone, held until the source is
/// published or refused.
struct Unpacked {
    repo: ObjectsRepo,
    made: Vec<ImportRef>,
    fresh: bool,
    _importing: HeldLock,
}

fn private_dir(dir: &Path) -> io::Result<()> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
}

fn hex_of(d: &Digest) -> &str {
    d.as_str()
        .strip_prefix(Digest::PREFIX)
        .expect("a digest has its prefix")
}

/// Make `files` durable together. Where a full sync (`F_FULLFSYNC`) is what
/// `sync_all` does (macOS: `fsync` only hands the data to the drive, whose
/// cache is flushed by the full sync), every file but the last is only
/// handed to the drive, and the last one's full sync flushes the drive's
/// cache for all of them: the data of every file was written to the drive
/// before the flush was asked for. Elsewhere `sync_all` is `fsync`, and each
/// file is synced.
fn sync_together(files: &[&File]) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        let Some((last, rest)) = files.split_last() else {
            return Ok(());
        };
        for f in rest {
            rustix::fs::fsync(f)?;
        }
        last.sync_all()
    }
    #[cfg(not(target_os = "macos"))]
    {
        files.iter().try_for_each(|f| f.sync_all())
    }
}

/// Most staged files one publication moves into the store together (open
/// at once, synced together, bound and counted in one transaction each).
const INGEST_GROUP: usize = 256;

/// Most bytes of one such group: the group's temporary files all exist at
/// once, so this bounds the disk they take. A file that is larger by itself
/// goes alone.
const INGEST_GROUP_BYTES: u64 = 64 << 20;

/// Whether the group of `len` files and `bytes` bytes is closed before the
/// next file (of `next` bytes) joins it: it would be too many files or too
/// many bytes. An empty group takes any file.
fn group_closes_before(
    len: usize,
    bytes: u64,
    next: u64,
    max_files: usize,
    max_bytes: u64,
) -> bool {
    len > 0 && (len >= max_files || bytes.saturating_add(next) > max_bytes)
}

/// Why an object of a batch has no answer of its own yet.
const NOT_TAKEN: &str = "not taken";

fn batch_taken(o: &crate::wire::BlobBatchObject) -> BlobBatchResult {
    BlobBatchResult {
        digest: o.digest.clone(),
        accepted: true,
        reason: None,
    }
}

fn batch_refused(o: &crate::wire::BlobBatchObject, why: &str) -> BlobBatchResult {
    BlobBatchResult {
        digest: o.digest.clone(),
        accepted: false,
        reason: Some(why.to_string()),
    }
}

/// What a batch may be before anything of it is looked at.
fn check_batch(limits: &BlobLimits, r: &BlobPutBatchRequest) -> Result<(), ApiError> {
    use crate::wire::{BLOB_BATCH_MAX_BYTES, BLOB_BATCH_MAX_OBJECTS};
    if r.objects.is_empty() || r.objects.len() > BLOB_BATCH_MAX_OBJECTS {
        return Err(invalid(format!(
            "a batch holds 1 to {BLOB_BATCH_MAX_OBJECTS} objects"
        )));
    }
    let mut bytes = 0usize;
    let mut seen = BTreeSet::new();
    for o in &r.objects {
        let len = o.data.0.len();
        check_put(limits, SourceBlobKind::Content, len as u64, 0, len).map_err(invalid)?;
        bytes = bytes.saturating_add(len);
        if !seen.insert(hex_of(&o.digest)) {
            return Err(invalid("an object is in the batch twice"));
        }
    }
    if bytes > BLOB_BATCH_MAX_BYTES {
        return Err(invalid(format!(
            "a batch holds at most {BLOB_BATCH_MAX_BYTES} bytes"
        )));
    }
    Ok(())
}

fn digest_of_file(path: &Path) -> io::Result<Digest> {
    let mut f = File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 64 << 10];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    let hex: String = h.finalize().iter().map(|b| format!("{b:02x}")).collect();
    Ok(Digest::parse(&format!("{}{hex}", Digest::PREFIX)).expect("a sha256 renders as a digest"))
}

/// The length of a staged file; `None` when there is none. Anything but a
/// regular file under that name is not ours and is an error.
fn staged_len(path: &Path) -> Result<Option<u64>, ApiError> {
    match fs::symlink_metadata(path) {
        Ok(m) if m.is_file() => Ok(Some(m.len())),
        Ok(_) => Err(internal(
            "incoming blobs",
            format!("{} is not a regular file", path.display()),
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_err(e)),
    }
}

/// Our own staged file, gone. A missing one is fine.
fn remove_staged(path: &Path) {
    let _ = fs::remove_file(path);
}

/// A staged file of a source: its name, and what the name tells.
#[derive(Debug, Clone)]
struct StagedFile {
    name: String,
    kind: SourceBlobKind,
    hex: String,
    size: u64,
    done: bool,
}

impl StagedFile {
    fn as_name(&self) -> StagedName<'_> {
        StagedName {
            kind: self.kind,
            hex: &self.hex,
            size: self.size,
            done: self.done,
        }
    }
}

/// The names in a directory that are staged files of ours.
fn listing(dir: &Path) -> Result<Vec<StagedFile>, ApiError> {
    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(io_err(e)),
    };
    let mut out = vec![];
    for entry in entries {
        let name = entry.map_err(io_err)?.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(n) = parse_staged_name(name) {
            out.push(StagedFile {
                name: name.to_string(),
                kind: n.kind,
                hex: n.hex.to_string(),
                size: n.size,
                done: n.done,
            });
        }
    }
    Ok(out)
}

/// What [`Incoming::begin`] looks at before a content file of a source is
/// started, for the files of one `blob_put_batch`: listed once for the
/// batch, not once for each file (which made a batch of n files read its
/// directories n times), and kept as the batch starts, puts away and
/// finishes files. The source's lock is held throughout, so nothing else
/// changes the directories meanwhile.
struct BatchParts {
    /// Part-way files at the top of the source's directory (its manifests
    /// and its bundle).
    others: usize,
    /// The files under `parts/`.
    parts: Vec<StagedFile>,
    /// `parts/` is there, and private.
    made: bool,
}

impl BatchParts {
    fn list(dir: &Path) -> Result<Self, ApiError> {
        Ok(BatchParts {
            others: listing(dir)?.iter().filter(|f| !f.done).count(),
            parts: listing(&dir.join(PARTS))?,
            made: false,
        })
    }

    /// [`Incoming::begin`] for the content file `hex` of `size`: the
    /// part-way file of the same blob under another size is put away, and
    /// the file may start only while fewer than `max_partials` are part-way.
    fn begin(
        &mut self,
        limits: &BlobLimits,
        dir: &Path,
        hex: &str,
        size: u64,
    ) -> Result<(), ApiError> {
        let new = StagedName {
            kind: SourceBlobKind::Content,
            hex,
            size,
            done: false,
        };
        let home = dir.join(PARTS);
        self.parts.retain(|f| {
            let displaced = displaces(&new, true, &f.as_name());
            if displaced {
                remove_staged(&home.join(&f.name));
            }
            !displaced
        });
        if !may_start_partial(limits, self.others + self.parts.len()) {
            return Err(overloaded("too many blobs of the source are part-way"));
        }
        if !self.made {
            private_dir(&home).map_err(io_err)?;
            self.made = true;
        }
        self.parts.push(StagedFile {
            name: staged_name(SourceBlobKind::Content, hex, size, false),
            kind: SourceBlobKind::Content,
            hex: hex.to_string(),
            size,
            done: false,
        });
        Ok(())
    }

    /// The file `name` under `parts/` is gone (removed, or renamed whole).
    fn gone(&mut self, name: &str) {
        self.parts.retain(|f| f.name != name);
    }

    /// [`remove_staged`] of the file `name` under `parts/` of `dir`: what
    /// could not be removed (anything but a file, say) is still counted.
    fn remove(&mut self, dir: &Path, name: &str) {
        match fs::remove_file(dir.join(PARTS).join(name)) {
            Ok(()) => self.gone(name),
            Err(e) if e.kind() == io::ErrorKind::NotFound => self.gone(name),
            Err(_) => {}
        }
    }
}

/// What the manifests and the bundle of a source take: the sizes their
/// staged files (whole or part-way) were announced with.
fn announced(files: &[StagedFile]) -> (u64, u64) {
    let sum = |kind| {
        files
            .iter()
            .filter(|f| f.kind == kind)
            .fold(0u64, |a, f| a.saturating_add(f.size))
    };
    (sum(SourceBlobKind::Manifest), sum(SourceBlobKind::Bundle))
}

/// What is kept of a staged manifest between requests: not its body (that
/// is read again from its file when the source is published).
struct ManifestInfo {
    /// The digest (hex) and size its staged file is named by.
    hex: String,
    size: u64,
    /// The submodule captures it names, and whether each is a dirty one.
    subs: Vec<(String, bool)>,
    repository_id: Option<String>,
    execution_commit: Option<String>,
    worktree_tree: Option<String>,
}

/// The manifests staged for a source and what they ask for. Derived from the
/// staged files alone: it is rebuilt from them whenever it is not at hand.
#[derive(Default)]
struct Staged {
    /// By the id local-ci's store knows.
    manifests: BTreeMap<String, ManifestInfo>,
    /// The files the manifests name: hash to size.
    wanted: BTreeMap<String, u64>,
    /// The ones of `wanted` not seen whole yet.
    missing: BTreeSet<String>,
    /// The submodule captures the manifests name.
    named: BTreeSet<String>,
    /// The sum of `wanted`.
    bytes: u64,
}

impl Staged {
    /// The size of the largest file the manifests name.
    fn largest(&self) -> u64 {
        self.wanted.values().copied().max().unwrap_or(0)
    }

    /// Take `m`, whose files new to the source are `new` (see
    /// [`check_manifest_files`]: a size already known is never replaced).
    fn add(&mut self, m: &CiManifest, new: &BTreeMap<&str, u64>, hex: &str, size: u64) {
        for (hash, size) in new {
            self.wanted.insert(hash.to_string(), *size);
            self.missing.insert(hash.to_string());
            self.bytes = self.bytes.saturating_add(*size);
        }
        let mut subs = vec![];
        for s in &m.submodules {
            if let Some(id) = &s.source_id {
                self.named.insert(id.clone());
                subs.push((id.clone(), s.dirty));
            }
        }
        self.manifests.insert(
            m.source_id.clone(),
            ManifestInfo {
                hex: hex.to_string(),
                size,
                subs,
                repository_id: m.repository_id.clone(),
                execution_commit: m.execution_commit.clone(),
                worktree_tree: m.worktree_tree.clone(),
            },
        );
    }

    /// The staged manifests below `root`, leaf first, `root` last.
    fn leaf_first(&self, root: &str) -> Vec<String> {
        fn walk(s: &Staged, id: &str, seen: &mut BTreeSet<String>, out: &mut Vec<String>) {
            if !seen.insert(id.to_string()) {
                return;
            }
            let Some(m) = s.manifests.get(id) else {
                return;
            };
            for (sub, _) in &m.subs {
                walk(s, sub, seen, out);
            }
            out.push(id.to_string());
        }
        let mut out = vec![];
        walk(self, root, &mut BTreeSet::new(), &mut out);
        out
    }

    /// The sources whose commits the bundle carries: `root` and the dirty
    /// submodule captures the staged manifests name.
    fn carried(&self, root: &str) -> BTreeSet<String> {
        let mut out: BTreeSet<String> = [root.to_string()].into();
        for m in self.manifests.values() {
            out.extend(m.subs.iter().filter(|s| s.1).map(|s| s.0.clone()));
        }
        out
    }
}

/// What a manifest from outside must be before anything of it is kept, on
/// top of the store's own check: every name that later becomes part of a
/// path in the store is well-formed.
fn check_manifest(m: &CiManifest) -> Result<(), ApiError> {
    verify_manifest(m).map_err(|e| invalid(format!("the manifest is refused: {e:#}")))?;
    if source_id_of_ci(&m.source_id).is_none() {
        return Err(invalid("the manifest has no well-formed id"));
    }
    if m.object_manifest
        .entries
        .iter()
        .any(|e| !is_blob_hash(&e.hash))
    {
        return Err(invalid(
            "the manifest names a file by something that is not a hash",
        ));
    }
    let subs = m.submodules.iter().filter_map(|s| s.source_id.as_deref());
    if subs.into_iter().any(|id| source_id_of_ci(id).is_none()) {
        return Err(invalid(
            "the manifest names a submodule capture by a malformed id",
        ));
    }
    // (what is handed to Git later is an object id, and nothing else)
    let mut ids = [
        &m.execution_commit,
        &m.merge_base,
        &m.index_tree,
        &m.worktree_tree,
    ]
    .into_iter()
    .flatten();
    if ids.any(|id| !is_object_id(id)) {
        return Err(invalid(
            "the manifest names a commit or a tree by something that is not an id",
        ));
    }
    Ok(())
}

fn entries_of(m: &CiManifest) -> impl Iterator<Item = (&str, u64)> {
    m.object_manifest
        .entries
        .iter()
        .map(|e| (e.hash.as_str(), e.size))
}

/// A manifest that was staged, read again and checked again.
fn read_manifest(path: &Path, limits: &BlobLimits) -> Result<CiManifest, ApiError> {
    let fits = staged_len(path)?.is_some_and(|n| n <= limits.max_manifest_bytes);
    if !fits {
        return Err(internal("incoming blobs", "a staged manifest is gone"));
    }
    let bytes = fs::read(path).map_err(io_err)?;
    let m: CiManifest = serde_json::from_slice(&bytes)
        .map_err(|e| invalid(format!("the manifest does not parse: {e}")))?;
    check_manifest(&m)?;
    Ok(m)
}

/// The first bytes of a staged bundle: enough to hold its header.
fn bundle_head(path: &Path) -> io::Result<Vec<u8>> {
    let mut head = vec![];
    File::open(path)?
        .take(MAX_BUNDLE_HEADER as u64)
        .read_to_end(&mut head)?;
    Ok(head)
}

fn read_reserved(dir: &Path) -> Option<Reservation> {
    parse_reservation(&fs::read_to_string(dir.join(RESERVED)).ok()?)
}

/// The bytes the staged files of a source hold on the disk: what is there,
/// not what their names announce.
/// The id of the import token the staging directory `dir` records. `Ok(None)`
/// when it records none; an error when the record cannot be read or names
/// no token.
fn recorded_token(dir: &Path) -> io::Result<Option<String>> {
    use std::io::Read as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    // (no link is followed, and a FIFO does not block the open; only a
    // regular file is read: any other inode cannot be read, so it keeps
    // everything, and `doctor` counts it)
    let mut file = match fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(dir.join(IMPORT_TOKEN))
    {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    if !file.metadata()?.is_file() {
        return Err(io::Error::other(
            "the import token record is no regular file",
        ));
    }
    let mut text = String::new();
    file.read_to_string(&mut text)?;
    if !is_import_token_id(&text) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the import token record names no token",
        ));
    }
    Ok(Some(text))
}

/// For `doctor`: the staging directories under `<state_dir>/incoming` (at
/// most 10,000 looked at) whose import token record exists and cannot be
/// read. A discard keeps such a directory and its token's files (spec 25.8
/// 5a); a record that names no token is not counted (it is no owner).
pub fn unreadable_import_tokens(state_dir: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(state_dir.join("incoming")) else {
        return 0;
    };
    entries
        .take(10_000)
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .filter(|e| match recorded_token(&e.path()) {
            Ok(_) => false,
            Err(e) => e.kind() != io::ErrorKind::InvalidData,
        })
        .count() as u64
}

/// The record of [`MADE_REFS`]: the repository, then one ref a line
/// (`name`, the source it is the snapshot of or `-`, its commit or `-`).
fn made_refs_text(repository_id: &str, refs: &[ImportRef]) -> String {
    let dash = |v: &Option<String>| v.clone().unwrap_or_else(|| "-".into());
    let mut out = format!("{repository_id}\n");
    for r in refs {
        out.push_str(&format!(
            "{} {} {}\n",
            r.name,
            dash(&r.snapshot_of),
            dash(&r.commit)
        ));
    }
    out
}

/// The CI id of the work directory named `dir` (a [`SourceId`]).
fn source_id_of_ci_dir(dir: &str) -> Option<String> {
    ci_id_of(&SourceId::parse(dir).ok()?)
}

/// `None` when there is no record or it is not one this module wrote.
fn read_made_refs(dir: &Path) -> Option<(String, Vec<ImportRef>)> {
    let text = fs::read_to_string(dir.join(MADE_REFS)).ok()?;
    let mut lines = text.lines();
    let repository_id = lines.next()?.to_string();
    let some = |v: &str| (v != "-").then(|| v.to_string());
    let mut refs = vec![];
    for line in lines {
        let mut parts = line.split(' ');
        let (name, of, commit) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() || !name.starts_with("refs/") {
            return None;
        }
        refs.push(ImportRef {
            name: name.to_string(),
            snapshot_of: some(of),
            commit: some(commit),
        });
    }
    Some((repository_id, refs))
}

fn staged_bytes(dir: &Path) -> u64 {
    let mut sum = 0u64;
    for d in [dir.to_path_buf(), dir.join(PARTS), dir.join(FILES)] {
        for f in listing(&d).unwrap_or_default() {
            if let Ok(m) = fs::symlink_metadata(d.join(f.name)) {
                sum = sum.saturating_add(m.len());
            }
        }
    }
    sum
}

/// The free space of the file system `path` is on, or will be on once it is
/// made (the nearest directory above it that exists is asked).
fn free_at(read: &FreeReading, path: &Path) -> io::Result<u64> {
    let mut at = path;
    loop {
        match read(at) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => match at.parent() {
                Some(up) => at = up,
                None => return Err(e),
            },
            other => return other,
        }
    }
}

/// How the free space of a file system is read ([`free_bytes`]).
pub type FreeReading = Box<dyn Fn(&Path) -> io::Result<u64> + Send + Sync>;

enum Progress {
    /// Not whole yet; this many bytes are held.
    At(u64),
    /// Every byte is there and the digest is right: the staged file.
    Whole(PathBuf),
}

/// The receiving side of the worker's source store.
pub struct Incoming {
    /// `<state_dir>/incoming`.
    root: PathBuf,
    store: SourceStore,
    workspaces: Workspaces,
    env: BTreeMap<String, String>,
    free: FreeReading,
    /// What is staged per source, kept between requests. Only read and
    /// written under the source's file lock.
    cache: Mutex<BTreeMap<String, Staged>>,
}

impl Incoming {
    /// `env` is what Git runs with; `workspaces` names the clones the
    /// bundles are unpacked into (the ones attempts are prepared from).
    pub fn new(
        state_dir: &Path,
        store: SourceStore,
        workspaces: Workspaces,
        env: BTreeMap<String, String>,
    ) -> Self {
        Incoming {
            root: state_dir.join("incoming"),
            store,
            workspaces,
            env,
            free: Box::new(free_bytes),
            cache: Mutex::default(),
        }
    }

    /// Read the free space of the disk with `free` (a test gives the
    /// numbers of a disk it does not have).
    pub fn with_free_reading(mut self, free: FreeReading) -> Self {
        self.free = free;
        self
    }

    /// The free space there is for a source: of the file systems the staged
    /// files, the store and the clones are on, the one with the least. What
    /// a source writes is asked of that one number, wherever it goes: right
    /// when the three are one file system, and on the safe side when not.
    fn free_room(&self) -> io::Result<u64> {
        let mut least = u64::MAX;
        for place in [
            self.root.clone(),
            self.store.root().to_path_buf(),
            self.workspaces.clones_root(),
        ] {
            least = least.min(free_at(&self.free, &place)?);
        }
        Ok(least)
    }

    fn dir(&self, source: &SourceId) -> PathBuf {
        self.root.join(source.as_str())
    }

    fn lock_file(&self, name: &str) -> Result<File, ApiError> {
        let dir = self.root.join("locks");
        private_dir(&dir).map_err(io_err)?;
        fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(dir.join(format!("{name}.lock")))
            .map_err(io_err)
    }

    /// `f` locked, held until it is dropped. Whoever holds it (any
    /// connection or process) is waited for, but not for ever.
    fn wait_lock(f: File, limits: &BlobLimits, busy: &str) -> Result<HeldLock, ApiError> {
        let start = Instant::now();
        loop {
            match f.try_lock() {
                Ok(()) => return Ok(HeldLock::new(f)),
                Err(TryLockError::WouldBlock) => {}
                Err(TryLockError::Error(e)) => return Err(io_err(e)),
            }
            if start.elapsed() >= Duration::from_millis(limits.lock_wait_ms) {
                return Err(overloaded(busy));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// The lock of `source`: one request on a source at a time.
    fn lock(&self, source: &SourceId, limits: &BlobLimits) -> Result<HeldLock, ApiError> {
        let f = self.lock_file(&lock_shard(source.as_str()).to_string())?;
        let busy = format!("source {source} is busy with another transfer");
        Self::wait_lock(f, limits, &busy)
    }

    /// The lock over all sources: how many are part-way and what they have
    /// reserved is read and changed only under it. Taken after a source's
    /// own lock, never before; whoever holds it only tries other sources'
    /// locks, and never waits for one.
    fn lock_all(&self, limits: &BlobLimits) -> Result<HeldLock, ApiError> {
        let f = self.lock_file("all")?;
        Self::wait_lock(f, limits, "the incoming sources are busy")
    }

    /// Whether `ci_id` is published here: the index's `receive:<id>` root
    /// has its source (spec 25.8 5b (b), (h)1 (iii)), not that the manifest
    /// file exists (a child's file is written before its row).
    fn published(&self, ci_id: &str) -> Result<bool, ApiError> {
        self.store
            .mutation_guard()
            .and_then(|held| self.store.received(&held, ci_id))
            .map_err(|e| internal("source store", format!("{e:#}")))
    }

    /// Remove what we staged for a source, and its directory when nothing
    /// else is in it. Call under the source's lock, holding no source
    /// mutation lock. Should the token not be released or the clone be busy,
    /// everything stays for a later discard (the directory goes stale and
    /// the next tick tries again).
    /// Only a request waits for the clone's import lock (`wait`); the
    /// agent's tick and the stale drop under the lock over all sources only
    /// try it.
    fn discard(&self, source: &str, limits: &BlobLimits, wait: bool) {
        self.cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(source);
        let dir = self.root.join(source);
        // The owner of the token ends: its rows go first (spec 25.8, 3).
        // A record that names no token (cut by a crash, garbage) is no
        // owner: the token it was is unrecorded, and the next start removes
        // it (25.8, 4). One that cannot be read keeps everything.
        match recorded_token(&dir) {
            Ok(Some(id)) => {
                // (without `wait` the caller holds the lock over all
                // sources: only the token's own rows are settled now, the
                // rest is left to the agent's patrol, so this costs no
                // more than the token's absent members)
                let released = if wait {
                    self.store.release_import(&id).map(|_| ())
                } else {
                    self.store.abandon_import_only(&id)
                };
                if released.is_err() {
                    return;
                }
            }
            Ok(None) => {}
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {}
            Err(_) => return,
        }
        // Not published: the refs its bundle made go, but for those of
        // sources that are published by now (as a refusal does): a
        // snapshot, or the index ref of a published source.
        if let Some((repository_id, made)) = read_made_refs(&dir) {
            if let Some(repo) = self.objects(&repository_id) {
                // Under the clone's import lock: another import may have
                // found a ref of ours there and counted on it.
                let busy = format!("the clone of {repository_id} is busy");
                let Ok(_importing) = self.workspaces.import_lock(&repository_id).and_then(|f| {
                    if wait {
                        Self::wait_lock(f, limits, &busy)
                    } else {
                        f.try_lock()
                            .map(|()| HeldLock::new(f))
                            .map_err(|_| overloaded(&busy))
                    }
                }) else {
                    return;
                };
                self.drop_refs(&repo, &made, |r| match r.source() {
                    Some(id) => self.published(id).unwrap_or(true),
                    None => true,
                });
                // (g)7, (g)29: the snapshot and index refs of this source,
                // derived from its id, go too unless published or named by
                // a `clone_ref` row (refs the bundle did not make: an
                // earlier import's). Step 4 removes them, from a
                // `ref_drop:` row: no git here (review round 1, L2, L9).
                if let Some(id) = source_id_of_ci_dir(source) {
                    if !self.published(&id).unwrap_or(true) {
                        let clone = clone_dir_name(&repository_id);
                        let _ = self.store.queue_ref_drop(&clone, &id);
                    }
                }
            }
        }
        remove_staged(&dir.join(MADE_REFS_TMP));
        remove_staged(&dir.join(MADE_REFS));
        remove_staged(&dir.join(IMPORT_TOKEN_TMP));
        remove_staged(&dir.join(IMPORT_TOKEN));
        for sub in [dir.join(PARTS), dir.join(FILES), dir.clone()] {
            for f in listing(&sub).unwrap_or_default() {
                remove_staged(&sub.join(f.name));
            }
        }
        let _ = fs::remove_dir(dir.join(PARTS));
        let _ = fs::remove_dir(dir.join(FILES));
        // the reservation goes last: a directory without one counts for all
        // a source may take
        remove_staged(&dir.join(RESERVED_TMP));
        remove_staged(&dir.join(RESERVED));
        let _ = fs::remove_dir(&dir);
    }

    /// Is no staged file of ours in the staging directory `dir`?
    fn holds_nothing(dir: &Path) -> bool {
        [dir.join(PARTS), dir.to_path_buf(), dir.join(FILES)]
            .iter()
            .all(|d| listing(d).is_ok_and(|l| l.is_empty()))
    }

    /// Nothing of a source that has no staged file stays.
    fn discard_if_empty(&self, source: &SourceId, limits: &BlobLimits) {
        if Self::holds_nothing(&self.dir(source)) {
            self.discard(source.as_str(), limits, true);
        }
    }

    /// What is staged for the source: from the cache, or read again from the
    /// staged manifests (after a restart, or when another process added one).
    fn staged(&self, source: &SourceId, limits: &BlobLimits) -> Result<Staged, ApiError> {
        let dir = self.dir(source);
        let done: Vec<StagedFile> = listing(&dir)?
            .into_iter()
            .filter(|f| f.kind == SourceBlobKind::Manifest && f.done)
            .collect();
        let cached = self
            .cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(source.as_str());
        if let Some(st) = cached {
            let same = st.manifests.len() == done.len()
                && done
                    .iter()
                    .all(|f| st.manifests.values().any(|m| m.hex == f.hex));
            if same {
                return Ok(st);
            }
        }
        let mut st = Staged::default();
        for f in done {
            let path = dir.join(&f.name);
            let taken = read_manifest(&path, limits).ok().and_then(|m| {
                let new = check_manifest_files(limits, &st.wanted, &mut entries_of(&m)).ok()?;
                st.add(&m, &new, &f.hex, f.size);
                Some(())
            });
            if taken.is_none() {
                // Not what this module would have promoted: ours, and useless.
                remove_staged(&path);
            }
        }
        Ok(st)
    }

    fn keep(&self, source: &SourceId, st: Staged) {
        if !self.dir(source).is_dir() {
            return;
        }
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        // The cache only saves reading manifests again: it is emptied rather
        // than grown past what may be staged at once.
        if cache.len() >= 64 {
            cache.clear();
        }
        cache.insert(source.as_str().to_string(), st);
    }

    /// The sources that are part-way: the directories named like a source.
    fn staged_sources(&self) -> Result<Vec<String>, ApiError> {
        let mut out = vec![];
        for entry in fs::read_dir(&self.root).map_err(io_err)? {
            let entry = entry.map_err(io_err)?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if SourceId::parse(name).is_ok_and(|id| id.as_str() == name) {
                out.push(name.to_string());
            }
        }
        Ok(out)
    }

    /// When the newest thing of a staged source was written.
    fn newest_ms(dir: &Path) -> u64 {
        let ms = |m: fs::Metadata| {
            m.modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map_or(u64::MAX, |d| d.as_millis() as u64)
        };
        let mut newest = fs::symlink_metadata(dir).map_or(u64::MAX, ms);
        for sub in [dir.to_path_buf(), dir.join(PARTS), dir.join(FILES)] {
            for entry in fs::read_dir(sub).into_iter().flatten().flatten() {
                newest = newest.max(entry.metadata().map_or(u64::MAX, ms));
            }
        }
        newest
    }

    /// Room for one more source, or `OVERLOADED`. When there is none, the
    /// sources nobody added to for a long time are dropped first (each under
    /// its own lock, and only when that lock is free). `source` is the one
    /// whose lock the caller holds; the caller holds the lock over all
    /// sources too.
    fn admit(&self, limits: &BlobLimits, source: &SourceId) -> Result<(), ApiError> {
        if may_stage_source(limits, self.staged_sources()?.len()) {
            return Ok(());
        }
        self.drop_stale_locked(limits, Some(source))?;
        if may_stage_source(limits, self.staged_sources()?.len()) {
            return Ok(());
        }
        Err(overloaded("too many sources are being received"))
    }

    /// Drop the sources nobody added to for a long time, each under its own
    /// lock and only when that lock is free. The caller holds the lock over
    /// all sources, and the lock of `held` when it names one.
    fn drop_stale_locked(
        &self,
        limits: &BlobLimits,
        held: Option<&SourceId>,
    ) -> Result<(), ApiError> {
        let now = wall_ms();
        for other in self.staged_sources()? {
            if !is_stale(limits, now, Self::newest_ms(&self.root.join(&other))) {
                continue;
            }
            if held.is_some_and(|s| lock_shard(&other) == lock_shard(s.as_str())) {
                self.discard(&other, limits, false);
                continue;
            }
            let f = self.lock_file(&lock_shard(&other).to_string())?;
            if f.try_lock().is_ok() {
                let _held = HeldLock::new(f);
                self.discard(&other, limits, false);
            }
        }
        Ok(())
    }

    /// The token the publication of the source staged in `dir` takes: the
    /// one the directory records while its row is pending, else a new one,
    /// recorded before any blob goes in with it (spec 25.8, 1). Call under
    /// the source's lock.
    fn import_token(&self, dir: &Path) -> Result<ImportToken, ApiError> {
        let store_err = |e: anyhow::Error| internal("source store", format!("{e:#}"));
        // (a record that names no token is no owner: a new token replaces it)
        let recorded = match recorded_token(dir) {
            Err(e) if e.kind() == io::ErrorKind::InvalidData => None,
            other => other.map_err(io_err)?,
        };
        if let Some(id) = recorded {
            if let Some(token) = self.store.resume_import(&id).map_err(store_err)? {
                return Ok(token);
            }
        }
        let token = self.store.begin_import().map_err(store_err)?;
        // durable before any blob goes in with it: a record a power loss
        // cut would name no token
        let tmp = dir.join(IMPORT_TOKEN_TMP);
        let mut f = File::create(&tmp).map_err(io_err)?;
        f.write_all(SourceStore::import_token_id(&token).as_bytes())
            .and_then(|()| f.sync_all())
            .map_err(io_err)?;
        fs::rename(&tmp, dir.join(IMPORT_TOKEN)).map_err(io_err)?;
        File::open(dir).and_then(|d| d.sync_all()).map_err(io_err)?;
        Ok(token)
    }

    /// Add `made` to what the directory records its bundles made (an
    /// unpack after a restart finds the refs there and makes none).
    fn record_made_refs(
        &self,
        dir: &Path,
        repository_id: &str,
        made: &[ImportRef],
    ) -> Result<(), ApiError> {
        let mut all = match read_made_refs(dir) {
            Some((id, refs)) if id == repository_id => refs,
            _ => vec![],
        };
        for r in made {
            if all.iter().all(|a| a.name != r.name) {
                all.push(r.clone());
            }
        }
        if all.is_empty() {
            return Ok(());
        }
        let tmp = dir.join(MADE_REFS_TMP);
        fs::write(&tmp, made_refs_text(repository_id, &all)).map_err(io_err)?;
        fs::rename(&tmp, dir.join(MADE_REFS)).map_err(io_err)
    }

    /// Let the source take `total` bytes in all ([`source_total`]) and
    /// `room` more of the disk while it is published ([`publish_room`]), or
    /// say why not. With `create`, a source that has no staging directory
    /// yet gets one (when there is room for one more source). Counting the
    /// sources, adding up what they reserved and have not written yet,
    /// looking at the disk and writing the new reservation happen under the
    /// one lock over all sources, so two requests cannot both take the last
    /// room.
    fn reserve(
        &self,
        limits: &BlobLimits,
        source: &SourceId,
        total: Option<u64>,
        room: Option<u64>,
        create: bool,
    ) -> Result<(), ApiError> {
        let _all = self.lock_all(limits)?;
        let dir = self.dir(source);
        let exists = dir.is_dir();
        if !exists {
            if !create {
                return Err(internal("incoming blobs", "the source is not staged"));
            }
            self.admit(limits, source)?;
        }
        let known = read_reserved(&dir);
        let held = known.unwrap_or(Reservation { bytes: 0, disk: 0 });
        let mut pending = outstanding(held.disk, staged_bytes(&dir));
        let mut others = 0u64;
        for other in self.staged_sources()? {
            if other == source.as_str() {
                continue;
            }
            let other_dir = self.root.join(&other);
            let theirs = match read_reserved(&other_dir) {
                Some(r) => r,
                // being removed just now, or only something that is not
                // ours is left in it
                None if !other_dir.is_dir() || Self::holds_nothing(&other_dir) => continue,
                // unknown: it may take all a source may (and publishing a
                // source takes at most twice what it stages)
                None => Reservation {
                    bytes: limits.max_source_bytes,
                    disk: limits.max_source_bytes.saturating_mul(3),
                },
            };
            others = others.saturating_add(theirs.bytes);
            pending = pending.saturating_add(outstanding(theirs.disk, staged_bytes(&other_dir)));
        }
        let free = self.free_room().map_err(io_err)?;
        let reserved = check_reservation(limits, total, room, held, others, pending, free)
            .map_err(|r| match r {
                Refusal::Source => invalid("the source is larger than this worker accepts"),
                Refusal::Incoming => {
                    overloaded("the sources being received take all the room there is for them")
                }
                Refusal::Disk => overloaded("the disk of this worker has no room for the source"),
            })?;
        if !exists {
            private_dir(&dir).map_err(io_err)?;
        }
        if known != Some(reserved) {
            let tmp = dir.join(RESERVED_TMP);
            fs::write(&tmp, reservation_text(reserved)).map_err(io_err)?;
            fs::rename(&tmp, dir.join(RESERVED)).map_err(io_err)?;
        }
        Ok(())
    }

    /// Before the staged file of the blob of `r` is created: put away what
    /// it replaces, count what is part-way, and reserve what it adds.
    fn begin(
        &self,
        limits: &BlobLimits,
        r: &BlobPutRequest,
        st: &Staged,
        root_staged: bool,
    ) -> Result<(), ApiError> {
        let dir = self.dir(&r.source_id);
        let new = StagedName {
            kind: r.kind,
            hex: hex_of(&r.digest),
            size: r.total_size,
            done: false,
        };
        let home = match r.kind {
            SourceBlobKind::Content => dir.join(PARTS),
            _ => dir.clone(),
        };
        let mut kept = vec![];
        for f in listing(&dir)? {
            if displaces(&new, root_staged, &f.as_name()) {
                remove_staged(&dir.join(&f.name));
            } else {
                kept.push(f);
            }
        }
        let mut parts = kept.iter().filter(|f| !f.done).count();
        for f in listing(&dir.join(PARTS))? {
            if displaces(&new, root_staged, &f.as_name()) {
                remove_staged(&dir.join(PARTS).join(&f.name));
            } else {
                parts += 1;
            }
        }
        if !may_start_partial(limits, parts) {
            return Err(overloaded("too many blobs of the source are part-way"));
        }
        if r.kind != SourceBlobKind::Content {
            // a file is reserved when its manifest is staged; these when
            // they start
            let (manifests, bundle) = announced(&kept);
            let (manifests, bundle) = match r.kind {
                SourceBlobKind::Manifest => (manifests.checked_add(r.total_size), Some(bundle)),
                _ => (Some(manifests), bundle.checked_add(r.total_size)),
            };
            let sizes = manifests.zip(bundle);
            let total = sizes.and_then(|(m, b)| source_total(m, b, st.bytes));
            let room = sizes.and_then(|(m, b)| publish_room(m, b, st.largest()));
            self.reserve(limits, &r.source_id, total, room, true)?;
        }
        private_dir(&home).map_err(io_err)
    }

    /// Take the chunk of `r` into `part`, the staged file of its blob.
    /// `begin` runs before the file is created.
    fn append(
        &self,
        part: &Path,
        r: &BlobPutRequest,
        begin: impl FnOnce() -> Result<(), ApiError>,
    ) -> Result<Progress, ApiError> {
        let held = staged_len(part)?;
        let data = &r.data.0;
        let (skip, complete) =
            match plan_chunk(held.unwrap_or(0), r.total_size, r.offset, data.len()) {
                ChunkStep::Behind => return Ok(Progress::At(held.unwrap_or(0))),
                ChunkStep::Overlong => {
                    remove_staged(part);
                    return Err(invalid(
                        "the staged bytes are not this blob's; send it again from the start",
                    ));
                }
                ChunkStep::Append { skip, complete } => (skip, complete),
            };
        let mut open = fs::OpenOptions::new();
        open.append(true).custom_flags(libc::O_NOFOLLOW);
        if held.is_none() {
            begin()?;
            open.create_new(true).mode(0o600);
        }
        let mut f = open.open(part).map_err(io_err)?;
        f.write_all(&data[skip..]).map_err(io_err)?;
        if !complete {
            return Ok(Progress::At(
                held.unwrap_or(0).max(r.offset + data.len() as u64),
            ));
        }
        f.sync_all().map_err(io_err)?;
        drop(f);
        if digest_of_file(part).map_err(io_err)? != r.digest {
            remove_staged(part);
            return Err(invalid(format!(
                "the bytes of {} do not have that digest; send it again from the start",
                r.digest
            )));
        }
        Ok(Progress::Whole(part.to_path_buf()))
    }

    /// A manifest arrived whole: take it for the source, or refuse it. A
    /// manifest that is refused for what it says is removed; one there is no
    /// room for right now (`OVERLOADED`) stays, and is taken when its last
    /// chunk is sent again.
    fn stage_manifest(
        &self,
        limits: &BlobLimits,
        r: &BlobPutRequest,
        root_id: &str,
        part: &Path,
        st: &mut Staged,
    ) -> Result<(), ApiError> {
        let dir = self.dir(&r.source_id);
        let hex = hex_of(&r.digest);
        let checked = (|| {
            let m = read_manifest(part, limits)?;
            manifest_role(
                limits,
                m.source_id == root_id,
                st.manifests.contains_key(root_id),
                st.named.contains(&m.source_id),
                st.manifests.len(),
            )
            .map_err(invalid)?;
            if st.manifests.contains_key(&m.source_id) {
                // The same manifest in another spelling: the staged one stays.
                return Ok(None);
            }
            let stored = self
                .store
                .manifest(&m.source_id)
                .map_err(|e| internal("source store", format!("{e:#}")))?;
            // A capture the store holds is never written again (the one that
            // is there is the one attempts were prepared from): the same
            // manifest is staged as any other, so the source knows it has
            // it, and is left out when the source is published; another one
            // under that id is refused.
            if stored.is_some_and(|stored| stored != m) {
                return Err(invalid(format!(
                    "another manifest is published as {}",
                    m.source_id
                )));
            }
            Ok(Some(m))
        })();
        let m = match checked {
            Ok(Some(m)) => m,
            Ok(None) => {
                remove_staged(part);
                return Ok(());
            }
            Err(e) => {
                remove_staged(part);
                return Err(e);
            }
        };
        let new = match check_manifest_files(limits, &st.wanted, &mut entries_of(&m)) {
            Ok(new) => new,
            Err(why) => {
                remove_staged(part);
                return Err(invalid(why));
            }
        };
        // A file the store holds is the one a manifest names only with the
        // same size: refused here, before any of the source's files come.
        // (Looked at again when the source is published: the store may get
        // the file meanwhile.)
        // (one look at the store for all of them: one lock and one
        // connection to its index, not one of each per file)
        let held = self.store.blob_sizes(new.keys().copied());
        for ((_, size), held) in new.iter().zip(held) {
            if let Err(why) = check_stored(held, *size) {
                remove_staged(part);
                return Err(invalid(why));
            }
        }
        let (manifests, bundle) = announced(&listing(&dir)?);
        let files = new
            .values()
            .try_fold(st.bytes, |sum, size| sum.checked_add(*size));
        let total = files.and_then(|f| source_total(manifests, bundle, f));
        let largest = new.values().copied().fold(st.largest(), u64::max);
        let room = publish_room(manifests, bundle, largest);
        if let Err(e) = self.reserve(limits, &r.source_id, total, room, false) {
            if e.code != ErrorCode::Overloaded {
                remove_staged(part);
            }
            return Err(e);
        }
        let done = dir.join(staged_name(r.kind, hex, r.total_size, true));
        fs::rename(part, done).map_err(io_err)?;
        st.add(&m, &new, hex, r.total_size);
        Ok(())
    }

    /// The clone of a repository the bundles are unpacked into, when there
    /// is one. Asking never makes one.
    fn objects(&self, repository_id: &str) -> Option<ObjectsRepo> {
        let dir = self
            .workspaces
            .clones_root()
            .join(clone_dir_name(repository_id));
        dir.join(".git")
            .exists()
            .then(|| ObjectsRepo::new(self.env.clone(), dir))
    }

    /// Does `repo` hold the commits the bundle of the source carries (those
    /// of the sources in `carried`), each below its snapshot ref and with
    /// the tree its manifest gives?
    ///
    /// `Ok(false)` is "no". A Git or a store that could not be asked is an
    /// error (`INTERNAL`), never a "no": the commits may well be there.
    fn commits_here(
        &self,
        repo: &ObjectsRepo,
        st: &Staged,
        carried: &BTreeSet<String>,
    ) -> Result<bool, ApiError> {
        let said = |checked: anyhow::Result<()>| match checked {
            Ok(()) => Ok(true),
            Err(e) if input_fault(&e) || crate::source::store::input_gone(&e).is_some() => {
                Ok(false)
            }
            Err(e) => Err(internal("the clone", format!("{e:#}"))),
        };
        for id in carried {
            let here = match st.manifests.get(id) {
                Some(info) => match info.execution_commit.as_deref() {
                    Some(commit) => {
                        said(repo.check_snapshot(id, commit, info.worktree_tree.as_deref()))?
                    }
                    None => true,
                },
                // published before, by another transfer: ask the store's copy
                None => match self
                    .store
                    .manifest(id)
                    .map_err(|e| internal("source store", format!("{e:#}")))?
                {
                    Some(m) => said(repo.check_reachable(&m))?,
                    None => false,
                },
            };
            if !here {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Remove from `repo` the refs of `made` that `keep` does not ask for,
    /// each only while it is at the commit the import set it to. What does
    /// not go stays: there is nobody to tell.
    fn drop_refs(&self, repo: &ObjectsRepo, made: &[ImportRef], keep: impl Fn(&ImportRef) -> bool) {
        let mut removed = false;
        for r in made.iter().filter(|r| !keep(r)) {
            let at = match &r.commit {
                Some(commit) => Some(commit.clone()),
                None => repo.ref_value(&r.name).ok().flatten(),
            };
            if let Some(at) = at {
                removed |= repo.drop_ref(&r.name, &at).is_ok();
            }
        }
        // (spec 25.8 5b (e), review round 1, L2: refs went from a clone,
        // not a scratch repository: its gc is due, as after step 4)
        let clones = self.workspaces.clones_root();
        if removed && repo.dir().parent() == Some(clones.as_path()) {
            if let Some(clone) = repo.dir().file_name().and_then(|n| n.to_str()) {
                let _ = self.store.note_ref_removal(clone);
            }
        }
    }

    /// What the clone of the source's repository holds, for the coordinator
    /// to build a bundle on: the commits of the source that are there
    /// already, then the tips of the other snapshots. `None` when the
    /// repository is not known (no manifest of the source here, or it is not
    /// a Git source).
    fn have(&self, root_id: &str, st: &Staged) -> Option<RepositoryHave> {
        let (repository_id, ids) = match st.manifests.get(root_id) {
            Some(root) => {
                root.execution_commit.as_ref()?;
                (root.repository_id.clone()?, st.carried(root_id))
            }
            None => {
                let m = self.store.manifest(root_id).ok().flatten()?;
                m.execution_commit.as_ref()?;
                (m.repository_id.clone()?, [root_id.to_string()].into())
            }
        };
        let tips = self
            .objects(&repository_id)
            .and_then(|repo| repo.snapshot_tips(MAX_SNAPSHOT_REFS).ok())
            .unwrap_or_default();
        let needed: Vec<String> = tips
            .iter()
            .filter(|t| ids.contains(&t.0))
            .map(|t| t.1.clone())
            .collect();
        let tips = tips.into_iter().map(|t| (t.1, t.2)).collect();
        Some(RepositoryHave {
            repository_id,
            commits: order_have(&needed, tips, MAX_HAVE),
        })
    }

    fn bundle_done(dir: &Path) -> Result<Option<PathBuf>, ApiError> {
        Ok(listing(dir)?
            .into_iter()
            .find(|f| f.kind == SourceBlobKind::Bundle && f.done)
            .map(|f| dir.join(f.name)))
    }

    /// The manifests of the dirty submodules below `root`, at every depth,
    /// each once: the staged ones, and the store's copy of one that was
    /// published before by another transfer. They go into the import with
    /// the bundle, which holds every snapshot ref and every gitlink to them.
    fn nested(
        &self,
        dir: &Path,
        limits: &BlobLimits,
        root: &CiManifest,
        st: &Staged,
    ) -> Result<Vec<CiManifest>, ApiError> {
        let mut out: Vec<CiManifest> = vec![];
        let mut seen = BTreeSet::new();
        let mut todo = vec![root.submodules.clone()];
        while let Some(subs) = todo.pop() {
            for s in subs.iter().filter(|s| s.dirty) {
                let Some(id) = &s.source_id else { continue };
                if !seen.insert(id.clone()) {
                    continue;
                }
                if seen.len() > local_ci::source::MAX_NESTED {
                    return Err(invalid("too many dirty submodules below the source"));
                }
                let m = match st.manifests.get(id) {
                    Some(info) => {
                        let name =
                            staged_name(SourceBlobKind::Manifest, &info.hex, info.size, true);
                        read_manifest(&dir.join(name), limits)?
                    }
                    None => self
                        .store
                        .manifest(id)
                        .map_err(|e| internal("source store", format!("{e:#}")))?
                        .ok_or_else(|| {
                            invalid(format!("the capture {id} of a dirty submodule is not here"))
                        })?,
                };
                if m.execution_commit.is_none() || m.worktree_tree.is_none() {
                    return Err(invalid(format!(
                        "the capture {id} of a dirty submodule has no Git objects"
                    )));
                }
                todo.push(m.submodules.clone());
                out.push(m);
            }
        }
        // (every entry counts, also one that names a capture seen before)
        let entries = std::iter::once(root)
            .chain(&out)
            .flat_map(|m| m.submodules.iter().filter(|s| s.dirty))
            .count();
        if entries > local_ci::source::MAX_DIRTY_SUBMODULES {
            return Err(invalid("too many dirty submodules below the source"));
        }
        Ok(out)
    }

    /// Unpack the staged `bundle` into the clone of `repository_id`.
    ///
    /// A bundle built on commits the clone does not hold is not a broken
    /// one: the coordinator built it on a list that is out of date (or on
    /// none). It is dropped, nothing is made, and the answer (`CONFLICT`,
    /// `bundle_base_missing`) says what the clone does hold, so the next
    /// bundle fits. A bundle that is not one, or does not bring what the
    /// manifests name, is `INVALID_INPUT`, and is dropped.
    ///
    /// The bundle is unpacked into a scratch repository first (the refs of
    /// the clone, its objects borrowed), and what the manifests name is
    /// looked for there: a bundle that is refused has written nothing into
    /// the clone, and has not made one.
    ///
    /// What fails for another reason than the bundle and the manifests is
    /// `INTERNAL`, and the bundle stays staged: sending anything of the
    /// source again tries it once more. See [`input_fault`] for what can be
    /// told apart; once the bundle unpacked in the scratch repository,
    /// nothing that fails in the clone is laid on it.
    fn unpack(
        &self,
        limits: &BlobLimits,
        bundle: &Path,
        repository_id: &str,
        root_id: &str,
        st: &Staged,
    ) -> Result<Unpacked, ApiError> {
        let refuse = |why: String| {
            remove_staged(bundle);
            invalid(format!("the bundle is refused: {why}"))
        };
        let prerequisites = bundle_head(bundle)
            .map_err(io_err)
            .and_then(|head| bundle_prerequisites(&head).map_err(|why| refuse(why.to_string())))?;
        // One import into a clone at a time, whichever source it is for
        // (the lock of the source is held already; never the other way
        // round). Two sources of a repository share the snapshot refs of the
        // dirty submodules they share.
        let busy = format!("the clone of {repository_id} is busy");
        let importing =
            Self::wait_lock(self.workspaces.import_lock(repository_id)?, limits, &busy)?;
        let existing = self.objects(repository_id);
        let fits = match &existing {
            Some(repo) => repo
                .holds_base(&prerequisites)
                .map_err(|e| internal("source store", format!("{e:#}")))?,
            None => prerequisites.is_empty(),
        };
        if !fits {
            remove_staged(bundle);
            let have = self.have(root_id, st).map_or(vec![], |h| h.commits);
            return Err(ApiError::conflict(
                ConflictReason::BundleBaseMissing { have },
                "the bundle is built on commits this worker does not hold; build it on what blob_verify lists",
            ));
        }
        let root = &st.manifests[root_id];
        let dir = bundle.parent().expect("a staged file is in a directory");
        let body = read_manifest(
            &dir.join(staged_name(
                SourceBlobKind::Manifest,
                &root.hex,
                root.size,
                true,
            )),
            limits,
        )?;
        let carried = st.carried(root_id);
        let nested = self
            .nested(dir, limits, &body, st)
            .map_err(|e| match e.code {
                ErrorCode::InvalidInput => refuse(e.message),
                _ => e,
            })?;
        // (the scratch repository stays until the import is done: what the
        // bundle unpacked there is moved into the clone, not unpacked again)
        let (_scratch, trial) = self.workspaces.rehearsal(repository_id)?;
        trial.receive_bundle(bundle, &body, &nested).map_err(|e| {
            if input_fault(&e) {
                refuse(format!("{e:#}"))
            } else {
                internal("unpacking the bundle", format!("{e:#}"))
            }
        })?;
        if !self.commits_here(&trial, st, &carried)? {
            return Err(refuse(
                "it does not bring the commits the manifests name".into(),
            ));
        }
        let fresh = existing.is_none();
        let repo = match existing {
            Some(repo) => repo,
            None => self.workspaces.ensure_clone(repository_id, None)?,
        };
        match self.import(&repo, &trial, bundle, &body, &nested, st, &carried) {
            Ok(made) => Ok(Unpacked {
                repo,
                made,
                fresh,
                _importing: importing,
            }),
            Err(e) => {
                // What unpacked beside the clone did not unpack into it. A
                // clone made just now for this bundle, and still empty, does
                // not stay.
                if fresh {
                    let _ = self.workspaces.remove_clone_if_empty(repository_id);
                }
                if e.code == ErrorCode::InvalidInput {
                    remove_staged(bundle);
                }
                Err(e)
            }
        }
    }

    /// The second half of [`Self::unpack`]: the bundle, which unpacked in
    /// the scratch repository `trial` a moment ago under the same lock, into
    /// the clone itself. Returns the refs that were not in the clone before.
    ///
    /// What the bundle brought into `trial` is moved into the clone and the
    /// refs are taken from there, all or none ([`ObjectsRepo::adopt_from`]):
    /// the bundle is unpacked once. Should that fail, the bundle is unpacked
    /// into the clone as well, as it was before.
    ///
    /// Git failing here is not laid on the bundle (`INTERNAL`). Should the
    /// commits not be in the clone afterwards all the same, the source is
    /// refused (`INVALID_INPUT`) and the refs this import made are removed:
    /// a refused source leaves the clone as it was.
    #[allow(clippy::too_many_arguments)]
    fn import(
        &self,
        repo: &ObjectsRepo,
        trial: &ObjectsRepo,
        bundle: &Path,
        body: &CiManifest,
        nested: &[CiManifest],
        st: &Staged,
        carried: &BTreeSet<String>,
    ) -> Result<Vec<ImportRef>, ApiError> {
        let failed = |e: anyhow::Error| internal("unpacking the bundle", format!("{e:#}"));
        let mut made = vec![];
        for r in ObjectsRepo::import_refs(body, nested) {
            if repo.ref_value(&r.name).map_err(failed)?.is_none() {
                made.push(r);
            }
        }
        let names: Vec<String> = ObjectsRepo::import_refs(body, nested)
            .into_iter()
            .map(|r| r.name)
            .collect();
        if let Err(e) = repo.adopt_from(trial, &names) {
            eprintln!(
                "cannot take what the bundle brought from the scratch repository into {}, unpacking it there: {e:#}",
                repo.dir().display()
            );
            repo.receive_bundle(bundle, body, nested).map_err(failed)?;
        }
        if self.commits_here(repo, st, carried)? {
            return Ok(made);
        }
        self.drop_refs(repo, &made, |_| false);
        Err(invalid(
            "the bundle is refused: it does not bring the commits the manifests name",
        ))
    }

    /// Publish the source when everything it needs is here. `Ok(false)`:
    /// something is still missing. `INVALID_INPUT` and `CONFLICT` are about
    /// what was sent (a bundle that does not fit, a manifest the store
    /// refuses); `INTERNAL` is about this host, and keeps what is staged.
    ///
    /// Everything that can refuse the source comes before anything of it is
    /// written outside its staging directory: that every file the store
    /// holds already has the size the manifests give, that the submodule
    /// captures they name are here, and that the bundle unpacks and brings
    /// the commits (tried in a scratch repository, see [`Self::unpack`]).
    /// Only then is the bundle unpacked into the clone, are the files moved
    /// into the store and the manifests published, so a source that is
    /// refused or dropped leaves nothing in the store and nothing in the
    /// clone. Should a source be refused after its bundle went into the
    /// clone all the same, the refs that bundle made are removed again.
    fn complete(
        &self,
        limits: &BlobLimits,
        source: &SourceId,
        root_id: &str,
        st: &mut Staged,
    ) -> Result<bool, ApiError> {
        if !st.manifests.contains_key(root_id) {
            return Ok(false);
        }
        // One waited shared lock over the whole publication (spec 25.8 5b
        // (h)2): a deleting pass cannot step in between `published` skipping
        // a child and the parent's publication. Lock order: the source's
        // lock (held by the caller), this lock, the clone's import lock. A
        // holder of the exclusive lock never waits for another lock, so the
        // wait here cannot close a cycle. Released before every `discard`,
        // whose token release tries the exclusive lock on another descriptor.
        let mut shared = Some(
            self.store
                .mutation_guard_waiting()
                .map_err(|e| internal("source store", format!("{e:#}")))?,
        );
        for id in &st.named {
            if !st.manifests.contains_key(id) && !self.published(id)? {
                return Ok(false);
            }
        }
        let dir = self.dir(source);
        let waiting = |hash: &str, size: u64| {
            dir.join(FILES)
                .join(staged_name(SourceBlobKind::Content, hash, size, true))
        };
        // Each file is in the store with the size its manifest gives, or
        // waits here whole. One the store holds with another size is not the
        // file of any manifest: the source can never be published, and
        // nothing of it stays.
        // What the store holds is looked up a slice at a time (one lock and
        // one connection to its index for each, not for each file).
        let mut refused = None;
        let mut held = |stored: Option<u64>, hash: &str, size: u64| {
            Ok::<_, ApiError>(match check_stored(stored, size) {
                Ok(true) => Some(true),
                Ok(false) => staged_len(&waiting(hash, size))?.map(|_| false),
                Err(why) => {
                    refused = Some(why);
                    None
                }
            })
        };
        let mut stored = BTreeSet::new();
        let mut all_here = true;
        // (the files arrive in the order of their hashes, so the first ones
        // still missing are the ones that may have come meanwhile; the look
        // ends at the first one that is not here, and each slice is twice
        // the one before, so a source far from whole is not looked up whole
        // each time a few of its files come)
        let mut take = COMPLETE_LOOKUP_FIRST;
        'missing: while !st.missing.is_empty() {
            let slice: Vec<String> = st.missing.iter().take(take).cloned().collect();
            take = (take * 2).min(COMPLETE_LOOKUP);
            let sizes = self.store.blob_sizes(slice.iter().map(String::as_str));
            for (hash, size) in slice.iter().zip(sizes) {
                if held(size, hash, st.wanted[hash])?.is_none() {
                    all_here = false;
                    break 'missing;
                }
                st.missing.remove(hash);
            }
        }
        if all_here {
            // (once: the files that were seen whole before are looked at
            // again, for what the store got meanwhile)
            let wanted: Vec<(&String, &u64)> = st.wanted.iter().collect();
            'wanted: for slice in wanted.chunks(COMPLETE_LOOKUP) {
                let sizes = self.store.blob_sizes(slice.iter().map(|(h, _)| h.as_str()));
                for ((hash, size), stored_size) in slice.iter().zip(sizes) {
                    match held(stored_size, hash, **size)? {
                        Some(true) => {
                            stored.insert((*hash).clone());
                        }
                        Some(false) => {}
                        None => {
                            all_here = false;
                            break 'wanted;
                        }
                    }
                }
            }
        }
        if let Some(why) = refused {
            drop(shared.take());
            self.discard(source.as_str(), limits, true);
            *st = Staged::default();
            return Err(invalid(format!("the source is refused: {why}")));
        }
        if !all_here {
            return Ok(false);
        }
        let root = &st.manifests[root_id];
        let carried = st.carried(root_id);
        let mut objects = None;
        // (with what the bundle of this call put into the clone, if one did)
        let mut unpacked = None;
        // the clone's import lock when no bundle of this call took it
        let mut held = None;
        // (review round 3, M-1: a root with a repository and no commit of
        // its own still writes `clone_ref` rows for that clone at its
        // publication, so the clone's import lock is held for it too,
        // waited for with a bound; busy, the delivery is answered as busy
        // and comes again)
        if let (None, Some(repository_id)) = (&root.execution_commit, &root.repository_id) {
            let busy = format!("the clone of {repository_id} is busy");
            held = Some(Self::wait_lock(
                self.workspaces.import_lock(repository_id)?,
                limits,
                &busy,
            )?);
        }
        if let (Some(_), Some(repository_id)) = (&root.execution_commit, &root.repository_id) {
            let repo = match Self::bundle_done(&dir)? {
                Some(bundle) => {
                    let u = self.unpack(limits, &bundle, repository_id, root_id, st)?;
                    let repo = u.repo.clone();
                    self.record_made_refs(&dir, repository_id, &u.made)?;
                    unpacked = Some((u, repository_id.clone()));
                    repo
                }
                None => match self.objects(repository_id) {
                    Some(repo) => {
                        // Looked at first without the lock: a source whose
                        // commits are not here yet waits for its bundle and
                        // need not queue behind an unpack.
                        if !self.commits_here(&repo, st, &carried)? {
                            return Ok(false);
                        }
                        // Held until the publication ends, as an unpack
                        // holds it: a discard of another source of the
                        // repository must not drop a ref this one counts on.
                        // Under it the commits are looked at again.
                        let busy = format!("the clone of {repository_id} is busy");
                        held = Some(Self::wait_lock(
                            self.workspaces.import_lock(repository_id)?,
                            limits,
                            &busy,
                        )?);
                        if !self.commits_here(&repo, st, &carried)? {
                            return Ok(false);
                        }
                        repo
                    }
                    None => return Ok(false),
                },
            };
            objects = Some(repo);
        }
        // A commit the bundle would carry (the source's own, a dirty
        // submodule's) with no repository to hold it: the store refuses
        // such a manifest, so the source is refused here, before its files
        // go into the store.
        let homeless = objects.is_none()
            && carried.iter().any(|id| {
                st.manifests
                    .get(id)
                    .is_some_and(|m| m.execution_commit.is_some())
            });
        if homeless {
            drop(shared.take());
            self.discard(source.as_str(), limits, true);
            *st = Staged::default();
            return Err(invalid(
                "the source is refused: it names a commit and no repository to hold it",
            ));
        }
        let store_err = |e: anyhow::Error| internal("source store", format!("{e:#}"));
        let mut token = None;
        // The files go into the store a group at a time: one transaction for
        // the group's rows. Each file was synced when it was staged, and is
        // on the store's file system: it is read once to be checked and then
        // moved into the store, not copied and synced again
        // (`ingest_staged_until`).
        let mut group: Vec<(BlobWant, PathBuf)> = vec![];
        let mut group_bytes = 0u64;
        // (a test's way to make the groups small, and to stop one after its
        // files are placed: see `ingest_staged_until`)
        let max_files = self
            .env
            .get("BELT_TEST_INGEST_GROUP")
            .and_then(|v| v.parse().ok())
            .unwrap_or(INGEST_GROUP);
        let stop_before_count = self.env.contains_key("BELT_TEST_INGEST_STOP_BEFORE_COUNT");
        let flush = |group: &mut Vec<(BlobWant, PathBuf)>,
                     token: &Option<ImportToken>|
         -> Result<(), ApiError> {
            if group.is_empty() {
                return Ok(());
            }
            let token = token.as_ref().expect("taken with the group's first file");
            self.store
                .ingest_staged_until(token, group, stop_before_count)
                .map_err(store_err)?;
            for (_, path) in group.drain(..) {
                remove_staged(&path);
            }
            Ok(())
        };
        for (hash, size) in st.wanted.iter() {
            let path = waiting(hash, *size);
            if stored.contains(hash) {
                remove_staged(&path);
                continue;
            }
            // (recorded before the first file is opened, as before the
            // first went in: a request cut from here on goes on with it)
            if token.is_none() {
                token = Some(self.import_token(&dir)?);
            }
            if group_closes_before(
                group.len(),
                group_bytes,
                *size,
                max_files,
                INGEST_GROUP_BYTES,
            ) {
                flush(&mut group, &token)?;
                group_bytes = 0;
            }
            let want = BlobWant {
                hash: hash.clone(),
                size: *size,
            };
            group.push((want, path));
            group_bytes = group_bytes.saturating_add(*size);
        }
        flush(&mut group, &token)?;
        for id in st.leaf_first(root_id) {
            if id != root_id && self.published(&id)? {
                // published by another transfer meanwhile: it stays as it is
                continue;
            }
            let info = &st.manifests[&id];
            let name = staged_name(SourceBlobKind::Manifest, &info.hex, info.size, true);
            let m = read_manifest(&dir.join(name), limits)?;
            let Err(e) = self.store.publish_received_one(
                &m,
                carried.contains(&id),
                id == root_id,
                objects.as_ref(),
            ) else {
                continue;
            };
            if let Some(gone) = crate::source::store::input_gone(&e) {
                // Something the manifest names went away after it was
                // checked (spec 25.8 5b (b), (h)8): nothing is refused, the
                // receipt and the refs it made stay, and the sender delivers
                // again from `blob_verify`.
                return Err(ApiError::input_missing(
                    source_id_of_ci(&gone.source)
                        .map_or_else(|| gone.source.clone(), |id| id.to_string()),
                    gone.missing.clone(),
                    format!("source {source}: {gone}"),
                ));
            }
            if !input_fault(&e) {
                // (the store could not be written, Git could not be asked:
                // everything stays, and the next request tries again)
                return Err(internal("source store", format!("{e:#}")));
            }
            // Refused after its bundle was unpacked: the refs the bundle
            // made go again, but for the snapshots of the captures that are
            // published by now (their manifests name those commits).
            if let Some((repository_id, made)) = read_made_refs(&dir) {
                if let Some(repo) = self.objects(&repository_id) {
                    self.drop_refs(&repo, &made, |r| match &r.snapshot_of {
                        Some(id) => self.published(id).unwrap_or(true),
                        None => false,
                    });
                }
            }
            remove_staged(&dir.join(MADE_REFS));
            if let Some((u, repository_id)) = &unpacked {
                self.drop_refs(&u.repo, &u.made, |r| match &r.snapshot_of {
                    Some(id) => self.published(id).unwrap_or(true),
                    None => false,
                });
                if u.fresh {
                    let _ = self.workspaces.remove_clone_if_empty(repository_id);
                }
            }
            return Err(invalid(format!("the source is refused: {e:#}")));
        }
        // published: the refs are the source's now
        remove_staged(&dir.join(MADE_REFS));
        // (the clone's lock first: the discard takes it again)
        drop(unpacked);
        drop(held);
        drop(shared.take());
        self.discard(source.as_str(), limits, true);
        Ok(true)
    }

    fn put_locked(
        &self,
        limits: &BlobLimits,
        r: &BlobPutRequest,
        root_id: &str,
        st: &mut Staged,
    ) -> Result<Option<u64>, ApiError> {
        let dir = self.dir(&r.source_id);
        let hex = hex_of(&r.digest);
        let has_root = st.manifests.contains_key(root_id);
        let first = || {
            ApiError::new(
                ErrorCode::Conflict,
                format!("send the manifest of source {} first", r.source_id),
            )
        };
        let name = |done| staged_name(r.kind, hex, r.total_size, done);
        match r.kind {
            SourceBlobKind::Manifest => {
                if staged_len(&dir.join(name(true)))?.is_none() {
                    let part = dir.join(name(false));
                    let taken = self
                        .append(&part, r, || self.begin(limits, r, st, has_root))
                        .and_then(|p| match p {
                            Progress::At(n) => Ok(Some(n)),
                            Progress::Whole(part) => self
                                .stage_manifest(limits, r, root_id, &part, st)
                                .map(|()| None),
                        });
                    match taken {
                        Ok(Some(n)) => return Ok(Some(n)),
                        Ok(None) => {}
                        Err(e) => {
                            // Nothing of a source that has nothing staged stays.
                            self.discard_if_empty(&r.source_id, limits);
                            return Err(e);
                        }
                    }
                }
            }
            SourceBlobKind::Content => {
                if !has_root {
                    return Err(first());
                }
                check_content(st.wanted.get(hex).copied(), r.total_size).map_err(invalid)?;
                let part = dir.join(PARTS).join(name(false));
                let done = dir.join(FILES).join(name(true));
                if self.store.has_blob(hex) || staged_len(&done)?.is_some() {
                    remove_staged(&part);
                } else {
                    match self.append(&part, r, || self.begin(limits, r, st, has_root))? {
                        Progress::At(n) => return Ok(Some(n)),
                        Progress::Whole(part) => {
                            // It waits here, whole, until the source is
                            // published: the store holds nothing of a source
                            // that may still be dropped.
                            private_dir(&dir.join(FILES)).map_err(io_err)?;
                            fs::rename(&part, &done).map_err(io_err)?;
                        }
                    }
                }
                st.missing.remove(hex);
            }
            SourceBlobKind::Bundle => {
                let Some(root) = st.manifests.get(root_id) else {
                    return Err(first());
                };
                if root.execution_commit.is_none() {
                    return Err(invalid("the source has no Git objects: it takes no bundle"));
                }
                if staged_len(&dir.join(name(true)))?.is_none() {
                    let part = dir.join(name(false));
                    match self.append(&part, r, || self.begin(limits, r, st, has_root))? {
                        Progress::At(n) => return Ok(Some(n)),
                        Progress::Whole(part) => {
                            fs::rename(&part, dir.join(name(true))).map_err(io_err)?;
                        }
                    }
                }
            }
            SourceBlobKind::Plan => return Err(not_of_a_source()),
        }
        self.complete(limits, &r.source_id, root_id, st)?;
        Ok(None)
    }

    /// The objects of a batch, taken for the source: each is checked against
    /// its digest in memory, then written to a part-way file; the files of a
    /// group are made durable together (every one is synced, then one full
    /// sync makes the drive's cache hold nothing of them) and only then
    /// renamed to the name that says "whole". A name that says whole
    /// therefore always has its bytes on disk, as with one file at a time.
    /// An object that is refused for what it is (digest, size) is refused
    /// alone; any other failure ends the batch (what was taken stays).
    fn put_batch_locked(
        &self,
        limits: &BlobLimits,
        r: &BlobPutBatchRequest,
        root_id: &str,
        st: &mut Staged,
    ) -> Result<Vec<BlobBatchResult>, ApiError> {
        if !st.manifests.contains_key(root_id) {
            return Err(ApiError::new(
                ErrorCode::Conflict,
                format!("send the manifest of source {} first", r.source_id),
            ));
        }
        let dir = self.dir(&r.source_id);
        // One look at what the store holds, under one lock and one connection.
        let held = self
            .store
            .blob_sizes(r.objects.iter().map(|o| hex_of(&o.digest)));
        let mut results: Vec<BlobBatchResult> = r
            .objects
            .iter()
            .map(|o| batch_refused(o, NOT_TAKEN))
            .collect();
        // Part-way files are counted against `max_partials`, the manifests
        // and the bundle among them: a group is at most half of it.
        let group_size = (limits.max_partials as usize / 2).max(1);
        let mut group: Vec<(usize, PathBuf, PathBuf, File)> = vec![];
        let flush = |group: &mut Vec<(usize, PathBuf, PathBuf, File)>,
                     results: &mut Vec<BlobBatchResult>,
                     st: &mut Staged,
                     tally: &mut BatchParts|
         -> Result<(), ApiError> {
            if group.is_empty() {
                return Ok(());
            }
            let files: Vec<&File> = group.iter().map(|g| &g.3).collect();
            sync_together(&files).map_err(io_err)?;
            private_dir(&dir.join(FILES)).map_err(io_err)?;
            for (index, part, done, _) in group.drain(..) {
                fs::rename(&part, &done).map_err(io_err)?;
                if let Some(name) = part.file_name().and_then(|n| n.to_str()) {
                    tally.gone(name);
                }
                st.missing.remove(hex_of(&r.objects[index].digest));
                results[index] = batch_taken(&r.objects[index]);
            }
            Ok(())
        };
        let step = (|| -> Result<(), ApiError> {
            // (the directories are read once for the batch)
            let mut tally = BatchParts::list(&dir)?;
            for (index, o) in r.objects.iter().enumerate() {
                let hex = hex_of(&o.digest);
                let size = o.data.0.len() as u64;
                if let Err(why) = check_content(st.wanted.get(hex).copied(), size) {
                    results[index] = batch_refused(o, why);
                    continue;
                }
                let name = |done| staged_name(SourceBlobKind::Content, hex, size, done);
                let part = dir.join(PARTS).join(name(false));
                let whole = dir.join(FILES).join(name(true));
                if held[index].is_some() || staged_len(&whole)?.is_some() {
                    tally.remove(&dir, &name(false));
                    st.missing.remove(hex);
                    results[index] = batch_taken(o);
                    continue;
                }
                // (hashed here, before anything is written)
                if Digest::of_bytes(&o.data.0) != o.digest {
                    results[index] = batch_refused(
                        o,
                        &format!("the bytes of {} do not have that digest", o.digest),
                    );
                    continue;
                }
                // A part-way file of the same blob (an earlier chunked
                // upload, or a batch that was cut) is replaced, not extended.
                tally.remove(&dir, &name(false));
                tally.begin(limits, &dir, hex, size)?;
                let mut file = fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .custom_flags(libc::O_NOFOLLOW)
                    .open(&part)
                    .map_err(io_err)?;
                file.write_all(&o.data.0).map_err(io_err)?;
                group.push((index, part, whole, file));
                if group.len() >= group_size {
                    flush(&mut group, &mut results, st, &mut tally)?;
                }
            }
            flush(&mut group, &mut results, st, &mut tally)
        })();
        if let Err(e) = step {
            // (what was not made whole does not stay part-way)
            for (_, part, _, _) in &group {
                remove_staged(part);
            }
            // Nothing taken: the error is the answer (a busy worker is
            // `OVERLOADED`, and the sender comes again). Something taken: the
            // answer says exactly which, and why the rest was not.
            if !results.iter().any(|r| r.accepted) {
                return Err(e);
            }
            for r in results.iter_mut().filter(|r| !r.accepted) {
                if r.reason.as_deref() == Some(NOT_TAKEN) {
                    r.reason = Some(format!("{NOT_TAKEN}: {}", e.message));
                }
            }
        }
        Ok(results)
    }

    fn verify_locked(
        &self,
        r: &BlobVerifyRequest,
        root_id: &str,
        ready: bool,
        st: &Staged,
    ) -> Result<BlobVerifyResponse, ApiError> {
        let dir = self.dir(&r.source_id);
        let bundle_staged = Self::bundle_done(&dir)?.is_some();
        // Are the commits a bundle would bring missing?
        let commits_missing = match st.manifests.get(root_id) {
            Some(root) => match (&root.execution_commit, &root.repository_id) {
                (Some(_), Some(repository_id)) => match self.objects(repository_id) {
                    Some(repo) => !self.commits_here(&repo, st, &st.carried(root_id))?,
                    None => true,
                },
                _ => false,
            },
            None => false,
        };
        let mut out = BlobVerifyResponse {
            schema_version: SchemaVersion::CURRENT,
            ready,
            bundle_needed: !ready && commits_missing && !bundle_staged,
            have: self.have(root_id, st).into_iter().collect(),
            present: vec![],
            missing: vec![],
            corrupt: vec![],
        };
        // What the store holds of the files asked about, in one look (one
        // lock and one connection, not one of each per file).
        let mut sizes = self
            .store
            .blob_sizes(
                r.blobs
                    .iter()
                    .filter(|b| b.kind == SourceBlobKind::Content)
                    .map(|b| hex_of(&b.digest)),
            )
            .into_iter();
        for b in &r.blobs {
            let hex = hex_of(&b.digest);
            let name = |done| staged_name(b.kind, hex, b.total_size, done);
            let verdict = match b.kind {
                SourceBlobKind::Content => {
                    // held whole: in the store, or waiting here under the
                    // size its manifest gives
                    let mut stored = sizes.next().flatten();
                    if let (None, Some(size)) = (stored, st.wanted.get(hex)) {
                        let waiting = dir.join(FILES).join(staged_name(b.kind, hex, *size, true));
                        stored = staged_len(&waiting)?;
                    }
                    let partial = staged_len(&dir.join(PARTS).join(name(false)))?;
                    content_verdict(stored, partial, b.total_size)
                }
                SourceBlobKind::Manifest | SourceBlobKind::Bundle => {
                    let done = staged_len(&dir.join(name(true)))?.is_some();
                    let partial = staged_len(&dir.join(name(false)))?;
                    let settled = ready
                        || (b.kind == SourceBlobKind::Bundle
                            && st.manifests.contains_key(root_id)
                            && !commits_missing);
                    staged_verdict(done, settled, partial, b.total_size)
                }
                SourceBlobKind::Plan => return Err(not_of_a_source()),
            };
            match verdict {
                Verdict::Present => out.present.push(b.digest.clone()),
                Verdict::Corrupt => out.corrupt.push(b.digest.clone()),
                Verdict::Missing { received } => out.missing.push(BlobProgress {
                    digest: b.digest.clone(),
                    received,
                }),
            }
        }
        Ok(out)
    }
}

impl BlobSink for Incoming {
    fn put(&self, limits: &BlobLimits, r: &BlobPutRequest) -> Result<BlobPutResponse, ApiError> {
        if r.kind == SourceBlobKind::Plan {
            return Err(not_of_a_source());
        }
        check_put(limits, r.kind, r.total_size, r.offset, r.data.0.len()).map_err(invalid)?;
        let root_id =
            ci_id_of(&r.source_id).ok_or_else(|| invalid("the source id is malformed"))?;
        private_dir(&self.root).map_err(io_err)?;
        let _lock = self.lock(&r.source_id, limits)?;
        let answer = |received, complete| BlobPutResponse {
            schema_version: SchemaVersion::CURRENT,
            digest: r.digest.clone(),
            received,
            complete,
        };
        if self.published(&root_id)? {
            // The source is whole: nothing more is taken for it.
            self.discard(r.source_id.as_str(), limits, true);
            if r.kind == SourceBlobKind::Content && !self.store.has_blob(hex_of(&r.digest)) {
                return Err(invalid("no manifest of the source names this blob"));
            }
            return Ok(answer(r.total_size, true));
        }
        let mut st = self.staged(&r.source_id, limits)?;
        let result = self.put_locked(limits, r, &root_id, &mut st);
        self.keep(&r.source_id, st);
        Ok(match result? {
            Some(received) => answer(received, false),
            None => answer(r.total_size, true),
        })
    }

    fn put_batch(
        &self,
        limits: &BlobLimits,
        r: &BlobPutBatchRequest,
    ) -> Result<BlobPutBatchResponse, ApiError> {
        check_batch(limits, r)?;
        let root_id =
            ci_id_of(&r.source_id).ok_or_else(|| invalid("the source id is malformed"))?;
        private_dir(&self.root).map_err(io_err)?;
        // One source lock, one look at what is published and staged, and one
        // check of whether the whole source is complete, for the batch.
        let _lock = self.lock(&r.source_id, limits)?;
        if self.published(&root_id)? {
            // The source is whole: nothing more is taken for it.
            self.discard(r.source_id.as_str(), limits, true);
            let held = self
                .store
                .blob_sizes(r.objects.iter().map(|o| hex_of(&o.digest)));
            let results = r
                .objects
                .iter()
                .zip(held)
                .map(|(o, held)| match held {
                    Some(_) => batch_taken(o),
                    None => batch_refused(o, "no manifest of the source names this blob"),
                })
                .collect();
            return Ok(BlobPutBatchResponse {
                schema_version: SchemaVersion::CURRENT,
                results,
                complete: true,
            });
        }
        let mut st = self.staged(&r.source_id, limits)?;
        let taken = self.put_batch_locked(limits, r, &root_id, &mut st);
        let done = match &taken {
            Ok(_) => self.complete(limits, &r.source_id, &root_id, &mut st),
            Err(_) => Ok(false),
        };
        self.keep(&r.source_id, st);
        let results = taken?;
        Ok(BlobPutBatchResponse {
            schema_version: SchemaVersion::CURRENT,
            results,
            complete: done?,
        })
    }

    fn verify(
        &self,
        limits: &BlobLimits,
        r: &BlobVerifyRequest,
    ) -> Result<BlobVerifyResponse, ApiError> {
        if r.blobs.len() > MAX_VERIFY_DIGESTS {
            return Err(invalid("too many blobs in one blob_verify"));
        }
        let root_id =
            ci_id_of(&r.source_id).ok_or_else(|| invalid("the source id is malformed"))?;
        private_dir(&self.root).map_err(io_err)?;
        let _lock = self.lock(&r.source_id, limits)?;
        let ready = self.published(&root_id)?;
        let st = self.staged(&r.source_id, limits)?;
        let result = self.verify_locked(r, &root_id, ready, &st);
        self.keep(&r.source_id, st);
        result
    }

    fn drop_stale(&self, limits: &BlobLimits) {
        if !self.root.is_dir() {
            return;
        }
        let Ok(all) = self.lock_file("all") else {
            return;
        };
        // (the next tick looks again)
        // (held to the end of the tick, as before)
        let all = HeldLock::try_lock(all).ok();
        if all.is_some() {
            let _ = self.drop_stale_locked(limits, None);
        }
        // What a dropped or finished source's token still holds (spec 25.8,
        // 3): a pass that waits for no lock.
        let _ = self.store.release_abandoned_imports();
        // The stage 5b fills of the rows made before it, and the claim rows
        // an older version kept, a bounded page each per tick (spec 25.8 5b
        // (c), (e), (h)3, (h)5): rows left from before need no restart.
        let _ = self
            .store
            .fill_retention_pages(&|clone| self.workspaces.try_import_lock(clone));
        let _ = self.store.forget_completed_claims();
    }

    fn forget_unowned(&self) -> Result<Option<ForgetReport>, ApiError> {
        // Every record must be read: one that cannot be may name a token
        // in use, and then nothing is removed (fail closed).
        let mut owned = BTreeSet::new();
        if self.root.is_dir() {
            for source in self.staged_sources()? {
                // A record that names no token (cut, garbage) protects
                // nothing: no publication can go on with it. One that
                // cannot be read at all stops the sweep.
                match recorded_token(&self.root.join(source)) {
                    Ok(Some(id)) => {
                        owned.insert(id);
                    }
                    Ok(None) => {}
                    Err(e) if e.kind() == io::ErrorKind::InvalidData => {}
                    Err(e) => return Err(io_err(e)),
                }
            }
        }
        // (first the publications a crash cut before their registration:
        // spec 25.8 5b (h)1 (ii); a busy store leaves them for later, and
        // its gate stays closed meanwhile; its failure is reported after
        // the 5a cleanup below, which runs in any case)
        let settled = self.store.settle_empty_receive_roots();
        // (and the claim rows an older version kept, (h)3; a bounded number
        // of pages, and a busy store leaves the rest for the next start)
        let _ = self.store.forget_completed_claims();
        let forgotten = self.store.forget_unowned_imports(&owned);
        settled.map_err(|e| internal("source store", format!("{e:#}")))?;
        forgotten
            .map(Some)
            .map_err(|e| internal("source store", format!("{e:#}")))
    }
}

// ------------------------------------------------------------ agent side

fn sink(host: &dyn Host) -> Result<&dyn BlobSink, ApiError> {
    host.blobs().ok_or_else(|| {
        ApiError::new(
            ErrorCode::NotImplemented,
            "this worker does not receive sources",
        )
    })
}

/// `blob_put`: a chunk of a blob of a source, or of the frozen plan of its
/// run (kept under `state_dir`, apart from the sources and whether or not
/// the source is whole). A coordinator of an epoch older than one this
/// worker has seen is refused.
pub fn put(
    store: &WorkerStore,
    host: &dyn Host,
    limits: &BlobLimits,
    state_dir: &Path,
    r: &BlobPutRequest,
) -> Result<BlobPutResponse, ApiError> {
    let sink = (r.kind != SourceBlobKind::Plan)
        .then(|| sink(host))
        .transpose()?;
    let seen = store
        .max_coordinator_epoch()
        .map_err(|e| ApiError::new(e.code(), e.to_string()))?;
    if r.coordinator_epoch < seen {
        return Err(ApiError::new(
            ErrorCode::StaleEpoch,
            format!(
                "coordinator epoch {} is older than {}",
                r.coordinator_epoch.0, seen.0
            ),
        ));
    }
    match sink {
        Some(sink) => sink.put(limits, r),
        None => {
            check_put(limits, r.kind, r.total_size, r.offset, r.data.0.len()).map_err(invalid)?;
            super::ci_task::put_plan(state_dir, r, || super::ci_task::live_plans(store))
        }
    }
}

/// `blob_put_batch`: several whole files of a source. A coordinator of an
/// epoch older than one this worker has seen is refused (once, for all).
pub fn put_batch(
    store: &WorkerStore,
    host: &dyn Host,
    limits: &BlobLimits,
    r: &BlobPutBatchRequest,
) -> Result<BlobPutBatchResponse, ApiError> {
    let sink = sink(host)?;
    let seen = store
        .max_coordinator_epoch()
        .map_err(|e| ApiError::new(e.code(), e.to_string()))?;
    if r.coordinator_epoch < seen {
        return Err(ApiError::new(
            ErrorCode::StaleEpoch,
            format!(
                "coordinator epoch {} is older than {}",
                r.coordinator_epoch.0, seen.0
            ),
        ));
    }
    sink.put_batch(limits, r)
}

/// `blob_verify`: what of a source this worker holds. Changes nothing.
pub fn verify(
    host: &dyn Host,
    limits: &BlobLimits,
    r: &BlobVerifyRequest,
) -> Result<BlobVerifyResponse, ApiError> {
    sink(host)?.verify(limits, r)
}

/// The artifact file below `<attempts_root>/<attempt>/artifacts`, opened
/// without following a link anywhere on the way: each directory is opened
/// relative to the one before ([`open_beneath`]), so nothing that is renamed
/// between a check and the open can lead elsewhere.
fn open_artifact(dir: &Path, a: &ArtifactRecord) -> Result<File, ApiError> {
    let rel = relative_path(&a.path).ok_or_else(|| internal("stored artifact", &a.path))?;
    match open_beneath(dir, &rel) {
        Ok(f) => Ok(f),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Err(ApiError::new(
            ErrorCode::NotFound,
            format!("artifact {} is not on this worker any more", a.digest),
        )),
        Err(e) => Err(internal(
            "artifact store",
            format!("{} is not a plain file below the artifacts: {e}", a.path),
        )),
    }
}

/// The artifact files `blob_get` has opened lately, so that the chunks of one
/// file after its first are read without looking the attempt's stored
/// result up and parsing it again, and without opening the file again. Only
/// a file the stored result lists, opened as [`get`] opens it, is kept; at
/// most [`OPEN_READS`] of them, the least recently read going first. The
/// caller still checks for every request that the attempt is known.
#[derive(Default)]
pub struct ArtifactReads {
    open: std::sync::Mutex<std::collections::VecDeque<OpenRead>>,
}

struct OpenRead {
    attempt: crate::ids::AttemptId,
    digest: Digest,
    size: u64,
    file: File,
}

/// How many artifact files [`ArtifactReads`] keeps open. A collection reads
/// one artifact of an attempt at a time; a few cover the collections of the
/// parents of a worker at once.
pub const OPEN_READS: usize = 8;

impl ArtifactReads {
    fn lock(&self) -> std::sync::MutexGuard<'_, std::collections::VecDeque<OpenRead>> {
        self.open.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The open file of `digest` of `attempt` and its recorded size, taken
    /// out of the cache (it goes back after the read).
    fn take(&self, attempt: &crate::ids::AttemptId, digest: &Digest) -> Option<OpenRead> {
        let mut open = self.lock();
        let at = open
            .iter()
            .position(|o| &o.attempt == attempt && &o.digest == digest)?;
        open.remove(at)
    }

    fn keep(&self, read: OpenRead) {
        let mut open = self.lock();
        // A kept file that lost its name (its attempt went) is let go here
        // too, not only when it is pushed out.
        open.retain(|o| {
            !(o.attempt == read.attempt && o.digest == read.digest)
                && still_recorded(&o.file, o.size).unwrap_or(false)
        });
        while open.len() >= OPEN_READS {
            open.pop_front();
        }
        open.push_back(read);
    }

    /// Close what is kept of `attempt`: it was acknowledged, released or
    /// retired, and its files may go. An open descriptor would keep a
    /// removed file's space until it is closed.
    pub fn forget(&self, attempt: &crate::ids::AttemptId) {
        let mut open = self.lock();
        if !open.is_empty() {
            open.retain(|o| &o.attempt != attempt);
        }
    }

    /// How many files are kept open.
    pub fn kept(&self) -> usize {
        self.lock().len()
    }
}

/// Whether an open artifact file is still the one that was checked: a
/// regular file of its recorded size that still has a name (a removed one
/// has none).
fn still_recorded(file: &File, size: u64) -> Result<bool, ApiError> {
    use std::os::unix::fs::MetadataExt;
    let meta = file.metadata().map_err(io_err)?;
    Ok(meta.is_file() && meta.len() == size && meta.nlink() > 0)
}

/// `blob_get`: a part of an artifact of an ended attempt, by its digest.
/// Only what the attempt's stored result lists is served. The caller has
/// checked that the attempt is known.
pub fn get(
    store: &WorkerStore,
    attempts_root: &Path,
    r: &BlobGetRequest,
) -> Result<BlobGetResponse, ApiError> {
    get_with(store, attempts_root, r, &ArtifactReads::default())
}

/// [`get`], reading a file that `reads` holds open from an earlier chunk
/// when it is still the recorded one, and keeping the file it opens there.
pub fn get_with(
    store: &WorkerStore,
    attempts_root: &Path,
    r: &BlobGetRequest,
    reads: &ArtifactReads,
) -> Result<BlobGetResponse, ApiError> {
    let read = match reads.take(&r.attempt_id, &r.digest) {
        Some(o) if still_recorded(&o.file, o.size)? => o,
        _ => open_recorded(store, attempts_root, r)?,
    };
    let (len, eof) = get_range(read.size, r.offset, clamp_chunk(r.max_bytes)).map_err(invalid)?;
    let mut data = vec![0u8; len];
    read.file
        .read_exact_at(&mut data, r.offset)
        .map_err(io_err)?;
    let total_size = read.size;
    reads.keep(read);
    Ok(BlobGetResponse {
        schema_version: SchemaVersion::CURRENT,
        digest: r.digest.clone(),
        offset: r.offset,
        total_size,
        data: Bytes(data),
        eof,
    })
}

/// The artifact file `r` asks for, found in the attempt's stored result and
/// opened, after checking it is a regular file of the recorded size.
fn open_recorded(
    store: &WorkerStore,
    attempts_root: &Path,
    r: &BlobGetRequest,
) -> Result<OpenRead, ApiError> {
    let not_found = || {
        ApiError::new(
            ErrorCode::NotFound,
            format!("attempt {} has no artifact {}", r.attempt_id, r.digest),
        )
    };
    let result = store
        .get_result(&r.attempt_id)
        .map_err(|e| ApiError::new(e.code(), e.to_string()))?
        .ok_or_else(not_found)?;
    let artifacts: Vec<ArtifactRecord> = serde_json::from_value(result["artifacts"].clone())
        .map_err(|e| internal("stored artifacts", e))?;
    let a = artifacts
        .iter()
        .find(|a| a.digest == r.digest)
        .ok_or_else(not_found)?;
    let dir = attempts_root.join(r.attempt_id.as_str()).join("artifacts");
    let f = open_artifact(&dir, a)?;
    let meta = f.metadata().map_err(io_err)?;
    if !meta.is_file() || meta.len() != a.size {
        return Err(internal(
            "artifact store",
            "the artifact is not as recorded",
        ));
    }
    Ok(OpenRead {
        attempt: r.attempt_id.clone(),
        digest: r.digest.clone(),
        size: a.size,
        file: f,
    })
}

#[cfg(test)]
mod group_tests {
    use super::group_closes_before;

    #[test]
    fn a_group_closes_at_its_file_count_or_its_bytes_and_an_empty_one_takes_anything() {
        // empty: any file, even one over the limit, joins
        assert!(!group_closes_before(0, 0, 1 << 40, 4, 100));
        // room left in both
        assert!(!group_closes_before(3, 50, 50, 4, 100));
        // the count is reached
        assert!(group_closes_before(4, 1, 1, 4, 100));
        // the next file would pass the bytes: it starts the next group
        assert!(group_closes_before(1, 50, 51, 4, 100));
        // a file that is over the limit alone closes the group before it
        assert!(group_closes_before(2, 0, 1 << 40, 4, 100));
    }
}
