//! The parent's files of collected results (spec chapter 13).
//!
//! Layout under the root (the `results` directory of the parent's state):
//!
//! ```text
//! <attempt>/result.json         the result the worker answered
//! <attempt>/logs/<stream>.log   the collected log of a stream
//! <attempt>/artifacts/<sha256>  a verified artifact, named by its digest
//! <attempt>/tmp/<sha256>.part   an artifact that is still arriving
//! <attempt>/tmp/<sha256>.receipt  a workflow artifact receipt that is still
//!                               arriving, or is being uploaded
//! ```
//!
//! No name a worker chose is ever a path here: an artifact is stored under
//! its digest, and which declared name has which digest is in the result and
//! in the receipts of the parent database. Names that are one path on this
//! file system and two on the worker's (case, Unicode form), a name that is
//! a directory of another, and a name that is too long for a path of the
//! parent therefore cannot collide or fail.
//!
//! An artifact appears under `artifacts/` only whole: its bytes arrive in a
//! `.part` file, which is hashed, compared with the recorded digest and
//! size, synced and then renamed. A `.part` file is named by the digest it
//! must have, so a collection that is resumed (by this process or the next)
//! continues it. Its chunks are not synced one by one: nothing is recorded
//! or acknowledged for a chunk, and the whole file is synced once, right
//! before it is renamed, so bytes that a crash lost or tore never get a
//! name (they fail the digest and are fetched again). The digest of a part
//! that this process has written from its first byte on is computed while
//! the chunks arrive, so the publish does not read it back; any other part
//! is read and hashed. A log grows in place: whether it is complete is
//! recorded in the database, not by the file, and every chunk of it is
//! synced because the database records that chunk as committed.
//!
//! Every directory entry that is made is made durable: the parent of a new
//! directory or file is synced, at every level. [`ResultStore::verify_log`],
//! [`ResultStore::verify_artifact`] and [`ResultStore::seal`] read back what
//! the database records and sync it once more; the collection sends its
//! acknowledgement only after them.
//!
//! One process works here at a time: the parent holds its process lock, and
//! one collection runs at a time.

use crate::ids::{AttemptId, Digest};
use crate::supervisor::spool_plan::{relative_path, sha256_digest};
use crate::wire::LogStream;
use sha2::{Digest as _, Sha256};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use thiserror::Error;

/// The prefix of the locators of this store in the GC references.
pub const LOCATOR_PREFIX: &str = "results/";

/// A point right after a file operation of the store, before its caller
/// records it in the database. A test asks the store to stop there once
/// ([`ResultStore::crash_once_at`]): what a parent that died at that point
/// leaves behind is then on disk, and the next one continues from it.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Crash {
    ResultWritten,
    LogAppended,
    ChunkAppended,
    ArtifactPublished,
}

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("io: {0}")]
    Io(#[from] io::Error),
    #[error("{0} is not a name the result store can use")]
    BadName(String),
    /// The file is not as long as the caller thinks: nothing was written.
    #[error("the file holds {have} bytes, not {want}")]
    Offset { want: u64, have: u64 },
    /// A test asked the store to stop here.
    #[error("stopped after {0:?}")]
    Crash(Crash),
}

type Result<T, E = StoreError> = std::result::Result<T, E>;

/// How far an artifact is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArtifactState {
    /// It is published and is what the record says.
    Published,
    /// This many of its bytes are here.
    Partial(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Publish {
    Published,
    /// The bytes that arrived do not have the recorded digest or size: they
    /// were discarded. `whole`: this process wrote every one of them, from
    /// the first; otherwise the file was begun by a parent that is gone and
    /// may have been torn.
    Mismatch {
        whole: bool,
    },
}

/// Which file a published artifact is (device, inode), its length and its
/// change time, as a caller that has just hashed it saw it. The same stamp
/// later means the name still holds that file at that length, unchanged: it
/// was not removed, replaced by a rename, written, cut or grown since (each
/// of those sets the change time, which no caller can set back).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stamp {
    dev: u64,
    ino: u64,
    len: u64,
    ctime: (i64, i64),
}

impl Stamp {
    pub fn size(&self) -> u64 {
        self.len
    }
}

#[derive(Debug, Clone)]
pub struct ResultStore {
    root: PathBuf,
    deletion_root: Arc<File>,
    /// The `.part` files this process began at their first byte, with the
    /// hash of the bytes it has appended to each, while it has appended
    /// them in order and nothing else.
    begun: Arc<Mutex<HashMap<PathBuf, Option<Hashing>>>>,
    crash: Arc<Mutex<Option<Crash>>>,
    #[cfg(test)]
    append_pause: Arc<Mutex<Option<AppendPause>>>,
    #[cfg(test)]
    remove_pause: Arc<Mutex<Option<AppendPause>>>,
}

/// The SHA-256 of the first `.0` bytes of a part, which were all appended in
/// order by this process.
#[derive(Clone)]
struct Hashing(u64, Sha256, (u64, u64));

/// Which file a part is (device and inode): another instance may have
/// replaced it with one of the same length.
fn identity(meta: &fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    (meta.dev(), meta.ino())
}

impl std::fmt::Debug for Hashing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Hashing({})", self.0)
    }
}

#[cfg(test)]
#[derive(Debug)]
struct AppendPause {
    entered: std::sync::mpsc::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}

/// A read-only handle to the store. Opening it creates no directories and it
/// exposes only committed-prefix range reads, never recovery or mutation.
#[derive(Debug, Clone)]
pub struct LogPrefixReader {
    root: Arc<File>,
}

/// Proof that a legacy file matched a specific final receipt on disk. Only the
/// store can construct it; storage also checks the persisted final receipt.
#[derive(Debug)]
pub struct VerifiedLogPrefix {
    attempt: AttemptId,
    stream: LogStream,
    digest: Digest,
    bytes: u64,
}
impl VerifiedLogPrefix {
    pub fn attempt(&self) -> &AttemptId {
        &self.attempt
    }
    pub fn stream(&self) -> LogStream {
        self.stream
    }
    pub fn digest(&self) -> &Digest {
        &self.digest
    }
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

fn open_log(
    root: &File,
    attempt: &AttemptId,
    stream: LogStream,
    write: bool,
) -> io::Result<Option<File>> {
    use rustix::fs::{openat, Mode, OFlags};
    let directory = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let open = || -> io::Result<File> {
        let attempt_dir = openat(root, attempt.as_str(), directory, Mode::empty())?;
        let logs = openat(&attempt_dir, "logs", directory, Mode::empty())?;
        let access = if write { OFlags::RDWR } else { OFlags::RDONLY };
        let file: File = openat(
            &logs,
            format!("{}.log", stream_name(stream)),
            access | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )?
        .into();
        if !file.metadata()?.is_file() {
            return Err(io::Error::other("log is not a regular file"));
        }
        Ok(file)
    };
    match open() {
        Ok(f) => Ok(Some(f)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn open_root(root: &Path) -> io::Result<File> {
    use rustix::fs::{open, Mode, OFlags};
    Ok(open(
        root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?
    .into())
}

fn delete_dir_flags() -> rustix::fs::OFlags {
    use rustix::fs::OFlags;
    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC
}

fn delete_names(dir: &File) -> io::Result<Vec<std::ffi::OsString>> {
    use std::os::unix::ffi::OsStrExt;
    let mut names = Vec::new();
    for entry in rustix::fs::Dir::read_from(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_bytes();
        if name != b"." && name != b".." {
            names.push(std::ffi::OsStr::from_bytes(name).to_owned());
        }
    }
    Ok(names)
}

fn unlink_open_dir(parent: &File, name: &std::ffi::OsStr, dir: &File) -> io::Result<()> {
    use rustix::fs::{fstat, statat, unlinkat, AtFlags};
    let opened = fstat(dir)?;
    let named = statat(parent, name, AtFlags::SYMLINK_NOFOLLOW)?;
    if (opened.st_dev, opened.st_ino) != (named.st_dev, named.st_ino) {
        return Err(io::Error::other("result directory changed"));
    }
    unlinkat(parent, name, AtFlags::REMOVEDIR)?;
    sync_file(parent)
}

/// Every recursive step is anchored to a held directory. A symlink leaf is
/// unlinked, never followed; a concurrent symlink substitution cannot redirect
/// any traversal, including the temporary-directory cleanup.
fn remove_entry(parent: &File, name: &std::ffi::OsStr) -> io::Result<()> {
    use rustix::fs::{openat, statat, unlinkat, AtFlags, FileType, Mode};
    let stat = match statat(parent, name, AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => stat,
        Err(rustix::io::Errno::NOENT) => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    if FileType::from_raw_mode(stat.st_mode) == FileType::Directory {
        let dir = File::from(openat(parent, name, delete_dir_flags(), Mode::empty())?);
        let opened = rustix::fs::fstat(&dir)?;
        if (opened.st_dev, opened.st_ino) != (stat.st_dev, stat.st_ino) {
            return Err(io::Error::other("result directory changed"));
        }
        for child in delete_names(&dir)? {
            remove_entry(&dir, &child)?;
        }
        unlink_open_dir(parent, name, &dir)?;
    } else {
        unlinkat(parent, name, AtFlags::empty())?;
    }
    sync_file(parent)
}

impl LogPrefixReader {
    /// Read a receipted opaque object through held, no-follow descriptors.
    /// Authorization is performed by the caller's metadata/receipt query.
    pub fn open_artifact(&self, attempt: &AttemptId, digest: &Digest, size: u64) -> Result<File> {
        use rustix::fs::{openat, Mode, OFlags};
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let a =
            openat(&*self.root, attempt.as_str(), flags, Mode::empty()).map_err(io::Error::from)?;
        let d = openat(&a, "artifacts", flags, Mode::empty()).map_err(io::Error::from)?;
        let file: File = openat(
            &d,
            digest
                .as_str()
                .strip_prefix("sha256:")
                .ok_or_else(|| io::Error::other("invalid digest"))?,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(io::Error::from)?
        .into();
        let meta = file.metadata()?;
        if !meta.is_file() || meta.len() != size {
            // Not a fault of the read: the file is not the receipted one.
            return Err(
                io::Error::new(io::ErrorKind::InvalidData, "artifact size/type mismatch").into(),
            );
        }
        Ok(file)
    }

    /// Read at most 64 KiB from a DB snapshot's committed prefix. Physical tail
    /// bytes are invisible. A missing/short prefix fails closed; no read repair.
    /// Hold the collector/reader exclusion guard or an owner pin while reading.
    pub fn read_range(
        &self,
        attempt: &AttemptId,
        stream: LogStream,
        committed: u64,
        offset: u64,
        max_bytes: u32,
    ) -> Result<Vec<u8>> {
        if offset > committed {
            return Err(StoreError::Offset {
                want: offset,
                have: committed,
            });
        }
        let file = open_log(&self.root, attempt, stream, false)?;
        let Some(mut file) = file else {
            return if committed == 0 {
                Ok(Vec::new())
            } else {
                Err(StoreError::Offset {
                    want: committed,
                    have: 0,
                })
            };
        };
        let have = file.metadata()?.len();
        if have < committed {
            return Err(StoreError::Offset {
                want: committed,
                have,
            });
        }
        let count = (committed - offset).min(u64::from(max_bytes.min(65536))) as usize;
        file.seek(SeekFrom::Start(offset))?;
        let mut bytes = vec![0; count];
        file.read_exact(&mut bytes)?;
        Ok(bytes)
    }
}

fn stream_name(stream: LogStream) -> &'static str {
    match stream {
        LogStream::Stdout => "stdout",
        LogStream::Stderr => "stderr",
    }
}

/// Every flush of this store goes through here (a test counts them).
fn sync_file(f: &File) -> io::Result<()> {
    #[cfg(test)]
    SYNCS.with(|c| c.set(c.get() + 1));
    f.sync_all()
}

/// The syncs this thread has made, for tests that count them.
#[cfg(test)]
pub(crate) fn syncs() -> u64 {
    SYNCS.with(|c| c.get())
}

#[cfg(test)]
thread_local! {
    static SYNCS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn sync_dir(path: &Path) -> io::Result<()> {
    sync_file(&File::open(path)?)
}

fn parent_of(path: &Path) -> Option<&Path> {
    path.parent().filter(|p| !p.as_os_str().is_empty())
}

/// Make `path` and every level above it that is missing, and make each new
/// entry durable: the parent of every directory that was made is synced.
fn dir_all(path: &Path) -> io::Result<()> {
    let mut missing = Vec::new();
    let mut at = Some(path);
    while let Some(dir) = at {
        match fs::metadata(dir) {
            Ok(m) if m.is_dir() => break,
            Ok(_) => {
                return Err(io::Error::other(format!(
                    "{} is not a directory",
                    dir.display()
                )))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                missing.push(dir);
                at = parent_of(dir);
            }
            Err(e) => return Err(e),
        }
    }
    for dir in missing.into_iter().rev() {
        match fs::DirBuilder::new().mode(0o700).create(dir) {
            Err(e) if e.kind() != io::ErrorKind::AlreadyExists => return Err(e),
            _ => {}
        }
        if let Some(parent) = parent_of(dir) {
            sync_dir(parent)?;
        }
    }
    Ok(())
}

fn len_of(path: &Path) -> io::Result<u64> {
    match fs::symlink_metadata(path) {
        Ok(m) => Ok(m.len()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(e),
    }
}

fn remove_if_there(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// The digest and size of a regular file, which is synced on the way;
/// `None` when there is no file.
fn digest_of(path: &Path) -> io::Result<Option<(Digest, u64)>> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    if !meta.file_type().is_file() {
        return Err(io::Error::other(format!(
            "{} is not a regular file",
            path.display()
        )));
    }
    let mut f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    let mut h = Sha256::new();
    let mut size = 0u64;
    let mut buf = vec![0u8; 64 << 10];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
        size += n as u64;
    }
    sync_file(&f)?;
    let digest = sha256_digest(&h.finalize()).expect("sha256 hex is a digest");
    Ok(Some((digest, size)))
}

/// Append `data` to the file at `path`, which must hold exactly `offset`
/// bytes. With `durable` the file is synced, and a file that was made by
/// this is made durable in its directory; without, the caller syncs the
/// file once before anything depends on its bytes. Returns the new length.
fn append_at(path: &Path, offset: u64, data: &[u8], durable: bool) -> Result<u64> {
    let parent = path.parent().expect("a file of the store has a parent");
    dir_all(parent)?;
    let mut f = OpenOptions::new()
        .append(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let meta = f.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::other("append target is not a regular file").into());
    }
    let have = meta.len();
    if have != offset {
        return Err(StoreError::Offset { want: offset, have });
    }
    f.write_all(data)?;
    if !durable {
        return Ok(offset + data.len() as u64);
    }
    sync_file(&f)?;
    if have == 0 {
        // New, or as good as: its entry may not be durable yet.
        sync_dir(parent)?;
    }
    Ok(offset + data.len() as u64)
}

fn hex(digest: &Digest) -> &str {
    digest.as_str().trim_start_matches(Digest::PREFIX)
}

impl ResultStore {
    /// Open (and make) the store at `root`. One instance (and its clones)
    /// is to serve a parent process for as long as it lives: which `.part`
    /// files this process began itself is remembered in it, and bytes
    /// without their digest count against the worker only then
    /// ([`Publish::Mismatch`]). A store that is opened anew for every pass
    /// never holds a mismatch of a transfer that spans passes against the
    /// worker.
    pub fn open(root: &Path) -> Result<ResultStore> {
        dir_all(root)?;
        Ok(ResultStore {
            root: root.to_path_buf(),
            deletion_root: Arc::new(open_root(root)?),
            begun: Arc::default(),
            crash: Arc::default(),
            #[cfg(test)]
            append_pause: Arc::default(),
            #[cfg(test)]
            remove_pause: Arc::default(),
        })
    }

    /// Open only the existing root, without creating any filesystem entries.
    pub fn open_read_only(root: &Path) -> Result<LogPrefixReader> {
        Ok(LogPrefixReader {
            root: Arc::new(open_root(root)?),
        })
    }

    /// Discard ONLY a durable-but-uncommitted append tail. The caller must own
    /// the coordinator's collecting guard throughout recovery/append/DB commit.
    /// A missing or short committed file is corruption, never reset to zero.
    pub fn recover_log_prefix(
        &self,
        attempt: &AttemptId,
        stream: LogStream,
        committed: u64,
    ) -> Result<()> {
        let root = open_root(&self.root)?;
        let Some(file) = open_log(&root, attempt, stream, true)? else {
            return if committed == 0 {
                Ok(())
            } else {
                Err(StoreError::Offset {
                    want: committed,
                    have: 0,
                })
            };
        };
        let have = file.metadata()?.len();
        if have < committed {
            return Err(StoreError::Offset {
                want: committed,
                have,
            });
        }
        if have > committed {
            file.set_len(committed)?;
            sync_file(&file)?;
        }
        Ok(())
    }

    /// Verify a legacy final receipt before allowing its length to bootstrap
    /// durable progress. The collecting guard must cover verification and DB
    /// bootstrap, so the immutable receipt and file remain the same stream.
    pub fn verify_legacy_log_prefix(
        &self,
        attempt: &AttemptId,
        stream: LogStream,
        digest: &Digest,
        bytes: u64,
    ) -> Result<Option<VerifiedLogPrefix>> {
        let root = open_root(&self.root)?;
        let file = open_log(&root, attempt, stream, false)?;
        let actual = match file {
            None => (Digest::of_bytes(b""), 0),
            Some(mut file) => {
                if file.metadata()?.len() != bytes {
                    return Ok(None);
                }
                let mut hash = Sha256::new();
                let mut size = 0u64;
                let mut buf = [0u8; 65536];
                loop {
                    let n = file.read(&mut buf)?;
                    if n == 0 {
                        break;
                    }
                    hash.update(&buf[..n]);
                    size += n as u64;
                    if size > bytes {
                        return Ok(None);
                    }
                }
                sync_file(&file)?;
                (
                    sha256_digest(&hash.finalize()).expect("sha256 digest"),
                    size,
                )
            }
        };
        if &actual.0 != digest || actual.1 != bytes {
            return Ok(None);
        }
        Ok(Some(VerifiedLogPrefix {
            attempt: attempt.clone(),
            stream,
            digest: digest.clone(),
            bytes,
        }))
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Stop with [`StoreError::Crash`] the next time `point` is passed.
    #[doc(hidden)]
    pub fn crash_once_at(&self, point: Crash) {
        *self.crash.lock().unwrap_or_else(|e| e.into_inner()) = Some(point);
    }

    fn passed(&self, point: Crash) -> Result<()> {
        let mut asked = self.crash.lock().unwrap_or_else(|e| e.into_inner());
        if *asked == Some(point) {
            *asked = None;
            return Err(StoreError::Crash(point));
        }
        Ok(())
    }

    fn attempt_dir(&self, attempt: &AttemptId) -> PathBuf {
        self.root.join(attempt.as_str())
    }

    fn tmp_dir(&self, attempt: &AttemptId) -> PathBuf {
        self.attempt_dir(attempt).join("tmp")
    }

    pub fn result_path(&self, attempt: &AttemptId) -> PathBuf {
        self.attempt_dir(attempt).join("result.json")
    }

    pub fn log_path(&self, attempt: &AttemptId, stream: LogStream) -> PathBuf {
        self.attempt_dir(attempt)
            .join("logs")
            .join(format!("{}.log", stream_name(stream)))
    }

    /// Where the artifact with `digest` of an attempt is published.
    pub fn artifact_path(&self, attempt: &AttemptId, digest: &Digest) -> PathBuf {
        self.attempt_dir(attempt)
            .join("artifacts")
            .join(hex(digest))
    }

    fn part_path(&self, attempt: &AttemptId, digest: &Digest) -> PathBuf {
        self.tmp_dir(attempt).join(format!("{}.part", hex(digest)))
    }

    pub fn result_locator(attempt: &AttemptId) -> String {
        format!("{LOCATOR_PREFIX}{attempt}/result.json")
    }

    pub fn logs_locator(attempt: &AttemptId) -> String {
        format!("{LOCATOR_PREFIX}{attempt}/logs")
    }

    pub fn artifact_locator(attempt: &AttemptId, digest: &Digest) -> String {
        format!("{LOCATOR_PREFIX}{attempt}/artifacts/{}", hex(digest))
    }

    /// Write the result of an attempt: whole or not at all, and durable
    /// when this returns. The same bytes again, or the bytes of a newer
    /// result, replace it the same way.
    pub fn write_result(&self, attempt: &AttemptId, bytes: &[u8]) -> Result<()> {
        let dir = self.attempt_dir(attempt);
        let tmp_dir = self.tmp_dir(attempt);
        dir_all(&tmp_dir)?;
        let mut tmp = crate::platform::owned_temp::file_in(&tmp_dir)?;
        tmp.write_all(bytes)?;
        sync_file(tmp.as_file())?;
        tmp.persist(self.result_path(attempt))
            .map_err(|e| StoreError::Io(e.error))?;
        sync_dir(&dir)?;
        self.passed(Crash::ResultWritten)
    }

    pub fn read_result(&self, attempt: &AttemptId) -> Result<Option<Vec<u8>>> {
        match fs::read(self.result_path(attempt)) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// How many bytes of a stream are here.
    pub fn log_len(&self, attempt: &AttemptId, stream: LogStream) -> Result<u64> {
        Ok(len_of(&self.log_path(attempt, stream))?)
    }

    /// Append to a stream at `offset` (its length) and sync.
    #[cfg(test)]
    pub(crate) fn pause_next_log_append(
        &self,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, receive_entered) = std::sync::mpsc::channel();
        let (resume, receive_resume) = std::sync::mpsc::channel();
        *self.append_pause.lock().unwrap() = Some(AppendPause {
            entered,
            resume: receive_resume,
        });
        (receive_entered, resume)
    }

    pub fn append_log(
        &self,
        attempt: &AttemptId,
        stream: LogStream,
        offset: u64,
        data: &[u8],
    ) -> Result<u64> {
        let len = append_at(&self.log_path(attempt, stream), offset, data, true)?;
        #[cfg(test)]
        if let Some(pause) = self.append_pause.lock().unwrap().take() {
            let _ = pause.entered.send(());
            // A failed test must not leave a detached blocking job forever.
            let _ = pause
                .resume
                .recv_timeout(std::time::Duration::from_secs(15));
        }
        self.passed(Crash::LogAppended)?;
        Ok(len)
    }

    pub fn read_log(&self, attempt: &AttemptId, stream: LogStream) -> Result<Vec<u8>> {
        match fs::read(self.log_path(attempt, stream)) {
            Ok(b) => Ok(b),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e.into()),
        }
    }

    /// The digest and length of what is here of a stream (of nothing, when
    /// there is no file).
    pub fn log_digest(&self, attempt: &AttemptId, stream: LogStream) -> Result<(Digest, u64)> {
        Ok(digest_of(&self.log_path(attempt, stream))?
            .unwrap_or_else(|| (Digest::of_bytes(b""), 0)))
    }

    /// Whether the stream is here, durable, with exactly the recorded
    /// `bytes` and `digest`.
    pub fn verify_log(
        &self,
        attempt: &AttemptId,
        stream: LogStream,
        digest: &Digest,
        bytes: u64,
    ) -> Result<bool> {
        let path = self.log_path(attempt, stream);
        match digest_of(&path)? {
            Some((d, s)) if &d == digest && s == bytes => {
                sync_dir(path.parent().expect("a log has a directory"))?;
                Ok(true)
            }
            // A stream that never had a byte has no file.
            None => Ok(bytes == 0 && digest == &Digest::of_bytes(b"")),
            Some(_) => Ok(false),
        }
    }

    /// Drop what is here of a stream: it is read again from its start.
    pub fn discard_log(&self, attempt: &AttemptId, stream: LogStream) -> Result<()> {
        Ok(remove_if_there(&self.log_path(attempt, stream))?)
    }

    fn receipt_path(&self, attempt: &AttemptId, digest: &Digest) -> PathBuf {
        self.tmp_dir(attempt)
            .join(format!("{}.receipt", hex(digest)))
    }

    /// How many bytes of the receipt object with `digest` (of `size` bytes)
    /// have arrived. Arrived bytes past `size` are discarded.
    pub fn receipt_len(&self, attempt: &AttemptId, digest: &Digest, size: u64) -> Result<u64> {
        let path = self.receipt_path(attempt, digest);
        let have = len_of(&path)?;
        if have > size {
            fs::remove_file(&path)?;
            return Ok(0);
        }
        Ok(have)
    }

    /// Append a chunk of the receipt object with `digest` at `offset`.
    pub fn append_receipt(
        &self,
        attempt: &AttemptId,
        digest: &Digest,
        offset: u64,
        data: &[u8],
    ) -> Result<u64> {
        // Held in memory when it is whole, and only then used: a receipt
        // object that a crash tears does not hash to its digest.
        append_at(&self.receipt_path(attempt, digest), offset, data, false)
    }

    /// The bytes of the receipt object with `digest`, once all `size` of
    /// them have arrived and hash to it. Arrived bytes that do not are
    /// discarded, and `None` is returned.
    pub fn arrived_receipt(
        &self,
        attempt: &AttemptId,
        digest: &Digest,
        size: u64,
    ) -> Result<Option<Vec<u8>>> {
        let path = self.receipt_path(attempt, digest);
        let mut f = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)?;
        let mut bytes = Vec::new();
        (&mut f).take(size + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 == size && &Digest::of_bytes(&bytes) == digest {
            return Ok(Some(bytes));
        }
        fs::remove_file(&path)?;
        Ok(None)
    }

    /// Remove the arrived receipt object with `digest`, if it is there.
    pub fn discard_receipt(&self, attempt: &AttemptId, digest: &Digest) -> Result<()> {
        Ok(remove_if_there(&self.receipt_path(attempt, digest))?)
    }

    /// The length of the published file with `digest`, when one is there.
    /// Nothing is hashed and nothing is changed.
    pub fn published_len(&self, attempt: &AttemptId, digest: &Digest) -> Result<Option<u64>> {
        match fs::symlink_metadata(self.artifact_path(attempt, digest)) {
            Ok(m) => Ok(Some(m.len())),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// How far the artifact with `digest` (of `size` bytes) is. A published
    /// file is hashed again: it counts only if it is the recorded one, and
    /// one that is not (it was damaged where it lay) is removed. Arrived
    /// bytes past the recorded size are discarded.
    pub fn artifact_state(
        &self,
        attempt: &AttemptId,
        digest: &Digest,
        size: u64,
    ) -> Result<ArtifactState> {
        let path = self.artifact_path(attempt, digest);
        if let Some((d, s)) = digest_of(&path)? {
            if &d == digest && s == size {
                return Ok(ArtifactState::Published);
            }
            fs::remove_file(&path)?;
        }
        let part = self.part_path(attempt, digest);
        let have = len_of(&part)?;
        if have > size {
            fs::remove_file(&part)?;
            return Ok(ArtifactState::Partial(0));
        }
        Ok(ArtifactState::Partial(have))
    }

    /// Append a chunk of the blob with `digest` at `offset`. It is not
    /// synced: [`Self::publish_artifact`] syncs the whole file before it is
    /// named, and nothing is recorded for a chunk.
    pub fn append_part(
        &self,
        attempt: &AttemptId,
        digest: &Digest,
        offset: u64,
        data: &[u8],
    ) -> Result<u64> {
        let part = self.part_path(attempt, digest);
        let len = append_at(&part, offset, data, false)?;
        {
            let id = identity(&fs::symlink_metadata(&part)?);
            let mut begun = self.begun();
            if offset == 0 {
                let mut h = Sha256::new();
                h.update(data);
                begun.insert(part, Some(Hashing(len, h, id)));
            } else if let Some(entry) = begun.get_mut(&part) {
                *entry = match entry.take() {
                    Some(Hashing(n, mut h, was)) if n == offset && was == id => {
                        h.update(data);
                        Some(Hashing(len, h, id))
                    }
                    _ => None,
                };
            }
        }
        self.passed(Crash::ChunkAppended)?;
        Ok(len)
    }

    fn begun(&self) -> std::sync::MutexGuard<'_, HashMap<PathBuf, Option<Hashing>>> {
        self.begun.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Publish the arrived bytes of the blob with `digest` if they are
    /// `size` bytes with that digest; otherwise discard them. Publishing
    /// what is published already changes nothing.
    pub fn publish_artifact(
        &self,
        attempt: &AttemptId,
        digest: &Digest,
        size: u64,
    ) -> Result<Publish> {
        self.publish(attempt, digest, size, true)
    }

    /// [`Self::publish_artifact`] without making the rename durable: the
    /// bytes are synced before the file gets its name, but the name may be
    /// lost with the machine (the `.part` is then there again, whole). The
    /// caller makes the names durable once for many files with
    /// [`Self::sync_published`], or file by file with
    /// [`Self::verify_artifact`], before anything records them.
    pub fn publish_artifact_unsynced(
        &self,
        attempt: &AttemptId,
        digest: &Digest,
        size: u64,
    ) -> Result<Publish> {
        self.publish(attempt, digest, size, false)
    }

    /// Make durable the names [`Self::publish_artifact_unsynced`] gave and
    /// the `.part` files it took them from.
    pub fn sync_published(&self, attempt: &AttemptId) -> Result<()> {
        for dir in [
            self.attempt_dir(attempt).join("artifacts"),
            self.tmp_dir(attempt),
        ] {
            match sync_dir(&dir) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
        }
        Ok(())
    }

    fn publish(
        &self,
        attempt: &AttemptId,
        digest: &Digest,
        size: u64,
        sync: bool,
    ) -> Result<Publish> {
        let path = self.artifact_path(attempt, digest);
        let part = self.part_path(attempt, digest);
        if self.artifact_state(attempt, digest, size)? == ArtifactState::Published {
            remove_if_there(&part)?;
            self.begun().remove(&part);
            return Ok(Publish::Published);
        }
        // An empty artifact has no chunk that would have made the file.
        let have = len_of(&part)?;
        if have == 0 {
            self.append_part(attempt, digest, 0, &[])?;
        }
        let begun = self.begun().remove(&part);
        let whole = begun.is_some();
        let matches = match begun.flatten() {
            // Hashed while it arrived: the file is synced (it is named
            // next), not read again, and it must still be the bytes that
            // were appended.
            Some(Hashing(n, h, id)) if n == size => {
                let file = OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                    .open(&part)?;
                let meta = file.metadata()?;
                let same = meta.is_file()
                    && meta.len() == size
                    && identity(&meta) == id
                    && &sha256_digest(&h.finalize()).expect("sha256 hex is a digest") == digest;
                if same {
                    sync_file(&file)?;
                }
                same
            }
            _ => matches!(digest_of(&part)?, Some((d, s)) if &d == digest && s == size),
        };
        if !matches {
            fs::remove_file(&part)?;
            return Ok(Publish::Mismatch { whole });
        }
        let parent = path.parent().expect("an artifact path has a parent");
        dir_all(parent)?;
        fs::rename(&part, &path)?;
        if sync {
            sync_dir(parent)?;
            sync_dir(&self.tmp_dir(attempt))?;
        }
        self.passed(Crash::ArtifactPublished)?;
        Ok(Publish::Published)
    }

    /// Whether the artifact with `digest` is published, durable, and is
    /// `size` bytes with that digest.
    pub fn verify_artifact(&self, attempt: &AttemptId, digest: &Digest, size: u64) -> Result<bool> {
        self.verify_artifacts(attempt, &[(digest, size)])
            .map(|lost| lost.is_empty())
    }

    /// [`Self::verify_artifact`] for many artifacts of one attempt: every
    /// one is hashed, and the directory that names them (one for all of
    /// them) is synced once, when one of them is as recorded. The indexes
    /// of those that are not.
    pub fn verify_artifacts(
        &self,
        attempt: &AttemptId,
        wanted: &[(&Digest, u64)],
    ) -> Result<Vec<usize>> {
        let mut lost = Vec::new();
        for (i, (digest, size)) in wanted.iter().enumerate() {
            match digest_of(&self.artifact_path(attempt, digest))? {
                Some((d, s)) if &d == *digest && s == *size => {}
                _ => lost.push(i),
            }
        }
        if lost.len() < wanted.len() {
            sync_dir(&self.attempt_dir(attempt).join("artifacts"))?;
        }
        Ok(lost)
    }

    /// The [`Stamp`] of the published artifact with `digest`, when a
    /// regular file has its name. Nothing is hashed.
    pub fn published_stamp(&self, attempt: &AttemptId, digest: &Digest) -> Result<Option<Stamp>> {
        match fs::symlink_metadata(self.artifact_path(attempt, digest)) {
            Ok(m) if m.file_type().is_file() => {
                use std::os::unix::fs::MetadataExt;
                let (dev, ino) = identity(&m);
                Ok(Some(Stamp {
                    dev,
                    ino,
                    len: m.len(),
                    ctime: (m.ctime(), m.ctime_nsec()),
                }))
            }
            Ok(_) => Ok(None),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Make the directory of an attempt, and its entry in the store,
    /// durable. The last file operation before an acknowledgement.
    pub fn seal(&self, attempt: &AttemptId) -> Result<()> {
        let dir = self.attempt_dir(attempt);
        dir_all(&dir)?;
        sync_dir(&dir)?;
        sync_dir(&self.root)?;
        Ok(())
    }

    /// Remove what is left of unfinished transfers of an attempt.
    pub fn clear_tmp(&self, attempt: &AttemptId) -> Result<()> {
        let tmp = self.tmp_dir(attempt);
        self.begun().retain(|p, _| !p.starts_with(&tmp));
        match fs::remove_dir_all(&tmp) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e.into()),
            Err(_) => Ok(()),
            Ok(()) => Ok(sync_dir(&self.attempt_dir(attempt))?),
        }
    }

    /// Whether `locator` names a file of this store.
    pub fn owns(locator: &str) -> bool {
        locator
            .strip_prefix(LOCATOR_PREFIX)
            .is_some_and(|rest| relative_path(rest).is_some())
    }

    /// Delete what `locator` names (a file or a directory). Deleting what
    /// is gone already is fine. The attempt's directory goes with its last
    /// entry, and with it what unfinished transfers left behind.
    pub fn remove(&self, locator: &str) -> Result<()> {
        let rel = locator
            .strip_prefix(LOCATOR_PREFIX)
            .and_then(relative_path)
            .ok_or_else(|| StoreError::BadName(locator.to_string()))?;
        use rustix::fs::{openat, Mode};
        use std::os::unix::fs::MetadataExt;
        // Reject a replaced root. Ancestor aliases in the configured path must
        // still resolve to the directory opened with this store.
        let current = open_root(&self.root)?;
        let original = self.deletion_root.metadata()?;
        let current = current.metadata()?;
        if (current.dev(), current.ino()) != (original.dev(), original.ino()) {
            return Err(io::Error::other("result root changed").into());
        }
        let names: Vec<_> = rel.iter().collect();
        let mut dirs = vec![self.deletion_root.try_clone()?];
        for name in &names[..names.len() - 1] {
            match openat(
                dirs.last().unwrap(),
                *name,
                delete_dir_flags(),
                Mode::empty(),
            ) {
                Ok(fd) => dirs.push(File::from(fd)),
                Err(rustix::io::Errno::NOENT) => return Ok(()),
                Err(e) => return Err(io::Error::from(e).into()),
            }
        }
        #[cfg(test)]
        if let Some(pause) = self.remove_pause.lock().unwrap().take() {
            pause.entered.send(()).unwrap();
            pause
                .resume
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
        }
        remove_entry(dirs.last().unwrap(), names.last().unwrap())?;
        // Cleanup is also relative to the descriptors used for traversal.
        // Never reopen an ancestor through its mutable pathname.
        for i in (1..dirs.len()).rev() {
            let dir = &dirs[i];
            if i == 1 {
                let entries = delete_names(dir)?;
                if entries.iter().all(|n| n == "tmp") {
                    remove_entry(dir, std::ffi::OsStr::new("tmp"))?;
                }
            }
            match unlink_open_dir(&dirs[i - 1], names[i - 1], dir) {
                Ok(()) => {}
                Err(e) if matches!(e.raw_os_error(), Some(libc::ENOTEMPTY | libc::ENOENT)) => break,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use tempfile::TempDir;

    #[test]
    fn committed_prefix_reads_hide_tail_and_recovery_truncates_only_uncommitted_bytes() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let root = dir.path().join("results");
        assert!(ResultStore::open_read_only(&root).is_err());
        assert!(!root.exists());
        let store = ResultStore::open(&root).unwrap();
        let a = AttemptId::generate();
        let reader = ResultStore::open_read_only(&root).unwrap();
        assert_eq!(
            reader.read_range(&a, LogStream::Stdout, 0, 0, 10).unwrap(),
            b""
        );
        assert!(reader.read_range(&a, LogStream::Stdout, 1, 0, 10).is_err());
        store
            .append_log(&a, LogStream::Stdout, 0, b"a\xffbc")
            .unwrap();
        store.crash_once_at(Crash::LogAppended);
        assert!(matches!(
            store.append_log(&a, LogStream::Stdout, 4, b"tail"),
            Err(StoreError::Crash(Crash::LogAppended))
        ));
        assert_eq!(
            reader.read_range(&a, LogStream::Stdout, 4, 1, 2).unwrap(),
            b"\xffb"
        );
        assert_eq!(
            fs::read(store.log_path(&a, LogStream::Stdout)).unwrap(),
            b"a\xffbctail"
        );
        assert!(reader.read_range(&a, LogStream::Stdout, 9, 0, 1).is_err());
        assert!(reader.read_range(&a, LogStream::Stdout, 4, 5, 1).is_err());
        store.recover_log_prefix(&a, LogStream::Stdout, 4).unwrap();
        assert_eq!(store.log_len(&a, LogStream::Stdout).unwrap(), 4);
        assert!(store.recover_log_prefix(&a, LogStream::Stdout, 5).is_err());
        assert_eq!(store.log_len(&a, LogStream::Stdout).unwrap(), 4);
        assert!(store.recover_log_prefix(&a, LogStream::Stderr, 1).is_err());
        store.recover_log_prefix(&a, LogStream::Stderr, 0).unwrap();
        assert!(!store.log_path(&a, LogStream::Stderr).exists());
        let big = vec![3; 70000];
        store.append_log(&a, LogStream::Stderr, 0, &big).unwrap();
        assert_eq!(
            reader
                .read_range(&a, LogStream::Stderr, 70000, 0, u32::MAX)
                .unwrap()
                .len(),
            65536
        );
        assert_eq!(
            reader
                .read_range(&a, LogStream::Stderr, 70000, 69999, 8)
                .unwrap(),
            vec![3]
        );
        assert!(store
            .verify_legacy_log_prefix(&a, LogStream::Stdout, &Digest::of_bytes(b"bad"), 4)
            .unwrap()
            .is_none());
        assert!(store
            .verify_legacy_log_prefix(&a, LogStream::Stdout, &Digest::of_bytes(b"a\xffbc"), 4)
            .unwrap()
            .is_some());
    }

    #[test]
    fn prefix_io_refuses_symlink_components_and_nonregular_files_without_mutation() {
        use std::os::unix::fs::symlink;
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = ResultStore::open(&dir.path().join("results")).unwrap();
        let a = AttemptId::generate();
        let outside = dir.path().join("outside");
        fs::create_dir(&outside).unwrap();
        fs::create_dir(outside.join("logs")).unwrap();
        fs::write(outside.join("logs/stdout.log"), b"keep").unwrap();
        symlink(&outside, store.root().join(a.as_str())).unwrap();
        let reader = ResultStore::open_read_only(store.root()).unwrap();
        assert!(reader.read_range(&a, LogStream::Stdout, 4, 0, 4).is_err());
        assert!(store.recover_log_prefix(&a, LogStream::Stdout, 0).is_err());
        assert_eq!(fs::read(outside.join("logs/stdout.log")).unwrap(), b"keep");
        fs::remove_file(store.root().join(a.as_str())).unwrap();
        fs::create_dir(store.root().join(a.as_str())).unwrap();
        symlink(
            outside.join("logs"),
            store.root().join(a.as_str()).join("logs"),
        )
        .unwrap();
        assert!(reader.read_range(&a, LogStream::Stdout, 4, 0, 4).is_err());
        assert!(store.recover_log_prefix(&a, LogStream::Stdout, 0).is_err());
        fs::remove_file(store.root().join(a.as_str()).join("logs")).unwrap();
        fs::create_dir(store.root().join(a.as_str()).join("logs")).unwrap();
        let path = store.log_path(&a, LogStream::Stdout);
        symlink(outside.join("logs/stdout.log"), &path).unwrap();
        assert!(reader.read_range(&a, LogStream::Stdout, 4, 0, 4).is_err());
        assert!(store.recover_log_prefix(&a, LogStream::Stdout, 0).is_err());
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        assert!(reader.read_range(&a, LogStream::Stdout, 0, 0, 4).is_err());
        assert!(store.recover_log_prefix(&a, LogStream::Stdout, 0).is_err());
        let alias = dir.path().join("alias");
        symlink(store.root(), &alias).unwrap();
        assert!(ResultStore::open_read_only(&alias).is_err());
    }

    const ALPHA: &[u8] = b"0123456789";

    struct Fx {
        dir: TempDir,
        a: AttemptId,
    }

    fn fx() -> Fx {
        Fx {
            dir: crate::test_tmp::tempdir().unwrap(),
            a: AttemptId::generate(),
        }
    }

    impl Fx {
        /// The store of this process, or of the next after a crash.
        fn open(&self) -> ResultStore {
            ResultStore::open(&self.dir.path().join("state").join("results")).unwrap()
        }
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir)
            .map(|d| {
                d.map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        names
    }

    fn mode(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn every_missing_level_is_made_private_and_a_file_in_the_way_is_refused() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let deep = dir.path().join("a").join("b").join("c");
        dir_all(&deep).unwrap();
        dir_all(&deep).unwrap();
        for level in [&deep, deep.parent().unwrap(), &dir.path().join("a")] {
            assert!(level.is_dir());
            assert_eq!(mode(level), 0o700);
        }
        fs::write(dir.path().join("file"), b"x").unwrap();
        let e = dir_all(&dir.path().join("file")).unwrap_err();
        assert!(e.to_string().contains("is not a directory"), "{e}");
        assert!(dir_all(&dir.path().join("file").join("below")).is_err());
        // A relative path of one level has no parent to make.
        assert_eq!(parent_of(Path::new("one")), None);
        assert_eq!(parent_of(Path::new("one/two")), Some(Path::new("one")));
    }

    #[test]
    fn the_paths_and_locators_never_hold_a_name_of_the_worker() {
        let f = fx();
        let s = f.open();
        let a = &f.a;
        let d = Digest::of_bytes(ALPHA);
        let h = hex(&d);
        assert_eq!(h.len(), 64);
        assert!(s.root().ends_with("state/results") && s.root().is_dir());
        assert_eq!(
            s.result_path(a),
            s.root().join(a.as_str()).join("result.json")
        );
        assert_eq!(
            s.log_path(a, LogStream::Stdout),
            s.root().join(a.as_str()).join("logs").join("stdout.log")
        );
        assert_eq!(
            s.log_path(a, LogStream::Stderr),
            s.root().join(a.as_str()).join("logs").join("stderr.log")
        );
        assert_eq!(
            s.artifact_path(a, &d),
            s.root().join(a.as_str()).join("artifacts").join(h)
        );
        assert_eq!(
            s.part_path(a, &d),
            s.root()
                .join(a.as_str())
                .join("tmp")
                .join(format!("{h}.part"))
        );
        assert_eq!(
            ResultStore::result_locator(a),
            format!("results/{a}/result.json")
        );
        assert_eq!(ResultStore::logs_locator(a), format!("results/{a}/logs"));
        assert_eq!(
            ResultStore::artifact_locator(a, &d),
            format!("results/{a}/artifacts/{h}")
        );
        for locator in [
            ResultStore::result_locator(a),
            ResultStore::logs_locator(a),
            ResultStore::artifact_locator(a, &d),
        ] {
            assert!(ResultStore::owns(&locator), "{locator}");
        }
        assert!(!ResultStore::owns("blobs/x"));
        assert!(!ResultStore::owns("results/../x"));
        assert!(!ResultStore::owns("results/"));
    }

    #[test]
    fn a_result_is_written_whole_replaced_whole_and_leaves_no_temporary_file() {
        let f = fx();
        let s = f.open();
        assert_eq!(s.read_result(&f.a).unwrap(), None);
        s.write_result(&f.a, b"{\"one\":1}").unwrap();
        assert_eq!(s.read_result(&f.a).unwrap().unwrap(), b"{\"one\":1}");
        s.write_result(&f.a, b"{\"one\":1}").unwrap();
        s.write_result(&f.a, b"{}").unwrap();
        assert_eq!(s.read_result(&f.a).unwrap().unwrap(), b"{}");
        let dir = s.root().join(f.a.as_str());
        assert_eq!(names(&dir), vec!["result.json", "tmp"]);
        assert_eq!(names(&dir.join("tmp")), Vec::<String>::new());
        assert_eq!(mode(&s.result_path(&f.a)), 0o600);
        // Something that is not a file where the result goes is an error.
        let other = AttemptId::generate();
        fs::create_dir_all(s.result_path(&other)).unwrap();
        assert!(matches!(s.read_result(&other), Err(StoreError::Io(_))));
        assert!(matches!(
            s.write_result(&other, b"x"),
            Err(StoreError::Io(_))
        ));
    }

    #[test]
    fn a_parent_that_dies_after_writing_the_result_finds_it_and_writes_it_again() {
        let f = fx();
        let s = f.open();
        s.crash_once_at(Crash::ResultWritten);
        assert!(matches!(
            s.write_result(&f.a, b"first"),
            Err(StoreError::Crash(Crash::ResultWritten))
        ));
        drop(s);
        let s = f.open();
        assert_eq!(s.read_result(&f.a).unwrap().unwrap(), b"first");
        s.write_result(&f.a, b"second").unwrap();
        assert_eq!(s.read_result(&f.a).unwrap().unwrap(), b"second");
        // The stop is asked for once, and only at its own point.
        s.crash_once_at(Crash::LogAppended);
        s.write_result(&f.a, b"third").unwrap();
        assert!(s.append_log(&f.a, LogStream::Stdout, 0, b"x").is_err());
        assert_eq!(s.append_log(&f.a, LogStream::Stdout, 1, b"y").unwrap(), 2);
    }

    #[test]
    fn a_log_grows_only_at_its_end_and_is_verified_by_length_and_digest() {
        let f = fx();
        let s = f.open();
        let (a, out) = (&f.a, LogStream::Stdout);
        assert_eq!(s.log_len(a, out).unwrap(), 0);
        assert_eq!(s.read_log(a, out).unwrap(), b"");
        let empty = Digest::of_bytes(b"");
        assert_eq!(s.log_digest(a, out).unwrap(), (empty.clone(), 0));
        // A stream without a byte has no file, and that is what was recorded.
        assert!(s.verify_log(a, out, &empty, 0).unwrap());
        assert!(!s.verify_log(a, out, &empty, 1).unwrap());
        assert!(!s.verify_log(a, out, &Digest::of_bytes(b"x"), 0).unwrap());

        assert_eq!(s.append_log(a, out, 0, b"hello ").unwrap(), 6);
        assert_eq!(s.append_log(a, out, 6, b"log\n").unwrap(), 10);
        assert_eq!(s.append_log(a, out, 10, b"").unwrap(), 10);
        // Not at its end: nothing is written.
        for wrong in [0, 9, 11] {
            assert!(matches!(
                s.append_log(a, out, wrong, b"again"),
                Err(StoreError::Offset { want, have: 10 }) if want == wrong
            ));
        }
        assert_eq!(s.read_log(a, out).unwrap(), b"hello log\n");
        assert_eq!(s.log_len(a, out).unwrap(), 10);
        assert_eq!(s.log_len(a, LogStream::Stderr).unwrap(), 0);
        assert_eq!(mode(&s.log_path(a, out)), 0o600);

        let d = Digest::of_bytes(b"hello log\n");
        assert_eq!(s.log_digest(a, out).unwrap(), (d.clone(), 10));
        assert!(s.verify_log(a, out, &d, 10).unwrap());
        assert!(!s.verify_log(a, out, &d, 9).unwrap());
        assert!(!s.verify_log(a, out, &empty, 10).unwrap());
        assert!(!s.verify_log(a, out, &empty, 0).unwrap());
        // Damaged where it lay: same length, other bytes.
        fs::write(s.log_path(a, out), b"HELLO log\n").unwrap();
        assert!(!s.verify_log(a, out, &d, 10).unwrap());
        s.discard_log(a, out).unwrap();
        s.discard_log(a, out).unwrap();
        assert_eq!(s.log_len(a, out).unwrap(), 0);
        assert_eq!(s.append_log(a, out, 0, b"again").unwrap(), 5);
    }

    #[test]
    fn a_log_that_was_cut_off_by_a_crash_is_continued_from_its_length() {
        let f = fx();
        let s = f.open();
        s.append_log(&f.a, LogStream::Stderr, 0, b"abc").unwrap();
        s.crash_once_at(Crash::LogAppended);
        assert!(matches!(
            s.append_log(&f.a, LogStream::Stderr, 3, b"def"),
            Err(StoreError::Crash(Crash::LogAppended))
        ));
        drop(s);
        let s = f.open();
        assert_eq!(s.log_len(&f.a, LogStream::Stderr).unwrap(), 6);
        assert_eq!(s.append_log(&f.a, LogStream::Stderr, 6, b"g").unwrap(), 7);
        assert_eq!(s.read_log(&f.a, LogStream::Stderr).unwrap(), b"abcdefg");
    }

    #[test]
    fn an_artifact_arrives_in_parts_and_is_published_whole_under_its_digest() {
        let f = fx();
        let s = f.open();
        let a = &f.a;
        let d = Digest::of_bytes(ALPHA);
        assert_eq!(
            s.artifact_state(a, &d, 10).unwrap(),
            ArtifactState::Partial(0)
        );
        assert!(!s.verify_artifact(a, &d, 10).unwrap());
        assert_eq!(s.append_part(a, &d, 0, &ALPHA[..4]).unwrap(), 4);
        assert!(matches!(
            s.append_part(a, &d, 0, &ALPHA[..4]),
            Err(StoreError::Offset { want: 0, have: 4 })
        ));
        assert_eq!(
            s.artifact_state(a, &d, 10).unwrap(),
            ArtifactState::Partial(4)
        );
        assert_eq!(s.append_part(a, &d, 4, &ALPHA[4..]).unwrap(), 10);
        assert_eq!(
            s.artifact_state(a, &d, 10).unwrap(),
            ArtifactState::Partial(10)
        );
        assert!(!s.artifact_path(a, &d).exists());

        assert_eq!(s.publish_artifact(a, &d, 10).unwrap(), Publish::Published);
        assert_eq!(fs::read(s.artifact_path(a, &d)).unwrap(), ALPHA);
        assert_eq!(mode(&s.artifact_path(a, &d)), 0o600);
        assert!(!s.part_path(a, &d).exists());
        assert_eq!(
            s.artifact_state(a, &d, 10).unwrap(),
            ArtifactState::Published
        );
        assert!(s.verify_artifact(a, &d, 10).unwrap());
        assert!(!s.verify_artifact(a, &d, 9).unwrap());
        // Again changes nothing, and takes a part that came back with it.
        s.append_part(a, &d, 0, b"01").unwrap();
        assert_eq!(s.publish_artifact(a, &d, 10).unwrap(), Publish::Published);
        assert!(!s.part_path(a, &d).exists());
        assert_eq!(fs::read(s.artifact_path(a, &d)).unwrap(), ALPHA);
        s.seal(a).unwrap();

        // An empty artifact has no chunk and is published all the same.
        let none = Digest::of_bytes(b"");
        assert_eq!(s.publish_artifact(a, &none, 0).unwrap(), Publish::Published);
        assert_eq!(fs::read(s.artifact_path(a, &none)).unwrap(), b"");
        assert!(s.verify_artifact(a, &none, 0).unwrap());
    }

    fn syncs() -> u64 {
        SYNCS.with(|c| c.get())
    }

    #[test]
    fn the_chunks_of_a_part_or_a_receipt_are_not_synced_and_the_log_chunks_are() {
        let f = fx();
        let s = f.open();
        let a = &f.a;
        let d = Digest::of_bytes(ALPHA);
        // The directories of the attempt are made (and synced) first.
        s.append_part(a, &d, 0, b"01").unwrap();
        let before = syncs();
        s.append_part(a, &d, 2, b"23").unwrap();
        s.append_part(a, &d, 4, b"456789").unwrap();
        s.append_receipt(a, &d, 0, b"01").unwrap();
        s.append_receipt(a, &d, 2, b"23").unwrap();
        assert_eq!(syncs(), before);
        // A file is synced once before it is named, and not read back.
        assert_eq!(s.publish_artifact(a, &d, 10).unwrap(), Publish::Published);
        // The file, the directory that is made for it, and the two the
        // rename changed.
        assert_eq!(syncs() - before, 4);
        let before = syncs();
        // The database records a log chunk as committed: it is synced, with
        // its directory when the file is new (and the directory that is
        // made for it).
        s.append_log(a, LogStream::Stdout, 0, b"ab").unwrap();
        assert_eq!(syncs() - before, 3);
        s.append_log(a, LogStream::Stdout, 2, b"cd").unwrap();
        assert_eq!(syncs() - before, 4);
    }

    #[test]
    fn a_part_that_was_hashed_as_it_arrived_is_published_only_if_it_is_still_those_bytes() {
        let f = fx();
        let s = f.open();
        let a = &f.a;
        let d = Digest::of_bytes(ALPHA);
        // Bytes that were hashed arrive in order from the first byte.
        s.append_part(a, &d, 0, &ALPHA[..4]).unwrap();
        s.append_part(a, &d, 4, &ALPHA[4..]).unwrap();
        assert_eq!(s.publish_artifact(a, &d, 10).unwrap(), Publish::Published);
        assert_eq!(fs::read(s.artifact_path(a, &d)).unwrap(), ALPHA);

        // The file was written to after it was whole: it is not read back,
        // but its length says that it is not the hashed bytes.
        let e = Digest::of_bytes(b"0123456789A");
        s.append_part(a, &e, 0, b"0123456789").unwrap();
        let part = s.part_path(a, &e);
        let mut file = OpenOptions::new().append(true).open(&part).unwrap();
        file.write_all(b"A").unwrap();
        assert_eq!(
            s.publish_artifact(a, &e, 10).unwrap(),
            Publish::Mismatch { whole: true }
        );
        assert!(!part.exists());

        // Another instance replaced the part with a file of the same length:
        // the hash is of another file, and the bytes are read.
        let r = Digest::of_bytes(b"abcdefghij");
        s.append_part(a, &r, 0, b"abcdefghij").unwrap();
        let part = s.part_path(a, &r);
        let other = part.with_extension("other");
        fs::write(&other, b"jihgfedcba").unwrap();
        fs::rename(&other, &part).unwrap();
        assert_eq!(
            s.publish_artifact(a, &r, 10).unwrap(),
            Publish::Mismatch { whole: true }
        );
        assert!(!part.exists());

        // A byte that the process did not append (the file is a byte longer
        // when the next chunk comes) ends the hash: the digest of the whole
        // file is what counts, and it is read.
        let g = Digest::of_bytes(b"01XY234567");
        s.append_part(a, &g, 0, b"01").unwrap();
        let part = s.part_path(a, &g);
        OpenOptions::new()
            .append(true)
            .open(&part)
            .unwrap()
            .write_all(b"XY")
            .unwrap();
        s.append_part(a, &g, 4, b"234567").unwrap();
        assert_eq!(s.publish_artifact(a, &g, 10).unwrap(), Publish::Published);
        assert_eq!(fs::read(s.artifact_path(a, &g)).unwrap(), b"01XY234567");

        // A part that another process began is read and hashed whole, and
        // torn bytes in it are found.
        let other = f.open();
        let k = Digest::of_bytes(b"abcdef");
        other.append_part(a, &k, 0, b"abc").unwrap();
        drop(other);
        let s = f.open();
        s.append_part(a, &k, 3, b"def").unwrap();
        assert_eq!(s.publish_artifact(a, &k, 6).unwrap(), Publish::Published);
        assert_eq!(fs::read(s.artifact_path(a, &k)).unwrap(), b"abcdef");
    }

    #[test]
    fn bytes_without_their_digest_are_never_published_and_say_who_wrote_them() {
        let f = fx();
        let s = f.open();
        let a = &f.a;
        let d = Digest::of_bytes(ALPHA);
        // Written from the first byte by this process: the worker's fault.
        s.append_part(a, &d, 0, b"01234").unwrap();
        s.append_part(a, &d, 5, b"5678X").unwrap();
        assert_eq!(
            s.publish_artifact(a, &d, 10).unwrap(),
            Publish::Mismatch { whole: true }
        );
        assert!(!s.part_path(a, &d).exists() && !s.artifact_path(a, &d).exists());
        // Too short is no better, and neither is the right content of the
        // wrong recorded size.
        s.append_part(a, &d, 0, b"01234").unwrap();
        assert_eq!(
            s.publish_artifact(a, &d, 10).unwrap(),
            Publish::Mismatch { whole: true }
        );
        s.append_part(a, &d, 0, ALPHA).unwrap();
        assert_eq!(
            s.publish_artifact(a, &d, 11).unwrap(),
            Publish::Mismatch { whole: true }
        );
        // More than the recorded size is dropped when it is looked at.
        s.append_part(a, &d, 0, b"0123456789AB").unwrap();
        assert_eq!(
            s.artifact_state(a, &d, 10).unwrap(),
            ArtifactState::Partial(0)
        );
        assert!(!s.part_path(a, &d).exists());

        // Begun by a parent that is gone (its tail may be torn): not known
        // to be what the worker served.
        s.append_part(a, &d, 0, b"01234").unwrap();
        drop(s);
        let s = f.open();
        assert_eq!(
            s.artifact_state(a, &d, 10).unwrap(),
            ArtifactState::Partial(5)
        );
        s.append_part(a, &d, 5, b"5678X").unwrap();
        assert_eq!(
            s.publish_artifact(a, &d, 10).unwrap(),
            Publish::Mismatch { whole: false }
        );
        assert!(!s.part_path(a, &d).exists());
        // Fetched again from the start it is this process's own.
        s.append_part(a, &d, 0, ALPHA).unwrap();
        assert_eq!(s.publish_artifact(a, &d, 10).unwrap(), Publish::Published);
    }

    /// A publish that leaves its rename to a later sync checks the bytes
    /// as the synced one does, names the file the same way, and stops at
    /// the same crash point; what it published is what the synced one finds.
    #[test]
    fn a_publish_without_its_directory_syncs_checks_and_names_the_same_way() {
        let f = fx();
        let a = &f.a;
        let s = f.open();
        let d = Digest::of_bytes(ALPHA);
        s.append_part(a, &d, 0, b"012345678X").unwrap();
        assert_eq!(
            s.publish_artifact_unsynced(a, &d, 10).unwrap(),
            Publish::Mismatch { whole: true }
        );
        assert!(!s.part_path(a, &d).exists() && !s.artifact_path(a, &d).exists());
        s.append_part(a, &d, 0, ALPHA).unwrap();
        s.crash_once_at(Crash::ArtifactPublished);
        assert!(matches!(
            s.publish_artifact_unsynced(a, &d, 10),
            Err(StoreError::Crash(Crash::ArtifactPublished))
        ));
        drop(s);
        let s = f.open();
        assert!(!s.part_path(a, &d).exists());
        assert_eq!(
            s.artifact_state(a, &d, 10).unwrap(),
            ArtifactState::Published
        );
        assert_eq!(s.publish_artifact(a, &d, 10).unwrap(), Publish::Published);
        s.sync_published(a).unwrap();
        assert!(s.verify_artifact(a, &d, 10).unwrap());
        // An attempt with nothing published has nothing to sync.
        s.sync_published(&AttemptId::generate()).unwrap();
    }

    #[test]
    fn a_parent_that_dies_between_a_file_operation_and_its_record_continues() {
        let f = fx();
        let a = &f.a;
        let d = Digest::of_bytes(ALPHA);
        // After a chunk: the next parent continues at the length.
        let s = f.open();
        s.append_part(a, &d, 0, &ALPHA[..4]).unwrap();
        s.crash_once_at(Crash::ChunkAppended);
        assert!(matches!(
            s.append_part(a, &d, 4, &ALPHA[4..8]),
            Err(StoreError::Crash(Crash::ChunkAppended))
        ));
        drop(s);
        let s = f.open();
        assert_eq!(
            s.artifact_state(a, &d, 10).unwrap(),
            ArtifactState::Partial(8)
        );
        s.append_part(a, &d, 8, &ALPHA[8..]).unwrap();
        // After the rename, before the receipt: the next parent finds it
        // published, verifies it again and has nothing to fetch.
        s.crash_once_at(Crash::ArtifactPublished);
        assert!(matches!(
            s.publish_artifact(a, &d, 10),
            Err(StoreError::Crash(Crash::ArtifactPublished))
        ));
        drop(s);
        let s = f.open();
        assert_eq!(
            s.artifact_state(a, &d, 10).unwrap(),
            ArtifactState::Published
        );
        assert_eq!(s.publish_artifact(a, &d, 10).unwrap(), Publish::Published);
        assert!(s.verify_artifact(a, &d, 10).unwrap());
    }

    #[test]
    fn a_published_file_that_was_damaged_is_removed_and_fetched_again() {
        let f = fx();
        let s = f.open();
        let a = &f.a;
        let d = Digest::of_bytes(ALPHA);
        s.append_part(a, &d, 0, ALPHA).unwrap();
        s.publish_artifact(a, &d, 10).unwrap();
        fs::write(s.artifact_path(a, &d), b"0123456789 and more").unwrap();
        assert!(!s.verify_artifact(a, &d, 10).unwrap());
        assert_eq!(
            s.artifact_state(a, &d, 10).unwrap(),
            ArtifactState::Partial(0)
        );
        assert!(!s.artifact_path(a, &d).exists());
        s.append_part(a, &d, 0, ALPHA).unwrap();
        assert_eq!(s.publish_artifact(a, &d, 10).unwrap(), Publish::Published);
        // A link where the file goes is not followed.
        let other = Digest::of_bytes(b"other");
        std::os::unix::fs::symlink(s.artifact_path(a, &d), s.artifact_path(a, &other)).unwrap();
        assert!(matches!(
            s.verify_artifact(a, &other, 10),
            Err(StoreError::Io(_))
        ));
        assert!(matches!(
            s.artifact_state(a, &other, 10),
            Err(StoreError::Io(_))
        ));
        fs::remove_file(s.artifact_path(a, &other)).unwrap();
        std::os::unix::fs::symlink(s.artifact_path(a, &d), s.part_path(a, &other)).unwrap();
        assert!(matches!(
            s.append_part(a, &other, 10, b"x"),
            Err(StoreError::Io(_))
        ));
        assert_eq!(fs::read(s.artifact_path(a, &d)).unwrap(), ALPHA);
    }

    #[test]
    fn many_artifacts_are_each_hashed_and_their_directory_is_synced_once() {
        let f = fx();
        let s = f.open();
        let a = &f.a;
        let bytes: [&[u8]; 3] = [b"first", b"second", b"third!"];
        let digests: Vec<Digest> = bytes.iter().map(|b| Digest::of_bytes(b)).collect();
        for (d, b) in digests.iter().zip(bytes) {
            s.append_part(a, d, 0, b).unwrap();
            s.publish_artifact(a, d, b.len() as u64).unwrap();
        }
        let wanted: Vec<(&Digest, u64)> = digests
            .iter()
            .zip(bytes)
            .map(|(d, b)| (d, b.len() as u64))
            .collect();
        // Each file is synced as it is read back, and the directory that
        // names them once (not once for each).
        let before = syncs();
        assert!(s.verify_artifacts(a, &wanted).unwrap().is_empty());
        assert_eq!(syncs() - before, 3 + 1);
        // The one that is not as recorded is named by its index; the others
        // are still made durable.
        fs::write(s.artifact_path(a, &digests[1]), b"damage").unwrap();
        let before = syncs();
        assert_eq!(s.verify_artifacts(a, &wanted).unwrap(), vec![1]);
        assert_eq!(syncs() - before, 3 + 1);
        assert!(!s.verify_artifact(a, &digests[1], 6).unwrap());
        assert!(s.verify_artifact(a, &digests[2], 6).unwrap());
        // None as recorded, or none asked: the directory is not synced.
        let before = syncs();
        assert_eq!(s.verify_artifacts(a, &wanted[1..2]).unwrap(), vec![0]);
        assert!(s.verify_artifacts(a, &[]).unwrap().is_empty());
        assert_eq!(syncs() - before, 1);
        // A stamp follows the file the name holds.
        let stamp = s.published_stamp(a, &digests[0]).unwrap().unwrap();
        assert_eq!(stamp.size(), 5);
        assert_eq!(s.published_stamp(a, &digests[0]).unwrap(), Some(stamp));
        // Bytes written over it in place, at the same length, change it.
        {
            let f = OpenOptions::new()
                .write(true)
                .open(s.artifact_path(a, &digests[0]))
                .unwrap();
            std::thread::sleep(std::time::Duration::from_millis(5));
            std::os::unix::fs::FileExt::write_all_at(&f, b"FIRST", 0).unwrap();
        }
        let written = s.published_stamp(a, &digests[0]).unwrap().unwrap();
        assert_ne!(written, stamp);
        assert_eq!(written.size(), 5);
        let stamp = written;
        let other = s.artifact_path(a, &digests[0]).with_extension("new");
        fs::write(&other, b"FIRST").unwrap();
        fs::rename(&other, s.artifact_path(a, &digests[0])).unwrap();
        assert_ne!(s.published_stamp(a, &digests[0]).unwrap(), Some(stamp));
        fs::remove_file(s.artifact_path(a, &digests[0])).unwrap();
        assert_eq!(s.published_stamp(a, &digests[0]).unwrap(), None);
        std::os::unix::fs::symlink(
            s.artifact_path(a, &digests[2]),
            s.artifact_path(a, &digests[0]),
        )
        .unwrap();
        assert_eq!(s.published_stamp(a, &digests[0]).unwrap(), None);
    }

    #[test]
    fn what_unfinished_transfers_left_is_cleared_and_forgotten() {
        let f = fx();
        let s = f.open();
        let a = &f.a;
        let d = Digest::of_bytes(ALPHA);
        s.clear_tmp(a).unwrap();
        s.write_result(a, b"{}").unwrap();
        s.append_part(a, &d, 0, b"0123X").unwrap();
        s.clear_tmp(a).unwrap();
        s.clear_tmp(a).unwrap();
        assert_eq!(names(&s.root().join(a.as_str())), vec!["result.json"]);
        // The part that is begun now is a new one.
        s.append_part(a, &d, 0, b"X").unwrap();
        assert_eq!(
            s.publish_artifact(a, &d, 10).unwrap(),
            Publish::Mismatch { whole: true }
        );
    }

    #[test]
    fn deletion_never_follows_ancestor_root_or_leaf_symlinks() {
        use std::os::unix::fs::symlink;
        let f = fx();
        let store = f.open();
        let outside = crate::test_tmp::tempdir().unwrap();
        fs::create_dir(outside.path().join("logs")).unwrap();
        fs::write(outside.path().join("logs/sentinel"), b"safe").unwrap();
        let attempt = store.attempt_dir(&f.a);
        symlink(outside.path(), &attempt).unwrap();
        assert!(store.remove(&ResultStore::logs_locator(&f.a)).is_err());
        fs::remove_file(&attempt).unwrap();
        fs::create_dir(&attempt).unwrap();
        symlink(outside.path(), attempt.join("artifacts")).unwrap();
        assert!(store
            .remove(&ResultStore::artifact_locator(
                &f.a,
                &Digest::of_bytes(b"x")
            ))
            .is_err());
        // A claimed symlink itself may be unlinked, but its destination survives.
        symlink(outside.path().join("logs"), attempt.join("logs")).unwrap();
        store.remove(&ResultStore::logs_locator(&f.a)).unwrap();
        assert_eq!(
            fs::read(outside.path().join("logs/sentinel")).unwrap(),
            b"safe"
        );
        let old = store.root().with_extension("old");
        fs::rename(store.root(), &old).unwrap();
        symlink(outside.path(), store.root()).unwrap();
        assert!(store.remove(&ResultStore::logs_locator(&f.a)).is_err());
        fs::remove_file(store.root()).unwrap();
        fs::create_dir(store.root()).unwrap();
        assert!(store.remove(&ResultStore::logs_locator(&f.a)).is_err());
        assert_eq!(
            fs::read(outside.path().join("logs/sentinel")).unwrap(),
            b"safe"
        );
    }

    #[test]
    fn deletion_holds_open_ancestor_across_rename_and_symlink_substitution() {
        use std::os::unix::fs::symlink;
        use std::sync::mpsc;
        let f = fx();
        let store = f.open();
        store
            .append_log(&f.a, LogStream::Stdout, 0, b"owned")
            .unwrap();
        let outside = crate::test_tmp::tempdir().unwrap();
        fs::create_dir(outside.path().join("logs")).unwrap();
        fs::write(outside.path().join("logs/sentinel"), b"safe").unwrap();
        let (entered, got_entered) = mpsc::channel();
        let (resume, got_resume) = mpsc::channel();
        *store.remove_pause.lock().unwrap() = Some(AppendPause {
            entered,
            resume: got_resume,
        });
        let worker = store.clone();
        let locator = ResultStore::logs_locator(&f.a);
        let thread = std::thread::spawn(move || worker.remove(&locator));
        got_entered
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        let attempt = store.attempt_dir(&f.a);
        let moved = store.root().join("moved");
        fs::rename(&attempt, &moved).unwrap();
        symlink(outside.path(), &attempt).unwrap();
        resume.send(()).unwrap();
        // Cleanup detects the substituted ancestor instead of traversing it.
        assert!(thread.join().unwrap().is_err());
        assert!(!moved.join("logs").exists());
        assert_eq!(
            fs::read(outside.path().join("logs/sentinel")).unwrap(),
            b"safe"
        );
    }

    #[test]
    fn a_locator_is_removed_with_the_directories_it_leaves_empty() {
        let f = fx();
        let s = f.open();
        let a = &f.a;
        let (d, e) = (Digest::of_bytes(ALPHA), Digest::of_bytes(b"other"));
        s.write_result(a, b"{}").unwrap();
        s.append_log(a, LogStream::Stdout, 0, b"out").unwrap();
        s.append_log(a, LogStream::Stderr, 0, b"err").unwrap();
        s.append_part(a, &d, 0, ALPHA).unwrap();
        s.publish_artifact(a, &d, 10).unwrap();
        // A transfer that never finished.
        s.append_part(a, &e, 0, b"oth").unwrap();
        let dir = s.root().join(a.as_str());

        assert!(matches!(s.remove("blobs/x"), Err(StoreError::BadName(_))));
        assert!(matches!(
            s.remove("results/../x"),
            Err(StoreError::BadName(_))
        ));
        s.remove(&ResultStore::artifact_locator(a, &d)).unwrap();
        assert_eq!(names(&dir), vec!["logs", "result.json", "tmp"]);
        s.remove(&ResultStore::artifact_locator(a, &d)).unwrap();
        s.remove(&ResultStore::logs_locator(a)).unwrap();
        assert_eq!(names(&dir), vec!["result.json", "tmp"]);
        s.remove(&ResultStore::result_locator(a)).unwrap();
        assert!(!dir.exists(), "{:?}", names(&dir));
        assert!(s.root().is_dir());
        s.remove(&ResultStore::result_locator(a)).unwrap();
        assert!(s.root().is_dir());
    }

    /// The flushes of a workflow upload as the coordinator does it: passes
    /// of 64 chunks, each asking the state of the files that no earlier pass
    /// published, then the names made durable once and every file verified
    /// (read back and synced) before its record. A file is flushed once for
    /// the bytes it has when it is named, and not by its chunks or by the
    /// passes after the one that published it.
    #[test]
    fn an_upload_in_passes_flushes_each_file_once_to_name_it_and_once_to_verify_it() {
        const CHUNK: usize = 128 * 1024;
        let count: usize = std::env::var("BENCH_FILES")
            .ok()
            .and_then(|n| n.parse().ok())
            .unwrap_or(40);
        let f = fx();
        let a = &f.a;
        let files: Vec<(Digest, Vec<u8>)> = (0..count)
            .map(|i| {
                let body: Vec<u8> = (0..4 * CHUNK)
                    .map(|j| (i.wrapping_mul(31) + j) as u8 ^ (j >> 9) as u8)
                    .collect();
                (Digest::of_bytes(&body), body)
            })
            .collect();
        let start = std::time::Instant::now();
        SYNCS.with(|c| c.set(0));
        let mut published = HashSet::new();
        let mut passes = 0;
        loop {
            passes += 1;
            // A store is opened anew by every pass.
            let s = f.open();
            let mut taken = 0;
            let mut full = false;
            'files: for (d, body) in &files {
                if published.contains(d) {
                    continue;
                }
                let size = body.len() as u64;
                let ArtifactState::Partial(mut offset) = s.artifact_state(a, d, size).unwrap()
                else {
                    published.insert(d.clone());
                    continue;
                };
                loop {
                    if taken == 64 {
                        full = true;
                        break 'files;
                    }
                    let end = (offset as usize + CHUNK).min(body.len());
                    taken += 1;
                    let end = s
                        .append_part(a, d, offset, &body[offset as usize..end])
                        .unwrap();
                    if end == size {
                        assert_eq!(
                            s.publish_artifact_unsynced(a, d, size).unwrap(),
                            Publish::Published
                        );
                        published.insert(d.clone());
                        break;
                    }
                    offset = end;
                }
            }
            if !full {
                break;
            }
        }
        let after_passes = SYNCS.with(|c| c.get());
        let s = f.open();
        s.sync_published(a).unwrap();
        for (d, body) in &files {
            assert!(s.verify_artifact(a, d, body.len() as u64).unwrap());
        }
        s.seal(a).unwrap();
        let total = SYNCS.with(|c| c.get());
        eprintln!(
            "BENCH upload: {} files, {passes} passes, {after_passes} syncs in the passes, {total} in all, {:?}",
            files.len(),
            start.elapsed()
        );
        // Each file is synced when it is named (the passes), and each is read
        // back and synced with its directory by `verify_artifact`. The rest
        // are the directories made on the way (`dir_all`), and those of the
        // attempt that `sync_published` and `seal` sync once.
        assert_eq!(after_passes, count as u64 + 5, "{after_passes}");
        assert_eq!(total, 3 * count as u64 + 9, "{total}");
        for (d, body) in &files {
            assert_eq!(fs::read(s.artifact_path(a, d)).unwrap(), *body);
        }
    }
}
