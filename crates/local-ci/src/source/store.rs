//! Paths as bytes, and the content-addressed store.

use super::{SourceError, SourceManifest};
use anyhow::{bail, Context, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use std::ffi::{OsStr, OsString};
use std::io::{Read, Write};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// A path relative to a root, as the bytes the file system has. In JSON it is
/// a string when it is UTF-8 and `{"hex": "..."}` when it is not.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RelPath(pub Vec<u8>);

impl RelPath {
    pub fn new(p: impl AsRef<OsStr>) -> Self {
        RelPath(p.as_ref().as_bytes().to_vec())
    }
    pub fn to_path(&self) -> PathBuf {
        PathBuf::from(OsString::from_vec(self.0.clone()))
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    /// For messages only.
    pub fn display(&self) -> String {
        String::from_utf8_lossy(&self.0).into_owned()
    }
    pub(crate) fn components(&self) -> impl Iterator<Item = &[u8]> {
        self.0.split(|&b| b == b'/')
    }
    /// `a/b/c` -> `a`, `a/b` (the directories above the last component).
    pub(crate) fn ancestors(&self) -> Vec<RelPath> {
        let mut out = vec![];
        for (i, b) in self.0.iter().enumerate() {
            if *b == b'/' {
                out.push(RelPath(self.0[..i].to_vec()));
            }
        }
        out
    }
    pub(crate) fn starts_with_dir(&self, dir: &RelPath) -> bool {
        self.0.len() > dir.0.len() && self.0.starts_with(&dir.0) && self.0[dir.0.len()] == b'/'
    }
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Repr {
    Text(String),
    Bytes { hex: String },
}

impl Serialize for RelPath {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match std::str::from_utf8(&self.0) {
            Ok(t) => Repr::Text(t.to_string()).serialize(s),
            Err(_) => Repr::Bytes { hex: hex(&self.0) }.serialize(s),
        }
    }
}

impl<'de> Deserialize<'de> for RelPath {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match Repr::deserialize(d)? {
            Repr::Text(t) => Ok(RelPath(t.into_bytes())),
            Repr::Bytes { hex: h } => unhex(&h)
                .map(RelPath)
                .ok_or_else(|| serde::de::Error::custom("bad hex path")),
        }
    }
}

/// Fill and validate a private object file. Sync it before publishing it.
pub(super) fn write_object(
    tmp: &Path,
    r: &mut impl Read,
    check: impl FnOnce(&str, u64) -> Result<()>,
) -> Result<(String, u64, std::fs::File)> {
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(tmp)?;
    let mut h = Sha256::new();
    let mut n = 0u64;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let k = r.read(&mut buf)?;
        if k == 0 {
            break;
        }
        h.update(&buf[..k]);
        f.write_all(&buf[..k])?;
        n += k as u64;
    }
    let hash = hex(&h.finalize());
    check(&hash, n)?;
    Ok((hash, n, f))
}

/// Make `files` durable together. On macOS `sync_all` is a full sync
/// (`F_FULLFSYNC`), which flushes the drive's cache for everything written
/// before it: every file but the last is handed to the drive (`fsync`), and
/// the last one's full sync flushes all of them. Elsewhere each file is
/// synced.
pub(crate) fn sync_together(files: &[&std::fs::File]) -> std::io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        let Some((last, rest)) = files.split_last() else {
            return Ok(());
        };
        for f in rest {
            // SAFETY: fsync on a descriptor this borrow keeps open.
            if unsafe { libc::fsync(f.as_raw_fd()) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        last.sync_all()
    }
    #[cfg(not(target_os = "macos"))]
    {
        files.iter().try_for_each(|f| f.sync_all())
    }
}

pub(crate) fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[allow(clippy::manual_is_multiple_of)] // is_multiple_of is newer than the MSRV
pub(crate) fn unhex(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 || !s.is_ascii() {
        return None;
    }
    (0..s.len() / 2)
        .map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok())
        .collect()
}

pub(crate) fn sha256_hex(b: &[u8]) -> String {
    hex(&Sha256::digest(b))
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// Where the store at `root` keeps the object `hash`.
pub(crate) fn object_path_in(root: &Path, hash: &str) -> PathBuf {
    root.join("objects").join(&hash[..2]).join(hash)
}

/// A name for a temporary file next to its destination.
pub(crate) fn tmp_name(dir: &Path, stem: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    dir.join(format!(".{stem}.tmp-{}-{n}", std::process::id()))
}

/// Write `bytes` to `dest` atomically (a temporary file, then a rename), with
/// `mode`.
pub(crate) fn write_atomic(dest: &Path, bytes: &[u8], mode: u32) -> Result<()> {
    let dir = dest.parent().context("no parent directory")?;
    std::fs::create_dir_all(dir)?;
    let tmp = tmp_name(dir, "write");
    let res = (|| -> Result<()> {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        std::fs::rename(&tmp, dest)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

/// The private store of captured sources, under one directory:
///
/// - `objects/<aa>/<hash>`: content, named by its SHA-256
/// - `manifests/<source_id>.json`: published manifests (written last, by
///   rename, so a manifest that is there is complete)
/// - `secrets/<source_id>.json`: secret bundles (0600)
/// - `git/<key>.git`: the private bare repository of synthetic commits
#[derive(Debug, Clone)]
pub struct ObjectStore {
    root: PathBuf,
    /// Set by the staged capture entry points: new files go there first.
    staging: Option<std::sync::Arc<super::staging::Stager>>,
}

impl ObjectStore {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        for d in ["objects", "manifests", "secrets", "git", "tmp"] {
            std::fs::create_dir_all(root.join(d))
                .with_context(|| format!("cannot create the source store at {}", root.display()))?;
        }
        // secret bundles and half-written content: this user only
        for d in ["secrets", "tmp"] {
            std::fs::set_permissions(root.join(d), std::fs::Permissions::from_mode(0o700))
                .with_context(|| format!("cannot restrict {}", root.join(d).display()))?;
        }
        Ok(ObjectStore {
            root,
            staging: None,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The same store, with the new files of a capture staged first.
    pub(crate) fn with_staging(&self, st: std::sync::Arc<super::staging::Stager>) -> Self {
        ObjectStore {
            root: self.root.clone(),
            staging: Some(st),
        }
    }

    /// Where temporary files go: the store's `tmp/`, or the staging's.
    pub(crate) fn tmp_dir(&self) -> PathBuf {
        match &self.staging {
            Some(st) => st.tmp_dir(),
            None => self.root.join("tmp"),
        }
    }

    /// What a failed attempt has to remove: see [`Stager::reset_to`].
    pub(crate) fn stage_mark(&self) -> usize {
        self.staging.as_ref().map_or(0, |s| s.mark())
    }

    pub(crate) fn stage_reset(&self, mark: usize) {
        if let Some(s) = &self.staging {
            s.reset_to(mark);
        }
    }

    /// The file that holds the object: the staged one when this capture
    /// staged it, else the store's.
    pub(crate) fn locate(&self, hash: &str) -> PathBuf {
        self.staging
            .as_ref()
            .and_then(|s| s.object_path(hash))
            .unwrap_or_else(|| self.object_path(hash))
    }

    pub(crate) fn git_dir(&self, key: &str) -> PathBuf {
        self.root.join("git").join(format!("{key}.git"))
    }

    pub fn object_path(&self, hash: &str) -> PathBuf {
        object_path_in(&self.root, hash)
    }

    pub fn has(&self, hash: &str) -> bool {
        hash.len() == 64 && self.object_path(hash).is_file()
    }

    /// Store what `r` yields; returns its hash and size. Content that is
    /// already there is not written again.
    pub fn put_reader(&self, r: &mut impl Read) -> Result<(String, u64)> {
        self.put_reader_checked(r, |_, _| Ok(()))
    }

    /// Validate the content hash and byte count before a new object becomes
    /// visible. A rejected reader leaves neither a published nor a staged object.
    pub fn put_reader_checked(
        &self,
        r: &mut impl Read,
        check: impl FnOnce(&str, u64) -> Result<()>,
    ) -> Result<(String, u64)> {
        if let Some(st) = &self.staging {
            return st.put_reader(r, check);
        }
        let tmp = tmp_name(&self.tmp_dir(), "obj");
        let res = (|| -> Result<(String, u64)> {
            let (hash, n, file) = write_object(&tmp, r, check)?;
            let dest = self.object_path(&hash);
            if dest.exists() {
                std::fs::remove_file(&tmp)?;
            } else {
                file.sync_all()?;
                std::fs::create_dir_all(dest.parent().unwrap())?;
                std::fs::rename(&tmp, &dest)?;
            }
            Ok((hash, n))
        })();
        if res.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        res
    }

    /// [`Self::put_reader_checked`] for several readers, made durable
    /// together: every new object is written and checked (`check` gets its
    /// index, hash and size) to a temporary file, then all of them are
    /// synced (see [`sync_together`]) and only then renamed into place. A
    /// failure before the renames leaves no object of the group visible and
    /// removes every temporary file. Returns each reader's hash and size.
    ///
    /// A store that has a staging (a capture in progress) cannot make the
    /// group durable together: there each reader goes through
    /// [`Self::put_reader_checked`] on its own, and objects before a failing
    /// one stay in the stage. A process killed between the first temporary
    /// file and the last rename leaves up to one temporary file per reader
    /// (`.obj.tmp-<pid>-<n>` in [`Self::tmp_dir`]) for the caller to sweep.
    pub fn put_readers_checked<R: Read>(
        &self,
        readers: &mut [R],
        check: impl Fn(usize, &str, u64) -> Result<()>,
    ) -> Result<Vec<(String, u64)>> {
        if self.staging.is_some() {
            return readers
                .iter_mut()
                .enumerate()
                .map(|(i, r)| self.put_reader_checked(r, |h, n| check(i, h, n)))
                .collect();
        }
        let mut out = Vec::with_capacity(readers.len());
        let mut pending: Vec<(PathBuf, PathBuf, std::fs::File)> = vec![];
        let res = (|| -> Result<()> {
            for (i, r) in readers.iter_mut().enumerate() {
                let tmp = tmp_name(&self.tmp_dir(), "obj");
                let written = write_object(&tmp, r, |h, n| check(i, h, n));
                let (hash, n, file) = match written {
                    Ok(w) => w,
                    Err(e) => {
                        let _ = std::fs::remove_file(&tmp);
                        return Err(e);
                    }
                };
                let dest = self.object_path(&hash);
                if dest.exists() || pending.iter().any(|(_, d, _)| d == &dest) {
                    std::fs::remove_file(&tmp)?;
                } else {
                    pending.push((tmp, dest, file));
                }
                out.push((hash, n));
            }
            let files: Vec<&std::fs::File> = pending.iter().map(|p| &p.2).collect();
            sync_together(&files)?;
            Ok(())
        })();
        if let Err(e) = res {
            for (tmp, _, _) in &pending {
                let _ = std::fs::remove_file(tmp);
            }
            return Err(e);
        }
        let mut pending = pending.into_iter();
        let renamed = (|| -> Result<()> {
            for (tmp, dest, _) in pending.by_ref() {
                let moved = std::fs::create_dir_all(dest.parent().unwrap())
                    .and_then(|()| std::fs::rename(&tmp, &dest));
                if let Err(e) = moved {
                    let _ = std::fs::remove_file(&tmp);
                    return Err(e.into());
                }
            }
            Ok(())
        })();
        if let Err(e) = renamed {
            for (tmp, _, _) in pending {
                let _ = std::fs::remove_file(tmp);
            }
            return Err(e);
        }
        Ok(out)
    }

    /// [`Self::put_readers_checked`] for files that are on the file system
    /// of the store and durable already (whoever wrote them synced them):
    /// each is read once to compute its hash and size, which `check` gets as
    /// before, and is then given its name in the store by a hard link,
    /// without copying or syncing its bytes again. One that cannot be linked
    /// (another file system, one without hard links, too many links) is
    /// copied as `put_readers_checked` copies it. Nothing is placed unless
    /// every file passed `check`. The files stay where they are, for the
    /// caller to remove; until then an object linked from one has two
    /// names. A store that has a staging (a capture in progress) copies
    /// every file.
    pub fn put_files_checked(
        &self,
        paths: &[PathBuf],
        check: impl Fn(usize, &str, u64) -> Result<()>,
    ) -> Result<Vec<(String, u64)>> {
        let open = |p: &PathBuf| -> Result<std::fs::File> {
            Ok(std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW)
                .open(p)?)
        };
        if self.staging.is_some() {
            let mut files = paths.iter().map(open).collect::<Result<Vec<_>>>()?;
            return self.put_readers_checked(&mut files, check);
        }
        let mut out = Vec::with_capacity(paths.len());
        let mut buf = vec![0u8; 64 * 1024];
        for (i, p) in paths.iter().enumerate() {
            let mut f = open(p)?;
            anyhow::ensure!(f.metadata()?.is_file(), "not a file: {}", p.display());
            let mut h = Sha256::new();
            let mut n = 0u64;
            loop {
                let k = f.read(&mut buf)?;
                if k == 0 {
                    break;
                }
                h.update(&buf[..k]);
                n += k as u64;
            }
            let hash = hex(&h.finalize());
            check(i, &hash, n)?;
            out.push((hash, n));
        }
        let mut copy: Vec<usize> = vec![];
        for (i, (p, (hash, _))) in paths.iter().zip(&out).enumerate() {
            let dest = self.object_path(hash);
            if dest.exists() {
                continue;
            }
            std::fs::create_dir_all(dest.parent().unwrap())?;
            match std::fs::hard_link(p, &dest) {
                Ok(()) => {}
                // (placed meanwhile: the same bytes, under their hash)
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(_) => copy.push(i),
            }
        }
        if !copy.is_empty() {
            let mut files = copy
                .iter()
                .map(|i| open(&paths[*i]))
                .collect::<Result<Vec<_>>>()?;
            self.put_readers_checked(&mut files, |k, hash, n| check(copy[k], hash, n))?;
        }
        Ok(out)
    }

    pub fn put_bytes(&self, b: &[u8]) -> Result<(String, u64)> {
        self.put_reader(&mut &b[..])
    }

    pub fn read(&self, hash: &str) -> Result<Vec<u8>> {
        if hash.len() != 64 || !hash.bytes().all(|c| c.is_ascii_hexdigit()) {
            bail!("not a content hash: {hash}");
        }
        std::fs::read(self.locate(hash))
            .with_context(|| format!("object {hash} is not in the source store"))
    }

    pub fn manifest_path(&self, source_id: &str) -> PathBuf {
        self.root
            .join("manifests")
            .join(format!("{source_id}.json"))
    }

    pub fn secrets_path(&self, source_id: &str) -> PathBuf {
        self.root.join("secrets").join(format!("{source_id}.json"))
    }

    /// Make the manifest visible, all at once.
    pub(crate) fn publish_manifest(&self, m: &SourceManifest) -> Result<()> {
        if let Some(st) = &self.staging {
            return st.stage_manifest(m);
        }
        let bytes = serde_json::to_vec_pretty(m)?;
        write_atomic(&self.manifest_path(&m.source_id), &bytes, 0o644)
    }

    /// Save the secret bundle of `source_id` (staged when the capture is);
    /// returns where it will be.
    pub(crate) fn save_secrets(&self, source_id: &str, b: &super::SecretBundle) -> Result<PathBuf> {
        let path = self.secrets_path(source_id);
        match &self.staging {
            Some(st) => st.stage_secrets(source_id, b)?,
            None => b.save(&path)?,
        }
        Ok(path)
    }

    /// A published manifest; `None` when there is none (not captured, or a
    /// capture that stopped before it was published).
    pub fn load_manifest(&self, source_id: &str) -> Result<Option<SourceManifest>> {
        if !source_id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
        {
            bail!("not a source id: {source_id}");
        }
        let p = self.manifest_path(source_id);
        match std::fs::read(&p) {
            Ok(b) => {
                let m: SourceManifest = serde_json::from_slice(&b)
                    .with_context(|| format!("{} is not a manifest", p.display()))?;
                super::capture::check_digest(&m)?;
                Ok(Some(m))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}

/// `p` has to be a plain relative path to be written under a workspace:
/// no root, no `..`, no empty or `.` components, nothing in `.git`.
pub(crate) fn check_safe(p: &RelPath) -> Result<()> {
    let bad = |why: &str| -> anyhow::Error {
        SourceError::UnsafePath {
            path: p.display(),
            why: why.into(),
        }
        .into()
    };
    if p.0.is_empty() {
        return Err(bad("empty"));
    }
    if p.0.contains(&0) {
        return Err(bad("contains NUL"));
    }
    for c in p.components() {
        match c {
            b"" => return Err(bad("empty component or absolute path")),
            b"." | b".." => return Err(bad("`.` or `..` component")),
            c if c.eq_ignore_ascii_case(b".git") => return Err(bad("inside .git")),
            _ => {}
        }
    }
    Ok(())
}

/// Create the directories above `dest/p`, refusing to go through a symlink
/// or a file; returns the path to write.
pub(crate) fn prepare_parent(dest: &Path, p: &RelPath) -> Result<PathBuf> {
    check_safe(p)?;
    let mut cur = dest.to_path_buf();
    for a in p.ancestors() {
        let comp = a.0.rsplit(|&b| b == b'/').next().unwrap();
        cur.push(OsStr::from_bytes(comp));
        match std::fs::symlink_metadata(&cur) {
            Ok(m) if m.is_dir() => {}
            Ok(_) => {
                return Err(SourceError::UnsafePath {
                    path: p.display(),
                    why: format!("{} is not a directory (a symlink or a file)", a.display()),
                }
                .into())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => std::fs::create_dir(&cur)?,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(dest.join(p.to_path()))
}
