//! Building a workspace from a manifest.

use super::capture::tree_digest;
use super::secret::{self, SecretBundle};
use super::store::{check_safe, prepare_parent, sha256_hex, ObjectStore, RelPath};
use super::*;
use crate::context::ExecContext;
use anyhow::{bail, Context, Result};
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;

/// The store at its default place for `ctx`.
pub fn default_store(ctx: &ExecContext) -> Result<ObjectStore> {
    ObjectStore::open(ctx.cache_dir()?.join("sources"))
}

/// Write the workspace of `m` into `dest` (which does not exist yet, or is an
/// empty directory) from the default store. See [`materialize_from`].
pub fn materialize_source(ctx: &ExecContext, m: &SourceManifest, dest: &Path) -> Result<()> {
    materialize_from(&default_store(ctx)?, m, dest)
}

/// Write the workspace of `m` into `dest` from `store`, then check that what
/// is there hashes to `m.object_manifest.tree_digest`.
///
/// Paths that are absolute, hold `..` or reach into `.git` are refused, as is
/// anything that would be written through a symlink. Symlinks are made with
/// the link value as captured and never followed. Submodules are materialized
/// from their own manifests. Secret files are not part of this; see
/// [`materialize_secrets`].
pub fn materialize_from(store: &ObjectStore, m: &SourceManifest, dest: &Path) -> Result<()> {
    check_digest_of(m)?;
    match std::fs::read_dir(dest) {
        Ok(it) => {
            // a worktree made with `--no-checkout` holds its `.git` file
            let others = it
                .filter_map(|e| e.ok())
                .any(|e| e.file_name().as_bytes() != b".git");
            if others {
                bail!("{} is not empty", dest.display());
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => std::fs::create_dir_all(dest)?,
        Err(e) => return Err(e.into()),
    }
    let sub_paths: Vec<&RelPath> = m.submodules.iter().map(|s| &s.path).collect();
    for e in &m.object_manifest.entries {
        if sub_paths
            .iter()
            .any(|s| e.path.starts_with_dir(s) || &e.path == *s)
        {
            return Err(SourceError::Corrupt {
                what: format!("{} lies inside a submodule", e.path.display()),
            }
            .into());
        }
        let target = prepare_parent(dest, &e.path)?;
        let content = store.read(&e.hash)?;
        if sha256_hex(&content) != e.hash || content.len() as u64 != e.size {
            return Err(SourceError::Corrupt {
                what: format!("object {} does not match its hash", e.hash),
            }
            .into());
        }
        match e.mode {
            0o120000 => std::os::unix::fs::symlink(OsStr::from_bytes(&content), &target)
                .with_context(|| format!("cannot create {}", target.display()))?,
            0o100644 | 0o100755 => {
                let mut f = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(e.mode & 0o777)
                    .open(&target)
                    .with_context(|| format!("cannot create {}", target.display()))?;
                f.write_all(&content)?;
                drop(f);
                std::fs::set_permissions(&target, std::fs::Permissions::from_mode(e.mode & 0o777))?;
            }
            other => bail!("{}: unsupported mode {other:o}", e.path.display()),
        }
    }
    for s in &m.submodules {
        let dir = prepare_parent(dest, &s.path)?;
        match std::fs::create_dir(&dir) {
            Ok(()) => {}
            Err(e) => return Err(e).with_context(|| format!("cannot create {}", dir.display())),
        }
        if let Some(id) = &s.source_id {
            let nested = store.load_manifest(id)?.with_context(|| {
                format!(
                    "submodule {}: manifest {id} is not in the store",
                    s.path.display()
                )
            })?;
            materialize_from(store, &nested, &dir)?;
        }
    }
    let got = scan(dest, &sub_paths, &[])?;
    if tree_digest(&got) != m.object_manifest.tree_digest {
        return Err(SourceError::Corrupt {
            what: "the materialized tree does not hash to the manifest".into(),
        }
        .into());
    }
    Ok(())
}

/// What [`materialize_onto`] did with the entries of a source.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct LaidSource {
    /// Entries that were there already, with the captured bytes and mode.
    pub kept: usize,
    /// Entries that were written (missing, or different in bytes, mode or kind).
    pub written: usize,
}

/// Make `dest` (an existing directory, usually a fresh checkout of the
/// source's commit) hold exactly the captured bytes of `m`, without unpacking
/// the whole source first.
///
/// Each entry is looked at where it is: a file that has the captured size,
/// mode and SHA-256 (read in one pass, with one buffer for all of them), or a
/// link with the captured target, is left untouched, and the store is not read
/// for it. Anything else is replaced: the old file or link is removed (never
/// written through, so a hard link or a clone of a cache file elsewhere keeps
/// its bytes) and the object is written from `store` after its hash and size
/// are checked, with the captured mode. A directory where a file or link
/// belongs, and a link or a file where a directory belongs, are errors: a
/// tree is never removed to make room. Files in `dest` that the source does
/// not have are left alone. Submodule directories are accepted when they
/// exist and are filled from their own manifests.
///
/// The result is what [`materialize_from`] followed by copying over `dest`
/// would give, on a source whose `tree_digest` is verified first
/// ([`check_digest`](super::capture::check_digest)): every entry has the
/// bytes of the manifest, so the tree does.
pub fn materialize_onto(
    store: &ObjectStore,
    m: &SourceManifest,
    dest: &Path,
) -> Result<LaidSource> {
    let mut buf = vec![0u8; 64 * 1024];
    let mut laid = LaidSource::default();
    lay_onto(store, m, dest, &mut buf, &mut laid, 0)?;
    Ok(laid)
}

fn lay_onto(
    store: &ObjectStore,
    m: &SourceManifest,
    dest: &Path,
    buf: &mut [u8],
    laid: &mut LaidSource,
    depth: usize,
) -> Result<()> {
    if depth > super::MAX_NESTED {
        bail!("captured source graph exceeds its bound");
    }
    check_digest_of(m)?;
    if !std::fs::symlink_metadata(dest)?.is_dir() {
        bail!("{} is not a directory", dest.display());
    }
    let sub_paths: Vec<&RelPath> = m.submodules.iter().map(|s| &s.path).collect();
    for e in &m.object_manifest.entries {
        if sub_paths
            .iter()
            .any(|s| e.path.starts_with_dir(s) || &e.path == *s)
        {
            return Err(SourceError::Corrupt {
                what: format!("{} lies inside a submodule", e.path.display()),
            }
            .into());
        }
        if !matches!(e.mode, 0o120000 | 0o100644 | 0o100755) {
            bail!("{}: unsupported mode {:o}", e.path.display(), e.mode);
        }
        let target = prepare_parent(dest, &e.path)?;
        let have = std::fs::symlink_metadata(&target).ok();
        if let Some(have) = &have {
            if already_there(&target, have, e, buf)? {
                laid.kept += 1;
                continue;
            }
            if have.is_dir() {
                bail!("{} is a directory in the worktree", target.display());
            }
            std::fs::remove_file(&target)
                .with_context(|| format!("cannot replace {}", target.display()))?;
        }
        let content = store.read(&e.hash)?;
        if sha256_hex(&content) != e.hash || content.len() as u64 != e.size {
            return Err(SourceError::Corrupt {
                what: format!("object {} does not match its hash", e.hash),
            }
            .into());
        }
        if e.mode == 0o120000 {
            std::os::unix::fs::symlink(OsStr::from_bytes(&content), &target)
                .with_context(|| format!("cannot create {}", target.display()))?;
        } else {
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(e.mode & 0o777)
                .open(&target)
                .with_context(|| format!("cannot create {}", target.display()))?;
            f.write_all(&content)?;
            drop(f);
            std::fs::set_permissions(&target, std::fs::Permissions::from_mode(e.mode & 0o777))?;
        }
        laid.written += 1;
    }
    for s in &m.submodules {
        let dir = prepare_parent(dest, &s.path)?;
        match std::fs::symlink_metadata(&dir) {
            Ok(md) if md.is_dir() => {}
            Ok(_) => bail!("{} is not a directory in the worktree", dir.display()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => std::fs::create_dir(&dir)
                .with_context(|| format!("cannot create {}", dir.display()))?,
            Err(e) => return Err(e.into()),
        }
        if let Some(id) = &s.source_id {
            let nested = store.load_manifest(id)?.with_context(|| {
                format!(
                    "submodule {}: manifest {id} is not in the store",
                    s.path.display()
                )
            })?;
            lay_onto(store, &nested, &dir, buf, laid, depth + 1)?;
        }
    }
    Ok(())
}

/// Whether what is at `path` (as `lstat` said, `have`) is already the entry:
/// the same kind, the captured mode, size and SHA-256 (a link's target for a
/// link).
fn already_there(
    path: &Path,
    have: &std::fs::Metadata,
    e: &FileEntry,
    buf: &mut [u8],
) -> Result<bool> {
    if e.mode == 0o120000 {
        if !have.file_type().is_symlink() {
            return Ok(false);
        }
        let target = std::fs::read_link(path)?;
        let bytes = target.as_os_str().as_bytes();
        return Ok(bytes.len() as u64 == e.size && sha256_hex(bytes) == e.hash);
    }
    if !have.is_file() || have.mode() & 0o777 != e.mode & 0o777 || have.len() != e.size {
        return Ok(false);
    }
    let mut f = std::fs::File::open(path)?;
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    let mut total = 0u64;
    loop {
        let n = read_some(&mut f, buf)?;
        if n == 0 {
            break;
        }
        total += n as u64;
        h.update(&buf[..n]);
    }
    Ok(total == e.size && format!("{:x}", h.finalize()) == e.hash)
}

/// A regular file the scan found: its index in the scan, its path and the
/// (device, inode) `lstat` saw there.
struct Scanned {
    index: usize,
    path: std::path::PathBuf,
    id: (u64, u64),
}

/// `read`, again when a signal interrupted it.
fn read_some(r: &mut impl std::io::Read, buf: &mut [u8]) -> std::io::Result<usize> {
    loop {
        match r.read(buf) {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            other => return other,
        }
    }
}

/// The size and SHA-256 of the file the scan found, opened without following
/// a link: what has been put in its place since (a link, another file) is
/// refused rather than read.
fn hash_scanned(f: &Scanned, buf: &mut [u8]) -> Result<(u64, String)> {
    use sha2::{Digest, Sha256};
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK)
        .open(&f.path)
        .with_context(|| format!("cannot open {}", f.path.display()))?;
    let md = file.metadata()?;
    if !md.is_file() || (md.dev(), md.ino()) != f.id {
        bail!("{} is not the file the scan found there", f.path.display());
    }
    let mut h = Sha256::new();
    let mut total = 0u64;
    loop {
        let n = read_some(&mut file, buf)?;
        if n == 0 {
            break;
        }
        total += n as u64;
        h.update(&buf[..n]);
    }
    Ok((total, format!("{:x}", h.finalize())))
}

/// The size and SHA-256 of each file of `files`, read in a stream with one
/// buffer per thread. The files are spread over up to `available_parallelism` threads: every file is still
/// read and hashed in full, so the result is the one a single thread would
/// give; only the time is shorter on a tree of many files.
fn hash_files(files: &[Scanned]) -> Result<Vec<(usize, (u64, String))>> {
    fn chunk(part: &[Scanned]) -> Result<Vec<(usize, (u64, String))>> {
        let mut buf = vec![0u8; 64 * 1024];
        part.iter()
            .map(|f| Ok((f.index, hash_scanned(f, &mut buf)?)))
            .collect()
    }
    let threads = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .min(files.len().div_ceil(FILES_PER_THREAD))
        .max(1);
    if threads == 1 {
        return chunk(files);
    }
    let per = files.len().div_ceil(threads);
    std::thread::scope(|s| {
        let running: Vec<_> = files
            .chunks(per)
            .map(|c| s.spawn(move || chunk(c)))
            .collect();
        let mut all = Vec::with_capacity(files.len());
        for r in running {
            all.extend(
                r.join()
                    .map_err(|_| anyhow::anyhow!("hashing thread panicked"))??,
            );
        }
        Ok(all)
    })
}

/// Below this many files per thread, a thread costs more than it saves.
const FILES_PER_THREAD: usize = 32;

fn check_digest_of(m: &SourceManifest) -> Result<()> {
    super::capture::check_digest(m)
}

/// What is under `dest` (not looking into `skip`), in manifest form.
fn scan(dest: &Path, skip: &[&RelPath], unverified: &[RelPath]) -> Result<Vec<FileEntry>> {
    fn walk(
        root: &Path,
        rel: &RelPath,
        skip: &[&RelPath],
        unverified: &[RelPath],
        out: &mut Vec<FileEntry>,
        files: &mut Vec<Scanned>,
    ) -> Result<()> {
        let here = if rel.is_empty() {
            root.to_path_buf()
        } else {
            root.join(rel.to_path())
        };
        for ent in std::fs::read_dir(&here)? {
            let name = ent?.file_name();
            if rel.is_empty() && name.as_bytes() == b".git" {
                continue; // the worktree's own link to its repository
            }
            let mut b = rel.0.clone();
            if !b.is_empty() {
                b.push(b'/');
            }
            b.extend_from_slice(name.as_bytes());
            let p = RelPath(b);
            // declared by the host: whatever is there is not looked at
            if unverified.contains(&p) {
                continue;
            }
            let full = root.join(p.to_path());
            let md = std::fs::symlink_metadata(&full)?;
            if md.is_dir() {
                if skip.iter().any(|s| **s == p) {
                    continue;
                }
                walk(root, &p, skip, unverified, out, files)?;
            } else if md.file_type().is_symlink() {
                let t = std::fs::read_link(&full)?;
                let bytes = t.as_os_str().as_bytes();
                out.push(FileEntry {
                    path: p,
                    mode: 0o120000,
                    size: bytes.len() as u64,
                    hash: sha256_hex(bytes),
                });
            } else {
                if !md.is_file() {
                    bail!("captured workspace contains a non-file entry");
                }
                // size and hash are filled in by `hash_files`, which reads
                // the file as it is then (not the size `lstat` saw now)
                files.push(Scanned {
                    index: out.len(),
                    path: full,
                    id: (md.dev(), md.ino()),
                });
                out.push(FileEntry {
                    path: p,
                    mode: if md.mode() & 0o111 != 0 {
                        0o100755
                    } else {
                        0o100644
                    },
                    size: 0,
                    hash: String::new(),
                });
            }
        }
        Ok(())
    }
    let mut out = vec![];
    let mut files = vec![];
    walk(
        dest,
        &RelPath(vec![]),
        skip,
        unverified,
        &mut out,
        &mut files,
    )?;
    for (i, (size, hash)) in hash_files(&files)? {
        out[i].size = size;
        out[i].hash = hash;
    }
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(out)
}

/// A worktree of `repo` at the execution commit of `m` whose files are the
/// captured bytes.
///
/// The commit holds Git's canonical content (what `HEAD` would hold), not the
/// bytes that were captured: a checkout would convert line endings and run
/// smudge filters over them a second time. So the worktree is made without a
/// checkout, the manifest's bytes are written, and the index is read from the
/// commit; Git then sees the same content as clean that the capture saw.
///
/// The settings of the manifest are compared with what Git reads in the new
/// worktree itself (so its own config, and `includeIf` rules that depend on
/// its path, count). If they all agree (a run in the original, on the machine
/// that captured, always does) no config is written anywhere. If not, they are
/// repeated in the worktree only, but never when `repo` is a repository the
/// manifest was captured from: a run does not write the original's config, so
/// the worktree is removed again and that is
/// `SourceError::OriginalConfigChanged`.
pub fn add_worktree(
    ctx: &ExecContext,
    store: &ObjectStore,
    repo: &Path,
    path: &Path,
    m: &SourceManifest,
) -> Result<()> {
    let Some(commit) = &m.execution_commit else {
        bail!("{} has no execution commit", m.source_id);
    };
    check_filters(ctx, &m.canonical)?;
    let from_capture = is_capture_source(ctx, store, repo, m)?;
    crate::git::add_worktree_no_checkout(ctx, repo, path, commit)?;
    let keys = differing_settings(ctx, path, &m.canonical)?;
    if !keys.is_empty() {
        if from_capture {
            crate::git::remove_new_worktree(ctx, repo, path)?;
            return Err(SourceError::OriginalConfigChanged { keys }.into());
        }
        apply_canonical(ctx, repo, path, &m.canonical)?;
    }
    materialize_from(store, m, path)?;
    crate::git::git(ctx, path, &["read-tree", "HEAD"])?;
    // stat data for the index, so `git status` does not hash every file
    crate::git::git(ctx, path, &["update-index", "-q", "--refresh"])?;
    // and what `git status` will say: the commit and the bytes must agree
    let pre = ["-C".into(), path.into()];
    let diff = super::capture::git_run(ctx, &pre, &["diff-files", "--name-only", "-z"], &[], None)?;
    let paths: Vec<String> = diff
        .split(|&c| c == 0)
        .filter(|p| !p.is_empty())
        .map(|p| String::from_utf8_lossy(p).into_owned())
        .collect();
    if !paths.is_empty() {
        return Err(SourceError::WorkspaceNotClean { paths }.into());
    }
    Ok(())
}

/// The program a filter command line starts with, skipping `VAR=value`
/// prefixes.
fn program_of(cmd: &str) -> Option<&str> {
    cmd.split(|c: char| c.is_whitespace() || ";|&()<>".contains(c))
        .find(|t| !t.is_empty() && !t.contains('='))
}

/// Every filter the capture ran needs its program here: without it Git passes
/// the bytes through, and they would not hash to the blobs of the commit.
fn check_filters(ctx: &ExecContext, c: &CanonicalConfig) -> Result<()> {
    for f in &c.filters {
        // `process` takes the place of `clean` when it is set
        let Some(cmd) = f.process.as_ref().or(f.clean.as_ref()) else {
            continue;
        };
        let Some(prog) = program_of(cmd) else {
            continue;
        };
        let found = ctx
            .command("sh")
            .args(["-c", "command -v -- \"$1\" >/dev/null 2>&1", "sh", prog])
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if !found {
            return Err(SourceError::FilterMissing {
                filter: f.name.clone(),
                command: prog.to_string(),
            }
            .into());
        }
    }
    Ok(())
}

/// The value of a variable that is set to something. A key without a value
/// reads as empty, which is the same as unset for every setting compared here.
fn non_empty(v: Option<&String>) -> Option<String> {
    v.filter(|v| !v.is_empty()).cloned()
}

/// The common Git directory of `repo`, as Git says it.
fn common_dir(ctx: &ExecContext, repo: &Path) -> Result<String> {
    super::capture::og_str(
        ctx,
        repo,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )
    .map_err(|e| {
        SourceError::RepositoryUnreadable {
            path: repo.display().to_string(),
            detail: format!("{e:#}"),
        }
        .into()
    })
}

/// The keys of `c` that the worktree at `wt` does not have the same value for,
/// as its own Git reads them. An unset `core.autocrlf` or `core.eol` is its
/// default (as `apply_canonical` writes it). The attribute rules are compared
/// as bytes, in the order the capture wrote them.
fn differing_settings(ctx: &ExecContext, wt: &Path, c: &CanonicalConfig) -> Result<Vec<String>> {
    use super::capture::{attribute_rules, og_str};
    let get = |k: &str| {
        og_str(ctx, wt, &["config", "--get", k])
            .ok()
            .filter(|v| !v.is_empty())
    };
    let or = |v: Option<String>, d: &str| Some(v.unwrap_or_else(|| d.to_string()));
    let mut keys = vec![];
    for (k, have, want) in [
        (
            "core.autocrlf",
            or(get("core.autocrlf"), "false"),
            or(c.autocrlf.clone(), "false"),
        ),
        (
            "core.eol",
            or(get("core.eol"), "native"),
            or(c.eol.clone(), "native"),
        ),
        // `apply_canonical` writes it only when there is one
        ("core.safecrlf", get("core.safecrlf"), c.safecrlf.clone()),
    ] {
        if have != want {
            keys.push(k.to_string());
        }
    }
    let rules = attribute_rules(ctx, wt, Path::new(&common_dir(ctx, wt)?));
    if super::store::hex(&rules) != c.attributes {
        keys.push("attributes".to_string());
    }
    for f in &c.filters {
        for (var, want) in [
            ("clean", &f.clean),
            ("smudge", &f.smudge),
            ("process", &f.process),
            ("required", &f.required),
        ] {
            let key = format!("filter.{}.{var}", f.name);
            if get(&key) != non_empty(want.as_ref()) {
                keys.push(key);
            }
        }
    }
    Ok(keys)
}

/// Whether `repo` is a repository `m` was captured from on this host: the
/// store holds the private repository of its id and common Git directory.
fn is_capture_source(
    ctx: &ExecContext,
    store: &ObjectStore,
    repo: &Path,
    m: &SourceManifest,
) -> Result<bool> {
    let common = common_dir(ctx, repo)?;
    let Some(id) = &m.repository_id else {
        return Ok(false);
    };
    Ok(store
        .git_dir(&super::capture::private_key(id, &common))
        .join("HEAD")
        .is_file())
}

/// Make Git in the worktree at `path` read the settings that made the blobs,
/// when `repo` does not already read them (see `add_worktree`): they go to the
/// worktree's own config (which needs `extensions.worktreeConfig` in the
/// shared config of `repo`: only a worker's own clone is written that way) and
/// to an attributes file in the worktree's own Git directory.
///
/// One difference remains: Git reads `info/attributes` before the
/// `.gitattributes` files, but the repeated rules sit in
/// `core.attributesFile`, which it reads last. When the two disagree about a
/// path the worktree is not the commit, and that is `WorkspaceNotClean`, never
/// a different content without an error.
fn apply_canonical(ctx: &ExecContext, repo: &Path, path: &Path, c: &CanonicalConfig) -> Result<()> {
    use crate::git::git;
    crate::git::enable_worktree_config(ctx, repo)?;
    let set = |k: &str, v: &str| git(ctx, path, &["config", "--worktree", k, v]).map(|_| ());
    // an unset value is a default, and the worker's own setting must not win
    set("core.autocrlf", c.autocrlf.as_deref().unwrap_or("false"))?;
    set("core.eol", c.eol.as_deref().unwrap_or("native"))?;
    if let Some(v) = &c.safecrlf {
        set("core.safecrlf", v)?;
    }
    let git_dir = git(
        ctx,
        path,
        &["rev-parse", "--path-format=absolute", "--git-dir"],
    )?;
    let file = Path::new(git_dir.trim()).join("local-ci-attributes");
    let rules = super::store::unhex(&c.attributes).ok_or_else(|| SourceError::Corrupt {
        what: "the attribute rules of the manifest are not hex".into(),
    })?;
    std::fs::write(&file, rules)?;
    set("core.attributesFile", &file.to_string_lossy())?;
    for f in &c.filters {
        for (var, v) in [
            ("clean", &f.clean),
            ("smudge", &f.smudge),
            ("process", &f.process),
            ("required", &f.required),
        ] {
            if let Some(v) = v {
                set(&format!("filter.{}.{var}", f.name), v)?;
            }
        }
    }
    Ok(())
}

/// Put the secret files in `dest`, 0600, after checking each against the HMAC
/// the manifest holds (under `key`). A file whose path would leave `dest`, or
/// that is already there, is refused.
pub fn materialize_secrets(
    m: &SourceManifest,
    bundle: &SecretBundle,
    key: &[u8],
    dest: &Path,
) -> Result<()> {
    let want: BTreeSet<&RelPath> = m.secret_files.iter().map(|s| &s.path).collect();
    let have: BTreeSet<&RelPath> = bundle.paths().into_iter().collect();
    if want != have {
        return Err(SourceError::Corrupt {
            what: "the secret bundle does not hold the files the manifest names".into(),
        }
        .into());
    }
    let mut staged = vec![];
    for f in &bundle.files {
        check_safe(&f.path)?;
        let content = bundle.content(f)?;
        let entry = m.secret_files.iter().find(|s| s.path == f.path).unwrap();
        if secret::secret_digest(key, &f.path, &content) != entry.hmac {
            return Err(SourceError::Corrupt {
                what: format!("secret file {} does not match its HMAC", f.path.display()),
            }
            .into());
        }
        staged.push((f.path.clone(), content));
    }
    for (path, content) in staged {
        let target = prepare_parent(dest, &path)?;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&target)
            .with_context(|| format!("cannot place secret file {}", path.display()))?;
        f.write_all(&content)?;
        drop(f);
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

/// Verify an already materialized, still secret-free source without writing it.
/// Each captured submodule is checked against its own immutable manifest.
/// This proves payload bytes, not the existence of nested Git administrative data.
pub fn verify_materialized_from(
    store: &ObjectStore,
    m: &SourceManifest,
    root: &Path,
) -> Result<()> {
    verify_materialized_except(store, m, root, &[])
}

/// What a host may leave out of the verification of a workspace: `paths`
/// (files or directories it placed there) and `secret_files`, each of which the
/// manifest must declare. Returns them sorted, without repeats.
///
/// A path is relative to the root and normalized: no empty, `.`, `..` or
/// `.git` component, so not absolute. It must not be a symbolic link, lead
/// through one or through a file, or touch a submodule.
pub fn check_unverified_paths(
    m: &SourceManifest,
    root: &Path,
    paths: &[RelPath],
    secret_files: &[RelPath],
) -> Result<Vec<RelPath>> {
    let mut all = BTreeSet::new();
    for (path, secret) in paths
        .iter()
        .map(|p| (p, false))
        .chain(secret_files.iter().map(|p| (p, true)))
    {
        check_safe(path)?;
        if secret && !m.secret_files.iter().any(|s| s.path == *path) {
            bail!(
                "{} is not a secret file of the captured source",
                path.display()
            );
        }
        if m.submodules.iter().any(|sub| {
            sub.path == *path || path.starts_with_dir(&sub.path) || sub.path.starts_with_dir(path)
        }) {
            bail!("{} overlaps a submodule", path.display());
        }
        for ancestor in path.ancestors() {
            let md = std::fs::symlink_metadata(root.join(ancestor.to_path()));
            if !md.is_ok_and(|md| md.is_dir()) {
                bail!(
                    "{} leads through a symbolic link or a non-directory",
                    path.display()
                );
            }
        }
        match std::fs::symlink_metadata(root.join(path.to_path())) {
            Ok(md) if md.file_type().is_symlink() => {
                bail!("{} is a symbolic link", path.display())
            }
            Ok(md) if secret && !md.is_file() => {
                bail!("secret file {} is not a regular file", path.display())
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        all.insert(path.clone());
    }
    Ok(all.into_iter().collect())
}

/// [`verify_materialized_from`], leaving out `unverified` (as
/// [`check_unverified_paths`] returned them) and everything below them.
/// Everything else has to match the captured source byte for byte.
pub fn verify_materialized_except(
    store: &ObjectStore,
    m: &SourceManifest,
    root: &Path,
    unverified: &[RelPath],
) -> Result<()> {
    fn verify(
        store: &ObjectStore,
        m: &SourceManifest,
        root: &Path,
        unverified: &[RelPath],
        ancestors: &mut BTreeSet<String>,
        remaining: &mut usize,
    ) -> Result<()> {
        if *remaining == 0 || !ancestors.insert(m.source_id.clone()) {
            bail!("captured source graph exceeds its bound or has a cycle");
        }
        *remaining -= 1;
        check_digest_of(m)?;
        if m.secret_files.iter().any(|secret| {
            m.object_manifest
                .entries
                .iter()
                .any(|entry| entry.path == secret.path)
        }) {
            bail!("captured source includes secret payload in ordinary objects");
        }
        if !std::fs::symlink_metadata(root)?.is_dir() {
            bail!("captured source root is not a directory");
        }
        for entry in &m.object_manifest.entries {
            check_safe(&entry.path)?;
        }
        let sub_paths: Vec<_> = m.submodules.iter().map(|sub| &sub.path).collect();
        for sub in &m.submodules {
            check_safe(&sub.path)?;
            for ancestor in sub.path.ancestors() {
                if !std::fs::symlink_metadata(root.join(ancestor.to_path()))?.is_dir() {
                    bail!("submodule path traverses a non-directory");
                }
            }
            if m.object_manifest
                .entries
                .iter()
                .any(|entry| entry.path == sub.path || entry.path.starts_with_dir(&sub.path))
            {
                bail!("captured entry overlaps a submodule");
            }
            let nested_root = root.join(sub.path.to_path());
            if !std::fs::symlink_metadata(&nested_root)?.is_dir() {
                bail!("submodule is not an owned directory");
            }
            if let Some(id) = &sub.source_id {
                let nested = store
                    .load_manifest(id)?
                    .context("captured submodule manifest is missing")?;
                if nested.source_id != *id {
                    bail!("captured submodule identity mismatch");
                }
                verify(store, &nested, &nested_root, &[], ancestors, remaining)?;
            } else if std::fs::read_dir(&nested_root)?.next().is_some() {
                bail!("uncaptured submodule is not empty");
            }
        }
        let expected = if unverified.is_empty() {
            m.object_manifest.tree_digest.clone()
        } else {
            let kept: Vec<FileEntry> = m
                .object_manifest
                .entries
                .iter()
                .filter(|entry| {
                    !unverified
                        .iter()
                        .any(|u| entry.path == *u || entry.path.starts_with_dir(u))
                })
                .cloned()
                .collect();
            tree_digest(&kept)
        };
        if tree_digest(&scan(root, &sub_paths, unverified)?) != expected {
            bail!("workspace bytes do not match captured source");
        }
        ancestors.remove(&m.source_id);
        Ok(())
    }
    verify(
        store,
        m,
        root,
        unverified,
        &mut BTreeSet::new(),
        &mut (super::MAX_DIRTY_SUBMODULES + 1),
    )
}

/// Validate immutable source metadata and referenced manifests without reading
/// payload objects or creating a materialized workspace.
pub(crate) fn check_materialization_graph(store: &ObjectStore, m: &SourceManifest) -> Result<()> {
    fn check(
        store: &ObjectStore,
        m: &SourceManifest,
        ancestors: &mut BTreeSet<String>,
        remaining: &mut usize,
    ) -> Result<()> {
        if *remaining == 0
            || ancestors.len() > super::MAX_NESTED
            || !ancestors.insert(m.source_id.clone())
        {
            bail!("captured source graph exceeds its bound or has a cycle");
        }
        *remaining -= 1;
        check_digest_of(m)?;
        let entries = &m.object_manifest.entries;
        if entries.windows(2).any(|pair| pair[0].path >= pair[1].path)
            || tree_digest(entries) != m.object_manifest.tree_digest
        {
            bail!("captured source entries do not match their tree identity");
        }
        let paths: BTreeSet<_> = entries.iter().map(|entry| entry.path.clone()).collect();
        for entry in entries {
            check_safe(&entry.path)?;
            if !matches!(entry.mode, 0o100644 | 0o100755 | 0o120000)
                || entry.hash.len() != 64
                || !entry.hash.bytes().all(|b| b.is_ascii_hexdigit())
            {
                bail!("invalid captured source entry");
            }
            if entry
                .path
                .ancestors()
                .iter()
                .any(|ancestor| paths.contains(ancestor))
            {
                bail!("captured file overlaps another entry");
            }
        }
        for secret in &m.secret_files {
            check_safe(&secret.path)?;
            if paths.contains(&secret.path) {
                bail!("captured source includes secret payload in ordinary objects");
            }
        }
        let mut sub_paths = BTreeSet::new();
        for sub in &m.submodules {
            check_safe(&sub.path)?;
            if !sub_paths.insert(sub.path.clone())
                || sub.revision.len() != 40
                || !sub.revision.bytes().all(|b| b.is_ascii_hexdigit())
                || entries.iter().any(|entry| {
                    entry.path == sub.path
                        || entry.path.starts_with_dir(&sub.path)
                        || sub.path.starts_with_dir(&entry.path)
                })
            {
                bail!("invalid or overlapping captured submodule");
            }
            if let Some(id) = &sub.source_id {
                let nested = store
                    .load_manifest(id)?
                    .context("captured submodule manifest is missing")?;
                if nested.source_id != *id {
                    bail!("captured submodule identity mismatch");
                }
                check(store, &nested, ancestors, remaining)?;
            }
        }
        ancestors.remove(&m.source_id);
        Ok(())
    }
    check(
        store,
        m,
        &mut BTreeSet::new(),
        &mut (super::MAX_DIRTY_SUBMODULES + 1),
    )
}

#[cfg(test)]
mod hashing_tests {
    use super::*;

    fn scanned(path: &Path) -> Scanned {
        let md = std::fs::symlink_metadata(path).unwrap();
        Scanned {
            index: 0,
            path: path.to_path_buf(),
            id: (md.dev(), md.ino()),
        }
    }

    #[test]
    fn a_scanned_file_is_hashed_and_what_replaced_it_is_refused() {
        let t = tempfile::tempdir().unwrap();
        let file = t.path().join("f");
        std::fs::write(&file, "abc").unwrap();
        let mut buf = vec![0u8; 16];
        let found = scanned(&file);
        let (size, hash) = hash_scanned(&found, &mut buf).unwrap();
        assert_eq!((size, hash), (3, sha256_hex(b"abc")));
        // a link put there after the scan is not followed
        let secret = t.path().join("secret");
        std::fs::write(&secret, "abc").unwrap();
        std::fs::remove_file(&file).unwrap();
        std::os::unix::fs::symlink(&secret, &file).unwrap();
        assert!(hash_scanned(&found, &mut buf).is_err());
        // another file of the same bytes is not the one the scan found
        std::fs::remove_file(&file).unwrap();
        std::fs::write(&file, "abc").unwrap();
        // (a file system may give the freed inode number back: then it is the
        // same by every means the scan has)
        if scanned(&file).id != found.id {
            assert!(hash_scanned(&found, &mut buf).is_err());
        }
        // a directory, or a file that is gone, is refused too
        std::fs::remove_file(&file).unwrap();
        std::fs::create_dir(&file).unwrap();
        assert!(hash_scanned(&found, &mut buf).is_err());
        std::fs::remove_dir(&file).unwrap();
        assert!(hash_scanned(&found, &mut buf).is_err());
    }

    #[test]
    fn hash_files_refuses_a_file_replaced_by_a_link_after_the_scan() {
        let t = tempfile::tempdir().unwrap();
        let files: Vec<_> = (0..100)
            .map(|i| {
                let p = t.path().join(format!("f{i}"));
                std::fs::write(&p, format!("{i}")).unwrap();
                Scanned {
                    index: i,
                    ..scanned(&p)
                }
            })
            .collect();
        assert_eq!(hash_files(&files).unwrap().len(), 100);
        let victim = &files[77].path;
        std::fs::remove_file(victim).unwrap();
        std::os::unix::fs::symlink("/etc/hosts", victim).unwrap();
        assert!(hash_files(&files).is_err());
    }

    #[test]
    fn a_read_interrupted_by_a_signal_is_read_again() {
        struct Flaky(u8);
        impl std::io::Read for Flaky {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                self.0 += 1;
                match self.0 {
                    1 | 2 => Err(std::io::Error::from(std::io::ErrorKind::Interrupted)),
                    3 => {
                        buf[0] = 7;
                        Ok(1)
                    }
                    _ => Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
                }
            }
        }
        let mut buf = [0u8; 4];
        let mut r = Flaky(0);
        assert_eq!(read_some(&mut r, &mut buf).unwrap(), 1);
        assert_eq!(buf[0], 7);
        assert!(read_some(&mut r, &mut buf).is_err(), "other errors stay");
    }
}
