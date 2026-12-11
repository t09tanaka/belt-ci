//! `actions/cache`, `actions/cache/restore` and `actions/cache/save`, and
//! `hashFiles()`, on this machine.
//!
//! Every job runs in a worktree of its own, so what a tool keeps between runs
//! (tsc's incremental data, Prettier's, Next.js's, jest's caches, `~/.npm`) is
//! cold in every job. A job that passed saves the paths its cache step names
//! under its key, and the next job that asks for that key, or for a key that
//! starts like one of its `restore-keys`, gets them back before its steps run.
//!
//! The rules are those of GitHub's action:
//!
//! - `key` names an entry exactly. Otherwise the `restore-keys` are tried in
//!   order and the most recently *created* entry whose key starts with one is
//!   restored (`cache-hit` is `false` for it, `cache-matched-key` is its key).
//! - An entry is immutable: a key that has one is not saved again.
//! - The save happens when the job ends, and only if the job passed and the
//!   key was not restored exactly. `actions/cache/save` saves where it stands.
//!
//! What is local to this machine: an entry belongs to one repository and one
//! OS and architecture (its scope, from the caller), and to one `path` list (as
//! GitHub's cache version does). A `path` may name only what is inside the
//! job's workspace or inside the home directory, with no `..` and no link in
//! the way; a restore only ever writes there, merging over what exists, and
//! never deletes anything.
//!
//! Entries are in `<cache dir>/actions/<id>/`, where the id is the SHA-256 of
//! scope, version and key (the 64 hex digits the trash recognises, see
//! [`crate::build_cache::is_entry_name`]), so listing, locking, least recently
//! used pruning and the trash are those of the build cache, with a cap of their
//! own. `meta.json` in an entry has the scope, version, key and creation time:
//! the last use is the marker's time, and "newest" is the creation time.
//!
//! The keys of one scope and version whose only difference is their last
//! hash (see [`crate::cache_trim::key_family`]: `npm-Linux-<hashFiles>`) are
//! generations of one cache. When a new one is saved, only the newest two (by
//! last use, the new one first) stay; the older go then, not at the cap.
//!
//! Nothing here may fail a job except `fail-on-cache-miss` and a `with:` that
//! is wrong: a restore or a save that cannot be done is reported and skipped.

use crate::artifact::{glob_match, has_glob, literal_prefix};
use crate::build_cache as bc;
use crate::context::ExecContext;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

/// Directory name (of the cache directory) the entries live in.
pub const DIR: &str = "actions";

/// The total size before the least recently used entries go, in GiB.
const DEFAULT_MAX_GB: f64 = 4.0;

/// The longest key GitHub takes.
const MAX_KEY: usize = 512;

const META: &str = "meta.json";

/// Where the entries are, how much they may hold, and which repository the
/// run is of.
#[derive(Debug, Clone)]
pub struct Settings {
    /// Directory, trash, cap and copy limit (the entries are those of
    /// [`crate::build_cache`]'s kind, in `<cache dir>/actions`).
    pub store: bc::Settings,
    /// Tells the entries of this repository and OS from the others.
    pub scope: String,
}

impl Settings {
    /// `LOCAL_CI_NO_ACTIONS_CACHE` (anything but empty or `0`) turns the cache
    /// off; `LOCAL_CI_ACTIONS_CACHE_MAX_GB` sets the cap (default 4; `0`
    /// turns it off). `LOCAL_CI_ACTIONS_CACHE_GENERATIONS` is how many
    /// generations of one key family are kept (default 2; `0` keeps them all).
    pub fn from_ctx(ctx: &ExecContext, cache_dir: &Path, scope: &str) -> Option<Settings> {
        if ctx.var("LOCAL_CI_NO_ACTIONS_CACHE").is_some_and(bc::truthy) {
            return None;
        }
        Some(Self::at(ctx, cache_dir, scope)).filter(|s| s.store.max_bytes > 0)
    }

    /// The settings whether or not the cache is turned off.
    pub fn at(ctx: &ExecContext, cache_dir: &Path, scope: &str) -> Settings {
        let mut store = bc::Settings::at(ctx, cache_dir);
        let gb = ctx
            .var("LOCAL_CI_ACTIONS_CACHE_MAX_GB")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|g| g.is_finite() && *g >= 0.0)
            .unwrap_or(DEFAULT_MAX_GB);
        store.dir = cache_dir.join(DIR);
        store.max_bytes = (gb * 1024.0 * 1024.0 * 1024.0) as u64;
        store.generations = bc::generations(ctx, "LOCAL_CI_ACTIONS_CACHE_GENERATIONS");
        store.repo = scope.to_string();
        Settings {
            store,
            scope: scope.to_string(),
        }
    }
}

// ---------------------------------------------------------------- steps

/// Which of the three actions a `uses:` is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// restore now, save when the job ends
    Both,
    Restore,
    Save,
}

/// The cache action `uses` names, if it is one (`*/rust-cache` is not).
pub fn parse_uses(uses: &str) -> Option<Kind> {
    match uses
        .split('@')
        .next()
        .unwrap_or(uses)
        .to_ascii_lowercase()
        .as_str()
    {
        "actions/cache" => Some(Kind::Both),
        "actions/cache/restore" => Some(Kind::Restore),
        "actions/cache/save" => Some(Kind::Save),
        _ => None,
    }
}

/// The `with:` of a cache step, expanded.
#[derive(Debug, Clone, PartialEq)]
pub struct Inputs {
    pub key: String,
    pub restore_keys: Vec<String>,
    pub paths: Vec<String>,
    pub fail_on_miss: bool,
    pub lookup_only: bool,
}

pub fn inputs(kind: Kind, with: &[(String, String)]) -> Result<Inputs, String> {
    let get = |k: &str| {
        with.iter()
            .find(|(n, _)| n == k)
            .map(|(_, v)| v.as_str())
            .unwrap_or("")
    };
    let lines = |v: &str| -> Vec<String> {
        v.lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(String::from)
            .collect()
    };
    let flag = |k: &str| get(k).trim().eq_ignore_ascii_case("true");
    let key = get("key").trim().to_string();
    if key.is_empty() {
        return Err("`key` is required".into());
    }
    let restore_keys = lines(get("restore-keys"));
    for k in std::iter::once(&key).chain(&restore_keys) {
        if k.contains(',') {
            return Err(format!("the key `{k}` has a comma"));
        }
        if k.len() > MAX_KEY {
            return Err(format!("a key is longer than {MAX_KEY} characters"));
        }
    }
    let paths = lines(get("path"));
    if paths.iter().all(|p| p.starts_with('!')) {
        return Err("`path` names nothing to cache".into());
    }
    Ok(Inputs {
        key,
        restore_keys,
        paths,
        fail_on_miss: kind != Kind::Save && flag("fail-on-cache-miss"),
        lookup_only: kind != Kind::Save && flag("lookup-only"),
    })
}

// ---------------------------------------------------------------- paths

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Base {
    Workspace,
    Home,
}

impl Base {
    fn dir(self) -> &'static str {
        match self {
            Base::Workspace => "ws",
            Base::Home => "home",
        }
    }
}

/// A path a cache step names: a file or a directory under the workspace or the
/// home directory.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Root {
    pub base: Base,
    /// relative to the base, `/`-separated, never empty
    pub rel: String,
}

/// Whether `rel` stays under its base: relative, no `..`, not empty.
fn safe_rel(rel: &str) -> bool {
    !rel.is_empty()
        && !rel.starts_with('/')
        && rel
            .split('/')
            .all(|c| !c.is_empty() && c != "." && c != "..")
}

/// A line of `path:`: its base and the pattern relative to it.
fn locate(line: &str, ws: &Path, home: Option<&Path>) -> Result<(Base, String), String> {
    let line = line.trim();
    let outside = || format!("path `{line}` is outside the workspace and the home directory");
    let abs = if line == "~" || line.starts_with("~/") {
        let h = home.ok_or_else(|| format!("path `{line}`: there is no home directory"))?;
        h.join(line[1..].trim_start_matches('/'))
    } else if Path::new(line).is_absolute() {
        PathBuf::from(line)
    } else {
        ws.join(line)
    };
    // `..` is refused outright, wherever it is
    if abs
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(format!("path `{line}` has `..`"));
    }
    let (base, rest) = if let Ok(r) = abs.strip_prefix(ws) {
        (Base::Workspace, r)
    } else if let Some(r) = home.and_then(|h| abs.strip_prefix(h).ok()) {
        (Base::Home, r)
    } else {
        return Err(outside());
    };
    let rel = rest
        .components()
        .filter(|c| !matches!(c, std::path::Component::CurDir))
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/");
    if rel.is_empty() {
        return Err(format!(
            "path `{line}` is a whole workspace or home directory"
        ));
    }
    Ok((base, rel))
}

fn base_dir<'a>(base: Base, ws: &'a Path, home: Option<&'a Path>) -> Option<&'a Path> {
    match base {
        Base::Workspace => Some(ws),
        Base::Home => home,
    }
}

/// Whether `base/rel` or a directory above it (below `base`) is a link: what
/// is behind a link is not the job's to write through.
fn has_link(base: &Path, rel: &str) -> bool {
    let mut p = base.to_path_buf();
    for c in rel.split('/') {
        p.push(c);
        if std::fs::symlink_metadata(&p).is_ok_and(|m| m.file_type().is_symlink()) {
            return true;
        }
    }
    false
}

/// Every entry (file or directory) under `base/dir` whose path relative to
/// `base` matches `pattern`; a directory that matches is not entered. Links
/// are neither followed nor taken, and `.git` is not entered.
fn matches_in(base: &Path, dir: &str, pattern: &str, out: &mut BTreeSet<String>) {
    let at = if dir.is_empty() {
        base.to_path_buf()
    } else {
        base.join(dir)
    };
    for e in std::fs::read_dir(&at).into_iter().flatten().flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        let Ok(t) = e.file_type() else { continue };
        if name == ".git" || t.is_symlink() {
            continue;
        }
        let rel = if dir.is_empty() {
            name
        } else {
            format!("{dir}/{name}")
        };
        if glob_match(pattern, &rel) {
            out.insert(rel);
        } else if t.is_dir() {
            matches_in(base, &rel, pattern, out);
        }
    }
}

/// What the lines of `path:` name that exists, sorted, with what lies under
/// another of them left out. A `!` line removes the matches it matches
/// (a directory that is taken whole is cut by [`save`]). Errors for a path that is not allowed.
pub fn resolve(lines: &[String], ws: &Path, home: Option<&Path>) -> Result<Vec<Root>, String> {
    let mut found: BTreeSet<Root> = BTreeSet::new();
    let mut excluded: Vec<(Base, String)> = Vec::new();
    for line in lines {
        let (exclude, body) = match line.trim().strip_prefix('!') {
            Some(b) => (true, b.trim()),
            None => (false, line.trim()),
        };
        let (base, pattern) = locate(body, ws, home)?;
        if exclude {
            excluded.push((base, pattern));
            continue;
        }
        let Some(dir) = base_dir(base, ws, home) else {
            continue;
        };
        let mut rels = BTreeSet::new();
        if has_glob(&pattern) {
            matches_in(dir, &literal_prefix(&pattern), &pattern, &mut rels);
        } else if std::fs::symlink_metadata(dir.join(&pattern))
            .is_ok_and(|m| !m.file_type().is_symlink())
        {
            rels.insert(pattern);
        }
        for rel in rels {
            if safe_rel(&rel) && !has_link(dir, &rel) {
                found.insert(Root { base, rel });
            }
        }
    }
    found.retain(|r| {
        !excluded
            .iter()
            .any(|(b, p)| *b == r.base && glob_match(p, &r.rel))
    });
    // `a` before `a/b`: drop what an earlier one holds
    let mut out: Vec<Root> = Vec::new();
    for r in found {
        let held = out
            .last()
            .is_some_and(|p| p.base == r.base && r.rel.starts_with(&format!("{}/", p.rel)));
        if !held {
            out.push(r);
        }
    }
    Ok(out)
}

/// The `!` lines of `path:`, as (base, pattern). A line that is not allowed is
/// left out: [`resolve`] has already refused it.
fn exclusions(lines: &[String], ws: &Path, home: Option<&Path>) -> Vec<(Base, String)> {
    lines
        .iter()
        .filter_map(|l| l.trim().strip_prefix('!'))
        .filter_map(|b| locate(b.trim(), ws, home).ok())
        .collect()
}

/// Whether an exclusion `pattern` can match something under or at `root`.
fn may_reach(pattern: &str, root: &str) -> bool {
    let lp = literal_prefix(pattern);
    lp.is_empty()
        || lp == root
        || lp.starts_with(&format!("{root}/"))
        || root.starts_with(&format!("{lp}/"))
}

/// Remove from the copy `at` of the directory `rel` what an exclusion matches
/// (a directory that matches goes whole). Returns whether anything went.
fn cut_excluded(at: &Path, rel: &str, base: Base, cut: &[(Base, String)]) -> bool {
    let mut any = false;
    for e in std::fs::read_dir(at).into_iter().flatten().flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        let child = format!("{rel}/{name}");
        let hit = cut.iter().any(|(b, p)| {
            *b == base && (glob_match(p, &child) || glob_match(&format!("{p}/**"), &child))
        });
        if hit {
            crate::git::remove_now(&e.path());
            any = true;
        } else if e.file_type().is_ok_and(|t| t.is_dir()) {
            any |= cut_excluded(&e.path(), &child, base, cut);
        }
    }
    any
}

/// What names an entry besides its key: the OS and the path lines (GitHub's
/// cache "version"), as written.
pub fn version(paths: &[String]) -> String {
    let mut h = Sha256::new();
    for p in paths {
        h.update(p.as_bytes());
        h.update([0]);
    }
    hex(&h.finalize())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn id_of(scope: &str, version: &str, key: &str) -> String {
    let mut h = Sha256::new();
    for part in [scope, version, key] {
        h.update(part.as_bytes());
        h.update([0]);
    }
    hex(&h.finalize())
}

// ---------------------------------------------------------------- entries

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Meta {
    scope: String,
    version: String,
    key: String,
    /// milliseconds since the epoch
    created: u128,
    roots: Vec<Root>,
}

fn read_meta(entry: &Path) -> Option<Meta> {
    serde_json::from_slice(&std::fs::read(entry.join(META)).ok()?).ok()
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis())
}

/// An entry that matches a lookup.
#[derive(Debug, Clone, PartialEq)]
pub struct Hit {
    id: String,
    /// the key the entry was saved under
    pub key: String,
    /// the entry is for the key itself, not for a `restore-keys` prefix
    pub exact: bool,
}

/// The entry for `key`, else the most recently created entry whose key starts
/// with the first of `restore_keys` that has one.
pub fn find(s: &Settings, key: &str, restore_keys: &[String], paths: &[String]) -> Option<Hit> {
    let version = version(paths);
    let id = id_of(&s.scope, &version, key);
    if read_meta(&s.store.dir.join(&id))
        .is_some_and(|m| m.key == key && m.scope == s.scope && m.version == version)
        && s.store.dir.join(&id).join(bc::MARKER).is_file()
    {
        return Some(Hit {
            id,
            key: key.to_string(),
            exact: true,
        });
    }
    if restore_keys.is_empty() {
        return None;
    }
    let metas: Vec<(String, Meta)> = bc::entries(&s.store.dir)
        .into_iter()
        .filter_map(|e| Some((e.key.clone(), read_meta(&s.store.dir.join(&e.key))?)))
        .filter(|(_, m)| m.scope == s.scope && m.version == version)
        .collect();
    for prefix in restore_keys {
        let best = metas
            .iter()
            .filter(|(_, m)| m.key.starts_with(prefix.as_str()))
            .max_by(|a, b| {
                a.1.created
                    .cmp(&b.1.created)
                    .then_with(|| a.1.key.cmp(&b.1.key))
            });
        if let Some((id, m)) = best {
            return Some(Hit {
                id: id.clone(),
                key: m.key.clone(),
                exact: false,
            });
        }
    }
    None
}

/// Put the entry's paths back, merging over what is there. Returns how many
/// paths were restored. Nothing is deleted.
pub fn restore(
    ctx: &ExecContext,
    s: &Settings,
    hit: &Hit,
    ws: &Path,
    home: Option<&Path>,
) -> Result<usize, String> {
    let entry = s.store.dir.join(&hit.id);
    let meta = read_meta(&entry).ok_or("the entry has no metadata")?;
    let size = bc::marker_size(&entry).unwrap_or(0);
    let mut pieces = Vec::new();
    for r in &meta.roots {
        if !safe_rel(&r.rel) {
            return Err(format!("the entry names `{}`", r.rel));
        }
        let to_base = base_dir(r.base, ws, home)
            .ok_or_else(|| format!("`{}`: there is no home directory", r.rel))?;
        if has_link(to_base, &r.rel) {
            return Err(format!("`{}` is, or is under, a link", r.rel));
        }
        let from = entry.join("data").join(r.base.dir()).join(&r.rel);
        let Ok(m) = std::fs::symlink_metadata(&from) else {
            continue;
        };
        pieces.push(bc::Piece {
            from,
            to: to_base.join(&r.rel),
            dir: m.is_dir(),
        });
    }
    // a directory may not be put over a file or the reverse
    for p in &pieces {
        if let Ok(m) = std::fs::symlink_metadata(&p.to) {
            if m.is_dir() != p.dir {
                return Err(format!(
                    "{} is a {} here and was a {} when saved",
                    p.to.display(),
                    if m.is_dir() { "directory" } else { "file" },
                    if p.dir { "directory" } else { "file" }
                ));
            }
        }
    }
    // `cp -c` makes a file by cloning, which fails when the name appears
    // between its removal of the old file and the clone. Two restores into
    // one place (parallel jobs, or two keys) race on that, so they take
    // turns: GitHub's own restore overwrites what is there.
    let _turn = restore_locks(&s.store.dir, &pieces)
        .map_err(|e| format!("the lock on the restore: {e}"))?;
    bc::copy_pieces(ctx, &s.store, &pieces, size)?;
    bc::touch(&entry);
    Ok(pieces.len())
}

/// The locks restores into the same place take turns on. Each piece takes
/// its own path for itself and every directory above it with others (so that
/// `~/.npm` and `~/.cargo` do not wait for each other on `~`, while a
/// restore into a directory and one into a file below it do). Taken in the
/// order of the paths, so that two restores cannot wait for each other. The
/// files are named by the paths and are not entries' names: the cache
/// ignores them, and the next restore removes those nobody holds.
fn restore_locks(store: &Path, pieces: &[bc::Piece]) -> std::io::Result<Vec<bc::WaitLock>> {
    std::fs::create_dir_all(store)?;
    // The files of restores that are over: one per path ever restored to.
    bc::sweep_unlocked(store, "restore-", ".lock");
    let mut wanted: std::collections::BTreeMap<&Path, bool> = std::collections::BTreeMap::new();
    for p in pieces {
        wanted.insert(&p.to, true);
        for above in p.to.ancestors().skip(1).filter(|a| *a != Path::new("")) {
            wanted.entry(above).or_insert(false);
        }
    }
    wanted
        .into_iter()
        .map(|(path, exclusive)| {
            let digest = Sha256::digest(path.as_os_str().as_encoded_bytes());
            let file = store.join(format!("restore-{}.lock", hex(&digest)));
            if exclusive {
                bc::WaitLock::acquire(&file)
            } else {
                bc::WaitLock::acquire_shared(&file)
            }
        })
        .collect()
}

#[derive(Debug, PartialEq)]
pub enum Save {
    Saved(u64),
    /// the key already has an entry (kept as it is)
    Exists,
    /// not done, and why
    Skipped(String),
}

/// Add what `paths` name as the entry for `key`, if there is none. `seq` tells
/// apart the temporary names of the threads of one process.
#[allow(clippy::too_many_arguments)]
pub fn save(
    ctx: &ExecContext,
    s: &Settings,
    key: &str,
    paths: &[String],
    ws: &Path,
    home: Option<&Path>,
    seq: usize,
) -> Save {
    let version = version(paths);
    let id = id_of(&s.scope, &version, key);
    let dir = &s.store.dir;
    let entry = dir.join(&id);
    if entry.exists() {
        return Save::Exists;
    }
    let roots = match resolve(paths, ws, home) {
        Ok(r) => r,
        Err(e) => return Save::Skipped(e),
    };
    if roots.is_empty() {
        return Save::Skipped("no path exists".into());
    }
    let mut size = 0;
    for r in &roots {
        if let Some(b) = base_dir(r.base, ws, home) {
            size += crate::reclaim::disk_usage(&b.join(&r.rel));
        }
    }
    if size > s.store.max_bytes {
        return Save::Skipped(format!(
            "{} MiB is more than the cap of the cache",
            size >> 20
        ));
    }
    if let Err(e) = std::fs::create_dir_all(dir) {
        return Save::Skipped(format!("{}: {e}", dir.display()));
    }
    let tmp = dir.join(format!("{id}.tmp-{}-{seq}", std::process::id()));
    let _lock = match bc::TmpLock::acquire(&tmp) {
        Ok(l) => l,
        Err(e) => return Save::Skipped(format!("lock: {e}")),
    };
    let fail = |why: String| {
        if tmp.exists() {
            let _ = crate::git::move_to_trash(&tmp, &s.store.trash);
        }
        Save::Skipped(why)
    };
    if tmp.exists() && crate::git::move_to_trash(&tmp, &s.store.trash).is_none() {
        return Save::Skipped(format!("{}: cannot be moved to the trash", tmp.display()));
    }
    if let Err(e) = std::fs::create_dir(&tmp) {
        return Save::Skipped(format!("{}: {e}", tmp.display()));
    }
    let mut pieces = Vec::new();
    for r in &roots {
        let Some(b) = base_dir(r.base, ws, home) else {
            continue;
        };
        let from = b.join(&r.rel);
        pieces.push(bc::Piece {
            dir: std::fs::symlink_metadata(&from).is_ok_and(|m| m.is_dir()),
            from,
            to: tmp.join("data").join(r.base.dir()).join(&r.rel),
        });
    }
    if let Err(why) = bc::copy_pieces(ctx, &s.store, &pieces, size) {
        return fail(why);
    }
    // a `!` line also takes what it matches out of the directories that were
    // taken whole (the copy in the entry is cut, never the job's own files)
    let cut = exclusions(paths, ws, home);
    if !cut.is_empty() {
        let data = tmp.join("data");
        let mut any = false;
        for r in &roots {
            if cut
                .iter()
                .any(|(b, p)| *b == r.base && may_reach(p, &r.rel))
            {
                let at = data.join(r.base.dir()).join(&r.rel);
                any |= cut_excluded(&at, &r.rel, r.base, &cut);
            }
        }
        if any {
            size = crate::reclaim::disk_usage(&data);
        }
    }
    let meta = Meta {
        scope: s.scope.clone(),
        version,
        key: key.to_string(),
        created: now_ms(),
        roots,
    };
    let written = serde_json::to_vec(&meta)
        .map_err(|e| e.to_string())
        .and_then(|b| std::fs::write(tmp.join(META), b).map_err(|e| e.to_string()));
    if let Err(e) = written {
        return fail(format!("{META}: {e}"));
    }
    if let Err(e) = std::fs::write(tmp.join(bc::MARKER), size.to_string()) {
        return fail(format!("{}: {e}", bc::MARKER));
    }
    match std::fs::rename(&tmp, &entry) {
        Ok(()) => Save::Saved(size),
        // another job saved the key first
        Err(_) if entry.exists() => {
            let _ = fail(String::new());
            Save::Exists
        }
        Err(e) => fail(format!("rename: {e}")),
    }
}

/// Remove the older generations of the family of `keep` (see the module), then
/// the least recently used entries until the cache fits its cap.
pub fn prune(ctx: &ExecContext, s: &Settings, keep: &str, paths: &[String]) -> bc::Pruned {
    let id = id_of(&s.scope, &version(paths), keep);
    let mut out = bc::Pruned::default();
    bc::drop_generations(ctx, &s.store, &id, family_of, &mut out);
    let mut rest = bc::prune(ctx, &s.store, Some(&id));
    rest.removed += out.removed;
    out.warnings.append(&mut rest.warnings);
    rest.warnings = out.warnings;
    rest
}

/// What the generations of an entry share: scope, version and key family.
fn family_of(entry: &Path) -> Option<String> {
    let m = read_meta(entry)?;
    Some(format!(
        "{}\0{}\0{}",
        m.scope,
        m.version,
        crate::cache_trim::key_family(&m.key)
    ))
}

// ------------------------------------------------------------- hashFiles

/// `hashFiles(patterns...)`: GitHub's rule. The files of the workspace the
/// patterns match (a `!` pattern removes), in path order, each hashed with
/// SHA-256, and the SHA-256 of those digests, as hex; empty when no file
/// matches. A pattern that names a directory takes what is under it; dot files
/// are taken, `.git` is not entered, and directories that are links are not
/// followed. A pattern outside the workspace (absolute, or with `..`) matches
/// nothing.
pub fn hash_files(ws: &Path, patterns: &[String]) -> String {
    let mut include = Vec::new();
    let mut exclude = Vec::new();
    for raw in patterns.iter().flat_map(|p| p.lines()) {
        let t = raw.trim();
        let (ex, body) = match t.strip_prefix('!') {
            Some(b) => (true, b.trim()),
            None => (false, t),
        };
        let body = body.trim_start_matches("./");
        let body = match Path::new(body).strip_prefix(ws) {
            Ok(r) => r.to_string_lossy().into_owned(),
            Err(_) => body.to_string(),
        };
        if body.is_empty() || body.starts_with('/') || body.split('/').any(|c| c == "..") {
            continue;
        }
        if ex { &mut exclude } else { &mut include }.push(body);
    }
    let hit = |pats: &[String], f: &str| {
        pats.iter()
            .any(|p| glob_match(p, f) || glob_match(&format!("{p}/**"), f))
    };
    let mut files = BTreeSet::new();
    for p in &include {
        let start = literal_prefix(p);
        files_under(ws, &start, &mut |f| {
            if hit(std::slice::from_ref(p), f) {
                files.insert(f.to_string());
            }
        });
    }
    files.retain(|f| !hit(&exclude, f));
    // A link (of the file, or of a directory on the way to it) that leads out
    // of the workspace is not read: what the expression gives must depend on
    // the workspace's files only.
    let root = std::fs::canonicalize(ws).ok();
    let mut outer = Sha256::new();
    let mut any = false;
    for f in files {
        let inside = std::fs::canonicalize(ws.join(&f))
            .ok()
            .zip(root.as_deref())
            .is_some_and(|(real, root)| real.starts_with(root));
        if !inside {
            continue;
        }
        let Ok(mut file) = std::fs::File::open(ws.join(&f)) else {
            continue;
        };
        let mut h = Sha256::new();
        if std::io::copy(&mut file, &mut h).is_err() {
            continue;
        }
        outer.update(h.finalize());
        any = true;
    }
    if any {
        hex(&outer.finalize())
    } else {
        String::new()
    }
}

/// Call `f` with the path (relative to `ws`) of every file at or under
/// `ws/rel`. A link to a file counts; a link to a directory is not entered.
fn files_under(ws: &Path, rel: &str, f: &mut dyn FnMut(&str)) {
    let path = if rel.is_empty() {
        ws.to_path_buf()
    } else {
        ws.join(rel)
    };
    let Ok(meta) = std::fs::symlink_metadata(&path) else {
        return;
    };
    if meta.is_dir() {
        for e in std::fs::read_dir(&path).into_iter().flatten().flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if name == ".git" {
                continue;
            }
            let child = if rel.is_empty() {
                name
            } else {
                format!("{rel}/{name}")
            };
            files_under(ws, &child, f);
        }
    } else if meta.is_file() || (meta.file_type().is_symlink() && path.is_file()) {
        f(rel);
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests build their own commands
mod tests {
    use super::*;

    fn tmp() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    fn put(root: &Path, rel: &str, body: &str) {
        let p = root.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, body).unwrap();
    }

    fn settings(dir: &Path, scope: &str) -> Settings {
        let ctx = ExecContext::new(Default::default());
        Settings::at(&ctx, dir, scope)
    }

    fn ctx() -> ExecContext {
        ExecContext::new(
            [("PATH".to_string(), "/usr/bin:/bin".to_string())]
                .into_iter()
                .collect(),
        )
    }

    fn lines(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn uses_names_the_three_actions_and_not_rust_cache() {
        assert_eq!(parse_uses("actions/cache@v4"), Some(Kind::Both));
        assert_eq!(parse_uses("actions/cache/restore@v4"), Some(Kind::Restore));
        assert_eq!(parse_uses("Actions/Cache/Save@abc"), Some(Kind::Save));
        assert_eq!(parse_uses("Swatinem/rust-cache@v2"), None);
        assert_eq!(parse_uses("actions/cache-foo@v1"), None);
        assert_eq!(parse_uses("actions/checkout@v4"), None);
    }

    #[test]
    fn inputs_are_read_as_github_reads_them() {
        let w = |v: &[(&str, &str)]| -> Vec<(String, String)> {
            v.iter()
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .collect()
        };
        let i = inputs(
            Kind::Both,
            &w(&[
                ("path", "a\n  b/*  \n\n"),
                ("key", " k1 "),
                ("restore-keys", "k\n\nj-\n"),
                ("fail-on-cache-miss", "TRUE"),
                ("lookup-only", "no"),
            ]),
        )
        .unwrap();
        assert_eq!(i.key, "k1");
        assert_eq!(i.paths, ["a", "b/*"]);
        assert_eq!(i.restore_keys, ["k", "j-"]);
        assert!(i.fail_on_miss && !i.lookup_only);
        // the save action has neither
        let i = inputs(
            Kind::Save,
            &w(&[("path", "a"), ("key", "k"), ("fail-on-cache-miss", "true")]),
        )
        .unwrap();
        assert!(!i.fail_on_miss);
        assert!(inputs(Kind::Both, &w(&[("path", "a")])).is_err());
        assert!(inputs(Kind::Both, &w(&[("path", "a"), ("key", "a,b")])).is_err());
        assert!(inputs(Kind::Both, &w(&[("path", "!a"), ("key", "k")])).is_err());
        assert!(inputs(Kind::Both, &w(&[("path", "a"), ("key", &"k".repeat(513))])).is_err());
    }

    #[test]
    fn paths_stay_in_the_workspace_and_home() {
        let t = tmp();
        let ws = t.path().join("ws");
        let home = t.path().join("home");
        put(&ws, "a/f", "1");
        put(&ws, "b/g.txt", "2");
        put(&home, ".npm/x", "3");
        let r = |l: &[&str]| resolve(&lines(l), &ws, Some(&home));
        let names = |v: Vec<Root>| -> Vec<String> {
            v.into_iter()
                .map(|r| format!("{}:{}", r.base.dir(), r.rel))
                .collect()
        };
        assert_eq!(names(r(&["a", "~/.npm"]).unwrap()), ["ws:a", "home:.npm"]);
        // absolute, inside
        let abs = format!("{}/b", ws.display());
        assert_eq!(names(r(&[&abs]).unwrap()), ["ws:b"]);
        // a glob, an exclusion, and a path that is not there
        assert_eq!(names(r(&["*/*.txt", "nope"]).unwrap()), ["ws:b/g.txt"]);
        assert!(r(&["b/*", "!b/*.txt"]).unwrap().is_empty());
        // what an earlier path holds is dropped
        assert_eq!(names(r(&["a/f", "a"]).unwrap()), ["ws:a"]);
        // refused
        for bad in ["../x", "a/../../x", "/etc", "~", ".", "~/../x"] {
            assert!(r(&[bad]).is_err(), "{bad}");
        }
        assert!(resolve(&lines(&["~/.npm"]), &ws, None).is_err());
    }

    #[test]
    fn a_link_is_neither_taken_nor_written_through() {
        let t = tmp();
        let ws = t.path().join("ws");
        put(&ws, "real/f", "1");
        std::os::unix::fs::symlink(ws.join("real"), ws.join("link")).unwrap();
        std::os::unix::fs::symlink("/etc", ws.join("etc")).unwrap();
        let r = |l: &[&str]| resolve(&lines(l), &ws, None).unwrap();
        assert!(r(&["link", "etc", "link/f", "*"])
            .iter()
            .all(|x| x.rel == "real"));
        assert!(has_link(&ws, "link/f"));
        assert!(!has_link(&ws, "real/f"));
    }

    #[test]
    fn hash_files_is_the_sha256_of_the_sha256s_in_path_order() {
        let t = tmp();
        let ws = t.path();
        put(ws, "a.lock", "alpha");
        put(ws, "sub/b.lock", "beta");
        put(ws, "sub/c.txt", "gamma");
        put(ws, ".git/x.lock", "no");
        let sha = |s: &str| Sha256::digest(s.as_bytes());
        let mut outer = Sha256::new();
        outer.update(sha("alpha"));
        outer.update(sha("beta"));
        let want = hex(&outer.finalize());
        assert_eq!(hash_files(ws, &lines(&["**/*.lock"])), want);
        // several patterns, and several lines of one
        assert_eq!(hash_files(ws, &lines(&["a.lock", "sub/b.lock"])), want);
        assert_eq!(hash_files(ws, &lines(&["a.lock\nsub/b.lock"])), want);
        // an exclusion, a directory, nothing
        assert_eq!(
            hash_files(ws, &lines(&["**/*.lock", "!sub/**"])),
            hex(&Sha256::digest(sha("alpha")))
        );
        assert_ne!(hash_files(ws, &lines(&["sub"])), want);
        assert_eq!(hash_files(ws, &lines(&["nope/**"])), "");
        assert_eq!(hash_files(ws, &lines(&["../x", "/etc/passwd"])), "");
        // a change of content changes it
        put(ws, "a.lock", "alpha2");
        assert_ne!(hash_files(ws, &lines(&["**/*.lock"])), want);
    }

    #[test]
    fn hash_files_never_reads_through_a_link_out_of_the_workspace() {
        let t = tmp();
        let outside = tmp();
        let ws = t.path();
        put(outside.path(), "secret.lock", "outside");
        put(ws, "in.lock", "inside");
        std::os::unix::fs::symlink(outside.path(), ws.join("dir")).unwrap();
        std::os::unix::fs::symlink(outside.path().join("secret.lock"), ws.join("file.lock"))
            .unwrap();
        std::os::unix::fs::symlink(ws.join("in.lock"), ws.join("alias.lock")).unwrap();
        let one = hash_files(ws, &lines(&["in.lock"]));
        assert!(!one.is_empty());
        // through a directory link, and a file link, that leave: nothing
        assert_eq!(hash_files(ws, &lines(&["dir/secret.lock"])), "");
        assert_eq!(hash_files(ws, &lines(&["file.lock"])), "");
        // a link that stays inside is read
        assert_eq!(hash_files(ws, &lines(&["alias.lock"])), one);
    }

    fn saved(s: &Settings, key: &str, paths: &[&str], ws: &Path) -> Save {
        save(&ctx(), s, key, &lines(paths), ws, None, 0)
    }

    #[test]
    fn an_exact_key_wins_then_the_newest_prefix_then_nothing() {
        let t = tmp();
        let ws = t.path().join("ws");
        put(&ws, "d/f", "v1");
        let s = settings(&t.path().join("cache"), "repo-a");
        let p = lines(&["d"]);
        assert!(matches!(saved(&s, "npm-aaa", &["d"], &ws), Save::Saved(_)));
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(matches!(saved(&s, "npm-bbb", &["d"], &ws), Save::Saved(_)));
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(matches!(
            saved(&s, "other-ccc", &["d"], &ws),
            Save::Saved(_)
        ));
        let k = |v: &[&str]| lines(v);
        let hit = find(&s, "npm-aaa", &k(&["npm-"]), &p).unwrap();
        assert!(hit.exact);
        assert_eq!(hit.key, "npm-aaa");
        // no exact: the newest created that starts with the first prefix that has one
        let hit = find(&s, "npm-zzz", &k(&["nope", "npm-", "other-"]), &p).unwrap();
        assert!(!hit.exact);
        assert_eq!(hit.key, "npm-bbb");
        // using the older one does not make it the newest
        let old = find(&s, "npm-aaa", &[], &p).unwrap();
        restore(&ctx(), &s, &old, &t.path().join("elsewhere"), None).unwrap();
        let hit = find(&s, "npm-zzz", &k(&["npm-"]), &p).unwrap();
        assert_eq!(hit.key, "npm-bbb");
        // the order of restore-keys, not recency, decides between prefixes
        let hit = find(&s, "x", &k(&["other-", "npm-"]), &p).unwrap();
        assert_eq!(hit.key, "other-ccc");
        assert!(find(&s, "x", &k(&["zzz"]), &p).is_none());
        assert!(find(&s, "x", &[], &p).is_none());
        // another set of paths is another version
        assert!(find(&s, "npm-aaa", &k(&["npm-"]), &lines(&["e"])).is_none());
    }

    #[test]
    fn another_repository_gets_nothing() {
        let t = tmp();
        let ws = t.path().join("ws");
        put(&ws, "d/f", "v1");
        let cache = t.path().join("cache");
        let a = settings(&cache, "repo-a-linux");
        let b = settings(&cache, "repo-b-linux");
        assert!(matches!(saved(&a, "k", &["d"], &ws), Save::Saved(_)));
        let p = lines(&["d"]);
        assert!(find(&a, "k", &[], &p).is_some());
        assert!(find(&b, "k", &lines(&["k"]), &p).is_none());
        // and it may save its own under the same key
        assert!(matches!(saved(&b, "k", &["d"], &ws), Save::Saved(_)));
        assert_eq!(bc::entries(&a.store.dir).len(), 2);
    }

    #[test]
    fn an_entry_is_immutable_and_comes_back_whole() {
        let t = tmp();
        let ws = t.path().join("ws");
        put(&ws, "d/f", "v1");
        put(&ws, "d/sub/g", "g");
        put(&ws, "one.txt", "o");
        let s = settings(&t.path().join("cache"), "r");
        assert!(matches!(
            saved(&s, "k", &["d", "one.txt"], &ws),
            Save::Saved(_)
        ));
        put(&ws, "d/f", "v2");
        assert_eq!(saved(&s, "k", &["d", "one.txt"], &ws), Save::Exists);
        // a restore merges over what is there and removes nothing
        std::fs::remove_file(ws.join("d/sub/g")).unwrap();
        std::fs::remove_file(ws.join("one.txt")).unwrap();
        put(&ws, "d/extra", "e");
        let p = lines(&["d", "one.txt"]);
        let hit = find(&s, "k", &[], &p).unwrap();
        assert_eq!(restore(&ctx(), &s, &hit, &ws, None).unwrap(), 2);
        assert_eq!(std::fs::read_to_string(ws.join("d/f")).unwrap(), "v1");
        assert_eq!(std::fs::read_to_string(ws.join("d/sub/g")).unwrap(), "g");
        assert_eq!(std::fs::read_to_string(ws.join("one.txt")).unwrap(), "o");
        assert!(ws.join("d/extra").exists());
    }

    #[test]
    fn an_exclusion_cuts_inside_a_directory_taken_whole() {
        let t = tmp();
        let ws = t.path().join("ws");
        put(&ws, "d/f", "keep");
        put(&ws, "d/sub/g", "cut");
        put(&ws, "d/deep/x/a.log", "cut");
        put(&ws, "d/deep/x/b.txt", "keep");
        let s = settings(&t.path().join("cache"), "r");
        let paths = ["d", "!d/sub", "!d/**/*.log"];
        assert!(matches!(saved(&s, "k", &paths, &ws), Save::Saved(_)));
        // the job's own files are untouched
        assert!(ws.join("d/sub/g").exists() && ws.join("d/deep/x/a.log").exists());
        let there = t.path().join("there");
        let hit = find(&s, "k", &[], &lines(&paths)).unwrap();
        restore(&ctx(), &s, &hit, &there, None).unwrap();
        assert!(there.join("d/f").exists() && there.join("d/deep/x/b.txt").exists());
        assert!(!there.join("d/sub").exists());
        assert!(!there.join("d/deep/x/a.log").exists());
    }

    #[test]
    fn restores_into_one_directory_overwrite_it_and_take_turns() {
        let t = tmp();
        let ws = t.path().join("ws");
        for i in 0..1500 {
            put(&ws, &format!("d/f{i}"), "cached");
        }
        let s = settings(&t.path().join("cache"), "r");
        assert!(matches!(saved(&s, "k", &["d"], &ws), Save::Saved(_)));
        let hit = find(&s, "k", &[], &lines(&["d"])).unwrap();
        let there = t.path().join("there");
        for i in 0..1500 {
            put(&there, &format!("d/f{i}"), "stale");
        }
        put(&there, "d/kept", "mine");
        // parallel jobs restoring one cache over files that are there
        let results: Vec<_> = std::thread::scope(|sc| {
            let hs: Vec<_> = (0..4)
                .map(|_| sc.spawn(|| restore(&ctx(), &s, &hit, &there, None)))
                .collect();
            hs.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert!(results.iter().all(|r| r.is_ok()), "{results:?}");
        let body = |rel: &str| std::fs::read_to_string(there.join(rel)).unwrap();
        assert!((0..1500).all(|i| body(&format!("d/f{i}")) == "cached"));
        assert_eq!(body("d/kept"), "mine");
    }

    #[test]
    fn a_save_with_nothing_to_save_or_a_refused_path_is_skipped() {
        let t = tmp();
        let ws = t.path().join("ws");
        std::fs::create_dir_all(&ws).unwrap();
        let s = settings(&t.path().join("cache"), "r");
        assert!(matches!(saved(&s, "k", &["nope"], &ws), Save::Skipped(_)));
        assert!(matches!(saved(&s, "k", &["/etc"], &ws), Save::Skipped(_)));
        assert!(bc::entries(&s.store.dir).is_empty());
    }

    #[test]
    fn the_least_recently_used_entry_goes_over_the_cap() {
        let t = tmp();
        let ws = t.path().join("ws");
        put(&ws, "d/f", &"x".repeat(4000));
        let ctx = ctx();
        let mut s = settings(&t.path().join("cache"), "r");
        // blocks are what is counted, and a directory takes none on APFS but a
        // block on ext4: size the cap from what the tree takes here, so one
        // entry fits and two do not on any filesystem
        let one = crate::reclaim::disk_usage(&ws.join("d"));
        s.store.max_bytes = one + one / 2;
        let p = lines(&["d"]);
        assert!(matches!(saved(&s, "one", &["d"], &ws), Save::Saved(_)));
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert!(matches!(saved(&s, "two", &["d"], &ws), Save::Saved(_)));
        let pruned = prune(&ctx, &s, "two", &p);
        assert_eq!(pruned.removed, 1);
        assert!(find(&s, "two", &[], &p).is_some());
        assert!(find(&s, "one", &[], &p).is_none());
    }

    #[test]
    fn settings_read_the_environment() {
        let c = |v: &[(&str, &str)]| {
            ExecContext::new(
                v.iter()
                    .map(|(a, b)| (a.to_string(), b.to_string()))
                    .collect(),
            )
        };
        let d = Path::new("/c");
        let s = Settings::from_ctx(&c(&[]), d, "x").unwrap();
        assert_eq!(s.store.dir, Path::new("/c/actions"));
        assert_eq!(s.store.max_bytes, 4 << 30);
        assert_eq!(s.store.generations, 2);
        let g = Settings::at(&c(&[("LOCAL_CI_ACTIONS_CACHE_GENERATIONS", "3")]), d, "x");
        assert_eq!(g.store.generations, 3);
        assert_eq!(s.scope, "x");
        assert!(Settings::from_ctx(&c(&[("LOCAL_CI_NO_ACTIONS_CACHE", "1")]), d, "x").is_none());
        assert!(
            Settings::from_ctx(&c(&[("LOCAL_CI_ACTIONS_CACHE_MAX_GB", "0")]), d, "x").is_none()
        );
        let s = Settings::from_ctx(&c(&[("LOCAL_CI_ACTIONS_CACHE_MAX_GB", "2")]), d, "x").unwrap();
        assert_eq!(s.store.max_bytes, 2 << 30);
    }

    #[test]
    fn a_key_family_keeps_its_newest_two_generations() {
        let t = tmp();
        let ws = t.path().join("ws");
        put(&ws, "d/f", "x");
        let ctx = ctx();
        let s = settings(&t.path().join("cache"), "r");
        let other = settings(&t.path().join("cache"), "other-repo");
        let p = lines(&["d"]);
        let h = |n: u8| format!("npm-Linux-{}", format!("{n:x}").repeat(16));
        for n in 1..=3 {
            assert!(matches!(saved(&s, &h(n), &["d"], &ws), Save::Saved(_)));
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert!(matches!(saved(&s, "tsc-main", &["d"], &ws), Save::Saved(_)));
        assert!(matches!(saved(&other, &h(1), &["d"], &ws), Save::Saved(_)));
        assert!(matches!(
            save(&ctx, &s, &h(1), &lines(&["d", "e"]), &ws, None, 0),
            Save::Saved(_)
        ));
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert!(matches!(saved(&s, &h(4), &["d"], &ws), Save::Saved(_)));
        let pruned = prune(&ctx, &s, &h(4), &p);
        assert_eq!(pruned.removed, 2);
        assert!(pruned.warnings.is_empty());
        assert!(find(&s, &h(4), &[], &p).is_some());
        assert!(find(&s, &h(3), &[], &p).is_some());
        assert!(find(&s, &h(2), &[], &p).is_none());
        assert!(find(&s, &h(1), &[], &p).is_none());
        // another family, another repository, another path list stay
        assert!(find(&s, "tsc-main", &[], &p).is_some());
        assert!(find(&other, &h(1), &[], &p).is_some());
        assert!(find(&s, &h(1), &[], &lines(&["d", "e"])).is_some());
    }
    fn piece(to: &Path) -> bc::Piece {
        bc::Piece {
            from: PathBuf::from("/from"),
            to: to.to_path_buf(),
            dir: true,
        }
    }

    /// Whether the locks for `pieces` are got within a moment while `held`
    /// holds those of another restore.
    fn waits(store: &Path, held: &[&Path], pieces: &[&Path]) -> bool {
        let first =
            restore_locks(store, &held.iter().map(|p| piece(p)).collect::<Vec<_>>()).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let waited = std::thread::scope(|sc| {
            sc.spawn(|| {
                let got =
                    restore_locks(store, &pieces.iter().map(|p| piece(p)).collect::<Vec<_>>());
                tx.send(got.is_ok()).unwrap();
            });
            let first_try = rx.recv_timeout(std::time::Duration::from_millis(300));
            drop(first);
            let blocked = first_try.is_err();
            if blocked {
                assert_eq!(
                    rx.recv_timeout(std::time::Duration::from_secs(20)),
                    Ok(true)
                );
            } else {
                assert_eq!(first_try, Ok(true));
            }
            blocked
        });
        waited
    }

    /// Restores into ever new places (one per attempt) do not leave a lock
    /// file each: the next one removes those of the restores that are over.
    #[test]
    fn the_lock_files_of_finished_restores_do_not_pile_up() {
        let t = tmp();
        let count = || {
            std::fs::read_dir(t.path())
                .unwrap()
                .filter(|e| {
                    let n = e.as_ref().unwrap().file_name();
                    n.to_str().is_some_and(|n| n.starts_with("restore-"))
                })
                .count()
        };
        for i in 0..20 {
            let to = PathBuf::from(format!("/ws/attempt-{i}/target"));
            drop(restore_locks(t.path(), &[piece(&to)]).unwrap());
        }
        // the destination and its three ancestors of the last one at most
        assert!(count() <= 4, "{} lock files", count());
        // a restore that is under way keeps its files
        let held = restore_locks(t.path(), &[piece(Path::new("/ws/held/target"))]).unwrap();
        drop(restore_locks(t.path(), &[piece(Path::new("/ws/other/target"))]).unwrap());
        assert!(count() >= held.len());
    }

    #[test]
    fn restores_into_different_directories_of_one_home_do_not_wait_for_each_other() {
        let t = tmp();
        let (npm, cargo) = (Path::new("/h/.npm"), Path::new("/h/.cargo"));
        assert!(!waits(t.path(), &[npm], &[cargo]));
        // nor a file and a directory beside it
        assert!(!waits(
            t.path(),
            &[npm],
            &[Path::new("/h/.cargo/registry/x")]
        ));
    }

    #[test]
    fn restores_into_one_place_or_one_inside_the_other_take_turns() {
        let t = tmp();
        let (npm, inner) = (Path::new("/h/.npm"), Path::new("/h/.npm/_cacache/f"));
        assert!(waits(t.path(), &[npm], &[npm]));
        assert!(waits(t.path(), &[npm], &[inner]));
        assert!(waits(t.path(), &[inner], &[npm]));
    }

    #[test]
    fn restores_that_take_several_places_in_opposite_orders_do_not_deadlock() {
        let t = tmp();
        let (x, y) = (Path::new("/h/x"), Path::new("/h/y"));
        std::thread::scope(|sc| {
            for flip in [false, true] {
                let store = t.path();
                sc.spawn(move || {
                    for _ in 0..50 {
                        let pieces = if flip {
                            [piece(y), piece(x)]
                        } else {
                            [piece(x), piece(y)]
                        };
                        drop(restore_locks(store, &pieces).unwrap());
                    }
                });
            }
        });
    }
}
