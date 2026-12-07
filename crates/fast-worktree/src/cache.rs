//! The dependency cache.
//!
//! An entry is a directory `<cache>/<repo>/<project>/<key>` holding one
//! installed `node_modules` (or, for a `[[clone]]` without a preset, its
//! `path`, under `<cache>/<repo>/<path>/<key>`). Next to it, `<key>.ok`
//! records that the tree was checked for absolute symlinks when it was
//! stored, so cloning it does not walk every file again, and `<key>.src`
//! the worktree it was made in, for `rewrite_paths`. These live outside the
//! entry so that they are never cloned into a worktree. They are written
//! before the entry is renamed into place, under a lock ([`STORE_LOCK`])
//! that a second run storing the same entry waits for, so that it finds
//! the entry there and leaves the first run's records alone.
//!
//! `<key>.size` records the disk space the entry took when it was stored,
//! so that the cap on the whole cache ([`Budget`]) is checked without
//! walking every entry; an entry without one (stored by an older version)
//! is measured once, by a sweep.
//!
//! An entry's modification time is its "last used": it is set when the
//! entry is stored and each time it is cloned.
//!
//! Besides the time to live, two caps keep the cache small ([`Budget`]):
//! the entries of one project for one runtime (the part of the key after
//! its first `-`) beyond the most recently used few, and, over the whole
//! cache, the least recently used entries past a total size. Neither takes
//! an entry used in the last [`IN_USE`].

use crate::{clone, paths, trash};
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Entries unused for this long are removed by `install` and by `cache
/// prune` without `--older-than`.
pub const TTL_DAYS: u64 = 7;

/// How many entries of one project for one runtime are kept by default:
/// the lockfiles of the main branch and of a branch, so that going back and
/// forth between them always finds its entry.
pub const MAX_GENERATIONS: usize = 2;

/// The default cap on the whole cache, in GiB.
pub const MAX_GIB: u64 = 6;

/// The variable that sets [`Budget::generations`] (`0`: no cap).
pub const GENERATIONS_VAR: &str = "FAST_WORKTREE_CACHE_MAX_GENERATIONS";

/// The variable that sets [`Budget::bytes`], in GiB, fractions allowed
/// (`0`: no cap).
pub const MAX_GB_VAR: &str = "FAST_WORKTREE_CACHE_MAX_GB";

/// An entry used (stored, or about to be cloned) this recently is never
/// taken by a cap: a run may be cloning it. Only the time to live removes
/// it, once it is that old.
pub const IN_USE: Duration = Duration::from_secs(600);

const MARKER_SUFFIX: &str = ".ok";
const SOURCE_SUFFIX: &str = ".src";
const SIZE_SUFFIX: &str = ".size";
const TMP_INFIX: &str = ".tmp-";

/// The caps on the cache besides the time to live. `0` is no cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budget {
    /// Entries kept for one project and one runtime, the most recently
    /// used first.
    pub generations: usize,
    /// The most disk space all entries together take, in bytes; past it,
    /// the least recently used go.
    pub bytes: u64,
}

impl Budget {
    pub const DEFAULT: Budget = Budget {
        generations: MAX_GENERATIONS,
        bytes: MAX_GIB << 30,
    };

    /// No cap: only the time to live.
    #[cfg(test)]
    pub const UNLIMITED: Budget = Budget {
        generations: 0,
        bytes: 0,
    };

    /// The budget that [`GENERATIONS_VAR`] and [`MAX_GB_VAR`] ask for (as
    /// the commands see them, [`crate::util::env_var`]), the default for
    /// either that is not set. A value that is not a number is said once,
    /// and its default is used.
    #[cfg(not(test))]
    pub fn from_env() -> Budget {
        use std::sync::atomic::AtomicBool;
        static REPORTED: AtomicBool = AtomicBool::new(false);
        let var = |k: &str| crate::util::env_var(k).map(|v| v.to_string_lossy().into_owned());
        let (budget, bad) = Budget::parse(var(GENERATIONS_VAR), var(MAX_GB_VAR));
        if let Some(name) = bad {
            if !REPORTED.swap(true, Ordering::Relaxed) {
                crate::util::errln!("fast-worktree: {name} is not a number; its default is used");
            }
        }
        budget
    }

    /// Unit tests never read the environment: the default.
    #[cfg(test)]
    pub fn from_env() -> Budget {
        Budget::DEFAULT
    }

    /// The budget from the values of [`GENERATIONS_VAR`] and [`MAX_GB_VAR`],
    /// and the name of one that is not a number (its default is used).
    fn parse(generations: Option<String>, gb: Option<String>) -> (Budget, Option<&'static str>) {
        let mut b = Budget::DEFAULT;
        let mut bad = None;
        let set = |v: &Option<String>| {
            v.as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string)
        };
        if let Some(v) = set(&generations) {
            match v.parse() {
                Ok(n) => b.generations = n,
                Err(_) => bad = Some(GENERATIONS_VAR),
            }
        }
        if let Some(v) = set(&gb) {
            match v.parse::<f64>() {
                Ok(g) if g.is_finite() && g >= 0.0 => {
                    b.bytes = (g * f64::from(1u32 << 30)) as u64;
                }
                _ => bad = Some(MAX_GB_VAR),
            }
        }
        (b, bad)
    }
}

/// The lock, in a project's directory of the cache, held from the check
/// that an entry is not there to its rename into place, and while records
/// without an entry are removed: so that no run writes or removes the
/// records of an entry that another run has just put there. Its name
/// starts with a dot and it is a file: never taken for an entry.
pub(crate) const STORE_LOCK: &str = ".store.lock";

/// An exclusive `flock` on the [`STORE_LOCK`] of `dir`, held while the
/// value lives. `None` when it cannot be taken (a file system without
/// locks), and then nothing waits.
///
/// The lock file is never unlinked, and so a project directory is never
/// removed while its repository is there: the versions before this one take
/// the lock on whatever file they opened, and one that waited on a file
/// that was unlinked meanwhile would hold "the lock" together with the
/// next run. It is one empty file for each project of a repository.
fn store_lock(dir: &Path) -> Option<fs::File> {
    crate::util::lock_path(&dir.join(STORE_LOCK), true, true)
        .ok()
        .flatten()
}

/// [`store_lock`] without waiting, for the sweeps: `Ok(None)` when a run
/// that stores an entry holds it, and then the sweep leaves that
/// directory's records for the next time. An error is a lock that cannot be
/// taken at all (a file system without locks), which nothing else holds
/// either.
fn try_store_lock(dir: &Path) -> std::io::Result<Option<fs::File>> {
    crate::util::lock_path(&dir.join(STORE_LOCK), false, false)
}

/// Where the "checked" marker of `entry` lives.
pub fn marker(entry: &Path) -> PathBuf {
    let mut s = entry.as_os_str().to_owned();
    s.push(MARKER_SUFFIX);
    PathBuf::from(s)
}

/// Whether `entry` was checked for absolute symlinks when it was stored.
pub fn is_checked(entry: &Path) -> bool {
    marker(entry).is_file()
}

/// Record that `entry` holds no absolute symlink.
pub fn mark_checked(entry: &Path) {
    let _ = fs::write(marker(entry), b"");
}

/// Where the record of the worktree `entry` was made in lives.
fn source_record(entry: &Path) -> PathBuf {
    let mut s = entry.as_os_str().to_owned();
    s.push(SOURCE_SUFFIX);
    PathBuf::from(s)
}

/// Record that `entry` was made in the worktree `root`.
pub fn record_source(entry: &Path, root: &Path) {
    use std::os::unix::ffi::OsStrExt;
    let _ = fs::write(source_record(entry), root.as_os_str().as_bytes());
}

/// The worktree `entry` was made in, when that was recorded.
pub fn source(entry: &Path) -> Option<PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    let bytes = fs::read(source_record(entry)).ok()?;
    (!bytes.is_empty()).then(|| PathBuf::from(std::ffi::OsStr::from_bytes(&bytes)))
}

/// Where the record of the size of `entry` lives.
fn size_record(entry: &Path) -> PathBuf {
    let mut s = entry.as_os_str().to_owned();
    s.push(SIZE_SUFFIX);
    PathBuf::from(s)
}

/// Record that `entry` takes `bytes` of disk space.
fn record_size(entry: &Path, bytes: u64) {
    let _ = fs::write(size_record(entry), bytes.to_string());
}

/// The disk space `entry` took when it was stored, when that was recorded
/// (and the record reads as a number).
pub fn size(entry: &Path) -> Option<u64> {
    fs::read_to_string(size_record(entry))
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// The disk space the tree at `path` takes: the blocks of everything in it,
/// symlinks not followed, a file with several links once. Clones share
/// their blocks with their source, so this is what the tree would free if
/// nothing else held them; it never counts less.
pub fn measure(path: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    let mut total = 0u64;
    let mut linked = HashSet::new();
    let mut todo = vec![path.to_path_buf()];
    while let Some(p) = todo.pop() {
        let Ok(meta) = p.symlink_metadata() else {
            continue;
        };
        if meta.nlink() > 1 && !meta.is_dir() && !linked.insert((meta.dev(), meta.ino())) {
            continue;
        }
        total = total.saturating_add(meta.blocks().saturating_mul(512));
        if meta.is_dir() {
            todo.extend(
                fs::read_dir(&p)
                    .into_iter()
                    .flatten()
                    .flatten()
                    .map(|e| e.path()),
            );
        }
    }
    total
}

/// A directory name that is an entry, not a marker, a half-made entry, or
/// a spare of the pool (which lives in `<repo>/pool`, where a project
/// directory named `pool` would keep its entries too).
fn is_entry_name(name: &str) -> bool {
    !name.ends_with(MARKER_SUFFIX)
        && !name.ends_with(SOURCE_SUFFIX)
        && !name.ends_with(SIZE_SUFFIX)
        && !name.contains(TMP_INFIX)
        && !name.starts_with('.')
        && !name.starts_with(crate::pool::SPARE_PREFIX)
}

/// Clone `node_modules` into the cache at `entry`, unless it is there
/// already. Built under a temporary name and renamed, so a concurrent run
/// never sees a half-made entry. `checked` says the tree was already found
/// free of absolute symlinks (or need not be); otherwise it is checked
/// here, once, and a tree that has one is not cached (it may point into its
/// worktree). `made_in` is the worktree it was made in.
pub fn store(
    node_modules: &Path,
    entry: &Path,
    checked: bool,
    made_in: &Path,
) -> Result<(), String> {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    if entry.exists() {
        return Ok(());
    }
    if !checked && clone::has_absolute_symlink(node_modules) {
        return Err("absolute symlink in node_modules".into());
    }
    let parent = entry.parent().ok_or("no parent")?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    let name = entry.file_name().ok_or("no name")?.to_string_lossy();
    let tmp = parent.join(format!(
        "{name}{TMP_INFIX}{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    // The copy has the modification time of what it was cloned from, which
    // may be old: a sweep judges a half-made entry by when its inode last
    // changed instead ([`plan`]), which is now.
    // (Tried again once: the directory may have been removed just now.)
    if clone::clone_dir(node_modules, &tmp).is_err() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        clone::clone_dir(node_modules, &tmp).map_err(|e| e.to_string())?;
    }
    let _ = fs::remove_dir_all(tmp.join(".cache"));
    touch(&tmp);
    // Measured before the lock, which only the rename needs.
    let bytes = measure(&tmp);
    let _lock = store_lock(parent);
    // The records first: an entry is never seen without them. Under the
    // lock, a run that comes second finds the entry here and writes none.
    if entry.exists() {
        let _ = trash::trash(&tmp);
        return Ok(());
    }
    mark_checked(entry);
    record_source(entry, made_in);
    record_size(entry, bytes);
    if fs::rename(&tmp, entry).is_err() {
        let _ = trash::trash(&tmp);
        forget_records(entry);
    }
    Ok(())
}

/// Remove the records of `entry` when there is no such entry: a rename
/// that did not happen.
fn forget_records(entry: &Path) {
    if !entry.exists() {
        let _ = fs::remove_file(marker(entry));
        let _ = fs::remove_file(source_record(entry));
        let _ = fs::remove_file(size_record(entry));
    }
}

/// Move the directory `dir` into the cache as `entry`, by rename, unless
/// there is an entry already. `made_in` is the worktree it comes from. An
/// error when it cannot be renamed there (another volume), in which case it
/// stays where it is.
///
/// Everything is done to it before the rename (the records next to the
/// entry, its size among them, its `.cache` removed, its time of last use), so that another
/// process that finds the entry finds it complete.
pub fn adopt(dir: &Path, entry: &Path, made_in: &Path) -> Result<bool, String> {
    if entry.exists() {
        return Ok(false);
    }
    let parent = entry.parent().ok_or("no parent")?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    let _ = fs::remove_dir_all(dir.join(".cache"));
    let bytes = measure(dir);
    let _lock = store_lock(parent);
    // As in `store`: another run may have put it there since.
    if entry.exists() {
        return Ok(false);
    }
    mark_checked(entry);
    record_source(entry, made_in);
    record_size(entry, bytes);
    touch(dir);
    if let Err(e) = fs::rename(dir, entry) {
        forget_records(entry);
        return Err(e.to_string());
    }
    Ok(true)
}

/// The most recently used entry in `project_dir` (one project of one
/// repository) for this Node version: the base for an incremental install
/// when no entry matches the lockfile. `except` (the entry that matches,
/// when it could not be used) is never chosen.
pub fn latest(project_dir: &Path, node_version: &str, except: &Path) -> Option<PathBuf> {
    let suffix = format!("-{}", node_version.trim());
    fs::read_dir(project_dir)
        .ok()?
        .flatten()
        .filter(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            is_entry_name(&n) && n.ends_with(&suffix) && e.path() != except && e.path().is_dir()
        })
        .filter_map(|e| Some((e.metadata().ok()?.modified().ok()?, e.path())))
        .max_by_key(|(t, _)| *t)
        .map(|(_, p)| p)
}

/// How old a half-made entry (`<key>.tmp-<pid>-<n>`) must be, with its
/// owner gone, before it is removed: a run that was killed while cloning
/// leaves a whole copy of `node_modules`.
pub const TMP_MIN_AGE: Duration = Duration::from_secs(600);

/// What [`prune`] does to the names in one project directory.
#[derive(Debug, Default, PartialEq, Eq)]
struct Plan {
    /// Entries not used for longer than the time to live.
    entries: Vec<String>,
    /// Entries beyond the generations kept for their runtime.
    surplus: Vec<String>,
    /// Half-made entries whose run is gone.
    half_made: Vec<String>,
}

/// One name in a project directory.
struct Item {
    name: String,
    is_dir: bool,
    /// Since it was last used (its modification time).
    age: Duration,
    /// Since it was made or last changed (its inode change time, which,
    /// unlike the modification time, a clone does not copy from its source
    /// and nothing can set to the past).
    made: Duration,
    /// Whether its `.ok` marker is there: an entry that this tool stored.
    marked: bool,
}

/// The pid in the name of a half-made entry, `<key>.tmp-<pid>-<n>`, where
/// `<key>` is a key as this tool names them.
fn tmp_owner(name: &str) -> Option<u32> {
    let (key, rest) = name.rsplit_once(TMP_INFIX)?;
    if !is_key_name(key) {
        return None;
    }
    let (pid, n) = rest.split_once('-')?;
    n.parse::<u64>().ok()?;
    pid.parse().ok()
}

/// How long ago the inode of `meta` last changed.
pub fn changed_ago(meta: &fs::Metadata, now: SystemTime) -> Duration {
    use std::os::unix::fs::MetadataExt;
    let changed = UNIX_EPOCH + Duration::new(meta.ctime().max(0) as u64, 0);
    now.duration_since(changed).unwrap_or_default()
}

/// Whether a process with this pid exists. A pid that cannot be one of ours
/// to ask about (0, 1, or beyond what `kill` takes) counts as alive: it is
/// never signalled, and what it owns is left alone.
pub fn pid_alive(pid: u32) -> bool {
    let Ok(pid) = i32::try_from(pid) else {
        return true;
    };
    if pid <= 1 {
        return true;
    }
    // SAFETY: signal 0 only checks that the process exists.
    let rc = unsafe { libc::kill(pid, 0) };
    rc == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// What to remove from a project directory holding `items`. Only names
/// that this tool makes are ever chosen: the cache root may be a directory
/// that holds other things.
///
/// An entry (a key, [`is_key_name`], with its `.ok` marker, which every
/// version has written with the entry) goes when it was not used for longer
/// than `ttl`. A half-made entry (`<key>.tmp-<pid>-<n>`) goes when its
/// owner is gone (`alive`) and it was made at least [`TMP_MIN_AGE`] ago, or
/// when it was made longer than `ttl` ago whatever its pid says (the pid
/// may have been reused). Its age is [`Item::made`], not the modification
/// time: that is copied from what it was cloned from, and would make the
/// entry that a live run is cloning right now look years old.
///
/// Of the entries left, those of one runtime (the part of the key after its
/// first `-`: the Node version, or the hash of the key commands' output)
/// beyond the `generations` most recently used are surplus, unless used in
/// the last [`IN_USE`]. `0` keeps them all.
fn plan(
    items: &[Item],
    ttl: Duration,
    generations: usize,
    tmp_min_age: Duration,
    alive: &dyn Fn(u32) -> bool,
) -> Plan {
    let mut p = Plan::default();
    let mut kept: BTreeMap<&str, Vec<&Item>> = BTreeMap::new();
    for i in items.iter().filter(|i| i.is_dir) {
        if i.name.contains(TMP_INFIX) {
            let Some(pid) = tmp_owner(&i.name) else {
                continue;
            };
            if i.made > ttl || (i.made >= tmp_min_age && !alive(pid)) {
                p.half_made.push(i.name.clone());
            }
        } else if is_key_name(&i.name) && i.marked {
            if i.age > ttl {
                p.entries.push(i.name.clone());
            } else if let Some((_, runtime)) = i.name.split_once('-') {
                kept.entry(runtime).or_default().push(i);
            }
        }
    }
    if generations > 0 {
        for mut group in kept.into_values() {
            group.sort_by_key(|i| i.age);
            p.surplus.extend(
                group
                    .into_iter()
                    .skip(generations)
                    .filter(|i| i.age >= IN_USE)
                    .map(|i| i.name.clone()),
            );
        }
    }
    p
}

/// Remove the entries in `project_dir` not used for longer than `ttl` and
/// those beyond the generations of [`Budget::from_env`], with their
/// records, records left without an entry, and the half-made entries of
/// runs that are gone ([`plan`]), with one deleter for all of them. Returns
/// the removed entries. The directory itself stays, with its [`STORE_LOCK`]
/// ([`store_lock`] says why).
pub fn prune(project_dir: &Path, ttl: Duration) -> Vec<PathBuf> {
    let mut moved = Vec::new();
    let generations = Budget::from_env().generations;
    let (removed, _) = prune_into(
        project_dir,
        ttl,
        generations,
        TMP_MIN_AGE,
        usize::MAX,
        &mut moved,
    );
    trash::spawn_rm_many(&moved);
    removed
}

/// How long ago `path` was last used (its modification time), looked at
/// again just before it is moved: a run may have cloned it since the plan.
fn unused_for(path: &Path, now: SystemTime) -> Option<Duration> {
    let m = fs::metadata(path).and_then(|m| m.modified()).ok()?;
    Some(now.duration_since(m).unwrap_or_default())
}

/// [`prune`] with `generations` kept for each runtime, with what it moves
/// into the trash added to `moved` and no deleter started; it stops moving
/// once `moved` holds `limit` paths. Returns the removed entries, and
/// whether nothing was left for the next time.
fn prune_into(
    project_dir: &Path,
    ttl: Duration,
    generations: usize,
    tmp_min_age: Duration,
    limit: usize,
    moved: &mut Vec<PathBuf>,
) -> (Vec<PathBuf>, bool) {
    let Ok(entries) = fs::read_dir(project_dir) else {
        return (Vec::new(), true);
    };
    let now = SystemTime::now();
    let mut records = Vec::new();
    let mut dirs = Vec::new();
    for e in entries.flatten() {
        let Ok(meta) = e.metadata() else { continue };
        let name = e.file_name().to_string_lossy().into_owned();
        if meta.is_dir() {
            dirs.push((name, meta));
        } else if let Some(key) = name
            .strip_suffix(MARKER_SUFFIX)
            .or_else(|| name.strip_suffix(SOURCE_SUFFIX))
            .or_else(|| name.strip_suffix(SIZE_SUFFIX))
        {
            // Only the records of a key: nothing else that ends so.
            if is_key_name(key) {
                records.push((e.path(), key.to_string()));
            }
        }
    }
    let marked = |key: &str| {
        let marker = format!("{key}{MARKER_SUFFIX}");
        records
            .iter()
            .any(|(p, _)| p.file_name().and_then(|n| n.to_str()) == Some(marker.as_str()))
    };
    let items: Vec<Item> = dirs
        .into_iter()
        .map(|(name, meta)| Item {
            is_dir: true,
            age: meta
                .modified()
                .ok()
                .and_then(|m| now.duration_since(m).ok())
                .unwrap_or_default(),
            made: changed_ago(&meta, now),
            marked: marked(&name),
            name,
        })
        .collect();
    let plan = plan(&items, ttl, generations, tmp_min_age, &pid_alive);
    let mut removed = Vec::new();
    let mut complete = true;
    // The surplus is taken under the store lock, without waiting: one that
    // a run holds leaves it for the next time.
    let mut held_lock = None;
    let surplus: &[String] = if plan.surplus.is_empty() {
        &[]
    } else {
        match try_store_lock(project_dir) {
            Ok(None) => {
                complete = false;
                &[]
            }
            held => {
                held_lock = held.ok().flatten();
                &plan.surplus
            }
        }
    };
    #[derive(PartialEq)]
    enum Why {
        Expired,
        Surplus,
        HalfMade,
    }
    for (name, why) in plan
        .entries
        .iter()
        .map(|n| (n, Why::Expired))
        .chain(surplus.iter().map(|n| (n, Why::Surplus)))
        .chain(plan.half_made.iter().map(|n| (n, Why::HalfMade)))
    {
        if moved.len() >= limit {
            complete = false;
            break;
        }
        let path = project_dir.join(name);
        // Looked at again: a run may have cloned it since.
        let still = match why {
            Why::Expired => unused_for(&path, SystemTime::now()).is_some_and(|d| d > ttl),
            Why::Surplus => unused_for(&path, SystemTime::now()).is_some_and(|d| d >= IN_USE),
            Why::HalfMade => true,
        };
        if !still {
            continue;
        }
        if let Ok(dest) = trash::move_aside(&path) {
            moved.push(dest);
            if why != Why::HalfMade {
                removed.push(path);
            }
        }
    }
    let orphans: Vec<&PathBuf> = records
        .iter()
        .filter(|(_, key)| !project_dir.join(key).is_dir())
        .map(|(p, _)| p)
        .collect();
    if !orphans.is_empty() {
        // Under the lock, so that the records a run has just written for
        // the entry it is about to rename into place are not taken; and
        // looked at again once it is held.
        // (A lock that cannot be taken at all is not waited for, as when
        // an entry is stored; only one that a run holds leaves work.)
        // (The one taken for the surplus is kept, not taken again: a child
        // that is being forked may hold a copy of it until it execs.)
        let lock = match held_lock.take() {
            Some(l) => Ok(Some(l)),
            None => try_store_lock(project_dir),
        };
        match lock {
            Ok(None) => complete = false,
            _lock => {
                for (p, key) in &records {
                    if !project_dir.join(key).is_dir() {
                        let _ = fs::remove_file(p);
                    }
                }
            }
        }
    }
    (removed, complete)
}

/// Set a directory's modification time to now: the cache's "last used".
pub fn touch(path: &Path) {
    use std::os::unix::ffi::OsStrExt;
    if let Ok(c) = std::ffi::CString::new(path.as_os_str().as_bytes()) {
        // SAFETY: a valid NUL-terminated path; a null `times` means "now".
        unsafe {
            libc::utimes(c.as_ptr(), std::ptr::null());
        }
    }
}

/// One cache entry, for `cache ls`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// `<name>-<hash>` of the repository's main checkout.
    pub repo: String,
    /// The project directory (`.` for the repository root).
    pub dir: String,
    /// `<lockfile sha256, 16 digits>-<node -v>`.
    pub key: String,
    pub path: PathBuf,
    pub last_used: SystemTime,
}

/// The directories in `p`, by name.
pub(crate) fn dirs(p: &Path) -> Vec<(String, PathBuf)> {
    fs::read_dir(p)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .map(|e| (e.file_name().to_string_lossy().into_owned(), e.path()))
        .collect()
}

/// Whether a directory in the cache root is a repository's, as
/// [`paths::repo_key`] names them: `<name>-<8 hex digits>`.
pub fn is_repo_name(name: &str) -> bool {
    name.rsplit_once('-').is_some_and(|(n, h)| {
        !n.is_empty() && h.len() == 8 && h.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}

/// Whether an entry's name is a key, as [`crate::ecosystem::npm::cache_key`]
/// makes them, `<16 hex digits>-<node -v>`, and a `[[clone]]` without a
/// preset, `<16 hex digits>-<8 hex digits>`.
fn is_key_name(name: &str) -> bool {
    is_entry_name(name)
        && name.split_once('-').is_some_and(|(h, v)| {
            h.len() == 16
                && h.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                && !v.is_empty()
        })
}

/// Every entry under the cache root `root`, sorted by repository, project
/// and key: what the sweeps take for an entry ([`plan`]), a key with its
/// `.ok` marker in a repository's directory. Directories of an older layout
/// ([`legacy`]) are left out, and so is whatever else is there. (Every
/// version from 0.3.0 on writes the marker before the entry is in place;
/// 0.2 wrote it right after, so only a run of 0.2 killed in between left
/// an entry without one.)
pub fn list(root: &Path) -> Vec<Entry> {
    let mut out = Vec::new();
    for (repo, repo_path) in dirs(root) {
        if !is_repo_name(&repo) {
            continue;
        }
        for (slug, project_path) in dirs(&repo_path) {
            for (key, path) in dirs(&project_path) {
                if !is_key_name(&key) || !is_checked(&path) {
                    continue;
                }
                let last_used = fs::metadata(&path)
                    .and_then(|m| m.modified())
                    .unwrap_or(UNIX_EPOCH);
                out.push(Entry {
                    repo: repo.clone(),
                    dir: paths::project_dir(&slug),
                    key,
                    path,
                    last_used,
                });
            }
        }
    }
    out.sort_by(|a, b| (&a.repo, &a.dir, &a.key).cmp(&(&b.repo, &b.dir, &b.key)));
    out
}

/// A directory in the cache root that no version since 0.2.0 reads: one
/// that a repository's cache had before its name got the hash of the main
/// checkout's path (and whose entries for the root project sat right in
/// it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Legacy {
    pub name: String,
    pub path: PathBuf,
    pub last_used: SystemTime,
}

/// The [`Legacy`] directories under the cache root `root`, by name.
pub fn legacy(root: &Path) -> Vec<Legacy> {
    let mut out: Vec<Legacy> = dirs(root)
        .into_iter()
        .filter(|(n, _)| n != "trash" && !n.starts_with('.') && !is_repo_name(n))
        .map(|(name, path)| Legacy {
            last_used: fs::metadata(&path)
                .and_then(|m| m.modified())
                .unwrap_or(UNIX_EPOCH),
            name,
            path,
        })
        .collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// Move every [`legacy`] directory under `root` to the trash. Returns the
/// ones moved.
pub fn prune_legacy(root: &Path) -> Vec<Legacy> {
    legacy(root)
        .into_iter()
        .filter(|l| trash::trash(&l.path).is_ok())
        .collect()
}

/// The directories of the repositories under `root`.
pub fn repo_dirs(root: &Path) -> Vec<PathBuf> {
    dirs(root)
        .into_iter()
        .filter(|(repo, _)| is_repo_name(repo))
        .map(|(_, p)| p)
        .collect()
}

/// Remove every entry under `root` not used for longer than `ttl`, and
/// what [`prune`] removes with them, in every project of every repository,
/// whether or not it is still installed. Returns the entries removed.
pub fn prune_all(root: &Path, ttl: Duration, budget: Budget) -> Vec<Entry> {
    let entries = list(root);
    let (removed, _) = prune_repos(&repo_dirs(root), ttl, budget, usize::MAX, usize::MAX);
    entries
        .into_iter()
        .filter(|e| removed.contains(&e.path))
        .collect()
}

/// [`prune`] for every project of the repositories whose directories are
/// `repos`, with the generations of `budget`, and then, over all of them,
/// its cap on the total size ([`shrink`]); moving at most `limit` things
/// into the trash and measuring at most `measure_limit` entries that have
/// no record of their size, with one deleter for all of them. Also removes
/// the fill locks in the repositories' directories that nothing holds and
/// that are [`TMP_MIN_AGE`] old (a run killed before it could remove its
/// own), so that a lock file is left for at most one sweep. Returns the
/// removed entries, and whether nothing was left for the next time. Nothing
/// here waits for a lock or runs git: the sweep of a command in one
/// repository calls it for all the others.
pub fn prune_repos(
    repos: &[PathBuf],
    ttl: Duration,
    budget: Budget,
    limit: usize,
    measure_limit: usize,
) -> (Vec<PathBuf>, bool) {
    let mut moved = Vec::new();
    let mut removed = Vec::new();
    let mut complete = true;
    for repo in repos {
        crate::ecosystem::sweep_fill_locks(repo, TMP_MIN_AGE);
    }
    for (_, project) in repos.iter().flat_map(|r| dirs(r)) {
        let (r, done) = prune_into(
            &project,
            ttl,
            budget.generations,
            TMP_MIN_AGE,
            limit,
            &mut moved,
        );
        removed.extend(r);
        complete &= done;
    }
    if budget.bytes > 0 {
        let (r, done) = shrink(repos, budget.bytes, limit, measure_limit, &mut moved);
        removed.extend(r);
        complete &= done;
    }
    trash::spawn_rm_many(&moved);
    (removed, complete)
}

/// Bring the entries of `repos` within `cap` bytes together, by moving the
/// least recently used into the trash (added to `moved`, at most `limit`
/// paths in it). The size of an entry is its record; one without (stored by
/// an older version) is measured and recorded, at most `measure_limit` of
/// them, the least recently used first, and the others count as nothing
/// meanwhile. An entry used in the last [`IN_USE`] is never taken; when the
/// store lock of the next entry's project is held by a run, it stops there
/// and leaves the rest for the next time. Returns the removed entries, and whether nothing was left for the
/// next time (a cap that only entries in use keep it over is not work
/// left).
fn shrink(
    repos: &[PathBuf],
    cap: u64,
    limit: usize,
    measure_limit: usize,
    moved: &mut Vec<PathBuf>,
) -> (Vec<PathBuf>, bool) {
    let now = SystemTime::now();
    let mut all: Vec<(Duration, PathBuf, Option<u64>)> = Vec::new();
    for (_, project) in repos.iter().flat_map(|r| dirs(r)) {
        for (key, path) in dirs(&project) {
            if !is_key_name(&key) || !is_checked(&path) {
                continue;
            }
            if let Some(age) = unused_for(&path, now) {
                let size = size(&path);
                all.push((age, path, size));
            }
        }
    }
    // The least recently used first.
    all.sort_by_key(|a| std::cmp::Reverse(a.0));
    let mut complete = true;
    for (measured, (_, path, size)) in all.iter_mut().filter(|(_, _, s)| s.is_none()).enumerate() {
        if measured >= measure_limit {
            complete = false;
            break;
        }
        let bytes = measure(path);
        // Under the lock, as the records of a stored entry are written, and
        // only while the entry is there; a busy lock: measured again next
        // time.
        if let Some(project) = path.parent() {
            let lock = try_store_lock(project);
            if matches!(lock, Ok(None)) {
                complete = false;
            } else if path.is_dir() {
                record_size(path, bytes);
            }
        }
        *size = Some(bytes);
    }
    let mut total: u64 = all.iter().filter_map(|(_, _, s)| *s).sum();
    let mut removed = Vec::new();
    for (age, path, size) in all {
        if total <= cap {
            break;
        }
        if age < IN_USE {
            // The rest were used more recently still.
            break;
        }
        if moved.len() >= limit {
            complete = false;
            break;
        }
        let Some(project) = path.parent() else {
            continue;
        };
        // A run holds its project's lock: the next walk goes on from here,
        // rather than take an entry used more recently instead.
        let _lock = match try_store_lock(project) {
            Ok(None) => {
                complete = false;
                break;
            }
            held => held.ok().flatten(),
        };
        // Looked at again: a run may have cloned it since.
        if unused_for(&path, SystemTime::now()).is_none_or(|d| d < IN_USE) {
            continue;
        }
        if let Ok(dest) = trash::move_aside(&path) {
            moved.push(dest);
            forget_records(&path);
            total = total.saturating_sub(size.unwrap_or(0));
            removed.push(path);
        }
    }
    (removed, complete)
}

/// `YYYY-MM-DD HH:MM` (UTC) of a time.
pub fn datetime(t: SystemTime) -> String {
    let secs = t
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let s = secs % 86_400;
    format!("{} {:02}:{:02}", date(t), s / 3_600, s % 3_600 / 60)
}

/// `YYYY-MM-DD` (UTC) of a time.
pub fn date(t: SystemTime) -> String {
    let days = t
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() / 86_400)
        .unwrap_or(0) as i64;
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markers_sit_next_to_the_entry() {
        assert_eq!(
            marker(Path::new("/c/r/app/0123456789abcdef-v20.13.1")),
            Path::new("/c/r/app/0123456789abcdef-v20.13.1.ok")
        );
        assert!(is_entry_name("0123456789abcdef-v20.13.1"));
        assert!(!is_entry_name("0123456789abcdef-v20.13.1.ok"));
        assert!(!is_entry_name("0123456789abcdef-v20.13.1.tmp-12-0"));
        assert!(!is_entry_name("wt-1793012885-1-0"), "a spare of the pool");
    }

    #[test]
    fn latest_is_the_most_recently_used_entry_of_that_node_version() {
        let t = tempfile::tempdir().unwrap();
        let p = t.path();
        for n in ["aaaa-v20", "bbbb-v20", "cccc-v22", "dddd-v20.tmp-1-0"] {
            fs::create_dir(p.join(n)).unwrap();
        }
        fs::write(p.join("eeee-v20"), "a file, not an entry").unwrap();
        std::thread::sleep(Duration::from_millis(20));
        touch(&p.join("aaaa-v20"));
        std::thread::sleep(Duration::from_millis(20));
        touch(&p.join("cccc-v22"));
        touch(&p.join("dddd-v20.tmp-1-0"));
        let none = Path::new("");
        assert_eq!(latest(p, "v20\n", none), Some(p.join("aaaa-v20")));
        assert_eq!(
            latest(p, "v20", &p.join("aaaa-v20")),
            Some(p.join("bbbb-v20"))
        );
        assert_eq!(latest(p, "v22", none), Some(p.join("cccc-v22")));
        assert_eq!(latest(p, "v2", none), None, "the whole version must match");
        assert_eq!(latest(&p.join("nope"), "v20", none), None);
    }

    #[test]
    fn prune_removes_old_entries_with_their_markers() {
        let t = tempfile::tempdir().unwrap();
        let cache = t.path().join("cache");
        let _root = paths::use_cache_root(&cache);
        let proj = cache.join("repo/app");
        let (old, new, gone) = (
            "aaaaaaaaaaaaaaaa-v20.1",
            "bbbbbbbbbbbbbbbb-v20.1",
            "cccccccccccccccc-v20.1",
        );
        // Not made by this tool: a key without its marker, and names that
        // are no key (the cache root may be shared with other things).
        let unmarked = "dddddddddddddddd-v20.1";
        let foreign = ["wt-1-1-0", "node_modules", "old-v20.1", "build.tmp-1-0"];
        for d in [old, new, unmarked].iter().chain(&foreign) {
            fs::create_dir_all(proj.join(d)).unwrap();
        }
        mark_checked(&proj.join(old));
        mark_checked(&proj.join(new));
        record_source(&proj.join(old), Path::new("/wt/a"));
        record_source(&proj.join(new), Path::new("/wt/b"));
        fs::write(proj.join(format!("{gone}.ok")), "").unwrap();
        fs::write(proj.join(format!("{gone}.src")), "/x").unwrap();
        for f in ["notes.src", "all.ok", "gone-v20.1.ok"] {
            fs::write(proj.join(f), "theirs").unwrap();
        }
        std::thread::sleep(Duration::from_millis(1100));
        touch(&proj.join(new));
        let removed = prune(&proj, Duration::from_secs(1));
        assert_eq!(removed, vec![proj.join(old)]);
        assert!(!proj.join(old).exists());
        assert!(!proj.join(format!("{old}.ok")).exists());
        assert!(!proj.join(format!("{gone}.ok")).exists(), "orphan marker");
        assert!(!proj.join(format!("{gone}.src")).exists(), "orphan record");
        assert!(!proj.join(format!("{old}.src")).exists());
        assert_eq!(source(&proj.join(new)), Some(PathBuf::from("/wt/b")));
        assert_eq!(source(&proj.join("none")), None);
        assert!(proj.join(new).exists());
        assert!(is_checked(&proj.join(new)));
        assert!(proj.join(unmarked).is_dir(), "no marker: not ours");
        for d in foreign {
            assert!(proj.join(d).is_dir(), "{d} is not an entry");
        }
        for f in ["notes.src", "all.ok", "gone-v20.1.ok"] {
            assert!(proj.join(f).is_file(), "{f} is not a record of a key");
        }
        // The directory and its lock stay: older versions lock that path.
        assert!(proj.join(STORE_LOCK).is_file());
    }

    #[test]
    fn list_reads_repo_project_and_key() {
        let t = tempfile::tempdir().unwrap();
        let root = t.path();
        // `prune_legacy` discards into the trash of the cache root: a root of
        // its own, so that it is not the user's.
        let own = tempfile::tempdir().unwrap();
        let _root = paths::use_cache_root(own.path());
        let k1 = "0123456789abcdef-v20";
        let k2 = "fedcba9876543210-v20";
        for p in [
            format!("app-1234abcd/_root/{k1}"),
            format!("app-1234abcd/packages__web/{k2}"),
            format!("app-1234abcd/packages__web/{k2}.tmp-1-0"),
            "app-1234abcd/pool/wt-1-1-0".to_string(),
            "trash/123-1-1-wt".to_string(),
            // An older layout: no hash in the repository's name, the root
            // project's entries right in it.
            format!("app/{k1}/some-package"),
            format!("app/web/{k2}"),
        ] {
            fs::create_dir_all(root.join(p)).unwrap();
        }
        mark_checked(&root.join("app-1234abcd/_root").join(k1));
        mark_checked(&root.join("app-1234abcd/packages__web").join(k2));
        // A directory named like a key that this tool did not store.
        fs::create_dir_all(root.join("app-1234abcd/_root/aaaaaaaaaaaaaaaa-v20")).unwrap();
        let got: Vec<(String, String, String)> = list(root)
            .into_iter()
            .map(|e| (e.repo, e.dir, e.key))
            .collect();
        assert_eq!(
            got,
            vec![
                ("app-1234abcd".into(), ".".into(), k1.into()),
                ("app-1234abcd".into(), "packages/web".into(), k2.into()),
            ]
        );
        let old: Vec<String> = legacy(root).into_iter().map(|l| l.name).collect();
        assert_eq!(old, vec!["app".to_string()]);
        assert_eq!(prune_legacy(root).len(), 1);
        assert!(!root.join("app").exists());
        assert!(root.join("app-1234abcd").exists());
    }

    #[test]
    fn adopt_moves_a_directory_in_unless_the_entry_exists() {
        let t = tempfile::tempdir().unwrap();
        let wt = t.path().join("wt");
        fs::create_dir_all(wt.join("Pods/.cache")).unwrap();
        fs::write(wt.join("Pods/Manifest.lock"), "m").unwrap();
        let entry = t.path().join("c/repo/Pods/0123456789abcdef-01234567");
        assert_eq!(adopt(&wt.join("Pods"), &entry, &wt), Ok(true));
        assert!(!wt.join("Pods").exists());
        assert!(entry.join("Manifest.lock").is_file());
        assert!(!entry.join(".cache").exists());
        assert!(is_checked(&entry));
        assert_eq!(source(&entry), Some(wt.clone()));
        fs::create_dir_all(wt.join("Pods")).unwrap();
        assert_eq!(adopt(&wt.join("Pods"), &entry, &wt), Ok(false));
        assert!(wt.join("Pods").is_dir(), "left where it is");
        // A rename that fails leaves no records behind.
        let other = t.path().join("c/repo/Pods/fedcba9876543210-01234567");
        assert!(adopt(&wt.join("none"), &other, &wt).is_err());
        assert!(!marker(&other).exists() && source(&other).is_none());
    }

    #[test]
    fn an_adopted_entry_is_never_seen_without_its_records() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        let t = tempfile::tempdir().unwrap();
        let entries: Vec<PathBuf> = (0..5)
            .map(|i| {
                t.path()
                    .join(format!("c/repo/Pods/012345678{i}abcdef-01234567"))
            })
            .collect();
        let done = Arc::new(AtomicBool::new(false));
        let seen_bare = Arc::new(AtomicBool::new(false));
        let watcher = {
            let (entries, done, seen_bare) = (entries.clone(), done.clone(), seen_bare.clone());
            std::thread::spawn(move || {
                while !done.load(Ordering::Relaxed) {
                    // Records read after the entry is seen: they must be
                    // there already.
                    for entry in &entries {
                        if entry.is_dir() && (source(entry).is_none() || !is_checked(entry)) {
                            seen_bare.store(true, Ordering::Relaxed);
                        }
                    }
                }
            })
        };
        for (round, entry) in entries.iter().enumerate() {
            let wt = t.path().join(format!("wt{round}"));
            // A large `.cache`, so that whatever happens after the rename
            // takes long enough to be seen.
            fs::create_dir_all(wt.join("Pods/.cache")).unwrap();
            for i in 0..1500 {
                fs::write(wt.join(format!("Pods/.cache/{i}")), "x").unwrap();
            }
            assert_eq!(adopt(&wt.join("Pods"), entry, &wt), Ok(true));
            assert_eq!(source(entry), Some(wt.clone()));
            assert!(!entry.join(".cache").exists());
        }
        done.store(true, Ordering::Relaxed);
        watcher.join().unwrap();
        assert!(
            !seen_bare.load(Ordering::Relaxed),
            "an entry was there without its records"
        );
    }

    /// `n` directories `<base>/wt<i>/Pods`, each holding `who` = `i`.
    fn contenders(base: &Path, n: usize) -> Vec<PathBuf> {
        (0..n)
            .map(|i| {
                let wt = base.join(format!("wt{i}"));
                fs::create_dir_all(wt.join("Pods")).unwrap();
                fs::write(wt.join("Pods/who"), i.to_string()).unwrap();
                wt
            })
            .collect()
    }

    /// Run `put(i)` in `n` threads at once.
    fn at_once(n: usize, put: impl Fn(usize) + Sync) {
        let start = std::sync::Barrier::new(n);
        let root = paths::test_root::get();
        std::thread::scope(|s| {
            for i in 0..n {
                let (start, put, root) = (&start, &put, &root);
                s.spawn(move || {
                    let _root = root.as_ref().map(paths::use_cache_root);
                    start.wait();
                    put(i);
                });
            }
        });
    }

    /// The worktree recorded for `entry` is the one its contents came from.
    #[track_caller]
    fn records_match(entry: &Path, wts: &[PathBuf]) {
        let who: usize = fs::read_to_string(entry.join("who"))
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(source(entry), Some(wts[who].clone()), "{}", entry.display());
        assert!(is_checked(entry));
    }

    #[test]
    fn the_records_of_an_entry_adopted_twice_at_once_are_the_winners() {
        let t = tempfile::tempdir().unwrap();
        for round in 0..40 {
            let base = t.path().join(format!("r{round}"));
            let wts = contenders(&base, 4);
            let entry = base.join("c/repo/Pods/0123456789abcdef-01234567");
            at_once(wts.len(), |i| {
                let _ = adopt(&wts[i].join("Pods"), &entry, &wts[i]);
            });
            records_match(&entry, &wts);
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn the_records_of_an_entry_stored_twice_at_once_are_the_winners() {
        let t = tempfile::tempdir().unwrap();
        // The runs that come second move their copies into the trash.
        let _root = paths::use_cache_root(t.path().join("cache"));
        for round in 0..40 {
            let base = t.path().join(format!("r{round}"));
            let wts = contenders(&base, 4);
            let entry = base.join("c/repo/Pods/0123456789abcdef-01234567");
            at_once(wts.len(), |i| {
                store(&wts[i].join("Pods"), &entry, true, &wts[i]).unwrap();
            });
            records_match(&entry, &wts);
        }
    }

    #[test]
    fn repository_and_key_names() {
        assert!(is_repo_name("app-1234abcd"));
        assert!(is_repo_name("my-app-0000ffff"));
        assert!(!is_repo_name("app"));
        assert!(!is_repo_name("my-app"));
        assert!(!is_repo_name("app-1234ABCD"));
        assert!(!is_repo_name("-1234abcd"));
        assert!(is_key_name("0123456789abcdef-v20.13.1"));
        assert!(!is_key_name("0123456789abcdef-v20.13.1.ok"));
        assert!(!is_key_name("ansi-colors"));
        assert!(!is_key_name("0123456789abcdef"));
        assert!(is_key_name("0123456789abcdef-01234567"));
        assert!(!is_key_name("0123456789abcdef-01234567.src"));
        assert!(!is_key_name("0123456789abcdef-v20.13.1.size"));
        assert!(!is_entry_name("0123456789abcdef-01234567.size"));
    }

    #[test]
    fn dates_are_utc_calendar_days() {
        let at = |s: u64| date(UNIX_EPOCH + Duration::from_secs(s));
        assert_eq!(at(0), "1970-01-01");
        assert_eq!(at(951_782_400), "2000-02-29");
        assert_eq!(at(1_793_010_441), "2026-10-26");
        assert_eq!(at(1_709_251_199), "2024-02-29");
        let dt = |s: u64| datetime(UNIX_EPOCH + Duration::from_secs(s));
        assert_eq!(dt(1_709_251_199), "2024-02-29 23:59");
        assert_eq!(dt(0), "1970-01-01 00:00");
    }

    /// An item used `age_secs` ago and made (or changed) `made_secs` ago.
    fn item(name: &str, is_dir: bool, age_secs: u64, made_secs: u64, marked: bool) -> Item {
        Item {
            name: name.to_string(),
            is_dir,
            age: Duration::from_secs(age_secs),
            made: Duration::from_secs(made_secs),
            marked,
        }
    }

    const KEY: &str = "0123456789abcdef-v20.13.1";

    #[test]
    fn plan_removes_an_entry_only_past_the_ttl() {
        let ttl = Duration::from_secs(1_000);
        let items = [
            item("aaaaaaaaaaaaaaaa-v20", true, 1_000, 0, true),
            item("bbbbbbbbbbbbbbbb-v20", true, 1_001, 0, true),
            item("cccccccccccccccc-v20", false, 5_000, 5_000, true),
            // Not made by this tool: no marker, or no key.
            item("dddddddddddddddd-v20", true, 5_000, 5_000, false),
            item("eeee-v20", true, 5_000, 5_000, true),
            item("node_modules", true, 5_000, 5_000, true),
            item("wt-1-1-0", true, 5_000, 5_000, true),
            item(".hidden", true, 5_000, 5_000, true),
        ];
        let p = plan(&items, ttl, 0, TMP_MIN_AGE, &|_| true);
        assert_eq!(p.entries, vec!["bbbbbbbbbbbbbbbb-v20".to_string()]);
        assert!(p.half_made.is_empty());
    }

    #[test]
    fn plan_removes_a_half_made_entry_when_its_owner_is_gone_and_it_is_old() {
        let ttl = Duration::from_secs(7 * 86_400);
        let min = TMP_MIN_AGE.as_secs();
        let dead = |_: u32| false;
        let alive = |_: u32| true;
        let name = format!("{KEY}.tmp-42-3");
        // Its modification time, copied from what it was cloned from, is
        // years old throughout: only when it was made counts.
        let removes = |made: u64, a: &dyn Fn(u32) -> bool| {
            let i = item(&name, true, 1_000 * 86_400, made, false);
            !plan(&[i], ttl, 0, TMP_MIN_AGE, a).half_made.is_empty()
        };
        assert!(!removes(min - 1, &dead), "too young");
        assert!(removes(min, &dead), "exactly the minimum age");
        assert!(!removes(min, &alive), "its owner is alive");
        assert!(
            !removes(0, &alive),
            "alive and just made, whatever its mtime"
        );
        assert!(!removes(7 * 86_400, &alive), "alive, at the ttl exactly");
        assert!(
            removes(7 * 86_400 + 1, &alive),
            "a reused pid cannot keep it"
        );
        // Names that are not ours are left alone.
        for n in [
            format!("{KEY}.tmp-x-3"),
            format!("{KEY}.tmp-42"),
            format!("{KEY}.tmp-42-x"),
            "build.tmp-42-3".to_string(),
        ] {
            let i = item(&n, true, u64::MAX / 4, u64::MAX / 4, false);
            assert!(plan(&[i], ttl, 0, TMP_MIN_AGE, &dead).half_made.is_empty());
        }
    }

    #[test]
    fn the_owner_of_a_half_made_entry_is_read_from_its_name() {
        assert_eq!(tmp_owner(&format!("{KEY}.tmp-123-4")), Some(123));
        assert_eq!(tmp_owner(&format!("{KEY}.tmp-1.tmp-77-0")), None);
        assert_eq!(tmp_owner("k-v20.tmp-123-4"), None, "not a key");
        assert_eq!(tmp_owner(KEY), None);
    }

    #[test]
    fn pids_that_are_not_ours_to_ask_about_count_as_alive() {
        assert!(pid_alive(0) && pid_alive(1) && pid_alive(u32::MAX));
        assert!(pid_alive(std::process::id()));
        assert!(!pid_alive(2_000_000_000));
    }

    /// Set the modification time of `path` to `secs` seconds ago (which
    /// makes its inode change time now).
    fn set_mtime_ago(path: &Path, secs: i64) {
        use std::os::unix::ffi::OsStrExt;
        let c = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: `time` with a null pointer only returns the time.
        let t = unsafe { libc::time(std::ptr::null_mut()) } - secs;
        let tv = libc::timeval {
            tv_sec: t,
            tv_usec: 0,
        };
        // SAFETY: a valid NUL-terminated path and two timevals.
        assert_eq!(unsafe { libc::utimes(c.as_ptr(), [tv, tv].as_ptr()) }, 0);
    }

    fn inode(path: &Path) -> u64 {
        use std::os::unix::fs::MetadataExt;
        fs::metadata(path).unwrap().ino()
    }

    #[test]
    fn a_half_made_entry_is_kept_while_young_or_owned_and_deleted_after() {
        let t = tempfile::tempdir().unwrap();
        let _root = paths::use_cache_root(t.path().join("cache"));
        let proj = t.path().join("cache/repo-0123abcd/app");
        let dead = proj.join(format!("{KEY}.tmp-2000000000-0"));
        let live = proj.join(format!("{KEY}.tmp-{}-1", std::process::id()));
        for d in [&dead, &live] {
            fs::create_dir_all(d.join("pkg")).unwrap();
            // As a clone leaves it: the modification time of its source.
            set_mtime_ago(d, 400 * 86_400);
        }
        fs::write(proj.join(STORE_LOCK), "").unwrap();
        let lock = inode(&proj.join(STORE_LOCK));
        let ttl = Duration::from_secs(7 * 86_400);
        let run = |min_age: Duration| {
            let mut moved = Vec::new();
            let (removed, complete) = prune_into(&proj, ttl, 0, min_age, usize::MAX, &mut moved);
            assert!(removed.is_empty() && complete, "no entry among them");
            moved.len()
        };
        // Made just now: both stay, however old their modification times.
        assert_eq!(run(TMP_MIN_AGE), 0);
        assert!(dead.is_dir() && live.is_dir());
        // Past the minimum age (a second here, for the test): the one whose
        // owner is gone is deleted, the one of a live process stays.
        std::thread::sleep(Duration::from_millis(2_100));
        assert_eq!(run(Duration::from_secs(1)), 1);
        assert!(
            !dead.exists(),
            "the half-made entry of a dead run is deleted"
        );
        assert!(live.is_dir(), "a live run's is kept");
        // The directory and its lock file stay, the same file.
        assert_eq!(inode(&proj.join(STORE_LOCK)), lock);
    }

    #[test]
    fn prune_stops_at_its_limit_and_says_that_work_is_left() {
        let t = tempfile::tempdir().unwrap();
        let _root = paths::use_cache_root(t.path().join("cache"));
        let repo = t.path().join("cache/repo-0123abcd");
        let keys: Vec<String> = (0..5).map(|i| format!("{i:016x}-v20")).collect();
        for k in &keys {
            let e = repo.join("app").join(k);
            fs::create_dir_all(&e).unwrap();
            mark_checked(&e);
            set_mtime_ago(&e, 30 * 86_400);
        }
        let ttl = Duration::from_secs(7 * 86_400);
        let left = || {
            keys.iter()
                .filter(|k| repo.join("app").join(k).exists())
                .count()
        };
        let (removed, complete) = prune_repos(
            std::slice::from_ref(&repo),
            ttl,
            Budget::UNLIMITED,
            2,
            usize::MAX,
        );
        assert_eq!((removed.len(), complete, left()), (2, false, 3));
        let (removed, complete) = prune_repos(
            std::slice::from_ref(&repo),
            ttl,
            Budget::UNLIMITED,
            100,
            usize::MAX,
        );
        assert_eq!((removed.len(), complete, left()), (3, true, 0));
        // Their records went with them.
        assert_eq!(fs::read_dir(repo.join("app")).unwrap().count(), 1);
        assert!(repo.join("app").join(STORE_LOCK).is_file());
    }

    #[test]
    fn records_are_left_for_the_next_sweep_while_a_run_holds_the_store_lock() {
        let t = tempfile::tempdir().unwrap();
        let proj = t.path().join("repo-0123abcd/app");
        fs::create_dir_all(&proj).unwrap();
        let orphan = proj.join(format!("{KEY}.ok"));
        fs::write(&orphan, "").unwrap();
        let held = store_lock(&proj).expect("the lock");
        let start = std::time::Instant::now();
        let mut moved = Vec::new();
        let ttl = Duration::from_secs(1);
        let (_, complete) = prune_into(&proj, ttl, 0, TMP_MIN_AGE, usize::MAX, &mut moved);
        assert!(start.elapsed() < Duration::from_secs(2), "it did not wait");
        assert!(!complete && orphan.is_file());
        drop(held);
        // (A child that another test is forking may hold a copy of the
        // descriptor until it execs.)
        let until = std::time::Instant::now() + Duration::from_secs(5);
        while orphan.exists() && std::time::Instant::now() < until {
            prune_into(&proj, ttl, 0, TMP_MIN_AGE, usize::MAX, &mut moved);
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!orphan.exists());
    }

    #[test]
    fn a_store_lock_that_cannot_be_taken_at_all_is_not_work_left_for_ever() {
        let t = tempfile::tempdir().unwrap();
        let proj = t.path().join("repo-0123abcd/app");
        // Where the lock file would be there is a directory: no lock.
        fs::create_dir_all(proj.join(STORE_LOCK)).unwrap();
        let orphan = proj.join(format!("{KEY}.ok"));
        fs::write(&orphan, "").unwrap();
        let mut moved = Vec::new();
        let ttl = Duration::from_secs(1);
        let (_, complete) = prune_into(&proj, ttl, 0, TMP_MIN_AGE, usize::MAX, &mut moved);
        assert!(complete, "or every command would walk the cache again");
        assert!(!orphan.exists());
    }

    #[test]
    fn the_budget_comes_from_its_variables() {
        let s = |v: &str| Some(v.to_string());
        assert_eq!(
            Budget::DEFAULT,
            Budget {
                generations: 2,
                bytes: 6 << 30
            }
        );
        assert_eq!(Budget::parse(None, None), (Budget::DEFAULT, None));
        assert_eq!(
            Budget::parse(s("5"), s("0.5")),
            (
                Budget {
                    generations: 5,
                    bytes: 1 << 29
                },
                None
            )
        );
        assert_eq!(
            Budget::parse(s("0"), s("0")),
            (Budget::UNLIMITED, None),
            "0 is no cap"
        );
        assert_eq!(
            Budget::parse(s(" "), s("")),
            (Budget::DEFAULT, None),
            "empty: the default"
        );
        assert_eq!(
            Budget::parse(s("two"), None),
            (Budget::DEFAULT, Some(GENERATIONS_VAR))
        );
        assert_eq!(
            Budget::parse(None, s("-1")),
            (Budget::DEFAULT, Some(MAX_GB_VAR))
        );
        let (b, bad) = Budget::parse(s("3"), s("NaN"));
        assert_eq!(
            (b.generations, b.bytes, bad),
            (3, 6 << 30, Some(MAX_GB_VAR))
        );
    }

    #[test]
    fn plan_keeps_the_last_generations_of_each_runtime() {
        let ttl = Duration::from_secs(7 * 86_400);
        let idle = IN_USE.as_secs();
        let items = [
            item("aaaaaaaaaaaaaaaa-v20", true, idle + 10, 0, true),
            item("bbbbbbbbbbbbbbbb-v20", true, idle + 20, 0, true),
            item("cccccccccccccccc-v20", true, idle + 30, 0, true),
            // Past the time to live: an expired entry, not a generation.
            item("dddddddddddddddd-v20", true, 8 * 86_400, 0, true),
            item("eeeeeeeeeeeeeeee-v22", true, idle + 40, 0, true),
            item("ffffffffffffffff-01234567", true, idle + 50, 0, true),
            item("0000000000000000-01234567", true, idle + 60, 0, true),
            // Not made by this tool.
            item("1111111111111111-01234567", true, idle + 70, 0, false),
        ];
        let p = plan(&items, ttl, 2, TMP_MIN_AGE, &|_| true);
        assert_eq!(p.entries, vec!["dddddddddddddddd-v20"]);
        assert_eq!(p.surplus, vec!["cccccccccccccccc-v20"]);
        let p = plan(&items, ttl, 1, TMP_MIN_AGE, &|_| true);
        assert_eq!(
            p.surplus,
            vec![
                "0000000000000000-01234567",
                "bbbbbbbbbbbbbbbb-v20",
                "cccccccccccccccc-v20"
            ]
        );
        assert!(plan(&items, ttl, 0, TMP_MIN_AGE, &|_| true)
            .surplus
            .is_empty());
        // Entries used in the last `IN_USE` stay beyond the cap.
        let young = [
            item("aaaaaaaaaaaaaaaa-v20", true, 1, 0, true),
            item("bbbbbbbbbbbbbbbb-v20", true, 2, 0, true),
            item("cccccccccccccccc-v20", true, idle - 1, 0, true),
            item("dddddddddddddddd-v20", true, idle, 0, true),
        ];
        let p = plan(&young, ttl, 1, TMP_MIN_AGE, &|_| true);
        assert_eq!(p.surplus, vec!["dddddddddddddddd-v20"]);
    }

    /// An entry of `proj` as `store` leaves it, used `ago` seconds ago,
    /// with a record of its size when there is one.
    fn stored(proj: &Path, key: &str, ago: i64, bytes: Option<u64>) -> PathBuf {
        let e = proj.join(key);
        fs::create_dir_all(e.join("pkg")).unwrap();
        fs::write(e.join("pkg/index.js"), "x".repeat(10_000)).unwrap();
        mark_checked(&e);
        record_source(&e, Path::new("/wt"));
        if let Some(b) = bytes {
            record_size(&e, b);
        }
        set_mtime_ago(&e, ago);
        e
    }

    /// Call `f` until it says that nothing was left, for at most 5
    /// seconds: a child that another test is forking may hold a copy of a
    /// store lock this test took before, until it execs.
    #[track_caller]
    fn retry(mut f: impl FnMut() -> bool) {
        let until = std::time::Instant::now() + Duration::from_secs(5);
        while !f() {
            assert!(std::time::Instant::now() < until, "work was still left");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    const HOUR: i64 = 3_600;
    const WEEK: Duration = Duration::from_secs(7 * 86_400);

    #[test]
    fn prune_takes_the_generations_beyond_the_cap_with_their_records() {
        let t = tempfile::tempdir().unwrap();
        let _root = paths::use_cache_root(t.path().join("cache"));
        let proj = t.path().join("cache/repo-0123abcd/app");
        let newest = stored(&proj, "aaaaaaaaaaaaaaaa-v20", HOUR, Some(1));
        let older = stored(&proj, "bbbbbbbbbbbbbbbb-v20", 2 * HOUR, Some(1));
        let oldest = stored(&proj, "cccccccccccccccc-v20", 3 * HOUR, Some(1));
        let other = stored(&proj, "dddddddddddddddd-v22", 4 * HOUR, Some(1));
        // The default budget: two generations.
        assert_eq!(prune(&proj, WEEK), vec![oldest.clone()]);
        assert!(!oldest.exists());
        assert!(!marker(&oldest).exists() && source(&oldest).is_none());
        assert_eq!(size(&oldest), None, "its size record went with it");
        for e in [&newest, &older, &other] {
            assert!(e.is_dir() && is_checked(e) && size(e) == Some(1));
        }
    }

    #[test]
    fn the_surplus_waits_while_a_run_holds_the_store_lock() {
        let t = tempfile::tempdir().unwrap();
        let _root = paths::use_cache_root(t.path().join("cache"));
        let proj = t.path().join("cache/repo-0123abcd/app");
        stored(&proj, "aaaaaaaaaaaaaaaa-v20", HOUR, None);
        let oldest = stored(&proj, "bbbbbbbbbbbbbbbb-v20", 2 * HOUR, None);
        let held = store_lock(&proj).expect("the lock");
        let mut moved = Vec::new();
        let (removed, complete) = prune_into(&proj, WEEK, 1, TMP_MIN_AGE, usize::MAX, &mut moved);
        assert!(removed.is_empty() && !complete && oldest.is_dir());
        drop(held);
        // (A child that another test is forking may hold a copy of the
        // descriptor until it execs.)
        let until = std::time::Instant::now() + Duration::from_secs(5);
        while oldest.exists() && std::time::Instant::now() < until {
            prune_into(&proj, WEEK, 1, TMP_MIN_AGE, usize::MAX, &mut moved);
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!oldest.exists());
    }

    #[test]
    fn the_least_recently_used_entries_go_past_the_size_cap() {
        let t = tempfile::tempdir().unwrap();
        let _root = paths::use_cache_root(t.path().join("cache"));
        let one = t.path().join("cache/one-0123abcd");
        let two = t.path().join("cache/two-4567cdef");
        let a = stored(
            &one.join("app"),
            "aaaaaaaaaaaaaaaa-v20",
            5 * HOUR,
            Some(100),
        );
        let b = stored(
            &two.join("web"),
            "bbbbbbbbbbbbbbbb-v20",
            4 * HOUR,
            Some(100),
        );
        let c = stored(
            &one.join("app"),
            "cccccccccccccccc-v22",
            3 * HOUR,
            Some(100),
        );
        // In use, and alone over the cap.
        let d = stored(&two.join("web"), "dddddddddddddddd-v22", 60, Some(1_000));
        let repos = [one, two];
        let mut moved = Vec::new();
        let (removed, complete) = shrink(&repos, 1_150, usize::MAX, usize::MAX, &mut moved);
        assert_eq!(removed, vec![a.clone(), b.clone()]);
        assert!(complete);
        assert!(!a.exists() && !b.exists());
        assert!(!marker(&a).exists() && size(&a).is_none() && source(&a).is_none());
        assert!(c.is_dir() && d.is_dir());
        // What keeps it over the cap is in use: it stays, and that is not
        // work left for the next walk.
        let mut removed = Vec::new();
        retry(|| {
            let (r, complete) = shrink(&repos, 500, usize::MAX, usize::MAX, &mut moved);
            removed.extend(r);
            complete
        });
        assert_eq!(removed, vec![c.clone()]);
        assert!(d.is_dir());
        // No cap at all through `prune_repos`.
        let (removed, _) = prune_repos(&repos, WEEK, Budget::UNLIMITED, usize::MAX, 0);
        assert!(removed.is_empty() && d.is_dir());
    }

    #[test]
    fn the_size_cap_stops_at_its_limit_and_at_a_locked_project() {
        let t = tempfile::tempdir().unwrap();
        let _root = paths::use_cache_root(t.path().join("cache"));
        let repo = t.path().join("cache/repo-0123abcd");
        let a = stored(
            &repo.join("app"),
            "aaaaaaaaaaaaaaaa-v20",
            3 * HOUR,
            Some(100),
        );
        let b = stored(
            &repo.join("web"),
            "bbbbbbbbbbbbbbbb-v20",
            2 * HOUR,
            Some(100),
        );
        let c = stored(&repo.join("web"), "cccccccccccccccc-v22", HOUR, Some(100));
        let repos = [repo.clone()];
        let held = store_lock(&repo.join("app")).expect("the lock");
        let (removed, complete) = shrink(&repos, 0, usize::MAX, usize::MAX, &mut Vec::new());
        assert!(
            removed.is_empty(),
            "nothing used more recently goes instead of the locked one"
        );
        assert!(!complete);
        assert!(a.is_dir() && b.is_dir() && c.is_dir());
        drop(held);
        // At most `limit` moved, the least recently used first.
        let mut removed = Vec::new();
        retry(|| {
            let (r, complete) = shrink(&repos, 0, 1, usize::MAX, &mut Vec::new());
            assert!(!complete, "work is left past the limit");
            removed.extend(r);
            !removed.is_empty()
        });
        assert_eq!(removed, vec![a.clone()]);
        assert!(b.is_dir() && c.is_dir());
        retry(|| shrink(&repos, 150, usize::MAX, usize::MAX, &mut Vec::new()).1);
        assert!(!b.exists() && c.is_dir(), "within the cap once b is gone");
    }

    #[test]
    fn entries_without_a_size_record_are_measured_a_few_at_a_time() {
        let t = tempfile::tempdir().unwrap();
        let _root = paths::use_cache_root(t.path().join("cache"));
        let repo = t.path().join("cache/repo-0123abcd");
        // As an older version stored them: no `.size`.
        let a = stored(&repo.join("app"), "aaaaaaaaaaaaaaaa-v20", 3 * HOUR, None);
        let b = stored(&repo.join("app"), "bbbbbbbbbbbbbbbb-v22", 2 * HOUR, None);
        let repos = [repo];
        let mut moved = Vec::new();
        let (removed, complete) = shrink(&repos, 1 << 40, usize::MAX, 1, &mut moved);
        assert!(removed.is_empty());
        assert!(!complete, "one is left to measure");
        assert!(
            size(&a).is_some_and(|s| s >= 10_000),
            "the least recently used first"
        );
        assert_eq!(size(&a), Some(measure(&a)));
        assert_eq!(size(&b), None);
        retry(|| shrink(&repos, 1 << 40, usize::MAX, 1, &mut moved).1);
        assert_eq!(size(&b), Some(measure(&b)));
        // An unreadable record is measured again.
        fs::write(size_record(&b), "garbage").unwrap();
        assert_eq!(size(&b), None);
        retry(|| shrink(&repos, 1 << 40, usize::MAX, 1, &mut moved).1);
        assert_eq!(size(&b), Some(measure(&b)));
        assert!(moved.is_empty());
    }

    #[test]
    fn adopt_records_the_size() {
        let t = tempfile::tempdir().unwrap();
        let wt = t.path().join("wt");
        fs::create_dir_all(wt.join("Pods")).unwrap();
        fs::write(wt.join("Pods/Manifest.lock"), "m".repeat(50_000)).unwrap();
        let entry = t.path().join("c/repo/Pods/0123456789abcdef-01234567");
        assert_eq!(adopt(&wt.join("Pods"), &entry, &wt), Ok(true));
        assert!(size(&entry).is_some_and(|s| s >= 50_000));
        assert_eq!(size(&entry), Some(measure(&entry)));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn store_records_the_size() {
        let t = tempfile::tempdir().unwrap();
        let _root = paths::use_cache_root(t.path().join("cache"));
        let nm = t.path().join("wt/node_modules");
        fs::create_dir_all(nm.join("pkg")).unwrap();
        fs::write(nm.join("pkg/index.js"), "x".repeat(50_000)).unwrap();
        let entry = t
            .path()
            .join("cache/repo-0123abcd/app/0123456789abcdef-v20.1");
        store(&nm, &entry, true, &t.path().join("wt")).unwrap();
        assert!(size(&entry).is_some_and(|s| s >= 50_000));
        assert_eq!(size(&entry), Some(measure(&entry)));
    }

    #[test]
    fn measure_counts_a_linked_file_once_and_follows_no_symlink() {
        let t = tempfile::tempdir().unwrap();
        let big = t.path().join("big");
        fs::write(&big, vec![7u8; 1 << 20]).unwrap();
        let tree = t.path().join("tree");
        fs::create_dir(&tree).unwrap();
        std::os::unix::fs::symlink(&big, tree.join("link")).unwrap();
        assert!(measure(&tree) < 1 << 20, "a symlink is not followed");
        fs::hard_link(&big, tree.join("a")).unwrap();
        fs::hard_link(&big, tree.join("b")).unwrap();
        let m = measure(&tree);
        assert!((1 << 20..2 << 20).contains(&m), "{m}: once for two links");
        assert_eq!(measure(&t.path().join("none")), 0);
    }
}
