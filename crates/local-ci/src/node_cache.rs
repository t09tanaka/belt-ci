//! A cache of the `node_modules` that an install step makes, shared by the
//! runs of a machine.
//!
//! Every job runs in a worktree of its own, so every job would run its
//! `npm ci` (or `pnpm`, `yarn` or `bun` install of the lock file) again, and
//! `npm ci` deletes `node_modules` first. An entry of this cache is the
//! `node_modules` an install step left when it passed (and those of the
//! workspace members it installed). The next install with the same key gets
//! a copy-on-write clone of it and the step is not run.
//!
//! The cache stands in only for a step that is one plain install command
//! (see [`pure::parse_install_command`]), in a directory with the lock file
//! and without `node_modules`, whose lifecycle scripts (of the package and
//! of its members) write nothing outside `node_modules` that a later step
//! needs (see [`pure::lifecycle`]). Anything else runs as it is. `npm ci`
//! may also find the `node_modules` the preparation of the workspace put
//! there (see [`prepared`]), as long as no step before it changed it: `npm
//! ci` empties it before it installs, so a restore puts the entry in its
//! place.
//!
//! When `prisma generate` may write outside `node_modules` (a generator of
//! its own, a configuration file), the install is watched down to the
//! content of the files: one that it wrote again with what it held is
//! noted in the entry, and the entry is restored only where those files
//! hold the same (see [`pure::rewrites`]). Anything else it changed there
//! keeps the install from being saved.
//!
//! The key holds the directory, the command, `node -v` and `<pm> -v` as the
//! step finds them on its `PATH` (after a setup step put its node there), the
//! lock files, the manifests and the configuration files of the package and
//! its members, the `package.json` of a package above whose script a
//! lifecycle script runs, what `patch-package` and `prisma generate` read,
//! and the variables that change an install ([`pure::install_env`]) or that
//! the lifecycle scripts read. The cache keeps the newest two generations of
//! one scope (see [`pure::scope_of`]).
//!
//! The entries are those of [`crate::build_cache`]'s kind, in `<cache
//! dir>/node_modules/<key>/`: `tree/<dir>/node_modules` for each directory
//! named in `.local-ci-node-dirs`, made, locked, listed, pruned and removed
//! as the build cache does it, with a cap of their own.
//!
//! Nothing here may fail a job: a probe, a restore or a save that cannot be
//! done is reported, and the step runs as it would without the cache.

pub mod pure;

use crate::build_cache::{self as bc, Piece, Restore, Save, Settings};
use crate::context::ExecContext;
use pure::{KeyInputs, Pm};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};
use std::sync::{Condvar, Mutex};
use std::time::Instant;

/// Directory name (of the cache directory) the entries live in.
pub const DIR: &str = "node_modules";

/// The file in an entry that lists the directories (relative to the step's
/// directory) whose `node_modules` it holds.
const DIRS: &str = ".local-ci-node-dirs";

/// The file in an entry that holds the files outside `node_modules` the
/// install wrote again with what they held (path relative to the workspace
/// to the SHA-256 of the content): a restore is only for a workspace whose
/// files hold the same.
const REWRITES: &str = ".local-ci-node-rewrites";

/// The largest file whose content [`outside`] reads; a larger one is known
/// by its size and time only.
const CONTENT_CAP: u64 = 16 << 20;

/// The settings for a cache directory, from the environment of `ctx`:
/// `LOCAL_CI_NO_NODE_CACHE` or `LOCAL_CI_NO_BUILD_CACHE` (anything but empty
/// or `0`) turns the cache off (`None`), as `disabled` does;
/// `LOCAL_CI_NODE_CACHE_MAX_GB` sets the cap (default 8; `0` turns it off),
/// `LOCAL_CI_NODE_CACHE_COPY_LIMIT_MB` the most that is copied where cloning
/// is not available (default 512), `LOCAL_CI_NODE_CACHE_PROBE_TIMEOUT_SECS`
/// bounds `node -v` and `<pm> -v` (default 20) and
/// `LOCAL_CI_NODE_CACHE_GENERATIONS` is how many generations of one scope
/// are kept (default 2; `0` keeps them all).
pub fn settings(ctx: &ExecContext, cache_dir: &Path, disabled: bool) -> Option<Settings> {
    let off = |name: &str| ctx.var(name).is_some_and(bc::truthy);
    if disabled || off("LOCAL_CI_NO_NODE_CACHE") || off("LOCAL_CI_NO_BUILD_CACHE") {
        return None;
    }
    Some(settings_at(ctx, cache_dir)).filter(|s| s.max_bytes > 0)
}

/// The settings whether or not the cache is turned off: for looking at the
/// entries and removing them.
pub fn settings_at(ctx: &ExecContext, cache_dir: &Path) -> Settings {
    Settings::named(ctx, cache_dir, DIR, "LOCAL_CI_NODE_CACHE")
}

/// What the cache makes of a step before it runs.
#[derive(Debug)]
pub enum Before {
    /// not an install the cache is for: the step runs as it is
    NotApplicable,
    /// an install the cache cannot stand in for, and why: the step runs as it is
    Off(String),
    /// the key of the install
    Ready(Box<Ready>),
}

/// An install the cache stands in for.
#[derive(Debug, Clone)]
pub struct Ready {
    pub key: String,
    pub inputs: KeyInputs,
    /// the directories (relative to the step's, "" for it) whose
    /// `node_modules` the install makes: the package and its members
    pub packages: Vec<String>,
    /// what was in the workspace outside `node_modules` before the install
    /// ran (see [`watch`])
    pub before: Option<BTreeMap<String, String>>,
    /// the `node_modules` of the step's directory is there, as the
    /// preparation of the workspace left it: a restore replaces it
    pub replaces: bool,
    /// the install may write outside `node_modules` (prisma): it is watched
    /// down to the content of the files, and the `node_modules` of the
    /// other directories are looked into too
    pub precise: bool,
}

impl Ready {
    /// The first 12 characters of the key.
    pub fn short(&self) -> &str {
        &self.key[..12]
    }

    /// How [`outside`] reads the workspace `ws` for this install.
    fn scan(&self, content: bool) -> Scan {
        Scan {
            own: self.precise.then(|| {
                self.packages
                    .iter()
                    .filter_map(|rel| norm(&join(&join(&self.inputs.workdir, rel), "node_modules")))
                    .collect()
            }),
            content: content && self.precise,
        }
    }
}

/// `rel` (relative, with `/`) with no `.` and no empty part; `None` when it
/// goes up or starts at the root.
fn norm(rel: &str) -> Option<String> {
    let mut parts = Vec::new();
    for c in Path::new(rel).components() {
        match c {
            Component::Normal(p) => parts.push(p.to_string_lossy().into_owned()),
            Component::CurDir => {}
            _ => return None,
        }
    }
    Some(parts.join("/"))
}

/// The directory `up` levels above `rel` (relative to the workspace), when
/// that is in the workspace.
fn up_from(rel: &str, up: usize) -> Option<String> {
    let rel = norm(rel)?;
    let mut parts: Vec<&str> = rel.split('/').filter(|p| !p.is_empty()).collect();
    parts.truncate(parts.len().checked_sub(up)?);
    Some(parts.join("/"))
}

/// `to` (a relative path with `/`) taken from the directory `from`
/// (relative to the workspace), when it stays in the workspace.
fn resolve(from: &str, to: &str) -> Option<String> {
    if to.starts_with(['/', '~']) {
        return None;
    }
    let mut parts: Vec<String> = norm(from)?
        .split('/')
        .filter(|p| !p.is_empty())
        .map(String::from)
        .collect();
    for p in to.split('/') {
        match p {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            p => parts.push(p.to_string()),
        }
    }
    Some(parts.join("/"))
}

/// The SHA-256 of the file at `p`, when there is one (a file that cannot be
/// read gets a digest no content has).
fn file_digest(p: &Path) -> Option<String> {
    std::fs::symlink_metadata(p).ok()?;
    Some(
        std::fs::read(p)
            .map(|b| bc::hex(&Sha256::digest(&b)))
            .unwrap_or_else(|e| format!("unreadable:{}", e.kind())),
    )
}

/// The digest of what is at `p` (a file, or a directory with every file and
/// link under it, by relative path), when there is something.
fn tree_digest(p: &Path) -> Option<String> {
    let meta = std::fs::symlink_metadata(p).ok()?;
    if !meta.is_dir() {
        return file_digest(p);
    }
    let mut lines = Vec::new();
    let mut todo = vec![PathBuf::new()];
    while let Some(rel) = todo.pop() {
        for e in std::fs::read_dir(p.join(&rel))
            .into_iter()
            .flatten()
            .flatten()
        {
            let r = rel.join(e.file_name());
            let at = p.join(&r);
            let what = match e.file_type() {
                Ok(t) if t.is_dir() => {
                    todo.push(r);
                    continue;
                }
                Ok(t) if t.is_symlink() => format!(
                    "link:{}",
                    std::fs::read_link(&at).unwrap_or_default().display()
                ),
                _ => file_digest(&at).unwrap_or_default(),
            };
            lines.push(format!("{}\0{what}", r.display()));
        }
    }
    lines.sort();
    Some(bc::hex(&Sha256::digest(lines.join("\n").as_bytes())))
}

/// `rel` and `name` as one relative path.
fn join(rel: &str, name: &str) -> String {
    if rel.is_empty() {
        name.to_string()
    } else {
        format!("{rel}/{name}")
    }
}

/// The directories under `dir` (relative to it, "" for it) with a
/// `package.json`, not looking inside `node_modules` or `.git`, sorted. Every
/// package counts, not only the members a workspace pattern names: a package
/// too many makes a miss now and then, a member too few a stale restore.
fn package_dirs(dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut todo = vec![String::new()];
    while let Some(rel) = todo.pop() {
        let at = dir.join(&rel);
        if at.join("package.json").is_file() {
            found.push(rel.clone());
        }
        for e in std::fs::read_dir(&at).into_iter().flatten().flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if e.file_type().is_ok_and(|t| t.is_dir()) && name != "node_modules" && name != ".git" {
                todo.push(join(&rel, &name));
            }
        }
    }
    found.sort();
    found
}

/// What the lifecycle scripts of a package add to the key, when skipping
/// them keeps all they do.
#[derive(Debug, Default, PartialEq)]
struct Scripts {
    /// the variables they read
    vars: BTreeSet<String>,
    /// the `package.json` of the packages above whose scripts they run
    /// (relative to the package, with its digest)
    manifests: Vec<(String, String)>,
    /// what `prisma generate` reads besides [`pure::POSTINSTALL_INPUTS`]
    /// (relative to the package, with its digest)
    postinstall: Vec<(String, String)>,
    /// `prisma generate` may write outside `node_modules` (see [`Ready::precise`])
    precise: bool,
}

/// What the lifecycle scripts of the package in `<ws>/<pkg>` (its
/// `package.json` is `text`) add to the key; `Err` with the reason when
/// skipping the install could lose what they do.
fn scripts(ws: &Path, pkg: &str, text: &str) -> Result<Scripts, String> {
    let l = pure::lifecycle(text)?;
    let mut out = Scripts {
        vars: l.vars,
        ..Scripts::default()
    };
    for p in &l.parents {
        let label = format!("{}package.json", "../".repeat(p.up));
        let above = up_from(pkg, p.up)
            .ok_or_else(|| format!("its scripts run `npm run {}` above the workspace", p.script))?;
        let parent = std::fs::read_to_string(ws.join(&above).join("package.json"))
            .map_err(|e| format!("{label}: {e}"))?;
        let vars =
            pure::parent_script(&parent, &p.script).map_err(|why| format!("{label}: {why}"))?;
        out.vars.extend(vars);
        out.manifests
            .push((label, bc::hex(&Sha256::digest(parent.as_bytes()))));
    }
    if l.prisma {
        prisma(ws, pkg, text, &mut out)?;
    }
    Ok(out)
}

/// The prisma schemas (`*.prisma`) under `<root>/<rel>`, not looking inside
/// `node_modules` or `.git`, relative to `root`, sorted.
fn prisma_files(root: &Path, rel: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut todo = vec![rel.to_string()];
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(root.join(&d))
            .into_iter()
            .flatten()
            .flatten()
        {
            let name = e.file_name().to_string_lossy().into_owned();
            match e.file_type() {
                Ok(t) if t.is_dir() && name != "node_modules" && name != ".git" => {
                    todo.push(join(&d, &name));
                }
                Ok(t) if t.is_file() && name.ends_with(".prisma") => found.push(join(&d, &name)),
                _ => {}
            }
        }
    }
    found.sort();
    found
}

/// What `prisma generate`, run by the lifecycle scripts of the package in
/// `<ws>/<pkg>` (its `package.json` is `text`), adds to `out`; `Err` with
/// the reason when the cache cannot stand in for it. Its configuration file
/// may only name schemas in the package (see [`pure::prisma_config_unsafe`]),
/// and then the file and every schema of the package are in the key. A
/// generator other than the default client must be a package with an
/// output in the workspace, outside any `node_modules` but the package's
/// own: what is there before the install is in the key, and what the
/// install writes there is watched (see [`Ready::precise`]).
fn prisma(ws: &Path, pkg: &str, text: &str, out: &mut Scripts) -> Result<(), String> {
    if pure::prisma_configured(text) {
        return Err("prisma is configured in package.json".into());
    }
    let at = ws.join(pkg);
    let schemas = match pure::PRISMA_CONFIGS.iter().find(|c| at.join(c).exists()) {
        Some(c) => {
            let config = std::fs::read_to_string(at.join(c)).map_err(|e| format!("{c}: {e}"))?;
            if let Some(why) = pure::prisma_config_unsafe(&config) {
                return Err(format!("{c} {why}"));
            }
            out.postinstall
                .push((c.to_string(), bc::hex(&Sha256::digest(config.as_bytes()))));
            out.precise = true;
            let all = prisma_files(&at, "");
            for f in &all {
                out.postinstall
                    .push((f.clone(), file_digest(&at.join(f)).unwrap_or_default()));
            }
            all
        }
        None => {
            let mut v: Vec<String> = Some("schema.prisma".to_string())
                .filter(|f| at.join(f).is_file())
                .into_iter()
                .collect();
            v.extend(prisma_files(&at, "prisma"));
            v
        }
    };
    let mut read = false;
    for f in &schemas {
        let Ok(schema) = std::fs::read_to_string(at.join(f)) else {
            continue;
        };
        read = true;
        for g in pure::prisma_generators(&schema).map_err(|why| format!("{f}: {why}"))? {
            if g.is_default_client() {
                continue;
            }
            out.precise = true;
            if let Some(why) = pure::generator_unsafe(&g) {
                return Err(format!("{f}: {why}"));
            }
            let from = Path::new(&join(pkg, f))
                .parent()
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_default();
            let Some(o) = g.output.as_deref() else {
                return Err(format!(
                    "{f}: the prisma generator {:?} has no output: where it writes cannot be told",
                    g.provider.as_deref().unwrap_or_default()
                ));
            };
            let Some(to) = resolve(&from, o) else {
                return Err(format!(
                    "{f}: the prisma generator writes to {o:?}, outside the workspace"
                ));
            };
            let own = join(pkg, "node_modules");
            if to == own || to.starts_with(&format!("{own}/")) {
                // saved with the install's own node_modules
                continue;
            }
            if to.split('/').any(|p| p == "node_modules") {
                return Err(format!(
                    "{f}: the prisma generator writes to {o:?}, into another node_modules"
                ));
            }
            // what is there before the install is in the key: a file it
            // leaves as it was is the same at the next hit
            out.postinstall.push((
                format!("{f} -> {o}"),
                tree_digest(&ws.join(&to)).unwrap_or_default(),
            ));
        }
    }
    if !read {
        return Err("no prisma schema found for `prisma generate`".into());
    }
    Ok(())
}

/// How [`outside`] reads a workspace.
#[derive(Debug, Default)]
struct Scan {
    /// The `node_modules` (relative to the workspace) not looked into;
    /// `None` for every `node_modules`.
    own: Option<BTreeSet<String>>,
    /// Read the content of the files (up to [`CONTENT_CAP`]) outside every
    /// `node_modules` too.
    content: bool,
}

/// What is in the workspace `ws` outside `node_modules` (those of `scan`),
/// `.git` and `.husky` (husky's own hooks): each file by relative path with
/// its size and time (and [`pure::CONTENT`] and the SHA-256 of its content,
/// when `scan` reads it), each link with its target. The directories are
/// read by several threads once there are enough of them to share out.
fn outside(ws: &Path, scan: &Scan) -> BTreeMap<String, String> {
    /// directories to have in hand before more than one thread is worth it
    const SPREAD_AT: usize = 16;
    let mut m = BTreeMap::new();
    let mut todo = vec![PathBuf::new()];
    while todo.len() < SPREAD_AT {
        let Some(rel) = todo.pop() else {
            return m;
        };
        scan_dir(ws, scan, &rel, &mut m, &mut todo);
    }
    let threads = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .clamp(1, 8);
    // the directories not read yet, and how many threads are reading one
    let shared = (Mutex::new((todo, 0usize)), Condvar::new());
    let parts: Vec<BTreeMap<String, String>> = std::thread::scope(|sc| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                sc.spawn(|| {
                    let (lock, cv) = &shared;
                    let mut mine = BTreeMap::new();
                    let mut found = Vec::new();
                    loop {
                        let rel = {
                            let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
                            loop {
                                if let Some(rel) = g.0.pop() {
                                    g.1 += 1;
                                    break Some(rel);
                                }
                                if g.1 == 0 {
                                    break None;
                                }
                                g = cv.wait(g).unwrap_or_else(|e| e.into_inner());
                            }
                        };
                        let Some(rel) = rel else {
                            cv.notify_all();
                            return mine;
                        };
                        scan_dir(ws, scan, &rel, &mut mine, &mut found);
                        let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
                        g.0.append(&mut found);
                        g.1 -= 1;
                        cv.notify_all();
                    }
                })
            })
            .collect();
        workers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    for p in parts {
        m.extend(p);
    }
    m
}

/// Record what is in the directory `rel` of `ws` into `m`, and the
/// directories in it that are looked into (relative to `ws`) into `dirs`.
fn scan_dir(
    ws: &Path,
    scan: &Scan,
    rel: &Path,
    m: &mut BTreeMap<String, String>,
    dirs: &mut Vec<PathBuf>,
) {
    let in_node_modules = rel.components().any(|c| c.as_os_str() == "node_modules");
    for e in std::fs::read_dir(ws.join(rel))
        .into_iter()
        .flatten()
        .flatten()
    {
        let name = e.file_name();
        let r = rel.join(&name);
        let what = match e.file_type() {
            Ok(t) if t.is_dir() => {
                let skip = match name.to_str() {
                    Some(".git" | ".husky") => true,
                    Some("node_modules") => scan
                        .own
                        .as_ref()
                        .is_none_or(|own| own.contains(r.to_string_lossy().as_ref())),
                    _ => false,
                };
                if !skip {
                    dirs.push(r);
                }
                continue;
            }
            Ok(t) if t.is_symlink() => format!(
                "link:{}",
                std::fs::read_link(ws.join(&r))
                    .unwrap_or_default()
                    .display()
            ),
            _ => match e.metadata() {
                Ok(md) => {
                    let state = format!("{}:{:?}", md.len(), md.modified().ok());
                    let content = (scan.content && !in_node_modules && md.len() <= CONTENT_CAP)
                        .then(|| std::fs::read(ws.join(&r)).ok())
                        .flatten();
                    match content {
                        Some(b) => {
                            format!("{state}{}{}", pure::CONTENT, bc::hex(&Sha256::digest(&b)))
                        }
                        None => state,
                    }
                }
                Err(_) => String::new(),
            },
        };
        m.insert(r.to_string_lossy().into_owned(), what);
    }
}

/// Note what is in the workspace `ws` outside `node_modules` before the
/// install of `r` runs: an install that changes any of it is not saved (a
/// restore would not do what it did there), but for a file it writes again
/// with what it held, when the content is read (see [`Ready::precise`]).
pub fn watch(r: &mut Ready, ws: &Path) {
    r.before = Some(outside(ws, &r.scan(true)));
}

/// What tells the `node_modules` directory at `p` from one put there again,
/// or one whose top changed: the device, inode, modification and change
/// times of the directory and of each entry in it and in its scopes
/// (`@scope/*`), as a digest. A step that removes it and puts another,
/// restores into it, or installs, adds or removes a package changes this; a
/// write deep inside a package that leaves the package's directory as it
/// was does not. `None` when it is not a directory.
pub fn fingerprint(p: &Path) -> Option<String> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::symlink_metadata(p).ok()?;
    if !m.is_dir() {
        return None;
    }
    let stamp = |m: &std::fs::Metadata| {
        format!(
            "{}:{}:{}.{}:{}.{}",
            m.dev(),
            m.ino(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec()
        )
    };
    let mut lines = vec![stamp(&m)];
    let mut todo = vec![PathBuf::new()];
    while let Some(rel) = todo.pop() {
        for e in std::fs::read_dir(p.join(&rel))
            .into_iter()
            .flatten()
            .flatten()
        {
            let r = rel.join(e.file_name());
            let Ok(em) = std::fs::symlink_metadata(p.join(&r)) else {
                continue;
            };
            if rel.as_os_str().is_empty()
                && em.is_dir()
                && e.file_name().to_string_lossy().starts_with('@')
            {
                todo.push(r.clone());
            }
            lines.push(format!("{}\0{}", r.display(), stamp(&em)));
        }
    }
    lines.sort();
    Some(bc::hex(&Sha256::digest(lines.join("\n").as_bytes())))
}

/// The `node_modules` directories the preparation of the workspace `ws` put
/// there, out of what it declared (`unverified`, see
/// [`crate::source_execute::PinnedWorkspace::unverified_paths`]): relative
/// path to [`fingerprint`]. Taken before any step runs, so that `npm ci`
/// can tell later that no step changed it (see [`prepare`]).
pub fn prepared(ws: &Path, unverified: &[crate::source::RelPath]) -> BTreeMap<String, String> {
    unverified
        .iter()
        .filter_map(|r| {
            let p = r.to_path();
            if p.file_name()? != "node_modules" {
                return None;
            }
            let rel = norm(&p.to_string_lossy())?;
            Some((rel, fingerprint(&ws.join(&p))?))
        })
        .collect()
}

/// What the cache makes of the step that runs `script` in `<ws>/<workdir>`
/// with `env` (the last `PATH` in it finds node and the manager). The values
/// of `env` that hold a path of `places` hold its name in the key.
///
/// `prepared` is what [`prepared`] found in `ws` before its first step (empty
/// where there was no preparation). A `node_modules` in the directory stops
/// the cache, unless the install is `npm ci`, which empties it, and it is
/// one of those, as it was found then: a restore replaces it. Not when a
/// package under it has a `node_modules` too (`npm ci` empties only those of
/// its workspaces, and a restore could not tell which).
#[allow(clippy::too_many_arguments)]
pub fn prepare(
    ctx: &ExecContext,
    s: &Settings,
    ws: &Path,
    workdir: &str,
    script: &str,
    env: &[(String, String)],
    places: &[(&str, &str)],
    prepared: &BTreeMap<String, String>,
) -> Before {
    let Some(install) = pure::parse_install_command(script) else {
        return Before::NotApplicable;
    };
    let dir = ws.join(workdir);
    if !install.pm.lockfiles().iter().any(|l| dir.join(l).is_file()) {
        return Before::NotApplicable;
    }
    let nm = dir.join("node_modules");
    let replaces = std::fs::symlink_metadata(&nm).is_ok();
    if replaces {
        // the preparation's node_modules, as it was before the first step
        let Some(was) = norm(&join(workdir, "node_modules")).and_then(|rel| prepared.get(&rel))
        else {
            return Before::NotApplicable;
        };
        if install.pm != Pm::Npm {
            return Before::Off("only `npm ci` replaces the prepared node_modules".into());
        }
        if fingerprint(&nm).as_ref() != Some(was) {
            return Before::Off("a step changed the prepared node_modules".into());
        }
    }
    let Ok(root) = std::fs::read_to_string(dir.join("package.json")) else {
        return Before::NotApplicable;
    };
    let packages = if pure::declares_workspaces(&root) || dir.join("pnpm-workspace.yaml").is_file()
    {
        package_dirs(&dir)
    } else {
        vec![String::new()]
    };
    if let Some(rel) = packages.iter().find(|rel| {
        replaces
            && !rel.is_empty()
            && std::fs::symlink_metadata(dir.join(rel).join("node_modules")).is_ok()
    }) {
        return Before::Off(format!(
            "{} is there besides the prepared node_modules",
            join(rel, "node_modules")
        ));
    }
    let mut manifests = Vec::new();
    let mut postinstall = Vec::new();
    let mut reads = BTreeSet::new();
    let mut precise = false;
    for rel in &packages {
        let at = dir.join(rel);
        let name = join(rel, "package.json");
        let text = match std::fs::read_to_string(at.join("package.json")) {
            Ok(t) => t,
            Err(e) => return Before::Off(format!("{name}: {e}")),
        };
        if let Some(why) = pure::local_dependency(&text) {
            return Before::Off(format!("{name}: {why}"));
        }
        let read = |f: &str| std::fs::read_to_string(at.join(f)).unwrap_or_default();
        if let Some(why) = pure::local_config(&read("pnpm-workspace.yaml"), &read(".npmrc")) {
            return Before::Off(why);
        }
        if !install.ignores_scripts() {
            if at.join("binding.gyp").exists() {
                return Before::Off(format!(
                    "{}: the install builds it",
                    join(rel, "binding.gyp")
                ));
            }
            let Some(pkg) = norm(&join(workdir, rel)) else {
                return Before::NotApplicable;
            };
            match scripts(ws, &pkg, &text) {
                Ok(sc) => {
                    reads.extend(sc.vars);
                    precise |= sc.precise;
                    manifests.extend(sc.manifests.into_iter().map(|(f, d)| (join(rel, &f), d)));
                    postinstall.extend(sc.postinstall.into_iter().map(|(f, d)| (join(rel, &f), d)));
                }
                Err(why) => return Before::Off(format!("{name}: {why}")),
            }
        }
        manifests.push((name, bc::hex(&Sha256::digest(text.as_bytes()))));
        for f in pure::CONFIG_FILES {
            if let Some(d) = file_digest(&at.join(f)) {
                manifests.push((join(rel, f), d));
            }
        }
        for f in pure::POSTINSTALL_INPUTS {
            if let Some(d) = tree_digest(&at.join(f)) {
                postinstall.push((join(rel, f), d));
            }
        }
    }
    // the configuration files of the directories above, which the managers read too
    let mut up = String::new();
    let mut at = Path::new(workdir);
    while let Some(parent) = at.parent() {
        up.push_str("../");
        for f in [".npmrc", ".yarnrc", ".yarnrc.yml"] {
            if let Some(d) = file_digest(&ws.join(parent).join(f)) {
                manifests.push((format!("{up}{f}"), d));
            }
        }
        at = parent;
    }
    let path = env
        .iter()
        .rev()
        .find(|(k, _)| k == "PATH")
        .map_or("", |(_, v)| v.as_str());
    let deadline = Instant::now() + s.probe_timeout;
    let version = |prog: &str, args: &[&str]| {
        bc::probe(ctx, &dir, path, prog, args, &[], deadline, s.probe_timeout)
    };
    // the version, the architecture (Rosetta's is not the machine's) and the
    // ABI of native addons
    let node = match version(
        "node",
        &[
            "-p",
            "process.version + ' ' + process.arch + ' abi' + process.versions.modules",
        ],
    ) {
        Ok(v) => v,
        // bun runs without node
        Err(_) if install.pm == Pm::Bun => String::new(),
        Err(why) => return Before::Off(why),
    };
    let pm_version = match version(install.pm.program(), &["-v"]) {
        Ok(v) => v,
        Err(why) => return Before::Off(why),
    };
    if install.pm == Pm::Yarn && pure::yarn_berry(&pm_version) {
        return Before::Off(format!(
            "yarn {pm_version} keeps its install state outside node_modules"
        ));
    }
    let inputs = KeyInputs {
        repo: s.repo.clone(),
        os_arch: bc::os_arch(),
        workdir: workdir.to_string(),
        command: install.command(),
        node,
        pm_version,
        locks: pure::LOCKFILES
            .iter()
            .filter_map(|l| Some((l.to_string(), file_digest(&dir.join(l))?)))
            .collect(),
        manifests,
        postinstall,
        // what the scripts read comes from the step, else from the run's
        // own environment, which the step's processes start from
        env: pure::install_env(
            reads
                .iter()
                .filter_map(|n| Some((n.as_str(), ctx.var(n)?)))
                .chain(env.iter().map(|(k, v)| (k.as_str(), v.as_str()))),
            &reads,
            places,
        ),
    };
    Before::Ready(Box::new(Ready {
        key: pure::key(&inputs),
        inputs,
        packages,
        before: None,
        replaces,
        precise,
    }))
}

/// The directories (relative to the step's) the entry `key` holds the
/// `node_modules` of, when there is such an entry.
fn entry_dirs(entry: &Path) -> Option<Vec<String>> {
    if !entry.join(bc::MARKER).is_file() {
        return None;
    }
    serde_json::from_slice(&std::fs::read(entry.join(DIRS)).ok()?).ok()
}

/// Put the `node_modules` of the entry for `r` in `<ws>/<workdir>` (and
/// its members), when there is an entry, the files the install wrote again
/// hold what it wrote (see [`REWRITES`]), and none of them is there yet but
/// the one of the directory that `r` replaces, which goes to the trash
/// first. All of them or nothing: what a copy that failed made is removed
/// (and the install runs, as it would have).
pub fn restore(ctx: &ExecContext, s: &Settings, r: &Ready, ws: &Path, workdir: &str) -> Restore {
    let key = &r.key;
    let entry = s.dir.join(key);
    if !entry.is_dir() {
        return Restore::Miss;
    }
    // a prune leaves the entry while it is copied
    let _reading = match bc::WaitLock::acquire_shared(&bc::use_lock_path(&s.dir, key)) {
        Ok(l) => l,
        Err(e) => return Restore::Skipped(format!("lock: {e}")),
    };
    let Some(rels) = entry_dirs(&entry) else {
        return Restore::Miss;
    };
    let rewrites: BTreeMap<String, String> = match std::fs::read(entry.join(REWRITES)) {
        Ok(b) => match serde_json::from_slice(&b) {
            Ok(m) => m,
            Err(e) => return Restore::Skipped(format!("{REWRITES}: {e}")),
        },
        Err(_) => BTreeMap::new(),
    };
    for (p, held) in &rewrites {
        if !pure::is_plain_rel(p) || file_digest(&ws.join(p)).as_ref() != Some(held) {
            return Restore::Skipped(format!("{p} does not hold what the install wrote there"));
        }
    }
    let dir = ws.join(workdir);
    let mut pieces = Vec::new();
    let mut away = None;
    for rel in &rels {
        let to = dir.join(rel).join("node_modules");
        if !pure::is_plain_rel(rel) || !dir.join(rel).is_dir() {
            return Restore::Skipped(format!("`{rel}` is not a directory of the workspace"));
        }
        if std::fs::symlink_metadata(&to).is_ok() {
            if !(rel.is_empty() && r.replaces && crate::git::is_real_dir(&to)) {
                return Restore::Skipped(format!("{} exists", join(rel, "node_modules")));
            }
            away = Some(to.clone());
        }
        pieces.push(Piece {
            from: entry.join("tree").join(rel).join("node_modules"),
            to,
            dir: true,
        });
    }
    if let Some(nm) = away {
        // `npm ci` would empty it: what the preparation put there goes
        crate::git::remove_dir_later(ctx, &nm, &s.trash);
        if std::fs::symlink_metadata(&nm).is_ok() {
            return Restore::Skipped("the prepared node_modules could not be removed".into());
        }
    }
    match bc::copy_pieces(ctx, s, &pieces, bc::marker_size(&entry).unwrap_or(0)) {
        Ok(()) => {
            bc::touch(&entry);
            Restore::Restored
        }
        Err(why) => {
            // none of them was there before: what is there is a part of the copy
            for p in &pieces {
                crate::git::remove_now(&p.to);
            }
            Restore::Skipped(why)
        }
    }
}

/// A link under `dir` whose target is an absolute path into one of `roots`:
/// in another worktree it would point back into this one.
fn link_into(dir: &Path, roots: &[PathBuf]) -> Option<PathBuf> {
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            match e.file_type() {
                Ok(t) if t.is_symlink() => {
                    let to = std::fs::read_link(e.path()).unwrap_or_default();
                    if to.is_absolute() && roots.iter().any(|r| to.starts_with(r)) {
                        return Some(e.path());
                    }
                }
                Ok(t) if t.is_dir() => todo.push(e.path()),
                _ => {}
            }
        }
    }
    None
}

/// Add the `node_modules` the install of `r` made in `<ws>/<workdir>` (and
/// its members) as the entry for its key, if there is none. `seq` tells
/// apart the temporary names of the threads of one process.
pub fn save(
    ctx: &ExecContext,
    s: &Settings,
    r: &Ready,
    ws: &Path,
    workdir: &str,
    seq: usize,
) -> Save {
    if s.dir.join(&r.key).exists() {
        return Save::Exists;
    }
    let dir = ws.join(workdir);
    let rels: Vec<&String> = r
        .packages
        .iter()
        .filter(|rel| crate::git::is_real_dir(&dir.join(rel).join("node_modules")))
        .collect();
    if !rels.iter().any(|rel| rel.is_empty()) {
        return Save::Skipped("the install made no node_modules".into());
    }
    let rewrites = match r.before.as_ref().map(|before| {
        pure::rewrites(before, &outside(ws, &r.scan(false)), |p| {
            file_digest(&ws.join(p))
        })
    }) {
        Some(Err(p)) => {
            return Save::Skipped(format!("the install changed {p}, outside node_modules"))
        }
        Some(Ok(m)) => m,
        None => BTreeMap::new(),
    };
    let mut roots = vec![ws.to_path_buf()];
    roots.extend(ws.canonicalize().ok().filter(|c| c != ws));
    for rel in &rels {
        if let Some(link) = link_into(&dir.join(rel).join("node_modules"), &roots) {
            return Save::Skipped(format!(
                "{} links into the workspace by an absolute path",
                link.strip_prefix(&dir).unwrap_or(&link).display()
            ));
        }
    }
    let record = pure::inputs_record(
        &r.inputs,
        (!s.repo.is_empty())
            .then(|| pure::scope_of(&s.repo, &r.inputs))
            .as_deref(),
    )
    .to_string();
    bc::commit_entry(s, &r.key, seq, Some(record), |tmp| {
        let size: u64 = rels
            .iter()
            .map(|rel| crate::reclaim::disk_usage(&dir.join(rel).join("node_modules")))
            .sum();
        if size > s.max_bytes {
            return Err(format!(
                "{} MiB is more than the cap of the cache",
                size >> 20
            ));
        }
        let pieces: Vec<Piece> = rels
            .iter()
            .map(|rel| Piece {
                from: dir.join(rel).join("node_modules"),
                to: tmp.join("tree").join(rel).join("node_modules"),
                dir: true,
            })
            .collect();
        bc::copy_pieces(ctx, s, &pieces, size)?;
        let list = serde_json::to_vec(&rels).map_err(|e| e.to_string())?;
        std::fs::write(tmp.join(DIRS), list).map_err(|e| format!("{DIRS}: {e}"))?;
        if !rewrites.is_empty() {
            let held = serde_json::to_vec(&rewrites).map_err(|e| e.to_string())?;
            std::fs::write(tmp.join(REWRITES), held).map_err(|e| format!("{REWRITES}: {e}"))?;
        }
        Ok(size)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn ctx(extra: &[(&str, &str)]) -> ExecContext {
        let mut env: BTreeMap<String, String> = [("PATH", "/usr/bin:/bin")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        env.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        ExecContext::new(env)
    }

    #[test]
    fn the_settings_follow_the_variables() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(&ctx(&[]), t.path(), false).unwrap();
        assert_eq!(s.dir, t.path().join("node_modules"));
        assert_eq!(s.trash, t.path().join("trash"));
        assert_eq!(s.max_bytes, 8 << 30);
        assert_eq!(s.copy_limit, 512 << 20);
        assert_eq!(s.generations, 2);
        assert!(settings(&ctx(&[]), t.path(), true).is_none());
        for v in ["LOCAL_CI_NO_NODE_CACHE", "LOCAL_CI_NO_BUILD_CACHE"] {
            assert!(
                settings(&ctx(&[(v, "1")]), t.path(), false).is_none(),
                "{v}"
            );
            assert!(
                settings(&ctx(&[(v, "0")]), t.path(), false).is_some(),
                "{v}"
            );
        }
        assert!(settings(
            &ctx(&[("LOCAL_CI_NODE_CACHE_MAX_GB", "0")]),
            t.path(),
            false
        )
        .is_none());
        let s = settings(
            &ctx(&[
                ("LOCAL_CI_NODE_CACHE_MAX_GB", "1"),
                ("LOCAL_CI_NODE_CACHE_COPY_LIMIT_MB", "3"),
                ("LOCAL_CI_NODE_CACHE_GENERATIONS", "0"),
                ("LOCAL_CI_NODE_CACHE_PROBE_TIMEOUT_SECS", "2"),
                // the build cache's own do not count
                ("LOCAL_CI_BUILD_CACHE_MAX_GB", "5"),
            ]),
            t.path(),
            false,
        )
        .unwrap();
        assert_eq!(s.max_bytes, 1 << 30);
        assert_eq!(s.copy_limit, 3 << 20);
        assert_eq!(s.generations, 0);
        assert_eq!(s.probe_timeout, std::time::Duration::from_secs(2));
        // off or on, the entries are where they are
        assert_eq!(
            settings_at(&ctx(&[("LOCAL_CI_NO_NODE_CACHE", "1")]), t.path()).dir,
            s.dir
        );
    }

    #[test]
    fn packages_are_found_outside_node_modules_and_git() {
        let t = tempfile::tempdir().unwrap();
        for d in [
            "",
            "packages/a",
            "packages/b/inner",
            "node_modules/x",
            ".git/y",
            "docs",
        ] {
            std::fs::create_dir_all(t.path().join(d)).unwrap();
            if d != "docs" {
                std::fs::write(t.path().join(d).join("package.json"), "{}").unwrap();
            }
        }
        assert_eq!(
            package_dirs(t.path()),
            ["", "packages/a", "packages/b/inner"]
        );
    }

    #[test]
    fn a_tree_digest_follows_names_contents_and_links() {
        let t = tempfile::tempdir().unwrap();
        let p = t.path().join("patches");
        assert_eq!(tree_digest(&p), None);
        std::fs::create_dir_all(p.join("sub")).unwrap();
        std::fs::write(p.join("sub/a.patch"), "a").unwrap();
        let d1 = tree_digest(&p).unwrap();
        std::fs::write(p.join("sub/a.patch"), "b").unwrap();
        let d2 = tree_digest(&p).unwrap();
        assert_ne!(d1, d2);
        std::os::unix::fs::symlink("sub/a.patch", p.join("l")).unwrap();
        let d3 = tree_digest(&p).unwrap();
        assert_ne!(d2, d3);
        std::fs::rename(p.join("sub/a.patch"), p.join("sub/c.patch")).unwrap();
        assert_ne!(tree_digest(&p).unwrap(), d3);
        // a file is its content
        let f = t.path().join("schema.prisma");
        std::fs::write(&f, "x").unwrap();
        assert_eq!(tree_digest(&f), file_digest(&f));
    }

    /// What `scripts` makes of the package in `<ws>/<pkg>`: the reason, or
    /// whether prisma is watched.
    fn scripts_of(ws: &Path, pkg: &str, text: &str) -> Result<bool, String> {
        scripts(ws, pkg, text).map(|s| s.precise)
    }

    #[test]
    fn prisma_with_its_client_in_node_modules_is_not_watched() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path();
        let pkg = r#"{"scripts": {"postinstall": "prisma generate"}}"#;
        assert_eq!(
            scripts_of(d, "", pkg),
            Err("no prisma schema found for `prisma generate`".into())
        );
        std::fs::create_dir_all(d.join("prisma/models")).unwrap();
        std::fs::write(
            d.join("prisma/models/a.prisma"),
            "generator c {\n provider = \"prisma-client-js\"\n}\n",
        )
        .unwrap();
        std::fs::write(d.join("prisma/README"), "output = 1").unwrap();
        assert_eq!(scripts_of(d, "", pkg), Ok(false));
        let configured =
            r#"{"prisma": {"schema": "x"}, "scripts": {"postinstall": "prisma generate"}}"#;
        assert_eq!(
            scripts_of(d, "", configured),
            Err("prisma is configured in package.json".into())
        );
        assert_eq!(scripts_of(d, "", "{}"), Ok(false));
        assert!(scripts_of(d, "", r#"{"scripts": {"prepare": "node x"}}"#).is_err());
    }

    #[test]
    fn prisma_that_writes_in_the_workspace_is_watched() {
        let t = tempfile::tempdir().unwrap();
        let ws = t.path();
        let d = ws.join("api");
        std::fs::create_dir_all(d.join("prisma")).unwrap();
        let pkg = r#"{"scripts": {"postinstall": "prisma generate"}}"#;
        let schema = |output: &str| {
            std::fs::write(
                d.join("prisma/schema.prisma"),
                format!("generator c {{\n provider = \"prisma-client-js\"\n output = \"{output}\"\n}}\n"),
            )
            .unwrap();
        };
        // an output of its own, in the workspace: watched
        schema("../src/generated");
        assert_eq!(scripts_of(ws, "api", pkg), Ok(true));
        schema("../../shared/generated");
        assert_eq!(scripts_of(ws, "api", pkg), Ok(true));
        // out of the workspace, or a command for a provider: not used
        schema("../../../out");
        assert!(scripts_of(ws, "api", pkg)
            .unwrap_err()
            .contains("prisma/schema.prisma: the prisma generator writes to \"../../../out\", outside the workspace"));
        schema("/tmp/out");
        assert!(scripts_of(ws, "api", pkg).is_err());
        std::fs::write(
            d.join("prisma/schema.prisma"),
            "generator c {\n provider = \"node ./gen.js\"\n}\n",
        )
        .unwrap();
        assert!(scripts_of(ws, "api", pkg)
            .unwrap_err()
            .contains("is not a package"));
        std::fs::write(
            d.join("prisma/schema.prisma"),
            "generator c {\n provider = \"prisma-client-js\"\n output = env(\"X\")\n}\n",
        )
        .unwrap();
        assert!(scripts_of(ws, "api", pkg)
            .unwrap_err()
            .contains("not a text"));
        // another generator, a package, with an output of its own: watched,
        // and what is there is in the key; without one: not used
        std::fs::write(
            d.join("prisma/schema.prisma"),
            "generator c {\n provider = \"prisma-client-js\"\n}\ngenerator z {\n provider = \"zod-prisma-types\"\n output = \"../src/zod\"\n}\n",
        )
        .unwrap();
        let keyed = |ws: &Path| {
            scripts(ws, "api", pkg)
                .unwrap()
                .postinstall
                .into_iter()
                .find(|(n, _)| n == "prisma/schema.prisma -> ../src/zod")
                .map(|(_, d)| d)
        };
        assert_eq!(scripts_of(ws, "api", pkg), Ok(true));
        assert_eq!(keyed(ws), Some(String::new()), "nothing there yet");
        std::fs::create_dir_all(d.join("src/zod")).unwrap();
        std::fs::write(d.join("src/zod/index.ts"), "z").unwrap();
        let held = keyed(ws).unwrap();
        assert_eq!(Some(held.clone()), tree_digest(&d.join("src/zod")));
        std::fs::remove_file(d.join("src/zod/index.ts")).unwrap();
        assert_ne!(keyed(ws).unwrap(), held);
        std::fs::write(
            d.join("prisma/schema.prisma"),
            "generator z {\n provider = \"zod-prisma-types\"\n}\n",
        )
        .unwrap();
        assert!(scripts_of(ws, "api", pkg)
            .unwrap_err()
            .contains("has no output"));
        // into the package's own node_modules: saved with it; another: not used
        schema("../node_modules/.gen");
        let sc = scripts(ws, "api", pkg).unwrap();
        assert!(sc.precise && !sc.postinstall.iter().any(|(n, _)| n.contains("->")));
        schema("../../node_modules/.gen");
        assert!(scripts_of(ws, "api", pkg)
            .unwrap_err()
            .contains("into another node_modules"));
    }

    #[test]
    fn a_prisma_configuration_puts_every_schema_of_the_package_in_the_key() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path();
        let pkg = r#"{"scripts": {"postinstall": "prisma generate"}}"#;
        let client = "generator c {\n provider = \"prisma-client-js\"\n}\n";
        std::fs::create_dir_all(d.join("db/node_modules")).unwrap();
        std::fs::write(d.join("db/main.prisma"), client).unwrap();
        // not the schemas of the packages it installs
        std::fs::write(d.join("db/node_modules/x.prisma"), client).unwrap();
        std::fs::write(
            d.join("prisma.config.ts"),
            "export default { schema: \"db/main.prisma\" }\n",
        )
        .unwrap();
        let sc = scripts(d, "", pkg).unwrap();
        assert!(sc.precise);
        let names: Vec<&str> = sc.postinstall.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, ["prisma.config.ts", "db/main.prisma"]);
        assert_eq!(
            sc.postinstall[1].1,
            file_digest(&d.join("db/main.prisma")).unwrap()
        );
        // a change of the configuration is a change of the key
        std::fs::write(
            d.join("prisma.config.ts"),
            "export default { schema: \"db\" }\n",
        )
        .unwrap();
        assert_ne!(scripts(d, "", pkg).unwrap(), sc);
        std::fs::write(
            d.join("prisma.config.ts"),
            "export default { schema: \"../db/main.prisma\" }\n",
        )
        .unwrap();
        assert_eq!(
            scripts_of(d, "", pkg),
            Err("prisma.config.ts names a path above the package".into())
        );
        std::fs::write(d.join("prisma.config.ts"), "").unwrap();
        std::fs::remove_file(d.join("db/main.prisma")).unwrap();
        assert_eq!(
            scripts_of(d, "", pkg),
            Err("no prisma schema found for `prisma generate`".into())
        );
    }

    #[test]
    fn a_script_of_the_package_above_is_in_the_key() {
        let t = tempfile::tempdir().unwrap();
        let ws = t.path();
        std::fs::create_dir_all(ws.join("web")).unwrap();
        let pkg = r#"{"scripts": {"prepare": "cd .. && npm run prepare"}}"#;
        let above = r#"{"scripts": {"prepare": "HUSKY=${HUSKY_ON:-1} husky"}}"#;
        std::fs::write(ws.join("package.json"), above).unwrap();
        let sc = scripts(ws, "web", pkg).unwrap();
        assert_eq!(
            sc.manifests,
            [(
                "../package.json".to_string(),
                bc::hex(&Sha256::digest(above.as_bytes()))
            )]
        );
        assert_eq!(sc.vars, ["HUSKY_ON".to_string()].into());
        assert!(!sc.precise);
        // above the workspace, a script up there that is not husky, none at all
        assert_eq!(
            scripts_of(ws, "", pkg),
            Err("its scripts run `npm run prepare` above the workspace".into())
        );
        std::fs::write(
            ws.join("package.json"),
            r#"{"scripts": {"prepare": "node x"}}"#,
        )
        .unwrap();
        assert!(scripts_of(ws, "web", pkg)
            .unwrap_err()
            .starts_with("../package.json: its `prepare` script"));
        std::fs::remove_file(ws.join("package.json")).unwrap();
        assert!(scripts_of(ws, "web", pkg)
            .unwrap_err()
            .starts_with("../package.json: "));
    }

    #[test]
    fn relative_paths_stay_in_the_workspace() {
        assert_eq!(norm("./a//b/").as_deref(), Some("a/b"));
        assert_eq!(norm("").as_deref(), Some(""));
        assert_eq!(norm("a/../b"), None);
        assert_eq!(norm("/a"), None);
        assert_eq!(up_from("a/b", 1).as_deref(), Some("a"));
        assert_eq!(up_from("a/b", 2).as_deref(), Some(""));
        assert_eq!(up_from("a/b", 3), None);
        assert_eq!(up_from("", 1), None);
        assert_eq!(
            resolve("api/prisma", "../src/gen").as_deref(),
            Some("api/src/gen")
        );
        assert_eq!(
            resolve("api/prisma", "./x/./y").as_deref(),
            Some("api/prisma/x/y")
        );
        assert_eq!(resolve("api/prisma", "../../x").as_deref(), Some("x"));
        assert_eq!(resolve("api/prisma", "../../../x"), None);
        assert_eq!(resolve("a", "/x"), None);
        assert_eq!(resolve("a", "~/x"), None);
    }

    #[test]
    fn a_prepared_node_modules_is_told_from_one_put_there_again() {
        let t = tempfile::tempdir().unwrap();
        let ws = t.path();
        for d in [
            "node_modules/a",
            "node_modules/@s/b",
            "web/node_modules/c",
            "dist",
        ] {
            std::fs::create_dir_all(ws.join(d)).unwrap();
        }
        std::fs::write(ws.join("node_modules/a/index.js"), "a").unwrap();
        let rel = |p: &str| crate::source::RelPath::new(p);
        let found = prepared(
            ws,
            &[
                rel("node_modules"),
                rel("web/node_modules"),
                rel("dist"),
                rel("gone/node_modules"),
            ],
        );
        assert_eq!(
            found.keys().collect::<Vec<_>>(),
            ["node_modules", "web/node_modules"]
        );
        let nm = ws.join("node_modules");
        let was = found["node_modules"].clone();
        assert_eq!(fingerprint(&nm).as_ref(), Some(&was));
        // a write deep in a package is not seen
        std::fs::write(ws.join("node_modules/a/index.js"), "b").unwrap();
        assert_eq!(fingerprint(&nm).as_ref(), Some(&was));
        // a package added, at the top or in a scope
        std::fs::create_dir(nm.join("@s/c")).unwrap();
        let scoped = fingerprint(&nm).unwrap();
        assert_ne!(scoped, was);
        std::fs::create_dir(nm.join("d")).unwrap();
        assert_ne!(fingerprint(&nm).unwrap(), scoped);
        // put there again with the same names
        let again = fingerprint(&nm).unwrap();
        std::fs::rename(&nm, ws.join("old")).unwrap();
        for d in ["a", "@s/b", "@s/c", "d"] {
            std::fs::create_dir_all(nm.join(d)).unwrap();
        }
        assert_ne!(fingerprint(&nm).unwrap(), again);
        // not a directory
        std::fs::remove_dir_all(&nm).unwrap();
        std::os::unix::fs::symlink("old", &nm).unwrap();
        assert_eq!(fingerprint(&nm), None);
    }

    #[test]
    fn a_link_into_the_workspace_by_absolute_path_is_found() {
        let t = tempfile::tempdir().unwrap();
        let ws = t.path().join("ws");
        let nm = ws.join("node_modules/.bin");
        std::fs::create_dir_all(&nm).unwrap();
        std::os::unix::fs::symlink("../x/bin.js", nm.join("x")).unwrap();
        std::os::unix::fs::symlink("/usr/bin/env", nm.join("env")).unwrap();
        let roots = [ws.clone()];
        assert_eq!(link_into(&ws.join("node_modules"), &roots), None);
        std::os::unix::fs::symlink(ws.join("lib"), nm.join("lib")).unwrap();
        assert_eq!(
            link_into(&ws.join("node_modules"), &roots),
            Some(nm.join("lib"))
        );
    }

    #[test]
    fn what_changes_outside_node_modules_is_seen() {
        let t = tempfile::tempdir().unwrap();
        let ws = t.path();
        for d in [
            "node_modules/x",
            "web/node_modules",
            ".git/y",
            ".husky/_",
            "src",
        ] {
            std::fs::create_dir_all(ws.join(d)).unwrap();
        }
        std::fs::write(ws.join("src/a.ts"), "a").unwrap();
        std::os::unix::fs::symlink("src/a.ts", ws.join("l")).unwrap();
        let all = Scan::default();
        let outside = |ws: &Path| outside(ws, &all);
        let before = outside(ws);
        assert_eq!(before.keys().collect::<Vec<_>>(), ["l", "src/a.ts"]);
        // node_modules, git and husky's hooks are not looked at
        for f in [
            "node_modules/x/f",
            "web/node_modules/g",
            ".git/y/z",
            ".husky/_/h",
        ] {
            std::fs::write(ws.join(f), "x").unwrap();
        }
        let no = |_: &str| -> Option<String> { None };
        assert_eq!(
            pure::rewrites(&before, &outside(ws), no),
            Ok(BTreeMap::new())
        );
        std::fs::write(ws.join("src/a.ts"), "ab").unwrap();
        assert_eq!(
            pure::rewrites(&before, &outside(ws), no),
            Err("src/a.ts".into())
        );
        let mut r = ready(&["", "web"]);
        watch(&mut r, ws);
        assert_eq!(r.before, Some(outside(ws)));
    }

    fn ready(packages: &[&str]) -> Ready {
        Ready {
            key: "k".repeat(64),
            inputs: KeyInputs::default(),
            packages: packages.iter().map(|p| p.to_string()).collect(),
            before: None,
            replaces: false,
            precise: false,
        }
    }

    #[test]
    fn a_watched_install_is_read_down_to_the_content() {
        let t = tempfile::tempdir().unwrap();
        let ws = t.path();
        for d in [
            "node_modules/x",
            "web/node_modules/y",
            "other/node_modules/z",
            "src",
        ] {
            std::fs::create_dir_all(ws.join(d)).unwrap();
        }
        for f in [
            "node_modules/x/f",
            "web/node_modules/y/f",
            "other/node_modules/z/f",
            "src/a.ts",
        ] {
            std::fs::write(ws.join(f), "x").unwrap();
        }
        let mut r = ready(&["", "web"]);
        r.precise = true;
        watch(&mut r, ws);
        let before = r.before.clone().unwrap();
        // the node_modules of the install are not looked into; the others
        // are, by size and time
        assert_eq!(
            before.keys().collect::<Vec<_>>(),
            ["other/node_modules/z/f", "src/a.ts"]
        );
        let sha = bc::hex(&Sha256::digest(b"x"));
        assert!(
            before["src/a.ts"].ends_with(&format!("#{sha}")),
            "{before:?}"
        );
        assert!(
            !before["other/node_modules/z/f"].contains('#'),
            "{before:?}"
        );
        let after = || outside(ws, &r.scan(false));
        let digest = |p: &str| file_digest(&ws.join(p));
        // written again with the same: noted; with another content: a change
        std::thread::sleep(std::time::Duration::from_millis(20));
        std::fs::write(ws.join("src/a.ts"), "x").unwrap();
        assert_eq!(
            pure::rewrites(&before, &after(), digest),
            Ok([("src/a.ts".to_string(), sha.clone())].into())
        );
        std::fs::write(ws.join("src/a.ts"), "y").unwrap();
        assert_eq!(
            pure::rewrites(&before, &after(), digest),
            Err("src/a.ts".into())
        );
        std::fs::write(ws.join("src/a.ts"), "x").unwrap();
        // a write into a node_modules the install does not make is a change
        std::fs::write(ws.join("other/node_modules/z/f"), "x").unwrap();
        assert_eq!(
            pure::rewrites(&before, &after(), digest),
            Err("other/node_modules/z/f".into())
        );
        // the install's own are not looked at
        let mut own = before.clone();
        own.remove("other/node_modules/z/f");
        std::fs::remove_dir_all(ws.join("other")).unwrap();
        std::fs::write(ws.join("web/node_modules/y/g"), "x").unwrap();
        assert!(pure::rewrites(&own, &after(), digest).is_ok());
    }

    /// What `outside` is meant to find, read one directory after the other.
    fn outside_in_turn(ws: &Path, rel: &Path, m: &mut BTreeMap<String, String>) {
        for e in std::fs::read_dir(ws.join(rel)).unwrap().flatten() {
            let name = e.file_name();
            let r = rel.join(&name);
            let md = std::fs::symlink_metadata(ws.join(&r)).unwrap();
            if md.is_dir() {
                if !matches!(name.to_str(), Some("node_modules" | ".git" | ".husky")) {
                    outside_in_turn(ws, &r, m);
                }
            } else if md.is_symlink() {
                let to = std::fs::read_link(ws.join(&r)).unwrap();
                m.insert(
                    r.to_string_lossy().into_owned(),
                    format!("link:{}", to.display()),
                );
            } else {
                m.insert(
                    r.to_string_lossy().into_owned(),
                    format!("{}:{:?}", md.len(), md.modified().ok()),
                );
            }
        }
    }

    #[test]
    fn the_walk_by_threads_finds_what_a_walk_in_turn_finds() {
        let t = tempfile::tempdir().unwrap();
        let ws = t.path();
        // a small tree is read by the one thread, a wide one is shared out
        for (dirs, files) in [(3usize, 2usize), (60, 7)] {
            for d in 0..dirs {
                for sub in [
                    format!("p{d}/src/deep/er"),
                    format!("p{d}/node_modules/m"),
                    format!("p{d}/src/node_modules/m"),
                    format!("p{d}/.husky/_"),
                    format!("p{d}/.git/o"),
                    format!("p{d}/empty"),
                ] {
                    std::fs::create_dir_all(ws.join(sub)).unwrap();
                }
                for f in 0..files {
                    for dir in [
                        "",
                        "/src",
                        "/src/deep/er",
                        "/node_modules/m",
                        "/.husky/_",
                        "/.git/o",
                    ] {
                        std::fs::write(ws.join(format!("p{d}{dir}/f{f}")), format!("{d}{f}"))
                            .unwrap();
                    }
                }
                let _ = std::os::unix::fs::symlink("src/f0", ws.join(format!("p{d}/l")));
                let _ =
                    std::os::unix::fs::symlink("nowhere", ws.join(format!("p{d}/src/dangling")));
            }
            std::fs::write(ws.join("top"), "t").unwrap();
            let mut want = BTreeMap::new();
            outside_in_turn(ws, Path::new(""), &mut want);
            assert!(want.len() > 10 && want.contains_key("p0/l"));
            assert_eq!(outside(ws, &Scan::default()), want);
            assert!(!want.keys().any(|k| k.contains("node_modules")
                || k.contains(".husky")
                || k.contains(".git/")));
        }
        assert!(outside(&ws.join("missing"), &Scan::default()).is_empty());
    }

    #[test]
    fn an_entry_is_restored_only_where_what_the_install_wrote_again_is() {
        let t = tempfile::tempdir().unwrap();
        let c = ctx(&[]);
        let s = settings_at(&c, &t.path().join("cache"));
        let mut r = ready(&[""]);
        r.key = "a".repeat(64);
        let entry = s.dir.join(&r.key);
        std::fs::create_dir_all(entry.join("tree/node_modules/fx")).unwrap();
        std::fs::write(entry.join("tree/node_modules/fx/index.js"), "x").unwrap();
        std::fs::write(entry.join(bc::MARKER), "1").unwrap();
        std::fs::write(entry.join(DIRS), r#"[""]"#).unwrap();
        let sha = bc::hex(&Sha256::digest(b"client\n"));
        std::fs::write(
            entry.join(REWRITES),
            serde_json::json!({ "src/client.ts": sha }).to_string(),
        )
        .unwrap();
        let ws = t.path().join("ws");
        std::fs::create_dir_all(ws.join("src")).unwrap();
        std::fs::write(ws.join("src/client.ts"), "edited\n").unwrap();
        assert!(matches!(
            restore(&c, &s, &r, &ws, ""),
            Restore::Skipped(why) if why == "src/client.ts does not hold what the install wrote there"
        ));
        assert!(!ws.join("node_modules").exists());
        std::fs::remove_file(ws.join("src/client.ts")).unwrap();
        assert!(matches!(restore(&c, &s, &r, &ws, ""), Restore::Skipped(_)));
        std::fs::write(ws.join("src/client.ts"), "client\n").unwrap();
        assert!(matches!(restore(&c, &s, &r, &ws, ""), Restore::Restored));
        assert!(ws.join("node_modules/fx/index.js").is_file());
        // an existing node_modules is replaced only where `r` says so
        assert!(matches!(
            restore(&c, &s, &r, &ws, ""),
            Restore::Skipped(why) if why == "node_modules exists"
        ));
        std::fs::write(ws.join("node_modules/prepared"), "p").unwrap();
        r.replaces = true;
        assert!(matches!(restore(&c, &s, &r, &ws, ""), Restore::Restored));
        assert!(!ws.join("node_modules/prepared").exists());
        assert!(ws.join("node_modules/fx/index.js").is_file());
    }

    #[test]
    fn an_entry_being_read_is_not_removed() {
        let t = tempfile::tempdir().unwrap();
        let c = ctx(&[]);
        let s = settings_at(&c, t.path());
        let key = "a".repeat(64);
        let entry = s.dir.join(&key);
        std::fs::create_dir_all(&entry).unwrap();
        std::fs::write(entry.join(bc::MARKER), "1").unwrap();
        let lock = bc::use_lock_path(&s.dir, &key);
        let reading = bc::WaitLock::acquire_shared(&lock).unwrap();
        let err = bc::remove_entry(&c, &s, &entry).unwrap_err();
        assert!(err.ends_with(": in use"), "{err}");
        assert!(entry.is_dir());
        drop(reading);
        bc::remove_entry(&c, &s, &entry).unwrap();
        assert!(!entry.exists());
        // the lock goes with the entry
        assert!(!lock.exists());
    }

    #[test]
    fn a_new_entry_stays_when_an_older_one_is_being_read() {
        let t = tempfile::tempdir().unwrap();
        let c = ctx(&[]);
        let mut s = settings_at(&c, t.path());
        s.max_bytes = 10;
        let (old, new) = ("a".repeat(64), "b".repeat(64));
        for k in [&old, &new] {
            std::fs::create_dir_all(s.dir.join(k)).unwrap();
            std::fs::write(s.dir.join(k).join(bc::MARKER), "8").unwrap();
        }
        std::fs::File::options()
            .write(true)
            .open(s.dir.join(&old).join(bc::MARKER))
            .unwrap()
            .set_modified(std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1))
            .unwrap();
        // a lock left by a reader whose entry went is swept
        let gone = bc::use_lock_path(&s.dir, &"c".repeat(64));
        std::fs::write(&gone, "").unwrap();
        let reading = bc::WaitLock::acquire_shared(&bc::use_lock_path(&s.dir, &old)).unwrap();
        let p = bc::prune(&c, &s, Some(&new));
        assert!(!p.evicted_keep, "{p:?}");
        assert_eq!(p.removed, 0);
        assert!(p.warnings[0].ends_with(": in use"), "{p:?}");
        assert!(s.dir.join(&old).is_dir() && s.dir.join(&new).is_dir());
        assert!(!gone.exists());
        drop(reading);
        // once it is read, it goes
        let p = bc::prune(&c, &s, Some(&new));
        assert_eq!(p.removed, 1, "{p:?}");
        assert!(!s.dir.join(&old).exists() && s.dir.join(&new).is_dir());
    }
}
