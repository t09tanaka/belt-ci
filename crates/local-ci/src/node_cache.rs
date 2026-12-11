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
//! needs (see [`pure::lifecycle`]). Anything else runs as it is.
//!
//! The key holds the directory, the command, `node -v` and `<pm> -v` as the
//! step finds them on its `PATH` (after a setup step put its node there), the
//! lock files, the manifests and the configuration files of the package and
//! its members, what `patch-package` and `prisma generate` read, and the
//! variables that change an install ([`pure::install_env`]). The cache keeps
//! the newest two generations of one scope (see [`pure::scope_of`]).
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
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Condvar, Mutex};
use std::time::Instant;

/// Directory name (of the cache directory) the entries live in.
pub const DIR: &str = "node_modules";

/// The file in an entry that lists the directories (relative to the step's
/// directory) whose `node_modules` it holds.
const DIRS: &str = ".local-ci-node-dirs";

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
}

impl Ready {
    /// The first 12 characters of the key.
    pub fn short(&self) -> &str {
        &self.key[..12]
    }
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

/// Why skipping the install of the package in `dir` (its `package.json` is
/// `text`) could lose what its lifecycle scripts do, if it could.
fn scripts_unsafe(dir: &Path, text: &str) -> Option<String> {
    let l = match pure::lifecycle(text) {
        Ok(l) => l,
        Err(why) => return Some(why),
    };
    if !l.prisma {
        return None;
    }
    if pure::prisma_configured(text) {
        return Some("prisma is configured in package.json".into());
    }
    if let Some(c) = pure::PRISMA_CONFIGS.iter().find(|c| dir.join(c).exists()) {
        return Some(format!("{c} may set where prisma writes"));
    }
    let mut schemas: Vec<PathBuf> = vec![dir.join("schema.prisma")];
    let mut todo = vec![dir.join("prisma")];
    while let Some(d) = todo.pop() {
        for e in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            let p = e.path();
            if e.file_type().is_ok_and(|t| t.is_dir()) {
                todo.push(p);
            } else if p.extension().is_some_and(|x| x == "prisma") {
                schemas.push(p);
            }
        }
    }
    let texts: Vec<String> = schemas
        .iter()
        .filter_map(|p| std::fs::read_to_string(p).ok())
        .collect();
    if texts.is_empty() {
        return Some("no prisma schema found for `prisma generate`".into());
    }
    texts
        .iter()
        .any(|t| pure::prisma_writes_outside(t))
        .then(|| "a prisma generator other than the default client, or with an output of its own, writes outside node_modules".into())
}

/// What is in the workspace `ws` outside `node_modules`, `.git` and
/// `.husky` (husky's own hooks): each file by relative path with its size
/// and time, each link with its target. The directories are read by several
/// threads once there are enough of them to share out.
fn outside(ws: &Path) -> BTreeMap<String, String> {
    /// directories to have in hand before more than one thread is worth it
    const SPREAD_AT: usize = 16;
    let mut m = BTreeMap::new();
    let mut todo = vec![PathBuf::new()];
    while todo.len() < SPREAD_AT {
        let Some(rel) = todo.pop() else {
            return m;
        };
        scan_dir(ws, &rel, &mut m, &mut todo);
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
                        scan_dir(ws, &rel, &mut mine, &mut found);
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
fn scan_dir(ws: &Path, rel: &Path, m: &mut BTreeMap<String, String>, dirs: &mut Vec<PathBuf>) {
    for e in std::fs::read_dir(ws.join(rel))
        .into_iter()
        .flatten()
        .flatten()
    {
        let name = e.file_name();
        let r = rel.join(&name);
        let what = match e.file_type() {
            Ok(t) if t.is_dir() => {
                if !matches!(name.to_str(), Some("node_modules" | ".git" | ".husky")) {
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
            _ => e
                .metadata()
                .map(|m| format!("{}:{:?}", m.len(), m.modified().ok()))
                .unwrap_or_default(),
        };
        m.insert(r.to_string_lossy().into_owned(), what);
    }
}

/// Note what is in the workspace `ws` outside `node_modules` before the
/// install of `r` runs: an install that changes any of it is not saved (a
/// restore would not do what it did there).
pub fn watch(r: &mut Ready, ws: &Path) {
    r.before = Some(outside(ws));
}

/// What the cache makes of the step that runs `script` in `<ws>/<workdir>`
/// with `env` (the last `PATH` in it finds node and the manager). The values
/// of `env` that hold a path of `places` hold its name in the key.
pub fn prepare(
    ctx: &ExecContext,
    s: &Settings,
    ws: &Path,
    workdir: &str,
    script: &str,
    env: &[(String, String)],
    places: &[(&str, &str)],
) -> Before {
    let Some(install) = pure::parse_install_command(script) else {
        return Before::NotApplicable;
    };
    let dir = ws.join(workdir);
    if std::fs::symlink_metadata(dir.join("node_modules")).is_ok()
        || !install.pm.lockfiles().iter().any(|l| dir.join(l).is_file())
    {
        return Before::NotApplicable;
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
    let mut manifests = Vec::new();
    let mut postinstall = Vec::new();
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
            if let Some(why) = scripts_unsafe(&at, &text) {
                return Before::Off(format!("{name}: {why}"));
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
        env: pure::install_env(env.iter().map(|(k, v)| (k.as_str(), v.as_str())), places),
    };
    Before::Ready(Box::new(Ready {
        key: pure::key(&inputs),
        inputs,
        packages,
        before: None,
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

/// Put the `node_modules` of the entry for `key` in `<ws>/<workdir>` (and
/// its members), when there is an entry and none of them is there yet. All
/// of them or nothing: what a copy that failed made is removed.
pub fn restore(ctx: &ExecContext, s: &Settings, key: &str, ws: &Path, workdir: &str) -> Restore {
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
    let dir = ws.join(workdir);
    let mut pieces = Vec::new();
    for rel in &rels {
        let to = dir.join(rel).join("node_modules");
        if !pure::is_plain_rel(rel) || !dir.join(rel).is_dir() {
            return Restore::Skipped(format!("`{rel}` is not a directory of the workspace"));
        }
        if std::fs::symlink_metadata(&to).is_ok() {
            return Restore::Skipped(format!("{} exists", join(rel, "node_modules")));
        }
        pieces.push(Piece {
            from: entry.join("tree").join(rel).join("node_modules"),
            to,
            dir: true,
        });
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
    if let Some(p) = r
        .before
        .as_ref()
        .and_then(|before| pure::first_change(before, &outside(ws)))
    {
        return Save::Skipped(format!("the install changed {p}, outside node_modules"));
    }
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

    #[test]
    fn prisma_is_safe_only_with_its_client_in_node_modules() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path();
        let pkg = r#"{"scripts": {"postinstall": "prisma generate"}}"#;
        assert_eq!(
            scripts_unsafe(d, pkg).as_deref(),
            Some("no prisma schema found for `prisma generate`")
        );
        std::fs::create_dir_all(d.join("prisma/models")).unwrap();
        std::fs::write(
            d.join("prisma/models/a.prisma"),
            "generator c {\n provider = \"prisma-client-js\"\n}\n",
        )
        .unwrap();
        std::fs::write(d.join("prisma/README"), "output = 1").unwrap();
        assert_eq!(scripts_unsafe(d, pkg), None);
        std::fs::write(
            d.join("schema.prisma"),
            "generator c {\n output = \"../x\"\n}\n",
        )
        .unwrap();
        assert_eq!(
            scripts_unsafe(d, pkg).as_deref(),
            Some("a prisma generator other than the default client, or with an output of its own, writes outside node_modules")
        );
        std::fs::remove_file(d.join("schema.prisma")).unwrap();
        std::fs::write(d.join("prisma.config.ts"), "").unwrap();
        assert_eq!(
            scripts_unsafe(d, pkg).as_deref(),
            Some("prisma.config.ts may set where prisma writes")
        );
        std::fs::remove_file(d.join("prisma.config.ts")).unwrap();
        let configured =
            r#"{"prisma": {"schema": "x"}, "scripts": {"postinstall": "prisma generate"}}"#;
        assert_eq!(
            scripts_unsafe(d, configured).as_deref(),
            Some("prisma is configured in package.json")
        );
        assert_eq!(scripts_unsafe(d, "{}"), None);
        assert!(scripts_unsafe(d, r#"{"scripts": {"prepare": "node x"}}"#).is_some());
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
        assert_eq!(pure::first_change(&before, &outside(ws)), None);
        std::fs::write(ws.join("src/a.ts"), "ab").unwrap();
        assert_eq!(
            pure::first_change(&before, &outside(ws)).as_deref(),
            Some("src/a.ts")
        );
        let mut r = Ready {
            key: "k".repeat(64),
            inputs: KeyInputs::default(),
            packages: vec![String::new()],
            before: None,
        };
        watch(&mut r, ws);
        assert_eq!(r.before, Some(outside(ws)));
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
            assert_eq!(outside(ws), want);
            assert!(!want.keys().any(|k| k.contains("node_modules")
                || k.contains(".husky")
                || k.contains(".git/")));
        }
        assert!(outside(&ws.join("missing")).is_empty());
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
