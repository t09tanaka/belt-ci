//! A cache of the `target/` directory of Rust jobs, shared by the runs of a machine.
//!
//! Every job runs in a worktree of its own, so every job would build all its
//! dependencies again. An entry of this cache is the `target/` that a job left
//! when it passed. The next job with the same key gets a copy of it (a
//! copy-on-write clone where the file system has them) and cargo finds the
//! dependencies Fresh: they are fingerprinted by their path in the registry,
//! which does not change from one worktree to the next. The workspace's own
//! crates are fingerprinted by the times of their sources, which are new in
//! every worktree, so they are built again and the entry does not hold them.
//!
//! An entry holds only what cargo owns: for each profile directory (`debug/`,
//! `release/`, `<triple>/<profile>/`) its `deps`, `build` and `.fingerprint`
//! (and `.cargo-lock`), and the two files at the root of `target/`. Whatever
//! else a job left there (`tmp`, nextest, `llvm-cov-target`, profile data,
//! `criterion`, `incremental`, the output of examples) is not kept. Out of
//! `deps` and `.fingerprint` go the workspace's own crates, the executables
//! (test binaries) and the debug info (`*.dSYM`): the next job builds the
//! workspace again anyway (see [`crate::cache_trim`]). `build` is kept whole,
//! except with the newer layout of cargo (1.100), which has everything in
//! `build/<package>/`: there the workspace's packages go.
//!
//! The cache keeps the newest two generations (by last use) of one scope:
//! one repository, OS, workflow job and matrix entry. A new lock or toolchain
//! makes a new generation, and the oldest goes as soon as the new one is
//! saved, not when the size cap is reached.
//!
//! Entries are immutable: `<dir>/<key>/target`, written under a temporary name
//! and renamed into place, so that two jobs saving the same key cannot mix
//! theirs. A writer holds an exclusive lock on `<tmp>.lock` for the whole
//! save: a temporary entry whose lock can be taken belongs to a writer that is
//! gone. The marker file in an entry holds its size, and its mtime is the time
//! of its last use (for the least-recently-used pruning).
//!
//! An entry also holds `.local-ci-inputs.json`, beside the marker: for each
//! part of its key (schema, toolchain, OS, job, each lock, each variable by
//! name, each config file, the matrix) the SHA-256 of that part's text, never
//! the text, so that two entries can be compared to see what made their keys
//! differ, and the digest of the entry's scope. Only the scope is read back
//! (for the generations); an entry without one is left to the size cap, and
//! the file is not restored.
//!
//! The key holds the toolchain as `rustc -vV` and `cargo -V` report it before
//! the job's steps run. A toolchain that a setup step of the job installs is
//! not seen by the key: the job uses the one that is there at the start.
//!
//! Nothing here may fail a job: the functions report, and the caller warns.
//! Entries are deleted only by moving them into the trash directory; when the
//! move fails the entry stays and a warning says so.

use crate::context::ExecContext;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant, SystemTime};

/// Changes when what an entry holds, or what its key covers, changes.
pub const SCHEMA: u32 = 3;

/// The file in an entry that holds its size in bytes.
pub(crate) const MARKER: &str = ".local-ci-entry";

/// The file in an entry, beside the marker, that records which inputs made
/// its key (see [`inputs_record`]). Only for a reader: nothing here depends on
/// it, and it is never copied into `target/`.
pub const INPUTS: &str = ".local-ci-inputs.json";

/// Directory name (of the cache directory) the entries live in.
pub const DIR: &str = "build";

/// Total size of the cache before the least recently used entries go, in GiB.
const DEFAULT_MAX_GB: f64 = 8.0;

/// How many generations of one scope are kept.
pub(crate) const DEFAULT_GENERATIONS: usize = 2;

/// The most a copy that is not a clone may take, in MiB. Above it the cache
/// is skipped rather than slow the job down with a copy.
const DEFAULT_COPY_LIMIT_MB: u64 = 512;

/// A temporary entry this old, without a lock file, was left by a job that
/// died (one with a lock file is judged by the lock).
const STALE_TMP: Duration = Duration::from_secs(3600);

/// The most the `rustc -vV` and `cargo -V` of the key may take together.
const DEFAULT_PROBE_SECS: u64 = 20;

/// Where the cache is and how much it may hold.
#[derive(Debug, Clone)]
pub struct Settings {
    /// `<cache dir>/build`
    pub dir: PathBuf,
    /// Where pruned entries go before they are deleted in the background.
    pub trash: PathBuf,
    pub max_bytes: u64,
    /// The size above which an entry is not copied when cloning is not
    /// certain.
    pub copy_limit: u64,
    /// The most the toolchain probe of a job may take.
    pub probe_timeout: Duration,
    /// How many generations of one scope are kept (0: all, up to the cap).
    pub generations: usize,
    /// The repository and OS the run is of: part of the scope of the entries
    /// it saves (see [`scope_of`]).
    pub repo: String,
}

impl Settings {
    /// The settings for a cache directory, from the environment of `ctx`:
    /// `LOCAL_CI_NO_BUILD_CACHE` (anything but empty or `0`) turns the cache
    /// off (`None`), `LOCAL_CI_BUILD_CACHE_MAX_GB` sets the size cap (default
    /// 8; `0` turns the cache off) and `LOCAL_CI_BUILD_CACHE_COPY_LIMIT_MB` the
    /// most that is copied where cloning is not available (default 512).
    /// `LOCAL_CI_BUILD_CACHE_PROBE_TIMEOUT_SECS` bounds the toolchain probe
    /// (default 20). `LOCAL_CI_BUILD_CACHE_GENERATIONS` is how many
    /// generations of one scope are kept (default 2; `0` keeps them all).
    pub fn from_ctx(ctx: &ExecContext, cache_dir: &Path, disabled: bool) -> Option<Settings> {
        if disabled || ctx.var("LOCAL_CI_NO_BUILD_CACHE").is_some_and(truthy) {
            return None;
        }
        Some(Self::at(ctx, cache_dir)).filter(|s| s.max_bytes > 0)
    }

    /// The settings whether or not the cache is turned off: for looking at
    /// the entries and removing them.
    pub fn at(ctx: &ExecContext, cache_dir: &Path) -> Settings {
        Self::named(ctx, cache_dir, DIR, "LOCAL_CI_BUILD_CACHE")
    }

    /// The settings of a cache of this kind in `<cache_dir>/<dir>`, read from
    /// the variables `<prefix>_MAX_GB`, `<prefix>_COPY_LIMIT_MB`,
    /// `<prefix>_PROBE_TIMEOUT_SECS` and `<prefix>_GENERATIONS` (with the
    /// defaults of the build cache).
    pub(crate) fn named(ctx: &ExecContext, cache_dir: &Path, dir: &str, prefix: &str) -> Settings {
        let var = |name: &str| ctx.var(&format!("{prefix}_{name}"));
        let gb = var("MAX_GB")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|g| g.is_finite() && *g >= 0.0)
            .unwrap_or(DEFAULT_MAX_GB);
        let mb = var("COPY_LIMIT_MB")
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_COPY_LIMIT_MB);
        let probe = var("PROBE_TIMEOUT_SECS")
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|s| s.is_finite() && *s > 0.0)
            .map(Duration::from_secs_f64)
            .unwrap_or(Duration::from_secs(DEFAULT_PROBE_SECS));
        Settings {
            dir: cache_dir.join(dir),
            trash: cache_dir.join("trash"),
            max_bytes: (gb * 1024.0 * 1024.0 * 1024.0) as u64,
            copy_limit: mb * 1024 * 1024,
            probe_timeout: probe,
            generations: generations(ctx, &format!("{prefix}_GENERATIONS")),
            repo: String::new(),
        }
    }

    /// The settings for the runs of the repository `repo` (with its OS).
    pub fn for_repo(mut self, repo: &str) -> Settings {
        self.repo = repo.to_string();
        self
    }
}

/// How many generations the variable `name` says to keep (default 2).
pub(crate) fn generations(ctx: &ExecContext, name: &str) -> usize {
    ctx.var(name)
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_GENERATIONS)
}

pub(crate) fn truthy(v: &str) -> bool {
    !matches!(v.trim(), "" | "0" | "false" | "no" | "off")
}

/// What a job did with the cache, as it comes to `result.json`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct JobCache {
    /// The first 12 characters of the key.
    pub key: String,
    /// `target/` was filled from an entry.
    #[serde(default)]
    pub restored: bool,
    /// The job added an entry.
    #[serde(default)]
    pub saved: bool,
}

/// `build cache  restored 2 · saved 1` for the summary; empty when no job
/// restored or saved anything.
pub fn summary<'a>(jobs: impl Iterator<Item = &'a JobCache>) -> String {
    let (mut r, mut s) = (0, 0);
    for j in jobs {
        r += usize::from(j.restored);
        s += usize::from(j.saved);
    }
    if r + s == 0 {
        return String::new();
    }
    format!("build cache  restored {r} · saved {s}")
}

// ---------------------------------------------------------------- key

/// What the key is made of.
#[derive(Debug, Clone, Default)]
pub struct KeyInputs {
    /// `rustc -vV`
    pub rustc: String,
    /// `cargo -V`
    pub cargo: String,
    pub os_arch: String,
    /// the `Cargo.lock` of the checkout's root: relative path and the hash of its content
    pub locks: Vec<(String, String)>,
    /// the workflow file and the job id
    pub job: String,
    /// the variables that change a build (as the job evaluates them), see [`build_env`]
    pub env: Vec<(String, String)>,
    /// `.cargo/config.toml`, `.cargo/config`, `rust-toolchain.toml` and
    /// `rust-toolchain` of the checkout: name and the hash of the content
    pub files: Vec<(String, String)>,
    /// the values of the job's matrix entry
    pub matrix: String,
}

/// The parts of the key in the order they are hashed: the label, the name
/// inside the label (for the parts that come in several: a lock, a variable,
/// a config file) and the text.
fn key_parts(i: &KeyInputs) -> Vec<(&'static str, String, String)> {
    let one = |label: &'static str, text: &str| (label, String::new(), text.to_string());
    let mut v = vec![
        one("schema", &SCHEMA.to_string()),
        one("rustc", &i.rustc),
        one("cargo", &i.cargo),
        one("os", &i.os_arch),
        one("job", &i.job),
    ];
    for (p, d) in &i.locks {
        v.push(("lock", p.clone(), format!("{p}={d}")));
    }
    for (k, val) in &i.env {
        v.push(("env", k.clone(), format!("{k}={val}")));
    }
    for (n, d) in &i.files {
        v.push(("file", n.clone(), format!("{n}={d}")));
    }
    v.push(one("matrix", &i.matrix));
    v
}

pub fn key(i: &KeyInputs) -> String {
    digest_parts(&key_parts(i))
}

/// The key made of `parts` (label, name, text), in their order.
pub(crate) fn digest_parts(parts: &[(&str, String, String)]) -> String {
    let mut h = Sha256::new();
    for (label, _, text) in parts {
        // a length in front of each part, so that no two inputs run together
        h.update(format!("{label}:{}:", text.len()).as_bytes());
        h.update(text.as_bytes());
    }
    hex(&h.finalize())
}

/// What an entry records of its key (`INPUTS`): the SHA-256 of the text of
/// each part, never the text itself (a variable can hold a token). Names (of
/// the lock files, variables and config files) are in clear. Two entries can
/// be compared part by part to see what made their keys differ. `scope`
/// (see [`scope_of`]) is `null` when the run's repository is not known.
pub fn inputs_record(i: &KeyInputs, scope: Option<&str>) -> serde_json::Value {
    record_parts(&key_parts(i), SCHEMA, scope, |label| match label {
        "lock" => "locks",
        "file" => "files",
        other => other,
    })
}

/// The record (see [`inputs_record`]) of the key made of `parts` under
/// `schema`. A part with a name goes in the object `group` names for its label.
pub(crate) fn record_parts(
    parts: &[(&'static str, String, String)],
    schema: u32,
    scope: Option<&str>,
    group: fn(&'static str) -> &'static str,
) -> serde_json::Value {
    let mut out = serde_json::Map::new();
    let mut groups: BTreeMap<&str, serde_json::Map<String, serde_json::Value>> = BTreeMap::new();
    for (label, name, text) in parts {
        let digest = serde_json::Value::String(hex(&Sha256::digest(text.as_bytes())));
        if name.is_empty() {
            out.insert(label.to_string(), digest);
        } else {
            groups
                .entry(group(label))
                .or_default()
                .insert(name.clone(), digest);
        }
    }
    for (label, g) in groups {
        out.insert(label.to_string(), serde_json::Value::Object(g));
    }
    serde_json::json!({ "version": 1, "key_schema": schema, "scope": scope, "parts": out })
}

/// The scope of an entry: the repository and OS of the run (`repo`), the
/// job and its matrix entry, as a digest. The entries of one scope are the
/// generations of one job: they differ by lock, toolchain, variables or
/// config files, and only the newest few are of use.
pub fn scope_of(repo: &str, i: &KeyInputs) -> String {
    let mut h = Sha256::new();
    for part in [repo, &i.os_arch, &i.job, &i.matrix] {
        h.update(format!("{}:", part.len()).as_bytes());
        h.update(part.as_bytes());
    }
    hex(&h.finalize())
}

/// The scope an entry records (see [`scope_of`]), if it records one.
fn recorded_scope(entry: &Path) -> Option<String> {
    let v: serde_json::Value =
        serde_json::from_slice(&std::fs::read(entry.join(INPUTS)).ok()?).ok()?;
    Some(v.get("scope")?.as_str()?.to_string())
}

// ------------------------------------------------------------ workspace

/// The names of the workspace's own crates (see [`crate::cache_trim::name_set`]):
/// those of the root manifest and of each member it lists. A manifest that
/// cannot be read names nothing.
pub fn workspace_names(ws: &Path) -> std::collections::BTreeSet<String> {
    use crate::cache_trim::{manifest, name_set};
    let read = |dir: &Path| {
        std::fs::read_to_string(dir.join("Cargo.toml"))
            .map(|t| manifest(&t))
            .unwrap_or_default()
    };
    let root = read(ws);
    let mut names = root.names.clone();
    let excluded = |rel: &str| {
        root.exclude
            .iter()
            .any(|e| crate::artifact::glob_match(clean_rel(e), rel))
    };
    for pattern in &root.members {
        for rel in expand_member(ws, clean_rel(pattern)) {
            if !excluded(&rel) {
                names.extend(read(&ws.join(&rel)).names);
            }
        }
    }
    name_set(names.iter().map(String::as_str))
}

fn clean_rel(p: &str) -> &str {
    let p = p.trim().trim_end_matches('/');
    p.strip_prefix("./").unwrap_or(p)
}

/// The directories (relative to `ws`) a member pattern names, a component at
/// a time (`*` and `?` inside one; `**` is taken as `*`).
fn expand_member(ws: &Path, pattern: &str) -> Vec<String> {
    use crate::artifact::{glob_match, has_glob};
    let mut found = vec![String::new()];
    for comp in pattern.split('/').filter(|c| !c.is_empty() && *c != ".") {
        let join = |base: &str, name: &str| {
            if base.is_empty() {
                name.to_string()
            } else {
                format!("{base}/{name}")
            }
        };
        let mut next = Vec::new();
        for base in &found {
            if !has_glob(comp) {
                let rel = join(base, comp);
                if ws.join(&rel).is_dir() {
                    next.push(rel);
                }
                continue;
            }
            let mut names: Vec<String> = std::fs::read_dir(ws.join(base))
                .into_iter()
                .flatten()
                .flatten()
                .filter(|e| e.path().is_dir())
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| glob_match(comp, n))
                .collect();
            names.sort();
            next.extend(names.iter().map(|n| join(base, n)));
        }
        found = next;
    }
    found.retain(|r| !r.is_empty());
    found
}

/// What of the profile directories' `deps`, `.fingerprint` and `build`
/// (`rels`, from [`allowed`]) an entry leaves out ([`crate::cache_trim::cut`]), as paths
/// relative to `target` with what each takes on disk.
pub fn cut_list(
    target: &Path,
    rels: &[PathBuf],
    names: &std::collections::BTreeSet<String>,
) -> Vec<(PathBuf, u64)> {
    use crate::cache_trim::{cut, In};
    use std::os::unix::fs::PermissionsExt;
    let mut out = Vec::new();
    for r in rels {
        let dir = match r.file_name().and_then(|n| n.to_str()) {
            Some("deps") => In::Deps,
            Some(".fingerprint") => In::Fingerprint,
            Some("build") => In::Build,
            _ => continue,
        };
        let mut children: Vec<(String, PathBuf)> = std::fs::read_dir(target.join(r))
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| (e.file_name().to_string_lossy().into_owned(), e.path()))
            .collect();
        children.sort();
        for (name, path) in children {
            let executable = std::fs::symlink_metadata(&path)
                .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0);
            if cut(dir, &name, executable, names) {
                out.push((r.join(&name), crate::reclaim::disk_usage(&path)));
            }
        }
    }
    out
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Whether a variable changes what cargo builds (and so which `target/` is
/// right): `RUSTFLAGS`, `RUSTDOCFLAGS`, `CARGO_*` except the ones that only
/// set how many threads a job uses or how output looks, `RUSTC_WRAPPER`, the
/// coverage and LLVM variables.
pub fn affects_build(name: &str) -> bool {
    if crate::cpu::JOB_THREAD_ENV.contains(&name) {
        return false;
    }
    if name.starts_with("CARGO_TERM_") {
        return false;
    }
    matches!(
        name,
        "RUSTFLAGS"
            | "RUSTDOCFLAGS"
            | "RUSTC_WRAPPER"
            | "RUSTC_WORKSPACE_WRAPPER"
            | "RUSTUP_TOOLCHAIN"
            | "LLVM_PROFILE_FILE"
            | "LLVM_COV"
            | "LLVM_PROFDATA"
    ) || name.starts_with("CARGO_")
        || name.starts_with("LLVM_COV_")
}

/// The variables out of `vars` that [`affects_build`], sorted, with the path
/// of the workspace in a value replaced (it differs from one worktree to the
/// next and would make every key new).
pub fn build_env<'a>(
    vars: impl IntoIterator<Item = (&'a str, &'a str)>,
    ws: &Path,
) -> Vec<(String, String)> {
    let ws = ws.to_string_lossy();
    let mut m: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in vars {
        if affects_build(k) {
            let v = if ws.is_empty() {
                v.to_string()
            } else {
                v.replace(ws.as_ref(), "<workspace>")
            };
            m.insert(k.to_string(), v);
        }
    }
    m.into_iter().collect()
}

/// A job that puts its build elsewhere has no `target/` to cache.
pub fn moves_target(env: &[(String, String)]) -> bool {
    env.iter()
        .any(|(k, _)| k == "CARGO_TARGET_DIR" || k == "CARGO_BUILD_TARGET_DIR")
}

/// A checkout that holds a Rust workspace: `Cargo.toml` and `Cargo.lock` at its root.
pub fn applies(ws: &Path) -> bool {
    ws.join("Cargo.toml").is_file() && ws.join("Cargo.lock").is_file()
}

/// The `Cargo.lock` at the root of `ws` (the cache is of the root crate
/// only), as relative path and the hash of its content; empty when there is none.
pub fn lock_digests(ws: &Path) -> Vec<(String, String)> {
    std::fs::read(ws.join("Cargo.lock"))
        .map(|b| vec![("Cargo.lock".to_string(), hex(&Sha256::digest(&b)))])
        .unwrap_or_default()
}

/// The files of the checkout that choose the toolchain and how cargo builds,
/// by name, with the hash of their content (those that exist).
pub fn config_digests(ws: &Path) -> Vec<(String, String)> {
    [
        ".cargo/config.toml",
        ".cargo/config",
        "rust-toolchain.toml",
        "rust-toolchain",
    ]
    .into_iter()
    .filter_map(|n| {
        let p = ws.join(n);
        std::fs::symlink_metadata(&p).ok()?;
        let d = std::fs::read(&p)
            .map(|b| hex(&Sha256::digest(&b)))
            .unwrap_or_else(|e| format!("unreadable:{}", e.kind()));
        Some((n.to_string(), d))
    })
    .collect()
}

/// The `rustc -vV` and `cargo -V` of the checkout (so that `rust-toolchain.toml`
/// is honoured), run with `path` as `PATH`, together within `timeout`. A
/// toolchain that is not installed is not installed by this
/// (`RUSTUP_AUTO_INSTALL=0`). `Err` with the reason when either is missing,
/// fails or is too slow: the job then goes without the cache.
pub fn toolchain(
    ctx: &ExecContext,
    ws: &Path,
    path: &str,
    timeout: Duration,
) -> Result<(String, String), String> {
    let deadline = Instant::now() + timeout;
    let env = [("RUSTUP_AUTO_INSTALL", "0")];
    Ok((
        probe(ctx, ws, path, "rustc", &["-vV"], &env, deadline, timeout)?,
        probe(ctx, ws, path, "cargo", &["-V"], &env, deadline, timeout)?,
    ))
}

/// The trimmed stdout of `prog args`, run in `dir` with `path` as `PATH` and
/// `env` added, in a process group of its own that is killed at `deadline`
/// (`timeout` is only for the message). `Err` with the reason when it cannot
/// start, fails, prints nothing or is too slow.
#[allow(clippy::too_many_arguments)]
pub(crate) fn probe(
    ctx: &ExecContext,
    dir: &Path,
    path: &str,
    prog: impl AsRef<std::ffi::OsStr>,
    args: &[&str],
    env: &[(&str, &str)],
    deadline: Instant,
    timeout: Duration,
) -> Result<String, String> {
    use std::io::Read;
    use std::os::unix::process::CommandExt;
    let prog = prog.as_ref().to_string_lossy().into_owned();
    let arg = args.join(" ");
    let mut child = ctx
        .command(&prog)
        .args(args)
        .env("PATH", path)
        .envs(env.iter().copied())
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .map_err(|e| format!("`{prog} {arg}`: {e}"))?;
    let pg = child.id() as i32;
    let kill = || {
        // SAFETY: a signal to the group this function started.
        unsafe {
            libc::killpg(pg, libc::SIGKILL);
        }
    };
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(20)),
            Ok(None) => {
                kill();
                let _ = child.wait();
                return Err(format!(
                    "`{prog} {arg}` took more than {:.0}s",
                    timeout.as_secs_f64()
                ));
            }
            Err(e) => {
                kill();
                return Err(format!("`{prog} {arg}`: {e}"));
            }
        }
    };
    // nothing of the group may hold the pipe open while it is read
    kill();
    let mut bytes = Vec::new();
    if let Some(mut o) = child.stdout.take() {
        let _ = o.read_to_end(&mut bytes);
    }
    let text = String::from_utf8_lossy(&bytes).trim().to_string();
    if status.success() && !text.is_empty() {
        Ok(text)
    } else {
        Err(format!("`{prog} {arg}` failed ({status})"))
    }
}

pub fn os_arch() -> String {
    format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH)
}

// ---------------------------------------------------------- allowlist

/// Directories at the root of `target/` that hold a build of their own and
/// are not a target triple.
fn not_a_triple(dir: &Path, name: &str) -> bool {
    // a target directory of its own (llvm-cov, a tool's) has the files cargo
    // writes at the root of one; a target triple's directory has not
    dir.join("CACHEDIR.TAG").exists()
        || dir.join(".rustc_info.json").exists()
        || matches!(
            name,
            "llvm-cov-target" | "nextest" | "tmp" | "criterion" | "doc" | "package"
        )
        || name.starts_with("mutants.out")
}

/// The lock files cargo keeps in a profile directory (which of them, depends on its version).
const LOCKS: [&str; 3] = [".cargo-lock", ".cargo-build-lock", ".cargo-artifact-lock"];

/// A directory cargo builds in: it has a `.fingerprint` directory (the layout
/// of older cargo) or one of its lock files (the newer layout keeps
/// everything under `build/`).
fn is_profile_dir(p: &Path) -> bool {
    crate::git::is_real_dir(&p.join(".fingerprint"))
        || LOCKS
            .iter()
            .any(|l| std::fs::symlink_metadata(p.join(l)).is_ok_and(|m| m.is_file()))
}

/// What an entry holds, as paths relative to `target`: the files cargo
/// keeps at its root, and for each profile directory (`debug`, `release`,
/// `<triple>/debug`, ...) its `deps`, `build` and `.fingerprint` and the
/// lock files. A directory is a profile directory when it has a
/// `.fingerprint` directory or a lock file of cargo's. Everything else in `target/` is left out.
pub fn allowed(target: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let profile = |rel: PathBuf, out: &mut Vec<PathBuf>| {
        for d in ["deps", "build", ".fingerprint"] {
            if crate::git::is_real_dir(&target.join(&rel).join(d)) {
                out.push(rel.join(d));
            }
        }
        for l in LOCKS {
            let lock = rel.join(l);
            if std::fs::symlink_metadata(target.join(&lock)).is_ok_and(|m| m.is_file()) {
                out.push(lock);
            }
        }
    };
    for f in [".rustc_info.json", "CACHEDIR.TAG"] {
        if std::fs::symlink_metadata(target.join(f)).is_ok_and(|m| m.is_file()) {
            out.push(PathBuf::from(f));
        }
    }
    let mut names: Vec<String> = std::fs::read_dir(target)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    for n in names {
        let top = target.join(&n);
        if is_profile_dir(&top) {
            profile(PathBuf::from(&n), &mut out);
        } else if !not_a_triple(&top, &n) {
            let mut subs: Vec<String> = std::fs::read_dir(&top)
                .into_iter()
                .flatten()
                .flatten()
                .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect();
            subs.sort();
            for s in subs {
                if is_profile_dir(&top.join(&s)) {
                    profile(Path::new(&n).join(&s), &mut out);
                }
            }
        }
    }
    out
}

// --------------------------------------------------------------- copy

/// The type of the file system that holds `p` (or the nearest directory
/// above it that exists) is APFS, which clones.
#[cfg(target_os = "macos")]
fn is_apfs(p: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let mut p = p.to_path_buf();
    while !p.exists() {
        if !p.pop() {
            return false;
        }
    }
    let Ok(c) = std::ffi::CString::new(p.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: `c` is a valid C string and `st` is written by statfs.
    unsafe {
        let mut st: libc::statfs = std::mem::zeroed();
        if libc::statfs(c.as_ptr(), &mut st) != 0 {
            return false;
        }
        let name = std::ffi::CStr::from_ptr(st.f_fstypename.as_ptr());
        name.to_bytes() == b"apfs"
    }
}

#[cfg(not(target_os = "macos"))]
fn is_apfs(_: &Path) -> bool {
    false
}

/// One copy: a directory (its content, into `to`, which is made) or a file.
pub(crate) struct Piece {
    pub(crate) from: PathBuf,
    pub(crate) to: PathBuf,
    pub(crate) dir: bool,
}

/// Clone-or-copy the `pieces`, keeping the times of the files: cargo's
/// freshness check compares them. `size` is what they hold together.
///
/// A clone shares the blocks and costs next to nothing. On macOS `cp -c`
/// falls back to a full copy by itself when it cannot clone, so a clone is
/// counted on only when both sides are on one APFS volume, and otherwise
/// `size` must be under the limit. On Linux the clone is asked for with
/// `--reflink=always` and the plain copy is only tried under the limit.
pub(crate) fn copy_pieces(
    ctx: &ExecContext,
    s: &Settings,
    pieces: &[Piece],
    size: u64,
) -> Result<(), String> {
    let Some(first) = pieces.first() else {
        return Ok(());
    };
    let cp = |flags: &[&str], p: &Piece| -> Result<(), String> {
        // One `clonefile(2)` makes the whole tree on APFS. It cannot merge
        // into a name that exists (what `cp` does), so only a new name is
        // cloned; a failure of any kind goes on to `cp`, which also keeps
        // the times of the files. `ctx.command` is a local process, so this
        // is the same place.
        if cfg!(target_os = "macos") && std::fs::symlink_metadata(&p.to).is_err() {
            if let Some(parent) = p.to.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| format!("{}: {e}", parent.display()))?;
            }
            if crate::git::clone_tree(&p.from, &p.to) {
                return Ok(());
            }
        }
        let (from, to) = if p.dir {
            std::fs::create_dir_all(&p.to).map_err(|e| format!("{}: {e}", p.to.display()))?;
            (p.from.join("."), p.to.clone())
        } else {
            if let Some(parent) = p.to.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| format!("{}: {e}", parent.display()))?;
            }
            (p.from.clone(), p.to.clone())
        };
        let out = ctx
            .command("cp")
            .args(flags)
            .arg(from)
            .arg(to)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .output()
            .map_err(|e| format!("cp: {e}"))?;
        if out.status.success() {
            Ok(())
        } else {
            Err(format!("cp: {}", summarize(&out.stderr)))
        }
    };
    let flags: &[&str] = if cfg!(target_os = "macos") {
        if size > s.copy_limit && !(same_device(&first.from, &first.to) && is_apfs(&first.to)) {
            return Err(format!(
                "no copy-on-write clone here (not one APFS volume) and the copy would take {} MiB",
                size >> 20
            ));
        }
        &["-c", "-pR"]
    } else {
        match cp(&["--reflink=always", "-pR"], first) {
            Ok(()) => &["--reflink=always", "-pR"],
            Err(why) if size > s.copy_limit => {
                return Err(format!(
                    "no copy-on-write clone here ({why}) and the copy would take {} MiB",
                    size >> 20
                ))
            }
            Err(_) => {
                cp(&["-pR"], first)?;
                &["-pR"]
            }
        }
    };
    for (n, p) in pieces.iter().enumerate() {
        // on Linux the first one is done
        if n == 0 && !cfg!(target_os = "macos") {
            continue;
        }
        cp(flags, p)?;
    }
    Ok(())
}

/// The first lines of what a tool printed and how many more there were, so
/// that thousands of failures on files do not become a note of megabytes.
pub(crate) fn summarize(stderr: &[u8]) -> String {
    const SHOWN: usize = 3;
    const WIDTH: usize = 300;
    let text = String::from_utf8_lossy(stderr);
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    let mut out: Vec<String> = lines
        .iter()
        .take(SHOWN)
        .map(|l| l.trim().chars().take(WIDTH).collect())
        .collect();
    if lines.len() > SHOWN {
        out.push(format!("... and {} more lines", lines.len() - SHOWN));
    }
    out.join("; ")
}

fn same_device(a: &Path, b: &Path) -> bool {
    // `to` does not exist yet: its nearest parent is on the device it will be on
    let dev = |p: &Path| {
        let mut p = p.to_path_buf();
        while !p.exists() {
            if !p.pop() {
                return None;
            }
        }
        std::fs::metadata(p).map(|m| m.dev()).ok()
    };
    matches!((dev(a), dev(b)), (Some(x), Some(y)) if x == y)
}

pub(crate) fn marker_size(entry: &Path) -> Option<u64> {
    std::fs::read_to_string(entry.join(MARKER))
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// Record a use of the entry now.
pub(crate) fn touch(entry: &Path) {
    let marker = entry.join(MARKER);
    if let Ok(f) = std::fs::OpenOptions::new().write(true).open(&marker) {
        let _ = f.set_modified(SystemTime::now());
    }
}

/// A lock on `path` that waits for its turn and is let go when dropped. The
/// file stays until [`sweep_unlocked`] removes it: it is empty and named by
/// what it guards.
pub(crate) struct WaitLock(std::fs::File);

impl WaitLock {
    pub(crate) fn acquire(path: &Path) -> std::io::Result<WaitLock> {
        Self::take(path, fs2::FileExt::lock_exclusive)
    }

    /// Like [`WaitLock::acquire`], but shared with the other shared holders:
    /// only an exclusive one waits for them (and they for it).
    pub(crate) fn acquire_shared(path: &Path) -> std::io::Result<WaitLock> {
        Self::take(path, fs2::FileExt::lock_shared)
    }

    fn take(
        path: &Path,
        lock: fn(&std::fs::File) -> std::io::Result<()>,
    ) -> std::io::Result<WaitLock> {
        // each retry means a sweep removed the file we waited on
        for _ in 0..10_000 {
            let f = std::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(path)?;
            lock(&f)?;
            // a lock on a file that is no longer at `path` guards nothing
            if std::fs::metadata(path).is_ok_and(|m| same_file(&m, &f)) {
                return Ok(WaitLock(f));
            }
        }
        Err(std::io::Error::other("the lock file keeps going away"))
    }
}

fn same_file(m: &std::fs::Metadata, f: &std::fs::File) -> bool {
    f.metadata()
        .is_ok_and(|n| n.dev() == m.dev() && n.ino() == m.ino())
}

/// Remove the files of `dir` named `<prefix>...<suffix>` that nobody holds
/// (an exclusive lock on each is taken without waiting, and kept until the
/// file is gone). A waiter that opened one finds, once it has the lock, that
/// the file is not at its path any more and opens it again
/// ([`WaitLock::acquire`]), so the exclusion of the others is never lost.
pub(crate) fn sweep_unlocked(dir: &Path, prefix: &str, suffix: &str) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let name = e.file_name();
        let Some(name) = name.to_str() else { continue };
        if !(name.starts_with(prefix) && name.ends_with(suffix)) {
            continue;
        }
        let path = e.path();
        let Ok(f) = std::fs::OpenOptions::new().write(true).open(&path) else {
            continue;
        };
        if fs2::FileExt::try_lock_exclusive(&f).is_ok()
            && std::fs::metadata(&path).is_ok_and(|m| m.is_file() && same_file(&m, &f))
        {
            let _ = std::fs::remove_file(&path);
        }
    }
}

impl Drop for WaitLock {
    fn drop(&mut self) {
        let _ = fs2::FileExt::unlock(&self.0);
    }
}

// ------------------------------------------------------------ restore

#[derive(Debug, PartialEq)]
pub enum Restore {
    /// `target/` is filled from the entry
    Restored,
    /// no entry for the key
    Miss,
    /// not done, and why (`target/` is as it was)
    Skipped(String),
}

/// Put the entry for `key` in `<ws>/target`, when there is an entry and no
/// `target/` yet.
pub fn restore(ctx: &ExecContext, s: &Settings, key: &str, ws: &Path) -> Restore {
    let entry = s.dir.join(key);
    let from = entry.join("target");
    if !from.is_dir() {
        return Restore::Miss;
    }
    let to = ws.join("target");
    if std::fs::symlink_metadata(&to).is_ok() {
        return Restore::Skipped("target/ exists".into());
    }
    let size = marker_size(&entry).unwrap_or(0);
    let piece = Piece {
        from,
        to: to.clone(),
        dir: true,
    };
    match copy_pieces(ctx, s, &[piece], size) {
        Ok(()) => {
            touch(&entry);
            Restore::Restored
        }
        Err(why) => {
            // `to` did not exist before: what is there is a part of the copy
            crate::git::remove_now(&to);
            Restore::Skipped(why)
        }
    }
}

// --------------------------------------------------------------- locks

/// The lock a writer holds on `<tmp>.lock` while it saves.
pub(crate) struct TmpLock {
    path: PathBuf,
    _file: std::fs::File,
}

/// The lock a writer of the entry `key` holds from before it measures
/// `target/` until its entry is in place. Not an entry's name, so listing
/// ignores it; the file is removed when the writer is done (a writer that
/// waited on the removed file finds the entry, or, when there was none,
/// writes it and loses the rename if another did).
fn save_lock_path(dir: &Path, key: &str) -> PathBuf {
    dir.join(format!("{key}.save-lock"))
}

struct SaveLock {
    path: PathBuf,
    _file: std::fs::File,
}

impl SaveLock {
    fn acquire(path: PathBuf) -> std::io::Result<SaveLock> {
        // each retry means another writer finished: it ends
        for _ in 0..10_000 {
            let f = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&path)?;
            fs2::FileExt::lock_exclusive(&f)?;
            // the writer before removed the file we waited on
            if std::fs::metadata(&path)
                .is_ok_and(|m| m.ino() == f.metadata().map_or(0, |m| m.ino()))
            {
                return Ok(SaveLock { path, _file: f });
            }
        }
        Err(std::io::Error::other("the lock file keeps going away"))
    }
}

impl Drop for SaveLock {
    fn drop(&mut self) {
        // before the lock is let go
        let _ = std::fs::remove_file(&self.path);
    }
}

fn lock_path(tmp: &Path) -> PathBuf {
    let mut p = tmp.as_os_str().to_os_string();
    p.push(".lock");
    PathBuf::from(p)
}

impl TmpLock {
    pub(crate) fn acquire(tmp: &Path) -> std::io::Result<TmpLock> {
        let path = lock_path(tmp);
        for _ in 0..3 {
            let f = std::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&path)?;
            fs2::FileExt::try_lock_exclusive(&f)?;
            // a prune may have removed the file between open and lock
            if std::fs::metadata(&path)
                .is_ok_and(|m| m.ino() == f.metadata().map_or(0, |m| m.ino()))
            {
                return Ok(TmpLock { path, _file: f });
            }
        }
        Err(std::io::Error::other("the lock file keeps going away"))
    }
}

impl Drop for TmpLock {
    fn drop(&mut self) {
        // before the lock is let go
        let _ = std::fs::remove_file(&self.path);
    }
}

/// A temporary entry whose writer is gone, with the lock held so that
/// nothing else takes it.
struct Dead {
    lock: Option<std::fs::File>,
    lock_path: PathBuf,
}

/// `Some` when nothing writes `tmp`: its lock can be taken, or it has none
/// (a directory from a version that did not lock) and is `old` enough or
/// `any_age` is set.
fn dead_tmp(tmp: &Path, any_age: bool) -> Option<Dead> {
    let lock_path = lock_path(tmp);
    match std::fs::OpenOptions::new().write(true).open(&lock_path) {
        Ok(f) => fs2::FileExt::try_lock_exclusive(&f).ok().map(|()| Dead {
            lock: Some(f),
            lock_path,
        }),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let old = std::fs::metadata(tmp)
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .is_some_and(|age| age > STALE_TMP);
            (any_age || old).then_some(Dead {
                lock: None,
                lock_path,
            })
        }
        Err(_) => None,
    }
}

impl Dead {
    fn done(self) {
        if self.lock.is_some() {
            let _ = std::fs::remove_file(&self.lock_path);
        }
    }
}

// --------------------------------------------------------------- save

#[derive(Debug, PartialEq)]
pub enum Save {
    Saved,
    /// the key already has an entry (kept as it is)
    Exists,
    /// not done, and why
    Skipped(String),
}

/// Add what cargo owns in the `target/` of `ws` ([`allowed`]) as the entry for
/// `key`, if there is none. `seq` tells apart the temporary names of the
/// threads of one process.
pub fn save(ctx: &ExecContext, s: &Settings, key: &str, ws: &Path, seq: usize) -> Save {
    save_with(ctx, s, key, ws, seq, None)
}

/// [`save`], recording the inputs of the key in the entry when they are given.
pub fn save_with(
    ctx: &ExecContext,
    s: &Settings,
    key: &str,
    ws: &Path,
    seq: usize,
    inputs: Option<&KeyInputs>,
) -> Save {
    let entry = s.dir.join(key);
    if entry.exists() {
        return Save::Exists;
    }
    let from = ws.join("target");
    if !crate::git::is_real_dir(&from) {
        return Save::Skipped("no target/".into());
    }
    let rels = allowed(&from);
    // the files at the root of target/ alone would hold the key for nothing
    if !rels.iter().any(|r| r.components().count() > 1) {
        return Save::Skipped("no build of cargo's in target/".into());
    }
    // without the repository, two repositories' jobs of one name would be
    // one scope: such an entry is left to the size cap
    let record = inputs.map(|i| {
        inputs_record(
            i,
            (!s.repo.is_empty())
                .then(|| scope_of(&s.repo, i))
                .as_deref(),
        )
        .to_string()
    });
    commit_entry(s, key, seq, record, |tmp| {
        // the size of what is copied, walked once, and of what is cut out of the copy
        let copied: u64 = rels
            .iter()
            .map(|r| crate::reclaim::disk_usage(&from.join(r)))
            .sum();
        let cuts = cut_list(&from, &rels, &workspace_names(ws));
        let mut size = copied.saturating_sub(cuts.iter().map(|(_, b)| b).sum::<u64>());
        if size > s.max_bytes {
            return Err(format!(
                "{} MiB is more than the cap of the cache",
                size >> 20
            ));
        }
        let pieces: Vec<Piece> = rels
            .iter()
            .map(|r| Piece {
                from: from.join(r),
                to: tmp.join("target").join(r),
                dir: std::fs::symlink_metadata(from.join(r)).is_ok_and(|m| m.is_dir()),
            })
            .collect();
        copy_pieces(ctx, s, &pieces, copied)?;
        // out of the copy, never the job's own target/
        for (rel, bytes) in &cuts {
            let at = tmp.join("target").join(rel);
            let gone = if std::fs::symlink_metadata(&at).is_ok_and(|m| m.is_dir()) {
                std::fs::remove_dir_all(&at)
            } else {
                std::fs::remove_file(&at)
            };
            if gone.is_err() {
                size += bytes;
            }
        }
        Ok(size)
    })
}

/// Make the entry `key`, if there is none: one writer per key at a time,
/// across threads and processes (the ones that waited find the entry the
/// first one made), in a temporary entry that `fill` fills and that is
/// renamed into place with its marker. `fill` returns the size to record, or
/// why there is no entry. `record` (see [`INPUTS`]) goes beside the marker.
/// `seq` tells apart the temporary names of the threads of one process.
pub(crate) fn commit_entry(
    s: &Settings,
    key: &str,
    seq: usize,
    record: Option<String>,
    fill: impl FnOnce(&Path) -> Result<u64, String>,
) -> Save {
    let entry = s.dir.join(key);
    if let Err(e) = std::fs::create_dir_all(&s.dir) {
        return Save::Skipped(format!("{}: {e}", s.dir.display()));
    }
    // shards of one job finish together and would each copy the same tree
    let _once = match SaveLock::acquire(save_lock_path(&s.dir, key)) {
        Ok(l) => l,
        Err(e) => return Save::Skipped(format!("lock: {e}")),
    };
    if entry.exists() {
        return Save::Exists;
    }
    let tmp = s
        .dir
        .join(format!("{key}.tmp-{}-{seq}", std::process::id()));
    let _lock = match TmpLock::acquire(&tmp) {
        Ok(l) => l,
        Err(e) => return Save::Skipped(format!("lock: {e}")),
    };
    // held until this returns; the entry is renamed or moved away before
    let fail = |why: String| {
        if tmp.exists() {
            let _ = crate::git::move_to_trash(&tmp, &s.trash);
        }
        Save::Skipped(why)
    };
    if tmp.exists() {
        // a dead writer's of the same name
        if crate::git::move_to_trash(&tmp, &s.trash).is_none() {
            return Save::Skipped(format!("{}: cannot be moved to the trash", tmp.display()));
        }
    }
    if let Err(e) = std::fs::create_dir(&tmp) {
        return Save::Skipped(format!("{}: {e}", tmp.display()));
    }
    let size = match fill(&tmp) {
        Ok(size) => size,
        Err(why) => return fail(why),
    };
    if let Err(e) = std::fs::write(tmp.join(MARKER), size.to_string()) {
        return fail(format!("{MARKER}: {e}"));
    }
    // only for a reader: an entry without it is as good
    if let Some(r) = record {
        let _ = std::fs::write(tmp.join(INPUTS), r);
    }
    match std::fs::rename(&tmp, &entry) {
        Ok(()) => Save::Saved,
        // another job saved the key first
        Err(_) if entry.exists() => {
            let _ = fail(String::new());
            Save::Exists
        }
        Err(e) => fail(format!("rename: {e}")),
    }
}

// ------------------------------------------------------------- listing

#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    pub key: String,
    pub bytes: u64,
    pub used: SystemTime,
}

fn is_tmp(name: &str) -> bool {
    name.contains(".tmp-")
}

/// Whether `name` is that of an entry ([`key`]: 64 lowercase hex digits) or
/// of a temporary one (`<key>.tmp-<pid>-<seq>`), and nothing else.
pub fn is_entry_name(name: &str) -> bool {
    let is_key =
        |s: &str| s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    let digits = |s: &str| !s.is_empty() && s.len() <= 20 && s.bytes().all(|b| b.is_ascii_digit());
    match name.split_once(".tmp-") {
        None => is_key(name),
        Some((key, rest)) => {
            is_key(key)
                && rest
                    .split_once('-')
                    .is_some_and(|(pid, seq)| digits(pid) && digits(seq))
        }
    }
}

/// The entries of the cache (not the temporary ones, nor anything that is
/// not an entry: those have the marker file), as they are on disk.
pub fn entries(dir: &Path) -> Vec<Entry> {
    let mut v = Vec::new();
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        if is_tmp(&name) || !e.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        let path = e.path();
        if !path.join(MARKER).is_file() {
            continue;
        }
        let used = std::fs::metadata(path.join(MARKER))
            .and_then(|m| m.modified())
            .or_else(|_| e.metadata().and_then(|m| m.modified()))
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let bytes = marker_size(&path).unwrap_or_else(|| crate::reclaim::disk_usage(&path));
        v.push(Entry {
            key: name,
            bytes,
            used,
        });
    }
    v
}

/// The keys to remove so that the rest, with `extra` bytes that are not
/// entries (temporary ones), fits in `max_bytes`: the least recently used
/// first. `keep` is never chosen.
pub fn lru_victims(
    entries: &[Entry],
    extra: u64,
    max_bytes: u64,
    keep: Option<&str>,
) -> Vec<String> {
    let mut total: u64 = extra + entries.iter().map(|e| e.bytes).sum::<u64>();
    let mut by_age: Vec<&Entry> = entries.iter().collect();
    by_age.sort_by(|a, b| a.used.cmp(&b.used).then_with(|| a.key.cmp(&b.key)));
    let mut out = Vec::new();
    for e in by_age {
        if total <= max_bytes {
            break;
        }
        if keep == Some(e.key.as_str()) {
            continue;
        }
        total = total.saturating_sub(e.bytes);
        out.push(e.key.clone());
    }
    out
}

/// What [`prune`] and [`clear`] did.
#[derive(Debug, Default, PartialEq)]
pub struct Pruned {
    /// entries (and dead temporary ones) moved to the trash
    pub removed: usize,
    /// what could not be done: those stay where they are
    pub warnings: Vec<String>,
    /// the entry that was just saved had to go too: it alone was over the cap
    pub evicted_keep: bool,
}

/// The lock on the entry `key` of `dir` that a reader holds, shared, while
/// it copies out of the entry (see [`WaitLock::acquire_shared`]). A removal
/// takes it, exclusive, without waiting ([`remove_entry`]): an entry being
/// read is left where it is.
pub(crate) fn use_lock_path(dir: &Path, key: &str) -> PathBuf {
    dir.join(format!("{key}.use-lock"))
}

/// The use lock of an entry held exclusively by its removal. The file goes
/// when it is dropped, before the lock is let go: a reader that waited on it
/// opens it again ([`WaitLock::acquire_shared`]) and finds the entry gone.
struct UseLock {
    path: PathBuf,
    /// `None` when the file could not be made (a full or read-only disk): a
    /// reader could not have made it either, and the removal goes on as
    /// without the lock
    _file: Option<std::fs::File>,
}

impl UseLock {
    /// `None` when a reader holds it.
    fn try_take(path: PathBuf) -> Option<UseLock> {
        let Ok(f) = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
        else {
            return Some(UseLock { path, _file: None });
        };
        fs2::FileExt::try_lock_exclusive(&f).ok()?;
        // a lock on a file that is no longer at `path` guards nothing
        std::fs::metadata(&path)
            .is_ok_and(|m| same_file(&m, &f))
            .then_some(UseLock {
                path,
                _file: Some(f),
            })
    }
}

impl Drop for UseLock {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Move `path` to the trash and start emptying it. Nothing is deleted in
/// place: when the move fails, or the entry is being read, the entry stays.
pub(crate) fn remove_entry(ctx: &ExecContext, s: &Settings, path: &Path) -> Result<(), String> {
    let key = path
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|n| !is_tmp(n));
    let _use = match key {
        Some(key) => Some(
            UseLock::try_take(use_lock_path(&s.dir, key))
                .ok_or_else(|| format!("{}: in use", path.display()))?,
        ),
        None => None,
    };
    if crate::git::move_to_trash(path, &s.trash).is_none() {
        return Err(format!("{}: cannot be moved to the trash", path.display()));
    }
    crate::git::empty_trash(ctx, &s.trash);
    Ok(())
}

/// Reap the temporary entries of writers that are gone (and their lock files).
/// Returns what the ones still being written take.
fn reap_tmps(ctx: &ExecContext, s: &Settings, any_age: bool, out: &mut Pruned) -> u64 {
    let mut live = 0;
    for e in std::fs::read_dir(&s.dir).into_iter().flatten().flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        if !is_tmp(&name) {
            continue;
        }
        let path = e.path();
        if let Some(base) = name.strip_suffix(".lock") {
            // a lock file whose temporary entry is gone
            if !s.dir.join(base).exists() {
                if let Some(d) = dead_tmp(&s.dir.join(base), true) {
                    d.done();
                }
            }
            continue;
        }
        if !e.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        match dead_tmp(&path, any_age) {
            Some(d) => match remove_entry(ctx, s, &path) {
                Ok(()) => {
                    out.removed += 1;
                    d.done();
                }
                Err(w) => out.warnings.push(w),
            },
            None => live += crate::reclaim::disk_usage(&path),
        }
    }
    live
}

/// Remove the least recently used entries until the cache (the temporary
/// entries being written count) fits its cap, and the temporary entries of
/// jobs that died. When only the entry `keep` is left and the cache is still
/// over the cap, that goes too (`evicted_keep`).
pub fn prune(ctx: &ExecContext, s: &Settings, keep: Option<&str>) -> Pruned {
    let mut out = Pruned::default();
    if let Some(k) = keep {
        drop_generations(ctx, s, k, recorded_scope, &mut out);
    }
    let live = reap_tmps(ctx, s, false, &mut out);
    // the use locks nobody holds (of entries that went while a reader waited)
    sweep_unlocked(&s.dir, "", ".use-lock");
    let es = entries(&s.dir);
    let mut total: u64 = live + es.iter().map(|e| e.bytes).sum::<u64>();
    // an older entry that had to stay (being read, or not moved): the new one
    // is not over the cap alone, and is kept
    let mut stayed = false;
    for k in lru_victims(&es, live, s.max_bytes, keep) {
        match remove_entry(ctx, s, &s.dir.join(&k)) {
            Ok(()) => {
                out.removed += 1;
                total = total.saturating_sub(es.iter().find(|e| e.key == k).map_or(0, |e| e.bytes));
            }
            Err(w) => {
                stayed = true;
                out.warnings.push(w);
            }
        }
    }
    if total > s.max_bytes && !stayed {
        if let Some(k) = keep.filter(|k| s.dir.join(k).is_dir()) {
            match remove_entry(ctx, s, &s.dir.join(k)) {
                Ok(()) => {
                    out.removed += 1;
                    out.evicted_keep = true;
                    out.warnings.push(format!(
                        "the cache is over its cap ({} MiB) with the new entry alone: it is not kept",
                        s.max_bytes >> 20
                    ));
                }
                Err(w) => out.warnings.push(w),
            }
        }
    }
    out
}

/// Remove the entries of the scope of `keep` (as `scope` reads it from an
/// entry) past the newest [`Settings::generations`], `keep` counting as the
/// newest. Entries without a scope are not touched.
pub(crate) fn drop_generations(
    ctx: &ExecContext,
    s: &Settings,
    keep: &str,
    scope: impl Fn(&Path) -> Option<String>,
    out: &mut Pruned,
) {
    if s.generations == 0 {
        return;
    }
    let Some(mine) = scope(&s.dir.join(keep)) else {
        return;
    };
    let same: Vec<(String, SystemTime)> = entries(&s.dir)
        .into_iter()
        .filter(|e| scope(&s.dir.join(&e.key)).as_deref() == Some(mine.as_str()))
        .map(|e| (e.key, e.used))
        .collect();
    for k in crate::cache_trim::older_generations(&same, keep, s.generations) {
        match remove_entry(ctx, s, &s.dir.join(&k)) {
            Ok(()) => out.removed += 1,
            Err(w) => out.warnings.push(w),
        }
    }
}

/// Remove every entry and every temporary entry whose writer is gone
/// (`local-ci cache prune --build`). Nothing else in the directory is touched.
pub fn clear(ctx: &ExecContext, s: &Settings) -> Pruned {
    let mut out = Pruned::default();
    reap_tmps(ctx, s, true, &mut out);
    for e in entries(&s.dir) {
        match remove_entry(ctx, s, &s.dir.join(&e.key)) {
            Ok(()) => out.removed += 1,
            Err(w) => out.warnings.push(w),
        }
    }
    out
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests build their own commands
mod tests {
    #[test]
    fn a_tool_s_many_lines_become_a_few_and_a_count() {
        assert_eq!(summarize(b""), "");
        assert_eq!(summarize(b"a\n\nb\n"), "a; b");
        assert_eq!(summarize(b"1\n2\n3\n"), "1; 2; 3");
        assert_eq!(
            summarize(b"1\n2\n3\n4\n5\n"),
            "1; 2; 3; ... and 2 more lines"
        );
        let long = "x".repeat(1000);
        assert_eq!(summarize(long.as_bytes()).len(), 300);
        let many: String = (0..50_000).map(|i| format!("line {i}\n")).collect();
        assert!(summarize(many.as_bytes()).len() < 100);
    }

    use super::*;

    fn inputs() -> KeyInputs {
        KeyInputs {
            rustc: "rustc 1.100.0".into(),
            cargo: "cargo 1.100.0".into(),
            os_arch: "macos-aarch64".into(),
            locks: vec![("Cargo.lock".into(), "aa".into())],
            job: ".github/workflows/ci.yml#test".into(),
            env: vec![("RUSTFLAGS".into(), "-D warnings".into())],
            files: vec![("rust-toolchain.toml".into(), "t1".into())],
            matrix: "{\"os\":\"linux\"}".into(),
        }
    }

    #[test]
    fn the_key_is_stable_and_changes_with_each_input() {
        let base = key(&inputs());
        assert_eq!(base, key(&inputs()));
        assert_eq!(base.len(), 64);
        let changed = [
            KeyInputs {
                rustc: "rustc 1.101.0".into(),
                ..inputs()
            },
            KeyInputs {
                cargo: "cargo 1.101.0".into(),
                ..inputs()
            },
            KeyInputs {
                os_arch: "linux-x86_64".into(),
                ..inputs()
            },
            KeyInputs {
                locks: vec![("Cargo.lock".into(), "bb".into())],
                ..inputs()
            },
            KeyInputs {
                locks: vec![
                    ("Cargo.lock".into(), "aa".into()),
                    ("x/Cargo.lock".into(), "aa".into()),
                ],
                ..inputs()
            },
            KeyInputs {
                job: ".github/workflows/ci.yml#lint".into(),
                ..inputs()
            },
            KeyInputs {
                env: vec![("RUSTFLAGS".into(), "-C opt-level=3".into())],
                ..inputs()
            },
            KeyInputs {
                env: vec![],
                ..inputs()
            },
            KeyInputs {
                files: vec![("rust-toolchain.toml".into(), "t2".into())],
                ..inputs()
            },
            KeyInputs {
                files: vec![],
                ..inputs()
            },
            KeyInputs {
                files: vec![
                    ("rust-toolchain.toml".into(), "t1".into()),
                    (".cargo/config.toml".into(), "c".into()),
                ],
                ..inputs()
            },
            KeyInputs {
                matrix: "{\"os\":\"macos\"}".into(),
                ..inputs()
            },
        ];
        for (n, c) in changed.iter().enumerate() {
            assert_ne!(base, key(c), "input {n} did not change the key");
        }
    }

    #[test]
    fn parts_do_not_run_together() {
        let a = KeyInputs {
            rustc: "ab".into(),
            cargo: "c".into(),
            ..KeyInputs::default()
        };
        let b = KeyInputs {
            rustc: "a".into(),
            cargo: "bc".into(),
            ..KeyInputs::default()
        };
        assert_ne!(key(&a), key(&b));
    }

    #[test]
    fn only_the_variables_that_change_a_build_are_in_the_key() {
        let ws = Path::new("/w/run1");
        let vars = [
            ("RUSTFLAGS", "-C link-arg=-L/w/run1/lib"),
            ("RUSTDOCFLAGS", "-D warnings"),
            ("CARGO_INCREMENTAL", "0"),
            ("CARGO_BUILD_JOBS", "4"),
            ("NEXTEST_TEST_THREADS", "4"),
            ("RUST_TEST_THREADS", "4"),
            ("CARGO_TERM_COLOR", "always"),
            ("RUSTC_WRAPPER", "sccache"),
            ("LLVM_PROFILE_FILE", "x.profraw"),
            ("CARGO_LLVM_COV_TARGET_DIR", "t"),
            ("PATH", "/usr/bin"),
            ("HOME", "/h"),
            ("GITHUB_SHA", "abc"),
        ];
        let env = build_env(vars, ws);
        let names: Vec<&str> = env.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(
            names,
            [
                "CARGO_INCREMENTAL",
                "CARGO_LLVM_COV_TARGET_DIR",
                "LLVM_PROFILE_FILE",
                "RUSTC_WRAPPER",
                "RUSTDOCFLAGS",
                "RUSTFLAGS"
            ]
        );
        // the path of the worktree is not part of a value
        assert_eq!(
            env.iter().find(|(k, _)| k == "RUSTFLAGS").unwrap().1,
            "-C link-arg=-L<workspace>/lib"
        );
        // and the same flags from another worktree give the same key
        let other = build_env(
            [("RUSTFLAGS", "-C link-arg=-L/w/run2/lib")],
            Path::new("/w/run2"),
        );
        assert_eq!(
            other[0].1,
            env.iter().find(|(k, _)| k == "RUSTFLAGS").unwrap().1
        );
        assert!(!moves_target(&env));
        assert!(moves_target(&build_env([("CARGO_TARGET_DIR", "/t")], ws)));
    }

    #[test]
    fn only_the_lock_at_the_root_counts() {
        let t = tempfile::tempdir().unwrap();
        let p = t.path();
        assert!(lock_digests(p).is_empty());
        std::fs::write(p.join("Cargo.lock"), "a").unwrap();
        std::fs::create_dir_all(p.join("sub")).unwrap();
        std::fs::write(p.join("sub/Cargo.lock"), "b").unwrap();
        let locks = lock_digests(p);
        let names: Vec<&str> = locks.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, ["Cargo.lock"]);
        // the content is what counts
        std::fs::write(p.join("Cargo.lock"), "changed").unwrap();
        assert_ne!(locks[0].1, lock_digests(p)[0].1);
        assert!(applies(p) == p.join("Cargo.toml").is_file());
    }

    fn touch_files(root: &Path, files: &[&str]) {
        for f in files {
            let p = root.join(f);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, "x").unwrap();
        }
    }

    #[test]
    fn only_what_cargo_owns_is_allowed() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path().join("target");
        touch_files(
            &d,
            &[
                "CACHEDIR.TAG",
                ".rustc_info.json",
                "debug/.fingerprint/a/x",
                "debug/deps/libfoo.rlib",
                "debug/build/b/out",
                "debug/.cargo-lock",
                "debug/incremental/foo-1/a.o",
                // the layout of the newer cargo: no deps, no .fingerprint
                "bench/.cargo-build-lock",
                "bench/build/p/h/out/x",
                "bench/examples/e",
                "debug/examples/ex",
                "debug/myapp",
                "release/.fingerprint/a/x",
                "release/deps/libfoo.rlib",
                "x86_64-unknown-linux-gnu/debug/.fingerprint/a/x",
                "x86_64-unknown-linux-gnu/debug/deps/libfoo.rlib",
                "x86_64-unknown-linux-gnu/debug/incremental/i",
                "llvm-cov-target/debug/.fingerprint/a/x",
                "llvm-cov-target/CACHEDIR.TAG",
                // a target directory of a tool, whatever its name
                "somename/CACHEDIR.TAG",
                "somename/debug/.fingerprint/a/x",
                "llvm-cov-target/debug/deps/default_1.profraw",
                "nextest/default/junit.xml",
                "tmp/x",
                "criterion/report/index.html",
                "doc/foo/index.html",
                "mutants.out/log",
                "lcov.info",
                "default.profdata",
            ],
        );
        let got: Vec<String> = allowed(&d)
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        let want = [
            ".rustc_info.json",
            "CACHEDIR.TAG",
            "debug/deps",
            "debug/build",
            "debug/.fingerprint",
            "debug/.cargo-lock",
            "bench/build",
            "bench/.cargo-build-lock",
            "release/deps",
            "release/.fingerprint",
            "x86_64-unknown-linux-gnu/debug/deps",
            "x86_64-unknown-linux-gnu/debug/.fingerprint",
        ];
        let mut got_sorted = got.clone();
        got_sorted.sort();
        let mut want_sorted: Vec<String> = want.iter().map(|w| w.to_string()).collect();
        want_sorted.sort();
        assert_eq!(got_sorted, want_sorted, "{got:?}");
    }

    fn entry(key: &str, bytes: u64, age: u64) -> Entry {
        Entry {
            key: key.into(),
            bytes,
            used: SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000 - age),
        }
    }

    #[test]
    fn the_least_recently_used_entries_go_first() {
        let es = [
            entry("a", 10, 300),
            entry("b", 10, 100),
            entry("c", 10, 200),
        ];
        assert!(lru_victims(&es, 0, 30, None).is_empty());
        assert_eq!(lru_victims(&es, 0, 20, None), ["a"]);
        assert_eq!(lru_victims(&es, 0, 10, None), ["a", "c"]);
        assert_eq!(lru_victims(&es, 0, 0, None), ["a", "c", "b"]);
        // the entry just saved stays
        assert_eq!(lru_victims(&es, 0, 20, Some("a")), ["c"]);
        // what is being written counts
        assert_eq!(lru_victims(&es, 10, 30, None), ["a"]);
    }

    #[test]
    fn the_summary_counts_jobs() {
        let j = |r, s| JobCache {
            key: "k".into(),
            restored: r,
            saved: s,
        };
        assert_eq!(summary([j(false, false)].iter()), "");
        assert_eq!(
            summary([j(true, false), j(true, true), j(false, false)].iter()),
            "build cache  restored 2 · saved 1"
        );
    }

    fn ctx() -> ExecContext {
        ExecContext::new(
            [("PATH", "/usr/bin:/bin")]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    fn settings(root: &Path) -> Settings {
        Settings {
            dir: root.join("cache/build"),
            trash: root.join("cache/trash"),
            max_bytes: u64::MAX,
            copy_limit: u64::MAX,
            probe_timeout: Duration::from_secs(20),
            generations: DEFAULT_GENERATIONS,
            repo: "repo".into(),
        }
    }

    /// A target with what cargo owns and what it does not.
    fn make_target(ws: &Path) {
        touch_files(
            &ws.join("target"),
            &[
                "debug/.fingerprint/dep-1/x",
                "debug/deps/lib.rlib",
                "debug/incremental/x",
                "tmp/x",
                "nextest/y",
            ],
        );
        std::fs::write(ws.join("target/debug/deps/lib.rlib"), "lib").unwrap();
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(dir)
            .map(|d| {
                d.flatten()
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default();
        v.sort();
        v
    }

    #[test]
    fn a_saved_target_is_restored_without_what_cargo_does_not_own() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let (a, b) = (t.path().join("a"), t.path().join("b"));
        make_target(&a);
        std::fs::create_dir_all(&b).unwrap();
        let c = ctx();
        assert_eq!(restore(&c, &s, "k", &b), Restore::Miss);
        assert_eq!(save(&c, &s, "k", &a, 0), Save::Saved);
        // the job's own target is as it was
        assert!(a.join("target/debug/incremental/x").exists());
        assert_eq!(save(&c, &s, "k", &a, 1), Save::Exists);
        assert_eq!(restore(&c, &s, "k", &b), Restore::Restored);
        assert_eq!(
            std::fs::read_to_string(b.join("target/debug/deps/lib.rlib")).unwrap(),
            "lib"
        );
        assert!(b.join("target/debug/.fingerprint/dep-1/x").exists());
        assert!(!b.join("target/debug/incremental").exists());
        assert!(!b.join("target/tmp").exists());
        assert!(!b.join("target/nextest").exists());
        // not over a target that is there
        assert!(matches!(restore(&c, &s, "k", &b), Restore::Skipped(_)));
        // no temporary entry, and no lock file, is left
        assert_eq!(names(&s.dir), ["k"]);
        let es = entries(&s.dir);
        assert_eq!(es.len(), 1);
        assert!(es[0].bytes > 0);
    }

    #[test]
    fn an_entry_records_the_digests_of_its_key_and_its_scope() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let (a, b) = (t.path().join("a"), t.path().join("b"));
        make_target(&a);
        std::fs::create_dir_all(&b).unwrap();
        let mut i = inputs();
        i.env = vec![("CARGO_REGISTRY_TOKEN".into(), "s3cr3t-token".into())];
        let c = ctx();
        assert_eq!(save_with(&c, &s, "k", &a, 0, Some(&i)), Save::Saved);
        let text = std::fs::read_to_string(s.dir.join("k").join(INPUTS)).unwrap();
        // names in clear, values only as digests
        assert!(text.contains("CARGO_REGISTRY_TOKEN"));
        assert!(!text.contains("s3cr3t-token"));
        let v: serde_json::Value = serde_json::from_str(&text).unwrap();
        let sha = |t: &str| hex(&Sha256::digest(t.as_bytes()));
        assert_eq!(v["parts"]["rustc"], sha("rustc 1.100.0"));
        assert_eq!(v["parts"]["matrix"], sha("{\"os\":\"linux\"}"));
        assert_eq!(v["scope"], scope_of(&s.repo, &i));
        assert_eq!(
            v["parts"]["env"]["CARGO_REGISTRY_TOKEN"],
            sha("CARGO_REGISTRY_TOKEN=s3cr3t-token")
        );
        assert_eq!(v["parts"]["locks"]["Cargo.lock"], sha("Cargo.lock=aa"));
        assert_eq!(
            v["parts"]["files"]["rust-toolchain.toml"],
            sha("rust-toolchain.toml=t1")
        );
        for part in ["schema", "cargo", "os", "job"] {
            assert!(v["parts"][part].is_string(), "{part}");
        }
        // the entry is listed, restored without the file, and pruned whole
        assert_eq!(entries(&s.dir).len(), 1);
        assert_eq!(restore(&c, &s, "k", &b), Restore::Restored);
        assert!(!b.join("target").join(INPUTS).exists());
        assert!(!allowed(&a.join("target"))
            .iter()
            .any(|p| p.ends_with(INPUTS)));
        // an entry without the file (an older one) is as good
        std::fs::remove_file(s.dir.join("k").join(INPUTS)).unwrap();
        assert_eq!(entries(&s.dir).len(), 1);
        let d = t.path().join("d");
        std::fs::create_dir_all(&d).unwrap();
        assert_eq!(restore(&c, &s, "k", &d), Restore::Restored);
        // two different inputs differ in exactly the part that changed
        let mut j = i.clone();
        j.matrix = "{\"os\":\"mac\"}".into();
        let (x, y) = (inputs_record(&i, Some("s")), inputs_record(&j, None));
        assert_ne!(x["parts"]["matrix"], y["parts"]["matrix"]);
        assert_eq!(x["parts"]["rustc"], y["parts"]["rustc"]);
        assert_eq!(
            (x["scope"].as_str(), y["scope"].is_null()),
            (Some("s"), true)
        );
    }

    #[test]
    fn a_target_without_what_cargo_owns_is_not_saved() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let a = t.path().join("a");
        touch_files(&a.join("target"), &["tmp/x"]);
        assert!(matches!(save(&ctx(), &s, "k", &a, 0), Save::Skipped(_)));
        // the files at the root alone are not an entry either
        touch_files(&a.join("target"), &["CACHEDIR.TAG", ".rustc_info.json"]);
        assert!(matches!(save(&ctx(), &s, "k", &a, 0), Save::Skipped(_)));
        assert!(!s.dir.join("k").exists());
    }

    #[test]
    fn a_copy_that_is_not_a_clone_is_skipped_above_the_limit() {
        let t = tempfile::tempdir().unwrap();
        let mut s = settings(t.path());
        let a = t.path().join("a");
        make_target(&a);
        std::fs::write(a.join("target/debug/deps/big"), vec![0u8; 8192]).unwrap();
        s.copy_limit = 0;
        let c = ctx();
        // on a file system that clones, this is saved; on one that does not, skipped
        // and nothing is left behind either way
        match save(&c, &s, "k", &a, 0) {
            Save::Saved => assert!(s.dir.join("k").is_dir()),
            Save::Skipped(_) => assert!(!s.dir.join("k").exists()),
            Save::Exists => unreachable!(),
        }
        assert!(names(&s.dir).iter().all(|n| !n.contains(".tmp-")));
    }

    fn fake_entry(s: &Settings, k: &str, bytes: u64, age: u64) {
        let p = s.dir.join(k);
        std::fs::create_dir_all(p.join("target")).unwrap();
        std::fs::write(p.join(MARKER), bytes.to_string()).unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(p.join(MARKER))
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(age))
            .unwrap();
    }

    #[test]
    fn what_the_cache_moves_to_the_trash_is_emptied_from_it() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let k = key(&inputs());
        let tmp = format!("{k}.tmp-{}-3", std::process::id());
        let mut moved = Vec::new();
        for name in [k.as_str(), tmp.as_str()] {
            let p = s.dir.join(name);
            std::fs::create_dir_all(p.join("target/debug")).unwrap();
            moved.push(crate::git::move_to_trash(&p, &s.trash).unwrap());
        }
        crate::git::empty_trash_now(&s.trash);
        for p in &moved {
            assert!(!p.exists(), "{} is left in the trash", p.display());
        }
    }

    #[test]
    fn only_the_names_of_entries_are_entry_names() {
        let k = "a".repeat(64);
        assert!(is_entry_name(&k));
        assert!(is_entry_name(&format!("{k}.tmp-42-0")));
        for not in [
            "a".repeat(63),
            "a".repeat(65),
            "A".repeat(64),
            "g".repeat(64),
            format!("{k}.tmp-"),
            format!("{k}.tmp-42"),
            format!("{k}.tmp-x-0"),
            format!("{k}.old"),
            "old".to_string(),
        ] {
            assert!(!is_entry_name(&not), "{not}");
        }
    }

    #[test]
    fn prune_removes_the_oldest_to_fit_and_the_dead_temporaries() {
        let t = tempfile::tempdir().unwrap();
        let mut s = settings(t.path());
        std::fs::create_dir_all(&s.dir).unwrap();
        fake_entry(&s, "old", 1000, 100);
        fake_entry(&s, "new", 1000, 10);
        // a temporary entry of a version that did not lock, old
        let dead = s.dir.join("zz.tmp-1-0");
        std::fs::create_dir_all(&dead).unwrap();
        std::fs::File::open(&dead)
            .unwrap()
            .set_modified(SystemTime::now() - 2 * STALE_TMP)
            .unwrap();
        // one that is young, without a lock
        let young = s.dir.join("yy.tmp-2-0");
        std::fs::create_dir_all(&young).unwrap();
        // the young temporary entry counts by its size on disk, which differs
        // by platform (an empty directory takes 0 blocks on APFS, 4 KiB on
        // ext4): the cap leaves room for it and one 1000-byte entry, not two
        s.max_bytes = 1500 + crate::reclaim::disk_usage(&young);
        let c = ctx();
        let p = prune(&c, &s, None);
        assert_eq!(p.removed, 2, "{p:?}");
        assert!(p.warnings.is_empty(), "{p:?}");
        assert!(!s.dir.join("old").exists());
        assert!(s.dir.join("new").exists());
        assert!(!dead.exists());
        assert!(young.exists());
        // a file that is not the cache's is not touched by clear
        std::fs::write(s.dir.join("foreign.txt"), "x").unwrap();
        std::fs::create_dir_all(s.dir.join("foreign-dir")).unwrap();
        let p = clear(&c, &s);
        // `new` and the young temporary entry (no writer holds it)
        assert_eq!(p.removed, 2, "{p:?}");
        assert!(entries(&s.dir).is_empty());
        assert!(!young.exists());
        assert!(s.dir.join("foreign.txt").exists());
        assert!(s.dir.join("foreign-dir").exists());
    }

    #[test]
    fn a_temporary_entry_that_a_writer_holds_is_not_reaped() {
        let t = tempfile::tempdir().unwrap();
        let mut s = settings(t.path());
        std::fs::create_dir_all(&s.dir).unwrap();
        let tmp = s.dir.join("k.tmp-9-0");
        std::fs::create_dir_all(&tmp).unwrap();
        std::fs::write(tmp.join("f"), "x").unwrap();
        // old by every clock
        std::fs::File::open(&tmp)
            .unwrap()
            .set_modified(SystemTime::now() - 2 * STALE_TMP)
            .unwrap();
        let lock = TmpLock::acquire(&tmp).unwrap();
        let c = ctx();
        assert_eq!(prune(&c, &s, None).removed, 0);
        assert!(tmp.join("f").exists());
        assert_eq!(clear(&c, &s).removed, 0);
        assert!(tmp.join("f").exists());
        // what it holds counts against the cap
        fake_entry(&s, "e", 1000, 10);
        s.max_bytes = 1000;
        assert!(crate::reclaim::disk_usage(&tmp) > 0);
        assert_eq!(prune(&c, &s, None).removed, 1);
        assert!(!s.dir.join("e").exists());
        // the writer is done: the lock goes and the next prune reaps it
        drop(lock);
        assert!(!lock_path(&tmp).exists());
        assert!(tmp.exists());
        // no lock file and old: reaped by age
        assert_eq!(prune(&c, &s, None).removed, 1);
        assert!(!tmp.exists());
    }

    #[test]
    fn a_stale_unlocked_temporary_entry_is_reaped_with_its_lock_file() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        std::fs::create_dir_all(&s.dir).unwrap();
        let tmp = s.dir.join("k.tmp-9-0");
        std::fs::create_dir_all(&tmp).unwrap();
        // the writer died: the file is there, nobody holds it. Young by the clock.
        std::fs::write(lock_path(&tmp), "").unwrap();
        // and a lock file whose directory is gone
        let orphan = lock_path(&s.dir.join("j.tmp-9-1"));
        std::fs::write(&orphan, "").unwrap();
        let p = prune(&ctx(), &s, None);
        assert_eq!(p.removed, 1, "{p:?}");
        assert!(!tmp.exists());
        assert!(!lock_path(&tmp).exists());
        assert!(!orphan.exists());
    }

    #[test]
    fn a_cache_still_over_its_cap_drops_the_entry_just_saved() {
        let t = tempfile::tempdir().unwrap();
        let mut s = settings(t.path());
        std::fs::create_dir_all(&s.dir).unwrap();
        fake_entry(&s, "other", 400, 100);
        fake_entry(&s, "fresh", 1000, 0);
        s.max_bytes = 500;
        let p = prune(&ctx(), &s, Some("fresh"));
        assert!(p.evicted_keep, "{p:?}");
        assert_eq!(p.removed, 2);
        assert_eq!(p.warnings.len(), 1);
        assert!(entries(&s.dir).is_empty());
        // within the cap: kept
        fake_entry(&s, "fresh", 400, 0);
        let p = prune(&ctx(), &s, Some("fresh"));
        assert!(!p.evicted_keep && p.removed == 0, "{p:?}");
    }

    #[test]
    fn an_entry_that_cannot_be_moved_to_the_trash_stays() {
        let t = tempfile::tempdir().unwrap();
        let mut s = settings(t.path());
        std::fs::create_dir_all(&s.dir).unwrap();
        fake_entry(&s, "old", 1000, 100);
        fake_entry(&s, "new", 1000, 10);
        // the trash is a file: nothing can be moved into it
        std::fs::write(&s.trash, "").unwrap();
        s.max_bytes = 1000;
        let p = prune(&ctx(), &s, None);
        assert_eq!(p.removed, 0, "{p:?}");
        assert_eq!(p.warnings.len(), 1);
        assert!(s.dir.join("old").join("target").is_dir());
        assert_eq!(clear(&ctx(), &s).removed, 0);
        assert!(s.dir.join("new").exists());
    }

    #[test]
    fn restoring_touches_the_entry() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let (a, b) = (t.path().join("a"), t.path().join("b"));
        make_target(&a);
        std::fs::create_dir_all(&b).unwrap();
        let c = ctx();
        assert_eq!(save(&c, &s, "k", &a, 0), Save::Saved);
        let marker = s.dir.join("k").join(MARKER);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&marker)
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(86_400))
            .unwrap();
        assert_eq!(restore(&c, &s, "k", &b), Restore::Restored);
        let age = std::fs::metadata(&marker)
            .unwrap()
            .modified()
            .unwrap()
            .elapsed()
            .unwrap();
        assert!(age < Duration::from_secs(60));
    }

    #[test]
    fn the_environment_sets_the_cache() {
        let dir = Path::new("/c");
        let with = |k: &str, v: &str| {
            ExecContext::new([(k.to_string(), v.to_string())].into_iter().collect())
        };
        let s = Settings::from_ctx(&with("X", "1"), dir, false).unwrap();
        assert_eq!(s.dir, Path::new("/c/build"));
        assert_eq!(s.max_bytes, 8 * 1024 * 1024 * 1024);
        assert_eq!(s.generations, 2);
        assert_eq!(s.repo, "");
        assert_eq!(s.clone().for_repo("r-macos").repo, "r-macos");
        let g =
            |v: &str| Settings::at(&with("LOCAL_CI_BUILD_CACHE_GENERATIONS", v), dir).generations;
        assert_eq!((g("5"), g("0"), g("x")), (5, 0, 2));
        assert_eq!(s.probe_timeout, Duration::from_secs(20));
        assert!(Settings::from_ctx(&with("X", "1"), dir, true).is_none());
        assert!(Settings::from_ctx(&with("LOCAL_CI_NO_BUILD_CACHE", "1"), dir, false).is_none());
        assert!(Settings::from_ctx(&with("LOCAL_CI_NO_BUILD_CACHE", "0"), dir, false).is_some());
        let s =
            Settings::from_ctx(&with("LOCAL_CI_BUILD_CACHE_MAX_GB", "0.5"), dir, false).unwrap();
        assert_eq!(s.max_bytes, 512 * 1024 * 1024);
        // a cap of 0 is a cache that is off (but can still be looked at)
        let zero = with("LOCAL_CI_BUILD_CACHE_MAX_GB", "0");
        assert!(Settings::from_ctx(&zero, dir, false).is_none());
        assert_eq!(Settings::at(&zero, dir).max_bytes, 0);
        let s = Settings::from_ctx(
            &with("LOCAL_CI_BUILD_CACHE_PROBE_TIMEOUT_SECS", "2.5"),
            dir,
            false,
        )
        .unwrap();
        assert_eq!(s.probe_timeout, Duration::from_millis(2500));
    }

    fn fake_tool(dir: &Path, name: &str, body: &str) {
        crate::fake_exec::write_executable(&dir.join(name), format!("#!/bin/sh\n{body}\n"), 0o755);
    }

    #[test]
    fn the_toolchain_probe_is_bounded_and_does_not_install() {
        let t = tempfile::tempdir().unwrap();
        let bin = t.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        // prints what rustup would be told, to see it is told not to install
        fake_tool(&bin, "rustc", "echo \"rustc 1 auto=$RUSTUP_AUTO_INSTALL\"");
        fake_tool(&bin, "cargo", "echo cargo 1");
        let path = format!("{}:/usr/bin:/bin", bin.display());
        let c = ctx();
        let (r, k) = toolchain(&c, t.path(), &path, Duration::from_secs(20)).unwrap();
        assert_eq!(r, "rustc 1 auto=0");
        assert_eq!(k, "cargo 1");
        // too slow
        fake_tool(&bin, "rustc", "sleep 30");
        let started = Instant::now();
        let e = toolchain(&c, t.path(), &path, Duration::from_millis(300)).unwrap_err();
        assert!(e.contains("took more than"), "{e}");
        assert!(started.elapsed() < Duration::from_secs(10));
        // failing
        fake_tool(&bin, "rustc", "exit 3");
        assert!(toolchain(&c, t.path(), &path, Duration::from_secs(20)).is_err());
        // missing
        assert!(toolchain(&c, t.path(), "/nonexistent", Duration::from_secs(20)).is_err());
    }

    #[test]
    fn the_files_that_choose_the_toolchain_are_in_the_key() {
        let t = tempfile::tempdir().unwrap();
        assert!(config_digests(t.path()).is_empty());
        std::fs::create_dir_all(t.path().join(".cargo")).unwrap();
        std::fs::write(t.path().join(".cargo/config.toml"), "a").unwrap();
        std::fs::write(t.path().join("rust-toolchain.toml"), "b").unwrap();
        let one = config_digests(t.path());
        assert_eq!(one.len(), 2);
        std::fs::write(t.path().join(".cargo/config.toml"), "c").unwrap();
        assert_ne!(one, config_digests(t.path()));
    }

    fn make_workspace(ws: &Path) {
        touch_files(
            ws,
            &[
                "crates/core/src/lib.rs",
                "crates/old/src/lib.rs",
                "tools/cli/x",
            ],
        );
        std::fs::write(
            ws.join("Cargo.toml"),
            "[package]\nname = \"my-app\"\n[[bin]]\nname = \"tool\"\n\
             [workspace]\nmembers = [\"./crates/*\", \"tools/cli/\", \"missing\"]\nexclude = [\"crates/old\"]\n",
        )
        .unwrap();
        std::fs::write(
            ws.join("crates/core/Cargo.toml"),
            "[package]\nname = \"core-lib\"\n",
        )
        .unwrap();
        std::fs::write(
            ws.join("crates/old/Cargo.toml"),
            "[package]\nname = \"old\"\n",
        )
        .unwrap();
        std::fs::write(
            ws.join("tools/cli/Cargo.toml"),
            "[package]\nname = \"cli\"\n",
        )
        .unwrap();
    }

    #[test]
    fn the_workspace_names_its_root_and_members_but_not_the_excluded() {
        let t = tempfile::tempdir().unwrap();
        make_workspace(t.path());
        let names: Vec<String> = workspace_names(t.path()).into_iter().collect();
        assert_eq!(
            names,
            ["cli", "core-lib", "core_lib", "my-app", "my_app", "tool"]
        );
        // no manifest: nothing is the workspace's
        assert!(workspace_names(&t.path().join("none")).is_empty());
        assert_eq!(
            expand_member(t.path(), "crates/*/src"),
            ["crates/core/src", "crates/old/src"]
        );
        assert!(expand_member(t.path(), ".").is_empty());
    }

    #[test]
    fn an_entry_leaves_out_the_workspace_executables_and_debug_info() {
        use std::os::unix::fs::PermissionsExt;
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let (a, b) = (t.path().join("a"), t.path().join("b"));
        make_workspace(&a);
        let h = "0123456789abcdef";
        let kept = [
            format!("debug/deps/libserde-{h}.rlib"),
            format!("debug/deps/serde-{h}.d"),
            format!("debug/deps/libserde_derive-{h}.dylib"),
            format!("debug/deps/libcore_lib_extra-{h}.rlib"),
            format!("debug/.fingerprint/serde-{h}/lib-serde"),
            format!("debug/.fingerprint/core-lib-extra-{h}/lib"),
            format!("debug/build/my-app-{h}/build-script-build"),
            format!("debug/build/serde-{h}/out/x"),
            // the layout of the newer cargo
            "release/.cargo-build-lock".to_string(),
            format!("release/build/serde/{h}/out/build_script_build"),
            format!("release/build/core-lib-extra/{h}/fingerprint/lib"),
        ];
        let cut = [
            format!("debug/deps/libcore_lib-{h}.rlib"),
            format!("debug/deps/my_app-{h}"),
            format!("debug/deps/my_app-{h}.d"),
            format!("debug/deps/integration-{h}"),
            format!("debug/deps/serde-{h}.dSYM/Contents/x"),
            format!("debug/.fingerprint/core-lib-{h}/lib"),
            format!("debug/.fingerprint/my-app-{h}/bin"),
            format!("release/build/core-lib/{h}/fingerprint/lib"),
            format!("release/build/my-app/{h}/out/my_app-{h}"),
        ];
        let all: Vec<&str> = kept.iter().chain(&cut).map(String::as_str).collect();
        touch_files(&a.join("target"), &all);
        for x in [
            format!("debug/deps/integration-{h}"),
            format!("debug/deps/libserde_derive-{h}.dylib"),
            format!("debug/build/my-app-{h}/build-script-build"),
        ] {
            let p = a.join("target").join(x);
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let c = ctx();
        assert_eq!(save(&c, &s, "k", &a, 0), Save::Saved);
        // the job's own target is as it was
        for f in &all {
            assert!(a.join("target").join(f).exists(), "{f}");
        }
        assert_eq!(restore(&c, &s, "k", &b), Restore::Restored);
        for f in &kept {
            assert!(b.join("target").join(f).exists(), "kept {f}");
        }
        for f in &cut {
            assert!(!b.join("target").join(f).exists(), "cut {f}");
        }
        assert!(!b.join(format!("target/debug/deps/serde-{h}.dSYM")).exists());
        // the size is of what the entry holds (of what cargo owns in it: the
        // directories above take a block each on some file systems)
        let in_entry = s.dir.join("k/target");
        let held: u64 = allowed(&in_entry)
            .iter()
            .map(|r| crate::reclaim::disk_usage(&in_entry.join(r)))
            .sum();
        assert_eq!(entries(&s.dir)[0].bytes, held);
        // the cap is of what is kept, not of what is cut
        let mut small = settings(&t.path().join("small"));
        small.max_bytes = held + held / 2;
        let big = "x".repeat(1 << 20);
        std::fs::write(a.join(format!("target/debug/deps/integration-{h}")), &big).unwrap();
        assert_eq!(save(&c, &small, "k", &a, 0), Save::Saved);
    }

    fn scoped_entry(s: &Settings, k: &str, scope: Option<&str>, age: u64) {
        fake_entry(s, k, 1, age);
        if let Some(sc) = scope {
            std::fs::write(
                s.dir.join(k).join(INPUTS),
                serde_json::json!({ "scope": sc }).to_string(),
            )
            .unwrap();
        }
    }

    #[test]
    fn only_the_newest_generations_of_a_scope_stay() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        scoped_entry(&s, "new", Some("A"), 0);
        scoped_entry(&s, "a1", Some("A"), 10);
        scoped_entry(&s, "a2", Some("A"), 20);
        scoped_entry(&s, "a3", Some("A"), 30);
        scoped_entry(&s, "b1", Some("B"), 40);
        scoped_entry(&s, "b2", Some("B"), 50);
        scoped_entry(&s, "b3", Some("B"), 60);
        scoped_entry(&s, "old", None, 70);
        let p = prune(&ctx(), &s, Some("new"));
        assert_eq!(p.removed, 2);
        assert!(p.warnings.is_empty());
        // another scope and an entry without one are left to the cap
        assert_eq!(names(&s.dir), ["a1", "b1", "b2", "b3", "new", "old"]);
        // a scope's entries all stay when the generations are not limited
        let all = Settings {
            generations: 0,
            ..settings(t.path())
        };
        assert_eq!(prune(&ctx(), &all, Some("b1")).removed, 0);
        // a kept entry without a scope limits nothing
        assert_eq!(prune(&ctx(), &s, Some("old")).removed, 0);
        assert_eq!(prune(&ctx(), &s, None).removed, 0);
        assert_eq!(names(&s.dir).len(), 6);
    }

    #[test]
    fn a_saved_entry_records_its_scope_and_the_scope_tells_jobs_apart() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let a = t.path().join("a");
        make_target(&a);
        let i = inputs();
        assert_eq!(save_with(&ctx(), &s, "k", &a, 0, Some(&i)), Save::Saved);
        let scope = scope_of("repo", &i);
        assert_eq!(recorded_scope(&s.dir.join("k")), Some(scope.clone()));
        assert_eq!(recorded_scope(&s.dir.join("none")), None);
        // a run whose repository is not known records none
        let anon = Settings {
            repo: String::new(),
            ..settings(t.path())
        };
        assert_eq!(save_with(&ctx(), &anon, "k2", &a, 0, Some(&i)), Save::Saved);
        assert_eq!(recorded_scope(&s.dir.join("k2")), None);
        // a new lock, toolchain or variable is a generation of the same scope
        let gen = KeyInputs {
            locks: vec![("Cargo.lock".into(), "bb".into())],
            rustc: "rustc 2".into(),
            env: vec![],
            ..inputs()
        };
        assert_eq!(scope_of("repo", &gen), scope);
        for other in [
            scope_of("other-repo", &i),
            scope_of(
                "repo",
                &KeyInputs {
                    job: "x#y".into(),
                    ..inputs()
                },
            ),
            scope_of(
                "repo",
                &KeyInputs {
                    matrix: "{}".into(),
                    ..inputs()
                },
            ),
            scope_of(
                "repo",
                &KeyInputs {
                    os_arch: "linux-x86_64".into(),
                    ..inputs()
                },
            ),
        ] {
            assert_ne!(other, scope);
        }
    }
    fn old_file(path: &Path, body: &str, secs_ago: u64) -> SystemTime {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
        let at = SystemTime::now() - Duration::from_secs(secs_ago);
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(at)
            .unwrap();
        std::fs::metadata(path).unwrap().modified().unwrap()
    }

    #[test]
    fn a_directory_copied_to_a_new_name_keeps_the_times_of_its_files() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let from = t.path().join("from");
        let at = old_file(&from.join("a/b/f"), "body", 5000);
        let top = old_file(&from.join("g"), "top", 7000);
        let to = t.path().join("deep/new/to");
        let piece = Piece {
            from: from.clone(),
            to: to.clone(),
            dir: true,
        };
        copy_pieces(&ctx(), &s, &[piece], 0).unwrap();
        let m = |rel: &str| std::fs::metadata(to.join(rel)).unwrap().modified().unwrap();
        assert_eq!(std::fs::read_to_string(to.join("a/b/f")).unwrap(), "body");
        assert_eq!(m("a/b/f"), at);
        assert_eq!(m("g"), top);
    }

    #[test]
    fn a_directory_copied_over_one_that_exists_is_merged_into_it() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let from = t.path().join("from");
        old_file(&from.join("d/f"), "new", 100);
        old_file(&from.join("g"), "new", 100);
        let to = t.path().join("to");
        old_file(&to.join("d/f"), "stale", 100);
        old_file(&to.join("d/kept"), "mine", 100);
        let piece = Piece {
            from: from.clone(),
            to: to.clone(),
            dir: true,
        };
        copy_pieces(&ctx(), &s, &[piece], 0).unwrap();
        let body = |rel: &str| std::fs::read_to_string(to.join(rel)).unwrap();
        assert_eq!(body("d/f"), "new");
        assert_eq!(body("g"), "new");
        assert_eq!(body("d/kept"), "mine");
    }

    #[test]
    fn a_file_copied_over_one_that_exists_replaces_it_and_a_new_one_keeps_its_time() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let from = t.path().join("from");
        let at = old_file(&from.join("f"), "new", 3000);
        old_file(&from.join("h"), "h", 3000);
        let to = t.path().join("to");
        old_file(&to.join("f"), "stale", 10);
        let pieces = [
            Piece {
                from: from.join("f"),
                to: to.join("f"),
                dir: false,
            },
            Piece {
                from: from.join("h"),
                to: to.join("sub/h"),
                dir: false,
            },
        ];
        copy_pieces(&ctx(), &s, &pieces, 0).unwrap();
        assert_eq!(std::fs::read_to_string(to.join("f")).unwrap(), "new");
        assert_eq!(
            std::fs::metadata(to.join("f")).unwrap().modified().unwrap(),
            at
        );
        assert_eq!(std::fs::read_to_string(to.join("sub/h")).unwrap(), "h");
    }

    #[test]
    fn a_copy_of_what_is_not_there_fails_and_says_so() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let piece = Piece {
            from: t.path().join("missing"),
            to: t.path().join("to"),
            dir: true,
        };
        assert!(copy_pieces(&ctx(), &s, &[piece], 0).is_err());
    }

    #[test]
    fn a_save_waits_for_the_writer_of_its_key_and_then_finds_its_entry() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let a = t.path().join("a");
        make_target(&a);
        std::fs::create_dir_all(&s.dir).unwrap();
        let held = SaveLock::acquire(save_lock_path(&s.dir, "k")).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::scope(|sc| {
            sc.spawn(|| tx.send(save(&ctx(), &s, "k", &a, 1)).unwrap());
            // blocked: it copies nothing while the other writer holds the key
            assert!(rx.recv_timeout(Duration::from_millis(400)).is_err());
            assert!(names(&s.dir).iter().all(|n| !n.contains(".tmp-")));
            // the other writer's entry arrives
            fake_entry(&s, "k", 1, 0);
            drop(held);
            assert_eq!(rx.recv_timeout(Duration::from_secs(20)), Ok(Save::Exists));
        });
        assert_eq!(names(&s.dir), ["k"]);
    }

    #[test]
    fn saves_of_one_key_from_many_threads_leave_one_entry() {
        let t = tempfile::tempdir().unwrap();
        let s = settings(t.path());
        let a = t.path().join("a");
        make_target(&a);
        let results: Vec<Save> = std::thread::scope(|sc| {
            let hs: Vec<_> = (0..6)
                .map(|n| {
                    let (s, a) = (&s, &a);
                    sc.spawn(move || save(&ctx(), s, "k", a, n))
                })
                .collect();
            hs.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(results.iter().filter(|r| **r == Save::Saved).count(), 1);
        assert!(results
            .iter()
            .all(|r| matches!(r, Save::Saved | Save::Exists)));
        // no temporary entry and no lock file is left
        assert_eq!(names(&s.dir), ["k"]);
    }

    #[test]
    fn a_sweep_removes_the_lock_files_nobody_holds_and_only_those() {
        let t = tempfile::tempdir().unwrap();
        let file = |n: &str| t.path().join(n);
        let _exclusive = WaitLock::acquire(&file("restore-a.lock")).unwrap();
        let _shared = WaitLock::acquire_shared(&file("restore-b.lock")).unwrap();
        drop(WaitLock::acquire(&file("restore-c.lock")).unwrap());
        drop(WaitLock::acquire_shared(&file("restore-d.lock")).unwrap());
        std::fs::write(file("restore-e.txt"), "x").unwrap();
        std::fs::write(file("other.lock"), "x").unwrap();
        sweep_unlocked(t.path(), "restore-", ".lock");
        let mut left: Vec<_> = std::fs::read_dir(t.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(
            left,
            [
                "other.lock",
                "restore-a.lock",
                "restore-b.lock",
                "restore-e.txt"
            ]
        );
        // a missing directory is nothing to sweep
        sweep_unlocked(&file("nowhere"), "restore-", ".lock");
    }

    /// Exclusive holders never overlap each other or a shared holder, while a
    /// sweep removes the file between them again and again.
    #[test]
    fn a_sweep_between_the_takers_never_breaks_the_exclusion() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let t = tempfile::tempdir().unwrap();
        let path = t.path().join("restore-x.lock");
        let (writers, readers) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let broken = AtomicBool::new(false);
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    sweep_unlocked(t.path(), "restore-", ".lock");
                }
            });
            let takers: Vec<_> = (0..6)
                .map(|i| {
                    let (path, writers, readers, broken) = (&path, &writers, &readers, &broken);
                    scope.spawn(move || {
                        for _ in 0..300 {
                            if i % 3 == 0 {
                                let _l = WaitLock::acquire(path).unwrap();
                                if writers.fetch_add(1, Ordering::SeqCst) != 0
                                    || readers.load(Ordering::SeqCst) != 0
                                {
                                    broken.store(true, Ordering::SeqCst);
                                }
                                std::thread::yield_now();
                                writers.fetch_sub(1, Ordering::SeqCst);
                            } else {
                                let _l = WaitLock::acquire_shared(path).unwrap();
                                readers.fetch_add(1, Ordering::SeqCst);
                                if writers.load(Ordering::SeqCst) != 0 {
                                    broken.store(true, Ordering::SeqCst);
                                }
                                std::thread::yield_now();
                                readers.fetch_sub(1, Ordering::SeqCst);
                            }
                        }
                    })
                })
                .collect();
            for h in takers {
                h.join().unwrap();
            }
            done.store(true, Ordering::Relaxed);
        });
        assert!(!broken.load(Ordering::SeqCst), "two holders overlapped");
        sweep_unlocked(t.path(), "restore-", ".lock");
        assert!(!path.exists());
    }
}
