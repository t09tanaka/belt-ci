//! Presets: what makes a [`Target`] present. Each preset of [`presets`]
//! knows one kind of project (marked by a tracked lockfile), the defaults a
//! `[[clone]]` of it gets, and how to install it; [`generic::Generic`] does
//! the same for a `[[clone]]` without a preset, from what that `[[clone]]`
//! writes out.
//!
//! Another preset is a module with a type that implements [`Preset`], plus
//! a line in [`presets`]: auto-detection, `[[clone]] preset = "..."`,
//! `config init`, `config check` and `plan` pick it up from there.

pub mod bundler;
pub mod dart;
pub mod generic;
pub mod npm;
pub mod target;

pub use target::Target;

use crate::hooks::SkipLifecycle;
use crate::paths::hex;
use sha2::{Digest, Sha256};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// What an install needs to know about its surroundings.
pub struct Ctx {
    /// The worktree being installed into (real path).
    pub root: PathBuf,
    /// The main checkout (real path), for `FAST_WORKTREE_MAIN`.
    pub main: PathBuf,
    /// Every registered worktree (real paths), the main checkout first.
    /// Candidates to clone from.
    pub worktrees: Vec<PathBuf>,
    /// This repository's directory in the cache.
    pub cache_repo: PathBuf,
    /// `skip_lifecycle` rules from `.fast-worktree.toml`.
    pub skip_lifecycle: Vec<SkipLifecycle>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Make missing dependencies present by any means; leave present ones.
    Missing,
    /// Like `Missing`, and also install again where the lockfile or the
    /// Node version changed since the last install.
    Changed,
    /// Only what a clone (cache or another worktree) can provide: nothing
    /// that downloads or builds. For the `post-checkout` hook.
    CloneOnly,
    /// `Changed` limited to what `CloneOnly` may do: an outdated tree is
    /// moved away and replaced by a clone when there is one, else reported
    /// missing. For `hook create` with a spare from the pool.
    ChangedCloneOnly,
}

impl Mode {
    /// Whether present dependencies are checked against the lockfile.
    pub fn reinstalls_changed(self) -> bool {
        matches!(self, Mode::Changed | Mode::ChangedCloneOnly)
    }

    /// Whether only clones are allowed: nothing that downloads or builds.
    pub fn clone_only(self) -> bool {
        matches!(self, Mode::CloneOnly | Mode::ChangedCloneOnly)
    }
}

/// The result of one project's install.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// Lines to print.
    pub lines: String,
    /// `CloneOnly` found nothing to clone: the dependencies are still
    /// missing.
    pub missing: bool,
    /// The dependencies already there were left as they were.
    pub kept: bool,
}

impl Report {
    pub fn done(lines: impl Into<String>) -> Report {
        Report {
            lines: lines.into(),
            missing: false,
            kept: false,
        }
    }

    /// Nothing was installed: what was there is still current.
    pub fn kept(lines: impl Into<String>) -> Report {
        Report {
            kept: true,
            ..Report::done(lines)
        }
    }

    /// A clone-only install could not make the dependencies present.
    pub fn missing(lines: impl Into<String>) -> Report {
        Report {
            missing: true,
            ..Report::done(lines)
        }
    }
}

/// What `plan` says about one target: where it would come from, and why
/// the sources tried before that one are not used. Finding out moves,
/// clones and installs nothing, but runs the `key_commands` and `verify`
/// (in this worktree, and in another without a record of its key), which
/// the repository writes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Plan {
    /// `cache <entry>`, `worktree <path>`, `delta from <entry>`, `install
    /// (<command>)`, `present (...)`, ...
    pub from: String,
    /// One line per source passed over, such as `cache: no entry <key>`.
    pub why_not: Vec<String>,
}

impl Plan {
    pub fn new(from: impl Into<String>, why_not: Vec<String>) -> Plan {
        Plan {
            from: from.into(),
            why_not,
        }
    }
}

/// A kind of target: what `[[clone]] preset = "<name>"` selects, what
/// auto-detection finds by its lockfile, and what makes it present.
pub trait Preset: Sync {
    /// The name in `preset = "..."`, such as `npm`.
    fn name(&self) -> &'static str;

    /// Shown next to a target, `api (npm)`: the name, unless it differs.
    fn label(&self) -> &'static str {
        self.name()
    }

    /// The lockfile whose tracked copies mark a project directory, and the
    /// default `key`. Empty for [`generic::Generic`], which has neither.
    fn manifest(&self) -> &'static str;

    /// The directory under the project that it provides: the default
    /// `path`, such as `node_modules`.
    fn managed(&self) -> &'static str;

    /// The default `key_commands`.
    fn default_key_commands(&self) -> &'static [&'static str] {
        &[]
    }

    /// Whether the target looks present, for `check`. Must be cheap: no
    /// subprocesses.
    fn is_installed(&self, root: &Path, t: &Target) -> bool;

    /// Whether the target is not installed but its directory is there
    /// without a record of what it was made from: something
    /// [`Preset::install`] leaves as it is, unless `--changed` asks for it
    /// to be made again. For `check`, which then does not ask for an
    /// install. Cheap, as [`Preset::is_installed`].
    fn is_unrecorded(&self, _root: &Path, _t: &Target) -> bool {
        false
    }

    /// Make `t` present in `ctx.root`. Returns what to print, or on
    /// failure the log to show.
    fn install(&self, ctx: &Ctx, t: &Target, mode: Mode) -> std::result::Result<Report, String>;

    /// What [`Preset::install`] would do, without installing anything. It
    /// may run `key_commands` and `verify` (never in a cache entry), which
    /// are the repository's commands: they should only look. With `fresh`, for
    /// a new worktree with the files of `ctx.root`: nothing is present yet,
    /// and `ctx.root` is one of the worktrees to clone from.
    fn plan(&self, ctx: &Ctx, t: &Target, mode: Mode, fresh: bool) -> Plan;

    /// Run the project's own install steps again on dependencies that are
    /// already present, because the worktree moved (a spare from the pool:
    /// what those steps wrote by absolute path points into the pool) and
    /// its tracked files may have changed. `cache_repo` is the
    /// repository's directory in the cache (for [`lifecycle_lock`]).
    /// Returns notes to print, with the time waited for that lock. On
    /// failure the dependencies are moved away, so the next `install`
    /// installs them again.
    fn rerun_own_scripts(
        &self,
        _root: &Path,
        _t: &Target,
        _rules: &[SkipLifecycle],
        _cache_repo: &Path,
    ) -> std::result::Result<Vec<String>, String> {
        Ok(Vec::new())
    }

    /// The worktree `root` moved from one of `from` (a spare of the pool):
    /// replace those paths with `root` in the files of `t` that record it.
    /// Returns how many files were rewritten. By default every text file
    /// under `path`, when `rewrite_paths` is on.
    fn rewrite_moved(&self, root: &Path, t: &Target, from: &[PathBuf]) -> usize {
        if t.rewrite_paths && target::inside(root, &t.path).is_ok() {
            rewrite_tree(&root.join(&t.path), from, root)
        } else {
            0
        }
    }
}

/// The presets. A new one is one more line here.
pub fn presets() -> &'static [&'static dyn Preset] {
    &[&npm::Npm, &dart::Dart, &bundler::Bundler]
}

/// The preset that `[[clone]] preset = "<name>"` names.
pub fn preset(name: &str) -> Option<&'static dyn Preset> {
    presets().iter().copied().find(|p| p.name() == name)
}

/// `sh -c <cmd>` in `cwd`, with `FAST_WORKTREE_PATH` (`root`) and
/// `FAST_WORKTREE_MAIN` set, as for the hooks. Nothing on stdin.
pub fn sh(cwd: &Path, cmd: &str, root: &Path, main: &Path) -> Command {
    let mut c = Command::new("sh");
    c.arg("-c")
        .arg(cmd)
        .current_dir(cwd)
        .stdin(Stdio::null())
        .env("FAST_WORKTREE_PATH", root)
        .env("FAST_WORKTREE_MAIN", main);
    crate::util::apply_env(&mut c);
    c
}

/// Run `cmd` ([`sh`]). Its output is shown only when it fails.
pub fn run_quietly(
    cwd: &Path,
    cmd: &str,
    root: &Path,
    main: &Path,
) -> std::result::Result<(), String> {
    let out = sh(cwd, cmd, root, main)
        .output()
        .map_err(|e| format!("cannot run `{cmd}`: {e}"))?;
    if out.status.success() {
        return Ok(());
    }
    let log = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    Err(format!(
        "`{cmd}` failed ({}):\n{}",
        out.status,
        crate::util::tail(&log, 30)
    ))
}

/// Whether `cmd` ([`sh`]) exits 0, with its output discarded.
pub fn succeeds(cwd: &Path, cmd: &str, root: &Path, main: &Path) -> bool {
    sh(cwd, cmd, root, main)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// The trimmed stdout of each of `cmds`, run in `cwd` ([`sh`]). One that
/// fails is an error.
pub fn command_outputs(
    cwd: &Path,
    cmds: &[String],
    root: &Path,
    main: &Path,
) -> std::result::Result<Vec<String>, String> {
    cmds.iter()
        .map(|cmd| {
            let out = sh(cwd, cmd, root, main)
                .output()
                .map_err(|e| format!("cannot run `{cmd}`: {e}"))?;
            if !out.status.success() {
                return Err(format!(
                    "`{cmd}` failed: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                ));
            }
            Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
        })
        .collect()
}

/// What a cache key takes from the toolchain: the [`command_outputs`] of
/// the `key_commands`, then the toolchain identity the embedding program
/// set for `preset`, if any, so that caches made with different toolchains
/// never mix.
pub fn key_outputs(
    preset: &str,
    cwd: &Path,
    cmds: &[String],
    root: &Path,
    main: &Path,
) -> std::result::Result<Vec<String>, String> {
    let mut outputs = command_outputs(cwd, cmds, root, main)?;
    if let Some(id) = crate::util::key_identity_for(preset) {
        outputs.push(id);
    }
    Ok(outputs)
}

/// The sha256 of the files `key` (relative to `root`), each with its path
/// and length, so that no two lists hash alike. A file that cannot be read
/// is an error.
pub fn key_digest(root: &Path, key: &[String]) -> std::result::Result<[u8; 32], String> {
    let mut h = Sha256::new();
    for k in key {
        let bytes = fs::read(root.join(k)).map_err(|e| format!("key file {k}: {e}"))?;
        h.update(k.as_bytes());
        h.update([0]);
        h.update((bytes.len() as u64).to_le_bytes());
        h.update(&bytes);
    }
    Ok(h.finalize().into())
}

/// The sha256 of command outputs, each one ended by a NUL.
pub fn outputs_digest(outputs: &[String]) -> [u8; 32] {
    let mut h = Sha256::new();
    for o in outputs {
        h.update(o.as_bytes());
        h.update([0]);
    }
    h.finalize().into()
}

/// The first `n` hex digits of a digest.
pub fn short(digest: &[u8], n: usize) -> String {
    hex(digest)[..n].to_string()
}

/// Whether every file of `key` is byte-identical under the roots `a` and
/// `b`. Returns the first that is not (or that one of them lacks).
pub fn same_key_files<'k>(
    a: &Path,
    b: &Path,
    key: &'k [String],
) -> std::result::Result<(), &'k str> {
    for k in key {
        match (fs::read(a.join(k)), fs::read(b.join(k))) {
            (Ok(x), Ok(y)) if x == y => {}
            _ => return Err(k),
        }
    }
    Ok(())
}

/// In every regular text file under `dir` (symlinks and files with a NUL
/// byte are left alone), replace each of `from` with `to`. Returns how
/// many files were rewritten.
pub fn rewrite_tree(dir: &Path, from: &[PathBuf], to: &Path) -> usize {
    let to = to.as_os_str().as_encoded_bytes();
    let mut from: Vec<Vec<u8>> = from
        .iter()
        .map(|p| p.as_os_str().as_encoded_bytes().to_vec())
        .filter(|p| !p.is_empty() && p.as_slice() != to)
        .collect();
    // Longest first: one may end with another (`/private/var/...` and
    // `/var/...`).
    from.sort_by_key(|p| std::cmp::Reverse(p.len()));
    from.dedup();
    if from.is_empty() {
        return 0;
    }
    let mut n = 0;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(entries) = fs::read_dir(&d) else {
            continue;
        };
        for e in entries.flatten() {
            let Ok(ft) = e.file_type() else { continue };
            if ft.is_dir() {
                stack.push(e.path());
            } else if ft.is_file() && rewrite_file(&e.path(), &from, to) {
                n += 1;
            }
        }
    }
    n
}

/// Replace each of `from` with `to` in `file`, unless it has a NUL byte
/// (binary). Whether it was rewritten.
pub fn rewrite_file(file: &Path, from: &[Vec<u8>], to: &[u8]) -> bool {
    let Ok(bytes) = fs::read(file) else {
        return false;
    };
    if bytes.contains(&0) {
        return false;
    }
    let mut text = bytes.clone();
    for f in from {
        text = replace_all(&text, f, to);
    }
    text != bytes && fs::write(file, &text).is_ok()
}

/// `haystack` with every `needle` replaced by `with`.
pub fn replace_all(haystack: &[u8], needle: &[u8], with: &[u8]) -> Vec<u8> {
    if needle.is_empty() {
        return haystack.to_vec();
    }
    let mut out = Vec::with_capacity(haystack.len());
    let mut i = 0;
    while i < haystack.len() {
        if haystack[i..].starts_with(needle) {
            out.extend_from_slice(with);
            i += needle.len();
        } else {
            out.push(haystack[i]);
            i += 1;
        }
    }
    out
}

/// The lock file, in the repository's directory in the cache, that every
/// run of a project's own lifecycle holds.
pub const LIFECYCLE_LOCK: &str = "lifecycle.lock";

/// An exclusive `flock` on `<cache_repo>/lifecycle.lock`, held while the
/// value lives.
pub struct LifecycleLock {
    _file: Option<fs::File>,
    /// How long taking it waited for another holder.
    pub waited: Duration,
}

/// Wait until no other run of install scripts in this repository is going
/// on (in another process, or for another project in this one), and hold
/// the lock. Those scripts (a project's own `prepare`, a dependency's
/// `postinstall`) often write the repository's shared `.git/config` (`git
/// config core.hooksPath ...`), which git lets only one writer hold at a
/// time. A lock that cannot be taken (a file system without locks, say) is
/// not waited for.
pub fn lifecycle_lock(cache_repo: &Path) -> LifecycleLock {
    let start = Instant::now();
    let file = crate::util::lock_path(&cache_repo.join(LIFECYCLE_LOCK), true, true)
        .ok()
        .flatten();
    LifecycleLock {
        _file: file,
        waited: start.elapsed(),
    }
}

/// An exclusive `flock` on one cache entry's fill, held while the value
/// lives: of the runs that find the same entry missing, the one that holds
/// it makes the entry and the others wait, then clone it. Its file is
/// removed with it, or, when a run was killed before it could, by the
/// sweep of the cache ([`sweep_fill_locks`]).
pub struct FillLock {
    path: PathBuf,
    /// How long this run waited for another one that held it; `None` when
    /// it was free, which makes this run the one that fills the entry.
    pub waited: Option<Duration>,
    // Closed (and the lock released) after `drop` has removed the file.
    _file: fs::File,
}

impl Drop for FillLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// How the file of a fill lock is named, in a repository's directory in
/// the cache: `fill-<name>.lock`.
const FILL_PREFIX: &str = "fill-";
const FILL_SUFFIX: &str = ".lock";

/// Hold the lock for filling the cache entry `entry` (named `name` in the
/// repository's directory in the cache), after waiting until no other run
/// holds it; a run that has to wait says so on stderr first. `None` when
/// it cannot be taken (a file system without locks, say): the run carries
/// on without it, as it did before there was one.
pub fn fill_lock(cache_repo: &Path, name: &str, entry: &Path) -> Option<FillLock> {
    let path = cache_repo.join(format!("{FILL_PREFIX}{name}{FILL_SUFFIX}"));
    let (file, waited) = match crate::util::lock_path(&path, false, true) {
        Ok(Some(file)) => (file, None),
        Ok(None) => {
            eprintln!(
                "waiting for another add filling {}",
                crate::util::tilde(entry)
            );
            let start = Instant::now();
            let file = crate::util::lock_path(&path, true, true).ok().flatten()?;
            (file, Some(start.elapsed()))
        }
        Err(_) => return None,
    };
    Some(FillLock {
        path,
        waited,
        _file: file,
    })
}

/// Remove the fill locks in a repository's directory in the cache that
/// nothing holds and that are at least `min_age` old: the ones a run that
/// was killed left (`SIGTERM` and `SIGKILL` skip the removal on drop).
/// Held ones are not waited for, so a lock in use stays. At most one file
/// per entry ever being filled is left, and only until the next sweep.
/// Returns the removed paths.
pub fn sweep_fill_locks(repo: &Path, min_age: Duration) -> Vec<PathBuf> {
    let mut removed = Vec::new();
    let Ok(read) = fs::read_dir(repo) else {
        return removed;
    };
    let now = std::time::SystemTime::now();
    for e in read.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        if !(name.starts_with(FILL_PREFIX) && name.ends_with(FILL_SUFFIX)) {
            continue;
        }
        let old = e
            .metadata()
            .ok()
            .filter(|m| m.is_file())
            .and_then(|m| m.modified().ok())
            .is_some_and(|t| now.duration_since(t).is_ok_and(|age| age >= min_age));
        if !old {
            continue;
        }
        let path = e.path();
        // Held while the file goes, so that nobody takes it in between;
        // one that waits for it finds another file there and starts over.
        if let Ok(Some(_held)) = crate::util::lock_path(&path, false, false) {
            if fs::remove_file(&path).is_ok() {
                removed.push(path);
            }
        }
    }
    removed
}

/// The time a step took, without what it waited for the lifecycle lock,
/// and that wait when there was one: `1.2s` or `1.2s, waited 4.1s for
/// lifecycle lock`.
pub fn timing(start: Instant, waited: Duration) -> String {
    let took = start.elapsed().saturating_sub(waited);
    if waited < Duration::from_millis(50) {
        return format!("{:.1}s", took.as_secs_f64());
    }
    format!(
        "{:.1}s, waited {:.1}s for lifecycle lock",
        took.as_secs_f64(),
        waited.as_secs_f64()
    )
}

/// What git prints when another process holds a config file it is about
/// to write.
const CONFIG_LOCKED: &str = "could not lock config file";

/// How long a run that found the git config locked waits before each of
/// its next tries: 15.5 seconds in all, on top of the second or so git
/// itself waits for the lock on each try. Only fast-worktree's own runs of
/// install scripts take the [`lifecycle_lock`]; anything else that writes
/// the shared `.git/config` (`git branch -d`, a hook, the user's git) does
/// not, and a lock that stayed taken for longer than the few tries before
/// this was seen while many adds of one repository ran at once.
const CONFIG_LOCK_BACKOFF_MS: [u64; 5] = [500, 1_000, 2_000, 4_000, 8_000];

/// Run the command `make` builds, and again (after a wait that doubles, at
/// most once per entry of [`CONFIG_LOCK_BACKOFF_MS`]) while it fails because git
/// found a config file locked: something outside fast-worktree writing it
/// at that moment. When it still fails, how old the lock file is goes at
/// the end of its stderr: a lock file that stays is left by a git that was
/// killed, and git does not remove it on its own.
pub fn output_retrying_config_lock(
    make: impl FnMut() -> Command,
) -> io::Result<std::process::Output> {
    retry_config_lock(make, &CONFIG_LOCK_BACKOFF_MS.map(Duration::from_millis))
}

fn retry_config_lock(
    mut make: impl FnMut() -> Command,
    backoff: &[Duration],
) -> io::Result<std::process::Output> {
    let mut waits = backoff.iter();
    loop {
        let mut out = make().output()?;
        let locked = !out.status.success()
            && (contains(&out.stderr, CONFIG_LOCKED) || contains(&out.stdout, CONFIG_LOCKED));
        if !locked {
            return Ok(out);
        }
        let Some(wait) = waits.next() else {
            if let Some(note) = lock_age_note(&out.stderr) {
                out.stderr.extend_from_slice(note.as_bytes());
            }
            return Ok(out);
        };
        std::thread::sleep(*wait);
    }
}

/// For git's `could not lock config file <path>: ...` with an absolute
/// path, a line saying how old `<path>.lock` is now, or that it is gone.
fn lock_age_note(stderr: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(stderr);
    let rest = &text[text.find(CONFIG_LOCKED)? + CONFIG_LOCKED.len()..];
    let line = rest.lines().next()?.trim();
    let config = Path::new(line.rsplit_once(": ").map_or(line, |(p, _)| p));
    if !config.is_absolute() {
        return None;
    }
    let mut lock = config.as_os_str().to_owned();
    lock.push(".lock");
    let lock = PathBuf::from(lock);
    Some(match fs::metadata(&lock).and_then(|m| m.modified()) {
        Ok(at) => {
            let age = at.elapsed().unwrap_or_default().as_secs();
            format!(
                "fast-worktree: {} is still there, {age}s old; if no git is running, a git that was killed left it, and removing it lets git write the config again\n",
                lock.display()
            )
        }
        Err(_) => format!(
            "fast-worktree: {} is gone now: another writer held it while the script ran\n",
            lock.display()
        ),
    })
}

fn contains(haystack: &[u8], needle: &str) -> bool {
    haystack
        .windows(needle.len())
        .any(|w| w == needle.as_bytes())
}

/// `root/<dir>`, with `.` meaning `root` itself.
pub fn project_path(root: &Path, dir: &str) -> PathBuf {
    if dir == "." {
        root.to_path_buf()
    } else {
        root.join(dir)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A preset's key takes its own identity and nothing of another's: the
    /// outputs (so the key) of the npm preset are the same whatever the
    /// dart preset's identity is, and change with its own.
    #[test]
    fn a_preset_key_takes_only_its_own_identity() {
        let dir = tempfile::tempdir().unwrap();
        let tools = |npm: &str, dart: &str| crate::util::Tools {
            identity: Some("all".into()),
            preset_identities: [
                ("npm".to_string(), npm.to_string()),
                ("dart".into(), dart.into()),
            ]
            .into(),
            ..Default::default()
        };
        let outputs = |t: crate::util::Tools, preset: &str| {
            crate::util::in_tools(t, || {
                key_outputs(preset, dir.path(), &[], dir.path(), dir.path()).unwrap()
            })
        };
        let base = outputs(tools("node=1", "dart=1"), "npm");
        assert_eq!(base, ["node=1"]);
        assert_eq!(outputs(tools("node=1", "dart=2"), "npm"), base);
        assert_ne!(outputs(tools("node=2", "dart=1"), "npm"), base);
        assert!(outputs(tools("", "dart=1"), "npm").is_empty());
        // a preset without its own, and a target with none, take the general one
        assert_eq!(outputs(tools("node=1", "dart=1"), "bundler"), ["all"]);
        assert_eq!(outputs(tools("node=1", "dart=1"), "clone"), ["all"]);
    }

    /// A repository whose `.git/config` another process has locked, and
    /// the `git config` write a lifecycle script (`husky`) makes there.
    fn locked_repo() -> (tempfile::TempDir, PathBuf, impl FnMut() -> Command) {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("r");
        let init = Command::new("git")
            .args(["init", "-q"])
            .arg(&repo)
            .status()
            .unwrap();
        assert!(init.success());
        let lock = repo.join(".git/config.lock");
        fs::write(&lock, "").unwrap();
        let r = repo.clone();
        let write = move || {
            let mut c = Command::new("git");
            c.arg("-C")
                .arg(&r)
                .args(["config", "core.hooksPath", ".husky/_"])
                .stdin(Stdio::null());
            c
        };
        (dir, lock, write)
    }

    #[test]
    fn a_git_config_locked_for_seconds_is_waited_for() {
        // Another writer holds the lock for 5 seconds: longer than the
        // three tries (git waits about a second itself on each) that used
        // to be all, well within the backoff now.
        let (_dir, lock, write) = locked_repo();
        let release = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(5));
            fs::remove_file(lock).unwrap();
        });
        let out = output_retrying_config_lock(write).unwrap();
        release.join().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    #[test]
    fn a_config_lock_that_stays_is_reported_with_its_age() {
        let (_dir, lock, _) = locked_repo();
        let config = lock.with_extension("");
        let write = || {
            let mut c = Command::new("git");
            c.arg("config")
                .arg("--file")
                .arg(&config)
                .args(["core.hooksPath", ".husky/_"])
                .stdin(Stdio::null());
            c
        };
        let out = retry_config_lock(write, &[Duration::from_millis(10)]).unwrap();
        assert!(!out.status.success());
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains(CONFIG_LOCKED), "{err}");
        let note = format!("fast-worktree: {} is still there, ", lock.display());
        assert!(err.contains(&note), "{err}");
    }

    #[test]
    fn a_relative_config_path_gets_no_note() {
        let err = b"error: could not lock config file .git/config: File exists\n";
        assert_eq!(lock_age_note(err), None);
        let gone = b"error: could not lock config file /nonexistent/x/config: File exists\n";
        assert_eq!(
            lock_age_note(gone).as_deref(),
            Some(
                "fast-worktree: /nonexistent/x/config.lock is gone now: another writer held it while the script ran\n"
            )
        );
    }

    #[test]
    fn a_second_fill_of_an_entry_waits_for_the_first_and_leaves_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().to_path_buf();
        let order = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let first = fill_lock(&repo, "p-k1", &repo).unwrap();
        assert!(first.waited.is_none(), "free: this run fills");
        // The lock is really held: a run that does not wait is refused.
        assert!(
            crate::util::lock_path(&repo.join("fill-p-k1.lock"), false, false)
                .unwrap()
                .is_none()
        );
        // Another entry is not waited for.
        drop(fill_lock(&repo, "p-k2", &repo).unwrap());
        let (r, o) = (repo.clone(), order.clone());
        let second = std::thread::spawn(move || {
            let held = fill_lock(&r, "p-k1", &r).unwrap();
            o.lock().unwrap().push("second took it");
            drop(held);
        });
        order.lock().unwrap().push("first lets go");
        drop(first);
        second.join().unwrap();
        assert_eq!(*order.lock().unwrap(), ["first lets go", "second took it"]);
        let left: Vec<_> = fs::read_dir(&repo).unwrap().collect();
        assert!(left.is_empty(), "{left:?}");
    }

    #[test]
    fn the_sweep_removes_only_old_fill_locks_that_nothing_holds() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        let old = std::time::SystemTime::now() - Duration::from_secs(7_200);
        let make = |name: &str, aged: bool| {
            let f = fs::File::create(repo.join(name)).unwrap();
            if aged {
                f.set_modified(old).unwrap();
            }
        };
        make("fill-a-k.lock", true);
        make("fill-held-k.lock", true);
        make("fill-new-k.lock", false);
        make(LIFECYCLE_LOCK, true);
        make("fill-a-k.txt", true);
        let held = crate::util::lock_path(&repo.join("fill-held-k.lock"), false, false)
            .unwrap()
            .unwrap();
        let removed = sweep_fill_locks(repo, Duration::from_secs(3_600));
        assert_eq!(removed, [repo.join("fill-a-k.lock")]);
        for kept in [
            "fill-held-k.lock",
            "fill-new-k.lock",
            LIFECYCLE_LOCK,
            "fill-a-k.txt",
        ] {
            assert!(repo.join(kept).exists(), "{kept}");
        }
        // Not swept again once released: a process forking in another test
        // can keep the lock for a moment after the drop.
        drop(held);
    }

    #[test]
    fn replace_all_replaces_every_occurrence() {
        assert_eq!(replace_all(b"a/x b/x", b"/x", b"/yy"), b"a/yy b/yy");
        assert_eq!(replace_all(b"none", b"/x", b"/y"), b"none");
        assert_eq!(replace_all(b"", b"/x", b"/y"), b"");
        assert_eq!(replace_all(b"abc", b"", b"/y"), b"abc");
    }

    #[test]
    fn key_digests_tell_lists_apart() {
        let t = tempfile::tempdir().unwrap();
        let p = t.path();
        fs::write(p.join("a"), "1").unwrap();
        fs::write(p.join("b"), "2").unwrap();
        fs::write(p.join("ab"), "").unwrap();
        let d = |k: &[&str]| key_digest(p, &k.iter().map(|s| s.to_string()).collect::<Vec<_>>());
        assert_eq!(d(&["a", "b"]), d(&["a", "b"]));
        assert_ne!(d(&["a", "b"]), d(&["b", "a"]));
        assert_ne!(d(&["a"]), d(&["ab"]));
        assert!(d(&["missing"])
            .unwrap_err()
            .starts_with("key file missing: "));
        assert_ne!(
            outputs_digest(&["ab".into()]),
            outputs_digest(&["a".into(), "b".into()])
        );
        assert_eq!(short(&[0xab, 0xcd, 0xef], 4), "abcd");
    }

    #[test]
    fn same_key_files_names_the_first_that_differs() {
        let t = tempfile::tempdir().unwrap();
        let (a, b) = (t.path().join("a"), t.path().join("b"));
        for d in [&a, &b] {
            fs::create_dir_all(d.join("s")).unwrap();
            fs::write(d.join("s/k"), "1").unwrap();
            fs::write(d.join("k2"), d.to_string_lossy().as_bytes()).unwrap();
        }
        let key = vec!["s/k".to_string(), "k2".to_string(), "none".to_string()];
        assert_eq!(same_key_files(&a, &b, &key[..1]), Ok(()));
        assert_eq!(same_key_files(&a, &b, &key), Err("k2"));
        assert_eq!(
            same_key_files(&a, &b, &key[2..]),
            Err("none"),
            "missing on both sides"
        );
    }

    #[test]
    fn rewrite_tree_rewrites_text_files_only() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path().join("Pods");
        fs::create_dir_all(d.join("sub")).unwrap();
        fs::write(d.join("a.txt"), "at /old/wt/x and /old/wt").unwrap();
        fs::write(d.join("sub/b"), "none here").unwrap();
        fs::write(d.join("bin"), b"/old/wt\0").unwrap();
        fs::write(t.path().join("outside"), "/old/wt").unwrap();
        std::os::unix::fs::symlink(t.path().join("outside"), d.join("link")).unwrap();
        let n = rewrite_tree(&d, &[PathBuf::from("/old/wt")], Path::new("/new/place"));
        assert_eq!(n, 1);
        assert_eq!(
            fs::read_to_string(d.join("a.txt")).unwrap(),
            "at /new/place/x and /new/place"
        );
        assert_eq!(fs::read(d.join("bin")).unwrap(), b"/old/wt\0");
        assert_eq!(
            fs::read_to_string(t.path().join("outside")).unwrap(),
            "/old/wt",
            "a symlink's target is not followed"
        );
        let same = rewrite_tree(&d, &[PathBuf::from("/new/place")], Path::new("/new/place"));
        assert_eq!(same, 0);
    }
}
