//! Pure decisions of the workspace layer (spec 22.5, chapter 6): where an
//! attempt's workspace lives, which input gets which kind of workspace, when
//! `exec --in-place` is allowed, what may be removed, and what a missing or
//! failing `fast-worktree` means to the caller. No I/O.

use crate::error::{ApiError, BlockedReason, ErrorCode};
use crate::ids::AttemptId;
use sha2::{Digest, Sha256};
use std::path::{Component, Path, PathBuf};

/// What is protected from a run in an `--in-place` workspace: nothing under
/// these (relative to the original worktree) may be written by the runner's
/// own steps, and the supervisor applies the same list to the run.
pub const IN_PLACE_PROTECTED: &[&str] = &[".git"];

/// How many bytes of a tool's output go into an error message: the end of
/// it, where the tool says what failed. The agent keeps the whole of it in
/// the attempt's log and shortens it for the journal and the failure reason
/// ([`failure_digest`]).
const MAX_STDERR_BYTES: usize = 16 * 1024;

/// What an output that was cut starts with.
const DROPPED_MARK: &str = "[earlier output dropped]\n";

/// How much of a failed step's output the journal keeps.
pub const JOURNAL_OUTPUT_CHARS: usize = 2000;

/// `message` (a title line, then a tool's output, as [`fw_error`] makes it)
/// as the journal keeps it: the title and [`failure_digest`] of the output.
pub fn journal_message(message: &str) -> String {
    match message.split_once('\n') {
        Some((title, out)) if !out.trim().is_empty() => {
            format!("{title}\n{}", failure_digest(out, JOURNAL_OUTPUT_CHARS))
        }
        _ => message.to_string(),
    }
}

/// `text` trimmed and, when it is longer than [`MAX_STDERR_BYTES`], its end
/// (from a character boundary) under [`DROPPED_MARK`]; the whole is at most
/// [`MAX_STDERR_BYTES`] bytes.
fn output_tail(text: &str) -> String {
    let t = text.trim();
    if t.len() <= MAX_STDERR_BYTES {
        return t.to_string();
    }
    // The first character boundary from where the kept end may start: a
    // bounded search, not a loop that steps until it finds one.
    let start = t.len() - (MAX_STDERR_BYTES - DROPPED_MARK.len());
    let from = (start..t.len())
        .find(|&i| t.is_char_boundary(i))
        .unwrap_or(t.len());
    format!("{DROPPED_MARK}{}", &t[from..])
}

/// Whether a line of a tool's output reports a failure (npm's `npm error`
/// and `npm ERR!`, `error:`, `fatal:`, `FAILED`), not a warning.
fn is_error_line(line: &str) -> bool {
    let l = line.trim().to_ascii_lowercase();
    if l.starts_with("npm warn") || l.starts_with("warn") {
        return false;
    }
    ["error", "err!", "fatal", "failed", "panic"]
        .iter()
        .any(|w| l.contains(w))
}

/// At most `max` characters of `text` on one line that say what failed: the
/// lines that report an error, the last ones when they do not all fit (the
/// last says why the tool stopped), or, when none does, the end of the text.
/// The whole text is returned (collapsed) when it fits.
pub fn failure_digest(text: &str, max: usize) -> String {
    let flat = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
    let all = flat(text);
    let tail = |s: &str| {
        let n = s.chars().count();
        s.chars().skip(n.saturating_sub(max)).collect::<String>()
    };
    if all.chars().count() <= max {
        return all;
    }
    let errors: Vec<String> = text
        .lines()
        .filter(|l| is_error_line(l))
        .map(flat)
        .collect();
    if errors.is_empty() {
        return tail(&all);
    }
    let mut kept: Vec<&str> = Vec::new();
    let mut used = 0;
    for line in errors.iter().rev() {
        let add = line.chars().count() + usize::from(!kept.is_empty());
        if used + add > max {
            break;
        }
        used += add;
        kept.push(line);
    }
    if kept.is_empty() {
        // The last error line alone does not fit: its end.
        return tail(&errors[errors.len() - 1]);
    }
    kept.reverse();
    kept.join(" ")
}

/// Where the attempt's workspace is: one directory per attempt, named by the
/// attempt id (a ULID with a prefix, so it is a single safe path component).
pub fn workspace_dir(workspaces_root: &Path, attempt: &AttemptId) -> PathBuf {
    workspaces_root.join(attempt.as_str())
}

/// The branch of an attempt's worktree in the canonical clone.
pub fn branch_name(attempt: &AttemptId) -> String {
    format!("belt/{}", attempt.as_str())
}

/// Where the clone keeps the refs that pin an attempt's commits. A gc of the
/// clone does not count another worktree's `refs/worktree/*` as a root (only
/// its HEAD, index and reflogs), so the pins live in the shared namespace,
/// one directory per attempt.
pub const ATTEMPT_REFS: &str = "refs/belt/attempts/";

/// The pins of an attempt: the execution commit (`head`) and the submitter's
/// `origin/<base>` tip (`base`).
pub const ATTEMPT_PINS: [&str; 2] = ["head", "base"];

/// The ref in the clone that pins one of the attempt's commits (`leaf` is one
/// of [`ATTEMPT_PINS`]).
pub fn attempt_ref(attempt: &AttemptId, leaf: &str) -> String {
    format!("{ATTEMPT_REFS}{}/{leaf}", attempt.as_str())
}

/// The attempt a ref of [`ATTEMPT_REFS`] pins for: `None` unless the ref is
/// exactly `<ATTEMPT_REFS><attempt id>/<pin>`.
pub fn attempt_of_ref(refname: &str) -> Option<AttemptId> {
    let (id, leaf) = refname.strip_prefix(ATTEMPT_REFS)?.split_once('/')?;
    if !ATTEMPT_PINS.contains(&leaf) {
        return None;
    }
    AttemptId::parse(id).ok()
}

/// The directory name of the canonical clone of a repository: derived from the
/// repository id (`github:owner/name`, `root:<sha>`), which has characters a
/// path component should not.
pub fn clone_dir_name(repository_id: &str) -> String {
    let h = Sha256::digest(repository_id.as_bytes());
    let hex: String = h.iter().take(8).map(|b| format!("{b:02x}")).collect();
    format!("r-{hex}")
}

/// What kind of workspace an input needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Flavor {
    /// A Git worktree of the canonical clone at `commit`, then the source's
    /// files laid over it.
    Git {
        commit: String,
        repository_id: String,
    },
    /// A plain directory the source is unpacked into (a directory snapshot).
    Directory,
}

/// A Git commit id: 40 hex digits (SHA-1) or 64 (SHA-256 repositories).
pub fn is_commit_id(s: &str) -> bool {
    matches!(s.len(), 40 | 64) && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// A source with an execution commit is a Git source and needs the repository
/// it names; one without is a directory snapshot.
pub fn flavor_of(
    execution_commit: Option<&str>,
    repository_id: Option<&str>,
) -> Result<Flavor, ApiError> {
    let Some(commit) = execution_commit else {
        return Ok(Flavor::Directory);
    };
    if !is_commit_id(commit) {
        return Err(ApiError::new(
            ErrorCode::InvalidInput,
            format!("the execution commit {commit:?} is not a commit id"),
        ));
    }
    match repository_id {
        Some(r) if !r.is_empty() => Ok(Flavor::Git {
            commit: commit.to_string(),
            repository_id: r.to_string(),
        }),
        _ => Err(ApiError::new(
            ErrorCode::InvalidInput,
            "a Git source without a repository id cannot get a canonical clone",
        )),
    }
}

/// A working directory relative to the workspace root: only plain components.
pub fn check_cwd_relative(p: &Path) -> Result<(), ApiError> {
    if p.components().all(|c| matches!(c, Component::Normal(_))) {
        Ok(())
    } else {
        Err(ApiError::new(
            ErrorCode::InvalidInput,
            format!("the working directory {:?} is not a plain relative path", p),
        ))
    }
}

/// Whether `a` and `b` are the same directory or one holds the other
/// (lexically; callers pass canonical paths).
fn overlaps(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

/// `exec --in-place` runs in the user's own worktree: only on the parent's
/// local worker, only in an absolute directory that is neither the file
/// system root nor the user's home (`home`, canonical, from the env map the
/// caller holds), and never where the runner keeps its own state (a run there
/// could rewrite what the runner trusts).
pub fn check_in_place(
    dir: &Path,
    cwd_relative: &Path,
    state_dir: &Path,
    home: Option<&Path>,
    parent_local: bool,
) -> Result<(), ApiError> {
    if !parent_local {
        return Err(ApiError::blocked(
            BlockedReason::NoCompatibleWorker,
            "--in-place runs only on the parent's local worker",
        ));
    }
    if !dir.is_absolute() {
        return Err(ApiError::new(
            ErrorCode::InvalidInput,
            format!("--in-place needs an absolute directory, got {dir:?}"),
        ));
    }
    if dir.parent().is_none() || home == Some(dir) {
        return Err(ApiError::new(
            ErrorCode::InvalidInput,
            format!("--in-place needs a project directory, not {dir:?}"),
        ));
    }
    check_cwd_relative(cwd_relative)?;
    if overlaps(dir, state_dir) {
        return Err(ApiError::new(
            ErrorCode::InvalidInput,
            format!(
                "--in-place directory {dir:?} overlaps the runner's state directory {state_dir:?}"
            ),
        ));
    }
    Ok(())
}

/// Only a directory the runner made for an attempt may be removed: a direct
/// child of the workspaces root, named by an attempt id.
pub fn check_owned(workspaces_root: &Path, path: &Path) -> Result<AttemptId, ApiError> {
    let refuse = || {
        ApiError::new(
            ErrorCode::InvalidInput,
            format!("{path:?} is not an attempt workspace under {workspaces_root:?}"),
        )
    };
    if path.parent() != Some(workspaces_root) {
        return Err(refuse());
    }
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(refuse)?;
    AttemptId::parse(name).map_err(|_| refuse())
}

/// The repository of its own a worktree workspace is given when its source
/// records an origin base: `<clone>/.git/worktrees/<name>/belt-repo`, which
/// borrows the clone's objects and goes with the worktree's registration.
pub const DETACHED_REPO: &str = "belt-repo";

/// What [`detach_blocker`] looks at in a linked worktree: the effective
/// settings there and the files in its registration `A` (and the clone's
/// git directory, for shared index files).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DetachProbe {
    /// `core.sparseCheckout` is true.
    pub sparse_config: bool,
    /// `A/info/sparse-checkout` exists.
    pub sparse_file: bool,
    /// `extensions.worktreeConfig` is true.
    pub worktree_config: bool,
    /// `A/config.worktree` exists.
    pub config_worktree_file: bool,
    /// `core.splitIndex` is true.
    pub split_config: bool,
    /// A `sharedindex.*` file is in `A` or the clone's git directory.
    pub shared_index_file: bool,
}

/// Why a workspace cannot get a repository of its own, `None` when it can.
/// The repository is made with a few settings only and a copy of the index,
/// so a sparse checkout, per-worktree settings or a split index (whose
/// shared part would stay behind) would not carry over: such a workspace
/// keeps its registration, without `origin/<base>`.
pub fn detach_blocker(p: &DetachProbe) -> Option<&'static str> {
    if p.sparse_config || p.sparse_file {
        Some("the clone uses a sparse checkout")
    } else if p.worktree_config || p.config_worktree_file {
        Some("the clone uses per-worktree settings (extensions.worktreeConfig)")
    } else if p.split_config || p.shared_index_file {
        Some("the clone uses a split index")
    } else {
        None
    }
}

/// The worktree's registration in its clone, from the content of its `.git`
/// file: `gitdir: <clone>/.git/worktrees/<name>` (linked, `false`) or
/// `gitdir: <clone>/.git/worktrees/<name>/belt-repo` (detached to its own
/// repository, `true`). `None` unless it has exactly one of those shapes
/// with an absolute path of plain components.
pub fn gitdir_admin(content: &str) -> Option<(PathBuf, bool)> {
    let line = content.lines().next()?;
    let p = Path::new(line.strip_prefix("gitdir: ")?.trim());
    let plain = p
        .components()
        .all(|c| matches!(c, Component::RootDir | Component::Normal(_)));
    if !p.is_absolute() || !plain {
        return None;
    }
    let (admin, detached) = match p.file_name()? == DETACHED_REPO {
        true => (p.parent()?, true),
        false => (p, false),
    };
    let worktrees = admin.parent()?;
    let dotgit = worktrees.parent()?;
    if admin.file_name().is_none()
        || worktrees.file_name()? != "worktrees"
        || dotgit.file_name()? != ".git"
    {
        return None;
    }
    dotgit.parent()?;
    Some((admin.to_path_buf(), detached))
}

/// The clone a worktree belongs to, from the content of the worktree's `.git`
/// file (see [`gitdir_admin`]: linked or detached).
pub fn gitdir_clone(content: &str) -> Option<PathBuf> {
    let (admin, _) = gitdir_admin(content)?;
    Some(admin.parent()?.parent()?.parent()?.to_path_buf())
}

/// A branch name that may stand in `refs/remotes/origin/<branch>` of a
/// workspace (local-ci's rule for an origin base): `[A-Za-z0-9._/-]` only,
/// at most 255 bytes, no `..`, no empty component, no component that starts
/// with `.`, no leading `-`, no trailing `.lock`.
pub fn origin_branch_ok(b: &str) -> bool {
    !b.is_empty()
        && b.len() <= 255
        && b.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'/' | b'-'))
        && !b.contains("..")
        && !b.starts_with('-')
        && !b.ends_with(".lock")
        && b.split('/').all(|c| !c.is_empty() && !c.starts_with('.'))
}

/// The record of a worktree workspace says where its clone is and which
/// branch to drop; both are used to run Git, so a record that does not match
/// what [`Workspaces::create`] makes (a clone directly under the clones root,
/// the attempt's own branch) is refused.
pub fn check_worktree_record(
    clones_root: &Path,
    clone: &Path,
    branch: &str,
    attempt: &AttemptId,
) -> Result<(), ApiError> {
    let is_clone = clone.parent() == Some(clones_root)
        && clone
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with("r-"));
    if !is_clone || branch != branch_name(attempt) {
        return Err(ApiError::new(
            ErrorCode::InvalidInput,
            format!(
                "the record of {attempt} (clone {clone:?}, branch {branch:?}) is not one made here"
            ),
        ));
    }
    Ok(())
}

/// Whether the administrative directory `entry` of a clone's
/// `.git/worktrees` (its name `name`, the content of its `gitdir` file when
/// that could be read) is a registration of `attempt` directly under one of
/// `roots` (the workspaces root as written and as resolved: Git records
/// whichever it was given).
///
/// The `gitdir` file decides: it names the worktree's `.git` file, as an
/// absolute path or (`worktree.useRelativePaths`) relative to `entry`, which
/// must be given resolved (Git computes a relative path from resolved
/// paths). The entry's name does not: it is the worktree's last path
/// component when Git made it (with a number appended when that was taken),
/// but `git worktree move`, and so a worktree taken from a pool, keeps the
/// name it was made under. Only an entry whose `gitdir` is not there (being
/// made or dropped by another process, or half so: missing or empty) is
/// judged by its name, `attempt` or `attempt` and digits: an attempt id is
/// made once, so only its own worktree is named so.
pub fn registration_of(
    name: &str,
    gitdir: Option<&str>,
    entry: &Path,
    roots: &[PathBuf],
    attempt: &AttemptId,
) -> bool {
    let Some(gitdir) = gitdir.map(str::trim).filter(|g| !g.is_empty()) else {
        return name
            .strip_prefix(attempt.as_str())
            .is_some_and(|rest| rest.bytes().all(|b| b.is_ascii_digit()));
    };
    let worktree = normalized(&entry.join(gitdir));
    worktree.parent().is_some_and(|p| {
        p.file_name().is_some_and(|n| n == attempt.as_str())
            && p.parent().is_some_and(|d| roots.iter().any(|r| r == d))
    })
}

/// `path` with its `..` components resolved by name alone (no file system,
/// no links: the caller gives it resolved). `Path::components` has already
/// dropped the `.` inside it; the path is absolute, so none leads it.
fn normalized(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in path.components() {
        if c == Component::ParentDir {
            out.pop();
        } else {
            out.push(c);
        }
    }
    out
}

/// What an entry of the workspaces directory is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entry {
    /// An attempt's workspace.
    Attempt(AttemptId),
    /// A scratch directory of a create (`.staging.*`, `.clone.*`).
    Scratch,
    /// Not ours: left alone.
    Foreign,
}

pub fn classify_entry(name: &str) -> Entry {
    if name.starts_with(".staging.") || name.starts_with(".clone.") {
        Entry::Scratch
    } else {
        AttemptId::parse(name).map_or(Entry::Foreign, Entry::Attempt)
    }
}

/// The last `cap` bytes of a stream: a tool's output is kept in bounded
/// memory, the end being where its failure is reported.
#[derive(Debug)]
pub struct Tail {
    cap: usize,
    buf: Vec<u8>,
    cut: bool,
}

impl Tail {
    pub fn new(cap: usize) -> Self {
        Tail {
            cap,
            buf: Vec::new(),
            cut: false,
        }
    }

    pub fn push(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
        if self.buf.len() > self.cap {
            let over = self.buf.len() - self.cap;
            self.buf.drain(..over);
            self.cut = true;
        }
    }

    pub fn text(&self) -> String {
        let t = String::from_utf8_lossy(&self.buf);
        if self.cut {
            format!("[earlier output dropped] {t}")
        } else {
            t.into_owned()
        }
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
}

/// Why a `fast-worktree` call did not work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FwFailure {
    /// The command is not installed (or not on the PATH it was given).
    Missing,
    /// It ran and failed (`None`: killed by a signal).
    Failed { code: Option<i32>, stderr: String },
    /// It ran longer than the caller allowed and was killed (its whole
    /// process group); `stderr` is the tail of what it had said.
    TimedOut { secs: u64, stderr: String },
    /// The environment map the caller gave lacks something it cannot run
    /// without (the process's own environment is never consulted).
    NoEnv { missing: Vec<String> },
    /// The port registry is of a format the embedded portool cannot read
    /// (written by a newer standalone one); it was left as it was.
    IncompatibleRegistry { message: String },
}

/// A missing or failing `fast-worktree` is an environment mismatch: the
/// worker cannot prepare a workspace, and a retry on the same worker would not
/// help.
pub fn fw_error(op: &str, f: &FwFailure) -> ApiError {
    let msg = match f {
        FwFailure::Missing => format!(
            "fast-worktree {op}: the worker helper link is not installed; repair the belt worker installation"
        ),
        FwFailure::Failed { code, stderr } => {
            let tail = output_tail(stderr);
            let code = code.map_or("signal".to_string(), |c| c.to_string());
            format!("fast-worktree {op} failed ({code}):\n{tail}")
        }
        FwFailure::TimedOut { secs, stderr } => {
            let tail = output_tail(stderr);
            format!("fast-worktree {op} timed out after {secs}s:\n{tail}")
        }
        FwFailure::NoEnv { missing } => format!(
            "fast-worktree {op}: the environment given to it has no {} (the caller passes HOME, PATH and whatever the project's hooks read, such as NPM_CONFIG_* and PORTOOL_*)",
            missing.join(", ")
        ),
        FwFailure::IncompatibleRegistry { message } => format!("fast-worktree {op}: {message}"),
    };
    ApiError::blocked(BlockedReason::EnvironmentMismatch, msg)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_workspace_detaches_only_without_sparse_worktree_config_or_split_index() {
        assert_eq!(detach_blocker(&DetachProbe::default()), None);
        let each = [
            (
                DetachProbe {
                    sparse_config: true,
                    ..Default::default()
                },
                "sparse",
            ),
            (
                DetachProbe {
                    sparse_file: true,
                    ..Default::default()
                },
                "sparse",
            ),
            (
                DetachProbe {
                    worktree_config: true,
                    ..Default::default()
                },
                "worktreeConfig",
            ),
            (
                DetachProbe {
                    config_worktree_file: true,
                    ..Default::default()
                },
                "worktreeConfig",
            ),
            (
                DetachProbe {
                    split_config: true,
                    ..Default::default()
                },
                "split index",
            ),
            (
                DetachProbe {
                    shared_index_file: true,
                    ..Default::default()
                },
                "split index",
            ),
        ];
        for (p, why) in each {
            let got = detach_blocker(&p);
            assert!(got.is_some_and(|g| g.contains(why)), "{p:?}: {got:?}");
        }
    }

    use super::*;

    const C: &str = "0123456789abcdef0123456789abcdef01234567";

    fn att() -> AttemptId {
        AttemptId::parse("att_01J0000000000000000000000A").unwrap()
    }

    #[test]
    fn names_follow_the_attempt() {
        assert_eq!(
            workspace_dir(Path::new("/s/workspaces"), &att()),
            PathBuf::from("/s/workspaces/att_01J0000000000000000000000A")
        );
        assert_eq!(branch_name(&att()), "belt/att_01J0000000000000000000000A");
        assert_eq!(
            attempt_ref(&att(), "head"),
            "refs/belt/attempts/att_01J0000000000000000000000A/head"
        );
    }

    #[test]
    fn an_attempt_pin_names_its_attempt_and_nothing_else_does() {
        for leaf in ATTEMPT_PINS {
            assert_eq!(attempt_of_ref(&attempt_ref(&att(), leaf)), Some(att()));
        }
        for bad in [
            "refs/belt/attempts/att_01J0000000000000000000000A/other",
            "refs/belt/attempts/att_01J0000000000000000000000A",
            "refs/belt/attempts/att_01J0000000000000000000000A/head/x",
            "refs/belt/attempts/run_01J0000000000000000000000A/head",
            "refs/belt/attempts/nonsense/base",
            "refs/heads/att_01J0000000000000000000000A/head",
        ] {
            assert_eq!(attempt_of_ref(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn clone_dir_names_are_stable_and_distinct() {
        let a = clone_dir_name("github:o/n");
        assert_eq!(a, clone_dir_name("github:o/n"));
        assert_ne!(a, clone_dir_name("github:o/m"));
        assert!(a.starts_with("r-") && a.len() == 2 + 16);
        // sha256("github:o/n") starts with these bytes: pins the derivation
        let h = Sha256::digest(b"github:o/n");
        let want: String = h[..8].iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(a, format!("r-{want}"));
    }

    #[test]
    fn flavor_follows_the_execution_commit() {
        assert_eq!(flavor_of(None, None).unwrap(), Flavor::Directory);
        assert_eq!(flavor_of(None, Some("x")).unwrap(), Flavor::Directory);
        assert_eq!(
            flavor_of(Some(C), Some("root:abc")).unwrap(),
            Flavor::Git {
                commit: C.into(),
                repository_id: "root:abc".into()
            }
        );
        for bad in ["", "abc", &C.to_uppercase(), &format!("{C}0"), &C[..39]] {
            let e = flavor_of(Some(bad), Some("r")).unwrap_err();
            assert_eq!(e.code, ErrorCode::InvalidInput, "{bad}");
        }
        // a SHA-256 repository's commit id
        let long = "ab".repeat(32);
        assert!(flavor_of(Some(&long), Some("r")).is_ok());
        assert!(flavor_of(Some(&long[..63]), Some("r")).is_err());
        assert!(flavor_of(Some(&format!("{long}0")), Some("r")).is_err());
        let g = format!("g{}", &C[1..]);
        assert!(flavor_of(Some(&g), Some("r")).is_err());
        for none in [None, Some("")] {
            let e = flavor_of(Some(C), none).unwrap_err();
            assert_eq!(e.code, ErrorCode::InvalidInput);
        }
    }

    #[test]
    fn cwd_relative_has_plain_components_only() {
        for ok in ["", "a", "a/b c"] {
            assert!(check_cwd_relative(Path::new(ok)).is_ok(), "{ok}");
        }
        for bad in ["/a", "..", "a/../b", "./a", "a/.."] {
            let e = check_cwd_relative(Path::new(bad)).unwrap_err();
            assert_eq!(e.code, ErrorCode::InvalidInput, "{bad}");
        }
    }

    #[test]
    fn in_place_rules() {
        let st = Path::new("/home/u/.state");
        let home = Path::new("/home/u");
        let ok = |d: &str, c: &str, local| {
            check_in_place(
                Path::new(d),
                Path::new(c),
                st,
                Some(Path::new("/home/h")),
                local,
            )
        };
        // the home directory and the root are not project directories
        let e = check_in_place(home, Path::new(""), Path::new("/s"), Some(home), true).unwrap_err();
        assert!(e.message.contains("project directory"), "{}", e.message);
        assert!(check_in_place(home, Path::new(""), Path::new("/s"), None, true).is_ok());
        let e =
            check_in_place(Path::new("/"), Path::new(""), Path::new("/s"), None, true).unwrap_err();
        assert!(e.message.contains("project directory"), "{}", e.message);
        assert!(ok("/home/u/work", "pkg", true).is_ok());
        assert!(ok("/home/u/work", "", true).is_ok());
        let e = ok("/home/u/work", "", false).unwrap_err();
        assert_eq!(e.code, ErrorCode::Blocked);
        assert_eq!(e.blocked_reason, Some(BlockedReason::NoCompatibleWorker));
        assert_eq!(
            ok("work", "", true).unwrap_err().code,
            ErrorCode::InvalidInput
        );
        assert_eq!(
            ok("/home/u/work", "../x", true).unwrap_err().code,
            ErrorCode::InvalidInput
        );
        for d in [
            "/home/u/.state",
            "/home/u/.state/workspaces/a",
            "/home/u",
            "/",
        ] {
            let e = ok(d, "", true).unwrap_err();
            assert_eq!(e.code, ErrorCode::InvalidInput, "{d}");
        }
        assert!(ok("/home/u/.state2", "", true).is_ok());
        assert_eq!(IN_PLACE_PROTECTED, &[".git"]);
    }

    #[test]
    fn only_attempt_directories_are_owned() {
        let root = Path::new("/s/workspaces");
        let name = "att_01J0000000000000000000000A";
        assert_eq!(check_owned(root, &root.join(name)).unwrap(), att());
        for bad in [
            root.to_path_buf(),
            root.join("other"),
            root.join(name).join("sub"),
            PathBuf::from("/elsewhere").join(name),
            root.join(format!("{name}/..")),
            Path::new("/").to_path_buf(),
        ] {
            let e = check_owned(root, &bad).unwrap_err();
            assert_eq!(e.code, ErrorCode::InvalidInput, "{bad:?}");
        }
    }

    #[test]
    fn missing_or_failing_fast_worktree_is_an_environment_mismatch() {
        let m = fw_error("add", &FwFailure::Missing);
        assert_eq!(m.code, ErrorCode::Blocked);
        assert_eq!(m.blocked_reason, Some(BlockedReason::EnvironmentMismatch));
        assert!(m.message.contains("add") && m.message.contains("not installed"));
        let f = fw_error(
            "remove",
            &FwFailure::Failed {
                code: Some(3),
                stderr: "  boom\n".into(),
            },
        );
        assert_eq!(f.blocked_reason, Some(BlockedReason::EnvironmentMismatch));
        assert!(
            f.message.ends_with("remove failed (3):\nboom"),
            "{}",
            f.message
        );
        let t = fw_error(
            "add",
            &FwFailure::TimedOut {
                secs: 30,
                stderr: " hung\n".into(),
            },
        );
        assert_eq!(t.blocked_reason, Some(BlockedReason::EnvironmentMismatch));
        assert!(
            t.message.ends_with("add timed out after 30s:\nhung"),
            "{}",
            t.message
        );
        let n = fw_error(
            "add",
            &FwFailure::NoEnv {
                missing: vec!["HOME".into(), "PATH".into()],
            },
        );
        assert_eq!(n.blocked_reason, Some(BlockedReason::EnvironmentMismatch));
        assert!(n.message.contains("no HOME, PATH"), "{}", n.message);
        let r = fw_error(
            "release ports",
            &FwFailure::IncompatibleRegistry {
                message: "registry is v9".into(),
            },
        );
        assert_eq!(r.blocked_reason, Some(BlockedReason::EnvironmentMismatch));
        assert_eq!(r.message, "fast-worktree release ports: registry is v9");
        let s = fw_error(
            "add",
            &FwFailure::Failed {
                code: None,
                stderr: "x".repeat(MAX_STDERR_BYTES + 50),
            },
        );
        assert!(s.message.contains("(signal)"));
        assert_eq!(
            s.message.chars().filter(|c| *c == 'x').count(),
            MAX_STDERR_BYTES - DROPPED_MARK.len()
        );
    }

    /// What npm printed when it could not fetch: a block of warnings, then
    /// the error, then advice that says nothing of what failed.
    fn npm_output(warnings: usize) -> String {
        let mut out = String::from("worktree added in 2.1s\nskip mobile-app (pub)\n");
        for i in 0..warnings {
            out.push_str(&format!(
                "npm warn ERESOLVE overriding peer dependency {i}\nnpm warn Found: @babel/core@7.29.17\n"
            ));
        }
        out.push_str(
            "npm error code ETIMEDOUT\nnpm error syscall read\nnpm error errno ETIMEDOUT\n\
             npm error network Invalid response body while trying to fetch https://registry.npmjs.org/jest: read ETIMEDOUT\n\
             npm error network This is a problem related to network connectivity.\n\
             npm error A complete log of this run can be found in: /x/_logs/1-debug-0.log\n",
        );
        out
    }

    #[test]
    fn a_failure_keeps_the_end_of_the_output_not_the_start() {
        let fail = |stderr: String| {
            fw_error(
                "add",
                &FwFailure::Failed {
                    code: Some(1),
                    stderr,
                },
            )
            .message
        };
        let long = format!("{}\nthe end", "head line\n".repeat(MAX_STDERR_BYTES));
        let m = fail(long);
        assert!(m.ends_with("the end"), "{m}");
        let body = m.split_once('\n').unwrap().1;
        assert_eq!(body.len(), MAX_STDERR_BYTES);
        assert!(body.starts_with(DROPPED_MARK), "{body}");
        let m = fw_error(
            "add",
            &FwFailure::TimedOut {
                secs: 1,
                stderr: format!("z{}", "y".repeat(MAX_STDERR_BYTES)),
            },
        )
        .message;
        assert!(m.ends_with(&"y".repeat(100)) && !m.contains('z'));
        // Exactly the bound: kept whole, with no mark.
        let exact = "y".repeat(MAX_STDERR_BYTES);
        let m = fail(exact.clone());
        assert!(m.ends_with(&exact) && !m.contains("dropped"), "{}", m.len());
        // One byte more: cut, and the mark says so.
        assert!(fail(format!("z{exact}")).contains("[earlier output dropped]"));
    }

    #[test]
    fn the_output_is_bounded_in_bytes_at_a_character_boundary() {
        // Three bytes per character: the bound holds in bytes, not in characters.
        for pad in ["", "a", "ab"] {
            let t = format!("{pad}{}", "あ".repeat(MAX_STDERR_BYTES));
            let o = output_tail(&t);
            assert!(o.len() <= MAX_STDERR_BYTES, "{}", o.len());
            assert!(o.starts_with(DROPPED_MARK) && o.ends_with('あ'));
            assert!(o.len() > MAX_STDERR_BYTES - 3, "{}", o.len());
        }
        assert_eq!(output_tail("  short \n"), "short");
    }

    /// `f` on another thread, failing the test when it has not returned in
    /// time: a loop that never ends must fail fast, not hold the run.
    fn within<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(f());
        });
        rx.recv_timeout(std::time::Duration::from_secs(5))
            .expect("did not return in time")
    }

    #[test]
    fn the_bound_is_sixteen_kib_and_a_cut_moves_on_to_a_character_boundary() {
        // The bound itself, written out: 16 KiB kept whole, one more cut.
        let exact = "y".repeat(16384);
        let o = within({
            let exact = exact.clone();
            move || output_tail(&exact)
        });
        assert_eq!(o, exact);
        let z = format!("z{exact}");
        let cut = within(move || output_tail(&z));
        assert_eq!(cut.len(), 16384);
        assert!(cut.starts_with(DROPPED_MARK) && !cut.contains('z'));
        // The cut falls inside a three-byte character: it moves on, to the
        // next boundary, and the whole stays within the bound.
        for (tail, lost) in [("a", 2), ("aa", 1)] {
            let t = format!("{}{tail}", "あ".repeat(16384));
            let o = within(move || output_tail(&t));
            let kept = 16384 - DROPPED_MARK.len() - lost;
            let want = format!(
                "{DROPPED_MARK}{}{tail}",
                "あ".repeat((kept - tail.len()) / 3)
            );
            assert_eq!(o, want);
            assert_eq!(o.len(), 16384 - lost);
        }
    }

    #[test]
    fn the_digest_says_what_failed_and_not_what_was_warned() {
        // Fits: only collapsed.
        assert_eq!(failure_digest(" a \n b ", 3), "a b");
        assert_eq!(failure_digest("abcd", 4), "abcd");
        // One more character than fits: the digest is cut to the bound.
        assert_eq!(failure_digest("abcde", 4), "bcde");
        let out = npm_output(40);
        // Errors that do not all fit: the last ones, whole lines.
        let d = failure_digest(&out, 275);
        assert!(d.chars().count() <= 275, "{d}");
        assert!(d.ends_with("_logs/1-debug-0.log"), "{d}");
        assert!(d.starts_with("npm error"), "{d}");
        let no_noise = !d.contains("ERESOLVE") && !d.contains("worktree added");
        assert!(no_noise, "{d}");
        assert!(!d.contains("npm error code ETIMEDOUT"), "{d}");
        // Errors that fit are all kept, in order, and the later advice too.
        let d = failure_digest(&out, 600);
        assert!(d.starts_with("npm error code ETIMEDOUT"), "{d}");
        assert!(d.ends_with("debug-0.log"), "{d}");
        assert!(!d.contains("ERESOLVE"), "{d}");
        // Lines that fit exactly are kept: the separators count between them
        // (not before the first), and a line that reaches the bound fits.
        let three = "ok\nerror a\nerror b\nerror c";
        assert_eq!(failure_digest(three, 23), "error a error b error c");
        assert_eq!(failure_digest(three, 22), "error b error c");
        // The last error line alone is longer than the bound: its end.
        let one = format!("{}\nerror: {}END", "w\n".repeat(30), "e".repeat(50));
        let d = failure_digest(&one, 20);
        assert!(d.ends_with("eeeEND") && d.chars().count() == 20, "{d}");
        // No line reports an error: the end of the output.
        let quiet = "start\n".to_string() + &"info line\n".repeat(50) + "last words";
        let d = failure_digest(&quiet, 20);
        assert!(d.ends_with("last words") && d.chars().count() == 20, "{d}");
        // Warnings that mention an error are not error lines.
        assert!(!is_error_line("npm warn deprecated error-handler@1"));
        assert!(!is_error_line("warning: failed to x"));
        for l in [
            "npm error x",
            "npm ERR! x",
            "fatal: x",
            "x FAILED",
            "error: x",
            "thread panicked",
        ] {
            assert!(is_error_line(l), "{l}");
        }
        assert!(!is_error_line("all good"));
    }

    #[test]
    fn the_journal_keeps_the_title_and_what_failed() {
        assert_eq!(journal_message("one line"), "one line");
        assert_eq!(journal_message("title\n  \n"), "title\n  \n");
        let m = format!("title\n{}", npm_output(400));
        assert!(m.chars().count() > JOURNAL_OUTPUT_CHARS * 2);
        let j = journal_message(&m);
        assert!(j.starts_with("title\nnpm error code ETIMEDOUT"), "{j}");
        assert!(j.chars().count() <= "title\n".len() + JOURNAL_OUTPUT_CHARS);
        assert!(!j.contains("ERESOLVE"));
    }

    #[test]
    fn a_worktree_file_names_its_clone() {
        let g = |c: &str| gitdir_clone(c);
        assert_eq!(
            g("gitdir: /s/clones/r-1/.git/worktrees/att_x\n"),
            Some(PathBuf::from("/s/clones/r-1"))
        );
        for bad in [
            "",
            "ref: x",
            "gitdir: rel/.git/worktrees/a",
            "gitdir: /s/../x/.git/worktrees/a",
            "gitdir: /s/c/.git/other/a",
            "gitdir: /s/c/notgit/worktrees/a",
            "gitdir: /worktrees",
            "gitdir: /",
            "gitdir: /s/c/.git/worktrees/a/belt-repo/x",
            "gitdir: /s/c/.git/worktrees/belt-repo",
        ] {
            assert_eq!(g(bad), None, "{bad:?}");
            assert_eq!(gitdir_admin(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn a_detached_worktree_file_names_its_registration_and_clone() {
        let admin = PathBuf::from("/s/clones/r-1/.git/worktrees/att_x");
        assert_eq!(
            gitdir_admin("gitdir: /s/clones/r-1/.git/worktrees/att_x\n"),
            Some((admin.clone(), false))
        );
        let detached = "gitdir: /s/clones/r-1/.git/worktrees/att_x/belt-repo\n";
        assert_eq!(gitdir_admin(detached), Some((admin, true)));
        assert_eq!(gitdir_clone(detached), Some(PathBuf::from("/s/clones/r-1")));
    }

    #[test]
    fn an_origin_branch_is_a_plain_ref_name() {
        for good in ["main", "release/1.2", "a-b_c", "x.y"] {
            assert!(origin_branch_ok(good), "{good:?}");
        }
        let long = "b".repeat(256);
        for bad in [
            "", "../x", "a..b", "-x", "a/", "/a", "a//b", "a/.b", ".a", "x.lock", "a b", "a~1",
            "a^", "a:b", "a@{1}", &long,
        ] {
            assert!(!origin_branch_ok(bad), "{bad:?}");
        }
        assert!(origin_branch_ok(&"b".repeat(255)));
    }

    #[test]
    fn a_worktree_record_must_be_one_made_here() {
        let cl = Path::new("/s/clones");
        let a = att();
        assert!(check_worktree_record(cl, &cl.join("r-ab"), &branch_name(&a), &a).is_ok());
        for (clone, branch) in [
            (PathBuf::from("/elsewhere/r-ab"), branch_name(&a)),
            (cl.join("x/r-ab"), branch_name(&a)),
            (cl.join("other"), branch_name(&a)),
            (cl.to_path_buf(), branch_name(&a)),
            (cl.join("r-ab"), "main".to_string()),
            (
                cl.join("r-ab"),
                "belt/att_01J0000000000000000000000B".to_string(),
            ),
        ] {
            let e = check_worktree_record(cl, &clone, &branch, &a).unwrap_err();
            assert_eq!(e.code, ErrorCode::InvalidInput, "{clone:?} {branch}");
        }
    }

    #[test]
    fn registrations_are_matched_by_gitdir_and_attempt() {
        let a = att();
        let n = a.as_str();
        let other = AttemptId::parse("att_01J0000000000000000000000B").unwrap();
        let roots = [PathBuf::from("/s/ws"), PathBuf::from("/private/s/ws")];
        let entry = Path::new("/private/c/.git/worktrees/x");
        let at = |name: &str, gitdir: Option<&str>, roots: &[PathBuf], who: &AttemptId| {
            registration_of(name, gitdir, entry, roots, who)
        };
        let abs = |root: &str| format!("{root}/{a}/.git\n");
        assert!(at(n, Some(&abs("/private/s/ws")), &roots, &a));
        assert!(at(&format!("{n}2"), Some(&abs("/s/ws")), &roots, &a));
        // the name is not what decides: a moved (pooled) worktree keeps its
        // first name, and a name of the attempt can be another root's
        assert!(at(".new-1", Some(&abs("/s/ws")), &roots, &a));
        assert!(!at(&format!("{n}1"), Some(&abs("/x")), &roots, &a));
        assert!(!at(n, Some(&abs("/s/ws")), &roots[1..], &a));
        assert!(!at(n, Some(&format!("/s/ws/{other}/.git")), &roots, &a));
        assert!(!at(n, Some("/"), &roots, &a));
        assert!(!at(n, Some("/s/ws/.git"), &roots, &a));
        assert!(!at(other.as_str(), Some(&abs("/s/ws")), &roots, &other));
        // relative to the entry (`worktree.useRelativePaths`), `.` and `..`
        // resolved by name
        let rel = format!("../../../../../s/ws/./{a}/.git");
        assert!(at(".new-1", Some(&rel), &roots, &a));
        assert!(!at(".new-1", Some(&rel), &roots[1..], &a));
        // one level less lands under the resolved root
        let below = format!("../../../../s/ws/{a}/.git");
        assert!(at(".new-1", Some(&below), &roots[1..], &a));
        assert!(!at(".new-1", Some(&below), &roots[..1], &a));
        assert!(!at(
            ".new-1",
            Some(&format!("../../../../../s/ws/{other}/.git")),
            &roots,
            &a
        ));
        // no gitdir (missing, empty, blank: another process is making or
        // dropping the entry): the name decides
        assert!(at(n, None, &roots, &a));
        assert!(at(&format!("{n}12"), Some(" \n"), &roots, &a));
        assert!(at(n, Some(""), &roots, &a));
        assert!(!at(other.as_str(), None, &roots, &a));
        assert!(!at(".new-1", None, &roots, &a));
        assert!(!at(&format!("{n}x"), None, &roots, &a));
        assert!(!at(&format!("{n}.old"), None, &roots, &a));
        assert!(!at("", None, &roots, &a));
    }

    #[test]
    fn entries_of_the_workspaces_directory() {
        assert_eq!(
            classify_entry("att_01J0000000000000000000000A"),
            Entry::Attempt(att())
        );
        assert_eq!(classify_entry(".staging.x1"), Entry::Scratch);
        assert_eq!(classify_entry(".clone.x1"), Entry::Scratch);
        assert_eq!(classify_entry("notes.txt"), Entry::Foreign);
        assert_eq!(classify_entry("att_short"), Entry::Foreign);
    }

    #[test]
    fn a_tail_keeps_the_end() {
        let mut exact = Tail::new(5);
        exact.push(b"12345");
        assert_eq!(exact.text(), "12345");
        let mut t = Tail::new(5);
        assert!(t.is_empty());
        t.push(b"abc");
        assert_eq!(t.text(), "abc");
        assert!(!t.is_empty());
        t.push(b"defgh");
        assert_eq!(t.text(), "[earlier output dropped] defgh");
        t.push(b"i");
        assert_eq!(t.text(), "[earlier output dropped] efghi");
    }
}
