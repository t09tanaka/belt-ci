//! Moving the Git objects of a capture to another clone.

use super::capture::{git_exec, git_run_os_with, git_run_with, pg, GitOut};
use super::store::ObjectStore;
use super::*;
use crate::context::ExecContext;
use anyhow::{bail, Context, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

/// How the git processes of one call are run, for a caller that holds a
/// lock of its own around the call ([`remove_imported_refs_with`],
/// [`import_objects_with`], [`import_objects_for_with`]).
///
/// Whatever the options, each git process runs in a process group of its
/// own and is ended when the [`ExecContext`]'s cancel handle is cancelled:
/// SIGTERM to that group, SIGKILL after a short grace, then it is reaped. No
/// other process or group is ever signalled.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct GitOptions {
    /// Git sees none of the `GIT_*` variables of the context, no system or
    /// global configuration, no hooks (`core.hooksPath=/dev/null`), and does
    /// not look for a repository above the clone.
    pub hermetic: bool,
    /// When a git process still runs at this instant it is ended as on a
    /// cancel, and the call fails.
    pub deadline: Option<Instant>,
    ceiling: Option<PathBuf>,
}

/// How long a git process has between SIGTERM and SIGKILL.
const GIT_GRACE: Duration = Duration::from_secs(2);

impl GitOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// These options with [`GitOptions::hermetic`] set.
    pub fn hermetic(mut self) -> Self {
        self.hermetic = true;
        self
    }

    /// These options with [`GitOptions::deadline`] set to `at`.
    pub fn deadline(mut self, at: Instant) -> Self {
        self.deadline = Some(at);
        self
    }

    /// These options for git working in `dir`: discovery stops at the
    /// directory that holds it.
    pub(super) fn for_repo(&self, dir: &Path) -> Self {
        let mut o = self.clone();
        let dir = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
        o.ceiling = dir.parent().map(Path::to_path_buf);
        o
    }

    /// Put these options on `c`, a git command built from `ctx`.
    pub(crate) fn apply(&self, ctx: &ExecContext, c: &mut Command) {
        if !self.hermetic {
            return;
        }
        for k in ctx.env().keys().filter(|k| k.starts_with("GIT_")) {
            c.env_remove(k);
        }
        c.env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_COUNT", "1")
            .env("GIT_CONFIG_KEY_0", "core.hooksPath")
            .env("GIT_CONFIG_VALUE_0", "/dev/null");
        if let Some(d) = &self.ceiling {
            c.env("GIT_CEILING_DIRECTORIES", d);
        }
    }
}

/// Run `c` (git, its pipes set up) in a process group of its own, bounded
/// by the deadline of `o` and the cancel handle of `ctx`.
pub(crate) fn bounded_git(
    ctx: &ExecContext,
    o: &GitOptions,
    mut c: Command,
    stdin: Option<Vec<u8>>,
) -> Result<GitOut> {
    use std::os::unix::process::CommandExt;
    if ctx.cancel.is_cancelled() {
        bail!("git cancelled");
    }
    if o.deadline.is_some_and(|d| Instant::now() >= d) {
        bail!("git deadline exceeded");
    }
    c.process_group(0);
    // Dropping it kills what is left of the group and reaps the leader.
    let mut child =
        crate::cleanup::OwnedGroup(c.spawn().context("failed to run git")?, ctx.cancel.clone());
    let pid = child.0.id() as i32;
    ctx.cancel.track_pgid(pid);
    let out = drive_git(ctx, o, &mut child.0, pid, stdin);
    ctx.cancel.untrack_pgid(pid);
    drop(child);
    out
}

/// Whether the leader `pid` (our unreaped child) has exited, without
/// reaping it; its exit code when it has (`None` for a signal).
fn exited(pid: i32) -> Result<Option<Option<i32>>> {
    let mut st: libc::siginfo_t = unsafe { std::mem::zeroed() };
    // SAFETY: looks at our own child and leaves it unreaped.
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut st,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if rc != 0 {
        return Err(std::io::Error::last_os_error()).context("cannot wait for git");
    }
    // SAFETY: filled in by waitid above.
    if unsafe { st.si_pid() } == 0 {
        return Ok(None);
    }
    Ok(Some(
        (st.si_code == libc::CLD_EXITED).then(|| unsafe { st.si_status() }),
    ))
}

fn drive_git(
    ctx: &ExecContext,
    o: &GitOptions,
    child: &mut std::process::Child,
    pid: i32,
    stdin: Option<Vec<u8>>,
) -> Result<GitOut> {
    use std::io::{Read, Write};
    if let (Some(data), Some(mut si)) = (stdin, child.stdin.take()) {
        // not joined: it ends with an error once git is gone
        std::thread::spawn(move || {
            let _ = si.write_all(&data);
        });
    }
    let mut stdout = child.stdout.take().context("git has no stdout")?;
    let mut stderr = child.stderr.take().context("git has no stderr")?;
    for fd in [stdout.as_raw_fd(), stderr.as_raw_fd()] {
        // SAFETY: both are pipes this process owns the read ends of.
        unsafe {
            let flags = libc::fcntl(fd, libc::F_GETFL);
            if flags < 0 || libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) < 0 {
                return Err(std::io::Error::last_os_error()).context("cannot read git");
            }
        }
    }
    let (mut out, mut err) = (vec![], vec![]);
    let mut eof = [false; 2];
    loop {
        let why = if ctx.cancel.is_cancelled() {
            Some("cancelled")
        } else if o.deadline.is_some_and(|d| Instant::now() >= d) {
            Some("deadline exceeded")
        } else {
            None
        };
        if let Some(why) = why {
            if pid > 1 {
                // SAFETY: the group of our own unreaped child.
                unsafe {
                    libc::killpg(pid, libc::SIGTERM);
                }
                let grace = Instant::now() + GIT_GRACE;
                while Instant::now() < grace && exited(pid)?.is_none() {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
            bail!("git {why}");
        }
        let mut idle = true;
        for (i, (pipe, bytes)) in [
            (&mut stdout as &mut dyn Read, &mut out),
            (&mut stderr as &mut dyn Read, &mut err),
        ]
        .into_iter()
        .enumerate()
        {
            if eof[i] {
                continue;
            }
            let mut buf = [0; 16384];
            match pipe.read(&mut buf) {
                Ok(0) => eof[i] = true,
                Ok(n) => {
                    bytes.extend_from_slice(&buf[..n]);
                    idle = false;
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                    ) => {}
                Err(e) => return Err(e).context("cannot read git"),
            }
        }
        if eof.iter().all(|e| *e) {
            if let Some(code) = exited(pid)? {
                return Ok(GitOut {
                    code,
                    stdout: out,
                    stderr: err,
                });
            }
        }
        if idle {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

pub(crate) fn is_hex40(s: &str) -> bool {
    s.len() == 40
        && s.bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

fn check_source_id(id: &str) -> Result<()> {
    let ok = id.len() == 36
        && id.starts_with("src-")
        && id[4..]
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c));
    if !ok {
        bail!("not a source id: {id:?}");
    }
    Ok(())
}

/// The options the git processes of one call run under; `None` runs them as
/// local-ci always has.
type Opts<'a> = Option<&'a GitOptions>;

/// Run Git for a question it answers with its exit code: `Some` (what it
/// printed) for 0, `None` for 1. Anything else it fails with is an error,
/// not a "no".
fn git_says(
    ctx: &ExecContext,
    o: Opts,
    pre: &[std::ffi::OsString],
    args: &[&str],
) -> Result<Option<Vec<u8>>> {
    let mut all: Vec<std::ffi::OsString> = pre.to_vec();
    all.extend(args.iter().map(std::ffi::OsString::from));
    let out = git_exec(ctx, o, None, &all, &[], None)?;
    match out.code {
        Some(0) => Ok(Some(out.stdout)),
        Some(1) => Ok(None),
        _ => bail!(
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        ),
    }
}

/// The commit the ref `r` is at, `None` when there is no such ref. A Git
/// failure is an error, not a ref that is not there.
fn ref_value(
    ctx: &ExecContext,
    o: Opts,
    pre: &[std::ffi::OsString],
    r: &str,
) -> Result<Option<String>> {
    Ok(git_says(ctx, o, pre, &["rev-parse", "--verify", "-q", r])?
        .map(|o| String::from_utf8_lossy(&o).trim().to_string()))
}

/// The ids in `m` that end up on a Git command line or in a ref name: a
/// manifest from elsewhere is not trusted to hold nothing but ids.
fn check_ids(m: &SourceManifest) -> Result<()> {
    check_source_id(&m.source_id)?;
    for sha in m.execution_commit.iter().chain(m.merge_base.iter()) {
        if !is_hex40(sha) {
            bail!("not a commit id: {sha:?}");
        }
    }
    if let Some(t) = m
        .index_tree
        .iter()
        .chain(m.worktree_tree.iter())
        .find(|t| !is_hex40(t))
    {
        bail!("not a tree id: {t:?}");
    }
    if let Some(ob) = &m.origin_base {
        if m.execution_commit.is_none() {
            bail!("a source without a commit has no origin base");
        }
        if !origin_branch_ok(&ob.branch) {
            bail!("not a branch name: {:?}", ob.branch);
        }
        if !is_hex40(&ob.commit) {
            bail!("not a commit id: {:?}", ob.commit);
        }
    }
    Ok(())
}

/// A branch name that may stand in `refs/remotes/origin/<branch>` on a
/// worker: `[A-Za-z0-9._/-]` only, at most 255 bytes, no `..`, no empty
/// component, no component that starts with `.`, no leading `-`, no
/// trailing `.lock`.
pub(crate) fn origin_branch_ok(b: &str) -> bool {
    !b.is_empty()
        && b.len() <= 255
        && b.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'/' | b'-'))
        && !b.contains("..")
        && !b.starts_with('-')
        && !b.ends_with(".lock")
        && b.split('/').all(|c| !c.is_empty() && !c.starts_with('.'))
}

/// The ref that holds the commit wrapped around the index tree of a source.
fn index_ref(source_id: &str) -> String {
    format!("refs/local-ci/index/{source_id}")
}

fn snapshot_ref(source_id: &str) -> String {
    format!("refs/local-ci/snapshots/{source_id}")
}

/// The ref that carries the origin base of a source
/// ([`SourceManifest::origin_base`]) when its tip is not in the history of
/// the execution commit.
fn base_ref(source_id: &str) -> String {
    format!("refs/local-ci/base/{source_id}")
}

/// Point `r` at `c` unless it does already. Two exports of one source may run
/// at once: the value is the same (the commit is fixed by the tree), so only
/// the write is contended, and a write that lost the ref's lock is tried once
/// more.
fn set_ref_once(ctx: &ExecContext, dir: &Path, r: &str, c: &str) -> Result<()> {
    let current = |ctx: &ExecContext| {
        pg(ctx, dir, &["rev-parse", "--verify", "-q", r], &[], None)
            .map(|o| String::from_utf8_lossy(&o).trim().to_string())
            .unwrap_or_default()
    };
    if current(ctx) == c {
        return Ok(());
    }
    match pg(ctx, dir, &["update-ref", r, c], &[], None) {
        Ok(_) => Ok(()),
        Err(_) if current(ctx) == c => Ok(()),
        Err(_) => pg(ctx, dir, &["update-ref", r, c], &[], None).map(|_| ()),
    }
}

/// The private repository that holds the snapshot ref of `m`.
///
/// The store can hold many private repositories, and Git answers for one at
/// a time. So Git is asked first only of those whose files name the ref (a
/// loose ref, or a line of `packed-refs`): normally one. Only when none of
/// them holds it are the others asked, one by one, as before (a ref store
/// that is not files, such as reftable, is found there).
fn holder(ctx: &ExecContext, store: &ObjectStore, m: &SourceManifest) -> Result<PathBuf> {
    check_source_id(&m.source_id)?;
    let r = snapshot_ref(&m.source_id);
    let holds = |dir: &Path| pg(ctx, dir, &["rev-parse", "--verify", "-q", &r], &[], None).is_ok();
    let mut dirs = vec![];
    for ent in std::fs::read_dir(store.root().join("git"))? {
        dirs.push(ent?.path());
    }
    let (named, rest): (Vec<PathBuf>, Vec<PathBuf>) =
        dirs.into_iter().partition(|dir| names_ref(dir, &r));
    if let Some(dir) = named.into_iter().chain(rest).find(|dir| holds(dir)) {
        return Ok(dir);
    }
    bail!("the Git objects of {} are not in this store", m.source_id)
}

/// Whether the files of the Git directory `dir` name the ref `r` (a full
/// name, `refs/...`): a loose ref file, or a ref line of `packed-refs`. A
/// hint only: Git has the last word on what the ref is.
fn names_ref(dir: &Path, r: &str) -> bool {
    if dir.join(r).is_file() {
        return true;
    }
    let Ok(packed) = std::fs::read(dir.join("packed-refs")) else {
        return false;
    };
    packed.split(|&c| c == b'\n').any(|line| {
        // `<object id> <name>`; `#` and `^` lines name no ref
        line.strip_suffix(r.as_bytes())
            .and_then(|id| id.strip_suffix(b" "))
            .is_some_and(|id| !id.is_empty() && id.iter().all(u8::is_ascii_hexdigit))
    })
}

/// Forget what [`import_objects`] put in `clone_dir` for the source
/// `source_id`: its snapshot ref and its index ref (the objects go with the
/// clone's next `git gc`). A ref that is not there is not an error; a Git
/// failure while a ref is looked for is one. The
/// caller decides when: nothing here knows whether another task of the same
/// source still runs, so the worker that owns the clone calls it from its own
/// garbage collection.
pub fn remove_imported_refs(ctx: &ExecContext, clone_dir: &Path, source_id: &str) -> Result<()> {
    remove_refs(ctx, None, clone_dir, source_id)
}

/// [`remove_imported_refs`] with its git processes run as `opts` says
/// (hermetic, bounded by a deadline) and ended when `ctx` is cancelled.
///
/// A call ended by the deadline or a cancel can leave refs it made (its
/// own clean-up runs under the same options and is ended too) and Git's
/// `*.lock` files behind. Call [`remove_imported_refs_with`] again with a
/// new deadline, and after a cancel with a context from
/// [`ExecContext::fresh_attempt`]: under a cancelled context every call fails
/// before Git starts.
pub fn remove_imported_refs_with(
    ctx: &ExecContext,
    clone_dir: &Path,
    source_id: &str,
    opts: &GitOptions,
) -> Result<()> {
    remove_refs(ctx, Some(&opts.for_repo(clone_dir)), clone_dir, source_id)
}

fn remove_refs(ctx: &ExecContext, o: Opts, clone_dir: &Path, source_id: &str) -> Result<()> {
    check_source_id(source_id)?;
    let pre = ["-C".into(), clone_dir.into()];
    for r in [
        snapshot_ref(source_id),
        index_ref(source_id),
        base_ref(source_id),
    ] {
        if ref_value(ctx, o, &pre, &r)?.is_some() {
            git_run_with(ctx, o, &pre, &["update-ref", "-d", &r], &[], None)?;
        }
    }
    Ok(())
}

/// The manifests of the submodules below `m` whose commit is a snapshot of
/// their own (a dirty submodule), nested ones included. A submodule whose
/// manifest is not in the store is an error: the bundle would be missing its
/// objects.
fn dirty_submodules(store: &ObjectStore, m: &SourceManifest) -> Result<Vec<SourceManifest>> {
    let mut out = vec![];
    for s in &m.submodules {
        let Some(id) = &s.source_id else { continue };
        let nested = store.load_manifest(id)?.with_context(|| {
            format!(
                "submodule {}: manifest {id} is not in the store",
                s.path.display()
            )
        })?;
        if s.dirty {
            check_ids(&nested)?;
            out.push(nested.clone());
        }
        out.extend(dirty_submodules(store, &nested)?);
    }
    Ok(out)
}

/// Write the commits `m` needs to a `git bundle`: the synthetic (or given)
/// commit, the unpushed history below it, down to the merge base, which the
/// receiving clone must have. Returns the path of the bundle (in the store).
///
/// The commits of a dirty submodule (the ones its gitlink names) are in the
/// same bundle, with their whole history, so nothing has to be fetched from
/// anywhere else.
pub fn export_objects(ctx: &ExecContext, m: &SourceManifest) -> Result<PathBuf> {
    export_from(ctx, &default_store(ctx)?, m)
}

pub fn export_from(ctx: &ExecContext, store: &ObjectStore, m: &SourceManifest) -> Result<PathBuf> {
    export_impl(ctx, store, m, None)
}

/// The most commits [`export_with_basis`] takes as `have`: a longer list is
/// refused, since every entry costs Git calls on the exporting host.
pub const MAX_HAVE: usize = 256;

/// The most manifests [`import_objects_for`] takes as `nested`: a longer
/// list is refused.
pub const MAX_NESTED: usize = 256;

/// The most dirty submodule entries an import walks, over the manifest it is
/// given and all the nested ones (from `nested` or from the store): with more
/// the import is refused before Git runs. Each entry costs Git calls on the
/// importing host.
pub const MAX_DIRTY_SUBMODULES: usize = 1024;

/// Like [`export_from`], but cut at the commits the receiving host says it
/// has (`have`) instead of at the merge base with origin: the bundle holds
/// what is reachable from the refs of `m` and not from the entries of `have`
/// that this store knows. An empty `have` (or one this store knows nothing
/// of) gives the whole history of the execution commit. Every entry must be
/// a 40-digit lowercase hex commit id, and there may be [`MAX_HAVE`] of them
/// at most, or the call is refused before Git runs. An entry given twice
/// counts once.
///
/// A ref of the bundle (the snapshot of an unchanged dirty submodule, say)
/// whose tip is reachable from an entry of `have` would be dropped by Git.
/// Then that entry is not used and the parents of the tip are excluded
/// instead, so the ref stays in the bundle. The exclusions of a bundle are
/// not per ref: an entry that is not used is not used for any ref, so the
/// other refs of the bundle bring the history that entry would have cut. If
/// a ref is still missing after that (its tip lies below the parent of
/// another covered tip), the bundle is written once more with no basis at
/// all, that is with the whole history; only if a ref is missing even then
/// does the export fail.
///
/// The bundle's name depends on `have` (not on its order, nor on entries
/// given twice): it is the source id, a `-`, and the first 32 hex digits of
/// the SHA-256 of the sorted entries. So exports with different bases of one
/// source do not replace each other, and every distinct `have` leaves one
/// file under `bundles/` of the store. Nothing here removes or counts them:
/// the caller owns the cleanup. A caller that takes `have` from a network
/// peer should bound how many distinct bases it accepts for one source, or
/// the peer decides how many bundles (each up to the whole history) are
/// written.
/// The file name [`export_with_basis`] gives the bundle of `source_id` cut
/// at `have` (sorted, no entry twice): the source id, a `-`, and the first
/// 32 hex digits of the SHA-256 of the entries joined by newlines. A caller
/// that keeps bundles finds the one it wrote before by this name.
pub fn basis_bundle_name(source_id: &str, have: &[String]) -> String {
    use sha2::{Digest, Sha256};
    let d = Sha256::digest(have.join("\n"));
    let hex: String = d.iter().take(16).map(|b| format!("{b:02x}")).collect();
    format!("{source_id}-{hex}.bundle")
}

pub fn export_with_basis(
    ctx: &ExecContext,
    store: &ObjectStore,
    m: &SourceManifest,
    have: &[String],
) -> Result<PathBuf> {
    if have.len() > MAX_HAVE {
        bail!(
            "too many commits in have: {} (at most {MAX_HAVE})",
            have.len()
        );
    }
    if let Some(h) = have.iter().find(|h| !is_hex40(h)) {
        bail!("not a commit id: {h:?}");
    }
    let mut have = have.to_vec();
    have.sort();
    have.dedup();
    export_impl(ctx, store, m, Some(&have))
}

/// Whether `a` is an ancestor of `b` (or `b` itself). Git says "no" with the
/// exit code 1; anything else it fails with is an error, not a "no".
fn is_ancestor(ctx: &ExecContext, dir: &Path, a: &str, b: &str) -> Result<bool> {
    let pre = ["--git-dir".into(), dir.into()];
    Ok(git_says(ctx, None, &pre, &["merge-base", "--is-ancestor", a, b])?.is_some())
}

/// The `^` arguments of a bundle made over `refs` with the basis `have`
/// (sorted, no entry twice).
///
/// Asked of Git in a few processes, not in one for each ref, each entry of
/// `have` and each pair of the two (up to 64 entries, each against every
/// tip, so hundreds of processes): the tips in one, which entries are
/// commits here in one, which entries lie above each tip in one per tip,
/// and the parents of the covered tips in one. When an answer is not what
/// is expected, or Git fails, the questions are asked one by one as they
/// always were ([`basis_exclusions_one_by_one`]), so the result and the
/// error are the same.
fn basis_exclusions(
    ctx: &ExecContext,
    dir: &Path,
    refs: &[String],
    have: &[String],
) -> Result<Vec<String>> {
    match basis_exclusions_batched(ctx, dir, refs, have) {
        Some(out) => Ok(out),
        None => basis_exclusions_one_by_one(ctx, dir, refs, have),
    }
}

/// Is `s` an object id, in lowercase hex?
fn is_lower_object_id(s: &str) -> bool {
    matches!(s.len(), 40 | 64) && s.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}

/// [`basis_exclusions`] in a few Git processes; `None` when an answer is
/// not understood or Git fails (then nothing is concluded from it).
fn basis_exclusions_batched(
    ctx: &ExecContext,
    dir: &Path,
    refs: &[String],
    have: &[String],
) -> Option<Vec<String>> {
    let lines = |o: Vec<u8>| -> Vec<String> {
        String::from_utf8_lossy(&o)
            .lines()
            .map(|l| l.trim().to_string())
            .collect()
    };
    // The commit of each ref (every use below peels a tip to its commit:
    // `merge-base --is-ancestor` and `rev-list` both do).
    let mut tips: Vec<String> = vec![];
    if !refs.is_empty() {
        let mut args: Vec<String> = vec!["rev-parse".into()];
        args.extend(refs.iter().map(|r| format!("{r}^{{commit}}")));
        let argv: Vec<&str> = args.iter().map(String::as_str).collect();
        tips = lines(pg(ctx, dir, &argv, &[], None).ok()?);
        if tips.len() != refs.len() || !tips.iter().all(|t| is_lower_object_id(t)) {
            return None;
        }
    }
    // Which entries of `have` are commits here.
    let mut known: Vec<&String> = vec![];
    if !have.is_empty() {
        let input: String = have.iter().map(|h| format!("{h}^{{commit}}\n")).collect();
        let out = pg(
            ctx,
            dir,
            &["cat-file", "--batch-check"],
            &[],
            Some(input.into_bytes()),
        )
        .ok()?;
        let text = String::from_utf8_lossy(&out);
        let checked = super::capture::batch_checked(&text, have.len())?;
        // An entry that names a commit other than itself (a tag, peeled) is
        // not compared with the commits below as itself: the questions one
        // by one answer for it.
        let named_itself = have
            .iter()
            .zip(text.lines())
            .zip(&checked)
            .all(|((h, line), missing)| missing.is_some() || line.split(' ').next() == Some(h));
        if !named_itself {
            return None;
        }
        known = have
            .iter()
            .zip(checked)
            .filter(|(_, missing)| missing.is_none())
            .map(|(h, _)| h)
            .collect();
    }
    // For each tip, the known entries it is below (or is): those `rev-list
    // --ancestry-path ^<tip> <entries>` lists, which are the descendants of
    // the tip among the ancestors of the entries, and the tip itself.
    let mut covers: BTreeMap<&String, Vec<&String>> = BTreeMap::new();
    if !known.is_empty() {
        let mut seen: BTreeSet<&String> = BTreeSet::new();
        for t in tips.iter().filter(|t| seen.insert(*t)) {
            let mut args: Vec<String> =
                vec!["rev-list".into(), "--ancestry-path".into(), format!("^{t}")];
            args.extend(known.iter().map(|h| h.to_string()));
            let argv: Vec<&str> = args.iter().map(String::as_str).collect();
            let above: BTreeSet<String> = lines(pg(ctx, dir, &argv, &[], None).ok()?)
                .into_iter()
                .collect();
            if !above.iter().all(|c| is_lower_object_id(c)) {
                return None;
            }
            for h in &known {
                // (an entry given as a name other than the commit id is not
                // in the list as itself)
                if !is_lower_object_id(h) {
                    return None;
                }
                if *h == t || above.contains(*h) {
                    covers.entry(h).or_default().push(t);
                }
            }
        }
    }
    let mut out: Vec<String> = vec![];
    let mut below: Vec<&String> = vec![];
    for h in &known {
        match covers.get(h) {
            Some(tips) => below.extend(tips.iter().copied()),
            None => out.push(format!("^{h}")),
        }
    }
    below.sort();
    below.dedup();
    if !below.is_empty() {
        let mut args: Vec<String> = vec![
            "rev-list".into(),
            "--parents".into(),
            "--no-walk=unsorted".into(),
        ];
        args.extend(below.iter().map(|t| t.to_string()));
        let argv: Vec<&str> = args.iter().map(String::as_str).collect();
        let mut parents: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for line in lines(pg(ctx, dir, &argv, &[], None).ok()?) {
            let mut ids = line.split_whitespace().map(str::to_string);
            let commit = ids.next()?;
            let rest: Vec<String> = ids.collect();
            if !is_lower_object_id(&commit) || !rest.iter().all(|p| is_lower_object_id(p)) {
                return None;
            }
            parents.insert(commit, rest);
        }
        for t in below {
            out.extend(parents.get(t.as_str())?.iter().map(|p| format!("^{p}")));
        }
    }
    out.sort();
    out.dedup();
    Some(out)
}

/// [`basis_exclusions`] one question at a time: the way it was always
/// asked, and what is asked when the few questions of
/// [`basis_exclusions_batched`] are not answered.
fn basis_exclusions_one_by_one(
    ctx: &ExecContext,
    dir: &Path,
    refs: &[String],
    have: &[String],
) -> Result<Vec<String>> {
    let mut tips = vec![];
    for r in refs {
        let o = pg(ctx, dir, &["rev-parse", "--verify", r], &[], None)?;
        tips.push(String::from_utf8_lossy(&o).trim().to_string());
    }
    let mut out: Vec<String> = vec![];
    let mut below: Vec<&String> = vec![];
    for h in have {
        let known = pg(
            ctx,
            dir,
            &["cat-file", "-e", &format!("{h}^{{commit}}")],
            &[],
            None,
        )
        .is_ok();
        if !known {
            continue;
        }
        let mut covers: Vec<&String> = vec![];
        for t in &tips {
            if is_ancestor(ctx, dir, t, h)? {
                covers.push(t);
            }
        }
        if covers.is_empty() {
            out.push(format!("^{h}"));
        } else {
            below.extend(covers);
        }
    }
    below.sort();
    below.dedup();
    for t in below {
        let o = pg(ctx, dir, &["rev-list", "--parents", "-n1", t], &[], None)?;
        let line = String::from_utf8_lossy(&o).into_owned();
        out.extend(line.split_whitespace().skip(1).map(|p| format!("^{p}")));
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// The lines of `git bundle list-heads`: (commit, ref).
fn bundle_heads(
    ctx: &ExecContext,
    o: Opts,
    pre: &[std::ffi::OsString],
    bundle: &Path,
) -> Result<Vec<(String, String)>> {
    let out = git_run_with(
        ctx,
        o,
        pre,
        &["bundle", "list-heads", &bundle.to_string_lossy()],
        &[],
        None,
    )?;
    Ok(String::from_utf8_lossy(&out)
        .lines()
        .filter_map(|l| l.split_once(' '))
        .map(|(c, r)| (c.to_string(), r.to_string()))
        .collect())
}

fn export_impl(
    ctx: &ExecContext,
    store: &ObjectStore,
    m: &SourceManifest,
    have: Option<&[String]>,
) -> Result<PathBuf> {
    check_ids(m)?;
    let Some(commit) = &m.execution_commit else {
        bail!("{} has no Git objects ({:?})", m.source_id, m.source_kind);
    };
    let dir = holder(ctx, store, m)?;
    let mut refs = vec![snapshot_ref(&m.source_id)];
    // The index tree (what is staged) goes along in a commit of its own, so
    // that the worker can tell what was staged (`git diff --cached`).
    if let Some(tree) = &m.index_tree {
        pg(
            ctx,
            &dir,
            &["cat-file", "-e", &format!("{tree}^{{tree}}")],
            &[],
            None,
        )
        .with_context(|| format!("the index tree of {} is not in this store", m.source_id))?;
        let c = super::capture::index_commit(ctx, &dir, tree)?;
        let r = index_ref(&m.source_id);
        set_ref_once(ctx, &dir, &r, &c)?;
        refs.push(r);
    }
    // The origin base goes along under a ref of its own when the execution
    // commit's history does not hold it.
    if let Some(ob) = &m.origin_base {
        if !is_ancestor(ctx, &dir, &ob.commit, commit)? {
            let r = base_ref(&m.source_id);
            set_ref_once(ctx, &dir, &r, &ob.commit).with_context(|| {
                format!("the origin base of {} is not in this store", m.source_id)
            })?;
            refs.push(r);
        }
    }
    for sub in dirty_submodules(store, m)? {
        let r = snapshot_ref(&sub.source_id);
        let from = holder(ctx, store, &sub)?;
        if from != dir {
            pg(
                ctx,
                &dir,
                &[
                    "fetch",
                    "-q",
                    "--no-tags",
                    "--no-write-fetch-head",
                    &from.to_string_lossy(),
                    &format!("+{r}:{r}"),
                ],
                &[],
                None,
            )
            .with_context(|| format!("cannot bring the objects of {} along", sub.source_id))?;
        }
        if !refs.contains(&r) {
            refs.push(r);
        }
    }
    let out_dir = store.root().join("bundles");
    std::fs::create_dir_all(&out_dir)?;
    let name = match have {
        None => format!("{}.bundle", m.source_id),
        Some(h) => basis_bundle_name(&m.source_id, h),
    };
    let dest = out_dir.join(name);
    let tmp = super::store::tmp_name(&out_dir, "bundle");
    // Write the bundle of `refs` with the exclusions `excl` to `tmp`.
    let write = |excl: &[String]| -> Result<()> {
        let mut args: Vec<String> = vec![
            "bundle".into(),
            "create".into(),
            "-q".into(),
            tmp.to_string_lossy().into_owned(),
        ];
        args.extend(refs.iter().cloned());
        args.extend(excl.iter().cloned());
        let argv: Vec<&str> = args.iter().map(String::as_str).collect();
        if let Err(e) = pg(ctx, &dir, &argv, &[], None) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e).with_context(|| format!("cannot bundle {commit}"));
        }
        Ok(())
    };
    // Git leaves out a ref its exclusions cover; a bundle that lacks one is
    // never handed on
    // (a bundle whose refs Git cannot list is an error, not one that lacks
    // them)
    let complete = || -> Result<bool> {
        let pre = ["--git-dir".into(), dir.clone().into()];
        let heads = bundle_heads(ctx, None, &pre, &tmp).inspect_err(|_| {
            let _ = std::fs::remove_file(&tmp);
        })?;
        Ok(refs.iter().all(|r| heads.iter().any(|(_, h)| h == r)))
    };
    match have {
        None => {
            let excl: Vec<String> = m.merge_base.iter().map(|mb| format!("^{mb}")).collect();
            write(&excl)?;
        }
        Some(h) => {
            write(&basis_exclusions(ctx, &dir, &refs, h)?)?;
            if !complete()? {
                // the whole history instead: larger, but nothing is missing
                write(&[])?;
                if !complete()? {
                    let _ = std::fs::remove_file(&tmp);
                    bail!("the bundle of {} lacks a ref it needs", m.source_id);
                }
            }
        }
    }
    // (the bytes are on disk before the name is: a caller may keep the file
    // and send it again later, and a power cut must not leave a short file
    // under the name of a whole one)
    if let Err(e) = std::fs::File::open(&tmp).and_then(|f| f.sync_all()) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
    std::fs::rename(&tmp, &dest)?;
    Ok(dest)
}

/// Where an import learns of the dirty submodules below the ones `m` names.
enum Nested<'a> {
    /// From the manifests in this host's store, as far as it has them.
    Store(Option<&'a ObjectStore>),
    /// From these manifests and nothing else: the dirty submodules below `m`,
    /// each exactly once.
    Given(Vec<&'a SourceManifest>),
}

/// Bring the objects of a bundle into `clone_dir` (the worker's clone of the
/// repository) and check that the execution commit is there, with the tree
/// the manifest recorded. Nothing is fetched from the network: the bundle's
/// prerequisites (the merge base) have to be in the clone already.
///
/// The digest of `m` is checked, and it has no key: it shows that the
/// manifest holds together (nothing in it was changed after it was sealed),
/// not who made it. Anyone can seal a manifest of their own. Whether `m`
/// (and the bundle) come from where the caller thinks is for the caller to
/// establish before it calls this.
///
/// What is written and what is checked:
///
/// - Only the refs of the source are taken from the bundle: the snapshot ref
///   of `m`, the snapshot refs of its dirty submodules, and the index ref of
///   `m` when the manifest names an index tree. Each must be in the bundle
///   exactly once. They are fetched without force, all or none.
/// - The snapshot ref of `m` must be the execution commit of `m`, in the
///   bundle and afterwards in the clone. A descendant of it is refused like
///   any other commit.
/// - The manifest names the index tree, not the commit around it. So the
///   index ref is held to the commit the bundle lists for it, and of that
///   commit two things are checked: its tree is the index tree of `m`, and
///   it has no parent. Its author, dates and message are not checked.
/// - A ref that is in the clone already must be at the commit this import
///   would set it to; with another value the import is refused, before
///   anything is fetched, and the ref is left as it is. Taking the same
///   source a second time is therefore fine.
/// - A manifest holds [`MAX_DIRTY_SUBMODULES`] dirty submodule entries at
///   most, the nested manifests counted in, and the path of each is a plain
///   relative path (not empty, no `/` at its end, no `..`, no NUL or
///   newline); otherwise the import is refused before Git runs. The path of
///   a dirty submodule must be a gitlink in the tree of its commit, and the
///   commit it names must have come along.
///
/// When the import is refused, for whatever reason, the clone holds no ref
/// under `refs/local-ci/` that it did not hold before the call, and none of
/// those it held has moved. The objects a refused bundle brought stay until
/// the clone's next `git gc`.
///
/// The fetch is `git fetch --atomic`, so Git 2.31 or later is needed. Two
/// imports of one source into one clone at once are not kept apart by a lock
/// of their own: one whose fetch loses a ref's lock to the other fails, and
/// writes and removes nothing. Two sources that share a dirty submodule
/// share its snapshot ref: if one import made that ref and is then refused,
/// it removes it, also when an import of the other source has meanwhile
/// found it there. A caller that imports into one clone from several
/// threads or processes keeps the imports apart itself.
///
/// The dirty submodules below the ones `m` names are known only as far as
/// this host's store has their manifests; a host that has no store uses
/// [`import_objects_for`]. The snapshot ref of a nested dirty submodule is
/// held to the commit the bundle lists for it here (there is no manifest
/// that was sent along to hold it to).
pub fn import_objects(
    ctx: &ExecContext,
    clone_dir: &Path,
    bundle: &Path,
    m: &SourceManifest,
) -> Result<String> {
    let store = default_store(ctx).ok();
    import_impl(
        ctx,
        None,
        clone_dir,
        bundle,
        m,
        Nested::Store(store.as_ref()),
    )
}

/// Like [`import_objects`], for a receiving host that was sent the manifests
/// of the dirty submodules below `m` (`nested`, at every depth) instead of
/// having them in a store. The store of this host is not asked. Everything
/// [`import_objects`] says of what is checked, and of what a refusal leaves
/// behind, holds here too.
///
/// `nested` is not trusted any more than the bundle is, and like that of `m`
/// the digest of each is unkeyed: it shows a manifest that holds together,
/// not one that comes from the host the caller expects. Who sent `m`,
/// `nested` and the bundle is for the caller to establish.
///
/// - `nested` holds [`MAX_NESTED`] manifests at most, each with ids and a
///   digest that hold;
/// - every dirty submodule of `m`, and of each manifest reached from it,
///   must have its manifest in `nested`, and `nested` must hold no manifest
///   that is not reached that way;
/// - the snapshot ref of each must be the execution commit its manifest
///   names, in the bundle and afterwards in the clone: a ref that is already
///   in the clone with another value is refused and left as it is;
/// - the tree of that commit must be the worktree tree its manifest names,
///   and the gitlink of every dirty submodule, in `m` and in each of
///   `nested`, must be the execution commit of that submodule's manifest.
pub fn import_objects_for(
    ctx: &ExecContext,
    clone_dir: &Path,
    bundle: &Path,
    m: &SourceManifest,
    nested: &[SourceManifest],
) -> Result<String> {
    if nested.len() > MAX_NESTED {
        bail!(
            "too many nested manifests: {} (at most {MAX_NESTED})",
            nested.len()
        );
    }
    let given = reached(m, nested)?;
    import_impl(ctx, None, clone_dir, bundle, m, Nested::Given(given))
}

/// [`import_objects`] with its git processes run as `opts` says (hermetic,
/// bounded by a deadline) and ended when `ctx` is cancelled.
///
/// A call ended by the deadline or a cancel can leave refs it made (its
/// own clean-up runs under the same options and is ended too) and Git's
/// `*.lock` files behind. Call [`remove_imported_refs_with`] again with a
/// new deadline, and after a cancel with a context from
/// [`ExecContext::fresh_attempt`]: under a cancelled context every call fails
/// before Git starts.
pub fn import_objects_with(
    ctx: &ExecContext,
    clone_dir: &Path,
    bundle: &Path,
    m: &SourceManifest,
    opts: &GitOptions,
) -> Result<String> {
    let store = default_store(ctx).ok();
    let o = opts.for_repo(clone_dir);
    import_impl(
        ctx,
        Some(&o),
        clone_dir,
        bundle,
        m,
        Nested::Store(store.as_ref()),
    )
}

/// [`import_objects_for`] with its git processes run as `opts` says
/// (hermetic, bounded by a deadline) and ended when `ctx` is cancelled.
///
/// A call ended by the deadline or a cancel can leave refs it made (its
/// own clean-up runs under the same options and is ended too) and Git's
/// `*.lock` files behind. Call [`remove_imported_refs_with`] again with a
/// new deadline, and after a cancel with a context from
/// [`ExecContext::fresh_attempt`]: under a cancelled context every call fails
/// before Git starts.
pub fn import_objects_for_with(
    ctx: &ExecContext,
    clone_dir: &Path,
    bundle: &Path,
    m: &SourceManifest,
    nested: &[SourceManifest],
    opts: &GitOptions,
) -> Result<String> {
    if nested.len() > MAX_NESTED {
        bail!(
            "too many nested manifests: {} (at most {MAX_NESTED})",
            nested.len()
        );
    }
    let given = reached(m, nested)?;
    let o = opts.for_repo(clone_dir);
    import_impl(ctx, Some(&o), clone_dir, bundle, m, Nested::Given(given))
}

/// The manifests of `nested` in the order they are reached from the dirty
/// submodules of `m`. One that is needed and not there is an error, and so
/// is one that is there and not needed.
fn reached<'a>(
    m: &SourceManifest,
    nested: &'a [SourceManifest],
) -> Result<Vec<&'a SourceManifest>> {
    let mut by_id = std::collections::BTreeMap::new();
    for n in nested {
        check_ids(n)?;
        super::capture::check_digest(n)?;
        if n.execution_commit.is_none() || n.worktree_tree.is_none() {
            bail!("the nested manifest {} has no Git objects", n.source_id);
        }
        by_id.insert(n.source_id.as_str(), n);
    }
    let mut out: Vec<&SourceManifest> = vec![];
    let mut seen = std::collections::BTreeSet::new();
    let mut todo: Vec<&[SubmoduleRef]> = vec![&m.submodules];
    while let Some(subs) = todo.pop() {
        for s in subs.iter().filter(|s| s.dirty) {
            let Some(id) = &s.source_id else { continue };
            check_source_id(id)?;
            let Some(n) = by_id.get(id.as_str()).copied() else {
                bail!(
                    "submodule {}: the manifest of {id} was not given",
                    s.path.display()
                );
            };
            // a manifest seen before is not walked again (nor can a ring of
            // them go on for ever)
            if seen.insert(id.as_str()) {
                out.push(n);
                todo.push(&n.submodules);
            }
        }
    }
    if let Some(id) = by_id.keys().find(|id| !seen.contains(*id)) {
        bail!(
            "the manifest {id} is not of a dirty submodule below {}",
            m.source_id
        );
    }
    Ok(out)
}

/// A ref an import sets.
struct Planned {
    name: String,
    /// The commit the bundle has it at (and, where a manifest names one, the
    /// commit the manifest names).
    commit: String,
    /// Whether the ref was in the clone before the import (with that value).
    was_here: bool,
}

fn corrupt(what: String) -> anyhow::Error {
    SourceError::Corrupt { what }.into()
}

/// Count one dirty submodule entry of a manifest toward
/// [`MAX_DIRTY_SUBMODULES`] and look at its path. No Git runs here.
fn admit(entries: &mut usize, s: &SubmoduleRef) -> Result<()> {
    *entries += 1;
    if *entries > MAX_DIRTY_SUBMODULES {
        bail!("too many dirty submodules (at most {MAX_DIRTY_SUBMODULES})");
    }
    check_submodule_path(&s.path)
}

/// The path of a submodule in a manifest from elsewhere, before it is given
/// to Git: relative, not empty, no `/` at its end (Git would list what is
/// below it), no `..`, and neither a NUL nor a newline in it.
fn check_submodule_path(p: &RelPath) -> Result<()> {
    let b = p.0.as_slice();
    let bad = b.is_empty()
        || b.first() == Some(&b'/')
        || b.last() == Some(&b'/')
        || b.iter().any(|c| *c == 0 || *c == b'\n')
        || b.split(|c| *c == b'/').any(|part| part == b"..");
    if bad {
        return Err(corrupt(format!(
            "not a submodule path: {:?}",
            String::from_utf8_lossy(b)
        )));
    }
    Ok(())
}

/// What the store of this host tells of the dirty submodules below `m`: the
/// source ids of all of them (those of a manifest the store has included),
/// and the manifests the store has, by id. Reads files only.
fn store_walk(
    m: &SourceManifest,
    store: Option<&ObjectStore>,
) -> Result<(Vec<String>, BTreeMap<String, SourceManifest>)> {
    let mut ids = BTreeSet::new();
    let mut known = BTreeMap::new();
    let mut entries = 0;
    let mut todo = vec![m.submodules.clone()];
    while let Some(subs) = todo.pop() {
        for s in subs.iter().filter(|s| s.dirty) {
            admit(&mut entries, s)?;
            let Some(id) = &s.source_id else { continue };
            // an id that is not a source id is refused: it ends up in a ref
            // name
            check_source_id(id)?;
            // a manifest seen before is not walked again
            if !ids.insert(id.clone()) {
                continue;
            }
            if let Some(n) = store.map(|st| st.load_manifest(id)).transpose()?.flatten() {
                check_ids(&n)?;
                todo.push(n.submodules.clone());
                known.insert(id.clone(), n);
            }
        }
    }
    Ok((ids.into_iter().collect(), known))
}

fn import_impl(
    ctx: &ExecContext,
    o: Opts,
    clone_dir: &Path,
    bundle: &Path,
    m: &SourceManifest,
    nested: Nested,
) -> Result<String> {
    // a manifest nobody has verified is not taken for what it says
    super::capture::check_digest(m)?;
    check_ids(m)?;
    let Some(commit) = &m.execution_commit else {
        bail!("{} has no Git objects", m.source_id);
    };
    // the snapshot of `m`, those of its dirty submodules, and the index
    // commit: named one by one, so a bundle cannot put another ref in the
    // clone. With each, the commit a manifest names for it (none for the
    // index commit, nor for a submodule known by its id alone).
    let own = snapshot_ref(&m.source_id);
    let mut wanted: Vec<(String, Option<&str>)> = vec![(own.clone(), Some(commit.as_str()))];
    // Before Git runs: the dirty submodule entries are counted and their
    // paths looked at.
    let known = match &nested {
        Nested::Store(store) => {
            let (ids, known) = store_walk(m, *store)?;
            for id in ids.iter().filter(|id| **id != m.source_id) {
                wanted.push((snapshot_ref(id), None));
            }
            known
        }
        Nested::Given(list) => {
            let mut entries = 0;
            for s in std::iter::once(m)
                .chain(list.iter().copied())
                .flat_map(|n| n.submodules.iter().filter(|s| s.dirty))
            {
                admit(&mut entries, s)?;
            }
            for n in list.iter().filter(|n| n.source_id != m.source_id) {
                wanted.push((snapshot_ref(&n.source_id), n.execution_commit.as_deref()));
            }
            BTreeMap::new()
        }
    };
    if m.index_tree.is_some() {
        wanted.push((index_ref(&m.source_id), None));
    }
    let pre = ["-C".into(), clone_dir.into()];
    git_run_with(
        ctx,
        o,
        &pre,
        &["bundle", "verify", "-q", &bundle.to_string_lossy()],
        &[],
        None,
    )
    .context("the bundle does not fit this clone (its base is missing)")?;
    // What the fetch below would write is looked at first: a ref the bundle
    // lacks or has twice, one it has at a commit the manifest does not name,
    // and one that is in the clone with another value are refused while the
    // clone is still as it was.
    let heads = bundle_heads(ctx, o, &pre, bundle)?;
    // The origin base rides along only when the execution commit's history
    // does not hold it: its ref is taken when the bundle lists it, and then
    // only at the commit the manifest names.
    if let Some(ob) = &m.origin_base {
        let r = base_ref(&m.source_id);
        if heads.iter().any(|(_, h)| *h == r) {
            wanted.push((r, Some(ob.commit.as_str())));
        }
    }
    let mut plan: Vec<Planned> = vec![];
    for (r, named) in &wanted {
        let mut found = heads
            .iter()
            .filter(|(_, h)| h == r)
            .map(|(c, _)| c.as_str());
        let at = match (found.next(), found.next()) {
            (Some(c), None) => c,
            (None, _) => {
                let hint = if r.starts_with("refs/local-ci/index/") {
                    " (a bundle made without the index tree has no index ref)"
                } else {
                    ""
                };
                return Err(corrupt(format!("the bundle has no {r}{hint}")));
            }
            (Some(_), Some(_)) => {
                return Err(corrupt(format!("the bundle has {r} more than once")));
            }
        };
        if !is_hex40(at) {
            return Err(corrupt(format!("the bundle has {r} at {at:?}")));
        }
        if let Some(want) = named.filter(|w| *w != at) {
            return Err(corrupt(format!(
                "the bundle has {r} at {at}, its manifest says {want}"
            )));
        }
        let here = ref_value(ctx, o, &pre, r)?;
        if let Some(c) = here.as_deref().filter(|c| *c != at) {
            return Err(corrupt(match named {
                Some(want) => format!("{r} is already here at {c}, its manifest says {want}"),
                None => format!("{r} is already here at {c}, the bundle has it at {at}"),
            }));
        }
        plan.push(Planned {
            name: r.clone(),
            commit: at.to_string(),
            was_here: here.is_some(),
        });
    }
    // Without force, and all refs or none: a fetch that fails has written no
    // ref.
    let bundle_path = bundle.to_string_lossy();
    let refspecs: Vec<String> = plan.iter().map(|p| format!("{0}:{0}", p.name)).collect();
    // no auto gc or maintenance: it could go on in the background (packing
    // refs, among others) after the import returns, outside any lock the
    // caller holds around it
    let mut fetch = vec![
        "-c",
        "gc.auto=0",
        "-c",
        "maintenance.auto=false",
        "fetch",
        "-q",
        "--no-tags",
        "--no-write-fetch-head",
        "--atomic",
    ];
    fetch.push(&bundle_path);
    fetch.extend(refspecs.iter().map(String::as_str));
    git_run_with(ctx, o, &pre, &fetch, &[], None).context("cannot fetch the refs of the bundle")?;
    let checked = check_imported(ctx, o, &pre, m, commit, &nested, &known, &plan);
    let Err(refused) = checked else {
        return checked;
    };
    // what was refused is not left behind: the refs this call made go (each
    // only while it is still what this call set it to)
    let mut left = vec![];
    for p in plan.iter().filter(|p| !p.was_here) {
        let gone = git_run_with(
            ctx,
            o,
            &pre,
            &["update-ref", "-d", &p.name, &p.commit],
            &[],
            None,
        );
        if gone.is_err() {
            left.push(p.name.as_str());
        }
    }
    if left.is_empty() {
        Err(refused)
    } else {
        Err(refused.context(format!(
            "the import was refused and these refs could not be removed: {}",
            left.join(", ")
        )))
    }
}

/// What an import looks at once the fetch is done. Returns the execution
/// commit.
#[allow(clippy::too_many_arguments)] // the options ride along with the context
fn check_imported(
    ctx: &ExecContext,
    o: Opts,
    pre: &[std::ffi::OsString],
    m: &SourceManifest,
    commit: &str,
    nested: &Nested,
    known: &BTreeMap<String, SourceManifest>,
    plan: &[Planned],
) -> Result<String> {
    // every ref is the commit that was looked at before the fetch
    for p in plan {
        let at = ref_value(ctx, o, pre, &p.name)?.unwrap_or_default();
        if at != p.commit {
            return Err(corrupt(format!(
                "{} is {at:?} after the fetch, not {}",
                p.name, p.commit
            )));
        }
    }
    let got = String::from_utf8_lossy(&git_run_with(
        ctx,
        o,
        pre,
        &["rev-parse", "--verify", &format!("{commit}^{{commit}}")],
        &[],
        None,
    )?)
    .trim()
    .to_string();
    if let Some(tree) = &m.worktree_tree {
        check_tree(ctx, o, pre, commit, tree)?;
    }
    // the origin base is here, under its own ref or in the history
    if let Some(ob) = &m.origin_base {
        let here = git_says(
            ctx,
            o,
            pre,
            &["cat-file", "-e", &format!("{}^{{commit}}", ob.commit)],
        );
        if !matches!(here, Ok(Some(_))) {
            return Err(corrupt(format!(
                "the origin base {} of {} did not come along",
                ob.commit, m.source_id
            )));
        }
    }
    // the index tree came along (in the commit of its own ref) and is the one
    // the manifest names
    if let Some(tree) = &m.index_tree {
        let c = git_run_with(
            ctx,
            o,
            pre,
            &[
                "rev-parse",
                "--verify",
                &format!("{}^{{tree}}", index_ref(&m.source_id)),
            ],
            &[],
            None,
        )
        .map_err(|_| SourceError::Corrupt {
            what: format!("the bundle has no index tree for {}", m.source_id),
        })?;
        let got = String::from_utf8_lossy(&c).trim().to_string();
        if &got != tree {
            return Err(corrupt(format!(
                "the index tree is {got}, the manifest says {tree}"
            )));
        }
        // a commit around the tree and nothing more: no history rides along
        let n = git_run_with(
            ctx,
            o,
            pre,
            &["rev-list", "--count", &index_ref(&m.source_id)],
            &[],
            None,
        )?;
        if String::from_utf8_lossy(&n).trim() != "1" {
            return Err(corrupt(format!(
                "the index commit of {} has a history",
                m.source_id
            )));
        }
    }
    let mut links = Gitlinks {
        ctx,
        o,
        pre,
        read: BTreeMap::new(),
    };
    match nested {
        // a dirty submodule's commit is what the gitlink names: it has come
        // along, and so have the dirty ones below it (known from their
        // manifests, when this host has them)
        Nested::Store(_) => {
            let mut done = BTreeSet::new();
            let mut todo = vec![(commit.to_string(), &m.submodules)];
            while let Some((at, subs)) = todo.pop() {
                for sub in subs.iter().filter(|s| s.dirty) {
                    let sha = links.of(&at, sub)?;
                    let Some(id) = &sub.source_id else { continue };
                    let Some(n) = known.get(id) else { continue };
                    if done.insert((sha.clone(), id.as_str())) {
                        todo.push((sha, &n.submodules));
                    }
                }
            }
        }
        Nested::Given(list) => {
            let commit_of = |id: &str| {
                list.iter()
                    .find(|n| n.source_id == id)
                    .and_then(|n| n.execution_commit.as_deref())
            };
            // each nested snapshot (its ref is the commit its manifest
            // names) has the tree its manifest names
            for n in list {
                check_tree(
                    ctx,
                    o,
                    pre,
                    n.execution_commit.as_deref().unwrap_or_default(),
                    n.worktree_tree.as_deref().unwrap_or_default(),
                )?;
            }
            // at every level, a dirty submodule's gitlink names the commit
            // of that submodule's manifest
            let levels = std::iter::once((commit, &m.submodules)).chain(list.iter().map(|n| {
                (
                    n.execution_commit.as_deref().unwrap_or_default(),
                    &n.submodules,
                )
            }));
            for (at, subs) in levels {
                for sub in subs.iter().filter(|s| s.dirty) {
                    // read once for a commit and a path, compared for every
                    // entry
                    let sha = links.of(at, sub)?;
                    let want = sub.source_id.as_deref().and_then(commit_of);
                    if want.is_some_and(|w| w != sha) {
                        return Err(corrupt(format!(
                            "the gitlink of submodule {} is {sha}, its manifest says {}",
                            sub.path.display(),
                            want.unwrap_or_default()
                        )));
                    }
                }
            }
        }
    }
    Ok(got)
}

/// `commit` must have the tree `tree`.
fn check_tree(
    ctx: &ExecContext,
    o: Opts,
    pre: &[std::ffi::OsString],
    commit: &str,
    tree: &str,
) -> Result<()> {
    let t = String::from_utf8_lossy(&git_run_with(
        ctx,
        o,
        pre,
        &["rev-parse", "--verify", &format!("{commit}^{{tree}}")],
        &[],
        None,
    )?)
    .trim()
    .to_string();
    if t != tree {
        return Err(corrupt(format!(
            "commit {commit} has tree {t}, the manifest says {tree}"
        )));
    }
    Ok(())
}

/// The gitlinks an import has read: one `git ls-tree` for a commit and a
/// path, however many entries of the manifests name them, and
/// [`MAX_DIRTY_SUBMODULES`] of them at most.
struct Gitlinks<'a> {
    ctx: &'a ExecContext,
    o: Opts<'a>,
    pre: &'a [std::ffi::OsString],
    read: BTreeMap<(String, Vec<u8>), String>,
}

impl Gitlinks<'_> {
    fn of(&mut self, commit: &str, sub: &SubmoduleRef) -> Result<String> {
        let key = (commit.to_string(), sub.path.0.clone());
        if let Some(sha) = self.read.get(&key) {
            return Ok(sha.clone());
        }
        if self.read.len() >= MAX_DIRTY_SUBMODULES {
            bail!("too many dirty submodules (at most {MAX_DIRTY_SUBMODULES})");
        }
        let sha = gitlink_here(self.ctx, self.o, self.pre, commit, sub)?;
        self.read.insert(key, sha.clone());
        Ok(sha)
    }
}

/// The commit the gitlink of `sub` names in the tree of `commit`: the path
/// must be a gitlink there (not a file, a directory or nothing), and the
/// commit it names must be here.
fn gitlink_here(
    ctx: &ExecContext,
    o: Opts,
    pre: &[std::ffi::OsString],
    commit: &str,
    sub: &SubmoduleRef,
) -> Result<String> {
    use std::os::unix::ffi::OsStringExt;
    check_submodule_path(&sub.path)?;
    // the path is taken as it is written (no pathspec magic) and from the
    // root of the tree
    let mut args: Vec<std::ffi::OsString> = vec!["--literal-pathspecs".into()];
    args.extend(pre.iter().cloned());
    args.extend(["ls-tree", "-z", "--full-tree", commit, "--"].map(std::ffi::OsString::from));
    args.push(std::ffi::OsString::from_vec(sub.path.0.clone()));
    let out = git_run_os_with(ctx, o, None, &args, &[], None)?;
    // `<mode> <type> <id>\t<name>\0`, exactly once, and the name is the path
    let records: Vec<&[u8]> = out.split(|c| *c == 0).filter(|r| !r.is_empty()).collect();
    let sha = match records.as_slice() {
        [one] => one
            .iter()
            .position(|c| *c == b'\t')
            .and_then(|i| {
                let meta = std::str::from_utf8(&one[..i]).ok()?;
                (one[i + 1..] == sub.path.0[..]).then_some(meta)
            })
            .and_then(|meta| {
                let mut f = meta.split(' ');
                match (f.next(), f.next(), f.next(), f.next()) {
                    (Some("160000"), Some("commit"), Some(sha), None) if is_hex40(sha) => {
                        Some(sha.to_string())
                    }
                    _ => None,
                }
            }),
        _ => None,
    };
    let Some(sha) = sha else {
        return Err(corrupt(format!(
            "submodule {} is not a gitlink in {commit}",
            sub.path.display()
        )));
    };
    let here = git_run_with(
        ctx,
        o,
        pre,
        &["cat-file", "-e", &format!("{sha}^{{commit}}")],
        &[],
        None,
    )
    .is_ok();
    if !here {
        return Err(corrupt(format!(
            "the commit of submodule {} is not in the bundle",
            sub.path.display()
        )));
    }
    Ok(sha)
}

#[cfg(test)]
mod basis_tests {
    use super::*;

    /// A bare repository with this history (`T` is an annotated tag of
    /// `c`, `R` a commit without parents):
    ///
    /// ```text
    /// a - b - c - m
    ///      \     /
    ///       d ---       R
    /// ```
    struct Repo {
        _tmp: tempfile::TempDir,
        dir: PathBuf,
        ctx: ExecContext,
        ids: BTreeMap<&'static str, String>,
    }

    impl Repo {
        fn git(&self, args: &[&str]) -> String {
            String::from_utf8(pg(&self.ctx, &self.dir, args, &[], None).unwrap())
                .unwrap()
                .trim()
                .to_string()
        }
        fn commit(&mut self, name: &'static str, parents: &[&str]) {
            let tree = self.git(&["mktree"]);
            let mut args = vec!["commit-tree", &tree, "-m", name];
            let ids: Vec<String> = parents.iter().map(|p| self.ids[p].clone()).collect();
            for id in &ids {
                args.extend(["-p", id]);
            }
            let id = self.git(&args);
            self.git(&["update-ref", &format!("refs/test/{name}"), &id]);
            self.ids.insert(name, id);
        }
        fn new() -> Repo {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().join("r.git");
            let ctx = ExecContext::new(
                [
                    ("PATH", "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin"),
                    ("HOME", "/nonexistent"),
                    ("GIT_CONFIG_NOSYSTEM", "1"),
                    ("GIT_AUTHOR_NAME", "t"),
                    ("GIT_AUTHOR_EMAIL", "t@example.invalid"),
                    ("GIT_COMMITTER_NAME", "t"),
                    ("GIT_COMMITTER_EMAIL", "t@example.invalid"),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            );
            let mut repo = Repo {
                _tmp: tmp,
                dir,
                ctx,
                ids: BTreeMap::new(),
            };
            assert!(repo
                .ctx
                .command("git")
                .args(["init", "-q", "--bare"])
                .arg(&repo.dir)
                .status()
                .unwrap()
                .success());
            repo.commit("a", &[]);
            repo.commit("b", &["a"]);
            repo.commit("c", &["b"]);
            repo.commit("d", &["b"]);
            repo.commit("m", &["c", "d"]);
            repo.commit("R", &[]);
            let c = repo.ids["c"].clone();
            repo.git(&["tag", "-a", "-m", "t", "T", &c]);
            repo
        }
        fn refs(&self, names: &[&str]) -> Vec<String> {
            names
                .iter()
                .map(|n| match *n {
                    "T" => "refs/tags/T".to_string(),
                    n => format!("refs/test/{n}"),
                })
                .collect()
        }
        fn have(&self, names: &[&str]) -> Vec<String> {
            let mut out: Vec<String> = names
                .iter()
                .map(|n| match *n {
                    "unknown" => "1".repeat(40),
                    "tree" => self.git(&["rev-parse", &format!("{}^{{tree}}", self.ids["a"])]),
                    "tag" => self.git(&["rev-parse", "refs/tags/T"]),
                    n => self.ids[n].clone(),
                })
                .collect();
            out.sort();
            out.dedup();
            out
        }
    }

    /// The few questions give the answer the one-by-one questions give,
    /// on every shape the exclusions take: an entry that is a tip, entries
    /// above and below tips, entries that are not commits here, a tip
    /// without parents, a merge, several tips, and a tip that is a tag.
    #[test]
    fn the_few_questions_answer_as_the_questions_one_by_one() {
        let repo = Repo::new();
        let tips: [&[&str]; 6] = [&["m"], &["c"], &["c", "R"], &["d", "m"], &["T"], &[]];
        let haves: [&[&str]; 11] = [
            &[],
            &["b"],
            &["c"],
            &["m"],
            &["a", "d"],
            &["unknown", "tree", "b"],
            &["R"],
            &["c", "d", "m", "R", "a"],
            &["unknown"],
            &["tag", "b"],
            &["tag"],
        ];
        for t in tips {
            for h in haves {
                let (refs, have) = (repo.refs(t), repo.have(h));
                let batched = basis_exclusions_batched(&repo.ctx, &repo.dir, &refs, &have);
                let one = basis_exclusions_one_by_one(&repo.ctx, &repo.dir, &refs, &have).unwrap();
                let both = basis_exclusions(&repo.ctx, &repo.dir, &refs, &have).unwrap();
                assert_eq!(both, one, "tips {t:?}, have {h:?}");
                // (an entry that is a tag, not a commit, is answered one by
                // one: the few questions peel it)
                if h.contains(&"tag") {
                    assert_eq!(batched, None, "tips {t:?}, have {h:?}");
                } else {
                    assert_eq!(batched.as_ref(), Some(&one), "tips {t:?}, have {h:?}");
                }
            }
        }
        // what it comes to, for one of them: `m` lies above `c`, whose
        // parent `b` is excluded instead; `R` is below no tip
        let refs = repo.refs(&["c"]);
        let have = repo.have(&["m", "R"]);
        let mut want = vec![format!("^{}", repo.ids["b"]), format!("^{}", repo.ids["R"])];
        want.sort();
        assert_eq!(
            basis_exclusions(&repo.ctx, &repo.dir, &refs, &have).unwrap(),
            want
        );
    }

    /// A ref that is not here fails the few questions, and the one-by-one
    /// questions give their error.
    #[test]
    fn a_missing_ref_is_the_error_of_the_one_by_one_questions() {
        let repo = Repo::new();
        let refs = vec!["refs/test/nothing".to_string()];
        let have = repo.have(&["b"]);
        assert!(basis_exclusions_batched(&repo.ctx, &repo.dir, &refs, &have).is_none());
        let one = basis_exclusions_one_by_one(&repo.ctx, &repo.dir, &refs, &have).unwrap_err();
        let both = basis_exclusions(&repo.ctx, &repo.dir, &refs, &have).unwrap_err();
        assert_eq!(format!("{both:#}"), format!("{one:#}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const R: &str = "refs/local-ci/snapshots/src-0123456789abcdef0123456789abcdef";

    fn names(packed: Option<&str>, loose: bool) -> bool {
        let tmp = tempfile::tempdir().unwrap();
        if let Some(p) = packed {
            std::fs::write(tmp.path().join("packed-refs"), p).unwrap();
        }
        if loose {
            let f = tmp.path().join(R);
            std::fs::create_dir_all(f.parent().unwrap()).unwrap();
            std::fs::write(f, "0".repeat(40) + "\n").unwrap();
        }
        names_ref(tmp.path(), R)
    }

    #[test]
    fn a_ref_is_named_by_its_loose_file_or_by_a_ref_line_of_packed_refs() {
        let id = "a".repeat(40);
        assert!(!names(None, false));
        assert!(names(None, true));
        assert!(names(
            Some(&format!("# pack-refs with: peeled\n{id} {R}\n")),
            false
        ));
        assert!(names(Some(&format!("{id} refs/heads/x\n{id} {R}")), false));
        // not a line that only ends with the name, a peeled line, a comment,
        // or a line without an object id
        for not in [
            format!("{id} refs/other/{R}\n"),
            format!("^{id} {R}\n"),
            format!("# {R}\n"),
            format!(" {R}\n"),
            format!("{R}\n"),
            format!("{id} {R}x\n"),
        ] {
            assert!(!names(Some(&not), false), "{not:?}");
        }
    }
}
