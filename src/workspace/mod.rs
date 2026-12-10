//! The worker's workspaces (spec 22.5, chapter 6).
//!
//! A repository has one canonical clone on the worker (where bundles are
//! received); every attempt of a Git source gets a worktree of it made by
//! `fast-worktree` at the source's execution commit (the project's
//! `.fast-worktree.toml` prepares the dependencies), then the verified files of
//! the source are laid over it. A directory snapshot gets a plain directory.
//! `exec --in-place` uses the user's own worktree and never removes it.
//!
//! All of it is blocking (Git, file I/O, child processes): call it from a
//! dedicated thread or `spawn_blocking`.
//!
//! Locks (per canonical clone, in `<clone>/.git`): adds of one commit share
//! the clone; moving its checkout to another commit is exclusive. A
//! writer-priority `intent` lock keeps a stream of adds of one commit from
//! starving an add of another: whoever wants the main lock passes through the
//! intent lock first, and a writer holds it while it waits for the readers to
//! drain. Removals and their branch cleanup use the same two locks.
//!
//! A repository that has a worker crash mid-way is repaired lazily: a create
//! of the same attempt clears what the dead one left, and
//! [`Workspaces::sweep_orphans`] (the worker's startup, S10) clears the
//! directories no record names.

pub mod embedded;
mod fastwt;
mod git;
pub mod in_place;
pub mod plan;
pub mod prepare_tools;

pub use fastwt::{
    preset_identity_var, without_preset_identities, CliFastWorktree, FastWorktree,
    DEFAULT_TIMEOUT as DEFAULT_PREPARE_TIMEOUT, PRESET_TOOLS,
};
pub use plan::FwFailure;

use crate::error::{ApiError, BlockedReason, ErrorCode};
use crate::ids::AttemptId;
use crate::platform::flock::HeldLock;
use crate::platform::owned_temp::OwnedTemp;
use crate::source::classify::api_error_of;
use crate::source::retention::CloneGc;
use crate::source::{ObjectsRepo, SourceStore};
use git::Env;
use local_ci::source::SourceManifest as CiManifest;
use plan::Flavor;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

// Git removes this private per-worktree ref with the worktree registration.
// It keeps the admission snapshot reachable even after reproducing the original HEAD.
/// The bound of one step 4 row, all its git calls together (local-ci's
/// deadline; a git still running then has 2 s between SIGTERM and SIGKILL).
const REF_ROW_LIMIT: std::time::Duration = std::time::Duration::from_secs(20);
/// The bound of one gc of (e) in a clone; one past it is ended, and the
/// clone's next gc is a day later.
const GC_LIMIT: std::time::Duration = std::time::Duration::from_secs(600);
/// The configuration of the clone gc's command line (review round 1, M2,
/// L3): no packing of refs (step 4 removes loose refs), no worktree prune,
/// no reflog expiry (it would take ref
/// locks in the linked worktrees: with both set to `never` gc skips its
/// reflog step), no auto gc or maintenance of its own.
const GC_CONFIG: [&str; 7] = [
    "gc.packRefs=false",
    "gc.worktreePruneExpire=never",
    "gc.reflogExpire=never",
    "gc.reflogExpireUnreachable=never",
    "gc.auto=0",
    "maintenance.auto=false",
    // (a gc ended by `stop` or its bound may die while it writes the
    // commit-graph and leave `objects/info/commit-graph.lock`; since a lock
    // file in the clone is never removed, every later gc would then fail
    // on it for good)
    "gc.writeCommitGraph=false",
];
/// For belt's gits that move the main checkout's HEAD (review round 1, M1).
const NO_REFLOG: &str = "core.logAllRefUpdates=false";
const CLEANUP_COMMIT: &str = "refs/worktree/belt-cleanup";

/// What kind of workspace this is, and so how it goes away.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkspaceKind {
    /// A worktree of the canonical clone `clone`, on `branch`.
    Worktree { clone: PathBuf, branch: String },
    /// A plain directory the runner made.
    Directory,
    /// The user's own worktree: never removed, never copied.
    InPlace,
}

/// A prepared workspace: where the run's files are, and where it starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Workspace {
    pub root: PathBuf,
    pub cwd: PathBuf,
    pub kind: WorkspaceKind,
    /// `git diff` and `git diff --cached` in the workspace show what the
    /// original's did (spec 6): the branch is at the original's HEAD and the
    /// index is the original's. `false` when the clone lacked the object to
    /// do it (see `warnings`); `true` when nothing was lost, which is also
    /// what a directory or in-place workspace says.
    pub index_reproduced: bool,
    /// What the supervisor reports as events: things that did not stop the
    /// workspace from being made but a user should know.
    #[serde(default)]
    pub warnings: Vec<String>,
    /// What `fast-worktree add` wrote into the worktree before the source
    /// was laid over it (installed or cloned dependencies, hook output):
    /// the paths, relative to `root`, that Git did not track right after the
    /// add, minus any that is or holds a captured entry (spec 22.5). Only
    /// these are left out when the task checks the workspace against the
    /// captured source; every other byte must still match.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prepared: Vec<String>,
}

impl Workspace {
    fn plain(root: PathBuf, cwd: PathBuf, kind: WorkspaceKind) -> Self {
        Workspace {
            root,
            cwd,
            kind,
            index_reproduced: true,
            warnings: Vec::new(),
            prepared: Vec::new(),
        }
    }
}

/// The worker's workspaces under its state directory: `clones/` holds the
/// canonical clones, `workspaces/` one directory per attempt.
pub struct Workspaces {
    state_dir: PathBuf,
    env: Env,
    fw: Arc<dyn FastWorktree>,
}

fn internal(e: anyhow::Error) -> ApiError {
    api_error_of(&e)
}

/// The paths of `git ls-files -z --others --directory` (a directory ends in
/// `/`), without the trailing `/`, leaving out each one that is a captured
/// entry of `m` or a directory above one.
pub(crate) fn prepared_of(listing: &str, m: &CiManifest) -> Vec<String> {
    let holds_captured = |p: &str| {
        m.object_manifest.entries.iter().any(|entry| {
            let e = entry.path.0.as_slice();
            e == p.as_bytes() || (e.starts_with(p.as_bytes()) && e.get(p.len()) == Some(&b'/'))
        })
    };
    let mut out: Vec<String> = listing
        .split('\0')
        .map(|p| p.trim_end_matches('/'))
        .filter(|p| !p.is_empty() && !holds_captured(p))
        .map(str::to_string)
        .collect();
    out.sort();
    out.dedup();
    out
}

/// The empty file that tells Spotlight not to index a directory tree.
pub const SPOTLIGHT_MARKER: &str = ".metadata_never_index";

/// On macOS, keep the workspaces (sources, build output) out of the
/// Spotlight index (spec 25.10): `mds` would read every file a job writes.
/// Best effort: a marker that cannot be written only costs indexing.
fn keep_out_of_spotlight(root: &Path) {
    if cfg!(target_os = "macos") {
        let marker = root.join(SPOTLIGHT_MARKER);
        if std::fs::symlink_metadata(&marker).is_err() {
            let _ = std::fs::File::create(&marker);
        }
    }
}

fn io_err(what: &str, e: std::io::Error) -> ApiError {
    ApiError::new(ErrorCode::Internal, format!("{what}: {e}"))
}

impl Workspaces {
    pub fn new(state_dir: PathBuf, env: Env, fw: Arc<dyn FastWorktree>) -> Self {
        Workspaces { state_dir, env, fw }
    }

    /// What a worker asks of its Git before it serves anything: that it
    /// runs, and is 2.31 or newer (`git fetch --atomic`). An older one would fail
    /// every bundle it is sent, whatever the bundle.
    pub fn check_git(&self) -> Result<(), ApiError> {
        git::check_version(&self.env).map_err(|e| {
            ApiError::blocked(
                BlockedReason::EnvironmentMismatch,
                format!("this worker cannot start: {e:#}"),
            )
        })
    }

    pub fn workspaces_root(&self) -> PathBuf {
        self.state_dir.join("workspaces")
    }

    pub fn clones_root(&self) -> PathBuf {
        self.state_dir.join("clones")
    }

    /// The canonical clone of `repository_id`, made when it is not there yet:
    /// empty (what a worker does: its clone has no `origin`, and bundles bring
    /// all it holds), or cloned from `seed` (a path or URL of the
    /// repository). An existing clone must have
    /// been made from the same `seed` (`Conflict` otherwise: its objects and
    /// its `origin` would be another repository's). Safe to call from several
    /// threads and processes at once.
    pub fn ensure_clone(
        &self,
        repository_id: &str,
        seed: Option<&str>,
    ) -> Result<ObjectsRepo, ApiError> {
        let root = self.clones_root();
        std::fs::create_dir_all(&root)
            .map_err(|e| io_err("cannot create the clones directory", e))?;
        let name = plan::clone_dir_name(repository_id);
        let dir = root.join(&name);
        let lock = open_lock(&root.join(format!("{name}.lock")))?;
        lock.lock()
            .map_err(|e| io_err("cannot lock the clone", e))?;
        if dir.join(".git").exists() {
            let have = git::run(&self.env, &dir, &["remote", "get-url", "origin"]).ok();
            let same = match (seed, have.as_deref()) {
                (None, None) => true,
                (Some(s), Some(h)) => same_location(s, h),
                _ => false,
            };
            if !same {
                return Err(ApiError::new(
                    ErrorCode::Conflict,
                    format!(
                        "the canonical clone of {repository_id} was made from {have:?}, not from {seed:?}"
                    ),
                ));
            }
        } else {
            // build beside, move into place: a crash leaves no half clone
            let tmp = OwnedTemp::new_in(&root, ".clone.")
                .map_err(|e| io_err("cannot make a scratch directory", e))?;
            let work = tmp.path().join("c");
            match seed {
                Some(s) => {
                    let w = work.to_string_lossy();
                    // (M1: no reflog of the main HEAD or branch: it would keep
                    // objects past the gc of spec 25.8 5b (e))
                    git::run(
                        &self.env,
                        tmp.path(),
                        &["-c", NO_REFLOG, "clone", "-q", "--", s, &w],
                    )
                    .map_err(internal)?
                }
                None => {
                    std::fs::create_dir(&work).map_err(|e| io_err("cannot create the clone", e))?;
                    git::run(&self.env, &work, &["init", "-q"]).map_err(internal)?
                }
            };
            // a leftover directory without `.git` is ours (we hold the lock)
            if std::fs::symlink_metadata(&dir).is_ok() {
                remove_tree(&dir).map_err(|e| io_err("cannot clear a broken clone", e))?;
            }
            std::fs::rename(&work, &dir).map_err(|e| io_err("cannot place the clone", e))?;
        }
        Ok(ObjectsRepo::new(self.env.clone(), dir))
    }

    /// The file whose lock keeps the imports of bundles into the clone of
    /// `repository_id` apart (opened, not locked: the caller decides how
    /// long it waits). Whoever unpacks a bundle into the clone holds it from
    /// before the clone is made until what the bundle brought is checked,
    /// and a clone left empty is removed. It is beside the clone, so it is
    /// there before the clone is, and it is not the lock [`Self::ensure_clone`]
    /// takes for itself.
    pub fn import_lock(&self, repository_id: &str) -> Result<File, ApiError> {
        let root = self.clones_root();
        std::fs::create_dir_all(&root)
            .map_err(|e| io_err("cannot create the clones directory", e))?;
        let name = plan::clone_dir_name(repository_id);
        open_lock(&root.join(format!("{name}.import.lock")))
    }

    /// The import lock of the clone `clone` (a name `r-<16 hex>`), tried
    /// without waiting: `None` when another holds it (review round 3, M-1:
    /// the `clone_ref` fill writes its rows under it).
    pub fn try_import_lock(&self, clone: &str) -> anyhow::Result<Option<HeldLock>> {
        anyhow::ensure!(
            clone.len() == 18
                && clone.starts_with("r-")
                && clone[2..]
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
            "not a clone name"
        );
        let root = self.clones_root();
        std::fs::create_dir_all(&root)?;
        let lock = open_lock(&root.join(format!("{clone}.import.lock")))
            .map_err(|e| anyhow::anyhow!("{e:?}"))?;
        match lock.try_lock() {
            Ok(()) => Ok(Some(HeldLock::new(lock))),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(e)) => Err(e.into()),
        }
    }

    /// Step 4 of the received pass (spec 25.8 5b (e)), called with no source
    /// lock held: under the import lock of the clone `clone` (a name
    /// `r-<16 hex>`) taken without waiting, unless `held()` (the source was
    /// received again), remove the refs belt's receiving put there for
    /// `source` (the snapshot and index refs, as local-ci's
    /// `remove_imported_refs_with` does, hermetic and bounded: see
    /// [`git::remove_source_refs`]),
    /// then `done()`. `false`: the lock is busy (an import is running),
    /// nothing was done. A clone that is not there has no ref to remove; one
    /// that cannot be looked at, or that (or whose `.git`) is not a real
    /// directory, is an error (the row stays). Git is bounded for the row as a
    /// whole, and ended when `stop` says so (`false`: the
    /// row stays).
    pub fn drop_imported_refs(
        &self,
        clone: &str,
        source: &str,
        held: &dyn Fn() -> anyhow::Result<bool>,
        done: &dyn Fn() -> anyhow::Result<()>,
        stop: &dyn Fn() -> bool,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(
            clone.len() == 18
                && clone.starts_with("r-")
                && clone[2..]
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
            "not a clone name"
        );
        anyhow::ensure!(
            source.len() == 36
                && source.starts_with("src-")
                && source[4..]
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "not a source id"
        );
        let root = self.clones_root();
        let dir = root.join(clone);
        let git_dir = dir.join(".git");
        let lock = match std::fs::symlink_metadata(&dir) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
            Ok(meta) => {
                // (`symlink_metadata`: a symlink is not a directory)
                anyhow::ensure!(meta.is_dir(), "the clone is not a directory");
                anyhow::ensure!(
                    std::fs::symlink_metadata(&git_dir)?.is_dir(),
                    "the clone's .git is not a directory"
                );
                let lock = open_lock(&root.join(format!("{clone}.import.lock")))
                    .map_err(|e| anyhow::anyhow!("{e:?}"))?;
                match lock.try_lock() {
                    Ok(()) => {}
                    Err(std::fs::TryLockError::WouldBlock) => return Ok(false),
                    Err(std::fs::TryLockError::Error(e)) => return Err(e.into()),
                }
                Some(HeldLock::new(lock))
            }
        };
        // (local-ci 0.20's hermetic, bounded removal; the checks above that
        // `dir` and its `.git` are real directories stay: it sets no
        // `GIT_DIR`)
        if lock.is_some() && !held()? && {
            let until = std::time::Instant::now() + REF_ROW_LIMIT;
            !git::remove_source_refs(&self.env, &dir, source, until, stop)?
        } {
            return Ok(false);
        }
        done()?;
        drop(lock);
        Ok(true)
    }

    /// The gc of spec 25.8 5b (e) in the clone `clone` (a name
    /// `r-<16 hex>`), called with no source lock held, under the clone's
    /// import lock alone, tried without waiting (no unpack, step 4 or
    /// discard writes packs and refs while gc judges what is reachable).
    /// Its safety against fast-worktree, the workspaces' git and the users'
    /// own git in the worktrees rests on Git's 14 days of grace and on the
    /// worktrees' HEAD and index being reachable, not on a lock (review
    /// round 1, M2: `ensure_clone`, `hold_clone_at` and the teardown never
    /// wait for it). The configuration that would make gc touch more is
    /// pinned on its command line ([`GC_CONFIG`]); a clone with
    /// `extensions.preciousObjects` or a `gc.recentObjectsHook` set is not
    /// collected (`Refused`). Before it, the
    /// reflog of the main checkout's HEAD (only: never a linked worktree's)
    /// is expired, under the main lock tried without waiting (skipped while
    /// it is busy), so that what only an old checkout reached can go
    /// (M1). Its gits are the bounded ones of step 4 (no inherited `GIT_*`,
    /// hooks off, their own process group, SIGTERM then SIGKILL) with the
    /// bound [`GC_LIMIT`] for both, ended when `stop` says so. Lock files
    /// left in the clone are never removed. An error: a git failed, or ran
    /// past the bound.
    pub fn gc_clone(&self, clone: &str, stop: &dyn Fn() -> bool) -> anyhow::Result<CloneGc> {
        anyhow::ensure!(clone_name_ok(clone), "not a clone name");
        let root = self.clones_root();
        let dir = root.join(clone);
        let git_dir = dir.join(".git");
        match std::fs::symlink_metadata(&dir) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(CloneGc::Ran),
            Err(e) => return Err(e.into()),
            Ok(meta) => anyhow::ensure!(meta.is_dir(), "the clone is not a directory"),
        }
        anyhow::ensure!(
            std::fs::symlink_metadata(&git_dir)?.is_dir(),
            "the clone's .git is not a directory"
        );
        let open = |path: PathBuf| open_lock(&path).map_err(|e| anyhow::anyhow!("{e:?}"));
        let try_take =
            |f: File, take: fn(&File) -> Result<(), std::fs::TryLockError>| match take(&f) {
                Ok(()) => Ok(Some(HeldLock::new(f))),
                Err(std::fs::TryLockError::WouldBlock) => Ok(None),
                Err(std::fs::TryLockError::Error(e)) => Err(anyhow::Error::from(e)),
            };
        let Some(_importing) = try_take(
            open(root.join(format!("{clone}.import.lock")))?,
            File::try_lock,
        )?
        else {
            return Ok(CloneGc::Busy);
        };
        let deadline = std::time::Instant::now() + GC_LIMIT;
        let run =
            |args: &[&str]| git::run_bounded(&self.env, &git_dir, &root, args, deadline, stop);
        // (any value counts: kept is the safe side; a hook cannot be
        // unset on the command line, and is not run)
        let refused = r"^(extensions\.preciousobjects|gc\.recentobjectshook)$";
        match run(&["config", "--get-regexp", refused])? {
            None => return Ok(CloneGc::Stopped),
            Some(0) => return Ok(CloneGc::Refused),
            Some(1) => {}
            Some(code) => anyhow::bail!("git config failed ({code})"),
        }
        // (the main lock as `lock_exclusive` takes it, through its intent
        // lock, but tried: a checkout that waits for it is not stalled
        // longer than the expire takes)
        // (a clone belt made has no such reflog: nothing to expire)
        let logged =
            std::fs::symlink_metadata(git_dir.join("logs/HEAD")).is_ok_and(|m| m.is_file());
        let main = if !logged {
            None
        } else if let Some(_intent) =
            try_take(open(git_dir.join("belt-workspace.intent"))?, File::try_lock)?
        {
            try_take(open(git_dir.join("belt-workspace.lock"))?, File::try_lock)?
        } else {
            None
        };
        if let Some(main) = main {
            let expire = [
                "reflog",
                "expire",
                "--expire=now",
                "--expire-unreachable=now",
                "HEAD",
            ];
            // (its own short bound: the main lock is held meanwhile)
            let until = deadline.min(std::time::Instant::now() + REF_ROW_LIMIT);
            match git::run_bounded(&self.env, &git_dir, &root, &expire, until, stop)? {
                None => return Ok(CloneGc::Stopped),
                Some(0) => {}
                Some(code) => anyhow::bail!("git reflog expire failed ({code})"),
            }
            drop(main);
        }
        let mut args: Vec<&str> = Vec::new();
        for c in GC_CONFIG {
            args.extend(["-c", c]);
        }
        args.extend(["gc", "--quiet", "--prune=14.days.ago"]);
        match git::run_bounded_stderr(&self.env, &git_dir, &root, &args, deadline, stop)? {
            None => Ok(CloneGc::Stopped),
            Some((0, _)) => Ok(CloneGc::Ran),
            Some((code, err)) => anyhow::bail!("git gc failed ({code}): {err}"),
        }
    }

    /// A scratch repository to try a bundle in before it touches the clone
    /// of `repository_id`: it has the refs of the clone and borrows its
    /// objects (nothing is copied, and nothing is written to the clone), or
    /// is empty when there is no clone yet. It is gone when the returned
    /// directory is dropped; one a worker that died left is cleared by
    /// [`Self::sweep_orphans`].
    pub fn rehearsal(&self, repository_id: &str) -> Result<(OwnedTemp, ObjectsRepo), ApiError> {
        let root = self.clones_root();
        std::fs::create_dir_all(&root)
            .map_err(|e| io_err("cannot create the clones directory", e))?;
        let clone = root.join(plan::clone_dir_name(repository_id));
        let tmp = OwnedTemp::new_in(&root, ".clone.")
            .map_err(|e| io_err("cannot make a scratch directory", e))?;
        let work = tmp.path().join("r");
        if clone.join(".git").exists() {
            let (from, to) = (clone.to_string_lossy(), work.to_string_lossy());
            git::run(
                &self.env,
                tmp.path(),
                &["clone", "-q", "--mirror", "--shared", "--", &from, &to],
            )
            .map_err(internal)?;
        } else {
            std::fs::create_dir(&work)
                .map_err(|e| io_err("cannot create the scratch repository", e))?;
            git::run(&self.env, &work, &["init", "-q"]).map_err(internal)?;
        }
        Ok((tmp, ObjectsRepo::new(self.env.clone(), work)))
    }

    /// Remove the clone of `repository_id` when it holds no ref: one that
    /// was made for a bundle that then did not unpack. A clone that holds
    /// anything stays. Returns whether a clone was removed.
    pub fn remove_clone_if_empty(&self, repository_id: &str) -> Result<bool, ApiError> {
        let root = self.clones_root();
        let name = plan::clone_dir_name(repository_id);
        let dir = root.join(&name);
        if !dir.join(".git").exists() {
            return Ok(false);
        }
        let lock = open_lock(&root.join(format!("{name}.lock")))?;
        lock.lock()
            .map_err(|e| io_err("cannot lock the clone", e))?;
        let refs = git::run(&self.env, &dir, &["for-each-ref", "--count=1"]).map_err(internal)?;
        if !refs.trim().is_empty() {
            return Ok(false);
        }
        remove_tree(&dir).map_err(|e| io_err("cannot remove an empty clone", e))?;
        Ok(true)
    }

    /// Bring the clone up to date with its `origin`, when it has one.
    pub fn update_clone(&self, clone: &ObjectsRepo) -> Result<(), ApiError> {
        let has_origin = git::run(&self.env, clone.dir(), &["remote"])
            .map_err(internal)?
            .lines()
            .any(|l| l == "origin");
        if has_origin {
            git::run(
                &self.env,
                clone.dir(),
                &["-c", NO_REFLOG, "fetch", "-q", "--no-tags", "origin"],
            )
            .map_err(internal)?;
        }
        Ok(())
    }

    /// The workspace of `attempt` for the source `m`. A Git source needs its
    /// canonical clone to hold the execution commit already (received by
    /// bundle); `repo` is that clone. On any failure nothing of the workspace
    /// is left behind.
    pub fn create(
        &self,
        attempt: &AttemptId,
        store: &SourceStore,
        m: &CiManifest,
        repo: Option<&ObjectsRepo>,
    ) -> Result<Workspace, ApiError> {
        self.create_skipping(attempt, store, m, repo, &[])
    }

    /// [`Self::create`], with a Git workspace's preparation leaving out the
    /// presets in `skip` (spec 22.1). A directory workspace is not prepared.
    pub fn create_skipping(
        &self,
        attempt: &AttemptId,
        store: &SourceStore,
        m: &CiManifest,
        repo: Option<&ObjectsRepo>,
        skip: &[String],
    ) -> Result<Workspace, ApiError> {
        let flavor = plan::flavor_of(m.execution_commit.as_deref(), m.repository_id.as_deref())?;
        let cwd_rel = m.cwd_relative.to_path();
        plan::check_cwd_relative(&cwd_rel)?;
        let root = self.workspaces_root();
        std::fs::create_dir_all(&root)
            .map_err(|e| io_err("cannot create the workspaces directory", e))?;
        keep_out_of_spotlight(&root);
        let dest = plan::workspace_dir(&root, attempt);
        match flavor {
            Flavor::Directory => {
                std::fs::create_dir(&dest).map_err(|e| {
                    if e.kind() == std::io::ErrorKind::AlreadyExists {
                        ApiError::new(
                            ErrorCode::Conflict,
                            format!("the workspace of {attempt} already exists"),
                        )
                    } else {
                        io_err("cannot create the workspace", e)
                    }
                })?;
                let made = store.materialize(m, &dest).map_err(internal).map(|()| {
                    Workspace::plain(dest.clone(), dest.join(&cwd_rel), WorkspaceKind::Directory)
                });
                if made.is_err() {
                    let _ = remove_tree(&dest);
                }
                made
            }
            Flavor::Git { commit, .. } => {
                let repo = repo.ok_or_else(|| {
                    ApiError::new(
                        ErrorCode::InvalidInput,
                        "a Git source needs the repository's canonical clone",
                    )
                })?;
                self.create_git(attempt, store, m, repo, &commit, &dest, skip)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn create_git(
        &self,
        attempt: &AttemptId,
        store: &SourceStore,
        m: &CiManifest,
        repo: &ObjectsRepo,
        commit: &str,
        dest: &Path,
        skip: &[String],
    ) -> Result<Workspace, ApiError> {
        if !repo.has_commit(commit) {
            return Err(ApiError::new(
                ErrorCode::NotFound,
                format!("the execution commit {commit} is not in the canonical clone"),
            ));
        }
        let clone = repo.dir();
        let branch = plan::branch_name(attempt);
        // what a create of this attempt that died left is cleared first
        self.reclaim(clone, dest, attempt)?;
        let added = {
            // Held for the whole `fast-worktree add`, not only for the
            // checkout: the project's `[[clone]]` rules copy dependencies out
            // of the clone's main checkout, which must stay at `commit` until
            // that is done.
            let _held = self.hold_clone_at(clone, commit)?;
            self.fw.add(clone, dest, &branch, commit, skip)
        };
        let made = added
            .map_err(|f| plan::fw_error("add", &f))
            .and_then(|()| self.prepared_paths(dest, m))
            .and_then(|prepared| {
                self.lay_source(store, m, dest)?;
                let (reproduced, mut warnings) =
                    self.reproduce_head(attempt, repo, dest, m, commit)?;
                warnings.extend(self.detach(attempt, repo, dest, m)?);
                Ok((prepared, (reproduced, warnings)))
            })
            .map(|(prepared, (index_reproduced, warnings))| Workspace {
                cwd: dest.join(m.cwd_relative.to_path()),
                root: dest.to_path_buf(),
                kind: WorkspaceKind::Worktree {
                    clone: clone.to_path_buf(),
                    branch: branch.clone(),
                },
                index_reproduced,
                warnings,
                prepared,
            });
        if made.is_err() {
            // best effort: the original error is the one to report
            let _ = self.teardown_worktree(clone, attempt);
        }
        made
    }

    /// The clone's lock, held, with its main checkout at `commit`. `fast-worktree`
    /// reads the project's configuration from that checkout, so it has to be
    /// at the commit the attempt runs. At the right commit already, adds
    /// share the clone (shared lock); moving it is exclusive, and waits for
    /// the adds in flight.
    fn hold_clone_at(&self, clone: &Path, commit: &str) -> Result<HeldLock, ApiError> {
        let shared = lock_shared(clone)?;
        if self.head_of(clone).as_deref() == Some(commit) {
            return Ok(shared);
        }
        // Releasing the shared lock and taking the exclusive one is not
        // atomic: another writer may move HEAD in between, so what was read
        // above is not trusted and HEAD is read again under the exclusive lock.
        drop(shared);
        let exclusive = lock_exclusive(clone)?;
        if self.head_of(clone).as_deref() != Some(commit) {
            git::run(
                &self.env,
                clone,
                &["-c", NO_REFLOG, "checkout", "-q", "-f", "--detach", commit],
            )
            .map_err(internal)?;
        }
        Ok(exclusive)
    }

    fn head_of(&self, clone: &Path) -> Option<String> {
        git::run(&self.env, clone, &["rev-parse", "HEAD"]).ok()
    }

    /// What a create of `attempt` that died (a crash, a cleaned disk) left: a
    /// directory, the branch, a worktree registration. They are ours by their
    /// names. A directory with none of the others is not a leftover of ours
    /// and is a conflict.
    fn reclaim(&self, clone: &Path, dest: &Path, attempt: &AttemptId) -> Result<(), ApiError> {
        let dir_exists = std::fs::symlink_metadata(dest).is_ok();
        let leftovers = self.branch_exists(clone, attempt)? || self.registered(clone, attempt)?;
        if !dir_exists && !leftovers {
            return Ok(());
        }
        if dir_exists && !leftovers {
            return Err(ApiError::new(
                ErrorCode::Conflict,
                format!("the workspace of {attempt} already exists"),
            ));
        }
        self.teardown_worktree(clone, attempt)
    }

    /// Whether the attempt's branch exists. A git that fails is an error, not
    /// "no branch": the caller would skip a leftover it never saw.
    fn branch_exists(&self, clone: &Path, attempt: &AttemptId) -> Result<bool, ApiError> {
        let r = format!("refs/heads/{}", plan::branch_name(attempt));
        let listed = git::run(
            &self.env,
            clone,
            &["for-each-ref", "--format=%(refname)", &r],
        )
        .map_err(internal)?;
        Ok(listed.lines().any(|line| line == r))
    }

    /// Whether the attempt's worktree is registered, read from the clone's
    /// `.git/worktrees` directly and not through `git worktree list`: Git
    /// does not lock its administrative directories against one another, and
    /// its listing dies ("failed to read .../commondir") on the entry of a
    /// worktree that another attempt's `git worktree add` or removal is making
    /// or dropping at that moment (adds and removals of one clone run side by
    /// side, under the shared lock). Every entry's `gitdir` file is read and
    /// the ones that are not there (yet) are skipped: an entry made by
    /// another process is nothing of ours, and the attempt's own is complete
    /// (its add finished) or leftover of a dead one. A clone that cannot be
    /// read is an error, not "not registered".
    fn registered(&self, clone: &Path, attempt: &AttemptId) -> Result<bool, ApiError> {
        let git_dir = clone.join(".git");
        std::fs::read_dir(&git_dir).map_err(|e| io_err("cannot read the clone", e))?;
        let admin = git_dir.join("worktrees");
        let entries = match std::fs::read_dir(&admin) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(io_err("cannot read the clone's worktrees", e)),
        };
        let mut roots = vec![self.workspaces_root()];
        roots.extend(std::fs::canonicalize(self.workspaces_root()).ok());
        for entry in entries {
            let entry = entry.map_err(|e| io_err("cannot read the clone's worktrees", e))?;
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let path = entry.path();
            let gitdir = std::fs::read_to_string(path.join("gitdir")).ok();
            // Git works out a relative `gitdir` from resolved paths
            let resolved = std::fs::canonicalize(&path).unwrap_or(path);
            if plan::registration_of(&name, gitdir.as_deref(), &resolved, &roots, attempt) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// What `fast-worktree add` put into the fresh worktree besides the
    /// commit's files: every path Git does not track (ignored ones included,
    /// a wholly untracked directory as one path), read before the source is
    /// laid over it. A path that is, or lies above, an entry of the captured
    /// source is never returned: declaring it would leave captured bytes
    /// unchecked (spec 22.5).
    fn prepared_paths(&self, dest: &Path, m: &CiManifest) -> Result<Vec<String>, ApiError> {
        let listing = git::run_in_worktree(
            &self.env,
            dest,
            &self.workspaces_root(),
            &["ls-files", "-z", "--others", "--directory"],
        )
        .map_err(internal)?;
        Ok(prepared_of(&listing, m))
    }

    /// Make the worktree hold the captured bytes: what the checkout already
    /// produced is verified in place and left alone, the rest (dirty,
    /// untracked or LFS content, a changed mode) is written from the store,
    /// and the working directory is checked.
    fn lay_source(&self, store: &SourceStore, m: &CiManifest, dest: &Path) -> Result<(), ApiError> {
        store
            .materialize_onto(m, dest)
            .map(|_| ())
            .map_err(internal)
    }

    /// The worktree was made at the execution commit (for a worktree capture,
    /// a synthetic commit on top of the original's HEAD whose tree is the
    /// captured files). Make `git diff` and `git diff --cached` show what the
    /// original's did: the branch goes back to the original's HEAD (the
    /// files stay), and the index becomes the original's `index_tree`. When
    /// the clone has no such tree yet, the index is the original HEAD's tree
    /// instead and the result says so (`false`, with a warning). The bundle
    /// carries `index_tree` (local-ci 0.10), so this is `true` unless the
    /// source predates that or the object is missing.
    fn reproduce_head(
        &self,
        attempt: &AttemptId,
        repo: &ObjectsRepo,
        dest: &Path,
        m: &CiManifest,
        commit: &str,
    ) -> Result<(bool, Vec<String>), ApiError> {
        // The clone's gc keeps the execution commit for as long as the
        // attempt lives (`refs/worktree/belt-cleanup` alone is no root of a
        // gc run in the clone); `settle` drops the pin.
        self.pin(repo.dir(), attempt, "head", commit)?;
        git::run_in_worktree(
            &self.env,
            dest,
            &self.workspaces_root(),
            &["update-ref", CLEANUP_COMMIT, commit],
        )
        .map_err(internal)?;
        let Some(head) = m.original_head.as_deref() else {
            return Ok((
                false,
                vec!["the source has no original HEAD: HEAD and the index are the execution commit's".into()],
            ));
        };
        if head == commit {
            // a commit capture: HEAD and the index are the commit's already
            return Ok((true, Vec::new()));
        }
        for id in [Some(head), m.index_tree.as_deref()].into_iter().flatten() {
            if !plan::is_commit_id(id) {
                return Err(ApiError::new(
                    ErrorCode::InvalidInput,
                    format!("{id:?} in the manifest is not an object id"),
                ));
            }
        }
        if !repo.has_commit(head) {
            return Ok((
                false,
                vec![format!(
                    "the original HEAD {head} is not in the canonical clone: HEAD and the index are the execution commit's"
                )],
            ));
        }
        let ceiling = self.workspaces_root();
        let git = |args: &[&str]| {
            git::run_in_worktree(&self.env, dest, &ceiling, args)
                .map(|_| ())
                .map_err(internal)
        };
        let tree = m.index_tree.as_deref().filter(|t| {
            git::ok(
                &self.env,
                repo.dir(),
                &["cat-file", "-e", &format!("{t}^{{tree}}")],
            )
        });
        match tree {
            Some(t) => {
                git(&["reset", "-q", "--soft", head])?;
                git(&["read-tree", t])?;
                Ok((true, Vec::new()))
            }
            None => {
                git(&["reset", "-q", head])?;
                Ok((
                    false,
                    vec![format!(
                        "the original's index tree is not in the canonical clone: the index is the original HEAD's tree ({head}), so `git diff --cached` shows nothing and `git diff` shows all the changes"
                    )],
                ))
            }
        }
    }

    /// Give the worktree `dest` a repository of its own when the source
    /// records an origin base, so that `origin/<base>` is the submitter's in
    /// it and in no other attempt's: `<registration>/belt-repo` borrows the
    /// clone's objects (alternates), holds the attempt's branch (at HEAD),
    /// `refs/remotes/origin/<base>` (and `origin/HEAD` when it is the
    /// default), and the worktree's index; the job's own commits and refs go
    /// there, never into the clone. It has no URL for `origin`: nothing
    /// reaches the network through it. `.git` is then rewritten (atomically)
    /// to name it. The registration, HEAD, index and `belt-cleanup` stay in
    /// the clone and keep their commits; the base commit is pinned in the
    /// clone (`refs/belt/attempts/<attempt>/base`). [`Self::teardown_worktree`]
    /// rewrites `.git` back first, so removal is as before, and the repository
    /// goes with the registration.
    ///
    /// Nothing is done without an origin base, and with a warning when its
    /// commit is not in the clone or the workspace uses what the repository
    /// would not carry ([`plan::detach_blocker`]). The repository has none
    /// of the clone's own settings (only those written here), hooks or
    /// `info/` files other than `exclude` and `attributes`; fast-worktree
    /// writes no setting into the clone or the worktree that the job's Git
    /// would read. A `git worktree repair` run in the clone
    /// would rewrite `.git` to the registration (nothing runs one).
    fn detach(
        &self,
        attempt: &AttemptId,
        repo: &ObjectsRepo,
        dest: &Path,
        m: &CiManifest,
    ) -> Result<Vec<String>, ApiError> {
        let Some(ob) = &m.origin_base else {
            return Ok(Vec::new());
        };
        if !plan::origin_branch_ok(&ob.branch) || !plan::is_commit_id(&ob.commit) {
            return Err(ApiError::new(
                ErrorCode::InvalidInput,
                format!(
                    "the origin base {:?} at {:?} is not a branch and commit",
                    ob.branch, ob.commit
                ),
            ));
        }
        if !repo.has_commit(&ob.commit) {
            return Ok(vec![format!(
                "the origin base {} (origin/{}) is not in the canonical clone: the workspace has no origin/{}",
                ob.commit, ob.branch, ob.branch
            )]);
        }
        let clone = repo.dir();
        let fail = |what: &str| ApiError::new(ErrorCode::Internal, what.to_string());
        let (admin, detached) = read_gitfile(dest)
            .as_deref()
            .and_then(plan::gitdir_admin)
            .ok_or_else(|| fail("the workspace's .git does not name a worktree registration"))?;
        let owner = admin.parent().and_then(Path::parent).and_then(Path::parent);
        if detached || owner.map(canonical_or) != Some(canonical_or(clone)) {
            return Err(fail("the workspace is not a linked worktree of its clone"));
        }
        let ceiling = self.workspaces_root();
        let wt = |args: &[&str]| git::run_in_worktree(&self.env, dest, &ceiling, args);
        let common = canonical_or(&clone.join(".git"));
        let set =
            |key: &str| wt(&["config", "--type=bool", "--get", key]).is_ok_and(|v| v == "true");
        // one git for the three settings; if it fails for a reason (a value
        // that is no boolean), each is asked on its own, as before
        let [sparse_config, worktree_config, split_config] = config_flags(
            wt(&[
                "config",
                "--type=bool",
                "--get-regexp",
                DETACH_CONFIG_PATTERN,
            ])
            .as_ref()
            .map_err(|e| e.to_string()),
        )
        .unwrap_or_else(|| DETACH_CONFIG.map(set));
        let shared_index = |dir: &Path| {
            std::fs::read_dir(dir).is_ok_and(|d| {
                d.flatten()
                    .any(|e| e.file_name().to_string_lossy().starts_with("sharedindex."))
            })
        };
        let probe = plan::DetachProbe {
            sparse_config,
            sparse_file: std::fs::symlink_metadata(admin.join("info/sparse-checkout")).is_ok(),
            worktree_config,
            config_worktree_file: std::fs::symlink_metadata(admin.join("config.worktree")).is_ok(),
            split_config,
            shared_index_file: shared_index(&admin) || shared_index(&common),
        };
        if let Some(why) = plan::detach_blocker(&probe) {
            return Ok(vec![format!(
                "origin/{} is not available in the workspace: {why}",
                ob.branch
            )]);
        }
        self.pin(clone, attempt, "base", &ob.commit)?;
        let state = wt(&[
            "rev-parse",
            "--show-object-format",
            "HEAD",
            "--symbolic-full-name",
            "HEAD",
        ])
        .map_err(internal)?;
        let (format, head, on) = head_state(&state)
            .ok_or_else(|| fail("git did not say what the workspace's HEAD is"))?;
        let own = admin.join(plan::DETACHED_REPO);
        if std::fs::symlink_metadata(&own).is_ok() {
            remove_tree(&own).map_err(|e| io_err("cannot clear a leftover repository", e))?;
        }
        let own_s = own.to_string_lossy().into_owned();
        git::run(
            &self.env,
            clone,
            &[
                "init",
                "-q",
                "--bare",
                "--template=",
                &format!("--object-format={format}"),
                &own_s,
            ],
        )
        .map_err(internal)?;
        let rg = |args: &[&str]| {
            let mut all = vec!["--git-dir", own_s.as_str()];
            all.extend_from_slice(args);
            git::run(&self.env, clone, &all).map_err(internal)
        };
        rg(&["config", "core.bare", "false"])?;
        std::fs::create_dir_all(own.join("objects/info"))
            .and_then(|()| {
                std::fs::write(
                    own.join("objects/info/alternates"),
                    format!("{}\n", common.join("objects").display()),
                )
            })
            .map_err(|e| io_err("cannot write the alternates", e))?;
        rg(&[
            "config",
            "remote.origin.fetch",
            "+refs/heads/*:refs/remotes/origin/*",
        ])?;
        if common.join("lfs").is_dir() {
            rg(&[
                "config",
                "lfs.storage",
                &common.join("lfs").to_string_lossy(),
            ])?;
        }
        for f in ["exclude", "attributes"] {
            let from = common.join("info").join(f);
            if std::fs::symlink_metadata(&from).is_ok_and(|m| m.is_file()) {
                std::fs::create_dir_all(own.join("info"))
                    .and_then(|()| std::fs::copy(&from, own.join("info").join(f)).map(|_| ()))
                    .map_err(|e| io_err("cannot copy the clone's info files", e))?;
            }
        }
        match &on {
            Some(branch) => {
                rg(&["update-ref", branch, &head])?;
                rg(&["symbolic-ref", "HEAD", branch])?;
            }
            None => {
                rg(&["update-ref", "--no-deref", "HEAD", &head])?;
            }
        }
        let tracking = format!("refs/remotes/origin/{}", ob.branch);
        rg(&["update-ref", &tracking, &ob.commit])?;
        if ob.default {
            rg(&["symbolic-ref", "refs/remotes/origin/HEAD", &tracking])?;
        }
        for f in ["index", "local-ci-workspace-id"] {
            let from = admin.join(f);
            if std::fs::symlink_metadata(&from).is_ok_and(|m| m.is_file()) {
                std::fs::copy(&from, own.join(f))
                    .map_err(|e| io_err("cannot copy the worktree's index", e))?;
            }
        }
        std::fs::write(
            own.join("gitdir"),
            format!("{}\n", canonical_or(dest).join(".git").display()),
        )
        .map_err(|e| io_err("cannot write the repository's gitdir", e))?;
        let dest_s = dest.to_string_lossy().into_owned();
        let verified = rg(&["--work-tree", &dest_s, "rev-parse", "HEAD", &tracking])?;
        if verified.lines().collect::<Vec<_>>() != [head.as_str(), ob.commit.as_str()] {
            return Err(fail("the workspace's own repository is not as it was made"));
        }
        write_gitfile(dest, &own)
            .map_err(|e| io_err("cannot point the workspace at its repository", e))?;
        Ok(Vec::new())
    }

    /// Point the worktree `dir` of `clone` back at its registration when it
    /// was detached ([`Self::detach`]) and that registration is still there.
    fn reattach(&self, clone: &Path, dir: &Path) -> Result<(), ApiError> {
        let Some((admin, true)) = read_gitfile(dir).as_deref().and_then(plan::gitdir_admin) else {
            return Ok(());
        };
        let owner = admin.parent().and_then(Path::parent).and_then(Path::parent);
        if owner.map(canonical_or) != Some(canonical_or(clone)) || !admin.join("gitdir").is_file() {
            return Ok(());
        }
        write_gitfile(dir, &admin)
            .map_err(|e| io_err("cannot point the workspace back at its clone", e))
    }

    /// The user's own worktree as the workspace of an `--in-place` run. Nothing
    /// is copied and nothing is removed later; the supervisor keeps
    /// [`plan::IN_PLACE_PROTECTED`] out of the run's reach. The directory has
    /// to be a project directory (the top when it is a Git worktree), not the
    /// home directory or file system root; the resolved cwd stays inside it.
    pub fn open_in_place(
        &self,
        dir: &Path,
        cwd_relative: &Path,
        parent_local: bool,
    ) -> Result<Workspace, ApiError> {
        let real = std::fs::canonicalize(dir)
            .map_err(|e| ApiError::new(ErrorCode::NotFound, format!("{dir:?}: {e}")))?;
        if !real.is_dir() {
            return Err(ApiError::new(
                ErrorCode::InvalidInput,
                format!("{real:?} is not a directory"),
            ));
        }
        // the state directory may not exist yet: compare against what is there
        let state = std::fs::canonicalize(&self.state_dir).unwrap_or(self.state_dir.clone());
        let home = self
            .env
            .get("HOME")
            .and_then(|h| std::fs::canonicalize(h).ok());
        plan::check_in_place(&real, cwd_relative, &state, home.as_deref(), parent_local)?;
        let top = git::run(&self.env, &real, &["rev-parse", "--show-toplevel"])
            .ok()
            .and_then(|t| std::fs::canonicalize(t).ok());
        if top.is_some() && top.as_deref() != Some(real.as_path()) {
            return Err(ApiError::new(
                ErrorCode::InvalidInput,
                format!(
                    "--in-place needs the top directory of a Git worktree, {real:?} is not one"
                ),
            ));
        }
        let cwd = std::fs::canonicalize(real.join(cwd_relative)).map_err(|_| {
            ApiError::new(
                ErrorCode::NotFound,
                format!("the working directory {cwd_relative:?} does not exist in {real:?}"),
            )
        })?;
        if !cwd.starts_with(&real) {
            return Err(ApiError::new(
                ErrorCode::InvalidInput,
                format!("the working directory {cwd_relative:?} leaves {real:?}"),
            ));
        }
        if !cwd.is_dir() {
            return Err(ApiError::new(
                ErrorCode::NotFound,
                format!("the working directory {cwd:?} is not a directory"),
            ));
        }
        Ok(Workspace::plain(real, cwd, WorkspaceKind::InPlace))
    }

    /// Remove a workspace made by [`Workspaces::create`] (idempotent). An
    /// in-place workspace is never removed. The record is checked before it is
    /// used to run anything: the directory has to be an attempt's under the
    /// workspaces root and, for a worktree, the clone and branch the ones
    /// `create` makes.
    ///
    /// fast-worktree reads the removal hooks from the attempt checkout.
    pub fn remove(&self, ws: &Workspace) -> Result<(), ApiError> {
        if ws.kind == WorkspaceKind::InPlace {
            return Ok(());
        }
        let attempt = plan::check_owned(&self.workspaces_root(), &ws.root)?;
        match &ws.kind {
            WorkspaceKind::InPlace => Ok(()),
            WorkspaceKind::Directory => match std::fs::symlink_metadata(&ws.root) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(io_err("cannot inspect the workspace", e)),
                Ok(m) if m.is_dir() => {
                    remove_tree(&ws.root).map_err(|e| io_err("cannot remove the workspace", e))
                }
                Ok(_) => Err(ApiError::new(
                    ErrorCode::Internal,
                    format!("{:?} is not a directory", ws.root),
                )),
            },
            WorkspaceKind::Worktree { clone, branch } => {
                plan::check_worktree_record(&self.clones_root(), clone, branch, &attempt)?;
                self.teardown_worktree(clone, &attempt)
            }
        }
    }

    /// The attempt's own worktree goes whatever the run left in it: tracked
    /// changes and untracked files are reset first (ignored files, the
    /// dependencies, are `fast-worktree`'s to delete), because it refuses a
    /// dirty one. That is done only to a directory that really is a worktree
    /// of this clone (a plain directory, or a `.git` that points elsewhere, is
    /// removed as a plain directory without running Git in it), and Git is
    /// given the worktree explicitly (`GIT_DIR`, `GIT_WORK_TREE`) so it cannot
    /// wander into a repository above. A symlink at the workspace's place is
    /// removed itself, never followed. Then the registration and the branch
    /// are cleared, whether or not the directory was still there.
    fn teardown_worktree(&self, clone: &Path, attempt: &AttemptId) -> Result<(), ApiError> {
        let dir = plan::workspace_dir(&self.workspaces_root(), attempt);
        let mut hook_result = Ok(());
        match std::fs::symlink_metadata(&dir) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io_err("cannot inspect the workspace", e)),
            Ok(m) if m.is_dir() => {
                self.reattach(clone, &dir)?;
                if self.owned_worktree(clone, &dir) && self.clean_worktree(&dir) {
                    // shared: a prune of the clone's worktree list waits for us
                    let _shared = lock_shared(clone)?;
                    hook_result = self
                        .fw
                        .remove(clone, &dir)
                        .map_err(|f| plan::fw_error("remove", &f));
                } else {
                    remove_tree(&dir).map_err(|e| io_err("cannot remove the workspace", e))?;
                }
            }
            Ok(_) => std::fs::remove_file(&dir)
                .map_err(|e| io_err("cannot remove what is at the workspace's place", e))?,
        }
        // The ports are the worktree's: while it is still there they stay.
        let gone = matches!(
            std::fs::symlink_metadata(&dir),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound
        );
        let released = if gone {
            self.fw
                .release_ports(clone, &dir)
                .map_err(|f| plan::fw_error("release ports", &f))
        } else {
            Ok(())
        };
        hook_result?;
        // A release that cannot be done (a newer registry) must not keep the
        // branch and the registration from being cleared, nor be lost.
        let settled = self.settle(clone, attempt);
        released?;
        settled
    }

    /// Is `dir` a real directory (not a link) whose `.git` is a file that
    /// names a worktree of `clone`?
    fn owned_worktree(&self, clone: &Path, dir: &Path) -> bool {
        let real_dir = std::fs::symlink_metadata(dir).is_ok_and(|m| m.is_dir());
        let Some(content) = read_gitfile(dir).filter(|_| real_dir) else {
            return false;
        };
        let named = plan::gitdir_clone(&content).and_then(|c| std::fs::canonicalize(c).ok());
        named.is_some() && named == std::fs::canonicalize(clone).ok()
    }

    /// Reset and clean the worktree `dir` (already found to be a worktree of
    /// the clone), checking that Git succeeded.
    fn clean_worktree(&self, dir: &Path) -> bool {
        let ceiling = self.workspaces_root();
        let git = |args: &[&str]| git::run_in_worktree(&self.env, dir, &ceiling, args);
        if let Ok(commit) = git(&["rev-parse", "--verify", "--quiet", CLEANUP_COMMIT]) {
            // The running command may have switched branches. Detach before
            // the reset so cleanup cannot move another branch to this commit.
            if git(&["update-ref", "--no-deref", "HEAD", &commit]).is_err() {
                return false;
            }
        }
        // For older workspaces without a saved commit, retain the previous
        // cleanup at HEAD. Ignored dependencies belong to fast-worktree.
        git(&["reset", "-q", "--hard"]).is_ok() && git(&["clean", "-q", "-fd"]).is_ok()
    }

    /// Drop the attempt's branch and registration. A branch whose worktree is
    /// gone cannot be deleted until the registration is pruned, and pruning
    /// also drops the registration of a worktree another attempt is removing
    /// right now, so it is done only when it is needed, under the exclusive
    /// lock (removals hold the shared one).
    fn settle(&self, clone: &Path, attempt: &AttemptId) -> Result<(), ApiError> {
        let branch = plan::branch_name(attempt);
        let delete_branch = || {
            let _refs = lock_refs(clone)?;
            git::run(&self.env, clone, &["branch", "-D", "-q", &branch]).map_err(internal)
        };
        let clear = !self.registered(clone, attempt)?
            && (!self.branch_exists(clone, attempt)? || delete_branch().is_ok());
        if !clear {
            let _exclusive = lock_exclusive(clone)?;
            let _ = git::run(&self.env, clone, &["worktree", "prune"]);
            if self.branch_exists(clone, attempt)? {
                delete_branch()?;
            }
        }
        self.unpin(clone, attempt)
    }

    /// Pin `commit` in the clone for the attempt's life (`leaf` is one of
    /// [`plan::ATTEMPT_PINS`]), under [`lock_refs`].
    fn pin(
        &self,
        clone: &Path,
        attempt: &AttemptId,
        leaf: &str,
        commit: &str,
    ) -> Result<(), ApiError> {
        let name = plan::attempt_ref(attempt, leaf);
        let _refs = lock_refs(clone)?;
        git::run(&self.env, clone, &["update-ref", &name, commit])
            .map(|_| ())
            .map_err(internal)
    }

    /// Drop the attempt's pins (a missing one is no error), under
    /// [`lock_refs`].
    fn unpin(&self, clone: &Path, attempt: &AttemptId) -> Result<(), ApiError> {
        let _refs = lock_refs(clone)?;
        for leaf in plan::ATTEMPT_PINS {
            let name = plan::attempt_ref(attempt, leaf);
            git::run(&self.env, clone, &["update-ref", "-d", &name]).map_err(internal)?;
        }
        Ok(())
    }

    /// The pins a worker that died left: those of attempts with neither a
    /// workspace directory nor a record go, with the branch and registration
    /// such an attempt may still have (run after the directory pass of
    /// [`Self::sweep_orphans`], so a directory it removed counts as gone).
    /// Best effort: a clone whose pins cannot be listed or cleared is named
    /// in `kept` (not `failed`), the other clones are still swept, and the
    /// next start tries it again.
    fn sweep_pins(&self, has_record: &dyn Fn(&AttemptId) -> bool, report: &mut SweepReport) {
        let root = self.clones_root();
        let Ok(entries) = std::fs::read_dir(&root) else {
            return;
        };
        let mut entries: Vec<_> = entries.flatten().collect();
        entries.sort_by_key(std::fs::DirEntry::file_name);
        for ent in entries {
            let name = ent.file_name().to_string_lossy().into_owned();
            let clone = ent.path();
            let is_clone = clone_name_ok(&name)
                && std::fs::symlink_metadata(clone.join(".git")).is_ok_and(|m| m.is_dir());
            if !is_clone {
                continue;
            }
            let listed = git::run(
                &self.env,
                &clone,
                &["for-each-ref", "--format=%(refname)", plan::ATTEMPT_REFS],
            );
            let Ok(listed) = listed else {
                report
                    .kept
                    .push((clone, "cannot list the attempt pins".into()));
                continue;
            };
            let attempts: BTreeSet<AttemptId> =
                listed.lines().filter_map(plan::attempt_of_ref).collect();
            for a in attempts {
                let dir = plan::workspace_dir(&self.workspaces_root(), &a);
                if has_record(&a) || std::fs::symlink_metadata(&dir).is_ok() {
                    continue;
                }
                if let Err(e) = self.settle(&clone, &a) {
                    report.kept.push((clone.clone(), e.message));
                }
            }
        }
    }

    /// Clear what workers that died left under the state directory: scratch
    /// directories (`workspaces/.staging.*`, `clones/.clone.*`) and attempt
    /// workspaces `has_record` does not know. Only for the worker's startup
    /// (S10), under `agent.lock` and before any create runs: a scratch
    /// directory without a marker is removed on that ground alone, and a
    /// create's own would look like a leftover. A leftover worktree is removed like any other
    /// (its clone is read from its `.git` file); anything that cannot be
    /// cleared is reported in `failed` and the sweep goes on.
    pub fn sweep_orphans(
        &self,
        has_record: &dyn Fn(&AttemptId) -> bool,
    ) -> Result<SweepReport, ApiError> {
        let mut report = SweepReport::default();
        let clones = canonical_or(&self.clones_root());
        for (root, scratch_only) in [(self.workspaces_root(), false), (self.clones_root(), true)] {
            // A scratch directory that its maker was still building has a
            // name of its own, which proves who made it (spec 25.4 (a)).
            crate::platform::owned_temp::sweep_unfinished(&root);
            let entries = match std::fs::read_dir(&root) {
                Ok(e) => e,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(io_err("cannot read the state directory", e)),
            };
            for ent in entries.flatten() {
                let path = ent.path();
                let name = ent.file_name().to_string_lossy().into_owned();
                let done = match plan::classify_entry(&name) {
                    plan::Entry::Foreign => continue,
                    plan::Entry::Attempt(_) if scratch_only => continue,
                    plan::Entry::Attempt(a) if has_record(&a) => continue,
                    plan::Entry::Attempt(a) => self.sweep_attempt(&clones, &a),
                    // Without a marker (an older version made it, or its
                    // maker could not say who it was) nothing can be proven
                    // by the directory itself: it goes because this runs at
                    // the worker's start under `agent.lock`, before any
                    // create, where no writer can exist.
                    plan::Entry::Scratch
                        if crate::platform::owned_temp::is_without_marker(&path) =>
                    {
                        remove_any(&path)
                            .map_err(|e| io_err("cannot remove a scratch directory", e))
                    }
                    // A marker proves the owner gone (spec 25.4 (a)); one
                    // that cannot be proven is kept.
                    plan::Entry::Scratch => {
                        if crate::platform::owned_temp::remove_if_owner_gone(&path) {
                            report.removed.push(path);
                        }
                        continue;
                    }
                };
                match done {
                    Ok(()) => report.removed.push(path),
                    Err(e) => report.failed.push((path, e.message)),
                }
            }
        }
        self.sweep_pins(has_record, &mut report);
        Ok(report)
    }

    fn sweep_attempt(&self, clones: &Path, attempt: &AttemptId) -> Result<(), ApiError> {
        let dir = plan::workspace_dir(&self.workspaces_root(), attempt);
        let named = std::fs::read_to_string(dir.join(".git"))
            .ok()
            .and_then(|c| plan::gitdir_clone(&c))
            .filter(|c| c.parent() == Some(clones));
        match named {
            Some(clone) => self.teardown_worktree(&clone, attempt),
            None => remove_any(&dir).map_err(|e| io_err("cannot remove a leftover workspace", e)),
        }
    }
}

/// What [`Workspaces::sweep_orphans`] did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SweepReport {
    pub removed: Vec<PathBuf>,
    /// Entries that could not be cleared, with why.
    pub failed: Vec<(PathBuf, String)>,
    /// Clones whose leftover attempt pins could not be listed or dropped,
    /// with why: a warning, not a failure (the next start tries again).
    pub kept: Vec<(PathBuf, String)>,
}

/// The repository whose command history a command run in `cwd` shares,
/// when `cwd` is in a workspace detached to a repository of its own
/// ([`Workspaces::detach`]): the clone's main worktree, as
/// task-traffic-controller derives it for a linked worktree of the clone
/// (`--git-common-dir` of the registration, without its `.git`). `None`
/// elsewhere, where task-traffic-controller's own derivation is right: an
/// attempt's history is the repository's, not the attempt's.
pub fn history_repo(cwd: &Path) -> Option<String> {
    let mut dir = cwd;
    while std::fs::symlink_metadata(dir.join(".git")).is_err() {
        dir = dir.parent()?;
    }
    let (admin, true) = read_gitfile(dir).as_deref().and_then(plan::gitdir_admin)? else {
        return None;
    };
    let out = std::process::Command::new("git")
        .arg("--git-dir")
        .arg(&admin)
        .args(["rev-parse", "--path-format=absolute", "--git-common-dir"])
        .output()
        .ok()
        .filter(|o| o.status.success())?;
    let common = PathBuf::from(String::from_utf8(out.stdout).ok()?.trim());
    (common.file_name()? == ".git")
        .then(|| common.parent().map(|p| p.to_string_lossy().into_owned()))?
}

/// The Git settings that keep a worktree from being detached, as Git names
/// them (lower case), and the pattern that asks for all of them at once.
const DETACH_CONFIG: [&str; 3] = [
    "core.sparsecheckout",
    "extensions.worktreeconfig",
    "core.splitindex",
];
const DETACH_CONFIG_PATTERN: &str =
    r"^(core\.sparsecheckout|extensions\.worktreeconfig|core\.splitindex)$";

/// What `git config --type=bool --get-regexp` said about [`DETACH_CONFIG`]
/// (in that order): each is on when its last value is `true`. Git exits 1
/// with nothing on stderr when none is set: then none is on. Any other
/// failure (a value that is no boolean) is `None`: the caller asks for each
/// setting on its own.
fn config_flags(out: Result<&String, String>) -> Option<[bool; 3]> {
    match out {
        Ok(text) => {
            let mut flags = [false; 3];
            for line in text.lines() {
                let (key, value) = line.split_once(' ').unwrap_or((line, ""));
                if let Some(n) = DETACH_CONFIG.iter().position(|k| *k == key) {
                    flags[n] = value == "true";
                }
            }
            Some(flags)
        }
        Err(why) if why.ends_with(": ") => Some([false; 3]),
        Err(_) => None,
    }
}

/// The object format, the commit and the branch (`None` when detached) of
/// what `git rev-parse --show-object-format HEAD --symbolic-full-name HEAD`
/// printed.
fn head_state(out: &str) -> Option<(String, String, Option<String>)> {
    let mut lines = out.lines();
    let (format, head, name) = (lines.next()?, lines.next()?, lines.next()?);
    if lines.next().is_some() || !plan::is_commit_id(head) {
        return None;
    }
    Some((
        format.to_string(),
        head.to_string(),
        name.starts_with("refs/").then(|| name.to_string()),
    ))
}

/// The content of `dir/.git` when it is a regular file (at most 4096 bytes
/// are read).
fn read_gitfile(dir: &Path) -> Option<String> {
    use std::io::Read;
    let gitfile = dir.join(".git");
    if !std::fs::symlink_metadata(&gitfile).is_ok_and(|m| m.is_file()) {
        return None;
    }
    let mut content = String::new();
    std::fs::File::open(&gitfile)
        .and_then(|f| f.take(4096).read_to_string(&mut content))
        .ok()?;
    Some(content)
}

/// Make `dir/.git` name the Git directory `git_dir`: written beside it,
/// synced, and renamed over it, so `.git` is always one or the other. A
/// `.git.belt-new` a crash left goes with the directory.
fn write_gitfile(dir: &Path, git_dir: &Path) -> std::io::Result<()> {
    use std::io::Write;
    let new = dir.join(".git.belt-new");
    let mut f = File::create(&new)?;
    f.write_all(format!("gitdir: {}\n", git_dir.display()).as_bytes())?;
    f.sync_all()?;
    std::fs::rename(&new, dir.join(".git"))
}

fn canonical_or(p: &Path) -> PathBuf {
    std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
}

/// The same place: written the same, or both existing paths that resolve to
/// one (a clone seeded by a URL is compared by the string).
fn same_location(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    let (pa, pb) = (Path::new(a), Path::new(b));
    pa.is_absolute()
        && pb.is_absolute()
        && matches!(
            (std::fs::canonicalize(pa), std::fs::canonicalize(pb)),
            (Ok(x), Ok(y)) if x == y
        )
}

/// A directory tree removed even where the run left directories it cannot
/// read (a mode of 000): their permissions are given back first. Links are
/// not followed.
fn remove_tree(path: &Path) -> std::io::Result<()> {
    fn open_up(p: &Path) {
        if !std::fs::symlink_metadata(p).is_ok_and(|m| m.is_dir()) {
            return;
        }
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o700));
        if let Ok(rd) = std::fs::read_dir(p) {
            for e in rd.flatten() {
                open_up(&e.path());
            }
        }
    }
    open_up(path);
    std::fs::remove_dir_all(path)
}

/// A directory tree, or a file or link itself.
fn remove_any(path: &Path) -> std::io::Result<()> {
    if std::fs::symlink_metadata(path)?.is_dir() {
        remove_tree(path)
    } else {
        std::fs::remove_file(path)
    }
}

fn open_lock(path: &Path) -> Result<File, ApiError> {
    std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
        .map_err(|e| io_err("cannot open a lock file", e))
}

/// The clone's main lock, shared. A writer that is waiting for it holds the
/// intent lock, so this queues behind the writer instead of joining the
/// readers that keep it from ever getting in.
fn lock_shared(clone: &Path) -> Result<HeldLock, ApiError> {
    lock_main(clone, File::lock_shared)
}

/// The clone's main lock, exclusive (writer priority: see [`lock_shared`]).
fn lock_exclusive(clone: &Path) -> Result<HeldLock, ApiError> {
    lock_main(clone, File::lock)
}

fn lock_main(clone: &Path, take: fn(&File) -> std::io::Result<()>) -> Result<HeldLock, ApiError> {
    let git = clone.join(".git");
    let intent = open_lock(&git.join("belt-workspace.intent"))?;
    let main = open_lock(&git.join("belt-workspace.lock"))?;
    let err = |e| io_err("cannot lock the clone", e);
    intent.lock().map_err(err)?;
    let _intent = HeldLock::new(intent);
    // the intent lock is released when `_intent` is dropped, on any return
    take(&main).map_err(err)?;
    Ok(HeldLock::new(main))
}

/// The clone's ref lock, exclusive: held around each ref belt itself makes
/// or drops in the clone's shared namespaces for an attempt (its pins and
/// the deletion of its branch). Git's files backend removes the directories
/// a deleted loose ref leaves empty (`refs/belt/attempts/`, `refs/belt/`)
/// while another attempt's Git may be making them for its own ref, and then
/// fails that ref with "unable to create directory". A leaf lock: no other
/// lock of the clone is taken while it is held.
fn lock_refs(clone: &Path) -> Result<HeldLock, ApiError> {
    let file = open_lock(&clone.join(".git").join("belt-refs.lock"))?;
    file.lock()
        .map_err(|e| io_err("cannot lock the clone's refs", e))?;
    Ok(HeldLock::new(file))
}

/// A clone's directory name: `r-<16 lowercase hex>`.
fn clone_name_ok(clone: &str) -> bool {
    clone.len() == 18
        && clone.starts_with("r-")
        && clone[2..]
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

#[cfg(test)]
mod tests {
    /// The three settings come from one git's output: the last value of
    /// each decides, none printed means none on, and a failure with a reason
    /// (a value that is no boolean) is left to the one-by-one questions.
    #[test]
    fn the_detach_settings_are_read_from_one_output() {
        let ok = |text: &str| config_flags(Ok(&text.to_string()));
        assert_eq!(ok(""), Some([false; 3]));
        assert_eq!(
            ok("core.splitindex true\ncore.sparsecheckout false\nextensions.worktreeconfig true"),
            Some([false, true, true])
        );
        assert_eq!(
            ok("core.sparsecheckout true\ncore.sparsecheckout false"),
            Some([false; 3])
        );
        assert_eq!(ok("core.other true"), Some([false; 3]));
        assert_eq!(
            config_flags(Err("git config --get-regexp x: ".into())),
            Some([false; 3])
        );
        assert_eq!(
            config_flags(Err("git config x: fatal: bad boolean config value".into())),
            None
        );
    }

    #[test]
    fn head_state_reads_the_format_commit_and_branch() {
        let sha = "a".repeat(40);
        assert_eq!(
            head_state(&format!("sha1\n{sha}\nrefs/heads/main\n")),
            Some(("sha1".into(), sha.clone(), Some("refs/heads/main".into())))
        );
        assert_eq!(
            head_state(&format!("sha1\n{sha}\nHEAD\n")),
            Some(("sha1".into(), sha.clone(), None))
        );
        assert_eq!(head_state(&format!("sha1\n{sha}\n")), None);
        assert_eq!(head_state("sha1\nnot-a-sha\nHEAD\n"), None);
        assert_eq!(head_state(&format!("sha1\n{sha}\nHEAD\nmore\n")), None);
    }

    /// The pattern matches the three settings, as Git lower-cases their names.
    #[test]
    fn the_detach_settings_are_asked_in_one_git_call() {
        let dir = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(dir.path())
                .output()
                .unwrap();
            String::from_utf8(out.stdout).unwrap()
        };
        git(&["init", "-q"]);
        git(&["config", "core.splitIndex", "yes"]);
        git(&["config", "core.sparseCheckout", "false"]);
        git(&["config", "core.bare", "false"]);
        let out = git(&[
            "config",
            "--type=bool",
            "--get-regexp",
            DETACH_CONFIG_PATTERN,
        ]);
        assert_eq!(config_flags(Ok(&out)), Some([false, false, true]), "{out}");
    }

    use super::*;

    /// Attempts of one clone pin and unpin side by side (threads here, each
    /// with its own lock file descriptor as separate workers would have):
    /// Git prunes the emptied `refs/belt/attempts/` directories of one while
    /// another makes them, which failed a pin or an unpin now and then.
    #[test]
    fn concurrent_pins_and_unpins_of_one_clone_do_not_fail() {
        let temp = tempfile::tempdir().unwrap();
        let clone = temp.path().join("clone");
        std::fs::create_dir(&clone).unwrap();
        let env: Env = [
            ("PATH".into(), std::env::var("PATH").unwrap_or_default()),
            ("HOME".into(), temp.path().to_string_lossy().into_owned()),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
        ]
        .into_iter()
        .collect();
        let run = |args: &[&str]| git::run(&env, &clone, args).unwrap();
        run(&["init", "-q"]);
        let id = ["-c", "user.name=t", "-c", "user.email=t@example.invalid"];
        run(&[&id[..], &["commit", "-q", "--allow-empty", "-m", "x"]].concat());
        let commit = run(&["rev-parse", "HEAD"]);
        let fw: Arc<dyn FastWorktree> = Arc::new(fastwt::CliFastWorktree::new(
            env.clone(),
            temp.path().join("no-tools"),
        ));
        let ws = Workspaces::new(temp.path().join("state"), env.clone(), fw);
        std::thread::scope(|s| {
            for _ in 0..16 {
                s.spawn(|| {
                    for _ in 0..40 {
                        let att = AttemptId::generate();
                        ws.pin(&clone, &att, "head", &commit).unwrap();
                        ws.unpin(&clone, &att).unwrap();
                    }
                });
            }
        });
        assert_eq!(run(&["for-each-ref", plan::ATTEMPT_REFS]), "");
    }

    /// Another attempt's `git worktree add` (or removal) is mid-way: its entry
    /// in `.git/worktrees` has an empty `commondir`. `git worktree list`
    /// dies on it, so the registration is read without Git and the half-made
    /// entry of another attempt is not looked at. No timing is involved: the
    /// state Git leaves for a moment is made here and kept.
    #[test]
    fn a_worktree_being_made_does_not_fail_the_registration_check() {
        let temp = tempfile::tempdir().unwrap();
        let clone = temp.path().join("clone");
        std::fs::create_dir(&clone).unwrap();
        let env: Env = [
            ("PATH".into(), std::env::var("PATH").unwrap_or_default()),
            ("HOME".into(), temp.path().to_string_lossy().into_owned()),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
        ]
        .into_iter()
        .collect();
        let run = |args: &[&str]| git::run(&env, &clone, args);
        run(&["init", "-q"]).unwrap();
        let id = ["-c", "user.name=t", "-c", "user.email=t@example.invalid"];
        run(&[&id[..], &["commit", "-q", "--allow-empty", "-m", "x"]].concat()).unwrap();
        let fw: Arc<dyn FastWorktree> = Arc::new(fastwt::CliFastWorktree::new(
            env.clone(),
            temp.path().join("no-tools"),
        ));
        let ws = Workspaces::new(temp.path().join("state"), env.clone(), fw);
        let (mine, other) = (AttemptId::generate(), AttemptId::generate());
        let half = clone.join(".git").join("worktrees").join(other.as_str());
        std::fs::create_dir_all(&half).unwrap();
        std::fs::write(half.join("gitdir"), "/elsewhere/.git\n").unwrap();
        std::fs::write(half.join("HEAD"), "ref: refs/heads/other\n").unwrap();
        // created, not yet written: what Git's `worktree add` has for a moment
        std::fs::write(half.join("commondir"), "").unwrap();
        // the premise: Git itself fails on that state
        assert!(run(&["worktree", "list", "--porcelain"]).is_err());
        assert!(!ws.registered(&clone, &mine).unwrap());
        // an entry of this attempt with no `gitdir` yet is still its own
        let mine_dir = clone.join(".git").join("worktrees").join(mine.as_str());
        std::fs::create_dir_all(&mine_dir).unwrap();
        assert!(ws.registered(&clone, &mine).unwrap());
        // a clone without worktrees has none registered
        std::fs::remove_dir_all(clone.join(".git").join("worktrees")).unwrap();
        assert!(!ws.registered(&clone, &mine).unwrap());
    }

    /// The registration check against worktrees made by real Git in the ways
    /// belt meets them: one taken from `fast-worktree`'s pool (made under
    /// another name, then `git worktree move`d: its administrative directory
    /// keeps the first name), one with a relative `gitdir`
    /// (`worktree.useRelativePaths`), and an entry that has the attempt's name
    /// plus a number but belongs to another place next to the real one.
    #[test]
    fn registration_follows_the_gitdir_of_worktrees_git_made() {
        let temp = tempfile::tempdir().unwrap();
        let clone = temp.path().join("clone");
        std::fs::create_dir(&clone).unwrap();
        let env: Env = [
            ("PATH".into(), std::env::var("PATH").unwrap_or_default()),
            ("HOME".into(), temp.path().to_string_lossy().into_owned()),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
        ]
        .into_iter()
        .collect();
        let run = |args: &[&str]| git::run(&env, &clone, args).unwrap();
        run(&["init", "-q"]);
        let id = ["-c", "user.name=t", "-c", "user.email=t@example.invalid"];
        run(&[&id[..], &["commit", "-q", "--allow-empty", "-m", "x"]].concat());
        let fw: Arc<dyn FastWorktree> = Arc::new(fastwt::CliFastWorktree::new(
            env.clone(),
            temp.path().join("no-tools"),
        ));
        let ws = Workspaces::new(temp.path().join("state"), env.clone(), fw);
        let root = ws.workspaces_root();
        std::fs::create_dir_all(&root).unwrap();
        let admin = clone.join(".git").join("worktrees");
        let (pooled, relative, absent) = (
            AttemptId::generate(),
            AttemptId::generate(),
            AttemptId::generate(),
        );
        // pooled: made as `.new-1` (Git names its entry `-new-1`), moved to the attempt's place
        let pool = temp.path().join("pool");
        std::fs::create_dir_all(&pool).unwrap();
        let made = pool.join(".new-1");
        run(&["worktree", "add", "-q", "--detach", made.to_str().unwrap()]);
        let place = root.join(pooled.as_str());
        run(&[
            "worktree",
            "move",
            made.to_str().unwrap(),
            place.to_str().unwrap(),
        ]);
        assert!(admin.join("-new-1").is_dir(), "the premise: the name stays");
        assert!(ws.registered(&clone, &pooled).unwrap());
        // relative gitdir
        let place = root.join(relative.as_str());
        run(&[
            "-c",
            "worktree.useRelativePaths=true",
            "worktree",
            "add",
            "-q",
            "--detach",
            place.to_str().unwrap(),
        ]);
        let gitdir = std::fs::read_to_string(admin.join(relative.as_str()).join("gitdir")).unwrap();
        assert!(!gitdir.starts_with('/'), "the premise: relative, {gitdir}");
        assert!(ws.registered(&clone, &relative).unwrap());
        // the attempt's name plus a number, another place; the real one too
        assert!(!ws.registered(&clone, &absent).unwrap());
        let decoy = admin.join(format!("{absent}1"));
        std::fs::create_dir_all(&decoy).unwrap();
        std::fs::write(decoy.join("gitdir"), "/elsewhere/.git\n").unwrap();
        assert!(!ws.registered(&clone, &absent).unwrap());
        let place = root.join(absent.as_str());
        run(&["worktree", "add", "-q", "--detach", place.to_str().unwrap()]);
        assert!(ws.registered(&clone, &absent).unwrap());
        // the others stay registered next to it
        assert!(ws.registered(&clone, &pooled).unwrap());
        assert!(ws.registered(&clone, &relative).unwrap());
    }

    /// A clone that git cannot list is an error, never "not registered".
    #[test]
    fn a_failed_worktree_listing_is_not_read_as_not_registered() {
        let temp = tempfile::tempdir().unwrap();
        let not_a_clone = temp.path().join("plain");
        std::fs::create_dir(&not_a_clone).unwrap();
        let env: Env = [
            ("PATH".into(), std::env::var("PATH").unwrap_or_default()),
            ("HOME".into(), temp.path().to_string_lossy().into_owned()),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
            (
                "GIT_CEILING_DIRECTORIES".into(),
                temp.path().to_string_lossy().into_owned(),
            ),
        ]
        .into_iter()
        .collect();
        let fw: Arc<dyn FastWorktree> = Arc::new(fastwt::CliFastWorktree::new(
            env.clone(),
            temp.path().join("no-tools"),
        ));
        let ws = Workspaces::new(temp.path().join("state"), env, fw);
        let attempt = AttemptId::generate();
        assert!(ws.registered(&not_a_clone, &attempt).is_err());
        assert!(ws.branch_exists(&not_a_clone, &attempt).is_err());
        assert!(ws
            .reclaim(&not_a_clone, &temp.path().join("dest"), &attempt)
            .is_err());
    }
}
