//! Removing the private repositories (`git/<key>.git`) that no published
//! manifest names any more.
//!
//! A capture writes the commits it makes, and the history they need, into a
//! private bare repository of the store, and names the snapshot of each
//! source there (`refs/local-ci/snapshots/<source>`, with `index/<source>`
//! and `base/<source>`). An export finds the repository of a source by that
//! ref ([`super::transfer`]). Once the manifest of every source a repository
//! names is gone from the store, nothing can export from it again: it is a
//! cache of history at most, and [`sweep_private_repos`] removes it after it
//! was left unused for a while.
//!
//! The decision is made from what is on disk at the time of the call, so the
//! caller must make sure that nothing else uses the store's `git/` meanwhile
//! (no capture, no export): see [`sweep_private_repos`].

use super::capture::git_run_with;
use super::store::{tmp_name, ObjectStore};
use super::transfer::GitOptions;
use crate::context::ExecContext;
use anyhow::{Context, Result};
use std::ffi::OsString;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime};

/// How long one `git for-each-ref` of a private repository may run.
const LIST_DEADLINE: Duration = Duration::from_secs(5);

/// What one call of [`sweep_private_repos`] is allowed to do.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RepoSweepLimits {
    /// A repository used (written, or opened by a capture) more recently
    /// than this before `now` stays, whatever it holds.
    pub idle: Duration,
    /// The time the idle period is counted back from.
    pub now: SystemTime,
    /// Repositories looked at in one call (each costs a few `stat`s, and one
    /// git process when it has been idle long enough).
    pub examine: usize,
    /// Repositories removed in one call.
    pub remove: usize,
    /// No repository is looked at once this much time went by in the call
    /// (`None`: no bound but `examine`); a git process is ended at it too.
    pub within: Option<Duration>,
}

impl RepoSweepLimits {
    pub fn new(idle: Duration, now: SystemTime, examine: usize, remove: usize) -> Self {
        RepoSweepLimits {
            idle,
            now,
            examine,
            remove,
            within: None,
        }
    }

    /// These limits, with no repository looked at once `d` went by.
    pub fn within(mut self, d: Duration) -> Self {
        self.within = Some(d);
        self
    }
}

/// What one call of [`sweep_private_repos`] did. Every repository it looked
/// at is in exactly one of `removed`, `live`, `recent` and `unknown`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RepoSweep {
    /// Repositories looked at.
    pub examined: usize,
    /// Removed: no published manifest is named by any of their refs, and
    /// they were idle for the whole period. Each is out of `git/` already;
    /// what is left of it is in `trash`.
    pub removed: usize,
    /// Kept: a ref names a source whose manifest is in the store.
    pub live: usize,
    /// Kept: used within the idle period.
    pub recent: usize,
    /// Kept: what they hold could not be read, or they could not be removed.
    pub unknown: usize,
    /// Where the next call goes on (the name of the last repository looked
    /// at), or `None` when this call reached the end of `git/`.
    pub next: Option<String>,
    /// The removed repositories, renamed into the store's `tmp/` as
    /// `.git.tmp-<pid>-<n>`: for the caller to delete with
    /// [`std::fs::remove_dir_all`], best after it let captures in again (it
    /// can take a while). One that is not deleted is a temporary directory
    /// like the one a removal that stopped part-way leaves.
    pub trash: Vec<std::path::PathBuf>,
}

/// The refs of one private repository that tie it to a source, as
/// `git for-each-ref --format=%(refname) refs/local-ci/` lists them (one per
/// line): `Some(true)` when one of `snapshots/`, `index/` or `base/` names a
/// source that `published` says is in the store, `Some(false)` when none
/// does, and `None` when a line is not a ref this module knows how to read,
/// or `published` cannot tell (`None`) for one (the repository is then
/// kept). `heads/*` and `bases/*` (the copied history of HEAD and of the
/// origin base) name no source and tie the repository to nothing.
pub(crate) fn names_published(
    listing: &str,
    published: impl Fn(&str) -> Option<bool>,
) -> Option<bool> {
    let mut named = false;
    for line in listing.lines().filter(|l| !l.is_empty()) {
        let rest = line.strip_prefix("refs/local-ci/")?;
        let (kind, name) = rest.split_once('/')?;
        match kind {
            "snapshots" | "index" | "base" => {
                if !is_source_id(name) {
                    return None;
                }
                named |= published(name)?;
            }
            "heads" | "bases" => {}
            _ => return None,
        }
    }
    Some(named)
}

/// Whether the manifest of `id` is in `store`: `None` when that cannot be
/// told (an error other than its absence).
fn manifest_published(store: &ObjectStore, id: &str) -> Option<bool> {
    match std::fs::symlink_metadata(store.manifest_path(id)) {
        Ok(_) => Some(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(false),
        Err(_) => None,
    }
}

/// `src-` and 32 lowercase hex digits: the only names a manifest file has.
fn is_source_id(s: &str) -> bool {
    s.len() == 36
        && s.starts_with("src-")
        && s[4..]
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

/// Whether `name` is the name of a private repository under `git/`: 16
/// lowercase hex digits and `.git` (what `ObjectStore::git_dir` makes).
pub(crate) fn is_repo_name(name: &str) -> bool {
    name.strip_suffix(".git").is_some_and(|key| {
        key.len() == 16
            && key
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    })
}

/// Whether a repository last used at `last` has been idle for `idle` at
/// `now`. A time after `now` (a clock that went back) is not idle.
pub(crate) fn idle_since(last: SystemTime, now: SystemTime, idle: Duration) -> bool {
    now.duration_since(last).is_ok_and(|d| d >= idle)
}

/// When the private repository `dir` was last used, as its files tell: the
/// newest modification time of the repository directory (a capture that
/// opens it sets it, see [`touch_repo`]), `packed-refs`, `info/`, `objects/`,
/// `objects/pack/`, and every directory under `refs/` (a ref written or
/// removed changes its directory). `None` when one of them cannot be read.
fn last_used(dir: &Path) -> Option<SystemTime> {
    let mut newest = std::fs::symlink_metadata(dir).ok()?.modified().ok()?;
    let mut see = |p: &Path| -> Option<()> {
        match std::fs::symlink_metadata(p) {
            Ok(m) => newest = newest.max(m.modified().ok()?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
        Some(())
    };
    for p in ["packed-refs", "info", "objects", "objects/pack"] {
        see(&dir.join(p))?;
    }
    let mut dirs = vec![dir.join("refs")];
    while let Some(d) = dirs.pop() {
        see(&d)?;
        let entries = match std::fs::read_dir(&d) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return None,
        };
        for e in entries {
            let e = e.ok()?;
            if e.file_type().ok()?.is_dir() {
                dirs.push(e.path());
            }
        }
    }
    Some(newest)
}

/// Mark the private repository `dir` as used now (see [`last_used`]). Best
/// effort: a repository whose time cannot be set is still used.
pub(crate) fn touch_repo(dir: &Path) {
    if let Ok(f) = std::fs::File::open(dir) {
        let _ = f.set_modified(SystemTime::now());
    }
}

/// The refs under `refs/local-ci/` of the private repository `dir`, as Git
/// lists them (whatever the ref store: loose files, `packed-refs`, or
/// reftable).
fn list_refs(ctx: &ExecContext, dir: &Path, until: Option<Instant>) -> Result<String> {
    let own = Instant::now() + LIST_DEADLINE;
    let opts = GitOptions::new()
        .hermetic()
        .deadline(until.map_or(own, |u| u.min(own)))
        .for_repo(dir);
    let out = git_run_with(
        ctx,
        Some(&opts),
        &[OsString::from("--git-dir"), dir.into()],
        &["for-each-ref", "--format=%(refname)", "refs/local-ci/"],
        &[],
        None,
    )?;
    String::from_utf8(out).context("refs that are not UTF-8")
}

/// Take `dir` out of `git/` at once: renamed into the store's `tmp/` under a
/// temporary name (`.git.tmp-<pid>-<n>`), which is returned. A removal that
/// stops part-way so leaves only a temporary directory, which the sweep of
/// `tmp/` takes.
fn take_out(store: &ObjectStore, dir: &Path) -> Result<std::path::PathBuf> {
    let tmp = store.root().join("tmp");
    std::fs::create_dir_all(&tmp)?;
    let doomed = tmp_name(&tmp, "git");
    std::fs::rename(dir, &doomed)?;
    Ok(doomed)
}

/// Remove, from the store's `git/`, the private repositories that no
/// published manifest of the store names and that were idle for
/// `limits.idle`; returns what it did. Looks at the repositories in the
/// order of their names, starting after `after` (the `next` of the call
/// before; `None` starts at the first), at most `limits.examine` of them,
/// and removes at most `limits.remove`, looking at none once
/// `limits.within` went by. A removed repository is only renamed into the
/// store's `tmp/` here: the caller deletes what `trash` lists.
///
/// A repository stays when:
/// - it was used within `limits.idle` before `limits.now` (see the
///   modification times above);
/// - Git lists a `refs/local-ci/snapshots/`, `index/` or `base/` ref in it
///   whose source has a manifest file in the store's `manifests/`;
/// - Git cannot list its refs, or lists a ref under `refs/local-ci/` of a
///   kind not known here, or whether a manifest is there cannot be told, or
///   it cannot be renamed away.
///
/// Anything under `git/` that is not a directory (a symlink included) or
/// whose name is not that of a private repository is never touched.
///
/// **The caller must keep every capture and every export of this store out
/// for the whole call** (a capture writes objects and refs into the
/// repositories without any lock of local-ci's, and publishes its manifest
/// only at its end; an export reads them): a repository that a running
/// capture has made but not yet named in a published manifest is otherwise
/// taken for unused once it is idle long enough. A repository removed here is
/// made again by the next capture of its repository, which copies the
/// history again. [`super::add_worktree`] takes a store that has the private
/// repository of a worktree capture of `repo` for the original's: a caller
/// that runs it in an original must not remove that repository while it
/// does.
pub fn sweep_private_repos(
    ctx: &ExecContext,
    store: &ObjectStore,
    after: Option<&str>,
    limits: &RepoSweepLimits,
) -> Result<RepoSweep> {
    let git = store.root().join("git");
    let mut names = vec![];
    let entries = match std::fs::read_dir(&git) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(RepoSweep::default()),
        Err(e) => return Err(e).context("cannot read the private repositories"),
    };
    // an entry that cannot be read is left alone, as anything that is not
    // a repository is
    for e in entries.flatten() {
        let Some(name) = e.file_name().to_str().map(str::to_string) else {
            continue;
        };
        // `file_type` does not follow a symlink
        if is_repo_name(&name) && e.file_type().is_ok_and(|t| t.is_dir()) {
            names.push(name);
        }
    }
    names.sort();
    let mut report = RepoSweep::default();
    let start = after.map_or(0, |a| names.partition_point(|n| n.as_str() <= a));
    let mut last = None;
    let until = limits.within.map(|d| Instant::now() + d);
    for name in names.iter().skip(start) {
        let late = until.is_some_and(|u| Instant::now() >= u);
        if report.examined == limits.examine || report.removed == limits.remove || late {
            report.next = last.or_else(|| after.map(str::to_string));
            return Ok(report);
        }
        report.examined += 1;
        last = Some(name.clone());
        let dir = git.join(name);
        let Some(used) = last_used(&dir) else {
            report.unknown += 1;
            continue;
        };
        if !idle_since(used, limits.now, limits.idle) {
            report.recent += 1;
            continue;
        }
        let published = |id: &str| manifest_published(store, id);
        match list_refs(ctx, &dir, until)
            .ok()
            .and_then(|l| names_published(&l, published))
        {
            Some(true) => report.live += 1,
            None => report.unknown += 1,
            Some(false) => match take_out(store, &dir) {
                Ok(doomed) => {
                    report.removed += 1;
                    report.trash.push(doomed);
                }
                Err(_) => report.unknown += 1,
            },
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "src-0123456789abcdef0123456789abcdef";
    const B: &str = "src-fedcba9876543210fedcba9876543210";

    #[test]
    fn refs_that_name_a_published_source_tie_the_repository() {
        let published = |id: &str| Some(id == A);
        let refs = |ls: &[&str]| ls.join("\n");
        assert_eq!(names_published("", published), Some(false));
        for kind in ["snapshots", "index", "base"] {
            let l = refs(&[&format!("refs/local-ci/{kind}/{A}")]);
            assert_eq!(names_published(&l, published), Some(true), "{kind}");
            let l = refs(&[&format!("refs/local-ci/{kind}/{B}")]);
            assert_eq!(names_published(&l, published), Some(false), "{kind}");
        }
        // one published among others is enough, in any position
        let l = refs(&[
            &format!("refs/local-ci/snapshots/{B}"),
            &format!("refs/local-ci/index/{A}"),
            "refs/local-ci/heads/main",
        ]);
        assert_eq!(names_published(&l, published), Some(true));
        // the copied history names no source
        let l = refs(&[
            "refs/local-ci/heads/0123456789abcdef0123456789abcdef01234567",
            "refs/local-ci/heads/a/b",
            "refs/local-ci/bases/0123456789abcdef0123456789abcdef01234567",
        ]);
        assert_eq!(names_published(&l, |_| Some(true)), Some(false));
        // a manifest that cannot be told about keeps the repository, even
        // when another ref names one that is gone
        let l = refs(&[
            &format!("refs/local-ci/snapshots/{B}"),
            &format!("refs/local-ci/index/{A}"),
        ]);
        let unsure = |id: &str| (id != A).then_some(false);
        assert_eq!(names_published(&l, unsure), None);
        // anything else is not understood: the repository stays
        for odd in [
            "refs/heads/main",
            "refs/local-ci/other/x",
            "refs/local-ci/snapshots",
            "refs/local-ci/snapshots/not-a-source",
            "refs/local-ci/snapshots/src-0123456789ABCDEF0123456789ABCDEF",
        ] {
            let l = refs(&[&format!("refs/local-ci/snapshots/{B}"), odd]);
            assert_eq!(names_published(&l, |_| Some(false)), None, "{odd}");
        }
    }

    #[test]
    fn only_private_repository_names_are_candidates() {
        assert!(is_repo_name("0123456789abcdef.git"));
        for name in [
            "0123456789abcdef",
            "0123456789abcde.git",
            "0123456789abcdef0.git",
            "0123456789ABCDEF.git",
            "0123456789abcdeg.git",
            ".git.tmp-1-2",
            "0123456789abcdef.git.tmp",
        ] {
            assert!(!is_repo_name(name), "{name}");
        }
        assert!(is_source_id(A));
        assert!(!is_source_id(&A[..35]));
        assert!(!is_source_id(&A.replace("src-", "srx-")));
        assert!(!is_source_id(&format!("{A}0")));
    }

    #[test]
    fn idleness_counts_back_from_now_and_a_later_time_is_never_idle() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        let idle = Duration::from_secs(100);
        assert!(idle_since(now - idle, now, idle));
        assert!(idle_since(now - idle * 2, now, idle));
        assert!(!idle_since(now - idle + Duration::from_secs(1), now, idle));
        assert!(!idle_since(now, now, idle));
        assert!(!idle_since(now + idle, now, idle));
    }
}
