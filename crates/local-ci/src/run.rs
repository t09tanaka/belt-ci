//! Resolving what a commit triggers, running it, and recording the result.
//!
//! The functions here do not print, read the process's working directory or
//! environment, or exit; everything they need comes in as arguments (the
//! environment in an [`ExecContext`]) and everything they have to say goes out
//! through the return value or a [`Observer`].
//!
//! Planning ([`build_frozen_plan`]) and executing ([`execute_plan`]) are
//! separate: the first reads the repository and decides, the second runs what
//! was decided in a workspace it is given. [`run`] puts them together with the
//! results cache, the worktree and the saved result.

use crate::context::ExecContext;
use crate::frozen::{
    DisabledRecord, DisabledSource, DisabledWorkflow, Filters, FrozenConfig, FrozenPlan, PlanParts,
    SourceRef,
};
use crate::source::{self, SourceInfo, SourceKind, SourceManifest};
use crate::{cache, config, exec, filter, git, plan, reclaim, report, setup};
use anyhow::{bail, Context, Result};
use std::path::{Path, PathBuf};

/// What the caller wants told while a run goes on.
pub trait Observer {
    /// A warning or progress line (no `local-ci:` prefix).
    fn notice(&mut self, _msg: &str) {}
    /// The run is about to start processes; the caller may install its signal
    /// handler now (it cancels with the [`ExecContext::cancel`] handle).
    fn executing(&mut self) {}
}

/// Ignores everything.
pub struct Quiet;
impl Observer for Quiet {}

/// Which commit to look at and which workflows to take into account.
#[derive(Clone, Debug)]
pub struct Target {
    pub base: Option<String>,
    pub sha: String,
    pub all: bool,
    pub include_disabled: bool,
    pub workflows_dirs: Vec<String>,
    pub workflows: Vec<String>,
    pub jobs: Vec<String>,
    /// Repository directory.
    pub dir: PathBuf,
}

/// Options of [`run`].
#[derive(Clone, Debug)]
pub struct RunOptions {
    pub target: Target,
    pub parallel: Option<usize>,
    pub no_traffic_controller: bool,
    pub no_portool: bool,
    pub containers: usize,
    pub keep: bool,
    pub job_timeout: f64,
    pub no_cache: bool,
    /// Do not restore or save the `target/` of Rust jobs (see [`crate::build_cache`]).
    pub no_build_cache: bool,
    /// Run every leg of an `os` matrix, not only the one of the host's OS
    /// (`LOCAL_CI_ALL_OS_LEGS=1` does the same; see [`crate::os_legs`]).
    pub all_os_legs: bool,
    /// Where runs, results, worktrees and locks live (see [`ExecContext::cache_dir`]).
    pub cache_dir: PathBuf,
    /// The captured source the run is over: `target.sha` is its execution
    /// commit (found in `target.dir`, e.g. after `source::import_objects`).
    /// `None` for a run of a plain commit.
    pub source: Option<SourceManifest>,
}

/// What [`run`] produced; the caller prints it and picks the exit code.
pub struct RunReport {
    pub result: report::RunResult,
    pub repo_root: PathBuf,
    pub cancelled: bool,
    /// How to print `result` (see [`report::print`]).
    pub style: report::Style,
    /// The captured source the run was over, if it was over one. Decides
    /// whether the result may be a commit status: see [`publish_target`].
    pub source: Option<SourceInfo>,
}

pub struct Repo {
    pub root: PathBuf,
    pub sha: String,
    pub base: String,
    pub head: Option<String>,
    pub changed: Vec<String>,
    pub dirty: bool,
    pub all: bool,
    /// Where the workflows were read from, relative to the root.
    pub workflow_dirs: Vec<String>,
    /// `no-cache` of `.local-ci.toml`.
    pub no_cache: Vec<String>,
    /// `link-node-modules` of `.local-ci.toml`.
    pub link_node_modules: bool,
    /// `[setup] ignore-env` of `.local-ci.toml`.
    pub ignore_env: Vec<String>,
    /// The directory output leaves off workflow paths (see [`report::Style`]).
    pub default_workflows_dir: String,
    /// The disabled workflows the plan was made with, and where the list came from.
    pub disabled: DisabledRecord,
}

/// Read the repository and work out what `t` triggers. Besides the plan it
/// returns what the caller of the command line wants to print.
pub fn resolve(
    ctx: &ExecContext,
    t: &Target,
    obs: &mut dyn Observer,
) -> Result<(Repo, plan::Plan)> {
    resolve_with(ctx, t, None, obs)
}

/// [`resolve`], with the workflows GitHub does not run given by the caller:
/// `Some(list)` is taken as is and nothing is asked of `gh` or the network;
/// `None` asks `gh` (unless the target is `all` or `include_disabled`, which
/// never ask).
pub fn resolve_with(
    ctx: &ExecContext,
    t: &Target,
    disabled_list: Option<Vec<DisabledWorkflow>>,
    obs: &mut dyn Observer,
) -> Result<(Repo, plan::Plan)> {
    let root = git::toplevel(ctx, &t.dir)?;
    let sha = git::rev(ctx, &root, &t.sha)?;
    let base = match &t.base {
        Some(b) => b.clone(),
        None => git::default_base(ctx, &root)?,
    };
    let changed = git::changed_files(ctx, &root, &base, &sha)?;
    let head = if t.sha == "HEAD" {
        git::current_branch(ctx, &root)
    } else {
        None
    };
    let config = config::at(ctx, &root, &sha)?;
    let mut wfs = Vec::new();
    // the local actions and reusable workflows a workflow uses, from the same commit
    let mut files = crate::source_execute::GitWorkflowReader::new(ctx, &root, &sha).ok();
    let mut read = |path: &str| {
        let bytes = files.as_mut()?.read(path).ok()?;
        String::from_utf8(bytes).ok()
    };
    for (file, text) in git::workflows_at(
        ctx,
        &root,
        &sha,
        config.workflows_dirs.as_deref(),
        &t.workflows_dirs,
    )? {
        match crate::expand::parse(&file, &text, &mut read) {
            Ok(w) => wfs.push(w),
            Err(e) => obs.notice(&format!("skipping {file}: {e:#}")),
        }
    }
    let ev = filter::Event {
        base: git::base_branch_name(ctx, &root, &base),
        head: head.clone(),
        changed: changed.clone(),
        all: t.all,
    };
    // GitHub does not run workflows that are disabled there; neither does the default mode.
    let mut disabled_skips = Vec::new();
    let mut record = DisabledRecord::not_checked();
    if !t.all && !t.include_disabled {
        let (source, mut list) = match disabled_list {
            Some(l) => (DisabledSource::Provided, l),
            None => match disabled_workflows(ctx, &root) {
                Some(l) => (DisabledSource::Github, l),
                None => (DisabledSource::Unavailable, vec![]),
            },
        };
        list.sort();
        list.dedup();
        let disabled = list.clone();
        record = DisabledRecord {
            source,
            workflows: list,
        };
        wfs.retain(|w| match disabled.iter().find(|d| d.path == w.file) {
            Some(DisabledWorkflow { state, .. }) => {
                if t.workflows.is_empty()
                    || t.workflows
                        .iter()
                        .any(|o| w.file.ends_with(o.as_str()) || &w.name == o)
                {
                    disabled_skips.push((
                        w.file.clone(),
                        format!("{} on GitHub", state.replace('_', " ")),
                    ));
                }
                false
            }
            None => true,
        });
    }
    let mut p = plan::build_as(wfs, &ev, &t.workflows, ctx.facts().dispatch);
    p.skipped.extend(disabled_skips);
    if !t.jobs.is_empty() {
        keep_jobs(&mut p, &t.jobs);
    }
    let dirty = git::is_dirty(ctx, &root);
    let mut workflow_dirs = config
        .workflows_dirs
        .clone()
        .unwrap_or_else(|| vec![config::DEFAULT_WORKFLOWS_DIR.to_string()]);
    workflow_dirs.extend(t.workflows_dirs.iter().map(|d| plan::norm_dir(d)));
    Ok((
        Repo {
            root,
            sha,
            base,
            head,
            changed,
            dirty,
            all: t.all,
            workflow_dirs,
            default_workflows_dir: config.default_workflows_dir().to_string(),
            disabled: record,
            no_cache: config.no_cache,
            link_node_modules: config.link_node_modules,
            ignore_env: config.ignore_env,
        },
        p,
    ))
}

/// Workflows that are not `active` on GitHub (`disabled_manually`, ...).
/// `None` when gh or the network is not available.
fn disabled_workflows(ctx: &ExecContext, root: &std::path::Path) -> Option<Vec<DisabledWorkflow>> {
    let slug = git::repo_slug(ctx, root)?;
    let gh = ctx.find_tool("gh")?;
    let child = ctx
        .command(gh)
        .args([
            "api",
            &format!("repos/{slug}/actions/workflows?per_page=100"),
            "-q",
            r#".workflows[] | select(.state != "active") | "\(.path)\t\(.state)""#,
        ])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn();
    let Ok(mut child) = child else { return None };
    let t0 = std::time::Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if t0.elapsed() < std::time::Duration::from_secs(10) => {
                std::thread::sleep(std::time::Duration::from_millis(100))
            }
            _ => {
                let _ = child.kill();
                return None;
            }
        }
    }
    let Ok(out) = child.wait_with_output() else {
        return None;
    };
    if !out.status.success() {
        return None;
    }
    Some(
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter_map(|l| {
                l.split_once('\t').map(|(p, s)| DisabledWorkflow {
                    path: p.to_string(),
                    state: s.to_string(),
                })
            })
            .collect(),
    )
}

/// Keep only the named jobs and the jobs they need.
pub(crate) fn keep_jobs(p: &mut plan::Plan, wanted: &[String]) {
    for u in &mut p.units {
        let w = &p.selected[u.wf].wf;
        let mut keep: Vec<String> = u
            .jobs
            .iter()
            .filter(|j| wanted.contains(j))
            .cloned()
            .collect();
        let mut i = 0;
        while i < keep.len() {
            if let Some(j) = w.jobs.iter().find(|j| j.id == keep[i]) {
                for n in &j.needs {
                    if !keep.contains(n) {
                        keep.push(n.clone());
                    }
                }
            }
            i += 1;
        }
        u.jobs.retain(|j| keep.contains(j));
    }
    p.units.retain(|u| !u.jobs.is_empty());
}

/// The hash of the git directory that the worktrees of the repository at
/// `root` share.
fn common_hash(ctx: &ExecContext, root: &std::path::Path) -> u32 {
    use std::hash::{Hash, Hasher};
    let common = git::git(
        ctx,
        root,
        &["rev-parse", "--path-format=absolute", "--git-common-dir"],
    )
    .unwrap_or_else(|_| root.to_string_lossy().into_owned());
    let mut h = std::collections::hash_map::DefaultHasher::new();
    common.hash(&mut h);
    h.finish() as u32
}

/// One key per repository, shared by all of its worktrees.
fn repo_key(ctx: &ExecContext, root: &std::path::Path) -> String {
    let hash = common_hash(ctx, root);
    let name = root
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let name: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("{name}-{hash:08x}")
}

/// The repository to post a commit status to, from origin's URL: `Ok(slug)`
/// only when origin is on github.com, or on `gh_host` (the `GH_HOST` value, if
/// set). Any other host, or no host (a local path), is `Err` with the reason:
/// `owner/name` of another host is not a repository on GitHub.
fn status_target(origin_url: Option<&str>, gh_host: Option<&str>) -> Result<String, String> {
    let Some(url) = origin_url else {
        return Err("no origin remote".into());
    };
    let Some((host, slug)) = git::remote_host_and_slug(url) else {
        return Err("origin is not a remote with a host (a local path?); not posting".into());
    };
    let allowed = match gh_host.map(str::trim).filter(|h| !h.is_empty()) {
        Some(h) => h.to_ascii_lowercase(),
        None => "github.com".to_string(),
    };
    if host == allowed {
        Ok(slug)
    } else {
        Err(format!(
            "origin host {host} is not {allowed}; not posting a commit status (set GH_HOST to post to a GitHub Enterprise host)"
        ))
    }
}

/// What a failed `gh api` status post means. Only GitHub's "No commit found"
/// reply says the commit is not there yet; any other 422 is a real error.
fn status_failure(sha: &str, output: &str) -> String {
    if output.contains("No commit found") {
        format!(
            "{} is not on GitHub yet; run `local-ci status` after pushing",
            &sha[..7.min(sha.len())]
        )
    } else {
        format!(
            "gh api failed: {}",
            output.lines().next().unwrap_or("").trim()
        )
    }
}

/// Post the `local-ci` commit status with gh. Err explains why it was not posted.
pub fn post_status(
    ctx: &ExecContext,
    root: &std::path::Path,
    sha: &str,
    state: &str,
    description: &str,
) -> Result<()> {
    let slug = status_target(
        git::origin_url(ctx, root).as_deref(),
        ctx.env().get("GH_HOST").map(String::as_str),
    )
    .map_err(|e| anyhow::anyhow!(e))?;
    let gh = ctx.find_tool("gh").context("gh is not installed")?;
    let out = ctx
        .command(gh)
        .args([
            "api",
            &format!("repos/{slug}/statuses/{sha}"),
            "-f",
            &format!("state={}", report::github_state(state)),
            "-f",
            "context=local-ci",
            "-f",
            &format!("description={description}"),
        ])
        .output()?;
    if out.status.success() {
        return Ok(());
    }
    let err =
        String::from_utf8_lossy(&out.stderr).to_string() + &String::from_utf8_lossy(&out.stdout);
    bail!("{}", status_failure(sha, &err))
}

/// A new directory for a run of `sha7` started at `stamp`: `<stamp>-<sha7>`,
/// or with `-<n>` after it when another run of the same commit started in the
/// same second and has it. The directory is made here, so two runs never share
/// one (what a run does to its artifact area would destroy the other's).
pub fn claim_run_dir(runs: &std::path::Path, stamp: u64, sha7: &str) -> Result<PathBuf> {
    std::fs::create_dir_all(runs)?;
    for n in 0u32.. {
        let name = if n == 0 {
            format!("{stamp}-{sha7}")
        } else {
            format!("{stamp}-{sha7}-{n}")
        };
        let dir = runs.join(name);
        match std::fs::create_dir(&dir) {
            Ok(()) => return Ok(dir),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
    }
    unreachable!("a counter that does not end")
}

/// How long a run directory without `result.json` is left alone: it may be
/// that of a run still going on.
const UNFINISHED_SECS: u64 = 24 * 3600;
/// How long the runs of a worktree that an earlier version recorded (no
/// `root` in them) are kept when no run writes to them.
const UNRECORDED_SECS: u64 = 7 * 24 * 3600;

/// Keep, for each worktree under `all`, only the run its `last` names, and
/// drop the runs of the worktrees that are gone. `mine` is the directory of
/// the worktree this run is of, at `root`: it is recorded there, so a later
/// run can tell when it is gone (the name of the directory cannot say).
///
/// Only `local-ci status` reads a run, the one `last` names; the others are
/// logs nothing reads. A run directory without `result.json` is not touched
/// for a day, as a run of the same worktree may still be writing it.
fn prune_runs(all: &Path, mine: &Path, root: &Path, now: std::time::SystemTime) {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    let _ = std::fs::write(mine.join("root"), root.as_os_str().as_bytes());
    let age = |p: &Path| {
        std::fs::symlink_metadata(p)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| now.duration_since(t).ok())
            .map_or(0, |d| d.as_secs())
    };
    for e in std::fs::read_dir(all).into_iter().flatten().flatten() {
        if !e.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        let dir = e.path();
        let gone = match std::fs::read(dir.join("root")) {
            Ok(r) => {
                std::fs::symlink_metadata(PathBuf::from(std::ffi::OsString::from_vec(r))).is_err()
            }
            // recorded by no run of this version: dropped once unused
            Err(_) => dir != mine && age(&dir.join("last")).max(age(&dir)) > UNRECORDED_SECS,
        };
        if gone {
            let _ = std::fs::remove_dir_all(&dir);
            continue;
        }
        keep_last_run(&dir, |p| age(p) > UNFINISHED_SECS);
    }
}

/// Remove the runs in `dir` but the one `last` names (the newest finished
/// one when there is no `last`), and leave those without `result.json`
/// unless `stale`.
fn keep_last_run(dir: &Path, stale: impl Fn(&Path) -> bool) {
    let runs: Vec<PathBuf> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
        .map(|e| e.path())
        .collect();
    let finished = |p: &Path| p.join("result.json").is_file();
    let keep = std::fs::read_to_string(dir.join("last"))
        .ok()
        .and_then(|l| Path::new(l.trim()).file_name().map(|n| n.to_owned()))
        .or_else(|| {
            runs.iter()
                .filter(|p| finished(p))
                .max()
                .and_then(|p| p.file_name().map(|n| n.to_owned()))
        });
    for p in &runs {
        if p.file_name() == keep.as_deref() {
            continue;
        }
        if finished(p) || stale(p) {
            let _ = std::fs::remove_dir_all(p);
        }
    }
}

/// Plan what `t` triggers and fix it. Reads the repository (and asks `gh`
/// which workflows are disabled, unless the target says otherwise) but starts
/// no job, touches no results cache and creates no worktree.
pub fn build_frozen_plan(
    ctx: &ExecContext,
    t: &Target,
    obs: &mut dyn Observer,
) -> Result<FrozenPlan> {
    build_frozen_plan_with(ctx, t, None, obs)
}

/// [`build_frozen_plan`] with the disabled workflows given: `Some(list)` plans
/// without asking `gh` or the network, so the plan depends on its inputs only;
/// the list and its source are recorded in the plan.
pub fn build_frozen_plan_with(
    ctx: &ExecContext,
    t: &Target,
    disabled: Option<Vec<DisabledWorkflow>>,
    obs: &mut dyn Observer,
) -> Result<FrozenPlan> {
    let (repo, p) = resolve_with(ctx, t, disabled, obs)?;
    freeze(ctx, &repo, p, t)
}

/// Fix an already resolved plan (what [`build_frozen_plan`] does after
/// [`resolve`]).
pub fn freeze(ctx: &ExecContext, repo: &Repo, p: plan::Plan, t: &Target) -> Result<FrozenPlan> {
    FrozenPlan::new(PlanParts {
        repository: git::repo_slug(ctx, &repo.root),
        source: SourceRef {
            source_id: format!("commit:{}", repo.sha),
            execution_commit: Some(repo.sha.clone()),
            base: Some(repo.base.clone()),
            pinned: None,
        },
        branch: repo.head.clone(),
        changed_files: repo.changed.clone(),
        config: FrozenConfig {
            workflow_dirs: repo.workflow_dirs.clone(),
            default_workflows_dir: repo.default_workflows_dir.clone(),
            no_cache: repo.no_cache.clone(),
            link_node_modules: repo.link_node_modules,
            ignore_env: repo.ignore_env.clone(),
        },
        filters: Filters {
            all: t.all,
            include_disabled: t.include_disabled,
            workflows_dirs: t.workflows_dirs.iter().map(|d| plan::norm_dir(d)).collect(),
            workflows: t.workflows.clone(),
            jobs: t.jobs.clone(),
        },
        disabled: repo.disabled.clone(),
        plan: p,
    })
}

/// Run what `fp` says in `ws` and report. Nothing is decided again: the units,
/// their order and the setup are the plan's. The attempt's processes and
/// containers are tracked in `ctx.cancel`; the containers are gone when this
/// returns, the workspace is left for the caller to remove.
///
/// `ws.run_dir` must be new and unique to this run (see [`claim_run_dir`]):
/// the run's artifacts are laid out in it, and one that has artifacts already
/// (another run's, or an earlier call's) is refused before anything starts.
///
/// The jobs are not given a CPU share (see [`crate::cpu`]) here: the share is
/// worked out by `local-ci run` only, which knows the budget and `--parallel`.
/// A caller that wants one sets [`exec::Runner::job_threads`] itself.
pub fn execute_plan(
    ctx: &ExecContext,
    fp: &FrozenPlan,
    ws: &exec::Workspace,
    opts: exec::Opts,
) -> Result<report::RunResult> {
    fp.require_git_source()?;
    let area = ws.run_dir.join("artifacts");
    if std::fs::read_dir(&area).is_ok_and(|mut d| d.next().is_some()) {
        bail!(
            "{} already has artifacts: a run needs a directory of its own",
            ws.run_dir.display()
        );
    }
    run_plan(ctx, fp, ws, opts, None, None, None, None)
}

/// [`execute_plan`] without the check of the run directory, for a run that
/// has put the artifacts of its reused units there itself.
#[allow(clippy::too_many_arguments)]
fn run_plan(
    ctx: &ExecContext,
    fp: &FrozenPlan,
    ws: &exec::Workspace,
    opts: exec::Opts,
    // how the CPU is divided between the jobs, when it is
    cpu: Option<crate::cpu::Share>,
    build_cache: Option<crate::build_cache::Settings>,
    node_cache: Option<crate::build_cache::Settings>,
    actions_cache: Option<crate::action_cache::Settings>,
) -> Result<report::RunResult> {
    let t0 = std::time::Instant::now();
    let nothing = fp.units.is_empty();
    if nothing {
        return report::assemble(
            fp,
            ws.run_dir.clone(),
            vec![],
            vec![],
            t0.elapsed().as_secs_f64(),
        );
    }
    let keep = opts.keep;
    let mut runner = exec::Runner::new(ctx, fp, ws, opts)?;
    runner.job_threads = cpu.map(|c| c.threads_per_job);
    runner.build_cache = build_cache;
    runner.node_cache = node_cache;
    runner.actions_cache = actions_cache;
    let result = (|| -> Result<_> {
        runner.prepare_tools()?;
        // Each task has a recipe of its own. This run does them in the one
        // workspace, each step once, and tells every task which of its steps
        // that covered; a template key shared by several tasks is prepared
        // (and receipted) once.
        let recipes = runner.task_recipes()?;
        let run_id = ws
            .run_dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let tctx = setup::TemplateContext::local(fp, &run_id);
        let all = setup::SetupRecipe::union(&recipes.iter().map(|(_, r)| r).collect::<Vec<_>>());
        let done = runner.run_recipe(&all, all.template_key(&tctx).digest())?;
        let ok = done.ok();
        let mut by_key: std::collections::HashMap<String, setup::PreparedReceipt> =
            Default::default();
        let mut receipts = std::collections::HashMap::new();
        for (task, recipe) in &recipes {
            let key = recipe.template_key(&tctx);
            let r = by_key
                .entry(key.digest().to_string())
                .or_insert_with(|| done.receipt.restricted_to(recipe, &key));
            receipts.insert(task.clone(), r.clone());
        }
        runner.set_receipts(receipts, tctx);
        let setup = done.steps;
        let units = if ok && !ctx.cancel.is_cancelled() {
            runner.run_units()?
        } else {
            vec![]
        };
        Ok((setup, units))
    })();
    ctx.cancel.remove_containers(ctx);
    if !keep {
        runner.release_ports(&ws.root)?;
    }
    let (setup, units) = result?;
    let mut r = report::assemble(
        fp,
        ws.run_dir.clone(),
        setup,
        units,
        t0.elapsed().as_secs_f64(),
    )?;
    r.cpu = cpu;
    Ok(r)
}

pub fn run(ctx: &ExecContext, a: RunOptions, obs: &mut dyn Observer) -> Result<RunReport> {
    let t_start = std::time::Instant::now();
    let mut full = build_frozen_plan(ctx, &a.target, obs)?;
    if let Some(m) = &a.source {
        if m.execution_commit.as_deref() != full.source.execution_commit.as_deref() {
            bail!(
                "the target is {}, not the execution commit of source {}",
                &full
                    .source
                    .execution_commit
                    .as_deref()
                    .expect("resolved Git commit")[..7],
                m.source_id
            );
        }
        full = full.with_source_id(&m.source_id)?;
    }
    let root = git::toplevel(ctx, &a.target.dir)?;
    let cache = a.cache_dir.clone();
    if !cache.is_absolute() {
        // local-ci deletes what it left in this directory
        bail!(
            "the cache directory `{}` is not an absolute path",
            cache.display()
        );
    }
    let all_os_legs = a.all_os_legs
        || ctx
            .var("LOCAL_CI_ALL_OS_LEGS")
            .is_some_and(crate::build_cache::truthy);
    let key = repo_key(ctx, &root);
    let runs = cache.join("runs").join(&key);
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs();
    let mut full_plan = full.to_plan();
    // Units whose result from the last day still holds are not run.
    let store = cache::Store::new(cache.join("results").join(&key));
    cache::prune_all(&cache.join("results"), stamp);
    let sha = full
        .source
        .execution_commit
        .as_deref()
        .expect("resolved Git commit");
    let fingerprints: Vec<Option<String>> = if full.units.is_empty() {
        vec![]
    } else {
        match cache::Inputs::read(
            ctx,
            &root,
            sha,
            full.source.base.as_deref().expect("resolved Git base"),
            full.branch.as_deref(),
            &full.config.workflow_dirs,
            &full.config.no_cache,
        )
        .map(|i| i.with_all_os_legs(all_os_legs))
        {
            Ok(inputs) => full_plan
                .units
                .iter()
                .map(|u| {
                    let s = &full_plan.selected[u.wf];
                    inputs.fingerprint(&s.wf, &s.event, u)
                })
                .collect(),
            Err(e) => {
                obs.notice(&format!("not reusing results: {e:#}"));
                vec![None; full.units.len()]
            }
        }
    };
    // Units whose kept result still holds: the ones with a fingerprint that
    // `store` knows. Their artifacts are put into this run's area under the
    // digest of the plan that is left to run, which depends on which of them
    // are reused, so a result whose artifacts do not restore (a file that does
    // not match its receipt) is given up, and the rest settled again.
    let run_dir = claim_run_dir(&runs, stamp, &sha[..7])?;
    let mut hits: Vec<Option<cache::Hit>> = std::mem::take(&mut full_plan.units)
        .iter()
        .zip(&fingerprints)
        .map(|(u, fp)| {
            fp.as_deref()
                // a run given vars, inputs or secrets reuses nothing: the
                // plan, which results are found by, does not hold them
                .filter(|_| !a.no_cache && !ctx.facts().given())
                .and_then(|f| store.get(f, &full_plan.selected[u.wf].wf.file, stamp))
        })
        .collect();
    let all_units = full.to_plan().units;
    let (fp, taken) = loop {
        let taken = cache::settle(&hits);
        let mut p = full.to_plan();
        p.units = all_units
            .iter()
            .zip(&taken)
            .filter(|(_, t)| !**t)
            .map(|(u, _)| u.clone())
            .collect();
        let fp = full.with_plan(p)?;
        // what an earlier pass restored is not this pass's: a result given up
        // takes with it the artifacts of the units that were settled on it
        let _ = std::fs::remove_dir_all(run_dir.join("artifacts"));
        if !taken.iter().any(|t| *t) {
            break (fp, taken);
        }
        let mut failed = false;
        for (i, t) in taken.iter().enumerate() {
            let (Some(h), Some(f)) = (hits[i].as_ref(), fingerprints[i].as_deref()) else {
                continue;
            };
            if *t && store.restore(f, h, &run_dir, &fp.digest).is_err() {
                hits[i] = None;
                failed = true;
            }
        }
        if !failed {
            break (fp, taken);
        }
    };
    let mut reused = Vec::new();
    // where each unit still to run stands in the whole plan
    let mut run_idx = Vec::new();
    let mut run_fps = Vec::new();
    for (i, (fp_, t)) in fingerprints.into_iter().zip(taken).enumerate() {
        if t {
            if let Some(h) = hits[i].take() {
                reused.push(exec::UnitResult {
                    unit: Some(i),
                    ..h.result
                });
            }
        } else {
            run_idx.push(i);
            run_fps.push(fp_);
        }
    }
    std::fs::create_dir_all(&run_dir)?;
    let source_info = a.source.as_ref().map(SourceInfo::of);
    if let Some(info) = &source_info {
        exec::write_json(&run_dir.join("source.json"), info)?;
    }
    std::fs::create_dir_all(cache.join("locks"))?;
    if git::is_dirty(ctx, &root) {
        obs.notice(&format!(
            "uncommitted changes are not tested; testing commit {}",
            &sha[..7]
        ));
    }

    // What runs that were killed left under `wt` is removed, and what this
    // run makes there is removed when `owner` goes, however the run ends.
    let owner = reclaim::enter(ctx, &cache)?;
    if owner.legacy() > 0 {
        obs.notice(&format!(
            "{} leftover worktree(s) from an older version; run `local-ci cache prune --legacy` to remove them",
            owner.legacy()
        ));
    }
    let mut cpu = None;
    let (setup, units) = if fp.units.is_empty() {
        (vec![], vec![])
    } else {
        let name = format!("{}-{}", &sha[..7], std::process::id());
        let wt = cache.join("wt").join(&name);
        let tools = cache.join("wt").join(format!("{name}.tools"));
        // before the worktree is made: a signal during the checkout must not
        // leave it behind
        obs.executing();
        match &a.source {
            // the captured bytes, not a checkout of the commit
            Some(m) => source::add_worktree(
                ctx,
                &source::ObjectStore::open(cache.join("sources"))?,
                &root,
                &wt,
                m,
            )?,
            None => git::add_worktree(ctx, &root, &wt, sha)?,
        }
        let traffic_controller = if a.no_traffic_controller {
            None
        } else {
            ctx.find_tool("task-traffic-controller")
        };
        // The controller admits the steps, so every unit may start; without
        // it the places are all that keeps the units apart.
        let gated = traffic_controller.is_some();
        let parallel = a.parallel.unwrap_or(if gated {
            fp.units.len().clamp(1, 16)
        } else {
            crate::cpu::UNGATED_PARALLEL
        });
        // What the jobs divide: the controller's budget, as the steps wait
        // for it there, or the cores of this machine. The entries of a matrix
        // run together only with the controller.
        let portool = if a.no_portool {
            None
        } else {
            ctx.find_tool("portool")
        };
        let isolated = portool.is_some() && wt.join(".portool.toml").is_file();
        let peak = crate::cpu::peak(&fp, gated, isolated, parallel, all_os_legs);
        // one job at a time has it all: nothing to ask the controller
        if peak > 1 {
            let budget = match traffic_controller.as_deref() {
                Some(c) => match crate::cpu::controller_budget(ctx, c) {
                    Ok(b) => Some(b),
                    // a weight above a budget that is not known could never
                    // be admitted, and an older controller has no `inspect`
                    Err(why) => {
                        obs.notice(&format!(
                            "the CPU share of the jobs is off: task-traffic-controller {why}, so its budget is not known"
                        ));
                        None
                    }
                },
                None => Some(crate::cpu::cores()),
            };
            cpu = budget.and_then(|b| crate::cpu::share(b, a.parallel, gated, peak));
        }
        let opts = exec::Opts {
            parallel,
            traffic_controller,
            executor: None,
            portool,
            containers: a.containers,
            job_timeout_min: a.job_timeout,
            keep: a.keep,
            trash: cache.join("trash"),
            all_os_legs,
            container_labels: Vec::new(),
        };
        let ws = exec::Workspace {
            root: wt.clone(),
            repo_root: root.clone(),
            run_dir: run_dir.clone(),
            tools: tools.clone(),
            lock_file: cache.join("locks").join(format!("{key}.lock")),
            shared_locks: cache.join("locks"),
            repository_lock: None,
        };
        let scope = format!("{key}-{}", crate::build_cache::os_arch());
        let build_cache = crate::build_cache::Settings::from_ctx(ctx, &cache, a.no_build_cache)
            .map(|s| s.for_repo(&scope));
        // the key of an install holds the repository: by its git directory
        // alone, so that its worktrees (which name `key`) share the entries
        let node_scope = format!(
            "{:08x}-{}",
            common_hash(ctx, &root),
            crate::build_cache::os_arch()
        );
        let node_cache = crate::node_cache::settings(ctx, &cache, a.no_build_cache)
            .map(|s| s.for_repo(&node_scope));
        let actions_cache = crate::action_cache::Settings::from_ctx(ctx, &cache, &scope);
        let result = run_plan(
            ctx,
            &fp,
            &ws,
            opts,
            cpu,
            build_cache,
            node_cache,
            actions_cache,
        );
        if a.keep {
            owner.keep();
            obs.notice(&format!("kept worktree {}", report::tilde(&wt, ctx.home())));
            if fp.units.len() > 1 {
                obs.notice(
                    "and the copies of units and matrix entries beside it (`-u<n>-`, `-c<n>-`)",
                );
            }
        } else {
            git::remove_worktree(ctx, &root, &wt, &cache.join("trash"));
            git::remove_dir_later(ctx, &tools, &cache.join("trash"));
        }
        let r = result?;
        (r.setup, r.units)
    };
    drop(owner);
    if !ctx.cancel.is_cancelled() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs();
        // a run given vars, inputs or secrets stores nothing either: a later
        // run without them would take its results for its own
        let store_results = !ctx.facts().given();
        for (u, fp_) in units.iter().zip(&run_fps) {
            if let Some(f) = fp_.as_ref().filter(|_| store_results) {
                // the artifacts it takes from other units of the run
                let mut downloads: Vec<String> = u
                    .unit
                    .into_iter()
                    .flat_map(|ui| fp.tasks.iter().filter(move |t| t.unit == ui))
                    .flat_map(|t| t.artifacts.iter().cloned())
                    .collect();
                downloads.sort();
                downloads.dedup();
                store.put(f, sha, u, now, &run_dir, &downloads);
            }
        }
    }
    // The units that ran were numbered in the part of the plan that was run;
    // the result is checked against the whole plan.
    let units: Vec<exec::UnitResult> = reused
        .into_iter()
        .chain(units.into_iter().map(|u| exec::UnitResult {
            unit: u.unit.and_then(|i| run_idx.get(i).copied()),
            ..u
        }))
        .collect();
    let result = report::assemble(
        &full,
        run_dir.clone(),
        setup,
        units,
        t_start.elapsed().as_secs_f64(),
    )?;
    let result = report::RunResult { cpu, ..result };
    exec::write_json(&run_dir.join("result.json"), &result)?;
    std::fs::write(runs.join("last"), run_dir.to_string_lossy().as_bytes())?;
    prune_runs(
        &cache.join("runs"),
        &runs,
        &root,
        std::time::SystemTime::now(),
    );
    let cancelled = ctx.cancel.is_cancelled();
    Ok(RunReport {
        result,
        repo_root: root,
        cancelled,
        style: report::Style {
            workflows_dir: full.config.default_workflows_dir.clone(),
            home: ctx.home().map(String::from),
        },
        source: source_info,
    })
}

/// The commit a result may be posted to as its `local-ci` status.
///
/// A run of a plain commit (`info` is `None`) posts to the commit it tested.
/// A run of a captured source posts to the commit it was captured from, and
/// only when what was tested is what that commit holds; otherwise `Err` says
/// why not. Success of a dirty worktree, a synthetic commit or a directory
/// is never success of the original `HEAD`.
pub fn publish_target(
    ctx: &ExecContext,
    root: &std::path::Path,
    tested_sha: &str,
    info: Option<&SourceInfo>,
) -> std::result::Result<String, String> {
    let Some(info) = info else {
        return Ok(tested_sha.to_string());
    };
    let target = match info.source_kind {
        SourceKind::Worktree => info.original_head.clone(),
        SourceKind::Commit => info.execution_commit.clone(),
        SourceKind::Directory => None,
    };
    let Some(target) = target else {
        return Err("the run tested a directory snapshot, not a commit".into());
    };
    source::publishable(ctx, root, info, &target)?;
    Ok(target)
}

/// Record the last run's result as the `local-ci` commit status.
/// Returns the state and the short sha it was posted for.
pub fn status(
    ctx: &ExecContext,
    dir: &std::path::Path,
    sha: &str,
    cache_dir: &std::path::Path,
) -> Result<(String, String)> {
    let root = git::toplevel(ctx, dir)?;
    let want = git::rev(ctx, &root, sha)?;
    let last = cache_dir
        .join("runs")
        .join(repo_key(ctx, &root))
        .join("last");
    let run_dir =
        std::fs::read_to_string(&last).context("no local-ci run recorded for this repository")?;
    let saved: report::Saved = serde_json::from_str(&std::fs::read_to_string(
        PathBuf::from(run_dir.trim()).join("result.json"),
    )?)?;
    let run_dir = PathBuf::from(run_dir.trim());
    let info: Option<SourceInfo> = match std::fs::read_to_string(run_dir.join("source.json")) {
        Ok(t) => Some(serde_json::from_str(&t).context("source.json is not readable")?),
        Err(_) => None,
    };
    match &info {
        None if saved.sha != want => bail!(
            "the last run tested {}, not {}; run `local-ci run` again",
            &saved.sha[..7],
            &want[..7]
        ),
        None => {}
        Some(i) => {
            // the run was over a captured source: it speaks for `want` only
            // when it tested the same content
            if let Err(why) = source::publishable(ctx, &root, i, &want) {
                bail!("not posting: {why}");
            }
        }
    }
    post_status(ctx, &root, &want, &saved.state, &saved.description)?;
    Ok((
        report::github_state(&saved.state).to_string(),
        want[..7].to_string(),
    ))
}

#[cfg(test)]
mod tests {
    #[test]
    fn status_target_host_rules() {
        let t = |u: &str, h: Option<&str>| status_target(Some(u), h);
        assert_eq!(t("git@github.com:o/n.git", None), Ok("o/n".to_string()));
        assert_eq!(t("https://GitHub.com/o/n", Some("")), Ok("o/n".to_string()));
        assert!(t("git@gitlab.com:o/n.git", None)
            .unwrap_err()
            .contains("gitlab.com"));
        assert!(t("https://ghe.example.com/o/n", None).is_err());
        assert_eq!(
            t("https://ghe.example.com/o/n", Some("ghe.example.com")),
            Ok("o/n".to_string())
        );
        assert_eq!(
            t("git@GHE.example.com:o/n", Some("ghe.example.com")),
            Ok("o/n".to_string())
        );
        // GH_HOST names another host: github.com is not the target any more
        assert!(t("git@github.com:o/n", Some("ghe.example.com")).is_err());
        assert!(t("/srv/git/o/n.git", None)
            .unwrap_err()
            .contains("local path"));
        assert!(t("/srv/git/o/n.git", Some("github.com")).is_err());
        assert_eq!(status_target(None, None), Err("no origin remote".into()));
    }

    #[test]
    fn status_failure_only_no_commit_found_is_not_on_github() {
        let sha = "0123456789abcdef";
        let m = status_failure(sha, "gh: No commit found for SHA: 0123456 (HTTP 422)\n");
        assert_eq!(
            m,
            "0123456 is not on GitHub yet; run `local-ci status` after pushing"
        );
        assert_eq!(
            status_failure(sha, "{\"message\":\"No commit found for SHA\"}"),
            m
        );
        let other = status_failure(sha, "gh: Validation Failed (HTTP 422)\nmore");
        assert_eq!(other, "gh api failed: gh: Validation Failed (HTTP 422)");
        assert_eq!(
            status_failure(sha, "HTTP 500 body mentions 422 in passing"),
            "gh api failed: HTTP 500 body mentions 422 in passing"
        );
    }

    use super::*;

    fn finished_run(dir: &Path, name: &str) -> PathBuf {
        let p = dir.join(name);
        std::fs::create_dir_all(p.join("job")).unwrap();
        std::fs::write(p.join("result.json"), "{}").unwrap();
        p
    }

    fn set_age(p: &Path, secs: u64) {
        std::fs::File::open(p)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(secs))
            .unwrap();
    }

    #[test]
    fn only_the_last_run_of_each_worktree_is_kept() {
        let t = tempfile::tempdir().unwrap();
        let all = t.path().join("runs");
        let wt = t.path().join("wt-a");
        std::fs::create_dir_all(&wt).unwrap();
        let mine = all.join("wt-a-0000aaaa");
        let old = finished_run(&mine, "100-abcdef0");
        // a run of the same worktree that finished first but started later
        let later = finished_run(&mine, "200-abcdef0");
        let last = finished_run(&mine, "150-abcdef0");
        std::fs::write(mine.join("last"), last.to_string_lossy().as_bytes()).unwrap();
        // one still going on, and one a killed run left a day ago
        let going = mine.join("300-abcdef0");
        std::fs::create_dir_all(&going).unwrap();
        let killed = mine.join("50-abcdef0");
        std::fs::create_dir_all(&killed).unwrap();
        set_age(&killed, UNFINISHED_SECS + 60);

        prune_runs(&all, &mine, &wt, std::time::SystemTime::now());

        assert!(last.exists() && going.exists());
        assert!(!old.exists() && !later.exists() && !killed.exists());
        assert_eq!(
            std::fs::read_to_string(mine.join("root")).unwrap(),
            wt.to_string_lossy()
        );
    }

    #[test]
    fn the_runs_of_a_worktree_that_is_gone_are_dropped() {
        let t = tempfile::tempdir().unwrap();
        let all = t.path().join("runs");
        let wt = t.path().join("here");
        std::fs::create_dir_all(&wt).unwrap();
        let mine = all.join("here-0000aaaa");
        finished_run(&mine, "100-abcdef0");
        // recorded, and its worktree is gone
        let gone = all.join("gone-0000bbbb");
        finished_run(&gone, "100-abcdef0");
        std::fs::write(
            gone.join("root"),
            t.path().join("gone").to_string_lossy().as_bytes(),
        )
        .unwrap();
        // recorded, and its worktree is there: keeps its newest run
        let other_wt = t.path().join("other");
        std::fs::create_dir_all(&other_wt).unwrap();
        let other = all.join("other-0000cccc");
        let o1 = finished_run(&other, "100-abcdef0");
        let o2 = finished_run(&other, "200-abcdef0");
        std::fs::write(other.join("root"), other_wt.to_string_lossy().as_bytes()).unwrap();
        // by an earlier version: one unused for a week, one in use
        let stale = all.join("stale-0000dddd");
        finished_run(&stale, "100-abcdef0");
        std::fs::write(stale.join("last"), "x").unwrap();
        set_age(&stale.join("last"), UNRECORDED_SECS + 60);
        set_age(&stale, UNRECORDED_SECS + 60);
        let fresh = all.join("fresh-0000eeee");
        finished_run(&fresh, "100-abcdef0");
        // what is not a directory is not touched
        std::fs::write(all.join("notes.txt"), "x").unwrap();

        prune_runs(&all, &mine, &wt, std::time::SystemTime::now());

        assert!(mine.exists() && !gone.exists() && !stale.exists());
        assert!(!o1.exists() && o2.exists());
        assert!(fresh.join("100-abcdef0").exists());
        assert!(all.join("notes.txt").exists());
    }

    #[test]
    fn two_runs_of_one_commit_in_one_second_get_directories_of_their_own() {
        let t = tempfile::tempdir().unwrap();
        let runs = t.path().join("runs");
        let a = claim_run_dir(&runs, 100, "abcdef0").unwrap();
        let b = claim_run_dir(&runs, 100, "abcdef0").unwrap();
        let c = claim_run_dir(&runs, 100, "abcdef0").unwrap();
        let d = claim_run_dir(&runs, 101, "abcdef0").unwrap();
        assert_eq!(a, runs.join("100-abcdef0"));
        assert_eq!(b, runs.join("100-abcdef0-1"));
        assert_eq!(c, runs.join("100-abcdef0-2"));
        assert_eq!(d, runs.join("101-abcdef0"));
        // they come in the order they were made
        let mut sorted = vec![c.clone(), b.clone(), a.clone()];
        sorted.sort();
        assert_eq!(sorted, [a, b, c]);
    }
}
