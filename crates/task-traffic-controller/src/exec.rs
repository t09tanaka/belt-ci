//! The admission path: plan a command from config and history, queue it in
//! the ledger, wait to be admitted, run it, measure it and record the run.
//!
//! Nothing here exits the process, prints, or reads the environment or the
//! working directory: those come in through [`Context`], [`Opts`] and
//! [`Hooks`], and how a run ended comes back as a [`Gated`] for the caller
//! (the CLI) to turn into an exit code or a re-raised signal.

use crate::admit::{self, Reason, State};
use crate::config::Config;
use crate::display::{fmt_bytes, fmt_duration};
use crate::error::Result;
use crate::eta;
use crate::gitctx;
use crate::history::{self, Record};
use crate::key::{self, CommandKey};
use crate::ledger::Entry;
use crate::ledger::Ledger;
use crate::managed::{self, OwnerGuard, Ran, TryAdmit, Waiting};
use crate::runner::{self, Exit};
use crate::weight::{self, Measurement};
use crate::{lock, Context};
use std::io::Read;
use std::path::PathBuf;
use std::time::Duration;

pub const POLL_INTERVAL: Duration = Duration::from_millis(500);

/// What to run and how it should be queued.
#[derive(Debug, Clone, Default)]
pub struct Opts {
    pub weight: Option<u32>,
    pub front: bool,
    pub key: Option<String>,
    /// A human-readable name for the run, shown instead of the command line.
    /// Not part of the history key.
    pub label: Option<String>,
    /// The live running entry this command was started from (see
    /// [`nested_lease_is_live`]): it is queued as that entry's child.
    /// `None` for a top-level command.
    pub parent: Option<String>,
    pub argv: Vec<String>,
    /// Directory the command runs in; also what the history key is derived
    /// from.
    pub cwd: PathBuf,
    /// The repository the history key is derived from instead of the one
    /// `cwd` is in (the subdirectory is still `cwd`'s within its worktree):
    /// for a checkout that is a repository of its own but shares another's
    /// history, as [`command_key_in`] says. `None`: `cwd`'s.
    pub key_repo: Option<String>,
    /// The child's whole environment. `Some` clears the inherited one and
    /// starts from this map (the reserved `TASK_TRAFFIC_CONTROLLER_*`
    /// variables are still added on top); `None` inherits ours. Not part of
    /// the history key. When `Some`, nothing of the parent's environment is
    /// inherited, `PATH` included: the caller passes every value it needs
    /// (without `PATH`, the executable lookup falls back to the OS default).
    pub env: Option<std::collections::BTreeMap<String, String>>,
    /// `Some`: the child's stdout and stderr are appended to this file
    /// (created if missing) and its stdin is `/dev/null`. `None`: all three
    /// are inherited. The caller owns the file: nothing here truncates,
    /// rotates or removes it, so its size and lifetime are the caller's to
    /// bound.
    pub stdout_log: Option<PathBuf>,
}

/// The history key for `argv` run from `cwd`, as `exec` and `history`
/// both derive it.
pub fn command_key(
    ctx: &Context,
    cwd: &std::path::Path,
    key_override: Option<&str>,
    argv: &[String],
) -> Result<CommandKey> {
    let repo = gitctx::main_worktree(cwd);
    let subdir = if repo.is_some() {
        gitctx::subdir(cwd)
    } else {
        String::new()
    };
    command_key_in(ctx, repo.as_deref(), &subdir, key_override, argv)
}

/// The history key for `argv` run in `subdir` of the repository `repo` (the
/// main worktree's path, as [`command_key`] derives it from a directory):
/// for a caller whose command runs in a checkout that is not a linked
/// worktree of that repository but shares its history.
pub fn command_key_in(
    ctx: &Context,
    repo: Option<&str>,
    subdir: &str,
    key_override: Option<&str>,
    argv: &[String],
) -> Result<CommandKey> {
    if let Some(k) = key_override {
        return Ok(key::make_override_key(repo, subdir, k, argv));
    }
    let roots = &ctx.tmp_roots;
    let head = key::temp_script(argv, roots).and_then(read_head);
    let normalized = key::normalize(argv, roots, head.as_deref());
    Ok(key::make_key(repo, subdir, argv, normalized))
}

/// The first `SCRIPT_HEAD_BYTES` of a file, or `None` when unreadable.
fn read_head(path: &str) -> Option<String> {
    let mut buf = Vec::new();
    std::fs::File::open(path)
        .ok()?
        .take(key::SCRIPT_HEAD_BYTES as u64)
        .read_to_end(&mut buf)
        .ok()?;
    Some(String::from_utf8_lossy(&buf).into_owned())
}

/// True when `id` (the `TASK_TRAFFIC_CONTROLLER_LEASE` of the calling environment) names a
/// live running entry, i.e. we are already inside a gated command.
pub fn nested_lease_is_live(ctx: &Context, id: &str) -> Result<bool> {
    let ledger = lock::load_reaped(ctx)?;
    Ok(ledger
        .find(id)
        .map(|e| e.state == State::Running && lock::lease_is_held(ctx, id))
        .unwrap_or(false))
}

/// The id a caller running inside a gated command should run under, if its
/// environment shows it is nested: the live running lease it names
/// (`TASK_TRAFFIC_CONTROLLER_LEASE`), or a managed run of this state directory whose child
/// has started (`TASK_TRAFFIC_CONTROLLER_MANAGED_ID` and `TASK_TRAFFIC_CONTROLLER_MANAGED_SCOPE`) and the
/// caller is inside it (its process group, or below its child or a recorded
/// descendant). The second needs no lease: when the supervisor died the tree
/// it left is still the run's, and gating its own sub-commands would wait
/// for a budget that tree itself holds. The environment alone is not
/// enough, since whatever the run started inherits it.
pub fn nested_run_id(
    ctx: &Context,
    lease: Option<&str>,
    managed_id: Option<&str>,
    managed_scope: Option<&str>,
) -> Result<Option<String>> {
    if let Some(lease) = lease {
        if nested_lease_is_live(ctx, lease)? {
            return Ok(Some(lease.to_string()));
        }
    }
    if let (Some(id), Some(scope)) = (managed_id, managed_scope) {
        if scope == crate::marker::scope(ctx.paths.state_dir()) && inside_started_run(ctx, id) {
            return Ok(Some(id.to_string()));
        }
    }
    Ok(None)
}

/// What `exec` does when it is called from inside a gated command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NestedMode {
    /// Queue against the same budget as a child of the outer entry (the
    /// default).
    #[default]
    Admit,
    /// Run at once under the outer entry, with no entry of its own: what
    /// every nested `exec` did before 0.9.
    Inherit,
}

impl NestedMode {
    /// `admit` or `inherit`, as `--nested` and `TASK_TRAFFIC_CONTROLLER_NESTED`
    /// spell them.
    pub fn parse(s: &str) -> Option<NestedMode> {
        match s {
            "admit" => Some(NestedMode::Admit),
            "inherit" => Some(NestedMode::Inherit),
            _ => None,
        }
    }
}

/// Where a new `exec` stands relative to the gated command it was called
/// from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Nesting {
    /// Not inside a gated command (or inside one whose lease is stale):
    /// gated as a top-level command.
    Top,
    /// Inside the live running entry with this id: gated as its child
    /// ([`Opts::parent`]).
    Child(String),
    /// Runs at once under the entry with this id, ungated.
    Inherit(String),
}

/// Decide [`Nesting`] from the caller's environment (see
/// [`nested_run_id`] for the three values). With [`NestedMode::Admit`] a
/// live lease makes the caller a child of that entry. A managed run whose
/// supervisor is gone has no live lease, so nothing would notice its
/// nested entries finishing in its place; a caller inside one still runs
/// under it ungated, as with [`NestedMode::Inherit`].
pub fn nesting(
    ctx: &Context,
    mode: NestedMode,
    lease: Option<&str>,
    managed_id: Option<&str>,
    managed_scope: Option<&str>,
) -> Result<Nesting> {
    let lease = match (mode, lease) {
        (NestedMode::Admit, Some(lease)) => {
            if nested_lease_is_live(ctx, lease)? {
                return Ok(Nesting::Child(lease.to_string()));
            }
            // Stale: only the managed pair can still place the caller.
            None
        }
        (_, lease) => lease,
    };
    Ok(
        match nested_run_id(ctx, lease, managed_id, managed_scope)? {
            Some(id) => Nesting::Inherit(id),
            None => Nesting::Top,
        },
    )
}

/// Is the calling process inside the managed run `id`: the ledger holds it,
/// its sidecar is at `ChildStarted`, and the caller is in the run's process
/// group or below its child or a recorded descendant? The environment
/// pair alone is not enough: anything the run started inherits it, a
/// long-lived server or daemon included.
fn inside_started_run(ctx: &Context, id: &str) -> bool {
    // A plain read: saves are atomic renames, and a stale copy can only
    // skip the gate for a run that did start.
    let in_ledger = crate::ledger::Ledger::load(&ctx.paths.ledger_file())
        .map(|l| l.find(id).is_some())
        .unwrap_or(false);
    if !in_ledger {
        return false;
    }
    let crate::managed::Loaded::Ok(sc) = crate::managed::load_sidecar(ctx, id) else {
        return false;
    };
    if sc.phase != crate::receipt::Phase::ChildStarted {
        return false;
    }
    let child = sc.child.as_ref().map(|c| crate::marker::ProcRef {
        pid: c.pid,
        start_time: c.start_time,
    });
    let table = crate::process::TableReader::new().read();
    let my_pgid = Some(unsafe { libc::getpgrp() });
    crate::lineage::inside_run(
        &table,
        std::process::id(),
        my_pgid,
        sc.child.as_ref().and_then(|c| c.pgid),
        child,
        &sc.descendants,
    )
}

/// How a gated run ended.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Gated {
    /// The command ran; this is how it exited (a signal death of the
    /// *child* is `Exit::Signal`, for the caller to mirror).
    Finished(Exit),
    /// Stopped before the command started, by this signal (or SIGTERM for
    /// the `cancelled` hook). The ledger entry is already removed; the
    /// caller dies as the signal says, `128 + signal` being the shell code.
    Interrupted(i32),
}

/// Callbacks into the caller of [`run_gated`].
pub struct Hooks<'a> {
    /// Polled while waiting; true cancels the run (as SIGTERM would). Also
    /// asked after the command, before and between the items of the
    /// retention sweep: true means no sweep, or ends it.
    pub cancelled: &'a dyn Fn() -> bool,
    /// Receives each "waiting ..." progress line.
    pub progress: &'a dyn Fn(&str),
    /// Whether progress goes to a terminal (changes the line cadence).
    pub progress_tty: bool,
}

impl Hooks<'_> {
    /// Never cancelled, no progress output.
    pub fn quiet() -> Hooks<'static> {
        Hooks {
            cancelled: &|| false,
            progress: &|_| {},
            progress_tty: false,
        }
    }
}

/// A fresh lease / job id.
pub fn new_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// Everything derived from config and history before an entry is
/// registered.
pub struct Plan {
    pub key: crate::key::CommandKey,
    pub weight: u32,
    pub predicted_rss: u64,
    pub expected_secs: Option<f64>,
    /// Its history is short enough for the short lane (see
    /// `history::short_lane_eligible`).
    pub short_lane_ok: bool,
}

pub fn plan(ctx: &Context, cfg: &Config, opts: &Opts) -> Result<Plan> {
    let key = match &opts.key_repo {
        Some(repo) => command_key_in(
            ctx,
            Some(repo),
            &gitctx::subdir(&opts.cwd),
            opts.key.as_deref(),
            &opts.argv,
        )?,
        None => command_key(ctx, &opts.cwd, opts.key.as_deref(), &opts.argv)?,
    };
    let recs = history::for_key(ctx.paths.history_file(), &key.hash)?;
    let records: Vec<Measurement> = recs.iter().map(Record::measurement).collect();
    // An explicit `--key` names the history, not the work: classify the
    // command itself.
    let kind_of = if opts.key.is_some() {
        &key.argv
    } else {
        &key.key_argv
    };
    let hint = cfg.hint_for_key(&key.argv, kind_of);
    let (weight, _source) =
        weight::derive_weight(opts.weight, hint, &records, cfg.default_weight, cfg.budget);
    Ok(Plan {
        key,
        weight,
        predicted_rss: weight::predicted_rss(&records),
        expected_secs: history::expected_duration(&recs),
        short_lane_ok: history::short_lane_eligible(&recs, cfg.short_lane_max_secs as f64),
    })
}

/// Ledger entries with elapsed time and learned wall time, for estimates.
pub fn timed_queue(ctx: &Context, ledger: &Ledger) -> Vec<eta::Timed> {
    let now = ctx.clock.now();
    ledger
        .queue_at(now)
        .into_iter()
        .zip(&ledger.entries)
        .map(|(entry, e)| eta::Timed {
            entry,
            elapsed_secs: e
                .started_at
                .map(|s| (now - s).num_milliseconds().max(0) as f64 / 1000.0)
                .unwrap_or(0.0),
        })
        .collect()
}

/// "start in ~0:10, done by ~1:30" (with a trailing `?` when rough).
pub fn fmt_estimate(e: &eta::Estimate) -> String {
    let q = if e.rough { "?" } else { "" };
    if e.start_in <= 0.0 {
        format!(
            "done in ~{}{q}",
            fmt_duration(Duration::from_secs_f64(e.finish_in))
        )
    } else {
        format!(
            "start in ~{}, done in ~{}{q}",
            fmt_duration(Duration::from_secs_f64(e.start_in)),
            fmt_duration(Duration::from_secs_f64(e.finish_in))
        )
    }
}

/// The admission path: register `id` as waiting, wait for admission, run,
/// measure, record history, and return how it ended.
///
/// A stop request while waiting (a signal reported by the context's
/// supervisor, or `hooks.cancelled`) removes the entry and returns
/// [`Gated::Interrupted`]; this function never exits the process.
pub fn run_gated(
    ctx: &Context,
    cfg: &Config,
    opts: &Opts,
    id: &str,
    hooks: &Hooks,
) -> Result<Gated> {
    run_gated_with(ctx, cfg, opts, id, hooks, &|_| {})
}

/// How a gated run is ending: what [`run_gated_with`] tells its caller
/// before the run's ledger entry and lease are released.
#[derive(Debug)]
pub enum Ending<'a> {
    /// The command ran and ended like this.
    Finished(Exit),
    /// Stopped by this signal before the command started.
    Interrupted(i32),
    /// The run failed with this error after it had taken its lease.
    Failed(&'a crate::error::Error),
}

/// [`run_gated`], calling `ending` once, as soon as it is known how the run
/// ends and *before* its ledger entry and lease are released. Whoever
/// records the outcome somewhere else does it there, so
/// that an observer never finds the run gone from the ledger, its lease
/// free, and no outcome: that would look like a run that died.
///
/// The entry keeps its budget while `ending` runs, so it must be short.
/// Nothing is released earlier than without it. `ending` is not called when
/// the run fails before it has taken its lease.
///
/// After a run that finished by itself, the retention sweep runs when it
/// is due ([`crate::retention::sweep_if_due`]): the command is over and its
/// entry released, so it delays nobody's start. Not after a command that a
/// signal ended, and not when a stop is waiting
/// ([`crate::Supervisor::stop_pending`]) or `hooks.cancelled` says so; a
/// stop that arrives during the sweep ends it at its next item. No signal
/// is taken from the supervisor for this: whatever
/// [`crate::Supervisor::take_pending`] holds when the run is over is still
/// there for the caller. Each step that failed is passed to
/// `hooks.progress` as a `<program>: cleanup: ...` line ([`Context::program`]), and
/// nothing the sweep does, a panic included, changes what is returned.
pub fn run_gated_with(
    ctx: &Context,
    cfg: &Config,
    opts: &Opts,
    id: &str,
    hooks: &Hooks,
    ending: &dyn Fn(&Ending),
) -> Result<Gated> {
    let plan = plan(ctx, cfg, opts)?;
    // The lease is taken before the ledger entry so the entry is never
    // observed without a held lease.
    let guard = OwnerGuard::new(lock::take_lease(ctx, id)?, id, false);
    let told = std::cell::Cell::new(false);
    let tell = |e: Ending| {
        if !told.replace(true) {
            ending(&e)
        }
    };
    let out = gated(ctx, cfg, opts, id, hooks, plan, &guard, &tell);
    if let Err(e) = &out {
        tell(Ending::Failed(e));
    }
    drop(guard);
    let (exit, record) = match out? {
        Gate::Interrupted(sig) => return Ok(Gated::Interrupted(sig)),
        Gate::Finished(exit, record) => (exit, record),
    };
    let _ = managed::append_record(ctx, &record);
    // Not after a command that was stopped: whoever stopped it wants this
    // process gone, not tidying up.
    if !matches!(exit, Exit::Signal(_)) {
        crate::retention::after_command(
            ctx,
            &crate::retention::Keep::of(cfg),
            hooks.cancelled,
            hooks.progress,
        );
    }
    Ok(Gated::Finished(exit))
}

enum Gate {
    Interrupted(i32),
    Finished(Exit, Box<Record>),
}

#[allow(clippy::too_many_arguments)]
fn gated(
    ctx: &Context,
    cfg: &Config,
    opts: &Opts,
    id: &str,
    hooks: &Hooks,
    plan: Plan,
    guard: &OwnerGuard,
    tell: &dyn Fn(Ending),
) -> Result<Gate> {
    let limits = cfg.limits();

    // Register as waiting. A busy ledger lock (a saturated machine can
    // stall its holder for seconds) is retried rather than failing a
    // command that may have queued for minutes.
    ctx.supervisor.waiting();
    let mut stop = || stop_requested(ctx, id, hooks, tell);
    if let managed::Pushed::Interrupted(sig) =
        managed::push_entry(ctx, id, opts, &plan, None, Some(&mut stop))?
    {
        return Ok(Gate::Interrupted(sig));
    }

    let enqueued = ctx.clock.monotonic();
    let waited = || ctx.clock.monotonic().saturating_sub(enqueued);
    let mut last_progress: Option<(Duration, Topic)> = None;
    let cadence = Cadence {
        tty: hooks.progress_tty,
        every: Duration::from_secs(cfg.progress_interval_secs.max(1)),
        every_non_tty: Duration::from_secs(cfg.progress_interval_secs_non_tty.max(1)),
    };
    loop {
        if let Some(sig) = stop_requested(ctx, id, hooks, tell) {
            return Ok(Gate::Interrupted(sig));
        }
        // The command that asked for this one has ended (stopped, most
        // likely): nobody is left to want it, so it is not started as a
        // top-level command after all.
        if opts.parent.as_deref().is_some_and(|p| !in_ledger(ctx, p)) {
            (hooks.progress)(&format!(
                "{}: the command this was started from has ended; not starting",
                ctx.program
            ));
            tell(Ending::Interrupted(libc::SIGTERM));
            remove_entry(ctx, id);
            return Ok(Gate::Interrupted(libc::SIGTERM));
        }
        // The estimate and the holders only go into a progress line, so
        // they are worked out only when one is due (the estimate is cubic
        // in the queue; this loop asks every `POLL_INTERVAL`).
        let Waiting { reason, queue, .. } = match managed::try_admit_lean(
            ctx,
            limits,
            id,
            waited().as_secs_f64(),
            opts.parent.as_deref(),
        )? {
            TryAdmit::Admitted => break,
            TryAdmit::LockBusy => continue,
            TryAdmit::Wait(w) => *w,
        };
        let topic = topic_of(&reason);
        let last = last_progress.map(|(t, last)| (ctx.clock.monotonic().saturating_sub(t), last));
        if cadence.due(last, topic) {
            let (est, holders) = managed::wait_details(ctx, limits, id);
            let running = queue.iter().filter(|e| e.state == State::Running).count();
            let used = match &reason {
                Reason::Budget { used, .. } => *used,
                _ => admit::used_budget(&queue),
            };
            (hooks.progress)(&format!(
                "{}: waiting {} ({}) — running {running} ({used}/{} used){}{}{}",
                ctx.program,
                fmt_duration(waited()),
                describe(&reason),
                limits.budget,
                match &reason {
                    Reason::NotHead { ahead } | Reason::Reserved { ahead }
                        if *ahead != usize::MAX =>
                        format!(", ahead of you {ahead}"),
                    _ => String::new(),
                },
                est.map(|e| format!(", {}", fmt_estimate(&e)))
                    .unwrap_or_default(),
                match &reason {
                    Reason::Budget { .. } | Reason::Reserved { .. } if !holders.is_empty() =>
                        format!("; held by {holders}"),
                    _ => String::new(),
                }
            ));
            last_progress = Some((ctx.clock.monotonic(), topic));
        }
        ctx.clock.sleep(POLL_INTERVAL);
    }

    // A signal that arrived between the last check and admission must not
    // be lost: the child would otherwise start un-cancelled.
    let sig = ctx.supervisor.take_pending();
    if sig != 0 || (hooks.cancelled)() {
        let sig = if sig != 0 { sig } else { libc::SIGTERM };
        tell(Ending::Interrupted(sig));
        remove_entry(ctx, id);
        return Ok(Gate::Interrupted(sig));
    }
    let ran = match managed::run_plain_command(ctx, guard, opts, limits) {
        // A signal landed after the last check above but before the command
        // existed: it never starts. Same path as an interruption while
        // waiting.
        Ok(runner::Launch::Interrupted(sig)) => {
            tell(Ending::Interrupted(sig));
            remove_entry(ctx, id);
            return Ok(Gate::Interrupted(sig));
        }
        Ok(runner::Launch::Ran(r)) => Ok(r),
        Err(e) => Err(e),
    };
    let cpu_secs = ran.as_ref().map_or(0.0, |r| r.outcome.cpu_secs);
    match &ran {
        Ok(r) => tell(Ending::Finished(r.outcome.exit)),
        Err(e) => tell(Ending::Failed(e)),
    }
    let entry = settle_entry(ctx, id, opts.parent.as_deref(), cpu_secs);
    let Ran {
        outcome: out,
        started_at,
        contended,
    } = ran?;
    let key = plan.key;
    Ok(Gate::Finished(
        out.exit,
        Box::new(Record {
            key: key.hash,
            repo: key.repo,
            subdir: key.subdir,
            key_argv: if key.key_argv == key.argv || opts.key.is_some() {
                String::new()
            } else {
                key.key_argv
            },
            argv: key.argv,
            started_at,
            wall_secs: out.wall_secs,
            // Less what its nested entries used: they recorded that
            // themselves, and this command only waited for them.
            cpu_secs: own_cpu_secs(out.cpu_secs, entry.map_or(0.0, |e| e.nested_cpu_secs)),
            max_rss_bytes: out.own_max_rss_bytes.unwrap_or(out.max_rss_bytes),
            exit_code: out.exit.code(),
            weight_used: plan.weight,
            contended,
            measurement_id: None,
            extra: Default::default(),
        }),
    ))
}

/// The signal that stopped a run while it waited (SIGTERM for a
/// cancellation), after removing its entry; `None` to carry on.
fn stop_requested(ctx: &Context, id: &str, hooks: &Hooks, tell: &dyn Fn(Ending)) -> Option<i32> {
    let sig = ctx.supervisor.take_pending();
    let sig = if sig != 0 {
        sig
    } else if (hooks.cancelled)() {
        libc::SIGTERM
    } else {
        return None;
    };
    tell(Ending::Interrupted(sig));
    remove_entry(ctx, id);
    Some(sig)
}

pub(crate) fn remove_entry(ctx: &Context, id: &str) {
    settle_entry(ctx, id, None, 0.0);
}

/// Remove the entry `id` and its lease file (the caller holds the lease, so
/// the file goes while it is locked), adding the `cpu_secs` its command
/// used to what its `parent` (if that is still there) has seen its nested
/// entries use. Returns the entry as it was, when the ledger could be
/// read.
fn settle_entry(ctx: &Context, id: &str, parent: Option<&str>, cpu_secs: f64) -> Option<Entry> {
    let mut removed = None;
    if let Ok(_guard) = lock::ledger(ctx) {
        if let Ok(mut ledger) = Ledger::load(&ctx.paths.ledger_file()) {
            removed = settle(&mut ledger, id, parent, cpu_secs);
            let _ = ledger.save(&ctx.paths.ledger_file());
        }
    }
    let _ = std::fs::remove_file(ctx.paths.lease_file(id));
    removed
}

fn settle(ledger: &mut Ledger, id: &str, parent: Option<&str>, cpu_secs: f64) -> Option<Entry> {
    if let Some(p) = parent.and_then(|p| ledger.find_mut(p)) {
        p.nested_cpu_secs += cpu_secs;
    }
    let removed = ledger.find(id).cloned();
    ledger.remove(id);
    removed
}

/// The CPU time a command used itself: what was measured for its whole
/// tree less what its nested entries reported, never below zero (the two
/// are measured separately).
pub fn own_cpu_secs(total: f64, nested: f64) -> f64 {
    (total - nested).max(0.0)
}

/// Whether the ledger holds the entry `id`. A plain read (saves are atomic
/// renames); an unreadable ledger counts as holding it.
fn in_ledger(ctx: &Context, id: &str) -> bool {
    Ledger::load(&ctx.paths.ledger_file())
        .map(|l| l.find(id).is_some())
        .unwrap_or(true)
}

/// How many running entries a waiting line names.
const HOLDERS_SHOWN: usize = 3;

/// The running entries that hold the budget, biggest first, as
/// `48211 w2 idle 52:10 api: make api, ...` (empty when nothing runs).
pub(crate) fn holders(ctx: &Context, ledger: &Ledger) -> String {
    let now = ctx.clock.now();
    let mut running: Vec<_> = ledger
        .queue_at(now)
        .into_iter()
        .zip(&ledger.entries)
        .filter(|(q, _)| q.state == State::Running)
        .collect();
    running.sort_by_key(|(q, e)| (std::cmp::Reverse(admit::charged(q)), e.started_at));
    let mut parts: Vec<String> = running
        .iter()
        .take(HOLDERS_SHOWN)
        .map(|(_, e)| crate::display::holder(e, now, 40))
        .collect();
    if running.len() > HOLDERS_SHOWN {
        parts.push(format!("+{} more", running.len() - HOLDERS_SHOWN));
    }
    parts.join(", ")
}

/// What a progress line is about: the kind of wait and, behind others in
/// the queue, how many are ahead. Amounts (memory, cpu %) are left out so
/// a fluctuating sample does not count as a change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Topic {
    Queue(usize),
    Reserved(usize),
    Budget,
    Memory,
    Cpu,
    Overload,
}

fn topic_of(reason: &Reason) -> Topic {
    match reason {
        Reason::NotHead { ahead } => Topic::Queue(*ahead),
        Reason::Reserved { ahead } => Topic::Reserved(*ahead),
        Reason::Budget { .. } => Topic::Budget,
        Reason::Memory { .. } => Topic::Memory,
        Reason::Cpu { .. } => Topic::Cpu,
        Reason::Overload { .. } => Topic::Overload,
    }
}

/// When to print the next progress line. On a terminal: every `every`.
/// Otherwise (a log file, an agent's tool result) the lines pile up, so
/// only when the topic changes, and every `every_non_tty` as a heartbeat.
#[derive(Debug, Clone, Copy)]
struct Cadence {
    tty: bool,
    every: Duration,
    every_non_tty: Duration,
}

impl Cadence {
    /// `last` is the time since the previous line and what it was about.
    fn due(&self, last: Option<(Duration, Topic)>, now: Topic) -> bool {
        let Some((since, topic)) = last else {
            return true;
        };
        if self.tty {
            since >= self.every
        } else {
            topic != now || since >= self.every_non_tty
        }
    }
}

pub fn describe(reason: &Reason) -> String {
    match reason {
        Reason::NotHead { .. } => "queue".into(),
        Reason::Reserved { .. } => {
            "queue; the entry ahead has waited long enough, nothing more passes it".into()
        }
        Reason::Budget { .. } => "budget".into(),
        Reason::Memory { available, need } => format!(
            "memory {} available, need {}",
            fmt_bytes(*available),
            fmt_bytes(*need)
        ),
        Reason::Cpu { busy, threshold } => format!(
            "cpu {:.0}% busy, threshold {:.0}%",
            busy * 100.0,
            threshold * 100.0
        ),
        Reason::Overload { load, limit } => {
            format!("overloaded: load {load:.0}, limit {limit:.0}; --front waits briefly")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_finished_nested_entry_leaves_its_cpu_time_with_its_parent() {
        let entry = |id: &str, parent: Option<&str>| Entry {
            id: id.into(),
            pid: 1,
            state: State::Running,
            front: false,
            weight: 1,
            predicted_rss: 0,
            expected_secs: None,
            repo: String::new(),
            subdir: String::new(),
            argv: id.into(),
            key: id.into(),
            seq: 1,
            enqueued_at: chrono::Utc::now(),
            started_at: None,
            using: None,
            backfilled: false,
            short_lane_ok: false,
            short_lane: false,
            label: None,
            worktree: None,
            branch: None,
            parent: parent.map(str::to_string),
            nested_cpu_secs: 0.0,
            extra: Default::default(),
        };
        let mut ledger = Ledger {
            entries: vec![
                entry("p", None),
                entry("c1", Some("p")),
                entry("c2", Some("p")),
                entry("orphan", Some("gone")),
            ],
            ..Ledger::default()
        };
        let cpu = |l: &Ledger| l.find("p").unwrap().nested_cpu_secs;
        assert_eq!(settle(&mut ledger, "c1", Some("p"), 4.0).unwrap().id, "c1");
        assert_eq!(settle(&mut ledger, "c2", Some("p"), 2.5).unwrap().id, "c2");
        assert_eq!(cpu(&ledger), 6.5);
        // A parent that is gone, or none: only the entry is removed.
        assert!(settle(&mut ledger, "orphan", Some("gone"), 9.0).is_some());
        assert_eq!(cpu(&ledger), 6.5);
        // The parent hands back what it was told, for its own record.
        let p = settle(&mut ledger, "p", None, 7.0).unwrap();
        assert_eq!(p.nested_cpu_secs, 6.5);
        assert!(ledger.entries.is_empty());
        assert!(settle(&mut ledger, "p", None, 1.0).is_none());

        assert_eq!(own_cpu_secs(7.0, 6.5), 0.5);
        assert_eq!(own_cpu_secs(7.0, 0.0), 7.0);
        // Measured separately: never below zero.
        assert_eq!(own_cpu_secs(6.0, 6.5), 0.0);
    }

    mod with_context {
        use super::*;
        use crate::context::{Clock, FakeClock, FixedLive};
        use crate::history;
        use crate::Paths;
        use std::cell::Cell;
        use std::sync::Arc;

        fn ctx_in(dir: &std::path::Path) -> (Context, Arc<FakeClock>) {
            let clock = Arc::new(FakeClock::new(chrono::Utc::now()));
            let ctx = Context::new(Paths::new(dir.join("state"), dir.join("config.toml")))
                .with_clock(clock.clone())
                .with_live(Arc::new(FixedLive(None)));
            (ctx, clock)
        }

        /// Hooks that give up after `n` polls, so a run that wrongly keeps
        /// waiting (under a mutated admission rule, say) fails instead of
        /// hanging.
        fn bounded<'a>(n: u32, polls: &'a Cell<u32>) -> impl Fn() -> bool + 'a {
            move || {
                polls.set(polls.get() + 1);
                polls.get() > n
            }
        }

        fn opts(dir: &std::path::Path, argv: &[&str]) -> Opts {
            Opts {
                weight: None,
                front: false,
                key: None,
                argv: argv.iter().map(|s| s.to_string()).collect(),
                cwd: dir.to_path_buf(),
                ..Opts::default()
            }
        }

        /// A checkout that is a repository of its own keys its history to
        /// the repository it names in `key_repo`, with its own
        /// subdirectory: the same key as a linked worktree of that
        /// repository, with and without an explicit key.
        #[test]
        fn a_key_repo_keys_a_checkout_like_a_linked_worktree_of_it() {
            let dir = tempfile::tempdir().unwrap();
            let (ctx, _clock) = ctx_in(dir.path());
            let git = |cwd: &std::path::Path, args: &[&str]| {
                let ok = std::process::Command::new("git")
                    .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
                    .args(args)
                    .current_dir(cwd)
                    .status()
                    .unwrap()
                    .success();
                assert!(ok, "git {args:?}");
            };
            let main = dir.path().join("main");
            std::fs::create_dir(&main).unwrap();
            git(&main, &["init", "-q", "-b", "trunk"]);
            std::fs::create_dir(main.join("api")).unwrap();
            std::fs::write(main.join("api/f"), "f").unwrap();
            git(&main, &["add", "."]);
            git(&main, &["commit", "-q", "-m", "init"]);
            let linked = dir.path().join("linked");
            git(
                &main,
                &[
                    "worktree",
                    "add",
                    "-q",
                    "--detach",
                    linked.to_str().unwrap(),
                ],
            );
            let own = dir.path().join("own");
            git(dir.path(), &["clone", "-q", main.to_str().unwrap(), "own"]);
            let repo = gitctx::main_worktree(&linked).unwrap();
            assert_ne!(gitctx::main_worktree(&own.join("api")), Some(repo.clone()));
            for key in [None, Some("k")] {
                let as_linked = |cwd: &std::path::Path| {
                    let o = Opts {
                        key: key.map(str::to_string),
                        ..opts(cwd, &["make", "test"])
                    };
                    plan(&ctx, &Config::default(), &o).unwrap().key
                };
                let want = as_linked(&linked.join("api"));
                let o = Opts {
                    key: key.map(str::to_string),
                    key_repo: Some(repo.clone()),
                    ..opts(&own.join("api"), &["make", "test"])
                };
                let got = plan(&ctx, &Config::default(), &o).unwrap().key;
                assert_eq!(got.hash, want.hash, "{key:?}");
                assert_eq!(got.subdir, "api");
                assert_ne!(as_linked(&own.join("api")).hash, want.hash, "{key:?}");
                assert_eq!(
                    command_key_in(&ctx, Some(&repo), "api", key, &o.argv)
                        .unwrap()
                        .hash,
                    want.hash
                );
            }
        }

        /// The caller hears how the run ends while the entry is still in
        /// the ledger and the lease still held, so whatever it records
        /// there exists before anybody can find the run gone.
        #[test]
        fn the_ending_is_told_before_the_entry_and_the_lease_are_released() {
            let dir = tempfile::tempdir().unwrap();
            let (ctx, _clock) = ctx_in(dir.path());
            let seen = Cell::new(0);
            let registered = |id: &str| {
                Ledger::load(&ctx.paths.ledger_file())
                    .unwrap()
                    .find(id)
                    .is_some()
            };
            let ending = |e: &Ending| {
                seen.set(seen.get() + 1);
                assert!(matches!(e, Ending::Finished(Exit::Code(3))), "{e:?}");
                assert!(registered("r"));
                assert!(lock::lease_is_held(&ctx, "r"));
                // Not recorded yet either: the record follows the release.
                assert!(history::read_all(ctx.paths.history_file())
                    .unwrap()
                    .is_empty());
            };
            let got = run_gated_with(
                &ctx,
                &Config::default(),
                &opts(dir.path(), &["sh", "-c", "exit 3"]),
                "r",
                &Hooks::quiet(),
                &ending,
            )
            .unwrap();
            assert!(matches!(got, Gated::Finished(Exit::Code(3))));
            assert_eq!(seen.get(), 1);
            assert!(!registered("r"));
            assert!(!lock::lease_is_held(&ctx, "r"));
            assert!(!ctx.paths.lease_file("r").exists());

            // Cancelled while waiting: told once, as a SIGTERM, with the
            // lease still held.
            let seen = Cell::new(0);
            let ending = |e: &Ending| {
                seen.set(seen.get() + 1);
                assert!(matches!(e, Ending::Interrupted(libc::SIGTERM)), "{e:?}");
                assert!(lock::lease_is_held(&ctx, "c"));
            };
            let hooks = Hooks {
                cancelled: &|| true,
                progress: &|_| {},
                progress_tty: false,
            };
            let got = run_gated_with(
                &ctx,
                &Config::default(),
                &opts(dir.path(), &["true"]),
                "c",
                &hooks,
                &ending,
            )
            .unwrap();
            assert!(matches!(got, Gated::Interrupted(libc::SIGTERM)));
            assert_eq!(seen.get(), 1);
            assert!(!registered("c"));
        }

        #[test]
        fn a_run_uses_only_the_given_directories() {
            let dir = tempfile::tempdir().unwrap();
            let (ctx, _) = ctx_in(dir.path());
            let o = opts(dir.path(), &["sh", "-c", "exit 3"]);
            let polls = Cell::new(0);
            let cancelled = bounded(50, &polls);
            let hooks = Hooks {
                cancelled: &cancelled,
                progress: &|_| {},
                progress_tty: false,
            };
            let got = run_gated(&ctx, &Config::default(), &o, "run1", &hooks).unwrap();
            assert_eq!(got, Gated::Finished(Exit::Code(3)));
            let recs = history::read_all(ctx.paths.history_file()).unwrap();
            assert_eq!(recs.len(), 1);
            assert_eq!(recs[0].exit_code, 3);
            assert!(Ledger::load(&ctx.paths.ledger_file())
                .unwrap()
                .entries
                .is_empty());
            assert!(!ctx.paths.lease_file("run1").exists());
            assert!(ctx
                .paths
                .history_file()
                .starts_with(dir.path().join("state")));
        }

        /// Reports nothing until the command is about to start, then one
        /// SIGTERM: a signal that lands after the last check while waiting.
        #[derive(Default)]
        struct LandsAtStart {
            running: std::sync::atomic::AtomicBool,
            started: std::sync::atomic::AtomicBool,
        }

        impl crate::Supervisor for LandsAtStart {
            fn running(&self) {
                self.running
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            fn take_pending(&self) -> i32 {
                if self
                    .running
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
                {
                    libc::SIGTERM
                } else {
                    0
                }
            }
            fn child_started(&self, _pid: u32, _group: bool) {
                self.started
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }

        #[test]
        fn a_signal_between_the_last_wait_check_and_the_spawn_means_no_command() {
            let dir = tempfile::tempdir().unwrap();
            let (ctx, _) = ctx_in(dir.path());
            let sup = Arc::new(LandsAtStart::default());
            let ctx = ctx.with_supervisor(sup.clone());
            let proof = dir.path().join("ran");
            let o = opts(dir.path(), &["touch", proof.to_str().unwrap()]);
            let polls = Cell::new(0);
            let cancelled = bounded(50, &polls);
            let hooks = Hooks {
                cancelled: &cancelled,
                progress: &|_| {},
                progress_tty: false,
            };
            let got = run_gated(&ctx, &Config::default(), &o, "late", &hooks).unwrap();
            assert_eq!(got, Gated::Interrupted(libc::SIGTERM));
            assert!(!proof.exists(), "the command was started");
            assert!(!sup.started.load(std::sync::atomic::Ordering::SeqCst));
            assert!(Ledger::load(&ctx.paths.ledger_file())
                .unwrap()
                .entries
                .is_empty());
            assert!(!ctx.paths.lease_file("late").exists());
            assert!(history::read_all(ctx.paths.history_file())
                .unwrap_or_default()
                .is_empty());
        }

        #[test]
        fn a_cancelled_wait_removes_its_entry_and_advances_the_fake_clock() {
            let dir = tempfile::tempdir().unwrap();
            let (ctx, clock) = ctx_in(dir.path());
            let cfg = Config::default();
            // Someone else holds the whole budget.
            let _held = lock::take_lease(&ctx, "holder").unwrap();
            let mut ledger = Ledger::load(&ctx.paths.ledger_file()).unwrap();
            let seq = ledger.take_seq();
            ledger.entries.push(Entry {
                id: "holder".into(),
                pid: 1,
                state: State::Running,
                front: false,
                weight: cfg.budget,
                predicted_rss: 0,
                expected_secs: None,
                repo: String::new(),
                subdir: String::new(),
                argv: "sleep".into(),
                key: "k".into(),
                seq,
                enqueued_at: clock.now(),
                started_at: Some(clock.now()),
                using: None,
                backfilled: false,
                short_lane_ok: false,
                short_lane: false,
                label: None,
                worktree: None,
                branch: None,
                parent: None,
                nested_cpu_secs: 0.0,
                extra: Default::default(),
            });
            ledger.save(&ctx.paths.ledger_file()).unwrap();

            let polls = Cell::new(0);
            let cancelled = || {
                polls.set(polls.get() + 1);
                polls.get() > 4
            };
            let lines = std::cell::RefCell::new(Vec::new());
            let o = opts(dir.path(), &["true"]);
            let got = run_gated(
                &ctx,
                &cfg,
                &o,
                "waiter",
                &Hooks {
                    cancelled: &cancelled,
                    progress: &|l| lines.borrow_mut().push(l.to_string()),
                    progress_tty: true,
                },
            )
            .unwrap();
            assert_eq!(got, Gated::Interrupted(libc::SIGTERM));
            let left = Ledger::load(&ctx.paths.ledger_file()).unwrap();
            assert_eq!(left.entries.len(), 1);
            assert_eq!(left.entries[0].id, "holder");
            assert!(!ctx.paths.lease_file("waiter").exists());
            // Time advanced by sleeping, not by waiting.
            assert!(clock.monotonic() >= POLL_INTERVAL * 2);
            assert!(
                lines.borrow()[0].contains("waiting"),
                "{:?}",
                lines.borrow()
            );
        }

        /// A `--front` run on a machine whose load average is over the
        /// limit, with one weight of the budget held by a running entry:
        /// the lines it printed while waiting and how long it waited.
        fn front_beside_a_holder(load_avg: f64) -> (Gated, Vec<String>, Duration) {
            let dir = tempfile::tempdir().unwrap();
            let clock = Arc::new(FakeClock::new(chrono::Utc::now()));
            let ctx = Context::new(Paths::new(dir.path().join("state"), dir.path().join("c")))
                .with_clock(clock.clone())
                .with_live(Arc::new(FixedLive(Some(admit::LiveSnapshot {
                    available_memory: 64 << 30,
                    cpu_busy: 0.0,
                    load_avg,
                }))));
            // Overloaded from a load average of 4; held for at most 2 s.
            let cfg = Config::parse(
                "budget = 2\nfront_overload_factor = 2.0\nfront_overload_max_wait_secs = 2\n",
            )
            .unwrap();
            let _held = lock::take_lease(&ctx, "holder").unwrap();
            let mut ledger = Ledger::load(&ctx.paths.ledger_file()).unwrap();
            let seq = ledger.take_seq();
            ledger.entries.push(Entry {
                id: "holder".into(),
                pid: 1,
                state: State::Running,
                front: false,
                weight: 1,
                predicted_rss: 0,
                expected_secs: None,
                repo: String::new(),
                subdir: String::new(),
                argv: "sleep".into(),
                key: "k".into(),
                seq,
                enqueued_at: clock.now(),
                started_at: Some(clock.now()),
                using: None,
                backfilled: false,
                short_lane_ok: false,
                short_lane: false,
                label: None,
                worktree: None,
                branch: None,
                parent: None,
                nested_cpu_secs: 0.0,
                extra: Default::default(),
            });
            ledger.save(&ctx.paths.ledger_file()).unwrap();
            let polls = Cell::new(0);
            let cancelled = bounded(1000, &polls);
            let lines = std::cell::RefCell::new(Vec::new());
            let o = Opts {
                front: true,
                weight: Some(1),
                ..opts(dir.path(), &["true"])
            };
            let start = clock.monotonic();
            let got = run_gated(
                &ctx,
                &cfg,
                &o,
                "front",
                &Hooks {
                    cancelled: &cancelled,
                    progress: &|l| lines.borrow_mut().push(l.to_string()),
                    progress_tty: true,
                },
            )
            .unwrap();
            let waited = clock.monotonic() - start;
            (got, lines.into_inner(), waited)
        }

        #[test]
        fn front_waits_briefly_on_an_overloaded_machine() {
            let (got, lines, waited) = front_beside_a_holder(99.0);
            assert_eq!(got, Gated::Finished(Exit::Code(0)));
            assert!(
                lines
                    .iter()
                    .any(|l| l.contains("overloaded: load 99, limit 4")),
                "{lines:?}"
            );
            // It gave up on the guard after its max wait, with the holder
            // still running, rather than waiting for the holder to finish.
            assert!(waited >= Duration::from_secs(2), "{waited:?}");
            assert!(waited < Duration::from_secs(3), "{waited:?}");
        }

        #[test]
        fn front_does_not_wait_below_the_overload_limit() {
            let (got, lines, waited) = front_beside_a_holder(3.9);
            assert_eq!(got, Gated::Finished(Exit::Code(0)));
            assert!(!lines.iter().any(|l| l.contains("overloaded")), "{lines:?}");
            assert!(waited < Duration::from_secs(1), "{waited:?}");
        }

        #[test]
        fn concurrent_runs_in_one_process_do_not_share_state() {
            let a = tempfile::tempdir().unwrap();
            let b = tempfile::tempdir().unwrap();
            let run = |dir: std::path::PathBuf| {
                std::thread::spawn(move || {
                    let (ctx, _) = ctx_in(&dir);
                    let o = opts(&dir, &["true"]);
                    let polls = Cell::new(0);
                    let cancelled = bounded(50, &polls);
                    let hooks = Hooks {
                        cancelled: &cancelled,
                        progress: &|_| {},
                        progress_tty: false,
                    };
                    let got = run_gated(&ctx, &Config::default(), &o, "same-id", &hooks);
                    (
                        got.unwrap(),
                        history::read_all(ctx.paths.history_file()).unwrap().len(),
                    )
                })
            };
            let (ha, hb) = (run(a.path().to_path_buf()), run(b.path().to_path_buf()));
            assert_eq!(ha.join().unwrap(), (Gated::Finished(Exit::Code(0)), 1));
            assert_eq!(hb.join().unwrap(), (Gated::Finished(Exit::Code(0)), 1));
        }
    }

    const TTY: Cadence = Cadence {
        tty: true,
        every: Duration::from_secs(5),
        every_non_tty: Duration::from_secs(60),
    };
    const PIPE: Cadence = Cadence { tty: false, ..TTY };

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn first_line_is_always_due() {
        assert!(TTY.due(None, Topic::Budget));
        assert!(PIPE.due(None, Topic::Budget));
    }

    #[test]
    fn terminal_prints_on_the_interval_only() {
        assert!(!TTY.due(Some((secs(4), Topic::Budget)), Topic::Cpu));
        assert!(TTY.due(Some((secs(5), Topic::Budget)), Topic::Budget));
    }

    #[test]
    fn non_terminal_prints_on_change_or_heartbeat() {
        assert!(!PIPE.due(Some((secs(5), Topic::Budget)), Topic::Budget));
        assert!(!PIPE.due(Some((secs(59), Topic::Queue(2))), Topic::Queue(2)));
        assert!(PIPE.due(Some((secs(1), Topic::Budget)), Topic::Memory));
        assert!(PIPE.due(Some((secs(1), Topic::Queue(2))), Topic::Queue(1)));
        assert!(PIPE.due(Some((secs(60), Topic::Budget)), Topic::Budget));
    }

    #[test]
    fn topic_ignores_amounts() {
        let a = Reason::Cpu {
            busy: 0.9,
            threshold: 0.85,
        };
        let b = Reason::Cpu {
            busy: 0.95,
            threshold: 0.85,
        };
        assert_eq!(topic_of(&a), topic_of(&b));
        let m = |available| Reason::Memory {
            available,
            need: 10,
        };
        assert_eq!(topic_of(&m(1)), topic_of(&m(2)));
        assert_eq!(
            topic_of(&Reason::Budget { used: 1, budget: 2 }),
            Topic::Budget
        );
        assert_eq!(topic_of(&Reason::NotHead { ahead: 3 }), Topic::Queue(3));
        // Backfill closing is a change worth a line of its own.
        assert_ne!(
            topic_of(&Reason::Reserved { ahead: 3 }),
            topic_of(&Reason::NotHead { ahead: 3 })
        );
    }
}
