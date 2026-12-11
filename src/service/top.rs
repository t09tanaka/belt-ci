//! Read-only live view of coordinator task state and resident connections.
//!
//! `read` samples the coordinator; `compose` turns a sample, the current
//! time and a width into lines (a pure function, tested on a `TestBackend`);
//! `draw` only places them.
use crate::error::{ApiError, ErrorCode};
use crate::ids::WorkerId;
use crate::storage::query::{
    MonitorFailure, MonitorOverview, MonitorRun, MonitorSuccess, MonitorTask, MonitorWait,
    MONITOR_WAITING,
};
use crate::storage::CoordinatorStore;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;
use ratatui::Frame;
use serde::Serialize;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, IsTerminal};
use std::sync::mpsc;
use std::time::{Duration, Instant};

pub(crate) fn interval(value: &str) -> Result<Duration, String> {
    value
        .parse::<f64>()
        .ok()
        .filter(|v| (0.2..=3600.0).contains(v))
        .map(Duration::from_secs_f64)
        .ok_or_else(|| "expected seconds between 0.2 and 3600".into())
}

#[derive(Serialize, Clone)]
struct Snapshot {
    observed_at_ms: u64,
    /// The member this command ran on.
    local_worker: String,
    workers: BTreeMap<WorkerId, &'static str>,
    /// Cores and memory each worker reported; a worker that has not is absent.
    resources: BTreeMap<WorkerId, crate::coordinator::WorkerResources>,
    tasks: Vec<MonitorTask>,
    /// The open runs, newest first, with how many of their tasks are done
    /// and how many ended without success.
    runs: Vec<MonitorRun>,
    /// Tasks of open runs whose current attempt ended without success.
    failures: Vec<MonitorFailure>,
    /// Tasks of open runs whose current attempt succeeded.
    succeeded: Vec<MonitorSuccess>,
    /// Why each waiting task is not placed (its latest `task_waiting`).
    waiting: BTreeMap<String, Vec<MonitorWait>>,
    resident_observed: bool,
    /// Display names by worker id, for the workers that have one. Every
    /// other field keeps the worker id.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    display_names: BTreeMap<String, String>,
}

impl Snapshot {
    /// What a person reads for the worker `id`.
    fn name<'a>(&'a self, id: &'a str) -> &'a str {
        shown(&self.display_names, id)
    }
}

/// The display name of `id` in `names`, else `id`.
fn shown<'a>(names: &'a BTreeMap<String, String>, id: &'a str) -> &'a str {
    names.get(id).map_or(id, String::as_str)
}

fn read(all: bool) -> Result<Snapshot, ApiError> {
    Sampler::new(all).sample()
}

/// How long a refresh may go on with what an earlier one read (see
/// [`Sampler`]) before it reads it all again, changed or not.
const KEPT_FOR: Duration = Duration::from_secs(30);

/// What the samples of one `top` are read with. Reading the validated input
/// checks the whole binding (for a managed service, its receipts with the
/// binary's SHA-256), and the refresh may be as short as 0.2s, so a refresh
/// goes on with what an earlier one read while every file it came from is
/// as it was ([`super::stamps`], taken before it
/// was validated), for at most [`KEPT_FOR`]. Any error drops it,
/// and the next refresh reads it all again.
struct Sampler {
    env: BTreeMap<String, String>,
    /// Every open run (`--all`), not only those with a task going on or
    /// still to be placed.
    all: bool,
    kept: Option<Kept>,
    /// Asks the resident; built once.
    runtime: Option<tokio::runtime::Runtime>,
}
struct Kept {
    spec: super::bootstrap::Spec,
    store: CoordinatorStore,
    config: crate::config::resolve::ResolvedConfig,
    /// Taken before the validation; `None`: what was validated is not the
    /// input stamped (it changed in between), so it is never reused.
    stamps: Option<Vec<Option<super::stamps::Stamp>>>,
    read_at: Instant,
}
/// The input as it is on disk, not validated: only to know which files to
/// stamp before the validation reads them.
fn unvalidated_spec(env: &BTreeMap<String, String>) -> Option<super::bootstrap::Spec> {
    let input = crate::config::paths::user_config_path(env)
        .ok()?
        .parent()?
        .join("coordinator.json");
    serde_json::from_slice(&std::fs::read(input).ok()?).ok()
}
impl Sampler {
    fn new(all: bool) -> Self {
        Self {
            env: std::env::vars_os()
                .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
                .collect(),
            all,
            kept: None,
            runtime: None,
        }
    }
    fn sample(&mut self) -> Result<Snapshot, ApiError> {
        let sampled = self.sample_kept();
        if sampled.is_err() {
            self.kept = None;
        }
        sampled
    }
    /// Is `kept` still what a read would give?
    fn current(env: &BTreeMap<String, String>, kept: &Kept) -> bool {
        kept.read_at.elapsed() < KEPT_FOR
            && kept.stamps.as_ref() == Some(&super::stamps::of(env, &kept.spec))
    }
    fn load(env: &BTreeMap<String, String>) -> Result<Kept, ApiError> {
        let read_at = Instant::now();
        let before = unvalidated_spec(env).map(|spec| (super::stamps::of(env, &spec), spec));
        let spec = super::context::runtime_spec(env)?;
        let stamps = before
            .filter(|(_, read)| *read == spec)
            .map(|(stamps, _)| stamps);
        let store = CoordinatorStore::open_read_only(&spec.state_dir).map_err(|e| {
            ApiError::new(
                ErrorCode::NotFound,
                format!("cannot read coordinator state: {e}"),
            )
        })?;
        if spec
            .expected_cluster
            .as_ref()
            .is_some_and(|cluster| cluster != store.cluster_id())
        {
            return Err(ApiError::new(
                ErrorCode::Conflict,
                "coordinator cluster identity changed",
            ));
        }
        let config =
            crate::config::load::load(&spec.env, spec.repo_root.as_deref(), &Default::default())
                .map_err(|e| ApiError::new(ErrorCode::InvalidInput, e.to_string()))?;
        Ok(Kept {
            spec,
            store,
            config,
            stamps,
            read_at,
        })
    }
    fn sample_kept(&mut self) -> Result<Snapshot, ApiError> {
        let Self {
            env,
            all,
            kept,
            runtime,
        } = self;
        if !kept.as_ref().is_some_and(|k| Self::current(env, k)) {
            *kept = None;
            *kept = Some(Self::load(env)?);
        }
        let Kept {
            spec,
            store,
            config,
            ..
        } = kept.as_ref().expect("loaded above");
        let runtime = match runtime {
            Some(runtime) => &*runtime,
            None => &*runtime.insert(
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?,
            ),
        };
        snapshot(spec, store, config, runtime, *all)
    }
}

/// The tasks that have not ended and the overview of the runs shown.
/// Without `all`, a run is shown while it has a task going on or still to be
/// placed (`monitor_tasks(false)` reads them): a run with only ended tasks,
/// or with a joined matrix origin that nothing will release, is left out
/// with its failures.
fn monitored(
    store: &CoordinatorStore,
    all: bool,
) -> crate::storage::Result<(Vec<MonitorTask>, MonitorOverview)> {
    let tasks = store.monitor_tasks(all)?;
    let asked: Vec<String> = tasks
        .iter()
        .filter(|t| kind(t) == Kind::Waiting)
        .take(MONITOR_WAITING)
        .map(|t| t.task_id.clone())
        .collect();
    let shown = (!all).then(|| {
        let runs: BTreeSet<&str> = tasks.iter().map(|t| t.run_id.as_str()).collect();
        runs.into_iter().map(String::from).collect::<Vec<_>>()
    });
    let overview = store.monitor_overview(&asked, shown.as_deref())?;
    Ok((tasks, overview))
}

/// Worker states, the resources reported, and whether a resident answered.
type Observed = (
    BTreeMap<WorkerId, &'static str>,
    BTreeMap<WorkerId, crate::coordinator::WorkerResources>,
    bool,
);

/// The workers of the configuration, this member and those tasks sit on,
/// with the state the resident observes for each (`unknown` for all of them
/// when no resident answers), the resources they reported, and whether a
/// resident answered.
fn observe_workers(
    spec: &super::bootstrap::Spec,
    config: &crate::config::resolve::ResolvedConfig,
    runtime: &tokio::runtime::Runtime,
    tasks: &[MonitorTask],
) -> Result<Observed, ApiError> {
    let mut names = BTreeSet::new();
    if config.local_worker.value {
        names.insert(spec.worker_id.clone());
    }
    for id in config
        .workers
        .iter()
        .map(|w| w.id.as_str())
        .chain(tasks.iter().filter_map(|t| t.worker_id.as_deref()))
    {
        names.insert(
            WorkerId::parse(id)
                .map_err(|e| ApiError::new(ErrorCode::InvalidInput, e.to_string()))?,
        );
    }
    let listing =
        super::workers::observed_listing_on(runtime, spec, names.iter().cloned().collect())?;
    let resident_observed = listing.is_some();
    let (observed, resources) = match listing {
        Some((connections, resources)) => (Some(connections), resources),
        None => (None, Default::default()),
    };
    let workers = names
        .into_iter()
        .map(|id| {
            let state = match observed.as_ref().and_then(|m| m.get(&id)) {
                Some((true, _)) => "connected",
                Some((false, _)) => "disconnected",
                None => "unknown",
            };
            (id, state)
        })
        .collect();
    Ok((workers, resources, resident_observed))
}

/// What `belt metrics` reads besides the database counts: one read-only
/// sample of the coordinator, as `top` takes it.
pub(crate) struct Live {
    pub store: CoordinatorStore,
    pub state_dir: std::path::PathBuf,
    pub workers: BTreeMap<WorkerId, &'static str>,
    pub resources: BTreeMap<WorkerId, crate::coordinator::WorkerResources>,
    /// Tasks that have not ended: going on, still to be placed, or whose
    /// attempt is not known (the three groups `top` shows).
    pub running: u64,
    pub waiting: u64,
    pub uncertain: u64,
}

pub(crate) fn live() -> Result<Live, ApiError> {
    let env: BTreeMap<String, String> = std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .collect();
    let Kept {
        spec,
        store,
        config,
        ..
    } = Sampler::load(&env)?;
    let tasks = store
        .monitor_tasks(false)
        .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?;
    let (workers, resources, _) = observe_workers(&spec, &config, &runtime, &tasks)?;
    let count = |k: Kind| tasks.iter().filter(|t| kind(t) == k).count() as u64;
    Ok(Live {
        state_dir: spec.state_dir.clone(),
        workers,
        resources,
        running: count(Kind::Active),
        waiting: count(Kind::Waiting),
        uncertain: count(Kind::Uncertain),
        store,
    })
}

fn snapshot(
    spec: &super::bootstrap::Spec,
    store: &CoordinatorStore,
    config: &crate::config::resolve::ResolvedConfig,
    runtime: &tokio::runtime::Runtime,
    all: bool,
) -> Result<Snapshot, ApiError> {
    let internal =
        |e: crate::storage::StorageError| ApiError::new(ErrorCode::Internal, e.to_string());
    let (tasks, overview) = monitored(store, all).map_err(internal)?;
    let (workers, resources, resident_observed) = observe_workers(spec, config, runtime, &tasks)?;
    Ok(Snapshot {
        observed_at_ms: crate::platform::wall_ms(),
        local_worker: spec.worker_id.to_string(),
        workers,
        resources,
        tasks,
        runs: overview.runs,
        failures: overview.failures,
        succeeded: overview.succeeded,
        waiting: overview.waiting,
        resident_observed,
        display_names: config
            .worker_names(Some(spec.worker_id.as_str()))
            .display_names(),
    })
}

// Both data labels and error messages can contain terminal controls.
fn plain(text: &str) -> String {
    text.chars().map(|c| if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}') { '�' } else { c }).collect()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Active,
    Waiting,
    Uncertain,
}

fn kind(task: &MonitorTask) -> Kind {
    if task.observation.as_deref().is_some_and(|o| o != "known") {
        Kind::Uncertain
    } else if matches!(
        task.state.as_str(),
        "queued" | "held" | "accepted" | "preparing" | "ready"
    ) {
        Kind::Waiting
    } else {
        Kind::Active
    }
}

// ---- layout helpers (display width, not bytes or chars) ----

const DIM: Style = Style::new().add_modifier(Modifier::DIM);
const WIDE: u16 = 110;

fn width_of(text: &str) -> usize {
    Span::raw(text).width()
}

/// `text` cut to at most `max` columns; a cut ends in `…`.
fn truncate(text: &str, max: usize) -> String {
    if width_of(text) <= max {
        return text.to_string();
    }
    if max == 0 {
        return String::new();
    }
    let mut out = String::new();
    let mut used = 0;
    for c in text.chars() {
        let w = width_of(c.encode_utf8(&mut [0; 4]));
        if used + w > max - 1 {
            break;
        }
        out.push(c);
        used += w;
    }
    out.push('…');
    out
}

/// A line built from columns and cut to a maximum width.
struct Cols {
    spans: Vec<Span<'static>>,
    used: usize,
    max: usize,
}

impl Cols {
    fn new(max: usize) -> Self {
        Self {
            spans: Vec::new(),
            used: 0,
            max,
        }
    }
    fn left(&self) -> usize {
        self.max.saturating_sub(self.used)
    }
    fn push(&mut self, text: String, style: Style) {
        self.used += width_of(&text);
        self.spans.push(Span::styled(text, style));
    }
    /// A column of `width` (as far as the line has room), padded on the right.
    fn put(&mut self, text: &str, style: Style, width: usize) {
        let width = width.min(self.left());
        let text = truncate(text, width);
        let pad = width - width_of(&text);
        self.push(format!("{text}{}", " ".repeat(pad)), style);
    }
    /// Like `put`, padded on the left.
    fn put_right(&mut self, text: &str, style: Style, width: usize) {
        let width = width.min(self.left());
        let text = truncate(text, width);
        let pad = width - width_of(&text);
        self.push(format!("{}{text}", " ".repeat(pad)), style);
    }
    fn gap(&mut self, n: usize) {
        let n = n.min(self.left());
        self.push(" ".repeat(n), Style::default());
    }
    /// The rest of the text, cut to what is left.
    fn tail(&mut self, text: &str, style: Style) {
        let text = truncate(text, self.left());
        self.push(text, style);
    }
    fn line(self) -> Line<'static> {
        Line::from(self.spans)
    }
}

fn rule(title: &str, width: usize) -> Line<'static> {
    let head = truncate(&format!("─ {title} "), width);
    let fill = "─".repeat(width.saturating_sub(width_of(&head)));
    Line::from(vec![
        Span::styled(head, Style::default().fg(Color::Cyan).bold()),
        Span::styled(fill, DIM),
    ])
}

fn span_text(ms: u64) -> String {
    let s = ms / 1000;
    if s < 60 {
        format!("{s}s")
    } else if s < 3600 {
        format!("{}m{:02}s", s / 60, s % 60)
    } else {
        format!("{}h{:02}m", s / 3600, s % 3600 / 60)
    }
}

/// The local time of day of `ms` (`offset_s` east of UTC), as `HH:MM:SS`.
fn clock(ms: u64, offset_s: i64) -> String {
    let day = (i64::try_from(ms / 1000).unwrap_or(0) + offset_s).rem_euclid(86_400);
    format!("{:02}:{:02}:{:02}", day / 3600, day % 3600 / 60, day % 60)
}

/// A run id cut to its head and tail: `01JDX…7K2`.
fn short_id(id: &str) -> String {
    let id = id.strip_prefix("run_").unwrap_or(id);
    let chars: Vec<char> = id.chars().collect();
    if chars.len() <= 9 {
        return id.to_string();
    }
    format!(
        "{}…{}",
        chars[..5].iter().collect::<String>(),
        chars[chars.len() - 3..].iter().collect::<String>()
    )
}

// ---- the screen ----

struct View {
    snapshot: Option<Snapshot>,
    error: Option<String>,
    refresh: Duration,
    /// Seconds east of UTC, for the clock.
    utc_offset_s: i64,
    offset: usize,
    /// `--all`: the empty list says there are no open runs, not that none
    /// is going on.
    all: bool,
}

struct Screen {
    head: Line<'static>,
    body: Vec<Line<'static>>,
    foot: Line<'static>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Group {
    Running,
    Waiting,
    Failed,
    Uncertain,
}

struct Row {
    group: Group,
    job: String,
    member: String,
    exe: String,
    state: String,
    elapsed: String,
    reason: String,
    /// The reason is the absence of one (`in line`), not a decision.
    reason_dim: bool,
}

struct RunBlock {
    run: Option<MonitorRun>,
    run_id: String,
    kind: String,
    rows: Vec<Row>,
    succeeded: Vec<String>,
}

/// A CI task id is `<workflow path>::<job>` (a matrix, shard or merged job
/// adds `#n`, `@n` or `a+b` to the job); the kind is the file name of the
/// workflow. A label without `::` is split at its first `/`.
fn split_label(label: &str) -> (Option<&str>, &str) {
    if let Some((path, job)) = label.split_once("::") {
        let file = path.rsplit('/').next().unwrap_or(path);
        return (Some(file).filter(|f| !f.is_empty()), job);
    }
    match label.split_once('/') {
        Some((workflow, job)) => (Some(workflow), job),
        None => (None, label),
    }
}

/// Why a waiting task is not placed, from its latest decision.
fn reasons(waits: &[MonitorWait], names: &BTreeMap<String, String>, wide: bool) -> String {
    let words: Vec<String> = waits
        .iter()
        .map(|w| {
            let who = plain(shown(names, &w.worker_id));
            let unmet = w.unmet.first().map(|u| plain(u));
            let what = match (w.why.as_str(), unmet) {
                ("full", _) => "full".to_string(),
                ("capacity", _) => "no room".into(),
                ("capability_mismatch", Some(u)) => format!("no {u}"),
                ("capability_mismatch", None) => "cannot run it".into(),
                ("input_refused", Some(u)) => format!("input refused: {u}"),
                ("source_pending", _) => "has no source yet".into(),
                ("unreported", _) => "reports no capabilities".into(),
                (other, _) => plain(&other.replace('_', " ")),
            };
            format!("{who} {what}")
        })
        .collect();
    if wide {
        words.join(" · ")
    } else {
        words.into_iter().next().unwrap_or_default()
    }
}

fn block_of<'a>(
    by_run: &'a mut BTreeMap<String, RunBlock>,
    s: &Snapshot,
    run_id: &str,
) -> &'a mut RunBlock {
    by_run
        .entry(run_id.to_string())
        .or_insert_with(|| RunBlock {
            run: s.runs.iter().find(|r| r.run_id == run_id).cloned(),
            run_id: run_id.to_string(),
            kind: String::new(),
            rows: Vec::new(),
            succeeded: Vec::new(),
        })
}

fn blocks(s: &Snapshot, wide: bool) -> Vec<RunBlock> {
    let now = s.observed_at_ms;
    let mut by_run: BTreeMap<String, RunBlock> = BTreeMap::new();
    for run in &s.runs {
        block_of(&mut by_run, s, &run.run_id);
    }
    // A label with `::` (or `/`) names the workflow of a CI run; any other is `exec`.
    let note_kind = |b: &mut RunBlock, label: Option<&str>| {
        if let (Some(workflow), true) = (label.and_then(|l| split_label(l).0), b.kind.is_empty()) {
            b.kind = plain(workflow);
        }
    };
    for task in &s.tasks {
        let group = match kind(task) {
            Kind::Uncertain => continue,
            Kind::Waiting => Group::Waiting,
            Kind::Active => Group::Running,
        };
        let b = block_of(&mut by_run, s, &task.run_id);
        note_kind(b, task.label.as_deref());
        let label = task.label.as_deref().unwrap_or("");
        b.rows.push(Row {
            group,
            job: plain(split_label(label).1),
            member: plain(s.name(task.worker_id.as_deref().unwrap_or("-"))),
            exe: plain(task.command.as_deref().unwrap_or("")),
            state: plain(&task.state),
            elapsed: span_text(
                now.saturating_sub(task.attempt_created_at_ms.unwrap_or(task.created_at_ms)),
            ),
            reason: match (group, s.waiting.get(&task.task_id)) {
                (Group::Waiting, Some(w)) => reasons(w, &s.display_names, wide),
                // The scheduler does not record a reason for every queued task.
                (Group::Waiting, None) if task.state == "queued" => "in line".into(),
                // Its command has made no output and no CPU for a while, which
                // says more than that it is slow; or it runs past twice its usual time.
                (Group::Running, _) => match (task.stalled_since_ms, task.overrun) {
                    (Some(since), _) => {
                        format!("no progress for {}", span_text(now.saturating_sub(since)))
                    }
                    (None, Some(o)) => format!("slow, usually {}", span_text(o.usual_p90_ms)),
                    (None, None) => String::new(),
                },
                _ => String::new(),
            },
            reason_dim: group == Group::Waiting
                && task.state == "queued"
                && !s.waiting.contains_key(&task.task_id),
        });
    }
    for f in &s.failures {
        let b = block_of(&mut by_run, s, &f.run_id);
        note_kind(b, f.label.as_deref());
        let label = f.label.as_deref().unwrap_or("");
        let state = match (&f.exit, wide) {
            (Some(exit), true) => format!("{} · {exit}", f.outcome),
            (Some(exit), false) => exit.clone(),
            (None, _) => f.outcome.clone(),
        };
        b.rows.push(Row {
            group: Group::Failed,
            job: plain(split_label(label).1),
            member: plain(s.name(f.worker_id.as_deref().unwrap_or("-"))),
            exe: plain(f.command.as_deref().unwrap_or("")),
            state: plain(&state),
            elapsed: span_text(
                f.terminal_at_ms
                    .unwrap_or(now)
                    .saturating_sub(f.created_at_ms),
            ),
            reason: String::new(),
            reason_dim: false,
        });
    }
    for ok in &s.succeeded {
        let b = block_of(&mut by_run, s, &ok.run_id);
        note_kind(b, ok.label.as_deref());
        b.succeeded
            .push(plain(split_label(ok.label.as_deref().unwrap_or("")).1));
    }
    let mut out: Vec<RunBlock> = by_run.into_values().collect();
    for b in &mut out {
        if b.kind.is_empty() {
            b.kind = "exec".into();
        }
        b.rows.sort_by_key(|r| match r.group {
            Group::Running => 0,
            Group::Waiting => 1,
            Group::Failed | Group::Uncertain => 2,
        });
    }
    // By project, a run without one last; the newest run first within it.
    let project = |b: &RunBlock| {
        b.run
            .as_ref()
            .and_then(|r| r.origin.as_ref())
            .and_then(|o| o.project.clone())
    };
    out.sort_by_key(|b| {
        (
            project(b).is_none(),
            project(b),
            Reverse(b.run.as_ref().map_or(0, |r| r.created_at_ms)),
            b.run_id.clone(),
        )
    });
    out
}

fn heading(
    s: &Snapshot,
    error: Option<&str>,
    refresh: Duration,
    offset_s: i64,
    width: usize,
) -> Line<'static> {
    let running = s.tasks.iter().filter(|t| kind(t) == Kind::Active).count();
    let waiting = s.tasks.iter().filter(|t| kind(t) == Kind::Waiting).count();
    let failed: u64 = s.runs.iter().map(|r| r.failed).sum();
    let mut c = Cols::new(width);
    c.push("belt top".into(), Style::default().bold());
    c.push(
        format!("  {}", clock(s.observed_at_ms, offset_s)),
        Style::default(),
    );
    c.push(format!("  every {}s", refresh.as_secs_f64()), DIM);
    let right = [
        (format!("▶ {running} running"), Color::Green),
        (format!("… {waiting} waiting"), Color::Yellow),
        (format!("✗ {failed} failed"), Color::Red),
    ];
    let right_width: usize =
        right.iter().map(|(t, _)| width_of(t)).sum::<usize>() + 2 * (right.len() - 1);
    if let Some(error) = error {
        c.gap(2);
        c.tail(&plain(error), Style::default().fg(Color::Red));
    } else if c.left() > right_width {
        c.gap(c.left() - right_width);
        for (i, (text, color)) in right.into_iter().enumerate() {
            if i > 0 {
                c.gap(2);
            }
            c.push(text, Style::default().fg(color));
        }
    }
    c.line()
}

fn members(s: &Snapshot, projects: &BTreeMap<&str, String>, width: usize) -> Vec<Line<'static>> {
    let mut out = vec![rule("members", width)];
    if !s.resident_observed {
        out.push(Line::styled(
            truncate(
                "  resident unavailable; task states are last recorded",
                width,
            ),
            Style::default().fg(Color::Yellow),
        ));
    }
    if s.workers.is_empty() {
        out.push(Line::styled("  no members", DIM));
    }
    let name_w = s
        .workers
        .keys()
        .map(|w| width_of(&plain(s.name(w.as_str()))))
        .max()
        .unwrap_or(0)
        .min(16);
    let state_w = s
        .workers
        .values()
        .map(|v| width_of(&plain(v)))
        .max()
        .unwrap_or(0);
    for (id, state) in &s.workers {
        let up = *state == "connected";
        let res = s.resources.get(id);
        let running: Vec<&MonitorTask> = s
            .tasks
            .iter()
            .filter(|t| kind(t) == Kind::Active && t.worker_id.as_deref() == Some(id.as_str()))
            .collect();
        let mut by_project: BTreeMap<String, usize> = BTreeMap::new();
        for t in &running {
            *by_project
                .entry(
                    projects
                        .get(t.run_id.as_str())
                        .cloned()
                        .unwrap_or_else(|| "-".into()),
                )
                .or_default() += 1;
        }
        let mut by_project: Vec<_> = by_project.into_iter().collect();
        by_project.sort_by_key(|(name, n)| (Reverse(*n), name.clone()));
        let mut c = Cols::new(width);
        c.gap(1);
        c.put(
            if up { "●" } else { "○" },
            if up {
                Style::default().fg(Color::Green)
            } else {
                DIM
            },
            1,
        );
        c.gap(1);
        c.put(
            &plain(s.name(id.as_str())),
            if up { Style::default() } else { DIM },
            name_w,
        );
        c.gap(1);
        c.put(
            state,
            if up {
                Style::default().fg(Color::Green)
            } else {
                DIM
            },
            state_w,
        );
        c.gap(1);
        let cores = res
            .and_then(|r| r.cpu_cores)
            .map_or("-".into(), |n| format!("{n} cores"));
        let mem = res
            .and_then(|r| r.memory_bytes)
            .map_or("-".into(), |b| format!("{} GiB", b >> 30));
        c.put_right(&cores, Style::default(), 8);
        c.gap(1);
        c.put_right(&mem, Style::default(), 7);
        c.gap(2);
        if up {
            let busy = format!("▶ {}", running.len());
            c.put(
                &busy,
                if running.is_empty() {
                    DIM
                } else {
                    Style::default().fg(Color::Green)
                },
                4,
            );
            c.gap(1);
        }
        let split = by_project
            .iter()
            .map(|(p, n)| format!("{p} {n}"))
            .collect::<Vec<_>>()
            .join(" · ");
        c.tail(&split, Style::default());
        out.push(c.line());
    }
    out
}

fn run_header(
    b: &RunBlock,
    s: &Snapshot,
    w: &Widths,
    wide: bool,
    offset_s: i64,
    width: usize,
) -> Line<'static> {
    let origin = b.run.as_ref().and_then(|r| r.origin.as_ref());
    let project = origin
        .and_then(|o| o.project.as_deref())
        .map_or("-".to_string(), plain);
    let branch = origin
        .and_then(|o| o.branch.as_deref())
        .map_or("-".to_string(), plain);
    let id = if wide {
        plain(&b.run_id)
    } else {
        short_id(&plain(&b.run_id))
    };
    let (done, failed) = b.run.as_ref().map_or((0, 0), |r| (r.done, r.failed));
    let total = b.run.as_ref().map_or(b.rows.len() as u64, |r| r.tasks);
    let done_text = if wide {
        format!("{done}/{total} done")
    } else {
        format!("{done}/{total}")
    };
    let failed_text = match (failed, wide) {
        (0, _) => String::new(),
        (n, true) => format!("✗ {n} failed"),
        (n, false) => format!("✗ {n}"),
    };
    let elapsed = b.run.as_ref().map_or(String::new(), |r| {
        span_text(s.observed_at_ms.saturating_sub(r.created_at_ms))
    });
    // The right block keeps its place; the branch gives way first.
    let right = 6 + 1 + w.done + 1 + w.failed;
    let fixed = 1 + w.project + 1 + width_of(&b.kind).max(w.kind) + 1 + width_of(&id).max(w.id) + 1;
    let submitted = if wide {
        b.run.as_ref().map(|r| {
            let at = clock(r.created_at_ms, offset_s);
            let at = &at[..5];
            match origin.and_then(|o| o.host.as_deref()) {
                Some(h) if h == s.local_worker => format!("{at} from this machine"),
                Some(h) => format!("{at} from {}", plain(h)),
                None => at.to_string(),
            }
        })
    } else {
        None
    };
    let submitted_w = if wide { w.submitted + 1 } else { 0 };
    let room = width.saturating_sub(fixed + right + submitted_w + 1);
    let branch_w = w.branch.min(room);
    let mut c = Cols::new(width);
    c.gap(1);
    c.put(&project, Style::default().bold(), w.project);
    c.gap(1);
    if branch_w >= 3 {
        c.put(&branch, Style::default(), branch_w);
        c.gap(1);
    }
    c.put(&b.kind, Style::default().fg(Color::Cyan), w.kind);
    c.gap(1);
    c.put(&id, DIM, w.id);
    if let Some(text) = submitted {
        c.gap(1);
        c.put(&text, DIM, w.submitted);
    }
    // Everything on the right is aligned to the edge.
    if c.left() > right {
        c.gap(c.left() - right);
        c.put_right(&done_text, Style::default(), w.done);
        c.gap(1);
        c.put_right(&failed_text, Style::default().fg(Color::Red), w.failed);
        c.gap(1);
        c.put_right(&elapsed, Style::default(), 6);
    }
    c.line()
}

struct Widths {
    project: usize,
    branch: usize,
    kind: usize,
    id: usize,
    submitted: usize,
    done: usize,
    failed: usize,
    job: usize,
    member: usize,
    exe: usize,
    state: usize,
}

fn widths(list: &[RunBlock], extra: &[Row], wide: bool) -> Widths {
    let origin = |b: &RunBlock, f: fn(&crate::storage::query::MonitorOrigin) -> &Option<String>| {
        b.run
            .as_ref()
            .and_then(|r| r.origin.as_ref())
            .and_then(|o| f(o).as_deref().map(|v| width_of(&plain(v))))
            .unwrap_or(1)
    };
    let rows = || list.iter().flat_map(|b| b.rows.iter()).chain(extra);
    Widths {
        project: list
            .iter()
            .map(|b| origin(b, |o| &o.project))
            .max()
            .unwrap_or(1)
            .min(16),
        branch: list
            .iter()
            .map(|b| origin(b, |o| &o.branch))
            .max()
            .unwrap_or(1)
            .min(if wide { 32 } else { 20 }),
        kind: list
            .iter()
            .map(|b| width_of(&b.kind))
            .max()
            .unwrap_or(4)
            .min(12),
        id: list
            .iter()
            .map(|b| width_of(&b.run_id))
            .max()
            .unwrap_or(1)
            .min(if wide { 40 } else { 9 }),
        submitted: if wide { 26 } else { 0 },
        done: if wide { 9 } else { 5 },
        failed: if wide { 10 } else { 4 },
        job: rows()
            .map(|r| width_of(&r.job))
            .max()
            .unwrap_or(1)
            .min(if wide { 36 } else { 20 }),
        member: rows()
            .map(|r| width_of(&r.member))
            .max()
            .unwrap_or(1)
            .min(if wide { 16 } else { 10 }),
        exe: rows()
            .map(|r| width_of(&r.exe))
            .max()
            .unwrap_or(0)
            .min(if wide { 16 } else { 8 }),
        state: rows()
            .map(|r| width_of(&r.state))
            .max()
            .unwrap_or(1)
            .min(16),
    }
}

fn task_row(r: &Row, w: &Widths, width: usize) -> Line<'static> {
    let (mark, color) = match r.group {
        Group::Running => ("▶", Color::Green),
        Group::Waiting => ("…", Color::Yellow),
        Group::Failed => ("✗", Color::Red),
        Group::Uncertain => ("?", Color::Magenta),
    };
    let state_color = match r.group {
        Group::Running => Style::default().fg(Color::Green),
        Group::Waiting => Style::default().fg(Color::Yellow),
        Group::Failed => Style::default().fg(Color::Red),
        Group::Uncertain => Style::default().fg(Color::Magenta),
    };
    // Columns that do not fit are dropped: executable, elapsed, member.
    let layouts = [
        (true, true, true),
        (false, true, true),
        (false, false, true),
        (false, false, false),
    ];
    let (exe, elapsed, member) = layouts
        .into_iter()
        .find(|&(e, t, m)| {
            4 + w.job
                + if m { 1 + w.member } else { 0 }
                + if e && w.exe > 0 { 1 + w.exe } else { 0 }
                + 1
                + w.state
                + if t { 1 + 6 } else { 0 }
                <= width
        })
        .unwrap_or((false, false, false));
    let job_w = if member || elapsed || exe {
        w.job
    } else {
        w.job.min(width.saturating_sub(4 + w.state + 1))
    };
    let mut c = Cols::new(width);
    c.gap(2);
    c.put(mark, Style::default().fg(color), 1);
    c.gap(1);
    c.put(&r.job, Style::default(), job_w);
    if member {
        c.gap(1);
        c.put(&r.member, Style::default(), w.member);
    }
    if exe && w.exe > 0 {
        c.gap(1);
        c.put(&r.exe, DIM, w.exe);
    }
    c.gap(1);
    c.put(&r.state, state_color, w.state);
    if elapsed {
        c.gap(1);
        c.put_right(&r.elapsed, Style::default(), 6);
    }
    if !r.reason.is_empty() && c.left() > 3 {
        c.gap(2);
        c.tail(
            &r.reason,
            if r.reason_dim {
                DIM
            } else {
                Style::default().fg(Color::Yellow)
            },
        );
    }
    c.line()
}

/// Tasks whose attempt is not known to be where it was recorded.
fn uncertain_rows(s: &Snapshot, projects: &BTreeMap<&str, String>, wide: bool) -> Vec<Row> {
    s.tasks
        .iter()
        .filter(|t| kind(t) == Kind::Uncertain)
        .map(|t| {
            let project = projects
                .get(t.run_id.as_str())
                .cloned()
                .unwrap_or_else(|| short_id(&plain(&t.run_id)));
            let job = split_label(t.label.as_deref().unwrap_or("")).1;
            Row {
                group: Group::Uncertain,
                job: format!("{project} · {}", plain(job)),
                member: plain(s.name(t.worker_id.as_deref().unwrap_or("-"))),
                exe: plain(t.command.as_deref().unwrap_or("")),
                state: plain(t.observation.as_deref().unwrap_or("unknown")),
                elapsed: span_text(
                    s.observed_at_ms
                        .saturating_sub(t.attempt_created_at_ms.unwrap_or(t.created_at_ms)),
                ),
                reason: if wide {
                    "the resident lost contact; state is last recorded".into()
                } else {
                    String::new()
                },
                reason_dim: false,
            }
        })
        .collect()
}

fn compose(view: &View, width: u16) -> Screen {
    let width = usize::from(width);
    let wide = width >= usize::from(WIDE);
    let foot = {
        let mut c = Cols::new(width);
        c.gap(1);
        c.tail("↑↓ scroll  q quit", DIM);
        if wide && c.left() > 40 {
            let note = "runs grouped by project, newest first";
            c.gap(c.left() - width_of(note) - 1);
            c.tail(note, DIM);
        }
        c.line()
    };
    let Some(s) = view.snapshot.as_ref() else {
        let mut head = Cols::new(width);
        head.push("belt top".into(), Style::default().bold());
        head.push(format!("  every {}s", view.refresh.as_secs_f64()), DIM);
        let mut body = vec![Line::from("Reading coordinator state…")];
        if let Some(e) = view.error.as_deref() {
            body.push(Line::styled(
                truncate(&plain(e), width),
                Style::default().fg(Color::Red),
            ));
        }
        return Screen {
            head: head.line(),
            body,
            foot,
        };
    };
    let list = blocks(s, wide);
    let projects: BTreeMap<&str, String> = s
        .runs
        .iter()
        .filter_map(|r| {
            Some((
                r.run_id.as_str(),
                plain(r.origin.as_ref()?.project.as_deref()?),
            ))
        })
        .collect();
    let uncertain = uncertain_rows(s, &projects, wide);
    let w = widths(&list, &uncertain, wide);
    let mut body = members(s, &projects, width);
    body.push(rule("runs", width));
    if list.is_empty() {
        let empty = if view.all {
            "  no open runs"
        } else {
            "  no runs going on or waiting; belt top --all shows every open run"
        };
        body.push(Line::styled(truncate(empty, width), DIM));
    }
    for b in &list {
        body.push(run_header(b, s, &w, wide, view.utc_offset_s, width));
        for r in &b.rows {
            body.push(task_row(r, &w, width));
        }
        if wide && !b.succeeded.is_empty() {
            let mut c = Cols::new(width);
            c.gap(2);
            c.put("✓", DIM, 1);
            c.gap(1);
            c.tail(&b.succeeded.join(" · "), DIM);
            body.push(c.line());
        }
    }
    if !uncertain.is_empty() {
        body.push(rule("uncertain", width));
        body.extend(uncertain.iter().map(|r| task_row(r, &w, width)));
    }
    Screen {
        head: heading(
            s,
            view.error.as_deref(),
            view.refresh,
            view.utc_offset_s,
            width,
        ),
        body,
        foot,
    }
}

/// Places the composed screen; returns the scroll offset kept in range.
fn draw(f: &mut Frame, view: &View) -> usize {
    let [head, body, foot] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Min(0),
        Constraint::Length(1),
    ])
    .areas(f.area());
    let screen = compose(view, f.area().width);
    let offset = view
        .offset
        .min(screen.body.len().saturating_sub(usize::from(body.height)));
    f.render_widget(Paragraph::new(screen.head), head);
    f.render_widget(
        Paragraph::new(
            screen
                .body
                .into_iter()
                .skip(offset)
                .take(usize::from(body.height))
                .collect::<Vec<_>>(),
        ),
        body,
    );
    f.render_widget(Paragraph::new(screen.foot), foot);
    offset
}

struct Restore;
impl Drop for Restore {
    fn drop(&mut self) {
        ratatui::restore();
    }
}

// `tm_gmtoff` is 32-bit on some targets.
#[allow(clippy::useless_conversion)]
fn local_offset_s() -> i64 {
    // SAFETY: `localtime_r` writes only into the `tm` it is given.
    unsafe {
        let now = libc::time(std::ptr::null_mut());
        let mut tm: libc::tm = std::mem::zeroed();
        if libc::localtime_r(&now, &mut tm).is_null() {
            0
        } else {
            i64::from(tm.tm_gmtoff)
        }
    }
}

fn interactive(refresh: Duration, all: bool) -> io::Result<()> {
    // The reader can wait for the resident; it never owns the terminal.
    // Dropping the request channel stops it after any in-flight sample.
    let (ask, requests) = mpsc::channel();
    let (send, updates) = mpsc::channel();
    std::thread::Builder::new()
        .name("top-reader".into())
        .spawn(move || {
            let mut sampler = Sampler::new(all);
            while requests.recv().is_ok() {
                if send.send(sampler.sample()).is_err() {
                    break;
                }
            }
        })?;
    let _restore = Restore;
    let mut terminal = ratatui::try_init()?;
    let mut next = Instant::now();
    let mut pending = false;
    let mut view = View {
        snapshot: None,
        error: None,
        refresh,
        utc_offset_s: local_offset_s(),
        offset: 0,
        all,
    };
    let mut redraw = true;
    loop {
        if !pending && Instant::now() >= next {
            ask.send(()).map_err(io::Error::other)?;
            pending = true;
        }
        match updates.try_recv() {
            Ok(result) => {
                match result {
                    Ok(snapshot) => {
                        view.snapshot = Some(snapshot);
                        view.error = None;
                    }
                    Err(e) => view.error = Some(plain(&e.message)),
                }
                view.utc_offset_s = local_offset_s();
                pending = false;
                next = Instant::now() + refresh;
                redraw = true;
            }
            Err(mpsc::TryRecvError::Disconnected) => {
                return Err(io::Error::other("coordinator reader stopped"))
            }
            Err(mpsc::TryRecvError::Empty) => {}
        }
        if redraw {
            terminal.draw(|f| view.offset = draw(f, &view))?;
            redraw = false;
        }
        let wait = if pending {
            Duration::from_millis(100)
        } else {
            next.saturating_duration_since(Instant::now())
        };
        if event::poll(wait)? {
            match event::read()? {
                Event::Key(k) if k.kind != KeyEventKind::Release => match k.code {
                    KeyCode::Esc | KeyCode::Char('q') => break,
                    KeyCode::Char('c') if k.modifiers.contains(KeyModifiers::CONTROL) => break,
                    KeyCode::Up => {
                        view.offset = view.offset.saturating_sub(1);
                        redraw = true;
                    }
                    KeyCode::Down => {
                        view.offset = view.offset.saturating_add(1);
                        redraw = true;
                    }
                    _ => {}
                },
                Event::Resize(..) => redraw = true,
                _ => {}
            }
        }
    }
    Ok(())
}

pub(crate) fn command(refresh: Duration, all: bool, json: bool) -> i32 {
    if json {
        return super::workers::emit(
            true,
            read(all).and_then(|s| {
                serde_json::to_value(s)
                    .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))
            }),
            String::new,
        );
    }
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        eprintln!("error: top requires a terminal for stdin and stdout; use belt --json top for one snapshot");
        return ErrorCode::InvalidInput.exit_code();
    }
    match interactive(refresh, all) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("error: {}", plain(&e.to_string()));
            ErrorCode::Internal.exit_code()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{AttemptId, Digest, RunId, TaskId};
    use crate::state::{AttemptState, Outcome, Termination};
    use crate::storage::query::{MonitorOrigin, MONITOR_RUNS};
    use crate::storage::NewAttempt;
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;
    use serde_json::{json, Value};

    const NOW: u64 = 1_000_000_000;
    const R1: &str = "01JDX3K9Q2M8V7T4R6B1N5C7K2";
    const R2: &str = "01JDY8P2W4H6J1K3L5M7N9Q9QX";
    const R3: &str = "01JDZ4M1C8D2F6G3H7J5K9L3MP";

    fn task(
        id: &str,
        run: &str,
        label: &str,
        worker: Option<&str>,
        state: &str,
        age_s: u64,
    ) -> MonitorTask {
        MonitorTask {
            task_id: id.into(),
            run_id: run.into(),
            label: Some(label.into()),
            command: Some("cargo".into()),
            worker_id: worker.map(Into::into),
            state: state.into(),
            observation: Some("known".into()),
            created_at_ms: NOW - age_s * 1000,
            attempt_created_at_ms: worker.map(|_| NOW - age_s * 1000),
            stalled_since_ms: None,
            overrun: None,
        }
    }

    fn run(
        id: &str,
        project: Option<&str>,
        branch: &str,
        host: &str,
        counts: (u64, u64, u64),
        age_s: u64,
    ) -> MonitorRun {
        MonitorRun {
            run_id: id.into(),
            created_at_ms: NOW - age_s * 1000,
            origin: project.map(|p| MonitorOrigin {
                project: Some(p.into()),
                branch: Some(branch.into()),
                host: Some(host.into()),
            }),
            tasks: counts.0,
            done: counts.1,
            failed: counts.2,
        }
    }

    fn wait(worker: &str, why: &str, unmet: &[&str]) -> MonitorWait {
        MonitorWait {
            worker_id: worker.into(),
            why: why.into(),
            unmet: unmet.iter().map(|u| u.to_string()).collect(),
        }
    }

    fn fixture() -> Snapshot {
        let id = |s: &str| WorkerId::parse(s).unwrap();
        let res = |c, g: u64| crate::coordinator::WorkerResources {
            cpu_cores: Some(c),
            memory_bytes: Some(g << 30),
        };
        let mut uncertain = task(
            "u1",
            R3,
            ".github/workflows/ci.yml::lint",
            Some("mini"),
            "active",
            302,
        );
        uncertain.observation = Some("unknown".into());
        uncertain.command = Some("echo".into());
        Snapshot {
            observed_at_ms: NOW,
            local_worker: "mac".into(),
            workers: BTreeMap::from([
                (id("mac"), "connected"),
                (id("mini"), "connected"),
                (id("s26"), "disconnected"),
            ]),
            resources: BTreeMap::from([(id("mac"), res(10, 32)), (id("mini"), res(8, 16))]),
            tasks: vec![
                task(
                    "t1",
                    R1,
                    ".github/workflows/ci.yml::test#1",
                    Some("mac"),
                    "active",
                    185,
                ),
                task(
                    "t2",
                    R1,
                    ".github/workflows/ci.yml::clippy",
                    Some("mac"),
                    "active",
                    100,
                ),
                task(
                    "t3",
                    R1,
                    ".github/workflows/ci.yml::coverage",
                    None,
                    "queued",
                    130,
                ),
                task(
                    "t4",
                    R1,
                    ".github/workflows/ci.yml::doc",
                    None,
                    "queued",
                    130,
                ),
                task("t5", R2, "main", Some("mac"), "starting", 12),
                task(
                    "t6",
                    R3,
                    ".github/workflows/ci.yml::e2e#0",
                    Some("mini"),
                    "active",
                    58,
                ),
                task(
                    "t7",
                    R3,
                    ".github/workflows/ci.yml::unit",
                    Some("mac"),
                    "active",
                    41,
                ),
                uncertain,
            ],
            runs: vec![
                run(
                    R1,
                    Some("belt-ci"),
                    "fix/top-redesign-with-a-long-name",
                    "mac",
                    (7, 3, 1),
                    252,
                ),
                run(R2, Some("belt-ci"), "main", "mini", (1, 0, 0), 12),
                run(R3, Some("portool"), "main", "mac", (7, 5, 0), 62),
            ],
            failures: vec![MonitorFailure {
                task_id: "f1".into(),
                run_id: R1.into(),
                label: Some(".github/workflows/ci.yml::fmt".into()),
                command: Some("cargo".into()),
                worker_id: Some("mac".into()),
                outcome: "failed".into(),
                exit: Some("exit 1".into()),
                created_at_ms: NOW - 40_000,
                terminal_at_ms: Some(NOW - 9_000),
            }],
            succeeded: vec![
                MonitorSuccess {
                    run_id: R1.into(),
                    label: Some(".github/workflows/ci.yml::build".into()),
                },
                MonitorSuccess {
                    run_id: R1.into(),
                    label: Some(".github/workflows/ci.yml::check-lockfile".into()),
                },
            ],
            waiting: BTreeMap::from([
                (
                    "t3".into(),
                    vec![
                        wait("mac", "full", &[]),
                        wait("mini", "capability_mismatch", &["llvm-tools"]),
                        wait("s26", "unreached", &[]),
                    ],
                ),
                // t4 has no `task_waiting` event: the screen says `in line`.
            ]),
            resident_observed: true,
            display_names: BTreeMap::new(),
        }
    }

    fn view(s: Option<Snapshot>) -> View {
        View {
            snapshot: s,
            error: None,
            refresh: Duration::from_secs(1),
            utc_offset_s: 0,
            offset: 0,
            all: false,
        }
    }

    fn frame(v: &View, w: u16, h: u16) -> String {
        let mut t = Terminal::new(TestBackend::new(w, h)).unwrap();
        t.draw(|f| {
            draw(f, v);
        })
        .unwrap();
        let buf = t.backend().buffer().clone();
        (0..h)
            .map(|y| {
                let mut line = String::new();
                let mut x = 0;
                while x < w {
                    let symbol = buf[(x, y)].symbol();
                    line.push_str(symbol);
                    x += width_of(symbol).max(1) as u16;
                }
                line.trim_end().to_string()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn interval_is_finite_and_bounded() {
        assert_eq!(interval("0.2").unwrap(), Duration::from_millis(200));
        assert_eq!(interval("3600").unwrap(), Duration::from_secs(3600));
        for value in ["0", "-1", "NaN", "inf", "3601", "0.01", "bad"] {
            assert!(interval(value).is_err(), "{value}");
        }
    }

    #[test]
    fn queued_and_held_tasks_are_observed_without_exposing_the_command() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = CoordinatorStore::open(dir.path(), 1).unwrap();
        let run = RunId::generate();
        let queued = TaskId::generate();
        let held = TaskId::generate();
        store.create_run(&run, None, None, &json!({}), 1).unwrap();
        store
            .create_task(
                &queued,
                &run,
                &json!({"commands":[{"node_id":"main","argv":["/usr/bin/portool","exec","-e","never-show-this","--strict","--","/bin/echo","never-show-this"]}]}),
                2,
            )
            .unwrap();
        store
            .create_task(
                &held,
                &run,
                &json!({"ci":{"hold":true,"task":{"task_id":".github/workflows/ci.yml::test"}}}),
                3,
            )
            .unwrap();
        let reader = CoordinatorStore::open_read_only(dir.path()).unwrap();
        let tasks = reader.monitor_tasks(true).unwrap();
        assert_eq!(tasks.len(), 2);
        assert_eq!(tasks[0].task_id, queued.as_str());
        assert_eq!(tasks[0].label.as_deref(), Some("main"));
        assert_eq!(tasks[0].state, "queued");
        assert_eq!(tasks[0].command.as_deref(), Some("echo [portool]"));
        assert_eq!(tasks[0].attempt_created_at_ms, None);
        assert_eq!(tasks[1].state, "held");
        assert_eq!(
            tasks[1].label.as_deref(),
            Some(".github/workflows/ci.yml::test")
        );
        assert!(!serde_json::to_string(&tasks)
            .unwrap()
            .contains("never-show-this"));
        store.close_run(&run, 4).unwrap();
        assert!(reader.monitor_tasks(true).unwrap().is_empty());
    }

    #[test]
    fn open_runs_are_counted_with_their_origin_and_an_old_run_has_none() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = CoordinatorStore::open(dir.path(), 1).unwrap();
        let (new, old, closed) = (RunId::generate(), RunId::generate(), RunId::generate());
        store
            .create_run(
                &new,
                None,
                None,
                &json!({"origin":{"project":"belt-ci","branch":"main","host":"mac"}}),
                5,
            )
            .unwrap();
        store.create_run(&old, None, None, &json!({}), 4).unwrap();
        store
            .create_run(&closed, None, None, &json!({}), 3)
            .unwrap();
        for (i, run) in [&new, &new, &old].into_iter().enumerate() {
            store
                .create_task(
                    &TaskId::generate(),
                    run,
                    &json!({"ci":{"task":{"task_id":".github/workflows/ci.yml::x"}}}),
                    10 + i as u64,
                )
                .unwrap();
        }
        store.close_run(&closed, 6).unwrap();
        let reader = CoordinatorStore::open_read_only(dir.path()).unwrap();
        let tasks = reader.monitor_tasks(true).unwrap();
        let ask: Vec<String> = tasks.iter().map(|t| t.task_id.clone()).collect();
        let overview = reader.monitor_overview(&ask, None).unwrap();
        assert_eq!(overview.runs.len(), 2, "{:?}", overview.runs);
        assert_eq!(overview.runs[0].run_id, new.as_str());
        assert_eq!(overview.runs[0].tasks, 2);
        assert_eq!((overview.runs[0].done, overview.runs[0].failed), (0, 0));
        let origin = overview.runs[0].origin.as_ref().unwrap();
        assert_eq!(origin.project.as_deref(), Some("belt-ci"));
        assert_eq!(origin.host.as_deref(), Some("mac"));
        assert_eq!(overview.runs[1].origin, None);
        assert!(overview.failures.is_empty() && overview.succeeded.is_empty());
        assert!(overview.waiting.is_empty());
    }

    fn ci_task(store: &CoordinatorStore, run: &RunId, job: &str, ci: Value, at: u64) -> TaskId {
        let task = TaskId::generate();
        let mut ci = ci;
        ci["task"] = json!({"task_id": format!(".github/workflows/ci.yml::{job}")});
        store
            .create_task(&task, run, &json!({ "ci": ci }), at)
            .unwrap();
        task
    }

    /// A task of `run` with an attempt on `mac`: it runs, or it ended with
    /// `outcome`.
    fn placed(
        store: &CoordinatorStore,
        run: &RunId,
        job: &str,
        outcome: Option<Outcome>,
        at: u64,
    ) -> TaskId {
        let task = ci_task(store, run, job, json!({}), at);
        let aid = AttemptId::generate();
        store
            .create_attempt(
                NewAttempt {
                    attempt_id: aid.clone(),
                    task_id: task.clone(),
                    worker_id: WorkerId::parse("mac").unwrap(),
                    payload_hash: Digest::of_bytes(b"payload"),
                    permit_id: None,
                },
                at,
            )
            .unwrap();
        for state in [
            AttemptState::Preparing,
            AttemptState::Ready,
            AttemptState::Starting,
            AttemptState::Active,
        ] {
            store.transition_attempt(&aid, state, at).unwrap();
        }
        if let Some(outcome) = outcome {
            store
                .transition_attempt(&aid, AttemptState::Finalizing, at)
                .unwrap();
            store
                .finalize_attempt(&aid, Termination::new(outcome, None, None).unwrap(), at)
                .unwrap();
        }
        task
    }

    fn ids<'a>(items: impl IntoIterator<Item = &'a str>) -> BTreeSet<String> {
        items.into_iter().map(String::from).collect()
    }

    #[test]
    fn without_all_only_runs_with_a_task_going_on_or_still_to_be_placed_are_read() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = CoordinatorStore::open(dir.path(), 1).unwrap();
        let joined =
            |outcome: &str| json!({"dynamic_origin": true, "hold": true, "core_outcome": outcome});
        let [ended, origin_only, live, after_failure, expanding] =
            std::array::from_fn(|_| RunId::generate());
        for (i, run) in [&ended, &origin_only, &live, &after_failure, &expanding]
            .into_iter()
            .enumerate()
        {
            store
                .create_run(run, None, None, &json!({}), 10 + i as u64)
                .unwrap();
        }
        // Every task ended: the run stays open because one failed.
        placed(&store, &ended, "build", Some(Outcome::Succeeded), 20);
        let ended_failure = placed(&store, &ended, "test", Some(Outcome::Failed), 21);
        // A matrix whose variants ended: its joined origin stays `held`.
        placed(&store, &origin_only, "matrix#0", Some(Outcome::Failed), 22);
        let dead_origin = ci_task(&store, &origin_only, "matrix", joined("failure"), 23);
        // A run going on keeps its failures and successes on the screen; a
        // joined origin of it is not a waiting task.
        let running = placed(&store, &live, "unit", None, 24);
        let live_failure = placed(&store, &live, "fmt", Some(Outcome::Failed), 25);
        placed(&store, &live, "lint", Some(Outcome::Succeeded), 26);
        let live_origin = ci_task(&store, &live, "e2e", joined("success"), 27);
        // A job that needs a failed one is still released (its `if:` is
        // decided on the worker), and a matrix origin not joined yet waits.
        placed(&store, &after_failure, "check", Some(Outcome::Failed), 28);
        let needs_failed = ci_task(&store, &after_failure, "deploy", json!({"hold": true}), 29);
        let unjoined = ci_task(
            &store,
            &expanding,
            "matrix",
            json!({"dynamic_origin": true, "hold": true}),
            30,
        );
        let reader = CoordinatorStore::open_read_only(dir.path()).unwrap();

        let (tasks, overview) = monitored(&reader, false).unwrap();
        assert_eq!(
            ids(tasks.iter().map(|t| t.task_id.as_str())),
            ids([running.as_str(), needs_failed.as_str(), unjoined.as_str()])
        );
        let shown = [
            live.to_string(),
            after_failure.to_string(),
            expanding.to_string(),
        ];
        assert_eq!(
            ids(overview.runs.iter().map(|r| r.run_id.as_str())),
            ids(shown.iter().map(String::as_str))
        );
        let failed: BTreeSet<String> = overview
            .failures
            .iter()
            .map(|f| f.task_id.clone())
            .collect();
        assert!(failed.contains(live_failure.as_str()), "{failed:?}");
        assert!(!failed.contains(ended_failure.as_str()), "{failed:?}");
        assert_eq!(failed.len(), 2, "{failed:?}");
        assert!(overview.failures.iter().all(|f| shown.contains(&f.run_id)));
        assert_eq!(
            ids(overview.succeeded.iter().map(|s| s.run_id.as_str())),
            ids([live.as_str()])
        );
        let live_run = overview
            .runs
            .iter()
            .find(|r| r.run_id == live.as_str())
            .unwrap();
        assert_eq!((live_run.tasks, live_run.done, live_run.failed), (4, 2, 1));
        let s = Snapshot {
            tasks,
            runs: overview.runs,
            failures: overview.failures,
            succeeded: overview.succeeded,
            waiting: BTreeMap::new(),
            ..fixture()
        };
        let head = frame(&view(Some(s)), 110, 30);
        assert!(
            head.contains("▶ 1 running  … 2 waiting  ✗ 2 failed"),
            "{head}"
        );

        // `--all` reads every open run as before, with the joined origins.
        let (tasks, overview) = monitored(&reader, true).unwrap();
        assert_eq!(
            ids(tasks.iter().map(|t| t.task_id.as_str())),
            ids([
                running.as_str(),
                needs_failed.as_str(),
                unjoined.as_str(),
                dead_origin.as_str(),
                live_origin.as_str()
            ])
        );
        assert_eq!(overview.runs.len(), 5);
        let failed: BTreeSet<String> = overview
            .failures
            .iter()
            .map(|f| f.task_id.clone())
            .collect();
        assert!(failed.contains(ended_failure.as_str()), "{failed:?}");
        assert_eq!(failed.len(), 4, "{failed:?}");
    }

    #[test]
    fn runs_that_ended_long_ago_do_not_take_the_places_of_a_run_going_on() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = CoordinatorStore::open(dir.path(), 1).unwrap();
        // The run going on is older than every ended one, and its failure
        // newer than all of theirs: both bounds are taken by the ended runs.
        let live = RunId::generate();
        store.create_run(&live, None, None, &json!({}), 1).unwrap();
        placed(&store, &live, "unit", None, 5_000);
        let failure = placed(&store, &live, "fmt", Some(Outcome::Failed), 5_001);
        for i in 0..=MONITOR_RUNS as u64 {
            let run = RunId::generate();
            store
                .create_run(&run, None, None, &json!({}), 100 + i)
                .unwrap();
            placed(&store, &run, "a", Some(Outcome::Failed), 1_000 + 2 * i);
            placed(&store, &run, "b", Some(Outcome::Failed), 1_001 + 2 * i);
        }
        let reader = CoordinatorStore::open_read_only(dir.path()).unwrap();
        let (_, every) = monitored(&reader, true).unwrap();
        assert!(every.runs.iter().all(|r| r.run_id != live.as_str()));
        assert!(every.failures.iter().all(|f| f.task_id != failure.as_str()));

        let (_, overview) = monitored(&reader, false).unwrap();
        assert_eq!(overview.runs.len(), 1);
        assert_eq!(overview.runs[0].run_id, live.as_str());
        assert_eq!(overview.failures.len(), 1);
        assert_eq!(overview.failures[0].task_id, failure.as_str());
    }

    #[test]
    fn the_latest_waiting_decision_of_a_task_is_read_with_its_reasons() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = CoordinatorStore::open(dir.path(), 1).unwrap();
        let run = RunId::generate();
        let task = TaskId::generate();
        store.create_run(&run, None, None, &json!({}), 1).unwrap();
        store
            .create_task(
                &task,
                &run,
                &json!({"ci":{"task":{"task_id":".github/workflows/ci.yml::doc"}}}),
                2,
            )
            .unwrap();
        use crate::scheduler::decide::{Decision, Excluded, Exclusion, Rules, Why};
        let waiting = |why: Exclusion, unmet: Vec<&str>| {
            let decision = Decision {
                winner: None,
                why: Why::NoCandidate,
                compared: vec![],
                excluded: vec![Excluded {
                    unmet: unmet.into_iter().map(String::from).collect(),
                    worker_id: WorkerId::parse("mini").unwrap(),
                    why,
                }],
                rules: Rules {
                    priority_step_ms: 1,
                    tie_window_ms: 1,
                    forecast_ttl_ms: 1,
                },
            };
            json!({"task": task.as_str(), "decision": decision})
        };
        store
            .append_event(
                Some(&run),
                None,
                "task_waiting",
                &waiting(Exclusion::Full, vec![]),
                3,
            )
            .unwrap();
        store
            .append_event(
                Some(&run),
                None,
                "task_waiting",
                &waiting(Exclusion::CapabilityMismatch, vec!["llvm-tools"]),
                4,
            )
            .unwrap();
        let reader = CoordinatorStore::open_read_only(dir.path()).unwrap();
        let overview = reader.monitor_overview(&[task.to_string()], None).unwrap();
        let reasons = &overview.waiting[task.as_str()];
        assert_eq!(reasons.len(), 1, "{:?}", overview.waiting);
        assert_eq!(
            (reasons[0].worker_id.as_str(), reasons[0].why.as_str()),
            ("mini", "capability_mismatch")
        );
        assert_eq!(reasons[0].unmet, vec!["llvm-tools"]);
        // Only the asked tasks are read.
        assert!(reader
            .monitor_overview(&[], None)
            .unwrap()
            .waiting
            .is_empty());
    }

    #[test]
    fn a_ci_label_names_the_workflow_file_and_the_job() {
        assert_eq!(
            split_label(".github/workflows/ci.yml::coverage"),
            (Some("ci.yml"), "coverage")
        );
        assert_eq!(
            split_label(".ci/workflows/ci.yml::test#1"),
            (Some("ci.yml"), "test#1")
        );
        assert_eq!(
            split_label("ci.yml::fmt+clippy"),
            (Some("ci.yml"), "fmt+clippy")
        );
        // Without `::` the first `/` splits, as before.
        assert_eq!(
            split_label("ci.yml/test (a, b)"),
            (Some("ci.yml"), "test (a, b)")
        );
        assert_eq!(split_label("main"), (None, "main"));
    }

    #[test]
    fn reasons_are_short_and_wide_ones_list_every_worker() {
        let waits = vec![
            wait("mac", "full", &[]),
            wait("mini", "capability_mismatch", &["llvm-tools"]),
            wait("s26", "unreached", &[]),
            wait("air", "source_pending", &["source not delivered yet"]),
        ];
        assert_eq!(reasons(&waits, &BTreeMap::new(), false), "mac full");
        assert_eq!(
            reasons(&waits, &BTreeMap::new(), true),
            "mac full · mini no llvm-tools · s26 unreached · air has no source yet"
        );
        let names = BTreeMap::from([("mini".to_string(), "mini-1".to_string())]);
        assert_eq!(
            reasons(&waits, &names, true),
            "mac full · mini-1 no llvm-tools · s26 unreached · air has no source yet"
        );
        assert_eq!(reasons(&[], &BTreeMap::new(), true), "");
    }

    #[test]
    fn truncation_counts_display_width_and_ends_in_an_ellipsis() {
        assert_eq!(truncate("abcdef", 4), "abc…");
        assert_eq!(truncate("あいうえ", 5), "あい…");
        assert_eq!(truncate("あいう", 6), "あいう");
        assert_eq!(truncate("abc", 0), "");
        assert_eq!(truncate("abc", 1), "…");
        assert_eq!(short_id("01JDX3K9Q2M8V7T4R6B1N5C7K2"), "01JDX…7K2");
        assert_eq!(short_id("run_01JDX3K9Q2M8V7T4R6B1N5C7K2"), "01JDX…7K2");
        assert_eq!(short_id("short"), "short");
    }

    #[test]
    fn the_clock_and_spans_are_formatted() {
        assert_eq!(clock(1_000_000_000_000 + 3_000, 0), "01:46:43");
        assert_eq!(clock(1_000_000_000_000, 9 * 3600), "10:46:40");
        assert_eq!(span_text(12_000), "12s");
        assert_eq!(span_text(252_000), "4m12s");
        assert_eq!(span_text(3_720_000), "1h02m");
    }

    #[test]
    fn the_screen_at_80_by_24_is_fixed() {
        let out = frame(&view(Some(fixture())), 80, 24);
        assert_eq!(
            out,
            concat!(
            "belt top  13:46:40  every 1s                ▶ 5 running  … 2 waiting  ✗ 1 failed\n",
            "─ members ──────────────────────────────────────────────────────────────────────\n",
            " ● mac  connected    10 cores  32 GiB  ▶ 4  belt-ci 3 · portool 1\n",
            " ● mini connected     8 cores  16 GiB  ▶ 1  portool 1\n",
            " ○ s26  disconnected        -       -\n",
            "─ runs ─────────────────────────────────────────────────────────────────────────\n",
            " belt-ci main                 exec   01JDY…9QX                   0/1         12s\n",
            "  ▶ main           mac  cargo starting    12s\n",
            " belt-ci fix/top-redesign-wi… ci.yml 01JDX…7K2                   3/7  ✗ 1  4m12s\n",
            "  ▶ test#1         mac  cargo active    3m05s\n",
            "  ▶ clippy         mac  cargo active    1m40s\n",
            "  … coverage       -    cargo queued    2m10s  mac full\n",
            "  … doc            -    cargo queued    2m10s  in line\n",
            "  ✗ fmt            mac  cargo exit 1      31s\n",
            " portool main                 ci.yml 01JDZ…3MP                   5/7       1m02s\n",
            "  ▶ e2e#0          mini cargo active      58s\n",
            "  ▶ unit           mac  cargo active      41s\n",
            "─ uncertain ────────────────────────────────────────────────────────────────────\n",
            "  ? portool · lint mini echo  unknown   5m02s\n",
            "\n",
            "\n",
            "\n",
            "\n",
            " ↑↓ scroll  q quit",
        )
        );
    }

    #[test]
    fn a_wide_terminal_shows_ids_submission_and_every_reason() {
        let out = frame(&view(Some(fixture())), 140, 32);
        println!("{out}");
        assert!(out.contains(R1), "{out}");
        assert!(out.contains("from this machine"), "{out}");
        assert!(out.contains("from mini"), "{out}");
        assert!(
            out.contains("mac full · mini no llvm-tools · s26 unreached"),
            "{out}"
        );
        assert!(out.contains("✓ build · check-lockfile"), "{out}");
        assert!(out.contains("failed · exit 1"), "{out}");
        assert!(out.contains("✗ 1 failed"), "{out}");
        assert!(
            out.contains("runs grouped by project, newest first"),
            "{out}"
        );
    }

    #[test]
    fn tiny_terminals_and_a_zero_height_do_not_panic_or_overflow() {
        for (w, h) in [
            (0, 0),
            (1, 1),
            (20, 3),
            (20, 0),
            (80, 0),
            (5, 24),
            (40, 10),
            (79, 24),
            (109, 24),
            (110, 24),
            (300, 5),
        ] {
            for snapshot in [Some(fixture()), None] {
                let out = frame(&view(snapshot), w, h);
                assert!(out.lines().count() <= usize::from(h.max(1)), "{w}x{h}");
                assert!(
                    out.lines().all(|l| width_of(l) <= usize::from(w)),
                    "{w}x{h}: {out}"
                );
            }
        }
        let out = frame(&view(Some(fixture())), 20, 3);
        assert!(out.lines().next().unwrap().starts_with("belt top"), "{out}");
    }

    #[test]
    fn full_width_labels_and_long_branches_are_cut_by_display_width() {
        let mut s = fixture();
        s.tasks[0].label = Some("ci.yml/テストを全部まとめて走らせる長い名前のジョブ".into());
        s.runs[0].origin.as_mut().unwrap().branch = Some("fix/とても長いブランチ名".repeat(8));
        for w in [60u16, 80, 100, 140] {
            let out = frame(&view(Some(s.clone())), w, 30);
            assert!(
                out.lines().all(|l| width_of(l) <= usize::from(w)),
                "{w}: {out}"
            );
            assert!(out.contains('…'), "{w}: {out}");
        }
    }

    #[test]
    fn a_run_without_a_record_is_shown_with_dashes() {
        let mut s = fixture();
        s.runs = vec![];
        let out = frame(&view(Some(s)), 80, 24);
        assert!(
            out.lines()
                .any(|l| l.trim_start().starts_with("- ") && l.contains("exec")
                    || l.contains("ci.yml")),
            "{out}"
        );
        assert!(
            out.lines()
                .any(|l| l.starts_with(" -") && l.contains("ci.yml")),
            "{out}"
        );
    }

    #[test]
    fn without_a_resident_the_screen_says_states_are_last_recorded() {
        let mut s = fixture();
        s.resident_observed = false;
        for state in s.workers.values_mut() {
            *state = "unknown";
        }
        let out = frame(&view(Some(s)), 100, 24);
        assert!(
            out.contains("resident unavailable; task states are last recorded"),
            "{out}"
        );
        assert!(out.contains("○"), "{out}");
    }

    #[test]
    fn with_no_tasks_the_screen_says_there_are_no_open_runs() {
        let mut s = fixture();
        s.tasks.clear();
        s.runs.clear();
        s.failures.clear();
        s.succeeded.clear();
        s.waiting.clear();
        let mut v = view(Some(s));
        let out = frame(&v, 80, 24);
        assert!(
            out.contains("no runs going on or waiting; belt top --all shows every open run"),
            "{out}"
        );
        assert!(!out.contains("no open runs"), "{out}");
        assert!(
            out.contains("0 running") && out.contains("0 waiting") && out.contains("0 failed"),
            "{out}"
        );
        assert!(!out.contains("uncertain"), "{out}");
        v.all = true;
        let out = frame(&v, 80, 24);
        assert!(out.contains("no open runs"), "{out}");
        assert!(!out.contains("--all"), "{out}");
    }

    #[test]
    fn a_read_error_is_shown_in_the_heading() {
        let mut v = view(Some(fixture()));
        v.error = Some("cannot read\x1b[2J".into());
        let out = frame(&v, 80, 24);
        assert!(
            out.lines().next().unwrap().contains("cannot read�[2J"),
            "{out}"
        );
        assert!(!out.chars().any(|c| c.is_control() && c != '\n'));
    }

    #[test]
    fn control_characters_in_labels_never_reach_the_screen() {
        let mut s = fixture();
        s.tasks[0].label = Some("ci.yml/label\n\x1b[2J".into());
        s.runs[0].origin.as_mut().unwrap().project = Some("pro\x07ject".into());
        let out = frame(&view(Some(s)), 100, 24);
        assert!(
            out.contains("label��[2J") && out.contains("pro�ject"),
            "{out}"
        );
        assert!(!out.chars().any(|c| c.is_control() && c != '\n'));
    }

    #[test]
    fn a_worker_line_and_the_json_carry_its_cores_memory_and_the_new_keys() {
        let json = serde_json::to_value(fixture()).unwrap();
        assert_eq!(json["resources"]["mini"]["cpu_cores"], 8);
        assert_eq!(json["resources"]["mini"]["memory_bytes"], 8u64 << 31);
        assert_eq!(json["workers"]["mini"], "connected");
        assert_eq!(json["runs"][0]["failed"], 1);
        assert_eq!(json["failures"][0]["exit"], "exit 1");
        assert_eq!(json["waiting"]["t3"][0]["why"], "full");
        assert_eq!(json["tasks"][0]["attempt_created_at_ms"], NOW - 185_000);
        assert_eq!(json["local_worker"], "mac");
        // No display name: no key.
        assert!(json.get("display_names").is_none());
    }

    #[test]
    fn a_display_name_is_shown_while_the_json_keeps_the_worker_id() {
        let mut s = fixture();
        s.display_names = BTreeMap::from([
            ("mac".to_string(), "studio-1".to_string()),
            ("mini".to_string(), "mini-1".to_string()),
        ]);
        let out = frame(&view(Some(s.clone())), 140, 32);
        assert!(out.contains(" ● studio-1"), "{out}");
        assert!(out.contains(" ● mini-1"), "{out}");
        assert!(!out.contains(" ● mac "), "{out}");
        let json = serde_json::to_value(&s).unwrap();
        assert_eq!(json["workers"]["mac"], "connected");
        assert_eq!(json["local_worker"], "mac");
        assert_eq!(json["tasks"][0]["worker_id"], "mac");
        assert_eq!(json["display_names"]["mini"], "mini-1");
    }

    #[test]
    fn columns_are_sized_by_the_longest_member_name_and_always_separated() {
        let mut s = fixture();
        let long = WorkerId::parse("persistent-local").unwrap();
        s.workers.insert(long, "connected");
        s.tasks[0].worker_id = Some("persistent-local".into());
        // 80 columns: the member column is at most 10 wide, cut with an ellipsis.
        let out = frame(&view(Some(s.clone())), 80, 24);
        assert!(out.contains(" ● persistent-local connected"), "{out}");
        assert!(out.contains("persisten… cargo"), "{out}");
        // Wide: the member column takes up to 16.
        let out = frame(&view(Some(s)), 140, 32);
        assert!(out.contains(" ● persistent-local connected"), "{out}");
        assert!(out.contains("persistent-local cargo"), "{out}");
    }

    #[test]
    fn a_running_task_that_made_no_progress_says_for_how_long() {
        let mut s = fixture();
        let at = s
            .tasks
            .iter()
            .position(|t| t.label.as_deref().is_some_and(|l| l.ends_with("clippy")))
            .unwrap();
        s.tasks[at].stalled_since_ms = Some(NOW - 734_000);
        let out = frame(&view(Some(s.clone())), 80, 24);
        assert!(
            out.contains("active    1m40s  no progress for 12m14s"),
            "{out}"
        );
        let json = serde_json::to_value(&s.tasks[at]).unwrap();
        assert_eq!(json["stalled_since_ms"], NOW - 734_000);
        // Absent when it is not stalled.
        let json = serde_json::to_value(&s.tasks[0]).unwrap();
        assert!(json.get("stalled_since_ms").is_none());
    }

    #[test]
    fn a_running_task_past_twice_its_usual_time_says_slow_unless_it_is_stalled() {
        let mut s = fixture();
        let at = s
            .tasks
            .iter()
            .position(|t| t.label.as_deref().is_some_and(|l| l.ends_with("clippy")))
            .unwrap();
        let overrun = crate::service::overrun_notice::Overrun {
            elapsed_ms: 100_000,
            usual_p90_ms: 45_000,
            samples: 7,
        };
        s.tasks[at].overrun = Some(overrun);
        let out = frame(&view(Some(s.clone())), 80, 24);
        assert!(out.contains("active    1m40s  slow, usually 45s"), "{out}");
        let json = serde_json::to_value(&s.tasks[at]).unwrap();
        assert_eq!(
            json["overrun"],
            serde_json::json!({"elapsed_ms": 100_000, "usual_p90_ms": 45_000, "samples": 7})
        );
        assert!(serde_json::to_value(&s.tasks[0])
            .unwrap()
            .get("overrun")
            .is_none());
        // A stall says more.
        s.tasks[at].stalled_since_ms = Some(NOW - 734_000);
        let out = frame(&view(Some(s)), 80, 24);
        assert!(
            out.contains("active    1m40s  no progress for 12m14s"),
            "{out}"
        );
    }

    #[test]
    fn a_queued_task_without_a_waiting_event_says_in_line() {
        let out = frame(&view(Some(fixture())), 80, 24);
        assert!(
            out.contains("doc") && out.contains("queued    2m10s  in line"),
            "{out}"
        );
        assert!(out.contains("3/7  ✗ 1"), "{out}");
    }
}
