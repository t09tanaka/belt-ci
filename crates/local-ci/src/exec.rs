//! Running the plan: setup once, then every unit on its own thread.

mod native_step;

pub(crate) fn runner_os() -> &'static str {
    if cfg!(target_os = "macos") {
        "macOS"
    } else {
        "Linux"
    }
}

use crate::artifact::{self};
use crate::artifact_io;
use crate::context::ExecContext;
use crate::dag::{self, ExecutionTask};
use crate::expr::{self, Ctx, Status};
use crate::frozen::FrozenPlan;
use crate::matrix;
use crate::os_legs;
use crate::plan::{self, Plan, Unit};
use crate::port_lock;
use crate::setup::{
    self, PreparedHow, PreparedReceipt, PreparedSetup, PreparedStep, SetupRecipe, TemplateContext,
};
use crate::step_executor::{ScriptPipe, StepExecutor, StepRequest};
use crate::task::{self, combine, outcome_of, JobOutcome, JobStatus, TaskInputs, TaskResult};
use crate::workflow::{Job, Service, Step, Workflow};
use crate::workflow_commands;
use anyhow::{anyhow, bail, ensure, Context, Result};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "result", content = "reason", rename_all = "lowercase")]
pub enum Outcome {
    Pass,
    Fail,
    Skip(String),
    /// Could not be checked here (tool missing, docker down, unsupported construct, timeout).
    Error(String),
}

/// Local preparation and resource admission for a shell step, in seconds.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct StepTime {
    /// From step evaluation to handing the script to the shell executor.
    pub prepare_secs: f64,
    /// Queue duration accounted by the executor (also included in the job total).
    pub wait_queue_secs: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time: Option<StepTime>,
    pub label: String,
    #[serde(flatten)]
    pub outcome: Outcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit: Option<i32>,
    pub secs: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobResult {
    pub workflow: String,
    pub job: String,
    pub display: String,
    #[serde(flatten)]
    pub outcome: Outcome,
    pub secs: f64,
    pub steps: Vec<StepResult>,
    /// The run was cancelled while the job ran (its `outcome` is an error) or
    /// before it started (a skip). `needs.<id>.result` is `cancelled` then.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cancelled: bool,
    /// Where the time went. Absent for jobs that did not run and for reused results.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time: Option<JobTime>,
    /// What the job did with the build cache (see [`crate::build_cache`]).
    /// Absent when the cache was not used for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_cache: Option<crate::build_cache::JobCache>,
    /// Set when the job ran on the host although its `runs-on` names another
    /// OS, and no leg of the host's OS runs the same steps (see [`crate::os_legs`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os_note: Option<String>,
}

/// What a job waited for, and how long it really ran, in seconds.
///
/// `secs` of the job counts from the start of its steps and so holds the wait
/// for task-traffic-controller (`wait_queue_secs`); the other waits come before it. The waits
/// of a whole unit (`wait_lock_secs` for the repository lock, `wait_parallel_secs`
/// for a `--parallel` place) are charged to its first job, so that the sum over
/// jobs is not counted twice.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct JobTime {
    /// The job's own running, setup of its services and environment included:
    /// `secs` without `wait_queue_secs`.
    pub work_secs: f64,
    /// For the per-repository lock.
    pub wait_lock_secs: f64,
    /// For one of the `--containers` slots, shared by all runs on the machine.
    pub wait_slot_secs: f64,
    /// For task-traffic-controller to let a step start, summed over the steps.
    pub wait_queue_secs: f64,
    /// For one of the `--parallel` places of this run.
    pub wait_parallel_secs: f64,
    /// When the run began to handle the job, before any wait for it (UNIX
    /// epoch milliseconds; 0 when unknown). For the jobs of one unit, the
    /// moment the unit began to wait.
    #[serde(default)]
    pub requested_at_ms: u64,
    /// When the job's own execution began, after the lock, slot and
    /// `--parallel` waits (UNIX epoch milliseconds; 0 when unknown).
    #[serde(default)]
    pub started_at_ms: u64,
    /// When the job ended (UNIX epoch milliseconds; 0 when unknown).
    /// `finished_at_ms - started_at_ms` is about `work_secs + wait_queue_secs`.
    #[serde(default)]
    pub finished_at_ms: u64,
}

/// The wall clock as UNIX epoch milliseconds, for [`JobTime`].
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// The waits of a unit before any of its jobs started.
#[derive(Debug, Clone, Copy, Default)]
struct UnitWait {
    lock: f64,
    parallel: f64,
    /// When the unit began to wait (epoch ms; 0: not recorded).
    requested_at_ms: u64,
}

impl UnitWait {
    fn total(self) -> f64 {
        self.lock + self.parallel
    }
}

/// Charge the waits of a unit to its first job that ran (else its first).
fn charge(jobs: &mut [JobResult], w: UnitWait) {
    if w.requested_at_ms > 0 {
        // every job that ran was requested when its unit began to wait
        for t in jobs.iter_mut().filter_map(|j| j.time.as_mut()) {
            t.requested_at_ms = match t.requested_at_ms {
                0 => w.requested_at_ms,
                r => r.min(w.requested_at_ms),
            };
        }
    }
    if w.total() <= 0.0 {
        return;
    }
    let at = jobs.iter().position(|j| j.time.is_some()).unwrap_or(0);
    if let Some(j) = jobs.get_mut(at) {
        let secs = j.secs;
        let t = j.time.get_or_insert_with(|| JobTime {
            work_secs: secs,
            ..JobTime::default()
        });
        t.wait_lock_secs += w.lock;
        t.wait_parallel_secs += w.parallel;
        if t.requested_at_ms == 0 {
            t.requested_at_ms = w.requested_at_ms;
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct UnitResult {
    /// The unit of the plan this is the result of (index into its `units`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unit: Option<usize>,
    pub workflow: String,
    pub jobs: Vec<JobResult>,
    pub waited_secs: f64,
    /// Time spent copying the worktree for this unit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub copy_secs: Option<f64>,
    /// Where the reused result comes from (`abc1234, 2h ago`), when the unit did not run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cached: Option<String>,
    /// Each job of the unit as the jobs that need it saw it, in the order they
    /// ran. Empty for a reused result (which keeps no outputs).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub outcomes: Vec<JobOutcome>,
}

pub struct Opts {
    pub parallel: usize,
    pub traffic_controller: Option<PathBuf>,
    /// Runs every step in place of local-ci's own child process (and of
    /// `traffic_controller`); see [`crate::step_executor::StepExecutor`].
    pub executor: Option<Arc<dyn crate::step_executor::StepExecutor>>,
    /// Gives jobs that bind fixed ports a block of their own (`--no-portool` turns it off).
    pub portool: Option<PathBuf>,
    /// Exclusive jobs that may run at once, across all runs on the machine.
    pub containers: usize,
    pub job_timeout_min: f64,
    /// Leave the worktrees in place after the run (`--keep`).
    pub keep: bool,
    /// Where removed worktrees go before they are deleted in the background.
    pub trash: PathBuf,
    /// Run every leg of a matrix over `runs-on` labels, also the ones another
    /// OS than the host's would run with the same steps (`--all-os-legs`).
    pub all_os_legs: bool,
    /// Labels added to every service container this run starts, besides
    /// `local-ci=1` (`key`, `value`). A host that runs local-ci on behalf of
    /// others uses them to find and remove the containers of a run it lost;
    /// the command line passes none.
    pub container_labels: Vec<(String, String)>,
}

/// Where one attempt runs: the host paths the plan is materialized at. The
/// plan itself holds no path of the host.
#[derive(Clone, Debug)]
pub struct Workspace {
    /// The checkout of the planned commit the jobs run in.
    pub root: PathBuf,
    /// The repository that checkout belongs to; copies for parallel units are
    /// made from it.
    pub repo_root: PathBuf,
    /// Where logs and the run's artifacts go. It must be new and unique to
    /// this run: [`crate::execute_plan`] refuses one that already has
    /// artifacts, and two runs in one directory would share (and destroy) one
    /// artifact area. [`crate::claim_run_dir`] makes one.
    pub run_dir: PathBuf,
    /// The attempt's own tool directory (shims, scripts, installed tools).
    pub tools: PathBuf,
    /// Held while exclusive units run (the repository lock), unless
    /// `repository_lock` names another. Its directory holds the
    /// `--containers` slots: the machine's for `local-ci run`, and the
    /// attempt's for a host that gives each attempt one of its own (and
    /// limits its attempts by other means).
    pub lock_file: PathBuf,
    /// The directory of the locks that must hold across every run and attempt
    /// of the machine, not only this one: one per fixed host port a service
    /// publishes. A host that gives each attempt its own `lock_file` gives
    /// each its own directory too, so these cannot live beside it.
    pub shared_locks: PathBuf,
    /// The repository lock, when it is not `lock_file`: a host that gives each
    /// attempt its own `lock_file` names here one that every attempt of the
    /// repository on the machine shares. `None` takes `lock_file`.
    pub repository_lock: Option<PathBuf>,
}

pub struct Runner<'a> {
    selected: Option<(
        crate::driver::dispatch::Selection,
        crate::driver::PortableFacts,
    )>,
    pinned: Option<(
        &'a crate::source_execute::PinnedExecution<'a>,
        &'a crate::source_execute::PinnedWorkspace,
        &'a dyn crate::source_execute::PinnedWorkspaceProvider,
    )>,
    pub ctx: &'a ExecContext,
    pub fp: &'a FrozenPlan,
    /// The engine's view of the plan, worked out once from `fp`.
    pub plan: Plan,
    pub repo_root: PathBuf,
    pub wt: PathBuf,
    pub run_dir: PathBuf,
    pub tools: PathBuf,
    pub lock_file: PathBuf,
    pub shared_locks: PathBuf,
    pub repository_lock: Option<PathBuf>,
    pub slug: String,
    pub opts: Opts,
    /// The threads each job may use (see [`crate::cpu`]): its steps are told
    /// in `cpu::JOB_THREAD_ENV` and ask task-traffic-controller for that weight.
    /// `None` (the default): jobs are given what the executor's
    /// [`crate::step_executor::StepExecutor::job_threads`] says at each step,
    /// and without an executor are not limited.
    pub job_threads: Option<usize>,
    /// The build cache for `target/` of Rust jobs (see [`crate::build_cache`]).
    /// `None` (the default): jobs do not use it. `local-ci run` sets it.
    pub build_cache: Option<crate::build_cache::Settings>,
    /// The cache of the `node_modules` that install steps make (see
    /// [`crate::node_cache`]). `None` (the default): installs run as they are.
    pub node_cache: Option<crate::build_cache::Settings>,
    /// The `node_modules` the preparation of the pinned workspace put in
    /// `wt`, as they were before any step ran (see
    /// [`crate::node_cache::prepared`]). Empty for any other workspace.
    prepared_node_modules: BTreeMap<String, String>,
    /// `actions/cache` (see [`crate::action_cache`]). `None` (the default):
    /// its steps are skipped. `local-ci run` sets it.
    pub actions_cache: Option<crate::action_cache::Settings>,
    pub base_path: String,
    /// The keys of the steps that count as setup, from the plan alone.
    hoisted: plan::Hoist,
    /// What each task was told is prepared, and the context its template keys
    /// are made under.
    receipts: Option<(HashMap<String, PreparedReceipt>, TemplateContext)>,
    seq: Arc<AtomicUsize>,
    /// Copies that took a port block of their own.
    synced: Mutex<HashSet<PathBuf>>,
    docker_ok: OnceLock<Result<(), String>>,
    /// Why the units of a workflow (by index in the plan) are not run: an
    /// artifact step of it that cannot be run.
    refused: HashMap<usize, String>,
}

/// What the `node_modules` cache does with a step before it runs.
enum NodeStep {
    /// The step runs; `save` is the install to save after it passes, `note`
    /// why the cache was not used.
    Run {
        save: Option<Box<crate::node_cache::Ready>>,
        note: Option<String>,
    },
    /// `node_modules` was restored, with this note: the step does not run.
    Restored(String),
}

/// Two notes of a step as one.
fn join_notes(a: Option<String>, b: Option<String>) -> Option<String> {
    match (a, b) {
        (Some(a), Some(b)) => Some(format!("{a}; {b}")),
        (a, b) => a.or(b),
    }
}

/// What one job did with the build cache.
struct BuildCacheRun {
    key: String,
    /// what the key was made of, recorded in the entry the job saves
    inputs: crate::build_cache::KeyInputs,
    stat: crate::build_cache::JobCache,
    notes: Vec<String>,
    /// false when the job goes without the cache (only `notes` is left)
    active: bool,
}

impl BuildCacheRun {
    fn off(note: String) -> Self {
        BuildCacheRun {
            key: String::new(),
            inputs: Default::default(),
            stat: Default::default(),
            notes: vec![note],
            active: false,
        }
    }
}

/// What [`Runner::run_unit`] keeps of the shards of one split job until the job
/// has its outcome.
#[derive(Default)]
struct ShardHold {
    /// the job, as the plan names it
    job: String,
    /// what the shards that ran reported
    reports: Vec<crate::shard::ShardOutcome>,
    /// how the jobs of the shards ended (an error that kept a shard from
    /// running is a failed one)
    outcomes: Vec<JobOutcome>,
    /// the shards (task ids) done with: run, failed to run, or cancelled
    handled: BTreeSet<String>,
    /// the shards not to run
    cancel: BTreeSet<String>,
    /// a shard could not be run at all
    errored: bool,
    /// where the last result of the shards is in the unit's jobs
    last: Option<usize>,
    /// the job has its outcome
    done: bool,
}

/// The script of the step that runs the tests of the shard `ts`: its command,
/// built where the tests are (`root` is the working directory of the step).
pub(crate) fn shard_script(ts: &dag::TaskShard, root: &Path) -> Result<String, String> {
    use crate::shard::{adapters, Shard};
    let adapter = adapters::from_info(&ts.runner, &root.to_string_lossy())
        .ok_or_else(|| format!("no adapter for runner `{}`", ts.runner.runner))?;
    let inv = adapter.invoke(
        &Shard {
            index: ts.index,
            tests: ts.tests.clone(),
            load: 0,
        },
        ts.count,
        ts.mode,
    );
    adapters::script_of(&inv).ok_or_else(|| "a test name cannot be put in a command".to_string())
}

/// The descriptor a script holding the token is read from, and how a shell is
/// told to read it.
const PIPE_FD: i32 = 3;
const PIPE_SCRIPT: &str = "/dev/fd/3";

fn re(cell: &'static OnceLock<Regex>, pat: &str) -> &'static Regex {
    cell.get_or_init(|| Regex::new(pat).unwrap())
}

/// How long the last drain of a step's output may go on once the step is
/// over: a process that outlived it and keeps the pipe open must not hold the
/// step.
const LAST_DRAIN: Duration = Duration::from_secs(2);

/// Carry a step's output from `reader` through `masker` to `log` until the
/// pipe is closed, or `done` is set and the pipe is empty (or [`LAST_DRAIN`]
/// has passed since). Returns the values the output registered.
///
/// `spoke` is set once the raw output holds a line of the command's own
/// ([`command_spoke`]): the masker may hold bytes back for as long as no
/// more come, so the log cannot tell it in time.
///
/// A pipe still open when the step is over is held by a process the step
/// left running on purpose (a server a later step uses): its read end is
/// never closed under it, which would kill it by `SIGPIPE` on its next
/// write. A thread of its own goes on reading it to the end, into the same
/// log and through the same masker.
fn pump_output(
    reader: std::io::PipeReader,
    mut log: File,
    mut masker: crate::output_mask::OutputMasker,
    done: &AtomicBool,
    spoke: &AtomicBool,
) -> Vec<Vec<u8>> {
    use std::os::fd::AsRawFd;
    let fd = reader.as_raw_fd();
    // SAFETY: fcntl on a descriptor this function owns.
    unsafe {
        let fl = libc::fcntl(fd, libc::F_GETFL);
        libc::fcntl(fd, libc::F_SETFL, fl | libc::O_NONBLOCK);
    }
    let mut buf = vec![0u8; 64 * 1024];
    let mut deadline: Option<Instant> = None;
    // the raw output since the last line break, until the command spoke
    let mut line: Vec<u8> = Vec::new();
    let live = loop {
        // looked at before the read: one more read is made after `done`
        let finishing = done.load(Ordering::SeqCst);
        if finishing && deadline.is_none() {
            deadline = Some(Instant::now() + LAST_DRAIN);
        }
        match (&reader).read(&mut buf) {
            Ok(0) => break false,
            Ok(n) => {
                if !spoke.load(Ordering::SeqCst) {
                    line.extend_from_slice(&buf[..n]);
                    if command_spoke(&line) {
                        spoke.store(true, Ordering::SeqCst);
                        line = Vec::new();
                    } else if let Some(i) = line.iter().rposition(|&c| c == b'\n') {
                        line.drain(..=i);
                    }
                }
                let _ = log.write_all(&masker.push(&buf[..n]));
                if deadline.is_some_and(|d| Instant::now() >= d) {
                    break true;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if finishing {
                    // empty, and not closed: a writer lives on
                    break true;
                }
                let mut p = libc::pollfd {
                    fd,
                    events: libc::POLLIN,
                    revents: 0,
                };
                // SAFETY: one valid pollfd for the call's duration.
                unsafe { libc::poll(&mut p, 1, 50) };
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => break false,
        }
    };
    if live {
        let registered = masker.registered().to_vec();
        std::thread::spawn(move || drain_to_the_end(reader, log, masker));
        return registered;
    }
    let (rest, registered) = masker.finish();
    let _ = log.write_all(&rest);
    registered
}

/// Read `reader` until every writer is gone, masking into `log`; a failed
/// write to the log does not stop the reading.
fn drain_to_the_end(
    reader: std::io::PipeReader,
    mut log: File,
    mut masker: crate::output_mask::OutputMasker,
) {
    use std::os::fd::AsRawFd;
    let fd = reader.as_raw_fd();
    // SAFETY: fcntl on a descriptor this function owns.
    unsafe {
        let fl = libc::fcntl(fd, libc::F_GETFL);
        libc::fcntl(fd, libc::F_SETFL, fl & !libc::O_NONBLOCK);
    }
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        match (&reader).read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                let _ = log.write_all(&masker.push(&buf[..n]));
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => break,
        }
    }
    let _ = log.write_all(&masker.finish().0);
}

/// Read the workflow commands of a step's log (see [`crate::workflow_commands`])
/// and write it again with what is to be masked written `***`: the values of
/// `scanner` and those the step registered with `::add-mask::`. The file is
/// replaced only when a line changed; a line that is not UTF-8 is kept as it
/// was unless a value is masked in it.
fn scan_log(path: &Path, mut scanner: workflow_commands::Scanner) -> workflow_commands::Scan {
    use std::io::{BufRead, BufReader, Write};
    let Ok(file) = File::open(path) else {
        return scanner.finish();
    };
    let tmp = path.with_extension("log.masking");
    let mut out = match OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp)
    {
        Ok(f) => Some(std::io::BufWriter::new(f)),
        Err(_) => None,
    };
    let mut changed = false;
    let mut reader = BufReader::new(file);
    let mut raw = Vec::new();
    loop {
        raw.clear();
        match reader.read_until(b'\n', &mut raw) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        let (body, end): (&[u8], &[u8]) = match raw.strip_suffix(b"\r\n") {
            Some(b) => (b, b"\r\n"),
            None => match raw.strip_suffix(b"\n") {
                Some(b) => (b, b"\n"),
                None => (&raw[..], b""),
            },
        };
        let text = String::from_utf8_lossy(body);
        let line = scanner.line(&text);
        let same = line == text;
        changed |= !same;
        if let Some(w) = out.as_mut() {
            let ok = if same {
                w.write_all(body)
            } else {
                w.write_all(line.as_bytes())
            };
            if ok.and_then(|()| w.write_all(end)).is_err() {
                out = None;
            }
        }
    }
    let written = out.is_some_and(|mut w| w.flush().is_ok());
    if changed && written {
        let _ = fs::rename(&tmp, path);
    } else {
        let _ = fs::remove_file(&tmp);
    }
    scanner.finish()
}

/// The text of the file `rel` names in the workspace `ws`, when it is one: a
/// relative path that stays in the workspace, also once links are followed.
pub(crate) fn read_in_workspace(ws: &Path, rel: &str) -> Option<String> {
    let rel = crate::repo_path::normalize(rel)?;
    let root = fs::canonicalize(ws).ok()?;
    let real = fs::canonicalize(ws.join(rel)).ok()?;
    if !real.starts_with(&root) {
        return None;
    }
    fs::read_to_string(real).ok()
}

/// `actions/checkout` in a workspace that already holds the commit: another
/// repository is not checked out; a `path` gets a link to the workspace (so
/// `working-directory: <path>` finds the files); `submodules` must already
/// be in the source.
fn checkout_step(
    ws: &Path,
    cm: &Map<String, Value>,
    with: &dyn Fn(&str) -> Option<String>,
) -> (Outcome, Option<String>) {
    let own = cm
        .get("github")
        .and_then(|g| g.get("repository"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if let Some(repo) = with("repository") {
        if !repo.eq_ignore_ascii_case(own) {
            return (
                Outcome::Skip(format!("checkout of another repository ({repo})")),
                None,
            );
        }
    }
    let root = match fs::canonicalize(ws) {
        Ok(r) => r,
        Err(e) => return (Outcome::Error(format!("checkout: {e}")), None),
    };
    let mut notes = Vec::new();
    if let Some(path) = with("path") {
        let Some(rel) = crate::repo_path::normalize(&path) else {
            return (
                Outcome::Error(format!(
                    "checkout: path `{path}` is not inside the workspace"
                )),
                None,
            );
        };
        let outside = || {
            (
                Outcome::Error(format!(
                    "checkout: path `{path}` is not inside the workspace"
                )),
                None,
            )
        };
        let dst = ws.join(&rel);
        if fs::symlink_metadata(&dst).is_ok() {
            // there already: a link to the workspace, or a directory in it
            match fs::canonicalize(&dst) {
                Ok(real) if real == root => notes.push(format!("{rel} is the workspace")),
                Ok(real) if real.starts_with(&root) => {
                    notes.push(format!("{rel} is already there (not checked out again)"))
                }
                _ => return outside(),
            }
        } else {
            // the deepest directory on the way that is there must be in the
            // workspace (a link in the commit could lead out) before any is made
            let parent = crate::repo_path::parent(&rel);
            let mut existing = ws.join(parent);
            while fs::symlink_metadata(&existing).is_err() {
                if !existing.pop() {
                    return outside();
                }
            }
            if !fs::canonicalize(&existing).is_ok_and(|r| r.starts_with(&root)) {
                return outside();
            }
            let parent_dir = ws.join(parent);
            let made = fs::create_dir_all(&parent_dir).and_then(|()| fs::canonicalize(&parent_dir));
            if !made.is_ok_and(|real| real.starts_with(&root)) {
                return outside();
            }
            let depth = rel.matches('/').count();
            let target = if depth == 0 {
                ".".to_string()
            } else {
                vec![".."; depth].join("/")
            };
            if let Err(e) = std::os::unix::fs::symlink(&target, &dst) {
                return (
                    Outcome::Error(format!("checkout: path `{path}`: {e}")),
                    None,
                );
            }
            notes.push(format!("{rel} is the workspace"));
        }
    }
    if with("submodules").is_some_and(|v| crate::setup_actions::truthy(&v)) {
        let declared = read_in_workspace(ws, ".gitmodules")
            .map(|t| crate::setup_actions::submodule_paths(&t))
            .unwrap_or_default();
        let missing: Vec<String> = declared
            .into_iter()
            .filter(|p| {
                crate::repo_path::normalize(p).is_none_or(|rel| {
                    fs::read_dir(ws.join(rel))
                        .map(|mut d| d.next().is_none())
                        .unwrap_or(true)
                })
            })
            .collect();
        if !missing.is_empty() {
            return (
                Outcome::Error(format!(
                    "checkout: submodule {} is not in the source (check it out before the run)",
                    missing.join(", ")
                )),
                None,
            );
        }
        notes.push("submodules are in the source".into());
    }
    if notes.is_empty() {
        (Outcome::Skip("checkout".into()), None)
    } else {
        (
            Outcome::Pass,
            Some(format!("checkout: {}", notes.join("; "))),
        )
    }
}

/// The longest `$GITHUB_STEP_SUMMARY` kept, as on GitHub (1 MiB).
pub const MAX_STEP_SUMMARY: u64 = 1024 * 1024;

/// Keep what a step wrote to `$GITHUB_STEP_SUMMARY` (`from`) beside its log,
/// as `<log>.summary.md`, masked, and at most [`MAX_STEP_SUMMARY`] bytes of it.
/// The note for the step; `None` when it wrote nothing.
fn keep_summary(from: &Path, log: &Path, scanner: &workflow_commands::Scanner) -> Option<String> {
    let file = File::open(from).ok()?;
    let mut bytes = Vec::new();
    file.take(MAX_STEP_SUMMARY + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    let over = bytes.len() as u64 > MAX_STEP_SUMMARY;
    bytes.truncate(MAX_STEP_SUMMARY as usize);
    let text = String::from_utf8_lossy(&bytes);
    if text.trim().is_empty() {
        return None;
    }
    let to = log.with_extension("summary.md");
    write_private(&to, &scanner.mask(&text)).ok()?;
    let name = to.file_name().map(|n| n.to_string_lossy().into_owned())?;
    Some(if over {
        format!("step summary {name} (cut at 1 MiB)")
    } else {
        format!("step summary {name}")
    })
}

fn slug_of(s: &str) -> String {
    let mut out: String = s
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    while out.contains("--") {
        out = out.replace("--", "-");
    }
    out.trim_matches('-').chars().take(40).collect()
}

pub fn strip_ansi(s: &str) -> String {
    static R: OnceLock<Regex> = OnceLock::new();
    re(&R, r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07]*\x07|\r")
        .replace_all(s, "")
        .into_owned()
}

/// The last `n` non-empty lines of a log, without colour codes.
pub fn tail(path: &Path, n: usize) -> Vec<String> {
    let mut f = match File::open(path) {
        Ok(f) => f,
        Err(_) => return vec![],
    };
    let len = f.metadata().map(|m| m.len()).unwrap_or(0);
    let start = len.saturating_sub(256 * 1024);
    let _ = f.seek(SeekFrom::Start(start));
    let mut buf = Vec::new();
    let _ = f.read_to_end(&mut buf);
    let text = strip_ansi(&String::from_utf8_lossy(&buf));
    let lines: Vec<String> = text
        .lines()
        .filter(|l| !l.trim().is_empty() && !is_controller_line(l))
        .map(String::from)
        .collect();
    lines[lines.len().saturating_sub(n)..].to_vec()
}

/// How a step's command ended. A signal is `Code(128 + signal)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    Code(i32),
    Timeout,
    Cancelled,
}

struct Semaphore {
    free: Mutex<usize>,
    cv: Condvar,
}

impl Semaphore {
    fn acquire(&self) {
        let mut f = self.free.lock().unwrap();
        while *f == 0 {
            f = self.cv.wait(f).unwrap();
        }
        *f -= 1;
    }
    fn release(&self) {
        *self.free.lock().unwrap() += 1;
        self.cv.notify_one();
    }
}

/// Compose projects a script brings up: `-p name` / `--project-name name` on a
/// `docker compose` / `docker-compose` command line, or `COMPOSE_PROJECT_NAME=name`.
pub fn compose_projects(script: &str) -> Vec<String> {
    static FLAG: OnceLock<Regex> = OnceLock::new();
    static ENV: OnceLock<Regex> = OnceLock::new();
    let flag = re(
        &FLAG,
        r"(?:^|\s)(?:-p|--project-name)(?:\s+|=)[\x22']?([A-Za-z0-9][A-Za-z0-9_-]*)",
    );
    let env = re(
        &ENV,
        r"\bCOMPOSE_PROJECT_NAME=[\x22']?([A-Za-z0-9][A-Za-z0-9_-]*)",
    );
    let mut out: Vec<String> = env
        .captures_iter(&script.replace("\\\n", " "))
        .map(|c| c[1].to_string())
        .collect();
    for cmd in compose_commands(script) {
        out.extend(
            flag.captures_iter(compose_globals(&cmd))
                .map(|c| c[1].to_string()),
        );
    }
    let mut seen = HashSet::new();
    out.retain(|p| seen.insert(p.clone()));
    out
}

/// The longest name handed to task-traffic-controller's `top`.
const RUN_LABEL_MAX: usize = 60;

/// `workflow / job / step`, for task-traffic-controller's `top`. At most `RUN_LABEL_MAX`
/// characters: the step is cut first, then the whole name.
fn run_label(workflow: &str, job: &str, step: &str) -> String {
    let clip = |s: &str, max: usize| -> String {
        let one_line = s.split_whitespace().collect::<Vec<_>>().join(" ");
        if one_line.chars().count() <= max {
            return one_line;
        }
        let head: String = one_line.chars().take(max.saturating_sub(1)).collect();
        format!("{head}…")
    };
    let head = format!("{} / {} / ", clip(workflow, 100), clip(job, 100));
    let room = RUN_LABEL_MAX.saturating_sub(head.chars().count());
    // keep at least a few characters of the step when the front part is long
    let step = clip(step, room.max(8));
    clip(&format!("{head}{step}"), RUN_LABEL_MAX)
}

/// The prefix task-traffic-controller puts on its own output lines. The one
/// place that knows it.
const CONTROLLER_PREFIX: &str = "task-traffic-controller: ";

/// A line of task-traffic-controller's own output, not the command's.
fn is_controller_line(line: &str) -> bool {
    line.starts_with(CONTROLLER_PREFIX)
}

/// Whether `b`, a step's log read from the start of a line, holds output of the
/// command's own: a line that is not task-traffic-controller's. The line not
/// finished yet counts too, unless it is, or may still become, one of
/// task-traffic-controller's: it writes a line and its newline apart, so a
/// read may end between them. The caller reads that line again from its
/// start, so the next read never begins with the bare newline.
fn command_spoke(b: &[u8]) -> bool {
    let text = String::from_utf8_lossy(b);
    let mut lines = text.split('\n');
    let rest = lines.next_back().unwrap_or_default();
    lines.any(|l| !is_controller_line(l))
        || !rest.is_empty() && !is_controller_line(rest) && !CONTROLLER_PREFIX.starts_with(rest)
}

/// Its ledger lock timing out, so the command never ran.
fn is_ledger_timeout_line(line: &str) -> bool {
    line.strip_prefix(CONTROLLER_PREFIX)
        .is_some_and(|r| r.starts_with("ledger: timed out"))
}

/// The log written since `from` holds only task-traffic-controller's own lines, ending in its
/// ledger lock timing out: the command itself never ran.
fn ledger_timed_out(log: &Path, from: u64) -> bool {
    let Ok(mut f) = File::open(log) else {
        return false;
    };
    let mut b = Vec::new();
    if f.seek(SeekFrom::Start(from)).is_err() || f.read_to_end(&mut b).is_err() {
        return false;
    }
    let text = String::from_utf8_lossy(&b);
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    lines.iter().all(|l| is_controller_line(l)) && lines.iter().any(|l| is_ledger_timeout_line(l))
}

/// Each `docker compose` command line of a script, cut at the next command.
fn compose_commands(script: &str) -> Vec<String> {
    let joined = script.replace("\\\n", " ");
    let mut out = Vec::new();
    for line in joined.lines() {
        for marker in ["docker compose", "docker-compose"] {
            for (at, _) in line.match_indices(marker) {
                let rest = &line[at + marker.len()..];
                out.push(
                    rest.split(['|', ';', '&'])
                        .next()
                        .unwrap_or(rest)
                        .to_string(),
                );
            }
        }
    }
    out
}

/// The Compose files the script's `docker compose` commands read: their `-f`
/// files, or the default names. None for a file named by a variable.
fn compose_files(script: &str) -> Vec<Option<String>> {
    static WORD: OnceLock<Regex> = OnceLock::new();
    let mut out = Vec::new();
    for cmd in compose_commands(script) {
        let words: Vec<&str> = re(&WORD, r"\S+")
            .find_iter(compose_globals(&cmd))
            .map(|m| m.as_str())
            .collect();
        let mut named = false;
        for (i, w) in words.iter().enumerate() {
            let file = match *w {
                "-f" | "--file" => words.get(i + 1).copied(),
                w => w.strip_prefix("--file="),
            };
            if let Some(f) = file {
                named = true;
                let f = f.trim_matches(['"', '\'']);
                out.push((!f.contains('$')).then(|| f.to_string()));
            }
        }
        if !named {
            for f in [
                "compose.yaml",
                "compose.yml",
                "docker-compose.yaml",
                "docker-compose.yml",
            ] {
                out.push(Some(f.to_string()));
            }
        }
    }
    out
}

/// A Compose file that pins a container name or a host port.
fn compose_fixed(text: &str) -> bool {
    static R: OnceLock<Regex> = OnceLock::new();
    re(
        &R,
        r#"(?m)^\s*container_name\s*:|^\s*-\s*["']?(\d{1,3}(\.\d{1,3}){3}:)?\d{2,5}:\d|^\s*published\s*:\s*["']?\d"#,
    )
    .is_match(text)
}

/// `docker run` with a fixed name or host port.
fn docker_run_fixed(script: &str) -> bool {
    static RUN: OnceLock<Regex> = OnceLock::new();
    static FIXED: OnceLock<Regex> = OnceLock::new();
    let fixed = re(
        &FIXED,
        r#"\s--name[=\s]|\s(-p|--publish)[=\s]+["']?(\d{1,3}(\.\d{1,3}){3}:)?\d{2,5}:"#,
    );
    re(&RUN, r"docker\s+(container\s+)?run\b[^|;&\n]*")
        .find_iter(&script.replace("\\\n", " "))
        .any(|m| fixed.is_match(m.as_str()))
}

/// The part of a `docker compose` command line before its subcommand (`up`,
/// `exec`, ...). Only there is `-p` the project: `exec db mkdir -p tmp` is not.
fn compose_globals(args: &str) -> &str {
    // options of `docker compose` itself that take a value
    const VALUED: [&str; 10] = [
        "-f",
        "--file",
        "-p",
        "--project-name",
        "--env-file",
        "--profile",
        "--project-directory",
        "--ansi",
        "--parallel",
        "--progress",
    ];
    static WORD: OnceLock<Regex> = OnceLock::new();
    let mut value_next = false;
    for m in re(&WORD, r"\S+").find_iter(args) {
        let t = m.as_str();
        if t == "\\" {
            continue;
        }
        if value_next {
            value_next = false;
        } else if t.starts_with('-') {
            value_next = VALUED.contains(&t);
        } else {
            return &args[..m.start()];
        }
    }
    args
}

/// Put in front of PATH for the run. Every job shares one checkout, and `npm ci`
/// deletes `node_modules` before installing, so a job installing a directory
/// (directly or from a script) would break another job running there. A
/// directory is installed once per run and lockfile; later installs are no-ops.
/// In a unit's copy `node_modules` holds links into setup's, which the other
/// units read: a command that writes into it first makes the copy's its own.
///
/// [`NpmShim::script`] puts `real`, `self`, `bin` and `drop` in front of it.
/// When `bin` is set it goes on the PATH of `real` right after the wrapper's
/// directory (`self`, matched as a file, so another spelling of it counts
/// too), or first when PATH does not have it. When `drop` is set the
/// wrapper's directory leaves that PATH.
const NPM_SHIM: &str = r#"if [ -n "$bin$drop" ]; then
  set -f
  o=
  put=
  IFS=:
  for d in $PATH; do
    [ -n "$d" ] || continue
    if [ "$d" -ef "$self" ]; then
      [ -n "$drop" ] && continue
      o="${o:+$o:}$d"
      if [ -n "$bin" ] && [ -z "$put" ]; then o="$o:$bin"; put=1; fi
    else
      o="${o:+$o:}$d"
    fi
  done
  unset IFS
  set +f
  if [ -n "$bin" ] && [ -z "$put" ]; then o="$bin${o:+:$o}"; fi
  PATH=$o
  export PATH
fi
own() {
  [ -f node_modules/.local-ci-shared ] || return 0
  t=$(cat node_modules/.local-ci-shared)
  rm -rf .node_modules.local-ci
  cp -cR "$t" .node_modules.local-ci 2>/dev/null || cp -a --reflink=auto "$t" .node_modules.local-ci || exit 1
  rm -rf node_modules && mv .node_modules.local-ci node_modules
}
sub="$1"
case "$sub" in
  ci|install|i) ;;
  rebuild|rb|uninstall|un|remove|r|update|up|link|ln|prune|dedupe|ddp) own; exec "$real" "$@" ;;
  *) exec "$real" "$@" ;;
esac
shift
for a in "$@"; do
  case "$a" in
    -*) ;;
    *) own; exec "$real" "$sub" "$@" ;;
  esac
done
dir=$(pwd -P)
ws=$(cd "${GITHUB_WORKSPACE:-/}" 2>/dev/null && pwd -P)
sum=$(cksum package-lock.json 2>/dev/null | cut -d' ' -f1)
# relative to the workspace, so a unit's copy of the worktree keeps setup's marks
key=$(printf '%s' "${dir#"$ws"}$LOCAL_CI_INSTALL_SCOPE" | cksum | cut -d' ' -f1)
marks="$LOCAL_CI_MARKS"
mkdir -p "$marks"
until mkdir "$marks/$key.lock" 2>/dev/null; do sleep 1; done
trap 'rmdir "$marks/$key.lock" 2>/dev/null' EXIT INT TERM
if [ -f "$marks/$key-$sum" ] && [ -d node_modules ]; then
  echo "local-ci: node_modules in $dir was installed earlier in this run; skipping npm $sub" >&2
  exit 0
fi
own
"$real" "$sub" "$@"
rc=$?
if [ "$rc" -eq 0 ]; then : > "$marks/$key-$sum"; fi
exit "$rc"
"#;

/// The npm that the wrapper in `tools/bin` runs, the directory to put on its
/// PATH, and whether the wrapper's directory leaves that PATH.
#[derive(Debug, PartialEq, Eq)]
struct NpmShim {
    real: PathBuf,
    bin: Option<PathBuf>,
    drop_self: bool,
}

/// `s` as one word of `sh`, in single quotes: nothing in it is expanded.
fn sh_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

impl NpmShim {
    fn script(&self, own_dir: &Path) -> String {
        let q = |p: &Path| sh_quote(&p.to_string_lossy());
        format!(
            "#!/bin/sh\n# Written by local-ci for one run.\nreal={}\nself={}\nbin={}\ndrop={}\n{NPM_SHIM}",
            q(&self.real),
            q(own_dir),
            self.bin.as_deref().map(q).unwrap_or_else(|| "''".into()),
            if self.drop_self { "1" } else { "''" },
        )
    }
}

/// A directory of version-manager shims (mise, asdf, rbenv-style): one named
/// `shims`. Such an `npm` picks the real one from the user's configuration
/// (`$HOME`, the directory), and when it finds none falls back to the next
/// `npm` on PATH, which is the wrapper again. Only the directory itself
/// counts: an install under some `shims/` ancestor is an ordinary one.
fn is_shim_dir(dir: &Path) -> bool {
    dir.file_name().is_some_and(|n| n == "shims")
}

/// The npm the wrapper runs: the first `npm` on `base_path`. When that is a
/// version-manager shim, `resolve(shim dir)` names the directory of the real
/// node it stands for; the npm there is run and that directory goes on its
/// PATH right after the wrapper's, so the `node` it starts is the real one
/// too, even under another HOME, and an npm it starts still finds the
/// wrapper. When the shim cannot be resolved it is run as it is, with the
/// wrapper's directory taken out of its PATH so that its fallback cannot
/// come back to the wrapper. `None` when PATH has no npm.
fn npm_shim(base_path: &str, resolve: impl FnOnce(&Path) -> Option<PathBuf>) -> Option<NpmShim> {
    let first = base_path
        .split(':')
        .map(|d| Path::new(d).join("npm"))
        .find(|p| p.is_file())?;
    let dir = first.parent()?;
    if !is_shim_dir(dir) {
        return Some(NpmShim {
            real: first,
            bin: None,
            drop_self: false,
        });
    }
    match resolve(dir) {
        Some(bin)
            if !is_shim_dir(&bin)
                && !bin.to_string_lossy().contains(':')
                && bin.join("npm").is_file() =>
        {
            Some(NpmShim {
                real: bin.join("npm"),
                bin: Some(bin),
                drop_self: false,
            })
        }
        _ => Some(NpmShim {
            real: first,
            bin: None,
            drop_self: true,
        }),
    }
}

/// The directory of the real node behind the shims in `shims`, asked once
/// per run (`plan` is the frozen plan's digest) and PATH: every task of a run
/// prepares its own tools, and a slow or broken shim must not cost each of
/// them the probe. A failure is remembered too. Only the latest runs are
/// kept.
fn shim_node_bin(
    plan: &str,
    base_path: &str,
    shims: &Path,
    probe: impl FnOnce() -> Option<PathBuf>,
) -> Option<PathBuf> {
    type Slot = Arc<OnceLock<Option<PathBuf>>>;
    type Key = (String, String, PathBuf);
    const KEEP: usize = 16;
    static SEEN: Mutex<Vec<(Key, Slot)>> = Mutex::new(Vec::new());
    let key = (plan.to_string(), base_path.to_string(), shims.to_path_buf());
    let slot = {
        let mut seen = SEEN.lock().unwrap_or_else(|e| e.into_inner());
        match seen.iter().position(|(k, _)| *k == key) {
            Some(i) => seen[i].1.clone(),
            None => {
                if seen.len() >= KEEP {
                    seen.remove(0);
                }
                let slot = Slot::default();
                seen.push((key, slot.clone()));
                slot
            }
        }
    };
    slot.get_or_init(probe).clone()
}

/// How long the `node` of a version-manager shim may take to say where it is.
const NODE_PROBE_TIMEOUT: Duration = Duration::from_secs(20);

/// A step that may write into `node_modules`, run outside the npm shim.
fn writes_node_modules(script: &str) -> bool {
    static R: OnceLock<Regex> = OnceLock::new();
    R.get_or_init(|| {
        Regex::new(r"\b(npm (ci|install|i|rebuild|uninstall|update|link|prune|dedupe)|prisma generate|patch-package|yarn|pnpm)\b").unwrap()
    })
    .is_match(script)
}

/// GitHub's file commands: `name=value` lines and `name<<DELIM` blocks.
pub fn parse_file_command(text: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if let Some((k, delim)) = line.split_once("<<") {
            if !k.contains('=') {
                let mut val = Vec::new();
                for l in lines.by_ref() {
                    if l == delim {
                        break;
                    }
                    val.push(l);
                }
                out.push((k.to_string(), val.join("\n")));
                continue;
            }
        }
        if let Some((k, v)) = line.split_once('=') {
            if !k.is_empty() {
                out.push((k.to_string(), v.to_string()));
            }
        }
    }
    out
}

struct PortMap {
    declared: Option<u16>,
    container: u16,
    actual: u16,
}

/// Point `localhost:<declared>` (and `*_PORT=<declared>`) at the port docker gave us.
fn rewrite_ports(text: &str, maps: &[PortMap]) -> String {
    let mut s = text.to_string();
    for m in maps {
        if let Some(d) = m.declared {
            let r = Regex::new(&format!(r"\b(localhost|127\.0\.0\.1|0\.0\.0\.0):{d}\b")).unwrap();
            s = r
                .replace_all(&s, format!("${{1}}:{}", m.actual).as_str())
                .into_owned();
            let a = Regex::new(&format!(
                r#"(-e\s+|--env[=\s]\s*)?\b([A-Za-z_][A-Za-z0-9_]*=["']?){d}\b"#
            ))
            .unwrap();
            s = a
                .replace_all(&s, |c: &regex::Captures| {
                    if c.get(1).is_none() && port_key(c[2].trim_end_matches(['=', '"', '\''])) {
                        format!("{}{}", &c[2], m.actual)
                    } else {
                        c[0].to_string()
                    }
                })
                .into_owned();
        }
    }
    s
}

/// `PORT`, `DB_PORT`, `PORT_E2E`, `PGPORT`; not `EXPORT` or `REPORT`.
fn port_key(k: &str) -> bool {
    static R: OnceLock<Regex> = OnceLock::new();
    re(&R, r"(?i)^(([a-z0-9_]*_)?|pg)port(_[a-z0-9_]*)?$").is_match(k)
}

fn port_literal(v: &str) -> Option<u16> {
    v.trim().parse::<u16>().ok().filter(|p| *p >= 1024)
}

/// Ports a script fixes for itself: `TEST_DB_PORT=15432 docker compose …`.
/// `docker run -e X_PORT=…` is the container's own port and stays.
fn assigned_ports(script: &str) -> Vec<u16> {
    static R: OnceLock<Regex> = OnceLock::new();
    re(
        &R,
        r#"(-e\s+|--env[=\s]\s*)?\b([A-Za-z_][A-Za-z0-9_]*)=["']?(\d{4,5})\b"#,
    )
    .captures_iter(script)
    .filter(|c| c.get(1).is_none() && port_key(&c[2]))
    .filter_map(|c| port_literal(&c[3]))
    .collect()
}

/// Give each fixed port a job sets itself a free one, the same in all its steps.
/// Free ports come from the ephemeral range, which portool's blocks stay below.
fn map_literals(ports: impl IntoIterator<Item = u16>, maps: &mut Vec<PortMap>) -> Result<()> {
    // held until all are picked, so the OS hands out a different one each time
    let mut held = Vec::new();
    for p in ports {
        if maps.iter().any(|m| m.declared == Some(p)) {
            continue;
        }
        let actual = loop {
            let l = std::net::TcpListener::bind(("127.0.0.1", 0)).context("no free port")?;
            let a = l.local_addr()?.port();
            held.push(l);
            if !maps.iter().any(|m| m.actual == a) {
                break a;
            }
        };
        maps.push(PortMap {
            declared: Some(p),
            container: p,
            actual,
        });
    }
    Ok(())
}

/// `-p name` / `COMPOSE_PROJECT_NAME=name` with `-<tag>` appended, so two runs
/// never share a project and our `down` never stops one started by hand.
fn rename_compose_projects(script: &str, tag: &str) -> String {
    static FLAG: OnceLock<Regex> = OnceLock::new();
    static ENV: OnceLock<Regex> = OnceLock::new();
    let suffix = format!("-{tag}");
    let rename = |c: &regex::Captures| {
        if c[2].ends_with(&suffix) {
            c[0].to_string()
        } else {
            format!("{}{}{suffix}", &c[1], &c[2])
        }
    };
    let s = re(
        &ENV,
        r#"(\bCOMPOSE_PROJECT_NAME=["']?)([A-Za-z0-9][A-Za-z0-9_-]*)"#,
    )
    .replace_all(script, rename)
    .into_owned();
    let flag = re(
        &FLAG,
        r#"((?:^|\s)(?:-p|--project-name)(?:\s+|=)["']?)([A-Za-z0-9][A-Za-z0-9_-]*)"#,
    );
    let mut out = String::new();
    let mut rest = s.as_str();
    loop {
        let at = ["docker compose", "docker-compose"]
            .iter()
            .filter_map(|m| rest.find(m).map(|i| i + m.len()))
            .min();
        let Some(at) = at else {
            out.push_str(rest);
            break;
        };
        out.push_str(&rest[..at]);
        let seg = &rest[at..];
        // the command ends at the next `|`, `;`, `&` or unescaped newline
        let b = seg.as_bytes();
        let end = (0..b.len())
            .find(|&i| {
                matches!(b[i], b'|' | b';' | b'&')
                    || (b[i] == b'\n' && (i == 0 || b[i - 1] != b'\\'))
            })
            .unwrap_or(b.len());
        let globals = compose_globals(&seg[..end]);
        out.push_str(&flag.replace_all(globals, rename));
        out.push_str(&seg[globals.len()..end]);
        rest = &seg[end..];
    }
    out
}

/// Whether the workflow reaches a service's host port `h` somewhere the
/// rewriting changes: `localhost:<h>`, `KEY_PORT=<h>`, a `*_PORT` env value,
/// or `${{ job.services... }}`. When it never names the port, the code uses it
/// as its default, and the service has to be on it as on GitHub.
fn rewritable_mention(w: &Workflow, job: &Job, h: u16) -> bool {
    let hs = h.to_string();
    let host = Regex::new(&format!(r"\b(localhost|127\.0\.0\.1|0\.0\.0\.0):{h}\b")).unwrap();
    let assign = Regex::new(&format!(r#"\b([A-Za-z_][A-Za-z0-9_]*)=["']?{h}\b"#)).unwrap();
    let in_text = |t: &str| {
        t.contains("job.services.")
            || host.is_match(t)
            || assign.captures_iter(t).any(|c| port_key(&c[1]))
    };
    let in_env = |pairs: &[(String, String)]| {
        pairs
            .iter()
            .any(|(k, v)| (port_key(k) && v.trim() == hs) || in_text(v))
    };
    in_env(&w.env)
        || in_env(&job.env)
        || job
            .steps
            .iter()
            .any(|s| in_env(&s.env) || s.run.as_deref().is_some_and(in_text))
}

fn rewrite_env_value(key: &str, val: &str, maps: &[PortMap]) -> String {
    for m in maps {
        if let Some(d) = m.declared {
            if port_key(key) && val.trim() == d.to_string() {
                return m.actual.to_string();
            }
        }
    }
    rewrite_ports(val, maps)
}

impl<'a> Runner<'a> {
    pub(crate) fn select_derived(
        mut self,
        selection: crate::driver::dispatch::Selection,
        facts: crate::driver::PortableFacts,
    ) -> Self {
        self.selected = Some((selection, facts));
        self
    }

    pub fn new(
        ctx: &'a ExecContext,
        fp: &'a FrozenPlan,
        ws: &Workspace,
        opts: Opts,
    ) -> Result<Self> {
        fp.require_git_source()?;
        Self::construct(ctx, fp, ws, opts, None)
    }

    pub(crate) fn new_pinned(
        ctx: &'a ExecContext,
        input: &'a crate::source_execute::PinnedExecution<'a>,
        ws: &'a crate::source_execute::PinnedWorkspace,
        opts: Opts,
        provider: &'a dyn crate::source_execute::PinnedWorkspaceProvider,
    ) -> Result<Self> {
        input.validate(input.plan)?;
        ws.validate(input)?;
        let mut runner = Self::construct(
            ctx,
            input.plan,
            ws.workspace(),
            opts,
            Some((input, ws, provider)),
        )?;
        runner.actions_cache = input.actions_cache.clone();
        runner.build_cache = input.build_cache.clone();
        runner.node_cache = input.node_cache.clone();
        runner.job_threads = input.job_threads;
        if runner.node_cache.is_some() {
            runner.prepared_node_modules =
                crate::node_cache::prepared(&ws.workspace().root, ws.unverified_paths());
        }
        Ok(runner)
    }

    fn validate_source(&self) -> Result<()> {
        match self.pinned {
            Some((input, ws, _)) => {
                input.validate(self.fp)?;
                ws.validate(input)
            }
            None => self.fp.require_git_source(),
        }
    }

    fn source_identity(&self) -> String {
        self.fp
            .source
            .receipt_identity()
            .expect("validated execution source")
    }

    fn workspace_name(&self) -> String {
        if let Some((_, ws, _)) = self.pinned {
            return ws.namespace.clone();
        }
        self.fp
            .source
            .execution_commit
            .as_deref()
            .unwrap_or(&self.fp.digest)
            .chars()
            .take(7)
            .collect()
    }

    fn resource_name(&self) -> String {
        let n = self.seq.fetch_add(1, Ordering::SeqCst);
        match self.pinned {
            Some((_, ws, _)) => format!("local-ci-{}-{n}-{}", ws.namespace, std::process::id()),
            None => format!("local-ci-{}-{n}", std::process::id()),
        }
    }

    fn construct(
        ctx: &'a ExecContext,
        fp: &'a FrozenPlan,
        ws: &Workspace,
        opts: Opts,
        pinned: Option<(
            &'a crate::source_execute::PinnedExecution<'a>,
            &'a crate::source_execute::PinnedWorkspace,
            &'a dyn crate::source_execute::PinnedWorkspaceProvider,
        )>,
    ) -> Result<Self> {
        let base_path = ctx.var("PATH").unwrap_or_default().to_string();
        let plan = fp.to_plan();
        let refused = (0..plan.selected.len())
            .filter_map(|wf| Some((wf, artifact_io::workflow_refusal(&plan, wf)?)))
            .collect();
        Ok(Runner {
            selected: None,
            pinned,
            ctx,
            fp,
            refused,
            hoisted: plan::hoist(&plan),
            plan,
            receipts: None,
            repo_root: ws.repo_root.clone(),
            wt: ws.root.clone(),
            run_dir: ws.run_dir.clone(),
            tools: ws.tools.clone(),
            lock_file: ws.lock_file.clone(),
            shared_locks: ws.shared_locks.clone(),
            repository_lock: ws.repository_lock.clone(),
            slug: fp.repository.clone().unwrap_or_default(),
            opts,
            job_threads: None,
            build_cache: None,
            node_cache: None,
            prepared_node_modules: BTreeMap::new(),
            actions_cache: None,
            base_path,
            seq: pinned
                .map(|(_, ws, _)| ws.sequence.clone())
                .unwrap_or_else(|| {
                    // Ordinary runners name resources by process ID. Fresh
                    // attempts in that process must share the counter too.
                    static SEQUENCE: OnceLock<Arc<AtomicUsize>> = OnceLock::new();
                    SEQUENCE
                        .get_or_init(|| Arc::new(AtomicUsize::new(0)))
                        .clone()
                }),
            synced: Mutex::new(HashSet::new()),
            docker_ok: OnceLock::new(),
        })
    }

    fn github_ctx(&self, ws: &Path, w: &Workflow, event: &str, job: &str) -> Value {
        let base = match &self.fp.source.pinned {
            Some(p) => p.base_branch.clone().unwrap_or_default(),
            None => crate::git::branch_name(
                self.fp
                    .source
                    .base
                    .as_deref()
                    .expect("Git execution requires a base"),
            ),
        };
        let head = self.fp.branch.clone().unwrap_or_default();
        let pr = event == "pull_request";
        let event_payload = if pr {
            json!({"pull_request": {"draft": false, "number": 0, "head": {"ref": head, "sha": self.fp.source.execution_commit}, "base": {"ref": base}}, "action": "synchronize"})
        } else if event == "workflow_dispatch" {
            // the inputs as they came, as text
            let inputs: Map<String, Value> = self
                .ctx
                .facts()
                .contexts(w, event)
                .get("inputs")
                .and_then(Value::as_object)
                .map(|m| {
                    m.iter()
                        .map(|(k, v)| (k.clone(), Value::String(expr::to_string(v))))
                        .collect()
                })
                .unwrap_or_default();
            json!({"ref": format!("refs/heads/{head}"), "inputs": inputs})
        } else {
            json!({"ref": format!("refs/heads/{head}")})
        };
        json!({
            "event_name": event,
            "event": event_payload,
            "sha": self.fp.source.execution_commit,
            "ref": if pr { "refs/pull/0/merge".to_string() } else { format!("refs/heads/{head}") },
            "ref_name": if pr { "0/merge".to_string() } else { head.clone() },
            "head_ref": if pr { head.clone() } else { String::new() },
            "base_ref": if pr { base } else { String::new() },
            "repository": self.slug,
            "repository_owner": self.slug.split('/').next().unwrap_or(""),
            "workflow": w.name,
            "job": job,
            "run_id": "0",
            "run_number": "0",
            "run_attempt": "1",
            "actor": "local-ci",
            "server_url": "https://github.com",
            "api_url": "https://api.github.com",
            "workspace": ws.to_string_lossy(),
        })
    }

    fn runner_ctx(&self) -> Value {
        let os = runner_os();
        let arch = if cfg!(target_arch = "aarch64") {
            "ARM64"
        } else {
            "X64"
        };
        json!({"os": os, "arch": arch, "temp": self.tools.join("tmp").to_string_lossy(), "tool_cache": self.tools.join("tool-cache").to_string_lossy(), "name": "local-ci"})
    }

    fn base_env(&self, gh: &Value, extra_path: &[String]) -> Vec<(String, String)> {
        let s = |k: &str| gh.get(k).map(expr::to_string).unwrap_or_default();
        let mut path: Vec<String> = vec![self.tools.join("bin").to_string_lossy().into_owned()];
        path.extend(extra_path.iter().rev().cloned());
        path.push(self.tools.join("venv/bin").to_string_lossy().into_owned());
        path.push(
            self.tools
                .join("npm-global/bin")
                .to_string_lossy()
                .into_owned(),
        );
        path.push(self.base_path.clone());
        let ws = s("workspace");
        vec![
            ("CI".into(), "true".into()),
            ("GITHUB_ACTIONS".into(), "true".into()),
            ("LOCAL_CI".into(), "1".into()),
            (
                "LOCAL_CI_MARKS".into(),
                self.marks(Path::new(&ws)).to_string_lossy().into_owned(),
            ),
            ("GITHUB_WORKSPACE".into(), ws),
            ("GITHUB_REF".into(), s("ref")),
            ("GITHUB_REF_NAME".into(), s("ref_name")),
            ("GITHUB_HEAD_REF".into(), s("head_ref")),
            ("GITHUB_BASE_REF".into(), s("base_ref")),
            ("GITHUB_EVENT_NAME".into(), s("event_name")),
            ("GITHUB_REPOSITORY".into(), self.slug.clone()),
            ("GITHUB_WORKFLOW".into(), s("workflow")),
            ("GITHUB_JOB".into(), s("job")),
            ("GITHUB_RUN_ID".into(), "0".into()),
            ("GITHUB_RUN_NUMBER".into(), "0".into()),
            (
                "RUNNER_OS".into(),
                self.runner_ctx()["os"].as_str().unwrap_or("").into(),
            ),
            (
                "RUNNER_TEMP".into(),
                self.tools.join("tmp").to_string_lossy().into_owned(),
            ),
            (
                "NPM_CONFIG_PREFIX".into(),
                self.tools.join("npm-global").to_string_lossy().into_owned(),
            ),
            ("PIP_REQUIRE_VIRTUALENV".into(), "true".into()),
            (
                "LOCAL_CI_TOOLS".into(),
                self.tools.to_string_lossy().into_owned(),
            ),
            // a `git push` from inside a script goes nowhere
            ("GIT_CONFIG_COUNT".into(), "3".into()),
            (
                "GIT_CONFIG_KEY_0".into(),
                "url./dev/null/local-ci-blocks-push/.pushInsteadOf".into(),
            ),
            ("GIT_CONFIG_VALUE_0".into(), "https://".into()),
            (
                "GIT_CONFIG_KEY_1".into(),
                "url./dev/null/local-ci-blocks-push/.pushInsteadOf".into(),
            ),
            ("GIT_CONFIG_VALUE_1".into(), "git@".into()),
            (
                "GIT_CONFIG_KEY_2".into(),
                "url./dev/null/local-ci-blocks-push/.pushInsteadOf".into(),
            ),
            ("GIT_CONFIG_VALUE_2".into(), "ssh://".into()),
            ("GIT_TERMINAL_PROMPT".into(), "0".into()),
            ("PATH".into(), path.join(":")),
        ]
        .into_iter()
        .chain(
            self.fp
                .source
                .execution_commit
                .clone()
                .map(|sha| ("GITHUB_SHA".into(), sha)),
        )
        .collect()
    }

    /// `text` with this machine's GitHub token, if it was asked for, replaced
    /// by `***`: for what is recorded.
    /// A reader of a step's workflow commands that masks the token, the
    /// run's secrets and `registered` (what the job's steps registered).
    fn scanner(&self, registered: &[Vec<u8>]) -> workflow_commands::Scanner {
        let token = self
            .ctx
            .github_token_if_fetched()
            .filter(|t| t.len() >= 4)
            .map(str::to_string);
        workflow_commands::Scanner::with_masks(
            token
                .into_iter()
                .chain(self.ctx.facts().secrets.masks())
                .chain(
                    registered
                        .iter()
                        .map(|m| String::from_utf8_lossy(m).into_owned()),
                ),
        )
    }

    /// `text` with the GitHub token and the run's secrets written `***`.
    fn hide_token(&self, text: String) -> String {
        self.scanner(&[]).mask(&text)
    }

    /// The secrets a job reads: the run's, or for a job of a called
    /// workflow what each call it is in passes on (`secrets: inherit` passes
    /// all; a mapping passes what it names, read from the caller's).
    fn job_secrets(&self, job: &Job, cm: &Map<String, Value>) -> crate::facts::Secrets {
        let mut current = self.ctx.facts().secrets.clone();
        for layer in job.call.iter().flat_map(|c| c.layers.iter()) {
            let Some(map) = &layer.secrets else { continue };
            let mut next = crate::facts::Secrets::default();
            for (k, v) in map {
                let ctx = Ctx::new(cm, Status::Success).with_secrets(&current);
                if let Ok(x) = expr::interpolate(v, &ctx) {
                    if !x.is_empty() && !ctx.used_secrets.get() {
                        let _ = next.insert(k, x);
                    }
                }
            }
            current = next;
        }
        current
    }

    /// [`hide_token`](Self::hide_token), and the values `::add-mask::`
    /// registered in the job (`masks`) replaced too.
    fn hide_in_job(&self, masks: &[Vec<u8>], text: String) -> String {
        let text = self.hide_token(text);
        if masks.is_empty() {
            return text;
        }
        let m = crate::output_mask::OutputMasker::new([], masks.iter().cloned());
        String::from_utf8_lossy(&m.mask(text.as_bytes())).into_owned()
    }

    /// Run one shell step. Output goes to `log`; returns how it ended and how
    /// long task-traffic-controller kept it waiting for its turn. When task-traffic-controller's ledger lock
    /// times out the command never started, so it is tried again, a few times.
    /// A `piped` script holds the GitHub token: it is not written to a file but
    /// handed to the shell over a pipe (see `shell_once`).
    #[allow(clippy::too_many_arguments)]
    fn shell(
        &self,
        native_scope: &native_step::NativeScope,
        cwd: &Path,
        script: &str,
        shell: Option<&str>,
        env: &[(String, String)],
        timeout: Option<Duration>,
        log: &Path,
        key: Option<String>,
        label: &str,
        piped: bool,
        // the weight to ask task-traffic-controller for, when it is not to work it out
        weight: Option<usize>,
        // the job container the step runs in
        container: Option<&str>,
        // the values `::add-mask::` registered in the job so far; the step adds its own
        masks: &mut Vec<Vec<u8>>,
    ) -> Result<(Exit, Duration)> {
        let mut attempt = 0;
        let mut queued = Duration::ZERO;
        loop {
            let from = fs::metadata(log).map(|m| m.len()).unwrap_or(0);
            let (r, q) = self.shell_once(
                native_scope,
                cwd,
                script,
                shell,
                env,
                timeout,
                log,
                key.clone(),
                label,
                piped,
                weight,
                container,
                masks,
            )?;
            queued += q;
            let failed = matches!(r, Exit::Code(c) if c != 0);
            if !(failed
                && attempt < 3
                && self.opts.executor.is_none()
                && self.opts.traffic_controller.is_some()
                && ledger_timed_out(log, from))
            {
                return Ok((r, queued));
            }
            attempt += 1;
            std::thread::sleep(Duration::from_secs(attempt));
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn shell_once(
        &self,
        native_scope: &native_step::NativeScope,
        cwd: &Path,
        script: &str,
        shell: Option<&str>,
        env: &[(String, String)],
        timeout: Option<Duration>,
        log: &Path,
        key: Option<String>,
        label: &str,
        piped: bool,
        // the weight to ask task-traffic-controller for, when it is not to work it out
        weight: Option<usize>,
        container: Option<&str>,
        // the values `::add-mask::` registered in the job so far; the step adds its own
        masks: &mut Vec<Vec<u8>>,
    ) -> Result<(Exit, Duration)> {
        if piped && container.is_some() {
            bail!("the step's script holds the GitHub token or a secret, which cannot be handed to a job container; pass it through `env:`");
        }
        let env = &crate::node_title::env(
            cfg!(target_os = "macos"),
            &crate::node_title::path(&self.tools),
            |k| self.ctx.var(k),
            env,
        );
        let n = self.seq.fetch_add(1, Ordering::SeqCst);
        let script_name = if self.pinned.is_some() {
            format!("step-{}-{n}.sh", self.workspace_name())
        } else {
            format!("step-{n}.sh")
        };
        let file = self.tools.join("scripts").join(script_name);
        // With task-traffic-controller the script touches this file as its first act, on the
        // line the script starts on, so task-traffic-controller still sees the same command and
        // the script keeps its line numbers. The file's time tells how long the
        // step waited for its turn, even if it prints nothing. Scripts of other
        // shells are not changed (a Python script may begin with
        // `from __future__`); their wait is read from the log.
        let turn = self.tools.join(format!("scripts/step-{n}.turn"));
        let queued =
            self.opts.executor.is_none() && self.opts.traffic_controller.is_some() && key.is_some();
        let marked = queued && matches!(shell.map(str::trim), None | Some("bash") | Some("sh"));
        let sh_family = matches!(shell.map(str::trim), None | Some("bash") | Some("sh"));
        // bash and sh read a script that is not a file one byte at a time, so
        // the lines they have not run yet are still in the pipe, and fd 3 is
        // inherited by everything the script starts. They read the script
        // through a descriptor of their own, so the first act of a script
        // that holds the token is to close fd 3, on the line it starts on.
        // (Python parses the whole script before it runs a line of it, so
        // nothing is left in the pipe by then.)
        let close = if piped && sh_family {
            format!("exec {PIPE_FD}<&-; ")
        } else {
            String::new()
        };
        let body = if marked {
            let mark = shlex::try_quote(&turn.to_string_lossy())
                .map(|q| format!(": > {q} 2>/dev/null || true; "))
                .unwrap_or_default();
            format!("{close}{mark}{script}")
        } else {
            format!("{close}{script}")
        };
        // A script that holds the token never reaches a file: the shell reads
        // it from file descriptor 3, the read end of a pipe (so the argument
        // list shows `/dev/fd/3` and nothing else), and task-traffic-controller passes the
        // descriptor on to its child.
        let f = if piped {
            PIPE_SCRIPT.to_string()
        } else {
            write_private(&file, &body)?;
            file.to_string_lossy().into_owned()
        };
        let mut argv: Vec<String> = match shell.map(str::trim) {
            None | Some("bash") => vec![
                "bash".into(),
                "--noprofile".into(),
                "--norc".into(),
                "-eo".into(),
                "pipefail".into(),
                f,
            ],
            Some("sh") => vec!["sh".into(), "-e".into(), f],
            Some("python") => vec!["python3".into(), f],
            // A shell of our own may open the script twice (`shellcheck {0} &&
            // bash {0}` reads nothing the second time and exits 0), and cannot
            // be told to close fd 3: a script that holds the token is not run.
            Some(custom) if custom.contains("{0}") && piped => bail!(
                "the step's script holds the GitHub token or a secret, which is handed over a pipe that `shell: {custom}` cannot read; use bash, sh or python for a step that uses github.token or secrets"
            ),
            Some(custom) if custom.contains("{0}") => shlex::split(&custom.replace("{0}", &f))
                .ok_or_else(|| anyhow!("bad shell `{custom}`"))?,
            // keep in step with `plan::shell_supported`
            Some(other) => bail!("unsupported shell `{other}`"),
        };
        if let Some(id) = container {
            argv = container_argv(id, cwd, env, shell.is_none(), argv);
        }
        if let (Some(c), Some(k), true) = (
            &self.opts.traffic_controller,
            key.clone(),
            self.opts.executor.is_none(),
        ) {
            let mut w = vec![c.to_string_lossy().into_owned(), "exec".into()];
            // The job's share: what its tools were told to use. Without it
            // the controller would charge what the step used before, when it
            // had every core.
            if let Some(n) = weight {
                w.extend(["--weight".into(), n.to_string()]);
            }
            w.extend(["--key".into(), k, "--".into()]);
            w.append(&mut argv);
            argv = w;
        }
        if !cwd.is_dir() {
            fs::write(
                log,
                format!(
                    "local-ci: working-directory {} does not exist\n",
                    cwd.display()
                ),
            )?;
            return Ok((Exit::Code(1), Duration::ZERO));
        }
        if let Some(ex) = &self.opts.executor {
            self.ctx.cancel.external_execution_started();
            let ran = self.shell_via_executor(
                ex.as_ref(),
                n,
                &file,
                argv,
                cwd,
                env,
                timeout,
                log,
                key,
                &body,
                piped,
                weight,
            );
            for value in ex.registered_masks() {
                if !value.is_empty() && !masks.contains(&value) {
                    masks.push(value);
                }
            }
            return ran;
        }
        // The step writes both streams to one pipe (in the order it writes
        // them); a thread masks what comes out of it on its way to the log, so
        // the token and the values `::add-mask::` registers never reach the
        // file, not even while the step runs.
        let out = OpenOptions::new().create(true).append(true).open(log)?;
        let (reader, writer) = std::io::pipe()?;
        let err = writer.try_clone()?;
        let mut cmd = self.ctx.command(&argv[0]);
        if self.pinned.is_some() && self.fp.source.execution_commit.is_none() {
            cmd.env_remove("GITHUB_SHA");
        }
        cmd.args(&argv[1..])
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(writer)
            .stderr(err)
            .process_group(0);
        for (k, v) in env {
            cmd.env(k, v);
        }
        // A name for task-traffic-controller's `top`. An environment variable, not
        // `--label`, so a controller that does not know the flag still runs the step.
        if self.opts.traffic_controller.is_some() && !label.is_empty() {
            cmd.env("TASK_TRAFFIC_CONTROLLER_LABEL", label);
        }
        let pipe = if piped {
            let (r, w) = script_pipe(&self.tools.join(format!("scripts/step-{n}.fifo")))?;
            let rfd = std::os::fd::AsRawFd::as_raw_fd(&r);
            // SAFETY: only dup2 and fcntl, which are async-signal-safe, run
            // between fork and exec. dup2 clears close-on-exec on the copy.
            unsafe {
                cmd.pre_exec(move || {
                    if rfd == PIPE_FD {
                        let fl = libc::fcntl(rfd, libc::F_GETFD);
                        if fl < 0 || libc::fcntl(rfd, libc::F_SETFD, fl & !libc::FD_CLOEXEC) < 0 {
                            return Err(std::io::Error::last_os_error());
                        }
                    } else if libc::dup2(rfd, PIPE_FD) < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            Some((r, w))
        } else {
            None
        };
        let child = cmd
            .spawn()
            .with_context(|| format!("cannot start {}", argv[0]))?;
        // the child has its copies of the write end: ours would keep the pipe open
        drop(cmd);
        let token = self
            .ctx
            .github_token_if_fetched()
            .filter(|t| t.len() >= 4)
            .map(|t| t.as_bytes().to_vec());
        let secrets = self
            .ctx
            .facts()
            .secrets
            .masks()
            .into_iter()
            .filter(|m| m.len() >= workflow_commands::MIN_MASK_LEN)
            .map(String::into_bytes);
        let masker = crate::output_mask::OutputMasker::new(
            token.into_iter().chain(secrets),
            masks.iter().cloned(),
        );
        let pumped = Arc::new(AtomicBool::new(false));
        let spoke = Arc::new(AtomicBool::new(false));
        let pump = {
            let done = pumped.clone();
            let spoke = spoke.clone();
            std::thread::spawn(move || pump_output(reader, out, masker, &done, &spoke))
        };
        let wrapped = self.opts.traffic_controller.is_some() && key.is_some();
        let mut child = native_step::NativeStep::new(child, self.ctx.cancel.clone(), wrapped);
        let writer_stop = child.writer_stop();
        if let Some((r, w)) = pipe {
            // the child has its own copy
            drop(r);
            // A thread writes, so that a script larger than the pipe does not
            // block here. It ends when the shell has read it all, when every
            // reader is gone, or when the step is over (`writer_stop`), even
            // if something that outlived the step still holds the read end.
            let body = body.clone();
            let stop = writer_stop.clone();
            child.set_writer(std::thread::spawn(move || {
                write_until_stopped(w, body.as_bytes(), &stop)
            }));
        }
        let spawned = (Instant::now(), std::time::SystemTime::now());
        // With task-traffic-controller the clock starts when the command gets its turn, not while it waits.
        let mut started: Option<Instant> = if self.opts.traffic_controller.is_some() {
            None
        } else {
            Some(Instant::now())
        };
        let mut term_at: Option<Instant> = None;
        let mut timed_out = false;
        // Short shell steps often finish in milliseconds. Keep the original
        // polling interval for long commands and admission waits.
        let mut poll_interval = Duration::from_millis(5);
        let status = loop {
            match child.observe() {
                Ok(Some(st)) => break Ok(st),
                Err(e) => break Err(e),
                Ok(None) => {}
            }
            if started.is_none() && marked && turn.exists() {
                started = Some(Instant::now());
            }
            // the pump looks at the raw output: the log lags behind what the
            // masker holds back
            if started.is_none() && spoke.load(Ordering::SeqCst) {
                started = Some(Instant::now());
            }
            let over = matches!((timeout, started), (Some(t), Some(s)) if s.elapsed() > t);
            if (over || self.ctx.cancel.is_cancelled()) && term_at.is_none() {
                timed_out = over;
                child.signal(libc::SIGTERM);
                term_at = Some(Instant::now());
            }
            if term_at.is_some_and(|t| t.elapsed() > Duration::from_secs(10)) {
                child.signal(libc::SIGKILL);
            }
            std::thread::sleep(poll_interval);
            poll_interval = (poll_interval * 2).min(Duration::from_millis(200));
        };
        child.finish(native_scope);
        pumped.store(true, Ordering::SeqCst);
        if let Ok(registered) = pump.join() {
            *masks = registered;
        }
        let status = status?;
        if !piped {
            let _ = fs::remove_file(&file);
        }
        // Waiting for its turn: until the script touched `turn`, or the first
        // line of output that is not task-traffic-controller's own, or, when neither came
        // (task-traffic-controller gave up, the step was stopped, a silent step of another
        // shell), until it was over.
        let waited = if marked {
            let got_turn = fs::metadata(&turn).and_then(|m| m.modified()).ok();
            let _ = fs::remove_file(&turn);
            match got_turn {
                // a time before the spawn is the file system's rounding
                Some(t) => t.duration_since(spawned.1).unwrap_or(Duration::ZERO),
                None => spawned.0.elapsed(),
            }
        } else if queued {
            started.map_or_else(
                || spawned.0.elapsed(),
                |s| s.saturating_duration_since(spawned.0),
            )
        } else {
            Duration::ZERO
        };
        if timed_out {
            return Ok((Exit::Timeout, waited));
        }
        if self.ctx.cancel.is_cancelled() {
            return Ok((Exit::Cancelled, waited));
        }
        Ok((
            Exit::Code(status.code().unwrap_or(
                128 + std::os::unix::process::ExitStatusExt::signal(&status).unwrap_or(0),
            )),
            waited,
        ))
    }

    /// The step through `ex` (see [`StepExecutor`]) instead of a child process
    /// of ours: the script file or pipe is made here, the command is not.
    #[allow(clippy::too_many_arguments)]
    fn shell_via_executor(
        &self,
        ex: &dyn StepExecutor,
        n: usize,
        file: &Path,
        argv: Vec<String>,
        cwd: &Path,
        env: &[(String, String)],
        timeout: Option<Duration>,
        log: &Path,
        key: Option<String>,
        body: &str,
        piped: bool,
        weight: Option<usize>,
    ) -> Result<(Exit, Duration)> {
        let mut vars = self.ctx.env().clone();
        if self.pinned.is_some() && self.fp.source.execution_commit.is_none() {
            vars.remove("GITHUB_SHA");
        }
        vars.extend(env.iter().cloned());
        let (writer_stop, mut writer, mut script_fd, mut read_end) =
            (Arc::new(AtomicBool::new(false)), None, None, None);
        if piped {
            let (r, w) = script_pipe(&self.tools.join(format!("scripts/step-{n}.fifo")))?;
            script_fd = Some(ScriptPipe {
                read_fd: std::os::fd::AsRawFd::as_raw_fd(&r),
                child_fd: PIPE_FD,
            });
            read_end = Some(r);
            // The thread owns the write end, so the command sees the end of the
            // script once it is written (as in the default path).
            let (body, stop) = (body.to_string(), writer_stop.clone());
            writer = Some(std::thread::spawn(move || {
                write_until_stopped(w, body.as_bytes(), &stop)
            }));
        }
        let req = StepRequest {
            key,
            argv,
            cwd: cwd.to_path_buf(),
            env: vars.into_iter().collect(),
            log: log.to_path_buf(),
            timeout,
            script_pipe: script_fd,
            cancel: self.ctx.cancel.clone(),
            weight,
        };
        let res = ex.run(&req);
        writer_stop.store(true, Ordering::SeqCst);
        if let Some(h) = writer {
            let _ = h.join();
        }
        drop(read_end);
        if !piped {
            let _ = fs::remove_file(file);
        }
        let done = res?;
        let waited = Duration::try_from_secs_f64(done.queue_wait_secs.unwrap_or(0.0).max(0.0))
            .unwrap_or(Duration::ZERO);
        let exit = match done.exit {
            Exit::Code(_) if self.ctx.cancel.is_cancelled() => Exit::Cancelled,
            e => e,
        };
        Ok((exit, waited))
    }

    fn log_path(&self, wf: &str, job: &str, n: usize, label: &str) -> PathBuf {
        let dir = self.run_dir.join(format!(
            "{}-{}",
            slug_of(
                crate::report::short(&self.fp.config.default_workflows_dir, wf)
                    .trim_end_matches(".yml")
                    .trim_end_matches(".yaml")
            ),
            slug_of(job)
        ));
        let _ = fs::create_dir_all(&dir);
        dir.join(format!("{:02}-{}.log", n, slug_of(label)))
    }

    /// Create the Python venv that `pip install` steps install into, if any step needs one.
    pub fn prepare_tools(&self) -> Result<()> {
        self.validate_source()?;
        for d in [
            "scripts",
            "tmp",
            "npm-global/bin",
            "files",
            "bin",
            "installed",
        ] {
            fs::create_dir_all(self.tools.join(d))?;
        }
        let resolve = |shims: &Path| {
            shim_node_bin(&self.fp.digest, &self.base_path, shims, || {
                let deadline = Instant::now() + NODE_PROBE_TIMEOUT;
                let exe = crate::build_cache::probe(
                    self.ctx,
                    &self.wt,
                    &self.base_path,
                    shims.join("node"),
                    &["-p", "process.execPath"],
                    &[],
                    deadline,
                    NODE_PROBE_TIMEOUT,
                );
                Some(Path::new(&exe.ok()?).parent()?.to_path_buf())
            })
        };
        if let Some(npm) = npm_shim(&self.base_path, resolve) {
            let shim = self.tools.join("bin/npm");
            fs::write(&shim, npm.script(&self.tools.join("bin")))?;
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&shim, fs::Permissions::from_mode(0o755))?;
        }
        crate::node_title::write(&self.tools)?;
        let wants_pip = self.plan.selected.iter().any(|s| {
            s.wf.jobs.iter().any(|j| {
                j.steps.iter().any(|st| {
                    st.run
                        .as_deref()
                        .is_some_and(|r| r.contains("pip install") || r.contains("pip3 install"))
                })
            })
        });
        if wants_pip {
            let ok = self
                .ctx
                .command("python3")
                .arg("-m")
                .arg("venv")
                .arg(self.tools.join("venv"))
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .map(|s| s.success())
                .unwrap_or(false);
            if !ok {
                eprintln!(
                    "local-ci: could not create a Python venv; `pip install` steps will be refused"
                );
            }
        }
        Ok(())
    }

    /// What each task of the plan was told is prepared, by task id. Set before
    /// [`Runner::run_units`]; a task without an entry prepares everything itself.
    /// `tctx` is the context the receipts' template keys were made under.
    pub fn set_receipts(
        &mut self,
        receipts: HashMap<String, PreparedReceipt>,
        tctx: TemplateContext,
    ) {
        self.receipts = Some((receipts, tctx));
    }

    /// Do the steps of `recipe` in the workspace, in order, and stop at the first
    /// that does not pass. `key` is the digest of the template key the receipt
    /// is for.
    /// The recipe of each task of the plan, in the plan's order.
    pub fn task_recipes(&self) -> Result<Vec<(String, SetupRecipe)>> {
        self.fp
            .tasks
            .iter()
            .map(|t| {
                Ok((
                    t.id.clone(),
                    setup::derive_in(&self.plan, &self.hoisted, t)?,
                ))
            })
            .collect()
    }

    pub fn run_recipe(&self, recipe: &SetupRecipe, key: &str) -> Result<PreparedSetup> {
        let native_scope = native_step::NativeScope::default();
        self.validate_source()?;
        if recipe.steps.is_empty() {
            return Ok(PreparedSetup {
                receipt: PreparedReceipt::empty(key, &self.source_identity()),
                steps: vec![],
            });
        }
        let workspace = match setup::ensure_workspace_id(&self.wt) {
            Ok(id) => id,
            Err(e) => {
                return Ok(PreparedSetup {
                    receipt: PreparedReceipt::empty(key, &self.source_identity()),
                    steps: vec![StepResult {
                        time: None,
                        label: "setup".into(),
                        outcome: Outcome::Error(format!("cannot record the workspace id: {e:#}")),
                        exit: None,
                        secs: 0.0,
                        log: None,
                        note: None,
                    }],
                });
            }
        };
        let covered = setup::covered_by(recipe);
        let dirs: BTreeSet<String> = recipe.steps.iter().map(|s| s.dir.clone()).collect();
        let before = setup::top_level_entries(&self.wt, &dirs);
        let mut out = Vec::new();
        let mut prepared: Vec<PreparedStep> = Vec::new();
        let mut notes: Vec<setup::ReceiptNote> = Vec::new();
        for (i, s) in recipe.steps.iter().enumerate() {
            if let Some(by) = covered.get(&s.id) {
                if prepared.iter().any(|p| &p.id == by) {
                    prepared.push(PreparedStep {
                        id: s.id.clone(),
                        how: PreparedHow::SameAs { step: by.clone() },
                    });
                    continue;
                }
            }
            let label = format!(
                "{}$ {}",
                if s.dir.is_empty() { "." } else { &s.dir },
                s.label
            );
            let found = self
                .plan
                .selected
                .iter()
                .position(|x| x.wf.file == s.workflow)
                .filter(|wi| {
                    self.plan.selected[*wi]
                        .wf
                        .jobs
                        .iter()
                        .any(|j| j.id == s.job)
                });
            let Some(wi) = found else {
                out.push(StepResult {
                    time: None,
                    label,
                    outcome: Outcome::Error(format!(
                        "the plan has no job {} in {}",
                        s.job, s.workflow
                    )),
                    exit: None,
                    secs: 0.0,
                    log: None,
                    note: None,
                });
                break;
            };
            let sel = &self.plan.selected[wi];
            let gh = self.github_ctx(&self.wt, &sel.wf, &sel.event, &s.job);
            let mut env = self.base_env(&gh, &[]);
            env.extend(s.env.iter().cloned());
            env.extend(s.ignored_env.iter().cloned());
            let log = self.log_path("setup", "", i + 1, &format!("{}-{}", s.dir, s.label));
            let t0 = Instant::now();
            let cwd = self.wt.join(&s.dir);
            let prepare_secs = t0.elapsed().as_secs_f64();
            let mut time = None;
            // an install the node_modules cache has the result of is not run
            let (node_save, mut node_note, res) =
                match self.node_cache_before(&self.wt, &s.dir, &s.run, s.shell.as_deref(), &env) {
                    NodeStep::Restored(note) => (None, Some(note), None),
                    NodeStep::Run { save, note } => (
                        save,
                        note,
                        Some(
                            self.shell(
                                &native_scope,
                                &cwd,
                                &s.run,
                                s.shell.as_deref(),
                                &env,
                                Some(Duration::from_secs(1800)),
                                &log,
                                Some(format!("local-ci setup {label}")),
                                &run_label(&sel.wf.name, &s.job, &s.label),
                                false,
                                // setup runs before the jobs, alone
                                None,
                                None,
                                &mut Vec::new(),
                            )
                            .map(|(exit, queued)| {
                                time = Some(StepTime {
                                    prepare_secs,
                                    wait_queue_secs: queued.as_secs_f64(),
                                });
                                exit
                            }),
                        ),
                    ),
                };
            let ran = res.is_some();
            let (outcome, exit) = match res.unwrap_or(Ok(Exit::Code(0))) {
                Ok(Exit::Code(0)) => (Outcome::Pass, Some(0)),
                Ok(Exit::Code(c)) => (Outcome::Fail, Some(c)),
                Ok(Exit::Timeout) => (Outcome::Error("timed out".into()), None),
                Ok(Exit::Cancelled) => (Outcome::Error("cancelled".into()), None),
                Err(e) => (Outcome::Error(format!("{e:#}")), None),
            };
            let stop = outcome != Outcome::Pass;
            if let Some(r) = node_save.as_ref().filter(|_| !stop) {
                node_note = join_notes(node_note, self.node_cache_after(r, &self.wt, &s.dir));
            }
            // an install shared by jobs whose `ignore-env` values differ ran
            // with one set of them: say whose
            let note = setup::ignored_env_note(s);
            if !stop {
                prepared.push(PreparedStep {
                    id: s.id.clone(),
                    how: PreparedHow::Ran,
                });
                if let Some(text) = &note {
                    notes.push(setup::ReceiptNote {
                        step: s.id.clone(),
                        text: text.clone(),
                    });
                }
            }
            out.push(StepResult {
                time,
                label,
                outcome,
                exit,
                secs: t0.elapsed().as_secs_f64(),
                log: ran.then_some(log),
                note: join_notes(note, node_note),
            });
            if stop {
                break;
            }
        }
        // Stop script producers before observing the prepared artifact tree.
        drop(native_scope);
        let artifacts = if out.iter().all(|r| r.outcome == Outcome::Pass) {
            setup::artifact_digests(
                &self.wt,
                &before,
                &setup::top_level_entries(&self.wt, &dirs),
            )
        } else {
            vec![]
        };
        Ok(PreparedSetup {
            receipt: PreparedReceipt {
                schema_version: crate::wire::wire_version(),
                template_key: key.into(),
                source: self.source_identity(),
                workspace,
                steps: prepared,
                artifacts,
                notes,
            },
            steps: out,
        })
    }

    pub fn run_units(&self) -> Result<Vec<UnitResult>> {
        self.validate_source()?;
        self.fp.require_git_source()?;
        let sem = Semaphore {
            free: Mutex::new(self.opts.parallel.max(1)),
            cv: Condvar::new(),
        };
        let results: Mutex<Vec<(usize, UnitResult)>> = Mutex::new(Vec::new());
        let isolate = self.plan.units.len() > 1;
        std::thread::scope(|scope| {
            for (i, u) in self.plan.units.iter().enumerate() {
                let sem = &sem;
                let results = &results;
                scope.spawn(move || {
                    // an artifact step of the workflow that cannot be run
                    // fails its units here, and only them
                    if let Some(why) = self.refused.get(&u.wf) {
                        results
                            .lock()
                            .unwrap()
                            .push((i, self.refused_unit(i, u, why)));
                        return;
                    }
                    let t0 = Instant::now();
                    let requested_at_ms = now_ms();
                    // cancelled while waiting: the unit's jobs see it and
                    // are skipped; an open that fails runs without the lock
                    let lock = if self.unit_locked(u) {
                        self.lock().ok().flatten()
                    } else {
                        None
                    };
                    let locked_at = t0.elapsed().as_secs_f64();
                    sem.acquire();
                    let waited = UnitWait {
                        lock: locked_at,
                        parallel: t0.elapsed().as_secs_f64() - locked_at,
                        requested_at_ms,
                    };
                    let r = if isolate && !self.ctx.cancel.is_cancelled() {
                        self.run_unit_in_copy(i, u, waited)
                    } else {
                        self.run_unit(i, u, waited, &self.wt)
                    };
                    sem.release();
                    drop(lock);
                    results.lock().unwrap().push((i, r));
                });
            }
        });
        let mut r = results.into_inner().unwrap();
        r.sort_by_key(|(i, _)| *i);
        Ok(r.into_iter().map(|(_, u)| u).collect())
    }

    /// The entries of a job that is not run, each an error that says why: one
    /// per matrix variant (`only`: that variant alone) when the matrix is
    /// written out, so the result has what the plan expects of the job.
    fn refused_entries(
        &self,
        wf: usize,
        id: &str,
        why: &str,
        only: Option<usize>,
    ) -> Vec<JobResult> {
        let w = &self.plan.selected[wf].wf;
        let base = self.plan.job(wf, id).name.clone().unwrap_or(id.to_string());
        let displays: Vec<String> = match dag::matrix_plan(self.fp.job(wf, id)) {
            dag::MatrixPlan::Static(v) => v
                .iter()
                .enumerate()
                .filter(|(i, _)| only.is_none_or(|o| o == *i))
                .map(|(_, c)| format!("{base} ({})", matrix::describe(c)))
                .collect(),
            _ => vec![base],
        };
        displays
            .into_iter()
            .map(|display| JobResult {
                workflow: w.file.clone(),
                job: id.to_string(),
                display,
                outcome: Outcome::Error(why.to_string()),
                secs: 0.0,
                steps: vec![],
                cancelled: false,
                time: None,
                build_cache: None,
                os_note: None,
            })
            .collect()
    }

    /// The result of a unit that is not run: each of its jobs is an error that
    /// says why.
    fn refused_unit(&self, ui: usize, u: &Unit, why: &str) -> UnitResult {
        let w = &self.plan.selected[u.wf].wf;
        UnitResult {
            unit: Some(ui),
            workflow: w.file.clone(),
            jobs: u
                .jobs
                .iter()
                .flat_map(|id| self.refused_entries(u.wf, id, why, None))
                .collect(),
            waited_secs: 0.0,
            copy_secs: None,
            cached: None,
            outcomes: vec![],
        }
    }

    /// The result of `task` when its workflow has an artifact step that cannot
    /// be run, `None` when it has none: nothing is started, and each job is an
    /// error that says why.
    pub(crate) fn refused_task(&self, task: &ExecutionTask) -> Option<TaskResult> {
        let wf = self
            .plan
            .selected
            .iter()
            .position(|s| s.wf.file == task.workflow)?;
        let why = self.refused.get(&wf)?;
        let only = task.variant.as_ref().map(|v| v.index);
        Some(TaskResult {
            schema_version: crate::wire::wire_version(),
            task: task.id.clone(),
            jobs: task
                .jobs
                .iter()
                .flat_map(|id| self.refused_entries(wf, id, why, only))
                .collect(),
            outcomes: task
                .jobs
                .iter()
                .map(|id| JobOutcome {
                    job: id.clone(),
                    variant: only,
                    status: JobStatus::Failure,
                    outputs: Default::default(),
                    skipped: Some(why.clone()),
                    ancestor_failed: false,
                })
                .collect(),
            receipt_ignored: None,
            artifacts: vec![],
            shard: None,
        })
    }

    /// The repository lock (see [`Workspace::repository_lock`]). `Ok(None)`
    /// when cancelled while waiting: a host that shares it across attempts
    /// must be able to stop one that waits behind another.
    pub(crate) fn lock(&self) -> Result<Option<File>> {
        use fs2::FileExt;
        let path = self.repository_lock.as_ref().unwrap_or(&self.lock_file);
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        let f = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)?;
        let mut told = false;
        while f.try_lock_exclusive().is_err() {
            if self.ctx.cancel.is_cancelled() {
                return Ok(None);
            }
            if !told {
                eprintln!("local-ci: waiting for the repository lock");
                told = true;
            }
            std::thread::sleep(Duration::from_millis(250));
        }
        Ok(Some(f))
    }

    /// Exclusive jobs can overlap: their fixed ports and Compose projects are
    /// rewritten (see `run_combo`), and portool gives the ports their scripts
    /// pick themselves. Without portool those may still collide, so they keep
    /// the per-repository lock.
    fn isolated(&self) -> bool {
        self.opts.portool.is_some() && self.wt.join(".portool.toml").is_file()
    }

    /// Whether the unit holds the per-repository lock while it runs. Jobs with
    /// `services:` always do: they get no portool ports (see `run_combo`), so a
    /// port their code picks for itself, a test server's, is not their own.
    fn unit_locked(&self, u: &Unit) -> bool {
        u.exclusive
            && (!self.isolated()
                || u.jobs
                    .iter()
                    .any(|id| !self.plan.job(u.wf, id).services.is_empty()))
    }

    /// One of the `--containers` slots, shared by every `local-ci` run on the
    /// machine: each exclusive job holds one while it runs, so databases started
    /// early do not pile up while their tests wait for CPU. None when cancelled.
    /// They are beside `lock_file`, not in `shared_locks`: a host that gives
    /// each attempt its own `lock_file` limits its attempts itself, and slots
    /// shared by all of them would run its exclusive jobs one at a time.
    fn container_slot(&self) -> Result<Option<File>> {
        use fs2::FileExt;
        let dir = self.lock_file.parent().context("no lock directory")?;
        fs::create_dir_all(dir)?;
        let mut told = false;
        loop {
            for i in 0..self.opts.containers.max(1) {
                let f = OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .write(true)
                    .open(dir.join(format!("containers-{i}.lock")))?;
                if f.try_lock_exclusive().is_ok() {
                    return Ok(Some(f));
                }
            }
            if self.ctx.cancel.is_cancelled() {
                return Ok(None);
            }
            if !told {
                eprintln!("local-ci: waiting for a container slot");
                told = true;
            }
            std::thread::sleep(Duration::from_millis(500));
        }
    }

    /// Whether the job binds something fixed that rewriting does not reach: a
    /// Compose file with `container_name:` or a literal host port, or
    /// `docker run --name` / `-p <host port>:`. A Compose file named by a
    /// variable cannot be read here and counts as fixed.
    fn fixed_resources(&self, ws: &Path, w: &Workflow, job: &Job, cm: &Map<String, Value>) -> bool {
        let ctx = Ctx::new(cm, Status::Success);
        job.steps.iter().any(|s| {
            let Some(run) = &s.run else { return false };
            let script = expr::interpolate(run, &ctx).unwrap_or_else(|_| run.clone());
            let dir = ws.join(plan::step_dir(w, job, s));
            docker_run_fixed(&script)
                || compose_files(&script).iter().any(|f| match f {
                    Some(f) => fs::read_to_string(dir.join(f)).is_ok_and(|t| compose_fixed(&t)),
                    None => true,
                })
        })
    }

    /// Where the npm shim records the installs done in the workspace `ws`.
    fn marks(&self, ws: &Path) -> PathBuf {
        self.tools
            .join("installed")
            .join(ws.file_name().unwrap_or_default())
    }

    /// A copy of `from` at `to`, with the installs the npm shim recorded for it.
    fn copy_of(&self, from: &Path, to: &Path) -> Result<()> {
        self.validate_source()?;
        if let Some((_, _, provider)) = self.pinned {
            provider.fork(from, to)?;
        } else {
            crate::git::clone_worktree(
                self.ctx,
                &self.repo_root,
                from,
                to,
                &self.source_identity(),
                self.fp.config.link_node_modules,
            )?;
        }
        let marks = self.marks(to);
        fs::create_dir_all(&marks)?;
        for e in fs::read_dir(self.marks(from))
            .into_iter()
            .flatten()
            .flatten()
        {
            if e.file_type().is_ok_and(|t| t.is_file()) {
                fs::copy(e.path(), marks.join(e.file_name()))?;
            }
        }
        Ok(())
    }

    fn remove_copy(&self, ws: &Path) {
        if !self.opts.keep {
            let _ = self.release_ports(ws);
            if let Some((_, _, provider)) = self.pinned {
                let _ = provider.remove(ws);
            } else {
                crate::git::remove_worktree(self.ctx, &self.repo_root, ws, &self.opts.trash);
            }
        }
    }

    /// Run the unit in its own copy of the worktree, as each GitHub job gets its
    /// own checkout: a unit that edits tracked files for a while (a negative
    /// control, a formatter) must not change what the units beside it read.
    fn run_unit_in_copy(&self, ui: usize, u: &Unit, waited: UnitWait) -> UnitResult {
        let n = if self.pinned.is_some() {
            self.seq.fetch_add(1, Ordering::SeqCst)
        } else {
            ui + 1
        };
        // the pid stays last in the name: cleanup scripts read it from there
        let ws = self.wt.with_file_name(format!(
            "{}-u{n}-{}",
            self.workspace_name(),
            std::process::id()
        ));
        let t0 = Instant::now();
        // installs done in setup are in the copy too
        let r = match self.copy_of(&self.wt, &ws) {
            Ok(()) => {
                let copy_secs = t0.elapsed().as_secs_f64();
                UnitResult {
                    copy_secs: Some(copy_secs),
                    ..self.run_unit(ui, u, waited, &ws)
                }
            }
            Err(e) => {
                let w = &self.plan.selected[u.wf].wf;
                let reason = format!("cannot copy the worktree: {e:#}");
                let mut jobs: Vec<JobResult> = u
                    .jobs
                    .iter()
                    .map(|id| JobResult {
                        workflow: w.file.clone(),
                        job: id.clone(),
                        display: self.plan.job(u.wf, id).name.clone().unwrap_or(id.clone()),
                        outcome: Outcome::Error(reason.clone()),
                        secs: 0.0,
                        steps: vec![],
                        cancelled: false,
                        time: None,
                        build_cache: None,
                        os_note: None,
                    })
                    .collect();
                charge(&mut jobs, waited);
                UnitResult {
                    unit: Some(ui),
                    workflow: w.file.clone(),
                    jobs,
                    waited_secs: waited.total(),
                    copy_secs: None,
                    cached: None,
                    outcomes: vec![],
                }
            }
        };
        self.remove_copy(&ws);
        r
    }

    /// Give back the port block of `ws`. The worktree of the run itself may hold
    /// one even when no job asked: portool's post-checkout hook takes it.
    pub fn release_ports(&self, ws: &Path) -> Result<()> {
        self.release_ports_checked(ws)
    }

    pub(crate) fn release_ports_checked(&self, ws: &Path) -> Result<()> {
        // Record before source validation: failure must not erase the lease's
        // identity or trigger release in a replaced workspace.
        if self.opts.portool.is_some() {
            self.ctx.cancel.port_release_pending(ws);
        }
        self.validate_source()?;
        let Some(bin) = &self.opts.portool else {
            return Ok(());
        };
        if (ws == self.wt || self.synced.lock().unwrap().contains(ws))
            && ws.join(".portool.toml").is_file()
        {
            crate::portool::release_checked(self.ctx, bin, ws)?;
            self.synced.lock().unwrap().remove(ws);
        }
        self.ctx.cancel.port_release_confirmed(ws);
        Ok(())
    }

    /// Run the tasks of one unit, one after the other, in `ws`.
    ///
    /// The shards of a split job are tasks like the others, so here they run
    /// one after the other too: a local run of a split plan takes the sum of
    /// the shards' times, not the longest of them. What the division by load
    /// (`shard::partition_tests`) improves, the time of the slowest shard, is
    /// the time of the job only where the shards run side by side, on separate
    /// workers (`run_task` per shard, results put together by
    /// `complete::aggregate_shard_group`). With `fail-fast`, the shards after a
    /// failed one are not run (they end `cancelled`).
    fn run_unit(&self, ui: usize, u: &Unit, waited: UnitWait, ws: &Path) -> UnitResult {
        let w = &self.plan.selected[u.wf].wf;
        let locked = self.unit_locked(u);
        // The unit is run as its tasks, in the order the plan gives them, in
        // the one workspace of the unit (a local run's shortcut: a task run
        // elsewhere gets a checkout of its own). The variants of a matrix job
        // are run together, as the job.
        let mut inputs = TaskInputs::default();
        let mut jobs = Vec::new();
        let mut outcomes: Vec<JobOutcome> = Vec::new();
        // the shards of each split job that were handled so far
        let mut shards: HashMap<String, ShardHold> = HashMap::new();
        // A copy of the setup workspace is another workspace: it gets an id of
        // its own, and the receipts of the setup are bound to it, as the copy
        // holds what the setup made.
        let copy_id = (ws != self.wt)
            .then(|| setup::ensure_workspace_id(ws).ok())
            .flatten();
        let origin = setup::workspace_id(&self.wt);
        // The receipts are this run's own. In the setup workspace they are
        // believed as they are. A copy is checked once, here, before any task
        // wrote in it: what the setup made must be in it as the receipt says;
        // after that the tasks of the unit trust the receipt even when one of
        // them wrote next to what the install made. A copy that does not
        // match has its receipts checked again by each task, and ignored.
        let mut copy_checked: HashMap<String, bool> = HashMap::new();
        if copy_id.is_some() {
            if let Some((m, _)) = &self.receipts {
                for t in self.fp.tasks.iter().filter(|t| t.unit == ui) {
                    if let Some(r) = m.get(&t.id) {
                        copy_checked
                            .entry(t.id.clone())
                            .or_insert_with(|| setup::verify_artifacts(r, ws, true).is_ok());
                    }
                }
            }
        }
        for task in self.fp.tasks.iter().filter(|t| t.unit == ui) {
            if task.variant.as_ref().is_some_and(|v| v.index > 0) {
                continue;
            }
            let receipt = self.receipts.as_ref().and_then(|(m, c)| {
                m.get(&task.id).map(|r| match &copy_id {
                    Some(id) if origin.as_deref() == Some(r.workspace.as_str()) => {
                        (r.rebound(id), c)
                    }
                    _ => (r.clone(), c),
                })
            });
            let verify = copy_id.is_some() && !copy_checked.get(&task.id).copied().unwrap_or(false);
            // With `fail-fast`, the shards that come after a failed one are not
            // run: the job has failed whatever they report.
            if let Some(ts) = &task.shard {
                let hold = shards.entry(ts.group.clone()).or_default();
                if hold.cancel.contains(&task.id) {
                    let why = "cancelled: another shard of the job failed (fail-fast)";
                    for id in &task.jobs {
                        let job = self.plan.job(u.wf, id);
                        let r = JobResult {
                            workflow: w.file.clone(),
                            job: id.clone(),
                            display: format!(
                                "{} (shard {}/{})",
                                job.name.clone().unwrap_or_else(|| id.clone()),
                                ts.index + 1,
                                ts.count
                            ),
                            outcome: Outcome::Skip(why.into()),
                            secs: 0.0,
                            steps: vec![],
                            cancelled: true,
                            time: None,
                            build_cache: None,
                            os_note: None,
                        };
                        hold.outcomes.push(outcome_of(id, None, &r, &Map::new()));
                        jobs.push(r);
                    }
                    hold.last = jobs.len().checked_sub(1);
                    hold.handled.insert(task.id.clone());
                    self.settle_shards(task, hold, &mut jobs, &mut outcomes, &mut inputs);
                    continue;
                }
            }
            match self.run_task(
                ws,
                task,
                &inputs,
                receipt.as_ref().map(|(r, c)| (r, *c)),
                verify,
                locked,
                true,
            ) {
                Ok(r) => {
                    // A shard is not the job: the job is its shards together,
                    // checked against the tests they were to run.
                    if let Some(ts) = &task.shard {
                        for o in &r.outcomes {
                            inputs.run_cancelled |= o.status == JobStatus::Cancelled;
                        }
                        jobs.extend(r.jobs);
                        let hold = shards.entry(ts.group.clone()).or_default();
                        hold.last = jobs.len().checked_sub(1);
                        hold.outcomes.extend(r.outcomes);
                        hold.reports.extend(r.shard);
                        hold.handled.insert(task.id.clone());
                        self.settle_shards(task, hold, &mut jobs, &mut outcomes, &mut inputs);
                        continue;
                    }
                    for o in r.outcomes {
                        inputs.run_cancelled |= o.status == JobStatus::Cancelled;
                        outcomes.push(o.clone());
                        inputs.needs.insert(o.job.clone(), o);
                    }
                    jobs.extend(r.jobs);
                }
                Err(e) => {
                    let reason = format!("{e:#}");
                    // The jobs of a task that could not be run failed: the
                    // jobs that need them must see that, not a missing need.
                    // A shard that could not be run is a shard the job is
                    // missing: the job fails once, when its shards are done.
                    for id in &task.jobs {
                        let o = JobOutcome {
                            job: id.clone(),
                            variant: None,
                            status: JobStatus::Failure,
                            outputs: Default::default(),
                            skipped: Some(reason.clone()),
                            ancestor_failed: false,
                        };
                        if let Some(ts) = &task.shard {
                            shards.entry(ts.group.clone()).or_default().outcomes.push(o);
                        } else {
                            outcomes.push(o.clone());
                            inputs.needs.insert(id.clone(), o);
                        }
                    }
                    // every entry of a matrix job failed, not one in its place
                    for id in &task.jobs {
                        let job = self.plan.job(u.wf, id);
                        let base = job.name.clone().unwrap_or(id.clone());
                        let displays: Vec<String> =
                            match crate::dag::matrix_plan(self.fp.job(u.wf, id)) {
                                crate::dag::MatrixPlan::Static(v) => v
                                    .iter()
                                    .map(|c| format!("{base} ({})", matrix::describe(c)))
                                    .collect(),
                                _ => vec![base],
                            };
                        for display in displays {
                            jobs.push(JobResult {
                                workflow: w.file.clone(),
                                job: id.clone(),
                                display,
                                outcome: Outcome::Error(reason.clone()),
                                secs: 0.0,
                                steps: vec![],
                                cancelled: false,
                                time: None,
                                build_cache: None,
                                os_note: None,
                            });
                        }
                    }
                    if let Some(ts) = &task.shard {
                        let hold = shards.entry(ts.group.clone()).or_default();
                        hold.last = jobs.len().checked_sub(1);
                        hold.errored = true;
                        hold.handled.insert(task.id.clone());
                        self.settle_shards(task, hold, &mut jobs, &mut outcomes, &mut inputs);
                    }
                }
            }
        }
        // A split job whose shards did not all come: it has failed, and it
        // has its one outcome now.
        for (group, hold) in shards.iter_mut().filter(|(_, h)| !h.done) {
            self.finish_shards(group, hold, &mut jobs, &mut outcomes, &mut inputs);
        }
        charge(&mut jobs, waited);
        UnitResult {
            unit: Some(ui),
            workflow: w.file.clone(),
            jobs,
            waited_secs: waited.total(),
            copy_secs: None,
            cached: None,
            outcomes,
        }
    }

    /// A shard is handled: with `fail-fast` the shards that have not run are
    /// to be cancelled once one failed, and when all are handled the job has
    /// its outcome.
    fn settle_shards(
        &self,
        task: &ExecutionTask,
        hold: &mut ShardHold,
        jobs: &mut [JobResult],
        outcomes: &mut Vec<JobOutcome>,
        inputs: &mut TaskInputs,
    ) {
        let Some(ts) = &task.shard else { return };
        hold.job = task.jobs.join("+");
        let group = self.fp.shard_groups.iter().find(|g| g.id == ts.group);
        if let Some(g) = group {
            let agg = crate::complete::aggregate_shard_group(g, &hold.reports);
            hold.cancel.extend(agg.cancel);
            if g.fail_fast && hold.errored {
                hold.cancel.extend(
                    g.shards
                        .iter()
                        .filter(|s| !hold.handled.contains(*s))
                        .cloned(),
                );
            }
            if hold.handled.len() < g.shards.len() {
                return;
            }
        }
        self.finish_shards(&ts.group, hold, jobs, outcomes, inputs);
    }

    /// The one outcome of a split job: its shards together, checked against the
    /// tests they were to run, with every shard there and no output on which
    /// they differ. Whatever is wrong makes the job fail.
    fn finish_shards(
        &self,
        group: &str,
        hold: &mut ShardHold,
        jobs: &mut [JobResult],
        outcomes: &mut Vec<JobOutcome>,
        inputs: &mut TaskInputs,
    ) {
        if std::mem::replace(&mut hold.done, true) {
            return;
        }
        let mut problems = match self.fp.shard_groups.iter().find(|g| g.id == group) {
            Some(g) => crate::complete::aggregate_shard_group(g, &hold.reports).problems(),
            None => vec![format!("the plan has no shard group `{group}`")],
        };
        problems.extend(task::conflicting_outputs(&hold.outcomes));
        let mut o = combine(&hold.job, std::mem::take(&mut hold.outcomes));
        if !problems.is_empty() && o.status == JobStatus::Success {
            let why = problems.join("; ");
            o.status = JobStatus::Failure;
            o.skipped = Some(why.clone());
            if let Some(last) = hold.last.and_then(|i| jobs.get_mut(i)) {
                last.outcome = Outcome::Error(why);
            }
        }
        outcomes.push(o.clone());
        inputs.needs.insert(o.job.clone(), o);
    }

    /// Whether a task holds the per-repository lock while it runs (see
    /// `unit_locked`).
    pub(crate) fn task_locked(&self, t: &ExecutionTask) -> bool {
        t.exclusive && (!self.isolated() || !t.services.is_empty())
    }

    /// Run the jobs of `task` in `ws`, in order, against the results `inputs`
    /// holds for the jobs it needs. `locked`: the caller holds the repository
    /// lock. `whole_matrix`: for a task that is one variant of a matrix job,
    /// run all the variants (as one job) instead.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn run_task(
        &self,
        ws: &Path,
        task: &ExecutionTask,
        inputs: &TaskInputs,
        prepared: Option<(&PreparedReceipt, &TemplateContext)>,
        // whether to hash what the receipt describes before believing it: for
        // a receipt that comes from outside, yes; for the run's own receipt
        // in the workspace it was made for (or a copy checked when it was
        // made), no
        verify_contents: bool,
        locked: bool,
        whole_matrix: bool,
    ) -> Result<TaskResult> {
        self.validate_source()?;
        anyhow::ensure!(
            self.selected
                .as_ref()
                .is_none_or(|(selection, _)| &selection.task == task),
            "selected dispatch task mismatch"
        );
        let wi = self
            .plan
            .selected
            .iter()
            .position(|s| s.wf.file == task.workflow)
            .with_context(|| format!("the plan has no workflow {}", task.workflow))?;
        let sel = &self.plan.selected[wi];
        let w = &sel.wf;
        // A shard's task runs its own command in place of one step. When that
        // cannot be done, the task is not run at all: running the job as it is
        // would run every test once per shard, and its result would stand for
        // the whole job.
        if let Some(ts) = &task.shard {
            if let Err(why) = self.check_shard_task(wi, task, ts) {
                bail!("task {} is a shard of a split job, but {why}", task.id);
            }
        }
        for id in &task.jobs {
            let job = self.plan.job(wi, id);
            if let Some(n) = job
                .needs
                .iter()
                .find(|n| !task.jobs.contains(n) && !inputs.needs.contains_key(*n))
            {
                bail!(
                    "task {} needs the result of job `{n}`; none was given",
                    task.id
                );
            }
        }
        let only = match (&task.variant, whole_matrix) {
            (Some(v), false) => Some(v.index),
            _ => None,
        };
        // A receipt is believed only for this commit, this workspace and the
        // template key this task's recipe has here; otherwise the task does all
        // its setup itself and says so.
        let mut receipt_ignored = None;
        let places = match prepared {
            Some((r, tctx)) => match setup::derive_in(&self.plan, &self.hoisted, task)?
                .prepared_places(
                    r,
                    &self.source_identity(),
                    setup::workspace_id(ws).as_deref(),
                    ws,
                    tctx,
                    verify_contents,
                ) {
                Ok(p) => p,
                Err(why) => {
                    receipt_ignored = Some(why);
                    HashMap::new()
                }
            },
            None => HashMap::new(),
        };
        let none = HashSet::new();
        let mut needs_ctx = inputs.context();
        let mut jobs = Vec::new();
        let mut outcomes = Vec::new();
        let mut shard = None;
        for id in &task.jobs {
            let job = self.plan.job(wi, id);
            // `failure()` of a job: a job it needs, or one of theirs, failed
            let ancestor_failed = job.needs.iter().any(|n| {
                outcomes
                    .iter()
                    .find(|o: &&JobOutcome| &o.job == n)
                    .or_else(|| inputs.needs.get(n))
                    .is_some_and(JobOutcome::failed_or_ancestor_failed)
            });
            let results = self.run_job(
                ws,
                w,
                &sel.event,
                job,
                &needs_ctx,
                ancestor_failed,
                inputs.run_cancelled || self.ctx.cancel.is_cancelled(),
                places.get(id).unwrap_or(&none),
                locked,
                only,
                task.shard.as_ref(),
            );
            let parts: Vec<JobOutcome> = results
                .iter()
                .enumerate()
                .map(|(i, (r, o))| outcome_of(id, only.or(Some(i)), r, o))
                .collect();
            let outcome = match only {
                Some(_) => parts.into_iter().next().unwrap_or_else(|| JobOutcome {
                    job: id.clone(),
                    variant: only,
                    status: JobStatus::Success,
                    outputs: Default::default(),
                    skipped: None,
                    ancestor_failed: false,
                }),
                None => combine(id, parts),
            };
            let outcome = JobOutcome {
                ancestor_failed,
                ..outcome
            };
            needs_ctx.insert(id.clone(), task::ctx_of(&outcome));
            let results: Vec<JobResult> = results.into_iter().map(|r| r.0).collect();
            if let Some(ts) = &task.shard {
                shard = Some(self.shard_outcome(ws, w, job, task, ts, results.first()));
            }
            jobs.extend(results);
            outcomes.push(outcome);
        }
        Ok(TaskResult {
            schema_version: crate::wire::wire_version(),
            task: task.id.clone(),
            shard,
            jobs,
            outcomes,
            receipt_ignored,
            artifacts: artifact_io::published_by(
                &self.run_dir,
                &task.workflow,
                &task
                    .jobs
                    .iter()
                    .map(|j| dag::node_id(&task.workflow, j))
                    .collect::<Vec<_>>(),
            ),
        })
    }

    /// Whether the step a shard's command replaces is what the plan says it
    /// is: one plain command of the runner the shard was made for, run by a
    /// shell that reads it as one, in the directory the tests were listed in,
    /// and not allowed to fail without failing the job. The plan is read again
    /// here, not believed: a plan that was changed after the split must not
    /// run every test once per shard.
    fn check_shard_task(
        &self,
        wi: usize,
        task: &ExecutionTask,
        ts: &dag::TaskShard,
    ) -> Result<(), String> {
        use crate::shard::{adapters, SplitMode};
        let w = &self.plan.selected[wi].wf;
        let bad = |what: &str| {
            Err(format!(
                "step {} of its job is not a command of runner `{}` that can be given the shard's tests ({what})",
                ts.step, ts.runner.runner
            ))
        };
        let job = (task.jobs.len() == 1).then(|| self.plan.job(wi, &task.jobs[0]));
        let Some((job, step)) = job.and_then(|j| Some((j, j.steps.get(ts.step)?))) else {
            return bad("there is no such step");
        };
        let Some(run) = step.run.as_ref().filter(|_| step.uses.is_none()) else {
            return bad("it is not a `run` step");
        };
        if step.continue_on_error {
            return bad("it may fail without failing the job");
        }
        if !matches!(
            plan::resolved_shell(w, job, step).as_deref().map(str::trim),
            None | Some("bash") | Some("sh")
        ) {
            return bad("its shell does not read one command");
        }
        if plan::step_dir(w, job, step) != ts.dir {
            return bad("its working directory is not where the tests were listed");
        }
        let Some(parsed) = adapters::parse_command(run) else {
            return bad("it is not one plain command");
        };
        if parsed.runner != ts.runner.runner
            || parsed.args != ts.runner.config
            || !parsed.blocked.is_empty()
        {
            return bad("it is not the command the shards were made from");
        }
        if crate::shard::isolation::reason_in(&w.env, job).is_some() {
            return bad("the job starts a container, a server or a service its shards would share");
        }
        if crate::shard::isolation::coverage_reason(&w.env, job).is_some() {
            return bad("the job collects coverage, which its shards would each measure in part");
        }
        let caps = adapters::from_info(&ts.runner, "").map(|a| a.capabilities());
        let Some(caps) = caps else {
            return bad("the shard has no tests to run");
        };
        if ts.mode == SplitMode::Single || (ts.mode == SplitMode::Listed && ts.tests.is_empty()) {
            return bad("the shard has no tests to run");
        }
        if (ts.mode == SplitMode::Listed && !caps.targets)
            || (ts.mode == SplitMode::Native && !caps.native_shard)
        {
            return bad("the runner cannot divide its tests that way");
        }
        Ok(())
    }

    /// What the shard `ts` of `task` reported, from the log of the step that
    /// ran its tests. A step that did not run (the job's condition, an earlier
    /// step that failed) reported nothing, and the outcome says it failed.
    fn shard_outcome(
        &self,
        ws: &Path,
        w: &Workflow,
        job: &Job,
        task: &ExecutionTask,
        ts: &dag::TaskShard,
        result: Option<&JobResult>,
    ) -> crate::shard::ShardOutcome {
        use crate::shard::{adapters, CommandOutput, ShardOutcome};
        let none = |exit_ok| ShardOutcome {
            job_id: job.id.clone(),
            shard_id: task.id.clone(),
            tests: vec![],
            exit_ok,
            parsed: false,
        };
        let Some(step) = job.steps.get(ts.step) else {
            return none(false);
        };
        let root = ws.join(plan::step_dir(w, job, step));
        let ran = result.and_then(|r| r.steps.get(ts.step));
        let (Some(ran), Some(adapter)) = (
            ran,
            adapters::from_info(&ts.runner, &root.to_string_lossy()),
        ) else {
            return none(false);
        };
        let log = ran
            .log
            .as_ref()
            .and_then(|l| fs::read(l).ok())
            .map(|b| String::from_utf8_lossy(&b).into_owned());
        let out = CommandOutput {
            stdout: log.clone().unwrap_or_default(),
            stderr: String::new(),
            success: ran.outcome == Outcome::Pass && ran.exit == Some(0),
            exit: ran.exit,
        };
        let mut o = adapter.collect_given(&job.id, &task.id, &out, &ts.tests);
        o.parsed &= log.is_some();
        o
    }

    /// One job, all its matrix combinations. Returns each combination's result and outputs.
    #[allow(clippy::too_many_arguments)]
    fn run_job(
        &self,
        ws: &Path,
        w: &Workflow,
        event: &str,
        job: &Job,
        needs: &Map<String, Value>,
        // a job it needs, or one of theirs, failed
        ancestor_failed: bool,
        // the run was cancelled
        run_cancelled: bool,
        // steps (by index) the task's setup already did
        prepared: &HashSet<usize>,
        // the unit holds the per-repository lock
        locked: bool,
        // run only this entry of the matrix
        only: Option<usize>,
        // the part of a split job this runs: its step runs the shard's command
        shard: Option<&dag::TaskShard>,
    ) -> Vec<(JobResult, Map<String, Value>)> {
        let gh = self.github_ctx(ws, w, event, &job.id);
        let skip = |display: String, reason: String| {
            (
                JobResult {
                    workflow: w.file.clone(),
                    job: job.id.clone(),
                    display,
                    outcome: Outcome::Skip(reason),
                    secs: 0.0,
                    steps: vec![],
                    cancelled: false,
                    time: None,
                    build_cache: None,
                    os_note: None,
                },
                Map::new(),
            )
        };
        // the run was cancelled before this entry started
        let cancelled_skip = |display: String| {
            let mut r = skip(display, "cancelled".into());
            r.0.cancelled = true;
            r
        };
        let error = |display: String, reason: String| {
            (
                JobResult {
                    workflow: w.file.clone(),
                    job: job.id.clone(),
                    display,
                    outcome: Outcome::Error(reason),
                    secs: 0.0,
                    steps: vec![],
                    cancelled: false,
                    time: None,
                    build_cache: None,
                    os_note: None,
                },
                Map::new(),
            )
        };

        // The OS each entry's `runs-on` names. Every job runs on the host: the
        // entries of another OS that a leg of the host's OS stands in for are
        // not run, the others run with a note. The shared evaluation stays
        // free of the host; a member a driver selected was placed by its host.
        let host = os_legs::Family::host();
        let legs = if self.selected.is_none() {
            self.os_legs_of(job, &gh, needs, shard, &self.ctx.facts().contexts(w, event))
        } else {
            None
        };
        let evaluated = match &self.selected {
            Some((selection, facts)) => {
                selection.worker_evaluation(gh, self.runner_ctx(), needs, facts)
            }
            None => crate::job_evaluate::evaluate_job(
                job,
                gh,
                self.runner_ctx(),
                needs,
                ancestor_failed,
                run_cancelled,
                only,
                shard,
                Some(&self.ctx.facts().contexts(w, event)),
            ),
        };
        let mut out = Vec::new();
        let mut notes: Vec<(usize, String)> = Vec::new();
        let mut todo = Vec::new();
        for (k, entry) in evaluated.entries.into_iter().enumerate() {
            match entry.decision {
                crate::job_evaluate::Decision::Run(cm) => {
                    let leg = legs.as_ref().and_then(|l| l.get(only.unwrap_or(k)));
                    match leg {
                        Some(OsLeg {
                            os: Some((family, label)),
                            twin: Some(twin),
                        }) => out.push(Some(skip(
                            entry.display,
                            os_legs::not_run_reason(label, *family, host, twin),
                        ))),
                        _ => {
                            if let Some((family, label)) =
                                leg.and_then(|l| l.os.as_ref()).filter(|(f, _)| *f != host)
                            {
                                notes.push((out.len(), os_legs::ran_on_note(label, *family, host)));
                            }
                            todo.push((out.len(), cm, entry.display));
                            out.push(None);
                        }
                    }
                }
                crate::job_evaluate::Decision::Skip(reason) => {
                    out.push(Some(skip(entry.display, reason)))
                }
                crate::job_evaluate::Decision::Error(reason) => {
                    out.push(Some(error(entry.display, reason)))
                }
            }
        }

        let exclusive = plan::is_exclusive(job);
        let failed = AtomicBool::new(false);
        let stop = job.fail_fast.then_some(&failed);
        let one = |ws: &Path, cm: Map<String, Value>, display: String| {
            // Something rewriting cannot reach (a `container_name:`) still needs
            // the lock. Taken before the slot, in the order units take them.
            let requested_at_ms = now_ms();
            let t_lock = Instant::now();
            let lock = if exclusive && !locked && self.fixed_resources(ws, w, job, &cm) {
                match self.lock() {
                    Ok(Some(l)) => Some(l),
                    Ok(None) => return cancelled_skip(display),
                    // no lock file: run without the lock rather than not at all
                    Err(_) => None,
                }
            } else {
                None
            };
            let wait_lock = t_lock.elapsed().as_secs_f64();
            let t_slot = Instant::now();
            let slot = if exclusive {
                match self.container_slot() {
                    Ok(Some(s)) => Some(s),
                    Ok(None) => return cancelled_skip(display),
                    // no lock files: run without a slot rather than not at all
                    Err(_) => None,
                }
            } else {
                None
            };
            let wait_slot = t_slot.elapsed().as_secs_f64();
            if self.ctx.cancel.is_cancelled() {
                return cancelled_skip(display);
            }
            if stop.is_some_and(|s| s.load(Ordering::SeqCst)) {
                return skip(display, "fail-fast".into());
            }
            let mut r = self.run_combo(ws, w, job, prepared, cm, display, stop, shard);
            drop(slot);
            drop(lock);
            let secs = r.0.secs;
            let t = r.0.time.get_or_insert_with(|| JobTime {
                work_secs: secs,
                ..JobTime::default()
            });
            t.wait_lock_secs += wait_lock;
            t.wait_slot_secs += wait_slot;
            if t.started_at_ms > 0 {
                t.requested_at_ms = requested_at_ms.min(t.started_at_ms);
            }
            if matches!(r.0.outcome, Outcome::Fail | Outcome::Error(_)) {
                failed.store(true, Ordering::SeqCst);
            }
            r
        };
        // Each combination at once, in its own copy of the workspace, as each
        // gets its own runner on GitHub. Only with task-traffic-controller or an
        // executor, which keep the CPU in check (an executor is called by up to
        // `max_parallel` legs at once), and for exclusive jobs only when they
        // cannot collide.
        let at_once = job.max_parallel.unwrap_or(usize::MAX);
        if todo.len() > 1
            && at_once > 1
            && (self.opts.traffic_controller.is_some() || self.opts.executor.is_some())
            && (!exclusive || !locked)
        {
            let done = Mutex::new(Vec::new());
            let sem = Semaphore {
                free: Mutex::new(at_once),
                cv: Condvar::new(),
            };
            std::thread::scope(|scope| {
                for (i, cm, display) in todo {
                    let (one, done, sem) = (&one, &done, &sem);
                    scope.spawn(move || {
                        sem.acquire();
                        // the pid stays last in the name: cleanup scripts read it from there
                        let copy = self.wt.with_file_name(format!(
                            "{}-c{}-{}",
                            self.workspace_name(),
                            self.seq.fetch_add(1, Ordering::SeqCst),
                            std::process::id()
                        ));
                        let r = match self.copy_of(ws, &copy) {
                            Ok(()) => one(&copy, cm, display),
                            Err(e) => error(display, format!("cannot copy the worktree: {e:#}")),
                        };
                        self.remove_copy(&copy);
                        sem.release();
                        done.lock().unwrap().push((i, r));
                    });
                }
            });
            for (i, r) in done.into_inner().unwrap() {
                out[i] = Some(r);
            }
        } else {
            for (i, cm, display) in todo {
                out[i] = Some(one(ws, cm, display));
            }
        }
        for (i, note) in notes {
            if let Some(Some((r, _))) = out.get_mut(i) {
                r.os_note = Some(note);
            }
        }
        out.into_iter().flatten().collect()
    }

    /// The OS of every entry of the job's matrix, and the name of the entry
    /// of the host's OS that stands in for it. `None` when the job has no
    /// entries to tell apart (its matrix does not expand, or it is not run).
    fn os_legs_of(
        &self,
        job: &Job,
        gh: &Value,
        needs: &Map<String, Value>,
        shard: Option<&dag::TaskShard>,
        facts: &Map<String, Value>,
    ) -> Option<Vec<OsLeg>> {
        job.runs_on.as_ref()?;
        // every entry with its contexts and name, whatever its `if:` and the
        // jobs it needs say (no `if:` would mean `success()`)
        let mut all = job.clone();
        all.cond = Some("always()".into());
        let entries = crate::job_evaluate::evaluate_job(
            &all,
            gh.clone(),
            self.runner_ctx(),
            needs,
            false,
            false,
            None,
            shard,
            Some(facts),
        )
        .entries;
        let mut contexts = Vec::new();
        let mut displays = Vec::new();
        for entry in entries {
            match entry.decision {
                crate::job_evaluate::Decision::Run(cm) => {
                    contexts.push(cm);
                    displays.push(entry.display);
                }
                _ => return None,
            }
        }
        let os_of: Vec<Option<(os_legs::Family, String)>> = contexts
            .iter()
            .map(|cm| os_legs::family_of_leg(job, cm))
            .collect();
        let twin_of: Vec<Option<usize>> = if self.opts.all_os_legs {
            vec![None; contexts.len()]
        } else {
            let legs: Vec<os_legs::Leg> = os_of
                .iter()
                .zip(&contexts)
                .map(|(o, cm)| os_legs::Leg {
                    family: o.as_ref().map(|(f, _)| *f),
                    matrix: cm
                        .get("matrix")
                        .and_then(Value::as_object)
                        .cloned()
                        .unwrap_or_default(),
                })
                .collect();
            os_legs::twins(os_legs::Family::host(), job, &legs)
        };
        Some(
            os_of
                .into_iter()
                .zip(twin_of)
                .map(|(os, twin)| OsLeg {
                    os,
                    twin: twin.map(|t| displays[t].clone()),
                })
                .collect(),
        )
    }

    /// Evaluate `pairs` into `into`. Says whether a secret that cannot be
    /// supplied was read.
    fn eval_env(
        host: &ExecContext,
        ws: &Path,
        given: Option<&crate::facts::Secrets>,
        pairs: &[(String, String)],
        cm: &Map<String, Value>,
        into: &mut Map<String, Value>,
        maps: &[PortMap],
    ) -> Result<bool> {
        let mut secrets = false;
        for (k, v) in pairs {
            let mut ctx_map = cm.clone();
            ctx_map.insert("env".into(), Value::Object(into.clone()));
            let mut ctx = Ctx::new(&ctx_map, Status::Success)
                .with_token(host)
                .with_workspace(ws);
            if let Some(s) = given {
                ctx = ctx.with_secrets(s);
            }
            let val = expr::interpolate(v, &ctx)?;
            secrets |= ctx.used_secrets.get();
            into.insert(k.clone(), Value::String(rewrite_env_value(k, &val, maps)));
        }
        Ok(secrets)
    }

    #[allow(clippy::too_many_arguments)]
    fn run_combo(
        &self,
        ws: &Path,
        w: &Workflow,
        job: &Job,
        prepared: &HashSet<usize>,
        mut cm: Map<String, Value>,
        display: String,
        // set when another entry of a fail-fast matrix failed
        stop: Option<&AtomicBool>,
        // the part of a split job this runs: its step runs the shard's command
        shard: Option<&dag::TaskShard>,
    ) -> (JobResult, Map<String, Value>) {
        let native_scope = native_step::NativeScope::default();
        let t0 = Instant::now();
        let started_at_ms = now_ms();
        let mut stopped = false;
        let mut steps: Vec<StepResult> = Vec::new();
        let mut names = Vec::new();
        let finish = |outcome: Outcome, steps: Vec<StepResult>, t0: Instant| JobResult {
            workflow: w.file.clone(),
            job: job.id.clone(),
            display: display.clone(),
            outcome,
            secs: t0.elapsed().as_secs_f64(),
            steps,
            cancelled: false,
            time: None,
            build_cache: None,
            os_note: None,
        };

        // the job that stands for a call of a reusable workflow: what the
        // called jobs came to, and the workflow's outputs from them
        if let Some(called) = job.call.as_ref().filter(|c| !c.jobs.is_empty()) {
            let (outcome, outputs) = called_result(&called.jobs, &job.outputs, &cm, ws);
            return (finish(outcome, steps, t0), outputs);
        }

        // `concurrency:`: one job of a group at a time on this machine,
        // across runs; held until the job is over
        let group_t0 = Instant::now();
        let _group = match &job.concurrency {
            None => None,
            Some(c) => {
                let group = expr::interpolate(&c.group, &Ctx::new(&cm, Status::Success));
                match group {
                    Ok(g) if g.trim().is_empty() => None,
                    Ok(g) => match port_lock::GroupLock::acquire(
                        &self.shared_locks,
                        &g,
                        &|| self.ctx.cancel.is_cancelled(),
                        &mut || eprintln!("local-ci: waiting for concurrency group {g}"),
                    ) {
                        Ok(Some(l)) => Some(l),
                        other => {
                            let (outcome, cancelled) = match other {
                                Err(e) => (Outcome::Error(format!("concurrency: {e}")), false),
                                _ => (Outcome::Error("concurrency: cancelled".into()), true),
                            };
                            let mut r = finish(outcome, steps, t0);
                            r.cancelled = cancelled;
                            return (r, Map::new());
                        }
                    },
                    Err(e) => {
                        return (
                            finish(Outcome::Error(format!("concurrency: {e:#}")), steps, t0),
                            Map::new(),
                        )
                    }
                }
            }
        };

        // services
        let mut maps = Vec::new();
        let mut services_ctx = Map::new();
        // held until this job has removed its service containers (the end of
        // this function, after the last `stop_services`)
        // `container:`: the image the steps run in; none when it is written
        // as an expression that comes to nothing (as on GitHub)
        let image = match job.container_spec.as_ref().map(|c| {
            expr::interpolate(&c.image, &Ctx::new(&cm, Status::Success).with_workspace(ws))
        }) {
            None => None,
            Some(Ok(i)) if i.trim().is_empty() => None,
            Some(Ok(i)) => Some(i.trim().to_string()),
            Some(Err(e)) => {
                return (
                    finish(Outcome::Error(format!("container: {e:#}")), steps, t0),
                    Map::new(),
                )
            }
        };
        let _host_ports = match self.lock_fixed_host_ports(w, job, image.is_none()) {
            Ok(Some(l)) => l,
            other => {
                let (outcome, cancelled) = match other {
                    Err(e) => (Outcome::Error(format!("services: {e:#}")), false),
                    _ => (Outcome::Error("services: cancelled".into()), true),
                };
                let mut r = finish(outcome, steps, t0);
                r.cancelled = cancelled || self.ctx.cancel.is_cancelled();
                return (r, Map::new());
            }
        };
        // a job in a container has a network of its own, which its
        // services are on under their names
        let net = match &image {
            None => None,
            Some(_) => match self.create_network() {
                Ok(n) => Some(n),
                Err(e) => {
                    return (
                        finish(Outcome::Error(format!("container: {e:#}")), steps, t0),
                        Map::new(),
                    )
                }
            },
        };
        if !job.services.is_empty() {
            match self.start_services(w, job, &cm, &mut names, net.as_deref()) {
                Ok((m, sc)) => {
                    maps = m;
                    services_ctx = sc;
                }
                Err(e) => {
                    self.stop_job(&names, net.as_deref(), &mut steps);
                    let mut r = finish(Outcome::Error(format!("services: {e:#}")), steps, t0);
                    r.cancelled = self.ctx.cancel.is_cancelled();
                    return (r, Map::new());
                }
            }
        }
        cm.insert(
            "job".into(),
            json!({"status": "success", "services": services_ctx}),
        );
        // in memory only: never in a plan, a result or a log
        let job_secrets = self.job_secrets(job, &cm);
        let container = match (&image, &net) {
            (Some(image), Some(net)) => {
                match self.start_job_container(job, image, net, ws, &cm, &job_secrets, &mut names) {
                    Ok(id) => Some(id),
                    Err(e) => {
                        self.stop_job(&names, Some(net), &mut steps);
                        let e = self.hide_token(format!("{e:#}"));
                        let mut r = finish(Outcome::Error(format!("container: {e}")), steps, t0);
                        r.cancelled = self.ctx.cancel.is_cancelled();
                        return (r, Map::new());
                    }
                }
            }
            _ => None,
        };

        // A job that starts containers or test servers must not bind what
        // another run, or a matrix entry beside it, binds.
        let exclusive = plan::is_exclusive(job);
        let port_env = match &self.opts.portool {
            // Not with `services:`: the job's database is the service, and a
            // script that honours portool's ports would look for its own instead.
            Some(bin)
                if exclusive
                    && job.services.is_empty()
                    && container.is_none()
                    && ws.join(".portool.toml").is_file() =>
            {
                // before the sync: it may take a block and still fail
                self.synced.lock().unwrap().insert(ws.to_path_buf());
                match crate::portool::sync(self.ctx, bin, ws) {
                    Ok(v) => v,
                    Err(e) => {
                        self.stop_job(&names, net.as_deref(), &mut steps);
                        return (
                            finish(Outcome::Error(format!("{e:#}")), steps, t0),
                            Map::new(),
                        );
                    }
                }
            }
            _ => vec![],
        };

        // workflow + job env
        let mut env_ctx = Map::new();
        if let Err(e) = Self::eval_env(
            self.ctx,
            ws,
            Some(&job_secrets),
            &w.env,
            &cm,
            &mut env_ctx,
            &maps,
        )
        .and_then(|_| {
            Self::eval_env(
                self.ctx,
                ws,
                Some(&job_secrets),
                &job.env,
                &cm,
                &mut env_ctx,
                &maps,
            )
        })
        .and_then(|_| {
            if exclusive {
                let fixed: Vec<u16> = env_ctx
                    .iter()
                    .filter(|(k, _)| port_key(k))
                    .filter_map(|(_, v)| port_literal(&expr::to_string(v)))
                    .collect();
                map_literals(fixed, &mut maps)?;
                for (k, v) in env_ctx.iter_mut() {
                    let s = expr::to_string(v);
                    let r = rewrite_env_value(k, &s, &maps);
                    if r != s {
                        *v = Value::String(r);
                    }
                }
            }
            Ok(())
        }) {
            self.stop_job(&names, net.as_deref(), &mut steps);
            return (
                finish(Outcome::Error(format!("env: {e:#}")), steps, t0),
                Map::new(),
            );
        }
        let mut bc = if container.is_some() {
            None
        } else {
            self.build_cache_start(ws, w, job, &cm, &env_ctx)
        };
        // what the cache steps of this job save when it ends: (key, path lines)
        let mut cache_saves: Vec<(String, Vec<String>)> = Vec::new();
        let job_min = job.timeout_minutes.unwrap_or(self.opts.job_timeout_min);
        let job_timeout = Duration::from_secs_f64(60.0 * job_min);
        let mut steps_ctx = Map::new();
        let mut extra_env: Vec<(String, String)> = Vec::new();
        // what `::add-mask::` registered: masked for the rest of the job
        let mut job_masks: Vec<Vec<u8>> = Vec::new();
        let mut extra_path: Vec<String> = Vec::new();
        let mut failed = false;
        // `docker compose` without `-p` would share the project of the main checkout's directory.
        let compose_default = self.resource_name();
        let tag = format!("lc{}", &compose_default["local-ci-".len()..]);
        let mut projects = vec![compose_default.clone()];
        self.ctx.cancel.track_compose(compose_default.clone());
        let mut errored: Option<String> = None;
        // the first error was the run being cancelled
        let mut cancelled = false;
        // task-traffic-controller's queue, summed over the steps
        // (the wait for the concurrency group is not the job's running time)
        let mut queue = if job.concurrency.is_some() {
            group_t0.elapsed()
        } else {
            Duration::ZERO
        };
        // the values the job's steps registered with `::add-mask::`
        // the local composite actions the current step is in, outermost first
        let mut stack: Vec<Scope> = Vec::new();

        for (n, s) in job.steps.iter().enumerate() {
            // leave the composite actions this step is not part of
            while let Some(top) = stack.last() {
                if s.frames
                    .get(stack.len() - 1)
                    .is_some_and(|f| f.id == top.frame.id)
                {
                    break;
                }
                let sc = stack.pop().expect("a scope");
                leave_scope(sc, &mut steps_ctx, &mut stack, &cm, ws, errored.is_some());
            }
            // and enter the ones it starts
            for f in s.frames.iter().skip(stack.len()) {
                let status = if self.ctx.cancel.is_cancelled() || stopped {
                    Status::Cancelled
                } else if failed || errored.is_some() || stack.iter().any(|sc| sc.failed) {
                    Status::Failure
                } else {
                    Status::Success
                };
                let mut fcm = cm.clone();
                fcm.insert("steps".into(), Value::Object(steps_ctx.clone()));
                let mut fenv = env_ctx.clone();
                for (k, v) in &extra_env {
                    fenv.insert(k.clone(), Value::String(v.clone()));
                }
                for sc in &stack {
                    fenv.extend(sc.env.clone());
                }
                fcm.insert("env".into(), Value::Object(fenv.clone()));
                in_scope(&mut fcm, &stack, ws);
                let mut skip = stack.last().and_then(|t| t.skip.clone());
                let mut inputs = Map::new();
                let mut env = Map::new();
                let mut secrets = stack.last().is_some_and(|t| t.secrets);
                if skip.is_none() {
                    let ctx = Ctx::new(&fcm, status)
                        .with_token(self.ctx)
                        .with_workspace(ws)
                        .with_secrets(&job_secrets);
                    let entered = expr::condition(f.cond.as_deref(), &ctx).and_then(|go| {
                        if !go {
                            return Ok(false);
                        }
                        for (k, v) in &f.inputs {
                            let x = expr::interpolate(v, &ctx)
                                .with_context(|| format!("inputs.{k}"))?;
                            inputs.insert(k.clone(), Value::String(x));
                        }
                        let mut into = fenv.clone();
                        secrets |= Self::eval_env(
                            self.ctx,
                            ws,
                            Some(&job_secrets),
                            &f.env,
                            &fcm,
                            &mut into,
                            &maps,
                        )?;
                        for (k, _) in &f.env {
                            if let Some(v) = into.remove(k) {
                                env.insert(k.clone(), v);
                            }
                        }
                        Ok(true)
                    });
                    secrets |= ctx.used_secrets.get();
                    match entered {
                        Ok(true) => {}
                        Ok(false) => {
                            skip = Some(if status == Status::Success {
                                "if: false".into()
                            } else {
                                "earlier step failed".into()
                            })
                        }
                        Err(e) => {
                            let e = self.hide_token(format!("{e:#}"));
                            errored.get_or_insert(format!("action {}: {e}", f.action));
                            skip = Some(format!("action {}: {e}", f.action));
                        }
                    }
                }
                stack.push(Scope {
                    frame: f.clone(),
                    outer_steps: std::mem::take(&mut steps_ctx),
                    inputs,
                    env,
                    skip,
                    secrets,
                    failed: false,
                    errored_before: errored.is_some(),
                });
            }
            let raw_label = s.label();
            let label = if raw_label.contains("${{") {
                let mut lcm = cm.clone();
                lcm.insert("steps".into(), Value::Object(steps_ctx.clone()));
                lcm.insert("env".into(), Value::Object(env_ctx.clone()));
                in_scope(&mut lcm, &stack, ws);
                expr::interpolate(
                    &raw_label,
                    &Ctx::new(&lcm, Status::Success).with_workspace(ws),
                )
                .unwrap_or(raw_label)
            } else {
                raw_label
            };
            // a label comes to result.json: the token does not
            let label = self.hide_in_job(&job_masks, label);
            let st0 = Instant::now();
            let push = |steps: &mut Vec<StepResult>,
                        outcome: Outcome,
                        exit: Option<i32>,
                        log: Option<PathBuf>,
                        note: Option<String>| {
                steps.push(StepResult {
                    time: None,
                    label: label.clone(),
                    outcome,
                    exit,
                    secs: st0.elapsed().as_secs_f64(),
                    log,
                    note,
                });
            };
            stopped |= stop.is_some_and(|s| s.load(Ordering::SeqCst));
            let status = if self.ctx.cancel.is_cancelled() || stopped {
                Status::Cancelled
            } else if failed || errored.is_some() || stack.iter().any(|sc| sc.failed) {
                Status::Failure
            } else {
                Status::Success
            };
            // a step of a composite action that is not run
            if let Some(why) = stack.last().and_then(|t| t.skip.clone()) {
                push(&mut steps, Outcome::Skip(why), None, None, None);
                record(&mut steps_ctx, &s.id, "skipped", "skipped", Map::new());
                continue;
            }
            let mut scm = cm.clone();
            scm.insert("steps".into(), Value::Object(steps_ctx.clone()));
            let mut step_env = env_ctx.clone();
            for (k, v) in &extra_env {
                step_env.insert(k.clone(), Value::String(v.clone()));
            }
            for sc in &stack {
                step_env.extend(sc.env.clone());
            }
            scm.insert("env".into(), Value::Object(step_env.clone()));
            in_scope(&mut scm, &stack, ws);
            let go = expr::condition(
                s.cond.as_deref(),
                &Ctx::new(&scm, status)
                    .with_token(self.ctx)
                    .with_workspace(ws)
                    .with_secrets(&job_secrets),
            );
            match go {
                Ok(true) => {}
                Ok(false) => {
                    push(
                        &mut steps,
                        Outcome::Skip(if status == Status::Success {
                            "if: false".into()
                        } else {
                            "earlier step failed".into()
                        }),
                        None,
                        None,
                        None,
                    );
                    record(&mut steps_ctx, &s.id, "skipped", "skipped", Map::new());
                    continue;
                }
                Err(e) => {
                    let e = self.hide_in_job(&job_masks, format!("{e:#}"));
                    push(
                        &mut steps,
                        Outcome::Error(format!("if: {e}")),
                        None,
                        None,
                        None,
                    );
                    errored.get_or_insert(format!("{label}: if: {e}"));
                    continue;
                }
            }

            if let Some(uses) = &s.uses {
                let mut outputs = Map::new();
                let cache_kind = self
                    .actions_cache
                    .as_ref()
                    .and_then(|_| crate::action_cache::parse_uses(uses));
                let (outcome, note) = match (cache_kind, artifact::parse_uses(uses)) {
                    (Some(kind), _) => {
                        let masks = self.scanner(&job_masks);
                        let (o, n, out) =
                            self.cache_step(s, &scm, ws, kind, &masks, &mut cache_saves);
                        outputs = out;
                        (o, n)
                    }
                    (None, Some(Ok(kind))) => {
                        self.artifact_step(ws, w, job, &display, n, s, &scm, kind)
                    }
                    (None, Some(Err(e))) => (Outcome::Error(e), None),
                    (None, None)
                        if container.is_some()
                            && crate::setup_actions::sets_up_a_tool(
                                &uses.split('@').next().unwrap_or(uses).to_ascii_lowercase(),
                            ) =>
                    {
                        (
                            Outcome::Skip(
                                "setup action: the job container's tools are used".into(),
                            ),
                            None,
                        )
                    }
                    (None, None) => self.check_action(uses, s, &scm, ws),
                };
                // what a `with:` value expanded to comes to result.json
                let outcome = match outcome {
                    Outcome::Error(e) => Outcome::Error(self.hide_in_job(&job_masks, e)),
                    Outcome::Skip(e) => Outcome::Skip(self.hide_in_job(&job_masks, e)),
                    o => o,
                };
                let note = note.map(|n| self.hide_in_job(&job_masks, n));
                if let Outcome::Error(e) = &outcome {
                    errored.get_or_insert(format!("{label}: {e}"));
                }
                let o = if matches!(outcome, Outcome::Pass) {
                    "success"
                } else {
                    "skipped"
                };
                push(&mut steps, outcome, None, None, note);
                record(&mut steps_ctx, &s.id, o, o, outputs);
                continue;
            }
            let Some(run) = &s.run else {
                push(
                    &mut steps,
                    Outcome::Skip("no run or uses".into()),
                    None,
                    None,
                    None,
                );
                continue;
            };
            if prepared.contains(&n) {
                push(&mut steps, Outcome::Skip("setup".into()), None, None, None);
                record(&mut steps_ctx, &s.id, "success", "success", Map::new());
                continue;
            }
            if crate::script::remote_effect(run) {
                push(
                    &mut steps,
                    Outcome::Skip("pushes, publishes or deploys".into()),
                    None,
                    None,
                    None,
                );
                record(&mut steps_ctx, &s.id, "skipped", "skipped", Map::new());
                continue;
            }
            // (in a job container a system install is the container's own)
            if container.is_none()
                && crate::script::global_install(run, &|c| self.ctx.find_tool(c).is_some())
                    == crate::script::Install::Needed
            {
                push(
                    &mut steps,
                    Outcome::Skip("installs system packages".into()),
                    None,
                    None,
                    None,
                );
                record(&mut steps_ctx, &s.id, "skipped", "skipped", Map::new());
                continue;
            }
            // interpolate
            let ctx = Ctx::new(&scm, status)
                .with_token(self.ctx)
                .with_workspace(ws)
                .with_secrets(&job_secrets);
            let script = expr::interpolate(run, &ctx);
            let mut env_now = step_env.clone();
            // An install that another job runs here with another shell or env
            // is this job's own: the npm shim must not take another job's mark
            // of it for its own.
            if plan::step_key(w, job, s, &self.plan.ignore_env)
                .is_some_and(|k| self.hoisted.conflicting.contains(&k))
            {
                env_now.insert(
                    "LOCAL_CI_INSTALL_SCOPE".into(),
                    Value::String(job.id.clone()),
                );
            }
            let env_res = Self::eval_env(
                self.ctx,
                ws,
                Some(&job_secrets),
                &s.env,
                &scm,
                &mut env_now,
                &maps,
            );
            let secrets = ctx.used_secrets.get()
                || matches!(env_res, Ok(true))
                || stack.last().is_some_and(|t| t.secrets);
            let (script, mut env_now) = match (script, env_res) {
                (Ok(sc), Ok(_)) => (sc, env_now),
                (Err(e), _) | (_, Err(e)) => {
                    let e = self.hide_in_job(&job_masks, format!("{e:#}"));
                    push(&mut steps, Outcome::Error(e.clone()), None, None, None);
                    errored.get_or_insert(format!("{label}: {e}"));
                    continue;
                }
            };
            let script = if exclusive {
                let fixed: Vec<u16> = assigned_ports(&script)
                    .into_iter()
                    .chain(
                        env_now
                            .iter()
                            .filter(|(k, _)| port_key(k))
                            .filter_map(|(_, v)| port_literal(&expr::to_string(v))),
                    )
                    .collect();
                if let Err(e) = map_literals(fixed, &mut maps) {
                    push(
                        &mut steps,
                        Outcome::Error(format!("{e:#}")),
                        None,
                        None,
                        None,
                    );
                    errored.get_or_insert(format!("{label}: {e:#}"));
                    continue;
                }
                for (k, v) in env_now.iter_mut() {
                    let s = expr::to_string(v);
                    let mut r = rewrite_env_value(k, &s, &maps);
                    if k == "COMPOSE_PROJECT_NAME"
                        && !r.is_empty()
                        && !r.ends_with(&format!("-{tag}"))
                    {
                        r = format!("{r}-{tag}");
                    }
                    if r != s {
                        *v = Value::String(r);
                    }
                }
                rename_compose_projects(&rewrite_ports(&script, &maps), &tag)
            } else {
                rewrite_ports(&script, &maps)
            };
            // A script or env that holds the token is run with the script
            // handed over a pipe, never written to a file.
            let token = self.ctx.github_token_if_fetched().filter(|t| !t.is_empty());
            let sensitive: Vec<String> = token
                .map(str::to_string)
                .into_iter()
                .chain(
                    self.ctx
                        .facts()
                        .secrets
                        .masks()
                        .into_iter()
                        .filter(|m| m.len() >= workflow_commands::MIN_MASK_LEN),
                )
                .collect();
            // (A custom shell cannot be given a pipe, see `shell_once`; it is
            // handed a file, so only a script that holds the token is refused,
            // not one that gets the token through its environment.)
            let step_shell = s
                .shell
                .as_deref()
                .or(job.shell.as_deref())
                .or(w.shell.as_deref());
            let custom_shell = !matches!(
                step_shell.map(str::trim),
                None | Some("bash") | Some("sh") | Some("python")
            );
            // (a job container gets its env by name, never on a command line
            // or in a file: only the script itself counts there)
            let piped = sensitive.iter().any(|t| {
                script.contains(t.as_str())
                    || (!custom_shell
                        && container.is_none()
                        && env_now
                            .values()
                            .any(|v| expr::to_string(v).contains(t.as_str())))
            });
            if secrets {
                push(
                    &mut steps,
                    Outcome::Skip("uses secrets".into()),
                    None,
                    None,
                    None,
                );
                record(&mut steps_ctx, &s.id, "skipped", "skipped", Map::new());
                continue;
            }
            let wd = plan::step_dir(w, job, s);
            // the step that runs the tests of a shard runs the shard's command
            // (after the expressions of the step were read: a name is not one)
            let script = match shard.filter(|t| t.step == n) {
                Some(ts) => match shard_script(ts, &ws.join(&wd)).and_then(|script| {
                    if self
                        .opts
                        .executor
                        .as_ref()
                        .is_some_and(|host| host.verify_shard_runner())
                    {
                        crate::shard::adapters::guard_version(&ts.runner, script)
                    } else {
                        Ok(script)
                    }
                }) {
                    Ok(sc) => sc,
                    Err(e) => {
                        push(&mut steps, Outcome::Error(e.clone()), None, None, None);
                        errored.get_or_insert(format!("{label}: {e}"));
                        continue;
                    }
                },
                None => script,
            };
            let files_name = if self.pinned.is_some() {
                self.resource_name()
            } else {
                self.seq.fetch_add(1, Ordering::SeqCst).to_string()
            };
            let files_dir = self.tools.join("files").join(files_name);
            let _ = fs::create_dir_all(&files_dir);
            {
                use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
                let _ = fs::set_permissions(&files_dir, fs::Permissions::from_mode(0o700));
                for f in ["output", "env", "path", "summary"] {
                    let _ = OpenOptions::new()
                        .write(true)
                        .create(true)
                        .truncate(true)
                        .mode(0o600)
                        .open(files_dir.join(f));
                }
            }
            let fc = |name: &str| files_dir.join(name);
            let gh = scm["github"].clone();
            let mut env: Vec<(String, String)> = self.base_env(&gh, &extra_path);
            env.extend(port_env.iter().cloned());
            env.push((
                "GITHUB_OUTPUT".into(),
                fc("output").to_string_lossy().into_owned(),
            ));
            env.push((
                "GITHUB_ENV".into(),
                fc("env").to_string_lossy().into_owned(),
            ));
            env.push((
                "GITHUB_PATH".into(),
                fc("path").to_string_lossy().into_owned(),
            ));
            env.push((
                "GITHUB_STEP_SUMMARY".into(),
                fc("summary").to_string_lossy().into_owned(),
            ));
            env.push(("COMPOSE_PROJECT_NAME".into(), compose_default.clone()));
            if container.is_some() && !extra_path.is_empty() {
                let add: Vec<&str> = extra_path.iter().rev().map(String::as_str).collect();
                env.push((CONTAINER_PATH_ADD.into(), add.join(":")));
            }
            if let Some(top) = stack.last() {
                env.push((
                    "GITHUB_ACTION_PATH".into(),
                    ws.join(&top.frame.action).to_string_lossy().into_owned(),
                ));
            }
            let from_env = env_now
                .get("COMPOSE_PROJECT_NAME")
                .map(expr::to_string)
                .filter(|p| !p.is_empty());
            for p in compose_projects(&script) {
                if !projects.contains(&p) {
                    if exclusive && p.ends_with(&format!("-{tag}")) {
                        self.ctx.cancel.track_compose(p.clone());
                    } else {
                        self.ctx.cancel.track_unverified_compose(p.clone());
                    }
                    projects.push(p);
                }
            }
            if let Some(project) = from_env {
                // An external override is not proof of this entry's namespace.
                // Never down that project based only on the supplied name.
                self.ctx.cancel.track_unverified_compose(project.clone());
                if !projects.contains(&project) {
                    projects.push(project);
                }
            }
            // The job's share of the CPU, for the tools that read it. What the
            // caller, the workflow, the job or the step says stays. Without a
            // share of its own the runner asks the executor, at each step.
            let job_threads = self.job_threads.or_else(|| {
                self.opts
                    .executor
                    .as_deref()
                    .and_then(|ex| ex.job_threads())
            });
            if let Some(threads) = job_threads {
                for k in crate::cpu::JOB_THREAD_ENV {
                    if self.ctx.var(k).is_none_or(|v| v.is_empty()) && !env_now.contains_key(k) {
                        env.push((k.into(), threads.to_string()));
                    }
                }
            }
            for (k, v) in &env_now {
                env.push((k.clone(), expr::to_string(v)));
            }
            let log = self.log_path(&w.file, &display, n + 1, &label);
            // The job's time is used up by its running, not by its steps
            // waiting for task-traffic-controller: a step's own timeout starts when it
            // gets its turn, and so does the job's share of it.
            let remaining = job_timeout.saturating_sub(t0.elapsed().saturating_sub(queue));
            if remaining.is_zero() {
                // nothing is left: a step started now would be stopped at once
                let _ = fs::remove_dir_all(&files_dir);
                push(
                    &mut steps,
                    Outcome::Error(format!("not started: the job timed out ({job_min} min)")),
                    None,
                    None,
                    None,
                );
                record(&mut steps_ctx, &s.id, "failure", "failure", Map::new());
                errored.get_or_insert(format!("{label}: the job timed out"));
                continue;
            }
            let own = s.timeout_minutes.map(|m| Duration::from_secs_f64(m * 60.0));
            // stopped at the job's limit, not at the step's own
            let by_job = own.is_none_or(|t| remaining < t);
            let timeout = own.map_or(remaining, |t| t.min(remaining));
            let key = crate::demand::history_key(
                &self.fp.config.default_workflows_dir,
                &w.file,
                &job.id,
                &label,
            );
            let pkg = fs::read_to_string(ws.join(&wd).join("package.json")).ok();
            if writes_node_modules(&plan::with_scripts(&script, pkg.as_deref())) {
                if let Err(e) = crate::git::own_node_modules(self.ctx, ws) {
                    let e = format!("cannot copy node_modules: {e:#}");
                    push(&mut steps, Outcome::Error(e.clone()), None, None, None);
                    errored.get_or_insert(format!("{label}: {e}"));
                    continue;
                }
            }
            // an install the node_modules cache has the result of is not run
            let node_step = if container.is_some() {
                NodeStep::Run {
                    save: None,
                    note: None,
                }
            } else {
                self.node_cache_before(ws, &wd, &script, step_shell, &env)
            };
            let (node_save, node_note) = match node_step {
                NodeStep::Restored(note) => {
                    let _ = fs::remove_dir_all(&files_dir);
                    push(&mut steps, Outcome::Pass, Some(0), None, Some(note));
                    record(&mut steps_ctx, &s.id, "success", "success", Map::new());
                    continue;
                }
                NodeStep::Run { save, note } => (save, note),
            };
            let prepare_secs = st0.elapsed().as_secs_f64();
            let mut step_time = None;
            let res = self
                .shell(
                    &native_scope,
                    &ws.join(&wd),
                    &script,
                    step_shell,
                    &env,
                    Some(timeout),
                    &log,
                    Some(key),
                    &run_label(
                        &w.name,
                        &display,
                        &if s.name.is_some() {
                            label.clone()
                        } else {
                            format!("step {}", n + 1)
                        },
                    ),
                    piped,
                    job_threads,
                    container.as_deref(),
                    &mut job_masks,
                )
                .map(|(exit, queued)| {
                    step_time = Some(StepTime {
                        prepare_secs,
                        wait_queue_secs: queued.as_secs_f64(),
                    });
                    queue += queued;
                    exit
                });
            if let (Some(id), Ok(Exit::Timeout)) = (&container, &res) {
                // what the step started in the container is stopped with it
                if let Err(e) = self.docker(&["restart", "-t", "0", id], Duration::from_secs(120)) {
                    errored.get_or_insert(format!("container: restart after a timeout: {e:#}"));
                }
            }
            // the workflow commands of the step, and the values to mask in its
            // log and summary: the token, the run's secrets, what earlier
            // steps of the job registered with `::add-mask::`
            let scan = scan_log(&log, self.scanner(&job_masks));
            for m in scan.masks.iter().map(|m| m.as_bytes().to_vec()) {
                if !job_masks.contains(&m) {
                    job_masks.push(m);
                }
            }
            let step_notes = join_notes(
                workflow_commands::note(&scan).map(|n| self.hide_token(n)),
                keep_summary(&fc("summary"), &log, &self.scanner(&job_masks)),
            );
            let read = |f: &str| fs::read_to_string(fc(f)).unwrap_or_default();
            let mut outputs = Map::new();
            // Later steps of the job get the value, as on GitHub; it is in
            // memory only (the files are gone below). What leaves the job
            // is checked at the job's outputs.
            for (k, v) in parse_file_command(&read("output")) {
                outputs.insert(k, Value::String(v));
            }
            extra_env.extend(parse_file_command(&read("env")));
            extra_path.extend(
                read("path")
                    .lines()
                    .filter(|l| !l.trim().is_empty())
                    .map(String::from),
            );
            let _ = fs::remove_dir_all(&files_dir);
            match res {
                Ok(Exit::Code(0)) => {
                    let saved = node_save
                        .as_ref()
                        .and_then(|r| self.node_cache_after(r, ws, &wd));
                    push(
                        &mut steps,
                        Outcome::Pass,
                        Some(0),
                        Some(log),
                        join_notes(node_note, saved),
                    );
                    record(&mut steps_ctx, &s.id, "success", "success", outputs);
                }
                Ok(Exit::Code(c)) => {
                    // the `uses:` step of the action it is in may say it too
                    let ce =
                        s.continue_on_error || stack.iter().any(|sc| sc.frame.continue_on_error);
                    if !s.continue_on_error {
                        if let Some(top) = stack.last_mut() {
                            top.failed = true;
                        }
                    }
                    push(
                        &mut steps,
                        Outcome::Fail,
                        Some(c),
                        Some(log),
                        if ce {
                            Some("continue-on-error".into())
                        } else {
                            None
                        },
                    );
                    record(
                        &mut steps_ctx,
                        &s.id,
                        "failure",
                        if ce { "success" } else { "failure" },
                        outputs,
                    );
                    if !ce {
                        failed = true;
                    }
                }
                Ok(Exit::Timeout) => {
                    push(
                        &mut steps,
                        Outcome::Error(if by_job {
                            // under 10 seconds with a decimal: never "after 0s"
                            let left = if timeout < Duration::from_secs(10) {
                                format!("{:.1}", timeout.as_secs_f64())
                            } else {
                                timeout.as_secs().to_string()
                            };
                            format!(
                                "timed out after {left}s (what was left of the job's {job_min} min)"
                            )
                        } else {
                            format!("timed out after {}s", timeout.as_secs())
                        }),
                        None,
                        Some(log),
                        None,
                    );
                    record(&mut steps_ctx, &s.id, "failure", "failure", outputs);
                    errored.get_or_insert(format!("{label}: timed out"));
                }
                Ok(Exit::Cancelled) => {
                    push(
                        &mut steps,
                        Outcome::Error("cancelled".into()),
                        None,
                        Some(log),
                        None,
                    );
                    if errored.is_none() {
                        errored = Some("cancelled".into());
                        cancelled = true;
                    }
                }
                Err(e) => {
                    push(
                        &mut steps,
                        Outcome::Error(format!("{e:#}")),
                        None,
                        Some(log),
                        None,
                    );
                    errored.get_or_insert(format!("{label}: {e:#}"));
                }
            }
            let last = steps.last_mut().expect("shell result was recorded");
            last.time = step_time;
            last.note = join_notes(last.note.take(), step_notes);
        }
        while let Some(sc) = stack.pop() {
            leave_scope(sc, &mut steps_ctx, &mut stack, &cm, ws, errored.is_some());
        }
        // A surviving script must not recreate daemon resources after cleanup.
        drop(native_scope);
        if let Some(id) = &container {
            self.give_back_files(id, ws, &mut steps);
        }
        self.stop_job(&names, net.as_deref(), &mut steps);
        let cleanup = self.ctx.cancel.cleanup_projects(self.ctx, &projects);
        self.record_cleanup_warnings(&mut steps, cleanup);

        // job outputs
        let mut outputs = Map::new();
        let mut ocm = cm.clone();
        ocm.insert("steps".into(), Value::Object(steps_ctx));
        let octx = Ctx::new(&ocm, Status::Success).with_workspace(ws);
        let mut dropped = Vec::new();
        for (k, v) in &job.outputs {
            if let Ok(val) = expr::interpolate(v, &octx) {
                // GitHub does not pass a job output that holds a secret (or
                // a value the job masked) on to the jobs that need it, and
                // nor does this
                let masked = self.scanner(&job_masks);
                if self
                    .ctx
                    .github_token_if_fetched()
                    .is_some_and(|t| !t.is_empty() && val.contains(t))
                    || masked.mask(&val) != val
                {
                    dropped.push(k.clone());
                    // empty, which is what a name nobody set expands to; the
                    // key stays, because a plan expects the job to have set it
                    outputs.insert(k.clone(), Value::String(String::new()));
                    continue;
                }
                outputs.insert(k.clone(), Value::String(val));
            }
        }
        if !dropped.is_empty() {
            let note = format!(
                "job output {} holds the GitHub token or a masked value: not passed on",
                dropped.join(", ")
            );
            // on the last step: a result has as many steps as the plan has
            if let Some(last) = steps.last_mut() {
                last.note = Some(match last.note.take() {
                    Some(n) => format!("{n}; {note}"),
                    None => note,
                });
            }
        }
        let outcome = if failed {
            Outcome::Fail
        } else if let Some(e) = errored {
            Outcome::Error(e)
        } else if stopped {
            Outcome::Skip("fail-fast: another entry failed".into())
        } else {
            Outcome::Pass
        };
        // A job that passed leaves its `target/` for the next one with the
        // same key. The notes go on the last step: a result has as many steps as
        // the plan has.
        let mut build_cache = None;
        if let Some(b) = bc.as_mut() {
            if b.active && matches!(outcome, Outcome::Pass) {
                self.build_cache_save(b, ws);
            }
            if let Some(last) = steps.last_mut() {
                for n in &b.notes {
                    last.note = Some(match last.note.take() {
                        Some(o) => format!("{o}; {n}"),
                        None => n.clone(),
                    });
                }
            }
            build_cache = b.active.then(|| b.stat.clone());
        }
        // what the cache steps asked to save: only a job that passed saves
        if matches!(outcome, Outcome::Pass) && !cache_saves.is_empty() {
            let notes = self.cache_save(ws, &cache_saves);
            if let Some(last) = steps.last_mut() {
                for n in notes {
                    last.note = Some(match last.note.take() {
                        Some(o) => format!("{o}; {n}"),
                        None => n,
                    });
                }
            }
        }
        let mut result = finish(outcome, steps, t0);
        result.build_cache = build_cache;
        result.cancelled = cancelled && matches!(result.outcome, Outcome::Error(_));
        result.time = Some(JobTime {
            work_secs: (result.secs - queue.as_secs_f64()).max(0.0),
            wait_queue_secs: queue.as_secs_f64(),
            requested_at_ms: started_at_ms,
            started_at_ms,
            finished_at_ms: now_ms().max(started_at_ms),
            ..JobTime::default()
        });
        (result, outputs)
    }

    /// Fill `<ws>/target` from the build cache, if the job is one the cache
    /// is for: a Rust workspace, with the cache on. Never fails the job.
    fn build_cache_start(
        &self,
        ws: &Path,
        w: &Workflow,
        job: &Job,
        cm: &Map<String, Value>,
        env_ctx: &Map<String, Value>,
    ) -> Option<BuildCacheRun> {
        use crate::build_cache as bc;
        let s = self.build_cache.as_ref()?;
        if !bc::applies(ws) {
            return None;
        }
        let mut vars: Vec<(String, String)> = self
            .ctx
            .env()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        vars.extend(env_ctx.iter().map(|(k, v)| (k.clone(), expr::to_string(v))));
        // the steps' own variables, as they are when the step runs (a step
        // that reads the output of an earlier one is not seen by the key)
        for st in &job.steps {
            // only the variables that reach the build are evaluated
            let own: Vec<(String, String)> = st
                .env
                .iter()
                .filter(|(k, _)| bc::affects_build(k))
                .cloned()
                .collect();
            if own.is_empty() {
                continue;
            }
            let mut into = env_ctx.clone();
            if let Err(e) = Self::eval_env(self.ctx, ws, None, &own, cm, &mut into, &[]) {
                return Some(BuildCacheRun::off(format!(
                    "build cache: skipped (env of a step: {e:#})"
                )));
            }
            vars.extend(
                own.iter()
                    .filter_map(|(k, _)| Some((k.clone(), expr::to_string(into.get(k)?)))),
            );
        }
        let env = bc::build_env(vars.iter().map(|(k, v)| (k.as_str(), v.as_str())), ws);
        if bc::moves_target(&env) {
            return None;
        }
        let (rustc, cargo) = match bc::toolchain(self.ctx, ws, &self.base_path, s.probe_timeout) {
            Ok(t) => t,
            Err(why) => {
                return Some(BuildCacheRun::off(format!(
                    "build cache: skipped (toolchain: {why})"
                )))
            }
        };
        let inputs = bc::KeyInputs {
            rustc,
            cargo,
            os_arch: bc::os_arch(),
            locks: bc::lock_digests(ws),
            job: format!("{}#{}", w.file, job.id),
            env,
            files: bc::config_digests(ws),
            matrix: cm.get("matrix").map(|m| m.to_string()).unwrap_or_default(),
        };
        let key = bc::key(&inputs);
        let mut run = BuildCacheRun {
            inputs,
            stat: bc::JobCache {
                key: key[..12].to_string(),
                ..Default::default()
            },
            key,
            notes: Vec::new(),
            active: true,
        };
        let t = Instant::now();
        match bc::restore(self.ctx, s, &run.key, ws) {
            bc::Restore::Restored => {
                run.stat.restored = true;
                run.notes.push(format!(
                    "build cache: restored {} in {:.1}s",
                    run.stat.key,
                    t.elapsed().as_secs_f64()
                ));
            }
            bc::Restore::Miss => {}
            bc::Restore::Skipped(why) => {
                run.notes.push(format!("build cache: not restored ({why})"))
            }
        }
        Some(run)
    }

    /// Add the job's `target/` to the build cache, and prune the cache. Never fails the job.
    fn build_cache_save(&self, run: &mut BuildCacheRun, ws: &Path) {
        use crate::build_cache as bc;
        let Some(s) = self.build_cache.as_ref() else {
            return;
        };
        let t = Instant::now();
        let seq = self.seq.fetch_add(1, Ordering::SeqCst);
        match bc::save_with(self.ctx, s, &run.key, ws, seq, Some(&run.inputs)) {
            bc::Save::Saved => {
                run.stat.saved = true;
                run.notes.push(format!(
                    "build cache: saved {} in {:.1}s",
                    run.stat.key,
                    t.elapsed().as_secs_f64()
                ));
                let pruned = bc::prune(self.ctx, s, Some(&run.key));
                if pruned.evicted_keep {
                    run.stat.saved = false;
                }
                for w in pruned.warnings {
                    run.notes.push(format!("build cache: {w}"));
                }
            }
            bc::Save::Exists => {}
            bc::Save::Skipped(why) => run.notes.push(format!("build cache: not saved ({why})")),
        }
    }

    /// The `node_modules` cache (see [`crate::node_cache`]) for the step that
    /// runs `script` in `<ws>/<workdir>` with `shell` and `env`: restored, or
    /// to be run (and saved after it passes). Never fails the step.
    fn node_cache_before(
        &self,
        ws: &Path,
        workdir: &str,
        script: &str,
        shell: Option<&str>,
        env: &[(String, String)],
    ) -> NodeStep {
        use crate::build_cache::Restore;
        use crate::node_cache as nc;
        let run = |note: Option<String>| NodeStep::Run { save: None, note };
        let Some(s) = self.node_cache.as_ref() else {
            return run(None);
        };
        if !matches!(shell.map(str::trim), None | Some("bash") | Some("sh")) {
            return run(None);
        }
        let t = Instant::now();
        let (w, tools) = (ws.to_string_lossy(), self.tools.to_string_lossy());
        let places = [(w.as_ref(), "<workspace>"), (tools.as_ref(), "<tools>")];
        // only the workspace the preparation made, not a copy of it
        let none = BTreeMap::new();
        let prepared = if ws == self.wt {
            &self.prepared_node_modules
        } else {
            &none
        };
        let ready = match nc::prepare(self.ctx, s, ws, workdir, script, env, &places, prepared) {
            nc::Before::NotApplicable => return run(None),
            nc::Before::Off(why) => {
                return run(Some(format!("node_modules cache: not used ({why})")))
            }
            nc::Before::Ready(r) => r,
        };
        let mut ready = ready;
        match nc::restore(self.ctx, s, &ready, ws, workdir) {
            Restore::Restored => NodeStep::Restored(format!(
                "node_modules cache: restored {} in {:.1}s (skipped {}{})",
                ready.short(),
                t.elapsed().as_secs_f64(),
                ready.inputs.command,
                if ready.replaces {
                    ", in place of the prepared node_modules"
                } else {
                    ""
                }
            )),
            Restore::Miss => {
                nc::watch(&mut ready, ws);
                NodeStep::Run {
                    save: Some(ready),
                    note: None,
                }
            }
            Restore::Skipped(why) => {
                nc::watch(&mut ready, ws);
                NodeStep::Run {
                    save: Some(ready),
                    note: Some(format!("node_modules cache: not restored ({why})")),
                }
            }
        }
    }

    /// Add the `node_modules` the install of `r` made in `<ws>/<workdir>` to
    /// the cache, and prune the cache; what was done, for the step's note.
    /// Never fails the step.
    fn node_cache_after(
        &self,
        r: &crate::node_cache::Ready,
        ws: &Path,
        workdir: &str,
    ) -> Option<String> {
        use crate::build_cache as bc;
        let s = self.node_cache.as_ref()?;
        let t = Instant::now();
        let seq = self.seq.fetch_add(1, Ordering::SeqCst);
        match crate::node_cache::save(self.ctx, s, r, ws, workdir, seq) {
            bc::Save::Saved => {
                let mut notes = vec![format!(
                    "node_modules cache: saved {} in {:.1}s",
                    r.short(),
                    t.elapsed().as_secs_f64()
                )];
                let pruned = bc::prune(self.ctx, s, Some(&r.key));
                notes.extend(
                    pruned
                        .warnings
                        .into_iter()
                        .map(|w| format!("node_modules cache: {w}")),
                );
                Some(notes.join("; "))
            }
            bc::Save::Exists => None,
            bc::Save::Skipped(why) => Some(format!("node_modules cache: not saved ({why})")),
        }
    }

    /// A step of `actions/cache`, `actions/cache/restore` or
    /// `actions/cache/save` (see [`crate::action_cache`]): the restore is done
    /// here, the save of `actions/cache` is left in `saves` for the end of the
    /// job. Never fails the job but for `fail-on-cache-miss` and a `with:` that
    /// is wrong.
    fn cache_step(
        &self,
        s: &Step,
        cm: &Map<String, Value>,
        ws: &Path,
        kind: crate::action_cache::Kind,
        masks: &workflow_commands::Scanner,
        saves: &mut Vec<(String, Vec<String>)>,
    ) -> (Outcome, Option<String>, Map<String, Value>) {
        use crate::action_cache as ac;
        let mut outputs = Map::new();
        let Some(settings) = self.actions_cache.as_ref() else {
            return (Outcome::Skip("cache".into()), None, outputs);
        };
        let ctx = Ctx::new(cm, Status::Success)
            .with_token(self.ctx)
            .with_workspace(ws);
        let mut with = Vec::new();
        for (k, v) in &s.with {
            match expr::interpolate(v, &ctx) {
                Ok(x) => with.push((k.clone(), x)),
                Err(e) => return (Outcome::Error(format!("with.{k}: {e:#}")), None, outputs),
            }
        }
        let inp = match ac::inputs(kind, &with) {
            Ok(i) => i,
            Err(e) => return (Outcome::Error(e), None, outputs),
        };
        // A key is kept on disk and given as an output: one that holds a
        // secret (through `env`, an input, ...) is not used.
        if std::iter::once(&inp.key)
            .chain(&inp.restore_keys)
            .any(|k| masks.mask(k) != *k)
        {
            return (
                Outcome::Skip(
                    "cache: the key holds a secret or a masked value (not cached)".into(),
                ),
                None,
                outputs,
            );
        }
        let home = self.ctx.home().map(Path::new);
        if kind == ac::Kind::Save {
            let note = self.cache_save(ws, &[(inp.key, inp.paths)]).join("; ");
            return (Outcome::Pass, Some(note), outputs);
        }
        outputs.insert("cache-primary-key".into(), Value::String(inp.key.clone()));
        let hit = ac::find(settings, &inp.key, &inp.restore_keys, &inp.paths);
        let mut note;
        let mut exact = false;
        match &hit {
            None => {
                if inp.fail_on_miss {
                    return (
                        Outcome::Error(format!("cache: no entry for `{}`", inp.key)),
                        None,
                        outputs,
                    );
                }
                note = format!("cache: no entry for `{}`", inp.key);
                outputs.insert("cache-hit".into(), Value::String("false".into()));
            }
            Some(h) => {
                let how = if h.exact { "exact" } else { "restore-keys" };
                let t = Instant::now();
                let done = if inp.lookup_only {
                    Ok(None)
                } else {
                    ac::restore(self.ctx, settings, h, ws, home).map(Some)
                };
                match done {
                    Ok(n) => {
                        exact = h.exact;
                        note = match n {
                            Some(n) => format!(
                                "cache: restored {n} path(s) of `{}` ({how}) in {:.1}s",
                                h.key,
                                t.elapsed().as_secs_f64()
                            ),
                            None => format!("cache: found `{}` ({how}, lookup only)", h.key),
                        };
                        outputs.insert(
                            "cache-hit".into(),
                            Value::String(if h.exact { "true" } else { "false" }.into()),
                        );
                        outputs.insert("cache-matched-key".into(), Value::String(h.key.clone()));
                    }
                    Err(why) => {
                        note = format!("cache: `{}` not restored ({why})", h.key);
                        outputs.insert("cache-hit".into(), Value::String("false".into()));
                    }
                }
            }
        }
        if kind == ac::Kind::Both && !exact {
            saves.push((inp.key, inp.paths));
        }
        (Outcome::Pass, Some(std::mem::take(&mut note)), outputs)
    }

    /// Save what cache steps asked for, and prune. Returns the notes.
    fn cache_save(&self, ws: &Path, saves: &[(String, Vec<String>)]) -> Vec<String> {
        use crate::action_cache as ac;
        let Some(settings) = self.actions_cache.as_ref() else {
            return Vec::new();
        };
        let home = self.ctx.home().map(Path::new);
        let mut notes = Vec::new();
        for (key, paths) in saves {
            let t = Instant::now();
            let seq = self.seq.fetch_add(1, Ordering::SeqCst);
            match ac::save(self.ctx, settings, key, paths, ws, home, seq) {
                ac::Save::Saved(bytes) => {
                    notes.push(format!(
                        "cache: saved `{key}` ({} MiB) in {:.1}s",
                        bytes >> 20,
                        t.elapsed().as_secs_f64()
                    ));
                    let pruned = ac::prune(self.ctx, settings, key, paths);
                    notes.extend(pruned.warnings.into_iter().map(|w| format!("cache: {w}")));
                }
                ac::Save::Exists => notes.push(format!("cache: `{key}` already has an entry")),
                ac::Save::Skipped(why) => notes.push(format!("cache: `{key}` not saved ({why})")),
            }
        }
        notes
    }

    /// `uses:` steps: version checks for setup actions, skips for the rest.
    fn check_action(
        &self,
        uses: &str,
        s: &Step,
        cm: &Map<String, Value>,
        ws: &Path,
    ) -> (Outcome, Option<String>) {
        let name = uses.split('@').next().unwrap_or(uses).to_ascii_lowercase();
        let ctx = Ctx::new(cm, Status::Success)
            .with_token(self.ctx)
            .with_workspace(ws);
        let with = |k: &str| {
            s.with
                .iter()
                .find(|(n, _)| n == k)
                .and_then(|(_, v)| expr::interpolate(v, &ctx).ok())
                .filter(|v| !v.is_empty())
        };
        let tool = |bin: &str, args: &[&str]| -> Option<String> {
            let out = self.ctx.command(bin).args(args).output().ok()?;
            let text = String::from_utf8_lossy(&out.stdout).to_string()
                + &String::from_utf8_lossy(&out.stderr);
            out.status
                .success()
                .then(|| text.lines().next().unwrap_or("").trim().to_string())
        };
        let check = |bin: &str, args: &[&str], want: Option<String>| -> (Outcome, Option<String>) {
            match tool(bin, args) {
                None => (Outcome::Error(format!("`{bin}` not found")), None),
                Some(have) => {
                    let note = match want {
                        Some(w) if !crate::setup_actions::version_matches(&have, &w) => {
                            Some(format!("wants {w}, have {have}"))
                        }
                        _ => Some(have),
                    };
                    (Outcome::Pass, note)
                }
            }
        };
        // a file of the workspace a step names; never one out of it
        let read = |f: &str| read_in_workspace(ws, f);
        let version_file = |key: &str| {
            with(key)
                .and_then(|f| read(&f))
                .map(|t| t.trim().to_string())
        };
        if let Some(plan) = crate::setup_actions::plan(
            &name,
            uses,
            &crate::setup_actions::Inputs {
                with: &with,
                read: &read,
            },
        ) {
            return match plan {
                crate::setup_actions::Plan::Refuse(why) => (Outcome::Error(why), None),
                crate::setup_actions::Plan::Check {
                    probe,
                    components,
                    targets,
                } => {
                    let (outcome, note) = check(probe.bin, probe.args, probe.want);
                    if !matches!(outcome, Outcome::Pass)
                        || (components.is_empty() && targets.is_empty())
                    {
                        return (outcome, note);
                    }
                    let mut missing = Vec::new();
                    for (what, args, items) in [
                        (
                            "component",
                            ["component", "list", "--installed"],
                            &components,
                        ),
                        ("target", ["target", "list", "--installed"], &targets),
                    ] {
                        if items.is_empty() {
                            continue;
                        }
                        let Some(installed) = self
                            .ctx
                            .command("rustup")
                            .args(args)
                            .current_dir(ws)
                            .output()
                            .ok()
                            .filter(|o| o.status.success())
                            .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
                        else {
                            return (Outcome::Error("`rustup` not found".into()), note);
                        };
                        for item in items.iter() {
                            let have = if what == "component" {
                                crate::setup_actions::component_installed(&installed, item)
                            } else {
                                crate::setup_actions::target_installed(&installed, item)
                            };
                            if !have {
                                missing.push(format!("{what} {item}"));
                            }
                        }
                    }
                    if missing.is_empty() {
                        (Outcome::Pass, note)
                    } else {
                        (
                            Outcome::Error(format!(
                                "not installed: {} (rustup component add / rustup target add)",
                                missing.join(", ")
                            )),
                            note,
                        )
                    }
                }
            };
        }
        match name.as_str() {
            "actions/checkout" => checkout_step(ws, cm, &with),
            "actions/setup-node" => check(
                "node",
                &["--version"],
                with("node-version").or_else(|| version_file("node-version-file")),
            ),
            "actions/setup-python" => check(
                "python3",
                &["--version"],
                with("python-version").or_else(|| version_file("python-version-file")),
            ),
            "actions/setup-go" => check("go", &["version"], None),
            "actions/setup-java" => check("java", &["-version"], None),
            "ruby/setup-ruby" => check("ruby", &["--version"], with("ruby-version")),
            "subosito/flutter-action" => check("flutter", &["--version"], with("flutter-version")),
            "dart-lang/setup-dart" => check("dart", &["--version"], None),
            n if n.starts_with("actions/cache") || n.ends_with("/rust-cache") => {
                (Outcome::Skip("cache".into()), None)
            }
            n if n.contains("upload-artifact") || n.contains("download-artifact") => {
                (Outcome::Skip("artifact".into()), None)
            }
            _ => (Outcome::Skip(format!("action {uses}")), None),
        }
    }

    /// An `actions/upload-artifact@v4` or `actions/download-artifact@v4` step
    /// of this run (see [`crate::artifact_io`]).
    #[allow(clippy::too_many_arguments)]
    fn artifact_step(
        &self,
        ws: &Path,
        w: &Workflow,
        job: &Job,
        display: &str,
        step_index: usize,
        s: &Step,
        cm: &Map<String, Value>,
        kind: artifact::Kind,
    ) -> (Outcome, Option<String>) {
        let ctx = Ctx::new(cm, Status::Success)
            .with_token(self.ctx)
            .with_workspace(ws);
        let mut with = Vec::new();
        for (k, v) in &s.with {
            match expr::interpolate(v, &ctx) {
                Ok(x) => with.push((k.clone(), x)),
                Err(e) => return (Outcome::Error(format!("with.{k}: {e:#}")), None),
            }
        }
        let area = artifact_io::Area::of_run(&self.run_dir, &self.fp.digest, &w.file);
        let node = dag::node_id(&w.file, &job.id);
        let mut holding = self
            .fp
            .tasks
            .iter()
            .filter(|t| t.workflow == w.file && t.jobs.contains(&job.id));
        let task = match (holding.next(), holding.next()) {
            (Some(t), None) => Some(t.id.clone()),
            _ => None,
        };
        let who = artifact_io::Who {
            job: node,
            display: display.to_string(),
            task,
        };
        let request = crate::ArtifactRequest {
            kind,
            area: &area,
            who: &who,
            workflow: &w.file,
            workspace: ws,
            with: &with,
            step_index,
            variant: job
                .matrix
                .as_ref()
                .and_then(|_| cm.get("strategy"))
                .and_then(|s| s.get("job-index"))
                .and_then(Value::as_u64),
            cancel: &self.ctx.cancel,
        };
        let done = match self.opts.executor.as_deref() {
            Some(host) => {
                artifact::validate_run(kind, &with).and_then(|()| host.artifact(&request))
            }
            None => request.run_local(),
        };
        match done {
            Ok(note) => {
                // a step pinned to a commit runs as v4, and says so
                let note = match s.uses.as_deref().and_then(artifact::pin_warning) {
                    Some(w) => format!("{w}; {note}"),
                    None => note,
                };
                (Outcome::Pass, Some(note))
            }
            Err(e) => (Outcome::Error(e), None),
        }
    }

    fn docker_ok(&self) -> Result<(), String> {
        self.docker_ok
            .get_or_init(|| {
                self.docker(
                    &["info", "--format", "{{.ServerVersion}}"],
                    Duration::from_secs(30),
                )
                .map(|_| ())
                .map_err(|error| format!("{error:#}"))
            })
            .clone()
    }

    fn docker(&self, args: &[&str], timeout: Duration) -> Result<String> {
        let output = crate::cleanup::docker_control(self.ctx, args, timeout)?;
        Ok(String::from_utf8_lossy(&output).trim().to_string())
    }

    /// Take the lock on each fixed host port the job's services publish (see
    /// `start_services`), so a job of the same machine on the same number
    /// waits for this one instead of failing at `docker run`. The ports
    /// that are rewritten to a free one need none. `Ok(None)` when cancelled
    /// while waiting.
    fn lock_fixed_host_ports(
        &self,
        w: &Workflow,
        job: &Job,
        // the services publish their ports (not in a job container's network)
        published: bool,
    ) -> Result<Option<port_lock::HostPortLocks>> {
        let ports: Vec<u16> = job
            .services
            .iter()
            .filter(|_| published)
            .flat_map(|s| s.ports.iter())
            .filter_map(|(d, _)| *d)
            .filter(|h| !rewritable_mention(w, job, *h))
            .collect();
        Ok(port_lock::HostPortLocks::acquire(
            &self.shared_locks,
            &ports,
            &|| self.ctx.cancel.is_cancelled(),
            &mut |p| eprintln!("local-ci: waiting for host port {p} held by another job"),
        )?)
    }

    fn start_services(
        &self,
        w: &Workflow,
        job: &Job,
        cm: &Map<String, Value>,
        names: &mut Vec<String>,
        // the network of the job's container: the services join it under
        // their names and publish nothing
        net: Option<&str>,
    ) -> Result<(Vec<PortMap>, Map<String, Value>)> {
        self.docker_ok()
            .map_err(|e| anyhow!("docker is not available ({e})"))?;
        let ctx = Ctx::new(cm, Status::Success);
        let mut maps = Vec::new();
        let mut sctx = Map::new();
        for svc in &job.services {
            let image = expr::interpolate(&svc.image, &ctx)?;
            if self
                .docker(&["image", "inspect", &image], Duration::from_secs(30))
                .is_err()
            {
                self.docker(&["pull", "--quiet", &image], Duration::from_secs(600))
                    .with_context(|| format!("pull {image} for service {}", svc.id))?;
            }
            let name = self.resource_name();
            let mut args: Vec<String> = vec![
                "run".into(),
                "-d".into(),
                "--name".into(),
                name.clone(),
                "--label".into(),
                "local-ci=1".into(),
            ];
            args.extend(service_labels(&self.opts.container_labels));
            for (k, v) in &svc.env {
                args.push("-e".into());
                args.push(format!("{k}={}", expr::interpolate(v, &ctx)?));
            }
            if let Some(net) = net {
                args.extend([
                    "--network".to_string(),
                    net.to_string(),
                    "--network-alias".to_string(),
                    svc.id.clone(),
                ]);
            }
            for (d, c) in svc.ports.iter().filter(|_| net.is_none()) {
                args.push("-p".into());
                args.push(match d {
                    // nothing to rewrite: the code finds the service by this port
                    Some(h) if !rewritable_mention(w, job, *h) => format!("127.0.0.1:{h}:{c}"),
                    _ => format!("127.0.0.1::{c}"),
                });
            }
            let opts = expr::interpolate(&svc.options, &ctx)?;
            args.extend(
                shlex::split(&opts).ok_or_else(|| anyhow!("cannot parse options `{opts}`"))?,
            );
            args.push(image.clone());
            let refs: Vec<&str> = args.iter().map(String::as_str).collect();
            self.ctx.cancel.creation_started(name.clone());
            let id = self
                .docker(&refs, Duration::from_secs(120))
                .with_context(|| format!("start service {}", svc.id))?;
            ensure_container_id(&id)?;
            self.ctx.cancel.creation_acknowledged(&name, id.clone());
            names.push(id.clone());
            let mut ports = Map::new();
            if net.is_some() {
                // reached by its name on the job's network, at its own ports
                for (_, c) in &svc.ports {
                    ports.insert(c.to_string(), Value::String(c.to_string()));
                }
            }
            for (d, c) in svc.ports.iter().filter(|_| net.is_none()) {
                let line =
                    self.docker(&["port", &id, &format!("{c}/tcp")], Duration::from_secs(30))?;
                let actual: u16 = line
                    .lines()
                    .next()
                    .and_then(|l| l.rsplit(':').next())
                    .and_then(|p| p.trim().parse().ok())
                    .ok_or_else(|| anyhow!("no host port for {c}"))?;
                ports.insert(c.to_string(), Value::String(actual.to_string()));
                maps.push(PortMap {
                    declared: *d,
                    container: *c,
                    actual,
                });
            }
            self.wait_healthy(&id, svc, &maps)?;
            sctx.insert(
                svc.id.clone(),
                json!({"id": id, "ports": ports, "network": net.unwrap_or("")}),
            );
        }
        Ok((maps, sctx))
    }

    fn wait_healthy(&self, name: &str, svc: &Service, maps: &[PortMap]) -> Result<()> {
        let has_health = svc.options.contains("--health-cmd");
        let t0 = Instant::now();
        let limit = Duration::from_secs(180);
        loop {
            if self.ctx.cancel.is_cancelled() {
                bail!("cancelled");
            }
            let state = self.docker(&["inspect", "-f", "{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}", name], Duration::from_secs(30))?;
            let mut parts = state.split_whitespace();
            let (run, health) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
            if run == "exited" || run == "dead" {
                let logs = self
                    .docker(&["logs", "--tail", "15", name], Duration::from_secs(30))
                    .map(|logs| self.hide_token(logs))
                    .unwrap_or_else(|error| format!("diagnostic logs unavailable: {error:#}"));
                bail!("service {} exited:\n{}", svc.id, logs.trim());
            }
            if has_health {
                if health == "healthy" {
                    return Ok(());
                }
                if health == "unhealthy" {
                    bail!("service {} is unhealthy", svc.id);
                }
            } else {
                let mine: Vec<&PortMap> = maps
                    .iter()
                    .filter(|m| svc.ports.iter().any(|(_, c)| *c == m.container))
                    .collect();
                if run == "running"
                    && mine.iter().all(|m| {
                        std::net::TcpStream::connect_timeout(
                            &([127, 0, 0, 1], m.actual).into(),
                            Duration::from_secs(1),
                        )
                        .is_ok()
                    })
                {
                    return Ok(());
                }
            }
            if t0.elapsed() > limit {
                bail!("service {} not ready after {}s", svc.id, limit.as_secs());
            }
            std::thread::sleep(Duration::from_millis(1000));
        }
    }

    fn record_cleanup_warnings(
        &self,
        steps: &mut [StepResult],
        cleanup: Vec<crate::cleanup::CleanupIncomplete>,
    ) {
        for diagnostic in cleanup {
            let warning = format!("warning: {diagnostic}");
            // Cleanup is reported separately from test/check outcomes. A
            // default Compose project is tracked even by Docker-free jobs;
            // probing it must not introduce a Docker dependency for them.
            eprintln!("local-ci: {warning}");
            if let Some(last) = steps.last_mut() {
                last.note = Some(match last.note.take() {
                    Some(note) => format!("{note}; {warning}"),
                    None => warning,
                });
            }
        }
    }

    /// A network of the job's own (`container:`), labelled as local-ci's.
    /// Networks a lost job left (unused, older than ten minutes) are pruned
    /// first: the daemon's address pool is not endless.
    fn create_network(&self) -> Result<String> {
        self.docker_ok()
            .map_err(|e| anyhow!("docker is not available ({e})"))?;
        let _ = self.docker(
            &[
                "network",
                "prune",
                "-f",
                "--filter",
                "label=local-ci=1",
                "--filter",
                "until=10m",
            ],
            Duration::from_secs(60),
        );
        let name = self.resource_name();
        let mut args: Vec<String> = vec![
            "network".into(),
            "create".into(),
            "--label".into(),
            "local-ci=1".into(),
        ];
        args.extend(service_labels(&self.opts.container_labels));
        args.push(name.clone());
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        self.docker(&refs, Duration::from_secs(60))
            .context("create the job's network")?;
        Ok(name)
    }

    /// Start the container a job's steps run in (`container:`): the image
    /// with `tail -f /dev/null` as its process, on the job's network, with
    /// the workspace and local-ci's tools directory (scripts, file commands)
    /// at the paths they have on the host. Values (its `env:`, a registry
    /// password) are never put on a command line.
    #[allow(clippy::too_many_arguments)]
    fn start_job_container(
        &self,
        job: &Job,
        image: &str,
        net: &str,
        ws: &Path,
        cm: &Map<String, Value>,
        secrets: &crate::facts::Secrets,
        names: &mut Vec<String>,
    ) -> Result<String> {
        let spec = job.container_spec.as_ref().expect("a job container");
        let ctx = Ctx::new(cm, Status::Success)
            .with_token(self.ctx)
            .with_workspace(ws)
            .with_secrets(secrets);
        let value = |v: &str| -> Result<String> {
            let x = expr::interpolate(v, &ctx)?;
            ensure!(!ctx.used_secrets.get(), "reads a secret that was not given");
            Ok(x)
        };
        if self
            .docker(&["image", "inspect", image], Duration::from_secs(30))
            .is_err()
        {
            match &spec.credentials {
                Some((user, password)) => {
                    self.pull_with_credentials(image, &value(user)?, &value(password)?)?
                }
                None => {
                    self.docker(&["pull", "--quiet", image], Duration::from_secs(600))
                        .with_context(|| format!("pull {image}"))?;
                }
            }
        }
        let real = |p: &Path| -> Result<String> {
            Ok(fs::canonicalize(p)
                .with_context(|| format!("{}", p.display()))?
                .to_string_lossy()
                .into_owned())
        };
        let shown = |p: &Path| p.to_string_lossy().into_owned();
        let _ = fs::create_dir_all(&self.tools);
        let name = self.resource_name();
        let mut args: Vec<String> = vec![
            "run".into(),
            "-d".into(),
            "--name".into(),
            name.clone(),
            "--label".into(),
            "local-ci=1".into(),
        ];
        args.extend(service_labels(&self.opts.container_labels));
        args.extend([
            "--network".into(),
            net.into(),
            "-v".into(),
            format!("{}:{}", real(ws)?, shown(ws)),
            "-v".into(),
            format!("{}:{}", real(&self.tools)?, shown(&self.tools)),
            "-w".into(),
            shown(ws),
        ]);
        let mut env: Vec<(String, String)> = Vec::new();
        for (k, v) in &spec.env {
            args.extend(["-e".into(), k.clone()]);
            env.push((k.clone(), value(v)?));
        }
        for (_, c) in &spec.ports {
            args.extend(["-p".into(), format!("127.0.0.1::{c}")]);
        }
        for v in &spec.volumes {
            args.extend(["-v".into(), container_volume(&value(v)?, ws)?]);
        }
        let options = value(&spec.options)?;
        let options =
            shlex::split(&options).ok_or_else(|| anyhow!("cannot parse options `{options}`"))?;
        if let Some(bad) = options.iter().find(|o| refused_option(o)) {
            bail!("options: `{bad}` is not allowed for a job container");
        }
        args.extend(options);
        args.extend([
            "--entrypoint".into(),
            "tail".into(),
            image.into(),
            "-f".into(),
            "/dev/null".into(),
        ]);
        let mut cmd = self.ctx.command("docker");
        cmd.args(&args).envs(env);
        self.ctx.cancel.creation_started(name.clone());
        let out = crate::cleanup::bounded_command(self.ctx, cmd, Duration::from_secs(120), true)
            .context("start the job container")?;
        let id = String::from_utf8_lossy(&out).trim().to_string();
        ensure_container_id(&id)?;
        self.ctx.cancel.creation_acknowledged(&name, id.clone());
        names.push(id.clone());
        Ok(id)
    }

    /// `docker pull` an image of a registry that wants a login, with a
    /// Docker configuration of its own (the user's is not touched), which is
    /// removed at once. The password goes over standard input.
    fn pull_with_credentials(&self, image: &str, user: &str, password: &str) -> Result<()> {
        let config = self
            .tools
            .join(format!("docker-config-{}", self.resource_name()));
        fs::create_dir_all(&config)?;
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&config, fs::Permissions::from_mode(0o700))?;
        }
        let result = (|| -> Result<()> {
            let config_arg = config.to_string_lossy().into_owned();
            // The credentials are written into the config, which has its own
            // `auths`: docker then uses no credential store (a keychain
            // entry would outlive the run and replace the user's own).
            write_private(
                &config.join("config.json"),
                &registry_auth(registry_of(image), user, password),
            )?;
            self.docker(
                &["--config", &config_arg, "pull", "--quiet", image],
                Duration::from_secs(600),
            )
            .with_context(|| format!("pull {image}"))?;
            Ok(())
        })();
        let _ = fs::remove_dir_all(&config);
        result
    }

    /// On Linux, give the files the job container made in the workspace and
    /// local-ci's tools directory (as root, often) back to this user, so they
    /// can be removed. Never fails the job; a failure is a warning.
    fn give_back_files(&self, id: &str, ws: &Path, steps: &mut [StepResult]) {
        if !cfg!(target_os = "linux") {
            return;
        }
        // SAFETY: getuid and getgid cannot fail and touch no memory.
        let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
        let owner = format!("{uid}:{gid}");
        let (w, t) = (
            ws.to_string_lossy().into_owned(),
            self.tools.to_string_lossy().into_owned(),
        );
        if let Err(e) = self.docker(
            &["exec", id, "chown", "-R", &owner, &w, &t],
            Duration::from_secs(600),
        ) {
            self.record_cleanup_warnings(
                steps,
                vec![crate::cleanup::CleanupIncomplete(format!(
                    "files of the job container not given back: {e:#}"
                ))],
            );
        }
    }

    /// Remove the job's containers and then its network.
    fn stop_job(&self, names: &[String], net: Option<&str>, steps: &mut [StepResult]) {
        self.stop_services(names, steps);
        if let Some(net) = net {
            if let Err(e) = self.docker(&["network", "rm", net], Duration::from_secs(60)) {
                self.record_cleanup_warnings(
                    steps,
                    vec![crate::cleanup::CleanupIncomplete(format!(
                        "network {net} not removed: {e:#}"
                    ))],
                );
            }
        }
    }

    fn stop_services(&self, names: &[String], steps: &mut [StepResult]) {
        let diagnostics = crate::cleanup::remove_tracked_containers(self.ctx, names);
        if diagnostics.is_empty() {
            let set: HashSet<&String> = names.iter().collect();
            self.ctx.cancel.untrack_containers(&set);
        }
        self.record_cleanup_warnings(steps, diagnostics);
    }
}

/// A pipe for a script that holds the token, made so that neither end is ever
/// open without close-on-exec, so that no command started by another thread
/// can inherit an end (the write end, or the read end with the rest of the
/// script). The write end is non-blocking (see `write_until_stopped`); the
/// read end blocks, as the shell reads with plain blocking reads.
///
/// macOS: `std::io::pipe` is `pipe()` and then `fcntl(FD_CLOEXEC)`, two calls
/// with a window between them, so a FIFO is used: it is opened with
/// `O_CLOEXEC` in the call itself, and its name is removed as soon as both
/// ends are open. A FIFO is not used elsewhere: on Linux, opening
/// `/dev/fd/3` opens the FIFO again through `/proc/self/fd/3`, and a blocking
/// `O_RDONLY` open of a FIFO waits for a writer; a small script is written
/// and the write end closed before the shell starts, so the shell would wait
/// for ever.
#[cfg(target_os = "macos")]
fn script_pipe(path: &Path) -> Result<(File, File)> {
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(path.as_os_str().as_bytes())?;
    let _ = fs::remove_file(path);
    // SAFETY: plain libc calls on a NUL-terminated path; the descriptors are
    // handed to `File`, which owns them from then on.
    unsafe {
        if libc::mkfifo(c.as_ptr(), 0o600) < 0 {
            return Err(std::io::Error::last_os_error()).context("cannot make the script pipe");
        }
        let r = libc::open(
            c.as_ptr(),
            libc::O_RDONLY | libc::O_NONBLOCK | libc::O_CLOEXEC,
        );
        let r_err = std::io::Error::last_os_error();
        let w = if r >= 0 {
            libc::open(
                c.as_ptr(),
                libc::O_WRONLY | libc::O_NONBLOCK | libc::O_CLOEXEC,
            )
        } else {
            -1
        };
        let w_err = std::io::Error::last_os_error();
        let _ = libc::unlink(c.as_ptr());
        if r < 0 || w < 0 {
            if r >= 0 {
                libc::close(r);
            }
            if w >= 0 {
                libc::close(w);
            }
            return Err(if r < 0 { r_err } else { w_err }).context("cannot open the script pipe");
        }
        // the shell reads with plain blocking reads
        let fl = libc::fcntl(r, libc::F_GETFL);
        if fl < 0 || libc::fcntl(r, libc::F_SETFL, fl & !libc::O_NONBLOCK) < 0 {
            let e = std::io::Error::last_os_error();
            libc::close(r);
            libc::close(w);
            return Err(e).context("cannot set up the script pipe");
        }
        Ok((File::from_raw_fd(r), File::from_raw_fd(w)))
    }
}

/// Linux and the other unixes: an anonymous pipe. The standard library makes
/// it with `pipe2(O_CLOEXEC)` on Linux, the BSDs and the like (one call, so
/// there is no window; see `library/std/src/sys/pal/unix/pipe.rs` in the
/// Rust source, and `strace -e trace=pipe2` on a program that calls
/// `std::io::pipe`).
#[cfg(not(target_os = "macos"))]
fn script_pipe(_path: &Path) -> Result<(File, File)> {
    use std::os::fd::{AsRawFd, OwnedFd};
    let (r, w) = std::io::pipe().context("cannot make the script pipe")?;
    let w = File::from(OwnedFd::from(w));
    // SAFETY: fcntl on a descriptor `w` owns. The write end is its own open
    // file description, so this does not touch the read end.
    unsafe {
        let fl = libc::fcntl(w.as_raw_fd(), libc::F_GETFL);
        if fl < 0 || libc::fcntl(w.as_raw_fd(), libc::F_SETFL, fl | libc::O_NONBLOCK) < 0 {
            return Err(std::io::Error::last_os_error()).context("cannot set up the script pipe");
        }
    }
    Ok((File::from(OwnedFd::from(r)), w))
}

/// Write `data` to the non-blocking `w`, until it is all written, the other
/// end is closed, or `stop` is set (the step is over). A reader that outlives
/// its step (a background process that kept the descriptor) cannot keep this
/// thread blocked in `write`.
fn write_until_stopped(mut w: File, data: &[u8], stop: &AtomicBool) {
    let mut rest = data;
    while !rest.is_empty() && !stop.load(Ordering::SeqCst) {
        match w.write(rest) {
            Ok(0) => return,
            Ok(n) => rest = &rest[n..],
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(5))
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return,
        }
    }
}

/// Write a file only its owner can read: step scripts may hold values that
/// must not be shared.
fn write_private(path: &Path, content: &str) -> std::io::Result<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let mut f = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    f.write_all(content.as_bytes())
}

/// What the OS legs say of one entry of a matrix.
struct OsLeg {
    /// the OS its `runs-on` names, with the label
    os: Option<(os_legs::Family, String)>,
    /// the name of the entry of the host's OS that stands in for it
    twin: Option<String>,
}

fn record(
    ctx: &mut Map<String, Value>,
    id: &Option<String>,
    outcome: &str,
    conclusion: &str,
    outputs: Map<String, Value>,
) {
    if let Some(id) = id {
        ctx.insert(
            id.clone(),
            json!({"outcome": outcome, "conclusion": conclusion, "outputs": outputs}),
        );
    }
}

/// A local composite action whose steps are running (see
/// [`crate::workflow::Frame`]): the scope its steps' expressions read.
struct Scope {
    frame: crate::workflow::Frame,
    /// The `steps` context around it, kept while its own is in use.
    outer_steps: Map<String, Value>,
    inputs: Map<String, Value>,
    /// `env:` of the `uses:` step, as evaluated.
    env: Map<String, Value>,
    /// Why its steps do not run.
    skip: Option<String>,
    /// Its inputs or env read a secret no value was given for.
    secrets: bool,
    /// One of its steps failed.
    failed: bool,
    /// The job had an error when it was entered.
    errored_before: bool,
}

/// `inputs` and `github.action_path` of the composite action a step is in.
fn in_scope(map: &mut Map<String, Value>, stack: &[Scope], ws: &Path) {
    if let Some(top) = stack.last() {
        map.insert("inputs".into(), Value::Object(top.inputs.clone()));
        if let Some(Value::Object(g)) = map.get_mut("github") {
            g.insert(
                "action_path".into(),
                Value::String(ws.join(&top.frame.action).to_string_lossy().into_owned()),
            );
        }
    }
}

/// End the scope of a composite action: its outputs, and its result under the
/// `id:` of its `uses:` step in the scope around it.
fn leave_scope(
    sc: Scope,
    steps_ctx: &mut Map<String, Value>,
    stack: &mut [Scope],
    cm: &Map<String, Value>,
    ws: &Path,
    errored: bool,
) {
    let mut ocm = cm.clone();
    ocm.insert("steps".into(), Value::Object(std::mem::take(steps_ctx)));
    ocm.insert("inputs".into(), Value::Object(sc.inputs.clone()));
    let octx = Ctx::new(&ocm, Status::Success).with_workspace(ws);
    let mut outputs = Map::new();
    if sc.skip.is_none() {
        for (k, v) in &sc.frame.outputs {
            if let Ok(x) = expr::interpolate(v, &octx) {
                outputs.insert(k.clone(), Value::String(x));
            }
        }
    }
    let failed = sc.failed || (!sc.errored_before && errored);
    let (outcome, conclusion) = if sc.skip.is_some() {
        ("skipped", "skipped")
    } else if failed && sc.frame.continue_on_error {
        ("failure", "success")
    } else if failed {
        ("failure", "failure")
    } else {
        ("success", "success")
    };
    *steps_ctx = sc.outer_steps;
    record(steps_ctx, &sc.frame.step_id, outcome, conclusion, outputs);
    if failed && !sc.frame.continue_on_error {
        if let Some(top) = stack.last_mut() {
            top.failed = true;
        }
    }
}

/// The result of the job that stands for a call of a reusable workflow
/// (`called`: (id in the called workflow, id here)): failed when a called job
/// failed or was cancelled, skipped when all were skipped; its outputs read
/// the `jobs` context.
fn called_result(
    called: &[(String, String)],
    outputs: &[(String, String)],
    cm: &Map<String, Value>,
    ws: &Path,
) -> (Outcome, Map<String, Value>) {
    let needs = cm.get("needs").and_then(Value::as_object);
    let mut jobs = Map::new();
    let mut bad = Vec::new();
    let mut skipped = 0;
    for (alias, real) in called {
        let v = needs
            .and_then(|n| n.get(real))
            .cloned()
            .unwrap_or(Value::Null);
        match v.get("result").and_then(Value::as_str).unwrap_or("skipped") {
            "failure" | "cancelled" => bad.push(alias.clone()),
            "skipped" => skipped += 1,
            _ => {}
        }
        jobs.insert(alias.clone(), v);
    }
    let mut ocm = cm.clone();
    ocm.insert("jobs".into(), Value::Object(jobs));
    let octx = Ctx::new(&ocm, Status::Success).with_workspace(ws);
    let mut out = Map::new();
    for (k, v) in outputs {
        if let Ok(x) = expr::interpolate(v, &octx) {
            out.insert(k.clone(), Value::String(x));
        }
    }
    let outcome = if !bad.is_empty() {
        Outcome::Error(format!("called job {} did not succeed", bad.join(", ")))
    } else if skipped == called.len() {
        Outcome::Skip("the called jobs were skipped".into())
    } else {
        Outcome::Pass
    };
    (outcome, out)
}

pub fn write_json(path: &Path, v: &impl Serialize) -> Result<()> {
    let mut f = File::create(path)?;
    f.write_all(serde_json::to_string_pretty(v)?.as_bytes())?;
    Ok(())
}

fn ensure_container_id(id: &str) -> Result<()> {
    anyhow::ensure!(
        crate::cleanup::valid_container_id(id),
        "Docker did not acknowledge a complete container ID"
    );
    Ok(())
}

#[cfg(test)]
pub(crate) mod finalization_test {
    type Probe = Box<dyn FnMut(&str)>;
    std::thread_local! {
        static PROBE: std::cell::RefCell<Option<Probe>> = const { std::cell::RefCell::new(None) };
    }
    pub(crate) fn inspect(boundary: &str) {
        PROBE.with_borrow_mut(|probe| {
            if let Some(probe) = probe {
                probe(boundary);
            }
        });
    }
    pub(crate) fn observe<T>(probe: impl FnMut(&str) + 'static, action: impl FnOnce() -> T) -> T {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                PROBE.with_borrow_mut(|probe| *probe = None);
            }
        }
        PROBE.with_borrow_mut(|slot| {
            assert!(slot.is_none());
            *slot = Some(Box::new(probe));
        });
        let _reset = Reset;
        action()
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests build their own commands
mod tests {
    use super::*;
    use std::process::Command;

    /// A committed repository with one workflow at `root`, the context
    /// (`PATH=/usr/bin:/bin`, `HOME=root`) and its frozen plan.
    fn git_fixture(root: &Path) -> (ExecContext, FrozenPlan) {
        fs::create_dir_all(root.join(".github/workflows")).unwrap();
        fs::write(root.join(".github/workflows/ci.yml"),
            "on: push\njobs:\n  check:\n    runs-on: fixture\n    steps:\n      - run: echo fixture\n").unwrap();
        for args in [
            vec!["init", "-q", "-b", "main"],
            vec!["add", "."],
            vec!["commit", "-qm", "fixture"],
        ] {
            let status = Command::new("/usr/bin/git")
                .args([
                    "-c",
                    "user.name=fixture",
                    "-c",
                    "user.email=fixture@example.invalid",
                    "-c",
                    "commit.gpgsign=false",
                ])
                .args(args)
                .current_dir(root)
                .env_clear()
                .env("PATH", "/usr/bin:/bin")
                .env("HOME", root)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .status()
                .unwrap();
            assert!(status.success());
        }
        let ctx = ExecContext::new(
            [
                ("PATH".into(), "/usr/bin:/bin".into()),
                ("HOME".into(), root.display().to_string()),
            ]
            .into(),
        );
        let fp = crate::build_frozen_plan(
            &ctx,
            &crate::Target {
                dir: root.into(),
                sha: "HEAD".into(),
                base: Some("HEAD".into()),
                all: true,
                include_disabled: true,
                workflows_dirs: vec![],
                workflows: vec![],
                jobs: vec![],
            },
            &mut crate::Quiet,
        )
        .unwrap();
        (ctx, fp)
    }

    fn fixture_opts(root: &Path) -> Opts {
        Opts {
            parallel: 1,
            traffic_controller: None,
            executor: None,
            portool: None,
            containers: 1,
            job_timeout_min: 1.,
            keep: false,
            trash: root.join("trash"),
            all_os_legs: false,
            container_labels: Vec::new(),
        }
    }

    #[test]
    fn fresh_git_runners_share_process_resource_sequence() {
        let area = tempfile::Builder::new()
            .prefix("localci-resource-sequence-")
            .tempdir_in(fs::canonicalize(std::env::temp_dir()).unwrap())
            .unwrap();
        let root = area.path();
        let (ctx, fp) = git_fixture(root);
        let other_ctx = ctx.fresh_attempt();
        let workspace = |name: &str| Workspace {
            root: root.join(name),
            repo_root: root.into(),
            run_dir: root.join(format!("{name}-run")),
            tools: root.join(format!("{name}-tools")),
            lock_file: root.join(format!("{name}-lock")),
            shared_locks: root.to_path_buf(),
            repository_lock: None,
        };
        let opts = || fixture_opts(root);
        let a = Runner::new(&ctx, &fp, &workspace("one"), opts()).unwrap();
        let b = Runner::new(&other_ctx, &fp, &workspace("two"), opts()).unwrap();
        let names = [a.resource_name(), b.resource_name(), a.resource_name()];
        assert_eq!(names.iter().collect::<HashSet<_>>().len(), 3, "{names:?}");
        assert!(Arc::ptr_eq(&a.seq, &b.seq));
        let prefix = format!("local-ci-{}-", std::process::id());
        let values: Vec<usize> = names
            .iter()
            .map(|n| n.strip_prefix(&prefix).unwrap().parse().unwrap())
            .collect();
        assert!(values.windows(2).all(|v| v[0] < v[1]));
        assert_ne!(a.wt, b.wt);
        assert_ne!(a.run_dir, b.run_dir);
    }

    /// Two attempts of one machine, each with a `lock_file` of its own (as a
    /// host that gives every attempt its own directory has), publish the same
    /// fixed host port: the later waits for the earlier through the shared
    /// lock directory, and only through it.
    #[test]
    fn a_fixed_host_port_is_locked_across_attempts_through_the_shared_directory() {
        let area = tempfile::Builder::new()
            .prefix("localci-port-lock-")
            .tempdir_in(fs::canonicalize(std::env::temp_dir()).unwrap())
            .unwrap();
        let root = area.path();
        let (ctx, fp) = git_fixture(root);
        let workspace = |name: &str, shared: &str| Workspace {
            root: root.join(name),
            repo_root: root.into(),
            run_dir: root.join(format!("{name}-run")),
            tools: root.join(format!("{name}-tools")),
            lock_file: root.join(name).join("attempt").join("lock"),
            repository_lock: None,
            shared_locks: root.join(shared),
        };
        let w = crate::workflow::parse(
            "ci.yml",
            "on: push\njobs:\n  t:\n    runs-on: ubuntu-latest\n    services:\n      db:\n        image: mysql\n        ports: ['127.0.0.1:15306:3306']\n    steps:\n      - run: npm test\n",
        )
        .unwrap();
        let job = &w.jobs[0];
        let first_ws = workspace("one", "locks");
        let first = Runner::new(&ctx, &fp, &first_ws, fixture_opts(root)).unwrap();
        let held = first.lock_fixed_host_ports(&w, job, true).unwrap().unwrap();

        // The second attempt is cancelled before it can get the lock: with
        // the shared directory it has to wait, so it gives up.
        let cancelled = ctx.fresh_attempt();
        cancelled.cancel.cancel();
        let ws = workspace("two", "locks");
        let second = Runner::new(&cancelled, &fp, &ws, fixture_opts(root)).unwrap();
        assert!(second
            .lock_fixed_host_ports(&w, job, true)
            .unwrap()
            .is_none());
        // Its own `lock_file` directory is not where the lock is.
        let ws = workspace("three", "elsewhere");
        let apart = Runner::new(&cancelled, &fp, &ws, fixture_opts(root)).unwrap();
        assert!(apart
            .lock_fixed_host_ports(&w, job, true)
            .unwrap()
            .is_some());

        drop(held);
        // Wait for the release: a child that another test forked may hold the
        // descriptor, and so the lock, until its `exec`.
        let free = ctx.fresh_attempt();
        let ws = workspace("four", "locks");
        let later = Runner::new(&free, &fp, &ws, fixture_opts(root)).unwrap();
        assert!(later
            .lock_fixed_host_ports(&w, job, true)
            .unwrap()
            .is_some());
    }

    /// The `--containers` slots are beside `lock_file`, not in the shared
    /// directory: two attempts that share it, each with a `lock_file` of its
    /// own, each get the one slot of `containers: 1` at the same time.
    #[test]
    fn the_container_slots_are_the_attempts_own_not_the_shared_directorys() {
        let area = tempfile::Builder::new()
            .prefix("localci-slots-")
            .tempdir_in(fs::canonicalize(std::env::temp_dir()).unwrap())
            .unwrap();
        let root = area.path();
        let (ctx, fp) = git_fixture(root);
        let workspace = |name: &str| Workspace {
            root: root.join(name),
            repo_root: root.into(),
            run_dir: root.join(format!("{name}-run")),
            tools: root.join(format!("{name}-tools")),
            lock_file: root.join(name).join("attempt").join("lock"),
            shared_locks: root.join("locks"),
            repository_lock: None,
        };
        let first_ws = workspace("one");
        let first = Runner::new(&ctx, &fp, &first_ws, fixture_opts(root)).unwrap();
        assert_eq!(first.opts.containers, 1);
        let held = first.container_slot().unwrap().unwrap();
        // a cancelled attempt does not wait: it gets the slot only if free
        let cancelled = ctx.fresh_attempt();
        cancelled.cancel.cancel();
        let second_ws = workspace("two");
        let second = Runner::new(&cancelled, &fp, &second_ws, fixture_opts(root)).unwrap();
        assert!(second.container_slot().unwrap().is_some());
        assert!(root.join("one/attempt/containers-0.lock").is_file());
        assert!(!root.join("locks/containers-0.lock").exists());
        // within one attempt the slot is still one
        let again = Runner::new(&cancelled, &fp, &first_ws, fixture_opts(root)).unwrap();
        assert!(again.container_slot().unwrap().is_none());
        drop(held);
        // Wait for the release: a child that another test forked may hold the
        // descriptor, and so the lock, until its `exec`.
        assert!(first.container_slot().unwrap().is_some());
    }

    /// The repository lock is `repository_lock` when the host names one, so
    /// attempts with a `lock_file` each wait for one another; a waiter that
    /// is cancelled gives up instead of blocking.
    #[test]
    fn the_repository_lock_is_shared_through_repository_lock_and_gives_way_to_cancel() {
        let area = tempfile::Builder::new()
            .prefix("localci-repo-lock-")
            .tempdir_in(fs::canonicalize(std::env::temp_dir()).unwrap())
            .unwrap();
        let root = area.path();
        let (ctx, fp) = git_fixture(root);
        let workspace = |name: &str, repository_lock: Option<PathBuf>| Workspace {
            root: root.join(name),
            repo_root: root.into(),
            run_dir: root.join(format!("{name}-run")),
            tools: root.join(format!("{name}-tools")),
            lock_file: root.join(name).join("attempt").join("lock"),
            shared_locks: root.join("locks"),
            repository_lock,
        };
        let shared = root.join("locks").join("repository-x.lock");
        let first_ws = workspace("one", Some(shared.clone()));
        let first = Runner::new(&ctx, &fp, &first_ws, fixture_opts(root)).unwrap();
        let held = first.lock().unwrap().unwrap();
        assert!(shared.is_file());
        assert!(!root.join("one/attempt/lock").exists());

        let cancelled = ctx.fresh_attempt();
        cancelled.cancel.cancel();
        let second_ws = workspace("two", Some(shared.clone()));
        let second = Runner::new(&cancelled, &fp, &second_ws, fixture_opts(root)).unwrap();
        assert!(second.lock().unwrap().is_none());
        // without one, the attempt's own `lock_file` is the lock
        let apart_ws = workspace("three", None);
        let apart = Runner::new(&cancelled, &fp, &apart_ws, fixture_opts(root)).unwrap();
        assert!(apart.lock().unwrap().is_some());
        assert!(root.join("three/attempt/lock").is_file());

        drop(held);
        // Wait for the release: a child that another test forked may hold the
        // descriptor, and so the lock, until its `exec`.
        let free = ctx.fresh_attempt();
        let ws = workspace("four", Some(shared.clone()));
        let later = Runner::new(&free, &fp, &ws, fixture_opts(root)).unwrap();
        assert!(later.lock().unwrap().is_some());
    }

    #[test]
    fn run_label_plain() {
        assert_eq!(
            run_label("CI", "build", "Run tests"),
            "CI / build / Run tests"
        );
    }

    #[test]
    fn run_label_matrix_job() {
        assert_eq!(
            run_label("CI", "test (ubuntu, 20)", "step 3"),
            "CI / test (ubuntu, 20) / step 3"
        );
    }

    #[test]
    fn run_label_unnamed_step() {
        assert_eq!(run_label("CI", "lint", "step 8"), "CI / lint / step 8");
    }

    #[test]
    fn run_label_truncates_step_first() {
        let l = run_label("CI", "build", &"x".repeat(200));
        assert_eq!(l.chars().count(), RUN_LABEL_MAX);
        assert!(l.starts_with("CI / build / xxx"));
        assert!(l.ends_with('…'));
    }

    #[test]
    fn run_label_long_front_is_cut_and_one_line() {
        let l = run_label(&"w".repeat(80), &"j".repeat(80), "a\nb");
        assert_eq!(l.chars().count(), RUN_LABEL_MAX);
        assert_eq!(run_label("CI", "j", "a\n  b"), "CI / j / a b");
    }

    #[test]
    // What this checks: the ends of the pipe carry close-on-exec, the write end is
    // non-blocking and the read end blocks, no name is left behind, and what is
    // written can be read back. It does NOT check that no other thread's exec can
    // inherit an end: that window (between `pipe()` and `fcntl` on macOS) cannot
    // be hit from a test, so it is closed by construction (a FIFO opened with
    // `O_CLOEXEC` on macOS, `pipe2(O_CLOEXEC)` through std elsewhere) and reviewed
    // in `script_pipe`, not tested.
    fn the_script_pipe_has_cloexec_a_nonblocking_writer_and_no_name_left() {
        use std::os::fd::AsRawFd;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p.fifo");
        let (r, w) = script_pipe(&path).unwrap();
        assert!(!path.exists());
        for f in [&r, &w] {
            let fl = unsafe { libc::fcntl(f.as_raw_fd(), libc::F_GETFD) };
            assert!(fl >= 0 && fl & libc::FD_CLOEXEC != 0, "{fl}");
        }
        // the read end blocks, the write end does not
        let (rl, wl) = unsafe {
            (
                libc::fcntl(r.as_raw_fd(), libc::F_GETFL),
                libc::fcntl(w.as_raw_fd(), libc::F_GETFL),
            )
        };
        assert_eq!(rl & libc::O_NONBLOCK, 0);
        assert_ne!(wl & libc::O_NONBLOCK, 0);
        let mut r = r;
        let stop = AtomicBool::new(false);
        write_until_stopped(w, b"abc", &stop);
        let mut got = String::new();
        r.read_to_string(&mut got).unwrap();
        assert_eq!(got, "abc");
    }

    #[test]
    fn the_writer_ends_with_the_step_even_if_a_reader_outlives_it() {
        let dir = tempfile::tempdir().unwrap();
        let (r, w) = script_pipe(&dir.path().join("p.fifo")).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let big = vec![b'x'; 4 << 20];
        let s2 = stop.clone();
        let h = std::thread::spawn(move || write_until_stopped(w, &big, &s2));
        // nobody reads: the pipe fills and the writer waits
        std::thread::sleep(Duration::from_millis(300));
        assert!(!h.is_finished());
        stop.store(true, Ordering::SeqCst);
        let t = Instant::now();
        h.join().unwrap();
        assert!(t.elapsed() < Duration::from_secs(2));
        // `r` was held the whole time, as a background process would
        drop(r);
    }

    #[test]
    fn the_writer_ends_when_every_reader_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let (r, w) = script_pipe(&dir.path().join("p.fifo")).unwrap();
        drop(r);
        let stop = AtomicBool::new(false);
        write_until_stopped(w, &vec![b'x'; 1 << 20], &stop);
    }

    fn job_with_secs(secs: f64) -> JobResult {
        JobResult {
            workflow: "ci.yml".into(),
            job: "j".into(),
            display: "j".into(),
            outcome: Outcome::Pass,
            secs,
            steps: vec![],
            cancelled: false,
            time: None,
            build_cache: None,
            os_note: None,
        }
    }

    #[test]
    fn a_units_waits_are_charged_to_its_first_job_once() {
        let mut jobs = vec![job_with_secs(5.0), job_with_secs(7.0)];
        charge(
            &mut jobs,
            UnitWait {
                lock: 30.0,
                parallel: 2.0,
                ..UnitWait::default()
            },
        );
        assert_eq!(
            jobs[0].time,
            Some(JobTime {
                work_secs: 5.0,
                wait_lock_secs: 30.0,
                wait_parallel_secs: 2.0,
                ..JobTime::default()
            })
        );
        assert_eq!(jobs[1].time, None);
        // nothing waited: nothing recorded
        let mut jobs = vec![job_with_secs(5.0)];
        charge(&mut jobs, UnitWait::default());
        assert_eq!(jobs[0].time, None);
        // a job that did not run is passed over
        let mut ran = job_with_secs(3.0);
        ran.time = Some(JobTime {
            work_secs: 3.0,
            ..JobTime::default()
        });
        let mut jobs = vec![job_with_secs(0.0), ran];
        charge(
            &mut jobs,
            UnitWait {
                lock: 4.0,
                parallel: 0.0,
                ..UnitWait::default()
            },
        );
        assert_eq!(jobs[0].time, None);
        assert_eq!(jobs[1].time.as_ref().unwrap().wait_lock_secs, 4.0);
    }

    #[test]
    fn job_time_stamps_are_serialized_and_old_results_without_them_parse() {
        let t = JobTime {
            work_secs: 1.0,
            requested_at_ms: 1_700_000_000_000,
            started_at_ms: 1_700_000_001_000,
            finished_at_ms: 1_700_000_002_000,
            ..JobTime::default()
        };
        let v = serde_json::to_value(&t).unwrap();
        assert_eq!(v["requested_at_ms"], 1_700_000_000_000u64);
        assert_eq!(v["started_at_ms"], 1_700_000_001_000u64);
        assert_eq!(v["finished_at_ms"], 1_700_000_002_000u64);
        assert_eq!(serde_json::from_value::<JobTime>(v).unwrap(), t);
        let old: JobTime = serde_json::from_str(
            r#"{"work_secs":2.0,"wait_lock_secs":0.0,"wait_slot_secs":0.0,"wait_queue_secs":0.0,"wait_parallel_secs":0.0}"#,
        )
        .unwrap();
        assert_eq!(old.work_secs, 2.0);
        assert_eq!(
            (old.requested_at_ms, old.started_at_ms, old.finished_at_ms),
            (0, 0, 0)
        );
    }

    #[test]
    fn a_unit_stamps_the_request_time_on_every_job_that_ran() {
        let ran = |at: u64| {
            let mut j = job_with_secs(1.0);
            j.time = Some(JobTime {
                work_secs: 1.0,
                requested_at_ms: at,
                started_at_ms: 5_000,
                ..JobTime::default()
            });
            j
        };
        let mut jobs = vec![ran(0), ran(4_000), job_with_secs(0.0)];
        charge(
            &mut jobs,
            UnitWait {
                requested_at_ms: 1_000,
                ..UnitWait::default()
            },
        );
        assert_eq!(jobs[0].time.as_ref().unwrap().requested_at_ms, 1_000);
        assert_eq!(jobs[1].time.as_ref().unwrap().requested_at_ms, 1_000);
        assert_eq!(jobs[2].time, None);
    }

    #[test]
    fn job_time_is_added_to_the_json_and_left_out_when_unknown() {
        let mut j = job_with_secs(5.0);
        let v = serde_json::to_value(&j).unwrap();
        assert!(v.get("time").is_none(), "{v}");
        assert_eq!(v["secs"], 5.0);
        j.time = Some(JobTime {
            work_secs: 4.0,
            wait_queue_secs: 1.0,
            ..JobTime::default()
        });
        let v = serde_json::to_value(&j).unwrap();
        assert_eq!(v["time"]["work_secs"], 4.0);
        assert_eq!(v["time"]["wait_queue_secs"], 1.0);
        assert_eq!(v["time"]["wait_slot_secs"], 0.0);
    }

    #[test]
    fn a_container_step_gets_names_not_values_and_a_shell_it_has() {
        let env = vec![
            ("PATH".to_string(), "/host/bin".to_string()),
            ("HOME".into(), "/home/x".into()),
            ("CI".into(), "true".into()),
            ("KEY".into(), "s3cr3t-value".into()),
            ("KEY".into(), "again".into()),
        ];
        let argv = container_argv(
            "abc",
            Path::new("/ws/sub"),
            &env,
            true,
            vec![
                "bash".into(),
                "-eo".into(),
                "/tools/scripts/step-1.sh".into(),
            ],
        );
        assert_eq!(&argv[..4], ["docker", "exec", "-w", "/ws/sub"]);
        assert_eq!(&argv[4..9], ["-e", "CI", "-e", "KEY", "abc"]);
        assert!(!argv
            .iter()
            .any(|a| a.contains("s3cr3t") || a == "PATH" || a == "HOME"));
        assert_eq!(argv[9..11], ["sh", "-c"]);
        assert!(argv[11].contains(CONTAINER_PATH_ADD));
        assert_eq!(argv[12], "sh");
        assert_eq!(argv.last().unwrap(), "/tools/scripts/step-1.sh");
        assert!(argv[argv.len() - 2].contains("command -v bash"));
        // a shell the step names is used as it is
        let argv = container_argv(
            "abc",
            Path::new("/ws"),
            &[],
            false,
            vec!["python3".into(), "/s.py".into()],
        );
        assert_eq!(&argv[argv.len() - 2..], ["python3", "/s.py"]);
    }

    #[test]
    fn options_that_leave_the_network_the_cleanup_or_the_volume_rules_are_refused() {
        for bad in [
            "--net",
            "--net=host",
            "--network",
            "--network=host",
            "--pid=host",
            "--rm",
            "--name",
            "--name=x",
            "-v",
            "-v/:/h",
            "--volume=/:/h",
            "--mount",
            "--mount=type=bind",
            "--volumes-from=c",
            "--detach=false",
        ] {
            assert!(refused_option(bad), "{bad}");
        }
        for fine in [
            "--cpus",
            "--cpus=1",
            "--user",
            "1001",
            "--privileged",
            "--netx",
            "--hostname=h",
            "-e",
        ] {
            assert!(!refused_option(fine), "{fine}");
        }
    }

    #[test]
    fn registry_credentials_are_a_config_with_its_own_auths() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64(b"u:p\xff"), "dTpw/w==");
        let c: Value = serde_json::from_str(&registry_auth(Some("ghcr.io"), "u", "p")).unwrap();
        assert_eq!(
            c,
            serde_json::json!({"auths": {"ghcr.io": {"auth": "dTpw"}}})
        );
        assert!(c.get("credsStore").is_none());
        let c: Value = serde_json::from_str(&registry_auth(None, "u", "p")).unwrap();
        assert!(c["auths"]["https://index.docker.io/v1/"]["auth"] == "dTpw");
    }

    #[test]
    fn container_volumes_and_registries() {
        let t = tempfile::tempdir().unwrap();
        let ws = t.path();
        std::fs::create_dir_all(ws.join("data")).unwrap();
        assert_eq!(container_volume("cache:/c", ws).unwrap(), "cache:/c");
        let real = fs::canonicalize(ws.join("data")).unwrap();
        // a bare word is a named volume, as Docker reads it
        assert_eq!(container_volume("data:/d:ro", ws).unwrap(), "data:/d:ro");
        std::fs::create_dir_all(ws.join("data/sub")).unwrap();
        assert_eq!(
            container_volume("data/sub:/d:ro", ws).unwrap(),
            format!("{}/sub:/d:ro", real.display())
        );
        assert_eq!(
            container_volume("./data:/d", ws).unwrap(),
            format!("{}:/d", real.display())
        );
        for bad in ["/etc:/e", "../x:/x", "nothing", "./missing:/m", "~/x:/x"] {
            assert!(container_volume(bad, ws).is_err(), "{bad}");
        }
        std::os::unix::fs::symlink("/etc", ws.join("out")).unwrap();
        assert!(container_volume("./out:/o", ws).is_err());
        assert_eq!(registry_of("ghcr.io/o/i:1"), Some("ghcr.io"));
        assert_eq!(registry_of("localhost/i"), Some("localhost"));
        assert_eq!(registry_of("host:5000/i"), Some("host:5000"));
        assert_eq!(registry_of("library/node:22"), None);
        assert_eq!(registry_of("node:22"), None);
    }

    #[test]
    fn file_commands() {
        let v = parse_file_command("a=1\nmatrix<<EOF\n{\"x\":\n[1]}\nEOF\nb=two=2\n");
        assert_eq!(
            v,
            vec![
                ("a".into(), "1".into()),
                ("matrix".into(), "{\"x\":\n[1]}".into()),
                ("b".into(), "two=2".into())
            ]
        );
    }

    #[test]
    fn port_rewrites() {
        let maps = vec![PortMap {
            declared: Some(5433),
            container: 5432,
            actual: 49152,
        }];
        assert_eq!(
            rewrite_ports("postgresql://u:p@localhost:5433/db?x=1", &maps),
            "postgresql://u:p@localhost:49152/db?x=1"
        );
        assert_eq!(rewrite_ports("127.0.0.1:54330", &maps), "127.0.0.1:54330");
        assert_eq!(rewrite_env_value("DB_PORT", "5433", &maps), "49152");
        assert_eq!(rewrite_env_value("COUNT", "5433", &maps), "5433");
        assert_eq!(
            rewrite_ports("TEST_DB_PORT=5433 docker compose up; N=5433", &maps),
            "TEST_DB_PORT=49152 docker compose up; N=5433"
        );
        assert_eq!(rewrite_ports("PORT='5433' x", &maps), "PORT='49152' x");
    }

    #[test]
    fn service_ports_the_workflow_never_names() {
        let wf = |env: &str, run: &str| {
            crate::workflow::parse(
                "ci.yml",
                &format!(
                    "on: push\njobs:\n  t:\n    runs-on: ubuntu-latest\n    env: {{{env}}}\n    services:\n      db:\n        image: mysql\n        ports: ['15306:3306']\n    steps:\n      - run: {run}\n"
                ),
            )
            .unwrap()
        };
        let named = |w: &Workflow| rewritable_mention(w, &w.jobs[0], 15306);
        assert!(!named(&wf("", "npm test")));
        assert!(!named(&wf("COUNT: '15306'", "mysql -P 15306")));
        assert!(named(&wf("DB_PORT: '15306'", "npm test")));
        assert!(named(&wf(
            "",
            "DATABASE_URL=mysql://localhost:15306/x npm test"
        )));
        assert!(named(&wf(
            "",
            "PORT=${{ job.services.db.ports[3306] }} npm test"
        )));
    }

    #[test]
    fn fixed_ports_a_job_sets() {
        assert!(port_key("PORT") && port_key("TEST_DB_PORT") && port_key("port_e2e"));
        assert!(!port_key("EXPORT") && !port_key("REPORT") && !port_key("PORTS"));
        assert_eq!(
            assigned_ports("TEST_DB_PORT=15432 docker compose up\nEXPORT=4000 PORT=80 X=5000"),
            vec![15432]
        );
        assert!(
            assigned_ports("docker run -e POSTGRES_PORT=15432 --env=X_PORT=15433 img").is_empty()
        );
        let mut maps = vec![];
        map_literals([15432, 15432, 15433], &mut maps).unwrap();
        assert_eq!(maps.len(), 2);
        assert_ne!(maps[0].actual, maps[1].actual);
        assert_eq!(
            rewrite_ports("docker run -e PGPORT=15432 img; PGPORT=15432", &maps[..1]),
            format!("docker run -e PGPORT=15432 img; PGPORT={}", maps[0].actual)
        );
        assert_eq!(rewrite_env_value("REPORT", "15432", &maps), "15432");
        assert!(maps
            .iter()
            .all(|m| m.actual != 0 && m.declared != Some(m.actual)));
    }

    #[test]
    fn what_rewriting_cannot_reach() {
        assert_eq!(
            compose_files(
                "docker compose -f a.yml --file=b.yml -p x up -d; docker compose -f \"$F\" up"
            ),
            vec![Some("a.yml".into()), Some("b.yml".into()), None]
        );
        assert_eq!(compose_files("docker compose up -f nope").len(), 4);
        assert!(compose_fixed("services:\n  db:\n    container_name: db\n"));
        assert!(compose_fixed("    ports:\n      - \"5432:5432\"\n"));
        assert!(compose_fixed("    ports:\n      - 127.0.0.1:5432:5432\n"));
        assert!(compose_fixed(
            "      - target: 80\n        published: 8080\n"
        ));
        assert!(!compose_fixed(
            "    ports:\n      - \"${DB_PORT:-5432}:5432\"\n      - \"5432\"\n"
        ));
        assert!(docker_run_fixed("docker run -d --name db postgres"));
        assert!(docker_run_fixed("docker run \\\n  -p 5432:5432 postgres"));
        assert!(!docker_run_fixed(
            "docker run -p 127.0.0.1::5432 -e X=1 postgres; docker compose run --name x web"
        ));
    }

    #[test]
    fn ledger_timeouts_are_retried() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("step.log");
        fs::write(&log, "earlier output\n").unwrap();
        let from = fs::metadata(&log).unwrap().len();
        let mut f = OpenOptions::new().append(true).open(&log).unwrap();
        writeln!(f, "task-traffic-controller: waiting 0:00 (queue)").unwrap();
        writeln!(
            f,
            "task-traffic-controller: ledger: timed out after 10s waiting for /x/ledger.lock"
        )
        .unwrap();
        assert!(ledger_timed_out(&log, from));
        writeln!(f, "npm ERR! something").unwrap();
        assert!(!ledger_timed_out(&log, from));
        assert!(!ledger_timed_out(&log, 0));
    }

    /// The pump sees the command speak on the raw output, also when the
    /// masker holds the line back (it could begin a value) and nothing more
    /// comes; task-traffic-controller's own lines do not count.
    #[test]
    fn the_pump_tells_the_command_spoke_while_the_masker_holds_its_line() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let log = File::create(&path).unwrap();
        let masker = crate::output_mask::OutputMasker::new([b"start-of-a-long-value".to_vec()], []);
        let (reader, mut writer) = std::io::pipe().unwrap();
        let done = Arc::new(AtomicBool::new(false));
        let spoke = Arc::new(AtomicBool::new(false));
        let pump = {
            let (done, spoke) = (done.clone(), spoke.clone());
            std::thread::spawn(move || pump_output(reader, log, masker, &done, &spoke))
        };
        let wait = |want: bool| {
            let until = Instant::now() + Duration::from_secs(5);
            while spoke.load(Ordering::SeqCst) != want && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        writer
            .write_all(b"task-traffic-controller: waiting 0:01 (queue)\ntask-traffic")
            .unwrap();
        std::thread::sleep(Duration::from_millis(200));
        assert!(!spoke.load(Ordering::SeqCst));
        writer.write_all(b"-controller: running\nstart\n").unwrap();
        wait(true);
        assert!(spoke.load(Ordering::SeqCst));
        // the masker still holds the line: the log could not have told it
        assert!(!fs::read_to_string(&path).unwrap().contains("start"));
        drop(writer);
        done.store(true, Ordering::SeqCst);
        pump.join().unwrap();
        assert!(fs::read_to_string(&path).unwrap().ends_with("start\n"));
    }

    #[test]
    fn only_the_commands_own_output_starts_its_clock() {
        let p = "task-traffic-controller: waiting 0:08 (queue)";
        assert!(!command_spoke(b""));
        assert!(!command_spoke(format!("{p}\n{p}\n").as_bytes()));
        // a line of the controller's not finished yet, or its prefix so far
        assert!(!command_spoke(p.as_bytes()));
        assert!(!command_spoke(format!("{p}\ntask-traffic").as_bytes()));
        assert!(!command_spoke(format!("{p}\n{p}").as_bytes()));
        // the command's own, finished or not: a progress line with no newline
        // counts, and so does a blank line
        assert!(command_spoke(format!("{p}\nhello\n").as_bytes()));
        assert!(command_spoke(b"building..."));
        assert!(command_spoke(format!("{p}\n50%\r").as_bytes()));
        assert!(command_spoke(b"\n"));
        assert!(command_spoke(format!("{p}\n\n{p}\n").as_bytes()));
    }

    #[test]
    fn only_the_controllers_prefix_marks_its_own_lines() {
        let p = "task-traffic-controller";
        assert!(is_controller_line(&format!("{p}: waiting 0:00 (queue)")));
        assert!(is_ledger_timeout_line(&format!(
            "{p}: ledger: timed out after 10s"
        )));
        assert!(!is_ledger_timeout_line(&format!("{p}: waiting")));
        assert!(!is_controller_line("canirun: waiting"));
        assert!(!is_ledger_timeout_line("canirun: ledger: timed out"));
        assert!(!is_ledger_timeout_line("ledger: timed out"));
    }

    #[test]
    fn compose_projects_get_a_tag() {
        assert_eq!(
            rename_compose_projects(
                "TEST_DB_PORT=1 docker compose \\\n  -p app-int \\\n  -f a.yml up -d",
                "lc1-2"
            ),
            "TEST_DB_PORT=1 docker compose \\\n  -p app-int-lc1-2 \\\n  -f a.yml up -d"
        );
        assert_eq!(
            rename_compose_projects(
                "mkdir -p app && docker compose --project-name=app down",
                "t"
            ),
            "mkdir -p app && docker compose --project-name=app-t down"
        );
        assert_eq!(
            rename_compose_projects("COMPOSE_PROJECT_NAME=\"z\" docker compose up", "t"),
            "COMPOSE_PROJECT_NAME=\"z-t\" docker compose up"
        );
        assert_eq!(
            rename_compose_projects("docker compose -p a-t up", "t"),
            "docker compose -p a-t up"
        );
        assert_eq!(
            rename_compose_projects("docker compose -p a up\nnpm test -p b", "t"),
            "docker compose -p a-t up\nnpm test -p b"
        );
        // after the subcommand, `-p` belongs to it
        assert_eq!(
            rename_compose_projects(
                "docker compose -f x.yml -p a exec db mkdir -p tmp; docker compose run -p 8080:80 web",
                "t"
            ),
            "docker compose -f x.yml -p a-t exec db mkdir -p tmp; docker compose run -p 8080:80 web"
        );
        assert_eq!(
            compose_projects("docker compose exec db psql -p 5432"),
            Vec::<String>::new()
        );
    }

    #[test]
    fn compose_project_names() {
        assert_eq!(
            compose_projects(
                "docker compose -p a up -d; docker compose -p b down; docker compose -p a ps"
            ),
            vec!["a", "b"]
        );
        assert_eq!(
            compose_projects("TEST_DB_PORT=1 docker compose \\\n  -p app-int \\\n  -f a.yml up -d"),
            vec!["app-int"]
        );
        assert_eq!(
            compose_projects("docker compose --project-name=y up"),
            vec!["y"]
        );
        assert!(compose_projects("npm run test -p foo").is_empty());
        assert!(compose_projects("mkdir -p api && docker compose up -d").is_empty());
        assert_eq!(
            compose_projects("COMPOSE_PROJECT_NAME=z docker compose up"),
            vec!["z"]
        );
    }

    #[test]
    fn npm_shim_runs_the_first_npm_unless_it_is_a_version_manager_shim() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = |n: &str| {
            let d = tmp.path().join(n);
            fs::create_dir_all(&d).unwrap();
            fs::write(d.join("npm"), "").unwrap();
            d
        };
        let (plain, shims, myshims, under, real) = (
            dir("plain"),
            dir("mgr/shims"),
            dir("myshims"),
            dir("opt/shims/node/bin"),
            dir("real/bin"),
        );
        let empty = tmp.path().join("empty");
        fs::create_dir_all(&empty).unwrap();
        let p = |ds: &[&Path]| {
            ds.iter()
                .map(|d| d.to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join(":")
        };
        let never = |_: &Path| -> Option<PathBuf> { panic!("not a shim") };
        let plain_npm = |d: &Path| {
            Some(NpmShim {
                real: d.join("npm"),
                bin: None,
                drop_self: false,
            })
        };

        // an ordinary npm, after a directory without one
        assert_eq!(
            npm_shim(&p(&[&empty, &plain, &shims]), never),
            plain_npm(&plain)
        );
        // only a directory named `shims` is one, not a name ending so or an ancestor
        assert_eq!(npm_shim(&p(&[&myshims]), never), plain_npm(&myshims));
        assert_eq!(npm_shim(&p(&[&under, &shims]), never), plain_npm(&under));
        // a shim resolved: the real npm, its directory on its PATH
        let asked = std::cell::RefCell::new(None);
        let got = npm_shim(&p(&[&shims, &plain]), |d: &Path| {
            *asked.borrow_mut() = Some(d.to_path_buf());
            Some(real.clone())
        });
        assert_eq!(asked.into_inner(), Some(shims.clone()));
        assert_eq!(
            got,
            Some(NpmShim {
                real: real.join("npm"),
                bin: Some(real.clone()),
                drop_self: false,
            })
        );
        // not resolved, resolved to a shim, to a directory without npm or to
        // one PATH cannot hold: the shim as it is, without the wrapper's directory
        let kept = Some(NpmShim {
            real: shims.join("npm"),
            bin: None,
            drop_self: true,
        });
        assert_eq!(npm_shim(&p(&[&shims, &plain]), |_| None), kept);
        assert_eq!(npm_shim(&p(&[&shims]), |_| Some(shims.clone())), kept);
        assert_eq!(npm_shim(&p(&[&shims]), |_| Some(empty.clone())), kept);
        let colon = dir("co:lon");
        assert_eq!(npm_shim(&p(&[&shims]), |_| Some(colon.clone())), kept);
        // no npm at all
        assert_eq!(npm_shim(&p(&[&empty]), never), None);
        assert_eq!(npm_shim("", never), None);
    }

    #[test]
    fn the_node_behind_a_shim_is_asked_once_per_run_failure_included() {
        let calls = std::cell::Cell::new(0);
        let probe = |r: Option<&str>| {
            calls.set(calls.get() + 1);
            r.map(PathBuf::from)
        };
        let shims = Path::new("/m/shims");
        let plan = format!("npm-shim-memo-{}", std::process::id());
        assert_eq!(
            shim_node_bin(&plan, "P", shims, || probe(Some("/n/bin"))),
            Some(PathBuf::from("/n/bin"))
        );
        assert_eq!(
            shim_node_bin(&plan, "P", shims, || probe(None)),
            Some(PathBuf::from("/n/bin"))
        );
        assert_eq!(calls.get(), 1);
        let failed = format!("{plan}-failed");
        assert_eq!(shim_node_bin(&failed, "P", shims, || probe(None)), None);
        assert_eq!(
            shim_node_bin(&failed, "P", shims, || probe(Some("/x"))),
            None
        );
        assert_eq!(calls.get(), 2);
        // another PATH or shim directory is asked again
        assert_eq!(
            shim_node_bin(&plan, "Q", shims, || probe(Some("/q"))),
            Some(PathBuf::from("/q"))
        );
        assert_eq!(
            shim_node_bin(&plan, "P", Path::new("/o/shims"), || probe(Some("/o"))),
            Some(PathBuf::from("/o"))
        );
        assert_eq!(calls.get(), 4);
    }

    /// `prepare_tools` asks the shim's node, at the workspace root, and
    /// writes a wrapper for the npm beside it.
    #[test]
    fn prepare_tools_runs_the_npm_beside_the_node_of_a_shim() {
        let area = tempfile::Builder::new()
            .prefix("localci-npm-shim-")
            .tempdir_in(fs::canonicalize(std::env::temp_dir()).unwrap())
            .unwrap();
        let root = area.path().join("repo");
        fs::create_dir_all(&root).unwrap();
        let (ctx, fp) = git_fixture(&root);
        let real = area.path().join("real/bin");
        fs::create_dir_all(&real).unwrap();
        fs::write(real.join("npm"), "").unwrap();
        let shims = area.path().join("mgr/shims");
        fs::create_dir_all(&shims).unwrap();
        fs::write(shims.join("npm"), "").unwrap();
        let log = area.path().join("asked");
        crate::fake_exec::write_executable(
            &shims.join("node"),
            format!(
                "#!/bin/sh\npwd >> '{}'\necho \"$*\" >> '{}'\necho '{}/node'\n",
                log.display(),
                log.display(),
                real.display()
            ),
            0o755,
        );
        let mut env = std::collections::BTreeMap::new();
        env.insert(
            "PATH".to_string(),
            format!("{}:/usr/bin:/bin", shims.display()),
        );
        env.insert("HOME".to_string(), root.display().to_string());
        let shim_ctx = ExecContext::new(env);
        let ws = Workspace {
            root: root.clone(),
            repo_root: root.clone(),
            run_dir: area.path().join("run"),
            tools: area.path().join("tools"),
            repository_lock: None,
            lock_file: area.path().join("lock"),
            shared_locks: area.path().to_path_buf(),
        };
        let runner = Runner::new(&shim_ctx, &fp, &ws, fixture_opts(area.path())).unwrap();
        runner.prepare_tools().unwrap();
        drop(ctx);
        let script = fs::read_to_string(area.path().join("tools/bin/npm")).unwrap();
        assert_eq!(
            script.lines().take(6).collect::<Vec<_>>()[2..],
            [
                format!("real='{}/npm'", real.display()),
                format!("self='{}'", area.path().join("tools/bin").display()),
                format!("bin='{}'", real.display()),
                "drop=''".to_string(),
            ]
        );
        assert_eq!(
            fs::read_to_string(&log).unwrap(),
            format!("{}\n-p process.execPath\n", root.display())
        );
    }

    /// A version-manager shim that finds no configuration (a test that runs
    /// npm under another HOME) falls back to the next `npm` on PATH, as mise
    /// does, and refuses to run itself twice. Paths with quotes, `$` and
    /// backticks stay as they are.
    #[test]
    fn npm_wrapper_never_comes_back_through_a_version_manager_shim() {
        let tmp = tempfile::tempdir().unwrap();
        let top = fs::canonicalize(tmp.path())
            .unwrap()
            .join("it's \"q\" $HOME `x` \\");
        let mk = |rel: &str, body: &str| {
            let p = top.join(rel);
            fs::create_dir_all(p.parent().unwrap()).unwrap();
            crate::fake_exec::write_executable(&p, body, 0o755);
            p.parent().unwrap().to_path_buf()
        };
        let shims = mk(
            "mgr/shims/npm",
            "#!/bin/sh\n\
             [ -n \"$FAKE_SHIM\" ] && { echo recursion; exit 1; }\n\
             export FAKE_SHIM=1\n\
             me=$(cd \"$(dirname \"$0\")\" && pwd)\n\
             IFS=:\n\
             for d in $PATH; do\n\
               [ \"$d\" = \"$me\" ] && continue\n\
               [ -x \"$d/npm\" ] && exec \"$d/npm\" \"$@\"\n\
             done\n\
             echo none; exit 1\n",
        );
        mk("mgr/shims/node", "#!/bin/sh\necho shim-node\n");
        let other = mk("other/npm", "#!/bin/sh\necho other \"$@\"\n");
        // the real npm says which node and which npm it would start
        let real = mk(
            "real/bin/npm",
            "#!/bin/sh\necho \"$(command -v node) $(command -v npm) $*\"\n",
        );
        mk("real/bin/node", "#!/bin/sh\n");
        let own = top.join("tools/bin");
        fs::create_dir_all(&own).unwrap();
        // another spelling of the wrapper's directory
        let alias = top.join("alias");
        std::os::unix::fs::symlink(&own, &alias).unwrap();
        let base = format!("{}:{}:/usr/bin:/bin", shims.display(), other.display());
        let run = |resolve: Option<PathBuf>, path: &str| {
            let shim = npm_shim(&base, |_| resolve).unwrap();
            crate::fake_exec::write_executable(&own.join("npm"), shim.script(&own), 0o755);
            let out = Command::new(own.join("npm"))
                .arg("--version")
                .env("PATH", path)
                .env_remove("FAKE_SHIM")
                .output()
                .unwrap();
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };
        let with = |d: &Path| format!("{}:{base}", d.display());
        let found = |npm: &Path| {
            format!(
                "{} {} --version",
                real.join("node").display(),
                npm.display()
            )
        };
        // resolved: the real npm, which finds the real node and still the wrapper
        assert_eq!(
            run(Some(real.clone()), &with(&own)),
            found(&own.join("npm"))
        );
        assert_eq!(
            run(Some(real.clone()), &with(&alias)),
            found(&alias.join("npm"))
        );
        // the wrapper run by its path, not from PATH: the real node still comes first
        assert_eq!(run(Some(real.clone()), &base), found(&real.join("npm")));
        // not resolved: the shim's fallback skips the wrapper, however spelled
        assert_eq!(run(None, &with(&own)), "other --version");
        assert_eq!(run(None, &with(&alias)), "other --version");
    }

    #[test]
    fn npm_installs_once_per_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("calls");
        let fake = tmp.path().join("fake-npm");
        crate::fake_exec::write_executable(
            &fake,
            format!(
                "#!/bin/sh\necho \"$*\" >> {}\nmkdir -p node_modules\n",
                log.display()
            ),
            0o755,
        );
        let shim = tmp.path().join("npm");
        crate::fake_exec::write_executable(
            &shim,
            NpmShim {
                real: fake.clone(),
                bin: None,
                drop_self: false,
            }
            .script(tmp.path()),
            0o755,
        );
        let ws = tmp.path().join("ws");
        let proj = ws.join("proj");
        fs::create_dir_all(&proj).unwrap();
        fs::write(proj.join("package-lock.json"), "{}").unwrap();
        let npm_in = |ws: &Path, marks: &str, args: &[&str]| {
            let st = Command::new(&shim)
                .args(args)
                .current_dir(ws.join("proj"))
                .env("GITHUB_WORKSPACE", ws)
                .env("LOCAL_CI_MARKS", tmp.path().join(marks))
                .stderr(Stdio::null())
                .status()
                .unwrap();
            assert!(st.success());
        };
        let npm = |args: &[&str]| npm_in(&ws, "marks", args);
        npm(&["ci", "--no-audit"]);
        npm(&["ci"]);
        npm(&["install"]);
        npm(&["install", "left-pad"]);
        npm(&["run", "test"]);
        fs::write(proj.join("package-lock.json"), "{\"changed\":1}").unwrap();
        npm(&["ci"]);
        let calls = fs::read_to_string(&log).unwrap();
        assert_eq!(calls, "ci --no-audit\ninstall left-pad\nrun test\nci\n");

        // A unit's copy of the workspace, with the marks copied, skips too;
        // a copy without them does not.
        let copy = tmp.path().join("copy");
        fs::create_dir_all(copy.join("proj/node_modules")).unwrap();
        fs::copy(
            proj.join("package-lock.json"),
            copy.join("proj/package-lock.json"),
        )
        .unwrap();
        fs::create_dir_all(tmp.path().join("copied-marks")).unwrap();
        for e in fs::read_dir(tmp.path().join("marks")).unwrap().flatten() {
            if e.file_type().unwrap().is_file() {
                fs::copy(
                    e.path(),
                    tmp.path().join("copied-marks").join(e.file_name()),
                )
                .unwrap();
            }
        }
        npm_in(&copy, "copied-marks", &["ci"]);
        npm_in(&copy, "other-marks", &["ci"]);
        let calls = fs::read_to_string(&log).unwrap();
        assert_eq!(calls, "ci --no-audit\ninstall left-pad\nrun test\nci\nci\n");

        // Where node_modules links into setup's, a read leaves it so and a
        // write gets a copy of its own first.
        let shared = tmp.path().join("setup/node_modules");
        fs::create_dir_all(shared.join("x")).unwrap();
        fs::write(shared.join("x/index.js"), "x").unwrap();
        let linked = tmp.path().join("linked");
        let nm = linked.join("proj/node_modules");
        fs::create_dir_all(&nm).unwrap();
        fs::write(linked.join("proj/package-lock.json"), "{}").unwrap();
        std::os::unix::fs::symlink(shared.join("x"), nm.join("x")).unwrap();
        fs::write(
            nm.join(crate::git::SHARED),
            shared.to_string_lossy().as_bytes(),
        )
        .unwrap();
        npm_in(&linked, "copied-marks", &["run", "test"]);
        assert!(nm.join("x").is_symlink());
        npm_in(&linked, "copied-marks", &["rebuild"]);
        assert!(!nm.join("x").is_symlink() && !nm.join(crate::git::SHARED).exists());
        assert_eq!(fs::read_to_string(nm.join("x/index.js")).unwrap(), "x");
        assert!(shared.join("x/index.js").is_file());
        assert!(!linked.join("proj/.node_modules.local-ci").exists());
    }

    #[test]
    fn steps_that_write_node_modules() {
        assert!(writes_node_modules("npx prisma generate"));
        assert!(writes_node_modules("cd api && npm ci"));
        assert!(writes_node_modules("npm i -D left-pad"));
        assert!(writes_node_modules("yarn install --frozen-lockfile"));
        assert!(!writes_node_modules("npm run test"));
        assert!(!writes_node_modules("npm init -y"));
        assert!(!writes_node_modules("npx prisma migrate deploy"));
    }

    #[test]
    fn ansi_and_slugs() {
        assert_eq!(strip_ansi("\x1b[31mred\x1b[0m\r"), "red");
        assert_eq!(
            slug_of("Run integration tests (1/2)"),
            "run-integration-tests-1-2"
        );
    }

    #[test]
    fn a_task_result_survives_a_round_trip_through_json() {
        let step = |o: Outcome, note: Option<&str>| StepResult {
            time: None,
            label: "step".into(),
            outcome: o,
            exit: Some(1),
            secs: 1.5,
            log: Some(PathBuf::from("/l/log")),
            note: note.map(String::from),
        };
        let job = |display: &str, o: Outcome, cancelled: bool, time: Option<JobTime>| JobResult {
            workflow: "ci.yml".into(),
            job: "j".into(),
            display: display.into(),
            outcome: o,
            secs: 2.0,
            steps: vec![
                step(Outcome::Pass, Some("a note")),
                step(Outcome::Fail, None),
            ],
            cancelled,
            time,
            build_cache: None,
            os_note: (display == "c").then(|| "ran on macOS, not Linux (runs-on x)".to_string()),
        };
        let time = JobTime {
            work_secs: 1.0,
            wait_lock_secs: 2.0,
            wait_slot_secs: 3.0,
            wait_queue_secs: 4.0,
            wait_parallel_secs: 5.0,
            requested_at_ms: 1_700_000_000_000,
            started_at_ms: 1_700_000_001_000,
            finished_at_ms: 1_700_000_009_000,
        };
        let r = crate::task::TaskResult {
            schema_version: crate::wire::wire_version(),
            task: "t1".into(),
            jobs: vec![
                job("a", Outcome::Pass, false, Some(time.clone())),
                job("b", Outcome::Fail, true, None),
                job("c", Outcome::Skip("why".into()), false, None),
                job("d", Outcome::Error("boom".into()), false, None),
            ],
            outcomes: vec![crate::task::JobOutcome {
                job: "j".into(),
                variant: Some(1),
                status: crate::task::JobStatus::Success,
                outputs: [("k".to_string(), "v".to_string())].into(),
                skipped: None,
                ancestor_failed: true,
            }],
            receipt_ignored: Some("another commit".into()),
            artifacts: vec!["bundle".into()],
            shard: None,
        };
        let text = serde_json::to_string(&r).unwrap();
        let back: crate::task::TaskResult = serde_json::from_str(&text).unwrap();
        assert_eq!(serde_json::to_string(&back).unwrap(), text);
        assert_eq!(back.jobs[0].time, Some(time));
        assert_eq!(back.jobs[1].outcome, Outcome::Fail);
        assert!(back.jobs[1].cancelled && !back.jobs[0].cancelled);
        assert_eq!(back.jobs[2].outcome, Outcome::Skip("why".into()));
        assert_eq!(back.jobs[3].outcome, Outcome::Error("boom".into()));
        assert_eq!(
            back.jobs[2].os_note.as_deref(),
            Some("ran on macOS, not Linux (runs-on x)")
        );
        assert_eq!(back.jobs[0].os_note, None);
        assert_eq!(back.jobs[0].steps[0].note.as_deref(), Some("a note"));
        assert_eq!(back.jobs[0].steps[1].note, None);
        assert_eq!(back.artifacts, ["bundle"]);
    }
}
/// The `--label key=value` arguments of [`Opts::container_labels`].
/// The variable that carries `GITHUB_PATH` into a job container, where it is
/// put before the container's own `PATH`.
const CONTAINER_PATH_ADD: &str = "LOCAL_CI_PATH_ADD";

/// The host's variables (and local-ci's settings for the host) a step's
/// environment has that a job container keeps its own of.
const HOST_ONLY_ENV: &[&str] = &[
    "PATH",
    "HOME",
    "TMPDIR",
    "USER",
    "LOGNAME",
    "SHELL",
    "PWD",
    "NPM_CONFIG_PREFIX",
    "PIP_REQUIRE_VIRTUALENV",
    "TASK_TRAFFIC_CONTROLLER_LABEL",
];

/// `argv` run in the job container `id`, in `cwd`, with the variables of
/// `env` (by name: `docker exec -e NAME` takes the value from the docker
/// command's own environment, so no value is on a command line). The default
/// shell is bash when the image has it, else sh, as on GitHub.
fn container_argv(
    id: &str,
    cwd: &Path,
    env: &[(String, String)],
    default_shell: bool,
    argv: Vec<String>,
) -> Vec<String> {
    let mut out = vec![
        "docker".to_string(),
        "exec".into(),
        "-w".into(),
        cwd.to_string_lossy().into_owned(),
    ];
    let mut seen = HashSet::new();
    for (k, _) in env {
        if !HOST_ONLY_ENV.contains(&k.as_str()) && seen.insert(k.as_str()) {
            out.extend(["-e".into(), k.clone()]);
        }
    }
    out.push(id.into());
    out.extend([
        "sh".into(),
        "-c".into(),
        format!(
            "if [ -n \"${CONTAINER_PATH_ADD}\" ]; then PATH=\"${CONTAINER_PATH_ADD}:$PATH\"; export PATH; fi; unset {CONTAINER_PATH_ADD}; exec \"$@\""
        ),
        "sh".into(),
    ]);
    match (default_shell, argv.last()) {
        (true, Some(script)) => out.extend([
            "sh".into(),
            "-c".into(),
            "if command -v bash >/dev/null 2>&1; then exec bash --noprofile --norc -eo pipefail \"$0\"; fi; exec sh -e \"$0\"".into(),
            script.clone(),
        ]),
        _ => out.extend(argv),
    }
    out
}

/// A `volumes:` entry of a job container: a named volume, or a path in the
/// workspace (relative to it); any other host path is refused.
fn container_volume(v: &str, ws: &Path) -> Result<String> {
    let (source, rest) = v
        .split_once(':')
        .ok_or_else(|| anyhow!("volume `{v}`: give source:target"))?;
    let named = !source.is_empty()
        && source
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
        && !source.starts_with('.');
    if named {
        return Ok(v.to_string());
    }
    let rel = crate::repo_path::normalize(source)
        .ok_or_else(|| anyhow!("volume `{v}`: only named volumes and paths in the workspace"))?;
    let host = fs::canonicalize(ws.join(&rel)).with_context(|| format!("volume `{v}`"))?;
    let root = fs::canonicalize(ws)?;
    ensure!(
        host.starts_with(&root),
        "volume `{v}`: only named volumes and paths in the workspace"
    );
    Ok(format!("{}:{rest}", host.to_string_lossy()))
}

/// An option of a job container's `options:` that would take it off the
/// job's network, out of the cleanup, past the `volumes:` rules, or keep
/// `docker run` from returning.
fn refused_option(o: &str) -> bool {
    let (name, _) = o.split_once('=').unwrap_or((o, ""));
    matches!(
        name,
        "--net"
            | "--network"
            | "--pid"
            | "--rm"
            | "--name"
            | "--volume"
            | "--mount"
            | "--volumes-from"
            | "--detach"
    ) || (o.starts_with("-v") && !o.starts_with("--"))
}

/// A docker `config.json` that holds the credentials of `registry`
/// (Docker Hub when `None`) and names no credential store.
fn registry_auth(registry: Option<&str>, user: &str, password: &str) -> String {
    let server = registry.unwrap_or("https://index.docker.io/v1/");
    let auth = base64(format!("{user}:{password}").as_bytes());
    serde_json::json!({"auths": {server: {"auth": auth}}}).to_string()
}

fn base64(bytes: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(A[(n >> (18 - 6 * i) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// The registry of an image, when it names one (`ghcr.io/o/i:1` →
/// `ghcr.io`); Docker Hub otherwise.
fn registry_of(image: &str) -> Option<&str> {
    let (first, _) = image.split_once('/')?;
    (first.contains('.') || first.contains(':') || first == "localhost").then_some(first)
}

fn service_labels(labels: &[(String, String)]) -> Vec<String> {
    labels
        .iter()
        .flat_map(|(k, v)| ["--label".to_string(), format!("{k}={v}")])
        .collect()
}
