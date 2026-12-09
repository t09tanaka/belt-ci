//! Authenticated control and read-only waiting. No CLI database writes or worker signals.
use super::{
    completion::{Snapshot, Target},
    context::Context,
    query::{Query, Response},
    resident::{Operation, Reply},
};
use crate::{
    error::{ApiError, ErrorCode},
    ids::*,
};
use serde::Serialize;
use std::time::Duration;
use tokio::sync::mpsc;
#[derive(Debug, Serialize)]
pub struct Report {
    pub schema_version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_receipt: Option<super::completion::RetryReceipt>,
    pub target: Target,
    pub task_id: Option<TaskId>,
    pub state: &'static str,
    pub stop_confirmed: bool,
    pub collection_pending: Option<bool>,
    pub cancel_requested: bool,
    pub cancel_acknowledged: bool,
    /// `cancel`: how many tasks of the target had not ended when the
    /// cancel was asked for (placed or waiting), the tasks it reached.
    /// Zero means it reached none: the target had already ended. Absent
    /// when the run was not accepted yet (its capture was in progress).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_tasks: Option<u64>,
    pub snapshot: Option<Snapshot>,
    pub cli_exit_code: i32,
    pub error: Option<ApiError>,
}
impl Report {
    /// The report of a target that settled by itself, with the exit code its
    /// completion gives. `None` until it has.
    pub fn settled(target: Target, snapshot: &Snapshot) -> Option<Self> {
        let exit = snapshot.exit_code()?;
        Some(report(target, Some(snapshot.clone()), "settled", exit))
    }
}
pub(super) async fn interrupted(signals: &mut mpsc::UnboundedReceiver<()>) {
    if signals.recv().await.is_none() {
        std::future::pending::<()>().await;
    }
}
fn report(target: Target, snapshot: Option<Snapshot>, state: &'static str, exit: i32) -> Report {
    Report {
        schema_version: 1,
        retry_receipt: None,
        target,
        task_id: None,
        state,
        stop_confirmed: snapshot.as_ref().is_some_and(Snapshot::stop_confirmed),
        collection_pending: snapshot.as_ref().map(|s| s.collection_pending_tasks > 0),
        cancel_requested: false,
        cancel_acknowledged: false,
        active_tasks: None,
        snapshot,
        cli_exit_code: exit,
        error: None,
    }
}
fn unknown(target: Target, snapshot: Option<Snapshot>, acknowledged: bool) -> Report {
    let mut report = report(target, snapshot, "cancel_requested", 77);
    report.cancel_requested = true;
    report.cancel_acknowledged = acknowledged;
    report.error = Some(ApiError::new(
        ErrorCode::CommunicationUnknown,
        "cancellation stopping is unconfirmed; retain the IDs and reconnect",
    ));
    report
}
/// Cancel `target`, with how many of its tasks had not ended when it was
/// asked for (read before the cancel: after it, a task that was never
/// placed has ended). `None` for a run that was not found then: one whose
/// capture was in progress, which the cancel stops before it is accepted.
pub async fn cancel(
    spec: &super::bootstrap::Spec,
    target: Target,
) -> Result<(Snapshot, Option<u64>), ApiError> {
    // One connection serves the cancel: every `ensure` validates the whole
    // managed binding (the service manager's records and the binary's
    // SHA-256) again.
    let client = super::bootstrap::ensure(spec.clone())
        .await
        .map_err(|e| ApiError::new(ErrorCode::CommunicationUnknown, format!("{e:#}")))?;
    let (expected, active) = match read(spec, target.clone()).await {
        Ok(snapshot) => (
            snapshot.control_revision,
            Some(snapshot.task_count.saturating_sub(snapshot.computed_tasks)),
        ),
        Err(error) if error.code == ErrorCode::NotFound && matches!(target, Target::Run(_)) => {
            (0, None)
        }
        Err(error) => return Err(error),
    };
    let request_id = RunId::generate().to_string();
    let snapshot = cancel_with(&client, target, expected, &request_id).await?;
    Ok((snapshot, active))
}
async fn cancel_revision(
    spec: &super::bootstrap::Spec,
    target: Target,
    expected_control_revision: u64,
    request_id: &str,
) -> Result<Snapshot, ApiError> {
    let client = super::bootstrap::ensure(spec.clone())
        .await
        .map_err(|e| ApiError::new(ErrorCode::CommunicationUnknown, format!("{e:#}")))?;
    cancel_with(&client, target, expected_control_revision, request_id).await
}
async fn cancel_with(
    client: &super::resident::Client,
    target: Target,
    expected_control_revision: u64,
    request_id: &str,
) -> Result<Snapshot, ApiError> {
    match client
        .request(Operation::Cancel {
            target,
            expected_control_revision,
            request_id: request_id.to_owned(),
        })
        .await
        .map_err(|e| ApiError::new(ErrorCode::CommunicationUnknown, e.to_string()))?
    {
        Reply::Cancelled { snapshot } => Ok(snapshot),
        Reply::ControlError { error } => Err(error),
        _ => Err(ApiError::new(
            ErrorCode::CommunicationUnknown,
            "unexpected cancellation response",
        )),
    }
}
async fn read(spec: &super::bootstrap::Spec, target: Target) -> Result<Snapshot, ApiError> {
    let reader = super::query::Reader::open(spec.clone())
        .await
        .map_err(|e| ApiError::new(e.code, e.message))?;
    read_with(&reader, target).await
}
async fn read_with(reader: &super::query::Reader, target: Target) -> Result<Snapshot, ApiError> {
    match reader
        .query(Query::Completion { target })
        .await
        .map_err(|e| ApiError::new(e.code, e.message))?
    {
        Response::Completion { snapshot } => Ok(snapshot),
        _ => Err(ApiError::new(
            ErrorCode::Internal,
            "unexpected completion response",
        )),
    }
}
/// How often a wait looks for tasks that stalled.
const STALL_POLL: Duration = Duration::from_secs(2);

/// Ends the task it holds when dropped.
struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// [`wait`] that also prints to stderr, with `prefix` (`belt wait`), what
/// [`super::stall_notice::stall_notices`] and
/// [`super::overrun_notice::overrun_notices`] say of the tasks of `target`
/// while it waits (spec 12, stalled and unusually slow commands).
pub async fn wait_reporting(
    spec: &super::bootstrap::Spec,
    target: Target,
    signals: &mut mpsc::UnboundedReceiver<()>,
    prefix: &'static str,
) -> Result<Report, ApiError> {
    let _stalls = AbortOnDrop(tokio::spawn(report_stalls(
        spec.clone(),
        target.clone(),
        prefix,
    )));
    wait(spec, target, signals).await
}

/// Print the stall and slowness notices of the tasks of `target`, for as long as it is
/// polled. A read that fails is tried again at the next poll without a
/// word: the wait reports what it cannot read itself.
async fn report_stalls(spec: super::bootstrap::Spec, target: Target, prefix: &'static str) {
    let mut said = std::collections::BTreeMap::new();
    let mut slow = std::collections::BTreeMap::new();
    let mut replaced = std::collections::BTreeMap::new();
    let mut reader: Option<super::query::Reader> = None;
    loop {
        if reader.is_none() {
            reader = super::query::Reader::open(spec.clone()).await.ok();
        }
        if let Some(open) = &reader {
            if let Some(tasks) = tasks_of(open, &target).await {
                let watched = tasks
                    .iter()
                    .map(|t| super::ci_run::watched(t, None))
                    .collect::<Vec<_>>();
                let now = crate::platform::wall_ms();
                for line in super::stall_notice::stall_notices(prefix, &mut said, &watched, now) {
                    eprintln!("{line}");
                }
                let timed = tasks
                    .iter()
                    .map(|t| super::ci_run::timed(t, None))
                    .collect::<Vec<_>>();
                for line in super::overrun_notice::overrun_notices(prefix, &mut slow, &timed) {
                    eprintln!("{line}");
                }
                let lost = tasks
                    .iter()
                    .map(|t| super::ci_run::lease_watched(t, None))
                    .collect::<Vec<_>>();
                for line in super::lease_notice::lease_notices(prefix, &mut replaced, &lost) {
                    eprintln!("{line}");
                }
            }
        }
        tokio::time::sleep(STALL_POLL).await;
    }
}

/// The tasks of `target`, all of them, or `None` when a read failed.
async fn tasks_of(
    reader: &super::query::Reader,
    target: &Target,
) -> Option<Vec<crate::storage::query::Task>> {
    match target {
        Target::Task(task_id) => match reader
            .query(Query::Task {
                task_id: task_id.clone(),
            })
            .await
        {
            Ok(Response::Task { task }) => Some(task.into_iter().collect()),
            _ => None,
        },
        Target::Run(run_id) => {
            let (mut tasks, mut after) = (Vec::new(), None);
            loop {
                let query = Query::Tasks {
                    run_id: run_id.clone(),
                    limit: 32,
                    after,
                };
                let Ok(Response::Tasks { page }) = reader.query(query).await else {
                    return None;
                };
                tasks.extend(page.items);
                match page.next_cursor.map(|id| TaskId::parse(&id)) {
                    Some(Ok(next)) => after = Some(next),
                    Some(Err(_)) => return None,
                    None => return Some(tasks),
                }
            }
        }
    }
}

/// How long reads may keep failing with a transient error before the wait
/// says so, and before it gives up with the last error.
const WAIT_FAILURE_NOTICE: Duration = Duration::from_secs(30);
const WAIT_FAILURE_LIMIT: Duration = Duration::from_secs(300);

/// The transient read errors of a wait that have not been interrupted by a
/// good read.
#[derive(Default)]
struct Failing {
    since: Option<std::time::Instant>,
    said: bool,
}
#[derive(Debug, PartialEq)]
enum FailureStep {
    Quiet,
    Say(String),
    GiveUp,
}
impl Failing {
    fn note(&mut self, now: std::time::Instant, why: &str) -> FailureStep {
        let since = *self.since.get_or_insert(now);
        let lasted = now.saturating_duration_since(since);
        if lasted >= WAIT_FAILURE_LIMIT {
            FailureStep::GiveUp
        } else if lasted >= WAIT_FAILURE_NOTICE && !self.said {
            self.said = true;
            FailureStep::Say(format!(
                "the run cannot be read for {}s ({why}); still trying, giving up after {}s",
                lasted.as_secs(),
                WAIT_FAILURE_LIMIT.as_secs()
            ))
        } else {
            FailureStep::Quiet
        }
    }
}

/// The identity (device, inode) of the file at `path`; `None` when it
/// cannot be read.
fn file_identity(path: &std::path::Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    std::fs::symlink_metadata(path)
        .ok()
        .map(|m| (m.dev(), m.ino()))
}

/// The read-only handle a wait keeps from poll to poll. Opening one
/// validates the whole binding (cluster, key, private paths and, for a
/// managed service, the receipts with the binary's SHA-256), so it is not
/// opened for every poll. It is opened again after a transient error, and
/// when `coordinator.db` is no longer the file it opened (an upgrade's
/// rollback puts another inode there; a kept handle would go on reading
/// the old file without an error) or cannot be looked at.
struct HeldReader {
    db: std::path::PathBuf,
    held: Option<(super::query::Reader, (u64, u64))>,
}
impl HeldReader {
    fn new(state_dir: &std::path::Path) -> Self {
        Self {
            db: state_dir.join("coordinator.db"),
            held: None,
        }
    }
    async fn read<Open, Opening>(
        &mut self,
        open: Open,
        target: Target,
    ) -> Result<Snapshot, ApiError>
    where
        Open: FnOnce() -> Opening,
        Opening: std::future::Future<Output = Result<super::query::Reader, super::query::Error>>,
    {
        // Looked at before the open: a file replaced in between is seen as
        // changed at the next poll, which only opens once more.
        let now = file_identity(&self.db);
        if self.held.as_ref().map(|(_, opened)| *opened) != now {
            self.held = None;
        }
        let reader = match (&mut self.held, now) {
            (Some((reader, _)), _) => &*reader,
            (held, Some(identity)) => {
                let reader = open().await.map_err(|e| ApiError::new(e.code, e.message))?;
                &held.insert((reader, identity)).0
            }
            // A database that cannot be looked at is never kept.
            (None, None) => {
                let reader = open().await.map_err(|e| ApiError::new(e.code, e.message))?;
                return read_with(&reader, target).await;
            }
        };
        let result = read_with(reader, target).await;
        if result.as_ref().is_err_and(|e| {
            matches!(
                e.code,
                ErrorCode::CommunicationUnknown | ErrorCode::Overloaded
            )
        }) {
            self.held = None;
        }
        result
    }
}

/// Wait never starts an owner. The read-only handle is kept between polls
/// ([`HeldReader`]); it is opened again, which validates cluster/key/path,
/// after a transient error and when the database file was replaced.
pub async fn wait(
    spec: &super::bootstrap::Spec,
    target: Target,
    signals: &mut mpsc::UnboundedReceiver<()>,
) -> Result<Report, ApiError> {
    let mut last = None;
    let mut failing = Failing::default();
    let mut held = HeldReader::new(&spec.state_dir);
    loop {
        let open = || super::query::Reader::open(spec.clone());
        let status = tokio::select! {biased; _=interrupted(signals)=> {
            return Ok(report(target,last,"wait_interrupted",130));
        },status=held.read(open,target.clone())=>status};
        match status {
            Ok(snapshot) => {
                failing = Failing::default();
                match Report::settled(target.clone(), &snapshot) {
                    Some(report) => return Ok(report),
                    None => last = Some(snapshot),
                }
            }
            Err(error)
                if matches!(
                    error.code,
                    ErrorCode::CommunicationUnknown | ErrorCode::Overloaded
                ) =>
            {
                match failing.note(tokio::time::Instant::now().into_std(), &error.message) {
                    FailureStep::Quiet => {}
                    FailureStep::Say(line) => eprintln!("wait: {line}"),
                    FailureStep::GiveUp => return Err(error),
                }
            }
            Err(error) => return Err(error),
        }
        tokio::select! {biased; _=interrupted(signals)=>return Ok(report(target,last,"wait_interrupted",130)),_=tokio::time::sleep(Duration::from_millis(200))=>{}}
    }
}
/// An interrupt while the submission of `run` was still being made (spec
/// 25.4 (b)). Before the submission began its capture nothing exists and
/// nothing was sent, so nothing is cancelled (`not_submitted`). After that
/// the cancel is always sent, whatever the owner row says and whether or
/// not it can be read: the resident may already have accepted the enqueue
/// and released the row, or the enqueue may be on its way (it inherits the
/// cancel of a capture in progress). A cancel of a run that is neither a run
/// nor a capture its owner has not given up is answered "not found" and
/// writes nothing; a resident that could not read the owner row answers
/// with another error, and the cancel is sent again.
/// Then the capture is given up, which changes only a row that is still
/// there: the resident deletes the capture, with the rows of the cancel,
/// unless the enqueue made it a run.
pub async fn stop_submission(
    context: &Context,
    run: &RunId,
    signals: &mut mpsc::UnboundedReceiver<()>,
    budget: Duration,
) -> Report {
    let target = Target::Run(run.clone());
    let state = context.state_dir().to_owned();
    if !super::input::capture_begun(run) {
        return report(target, None, "not_submitted", 130);
    }
    let stopped = cancel_and_stop(&context.bootstrap, target, signals, budget).await;
    super::input::give_up_now(state, run.clone()).await;
    stopped
}

/// First SIGINT requests durable cancellation; another interrupt only detaches,
/// once the resident has acknowledged the cancel. An interrupt that comes
/// before (Ctrl-C, then SIGTERM from a parent that stops the command) waits
/// for the cancel to be sent, within `budget`: detaching earlier would leave
/// the run going with no one to stop it.
/// A run the owner does not know (it was never submitted and its capture is
/// not in progress, or it was pruned) has nothing to stop: that answer ends
/// the wait at once.
pub async fn cancel_and_stop(
    spec: &super::bootstrap::Spec,
    target: Target,
    signals: &mut mpsc::UnboundedReceiver<()>,
    budget: Duration,
) -> Report {
    cancel_and_stop_observed(spec, target, signals, budget, &mut || {}).await
}

/// `cancel_and_stop` that calls `on_acknowledged` once the resident's answer
/// to the cancellation has been read. Tests use it to end the wait at that
/// point instead of racing a wall-clock budget against the round trip.
pub(crate) async fn cancel_and_stop_observed(
    spec: &super::bootstrap::Spec,
    target: Target,
    signals: &mut mpsc::UnboundedReceiver<()>,
    budget: Duration,
    on_acknowledged: &mut (dyn FnMut() + Send),
) -> Report {
    let deadline = tokio::time::Instant::now() + budget;
    let mut acknowledged = false;
    // exec owns a newly generated run ID; retain the initial revision across retries.
    let expected_control_revision = 0;
    let request_id = RunId::generate().to_string();
    let mut acknowledged_revision = None;
    let mut last = None;
    let mut held = HeldReader::new(&spec.state_dir);
    loop {
        let next = async {
            if !acknowledged {
                cancel_revision(spec, target.clone(), expected_control_revision, &request_id).await
            } else {
                let open = || super::query::Reader::open(spec.clone());
                held.read(open, target.clone()).await
            }
        };
        let status = tokio::select! {biased; _=interrupted(signals), if acknowledged=>return unknown(target,last,acknowledged),_=tokio::time::sleep_until(deadline)=>return unknown(target,last,acknowledged),status=next=>status};
        if let Err(error) = &status {
            if error.code == ErrorCode::NotFound && matches!(target, Target::Run(_)) {
                let mut report = report(target, last, "run_not_found", 130);
                report.cancel_acknowledged = acknowledged;
                report.error = Some(error.clone());
                return report;
            }
        }
        if let Ok(snapshot) = status {
            if acknowledged_revision.is_some_and(|revision| snapshot.control_revision != revision) {
                return unknown(target, last, acknowledged);
            }
            acknowledged_revision = Some(snapshot.control_revision);
            if !acknowledged {
                on_acknowledged();
            }
            acknowledged = true;
            if snapshot.stop_confirmed() {
                let exit = snapshot.exit_code().unwrap_or_else(|| {
                    snapshot
                        .first_compute_failure
                        .as_ref()
                        .map_or(130, |f| f.exit_code)
                });
                let mut report = report(target, Some(snapshot), "stop_confirmed", exit);
                report.cancel_requested = true;
                report.cancel_acknowledged = true;
                return report;
            }
            last = Some(snapshot);
        }
        tokio::select! {biased; _=interrupted(signals), if acknowledged=>return unknown(target,last,acknowledged),_=tokio::time::sleep_until(deadline)=>return unknown(target,last,acknowledged),_=tokio::time::sleep(Duration::from_millis(200))=>{}}
    }
}
pub async fn exec(
    context: Context,
    command: Vec<String>,
    signals: &mut mpsc::UnboundedReceiver<()>,
) -> Result<Report, ApiError> {
    exec_mode(context, command, None, Default::default(), signals).await
}

pub async fn exec_mode(
    context: Context,
    command: Vec<String>,
    revision: Option<String>,
    mode: super::submit::Mode,
    signals: &mut mpsc::UnboundedReceiver<()>,
) -> Result<Report, ApiError> {
    let run_id = RunId::generate();
    let task_id = TaskId::generate();
    let target = Target::Run(run_id.clone());
    let submitted = super::submit::command_with_mode(
        context.clone(),
        command,
        revision,
        run_id.clone(),
        task_id.clone(),
        mode,
    );
    let mut result = tokio::select! {biased;
        _=interrupted(signals)=>Ok(stop_submission(&context,&run_id,signals,Duration::from_secs(30)).await),
        receipt=submitted=>{
            let receipt=receipt?;for warning in receipt.warnings {eprintln!("warning: {warning}");}
            let observed=wait_reporting(&context.bootstrap,target.clone(),signals,"belt exec").await?;
            if observed.state=="wait_interrupted" {Ok::<_,ApiError>(cancel_and_stop(&context.bootstrap,target,signals,Duration::from_secs(30)).await)} else {Ok(observed)}
        }
    }?;
    // The run has ended or was let go: a signal from now on ends belt.
    signals.close();
    result.task_id = Some(task_id);
    Ok(result)
}

/// How long `belt retry` sends the same request again, how long it pauses
/// between sends and when it says that it is waiting.
struct RetryLimits {
    bound: Duration,
    pause: Duration,
    notice: Duration,
}
const RETRY_LIMITS: RetryLimits = RetryLimits {
    bound: Duration::from_secs(300),
    pause: Duration::from_millis(500),
    notice: WAIT_FAILURE_NOTICE,
};

/// The resident could not be reached or started again, so the request was not
/// sent at all: sending it again cannot help.
#[derive(Debug)]
struct ResidentGone(String);
impl std::fmt::Display for ResidentGone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the parent could not be started again: {}", self.0)
    }
}
impl std::error::Error for ResidentGone {}

/// Whether the request never reached a resident (no socket, or one that
/// refuses the connection): the resident has stopped, and a new one is to be
/// started before the request is sent again. A timeout or a protocol error is
/// not this: the request may have been received.
fn unreachable_resident(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause.downcast_ref::<std::io::Error>().is_some_and(|io| {
            matches!(
                io.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            )
        })
    })
}

/// Send a retry until it is answered. The request is the same each time (same
/// id, same expected revision), so it is sent again when the resident says the
/// inputs are busy (`SOURCE_BUSY`: it joins the retry that waits for them) and
/// when no answer came (the retry may have been accepted just after the
/// client gave up; the resident answers the same id with the stored receipt,
/// so it is never accepted twice). `send` is told whether the resident was
/// unreachable the last time, to start it again first. Any other answer ends
/// it. At the bound it ends as `COMMUNICATION_UNKNOWN`, saying that the retry
/// may still be accepted: the resident keeps it while a client asks for it and
/// the CLI cannot send that id again once it has ended (`target` names what to
/// look at).
async fn send_retry<F, Fut>(
    mut send: F,
    limits: &RetryLimits,
    target: &str,
    mut say: impl FnMut(String),
) -> Result<Reply, ApiError>
where
    F: FnMut(bool) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<Reply>>,
{
    let started = tokio::time::Instant::now();
    let mut said = false;
    let mut down = false;
    loop {
        down = match send(down).await {
            Ok(Reply::ControlError { error }) if error.code == ErrorCode::SourceBusy => {
                let why = "its inputs are being delivered".to_owned();
                match pause(&started, limits, &mut said, &why, &mut say).await {
                    Some(()) => false,
                    None => return Err(unconfirmed(target, &error.message)),
                }
            }
            Ok(reply) => return Ok(reply),
            Err(error) => {
                if let Some(gone) = error.downcast_ref::<ResidentGone>() {
                    return Err(ApiError::new(
                        ErrorCode::CommunicationUnknown,
                        format!("{gone}; the retry may have been accepted before: check `belt show {target}` before sending it again"),
                    ));
                }
                let why = format!("the parent did not answer: {error}");
                match pause(&started, limits, &mut said, &why, &mut say).await {
                    Some(()) => unreachable_resident(&error),
                    None => return Err(unconfirmed(target, &format!("{error:#}"))),
                }
            }
        };
    }
}

/// Sleep before sending again, or `None` at the bound.
async fn pause(
    started: &tokio::time::Instant,
    limits: &RetryLimits,
    said: &mut bool,
    why: &str,
    say: &mut impl FnMut(String),
) -> Option<()> {
    let waited = started.elapsed();
    if waited >= limits.bound {
        return None;
    }
    if waited >= limits.notice && !*said {
        *said = true;
        say(format!(
            "waiting for the retry to be accepted for {}s ({why}); giving up after {}s",
            waited.as_secs(),
            limits.bound.as_secs()
        ));
    }
    tokio::time::sleep(limits.pause).await;
    Some(())
}

fn unconfirmed(target: &str, last: &str) -> ApiError {
    ApiError::new(
        ErrorCode::CommunicationUnknown,
        format!("the retry was not confirmed ({last}); it may still be accepted. Check `belt show {target}` before sending it again"),
    )
}

pub async fn retry(spec: &super::bootstrap::Spec, target: Target) -> Result<Report, ApiError> {
    let expected_control_revision = read(spec, target.clone()).await?.control_revision;
    let request_id = RunId::generate().to_string();
    let client = std::sync::Arc::new(std::sync::Mutex::new(
        super::bootstrap::ensure(spec.clone())
            .await
            .map_err(|e| ApiError::new(ErrorCode::CommunicationUnknown, format!("{e:#}")))?,
    ));
    let named = match &target {
        Target::Run(id) => id.to_string(),
        Target::Task(id) => id.to_string(),
    };
    let reply = send_retry(
        |down| {
            let (client, spec, target, request_id) = (
                client.clone(),
                spec.clone(),
                target.clone(),
                request_id.clone(),
            );
            async move {
                if down {
                    let fresh = super::bootstrap::ensure(spec)
                        .await
                        .map_err(|e| anyhow::Error::new(ResidentGone(format!("{e:#}"))))?;
                    *client.lock().unwrap() = fresh;
                }
                let current = client.lock().unwrap().clone();
                current
                    .request(Operation::Retry {
                        target,
                        expected_control_revision,
                        request_id,
                    })
                    .await
            }
        },
        &RETRY_LIMITS,
        &named,
        |line| eprintln!("retry: {line}"),
    )
    .await?;
    match reply {
        Reply::RetryAccepted { receipt } => {
            let mut result = report(target, None, "queued", 0);
            result.retry_receipt = Some(receipt);
            Ok(result)
        }
        Reply::ControlError { error } => Err(error),
        _ => Err(ApiError::new(
            ErrorCode::CommunicationUnknown,
            "unexpected retry response",
        )),
    }
}

#[cfg(test)]
mod failing_tests {
    use super::*;
    #[test]
    fn transient_read_errors_are_said_once_then_end_the_wait() {
        let start = std::time::Instant::now();
        let at = |s: u64| start + Duration::from_secs(s);
        let mut f = Failing::default();
        assert_eq!(f.note(at(0), "down"), FailureStep::Quiet);
        assert_eq!(f.note(at(29), "down"), FailureStep::Quiet);
        assert!(matches!(f.note(at(30), "down"), FailureStep::Say(w) if w.contains("down")));
        assert_eq!(f.note(at(31), "down"), FailureStep::Quiet);
        assert_eq!(f.note(at(300), "down"), FailureStep::GiveUp);
        // A good read starts the count again.
        let mut f = Failing::default();
        f.note(at(0), "down");
        f = Failing::default();
        assert_eq!(f.note(at(400), "down"), FailureStep::Quiet);
    }
}

#[cfg(test)]
mod held_reader_tests {
    use super::*;
    use crate::storage::CoordinatorStore;
    use std::cell::Cell;
    use std::path::Path;

    /// An opener of the read-only handle of `state` that counts its opens.
    fn opener<'a>(
        state: &'a Path,
        opened: &'a Cell<usize>,
    ) -> impl FnOnce() -> std::future::Ready<
        Result<super::super::query::Reader, super::super::query::Error>,
    > + 'a {
        move || {
            opened.set(opened.get() + 1);
            let store = CoordinatorStore::open_read_only(state).unwrap();
            std::future::ready(Ok(super::super::query::Reader::Offline(
                std::sync::Arc::new(store),
            )))
        }
    }

    /// A wait keeps its handle from poll to poll, and opens it again when
    /// `coordinator.db` was replaced by another file (an upgrade's
    /// rollback): the kept handle would read the old file, where the run
    /// never settles, without an error.
    #[tokio::test]
    async fn the_handle_is_kept_until_the_database_is_replaced() {
        let state = crate::test_tmp::tempdir().unwrap();
        let other = crate::test_tmp::tempdir().unwrap();
        let run = RunId::generate();
        drop(CoordinatorStore::open(state.path(), 1).unwrap());
        {
            let store = CoordinatorStore::open(other.path(), 1).unwrap();
            store
                .create_run(&run, None, None, &serde_json::json!({}), 1)
                .unwrap();
        }
        let target = Target::Run(run.clone());
        let opened = Cell::new(0);
        let mut held = HeldReader::new(state.path());
        for _ in 0..3 {
            let error = held
                .read(opener(state.path(), &opened), target.clone())
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::NotFound);
        }
        assert_eq!(opened.get(), 1, "one open serves every poll");

        std::fs::rename(
            other.path().join("coordinator.db"),
            state.path().join("coordinator.db"),
        )
        .unwrap();
        let snapshot = held
            .read(opener(state.path(), &opened), target.clone())
            .await
            .unwrap();
        assert_eq!(snapshot.task_count, 0);
        assert_eq!(opened.get(), 2, "the replaced database is opened");
        held.read(opener(state.path(), &opened), target)
            .await
            .unwrap();
        assert_eq!(opened.get(), 2);
    }

    /// A database that cannot be looked at is read with a handle of its own
    /// for every poll, never with a kept one.
    #[tokio::test]
    async fn nothing_is_kept_when_the_database_cannot_be_looked_at() {
        let state = crate::test_tmp::tempdir().unwrap();
        let elsewhere = crate::test_tmp::tempdir().unwrap();
        drop(CoordinatorStore::open(elsewhere.path(), 1).unwrap());
        let target = Target::Run(RunId::generate());
        let opened = Cell::new(0);
        let mut held = HeldReader::new(state.path());
        for _ in 0..2 {
            let error = held
                .read(opener(elsewhere.path(), &opened), target.clone())
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::NotFound);
        }
        assert_eq!(opened.get(), 2);
        assert!(held.held.is_none());
    }
}

#[cfg(test)]
mod retry_tests {
    use super::*;
    use std::cell::{Cell, RefCell};

    const LIMITS: RetryLimits = RetryLimits {
        bound: Duration::from_secs(10),
        pause: Duration::from_secs(1),
        notice: Duration::from_secs(4),
    };
    fn busy() -> anyhow::Result<Reply> {
        Ok(Reply::ControlError {
            error: ApiError::new(ErrorCode::SourceBusy, "busy"),
        })
    }
    fn lost() -> anyhow::Result<Reply> {
        Err(anyhow::anyhow!("response timeout"))
    }
    fn answered(code: ErrorCode) -> anyhow::Result<Reply> {
        Ok(Reply::ControlError {
            error: ApiError::new(code, "answer"),
        })
    }
    /// Sends the answers in turn (busy once they are used up).
    async fn run(
        answers: Vec<anyhow::Result<Reply>>,
        limits: &RetryLimits,
    ) -> (Result<Reply, ApiError>, usize, Vec<String>) {
        let (result, sends, said, _) = run_down(answers, limits).await;
        (result, sends, said)
    }
    /// As `run`, with what each send was told about the resident being down.
    async fn run_down(
        answers: Vec<anyhow::Result<Reply>>,
        limits: &RetryLimits,
    ) -> (Result<Reply, ApiError>, usize, Vec<String>, Vec<bool>) {
        let answers = RefCell::new(answers.into_iter());
        let sends = Cell::new(0);
        let said = RefCell::new(Vec::new());
        let told = RefCell::new(Vec::new());
        let result = send_retry(
            |down| {
                told.borrow_mut().push(down);
                sends.set(sends.get() + 1);
                let next = answers.borrow_mut().next().unwrap_or_else(busy);
                async move { next }
            },
            limits,
            "run_x",
            |line| said.borrow_mut().push(line),
        )
        .await;
        (result, sends.get(), said.into_inner(), told.into_inner())
    }

    #[tokio::test(start_paused = true)]
    async fn busy_is_sent_again_until_it_is_accepted() {
        let receipt = Reply::Stopping;
        let (result, sends, said) = run(vec![busy(), busy(), busy(), Ok(receipt)], &LIMITS).await;
        assert!(matches!(result, Ok(Reply::Stopping)));
        assert_eq!(sends, 4);
        assert!(said.is_empty(), "{said:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn no_answer_is_sent_again_then_accepted() {
        let (result, sends, _) = run(vec![lost(), lost(), Ok(Reply::Stopping)], &LIMITS).await;
        assert!(matches!(result, Ok(Reply::Stopping)));
        assert_eq!(sends, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_that_is_not_busy_ends_it() {
        for code in [ErrorCode::NotFound, ErrorCode::CommunicationUnknown] {
            let (result, sends, _) = run(vec![busy(), answered(code), busy()], &LIMITS).await;
            assert!(matches!(result, Ok(Reply::ControlError { error }) if error.code == code));
            assert_eq!(sends, 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn busy_ends_at_the_bound_as_unconfirmed_and_says_where_to_look() {
        let start = tokio::time::Instant::now();
        let (result, sends, said) = run(vec![], &LIMITS).await;
        let error = result.unwrap_err();
        assert_eq!(error.code, ErrorCode::CommunicationUnknown);
        assert!(
            error.message.contains("may still be accepted")
                && error.message.contains("belt show run_x"),
            "{}",
            error.message
        );
        assert!(!error.message.contains("same request again"));
        // One send at every pause from 0 up to and including the bound.
        assert_eq!(sends, 11);
        assert_eq!(start.elapsed(), LIMITS.bound);
        // The wait is said once, after the notice time.
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0].contains("4s") && said[0].contains("10s"),
            "{said:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn no_answer_ends_at_the_bound_as_communication_unknown() {
        let answers = (0..20).map(|_| lost()).collect();
        let (result, sends, _) = run(answers, &LIMITS).await;
        assert!(matches!(result, Err(error) if error.code == ErrorCode::CommunicationUnknown));
        assert_eq!(sends, 11);
    }

    fn refused() -> anyhow::Result<Reply> {
        Err(std::io::Error::from(std::io::ErrorKind::ConnectionRefused).into())
    }

    #[tokio::test(start_paused = true)]
    async fn a_resident_that_is_gone_is_started_again_before_the_next_send() {
        let missing: anyhow::Result<Reply> =
            Err(std::io::Error::from(std::io::ErrorKind::NotFound).into());
        let (result, _, _, told) = run_down(
            vec![refused(), missing, lost(), busy(), Ok(Reply::Stopping)],
            &LIMITS,
        )
        .await;
        assert!(matches!(result, Ok(Reply::Stopping)));
        // Told after a refused connection and a missing socket, not after a
        // timeout (the request may have been received) or a busy answer.
        assert_eq!(told, vec![false, true, true, false, false]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_resident_that_cannot_be_started_ends_it_at_once() {
        let gone: anyhow::Result<Reply> = Err(anyhow::Error::new(ResidentGone("no".into())));
        let (result, sends, _) = run(vec![refused(), gone], &LIMITS).await;
        let error = result.unwrap_err();
        assert_eq!(error.code, ErrorCode::CommunicationUnknown);
        assert!(
            error.message.contains("belt show run_x"),
            "{}",
            error.message
        );
        assert_eq!(sends, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_is_said_for_a_wait_shorter_than_the_notice() {
        let (_, _, said) = run(vec![busy(), busy(), Ok(Reply::Stopping)], &LIMITS).await;
        assert!(said.is_empty());
    }
}
