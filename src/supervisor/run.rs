//! Running an attempt's nodes under supervision (spec chapter 12, 15).
//!
//! One supervisor process serves one attempt. It does not depend on the
//! agent: everything it needs is in the spec and the worker database, and
//! everything it decides is written there. For each node it registers the
//! command with task-traffic-controller, waits for admission, persists the
//! launch intent, and runs the command; while the command runs it watches the
//! cancel request, the lease and the timeouts, and stops the command's whole
//! process group when one of them says so. The result is fixed once, after
//! the stop is confirmed.
//!
//! The commands' output goes to the attempt's log spool
//! ([`super::spool`], through [`super::pump`]). While a command runs, the
//! looks (one per `poll_ms`: the supervisor's heartbeat) also make the spool
//! durable and store its positions in the worker database, at most every
//! [`SPOOL_SYNC_MAX_MS`] and at the end of each node; the result is
//! fixed through [`finish_attempt`], which closes the spool first. A spool
//! that cannot store the output (it cannot be opened, a write or the final
//! sync fails) stops the command, is recorded as a `spool_failed` event and
//! makes the attempt `interrupted`: its output is incomplete, so it is never
//! reported as a success ([`after_spool_failure`]). The secret values of the
//! spec (`mask`) are replaced before any output is stored.
//!
//! When the command's processes cannot be confirmed stopped (even after a few
//! bounded retries), the attempt is left non-terminal and the process exits
//! with `UNRESOLVED` after recording a `supervisor_unresolved` event (reason
//! and node). Trying again is the parent's job, not this process's: the
//! parent's reconcile sees the supervisor lock free and the attempt not
//! terminal, starts `supervise` again, and [`super::recover::recover`] redoes
//! the stop of the group (S10/S12 implement that loop). When the only reason
//! is that whose a process or group is could not be told, the exit code is
//! `IDENTITY_UNKNOWN` instead, which the parent does not count as a failure.

use super::error::{Result, SupervisorError};
use super::identity::Leader;
use super::members::ManagedMembers;
use super::outcome::{
    add_ref, finish_attempt_with, remove_unlisted, store_artifact, sweep_tmp,
    sync_log_position_since, ArtifactInput, Forbidden, OutcomeError, SpoolEnd,
};
use super::pump::{pump, OutputMask, Pipe};
use super::spec::{command_id, spec_digest, NodeSpec, SuperviseSpec};
use super::spool::{closed_status, AttemptSpool, SpoolError, SpoolReader, StreamStatus};
use super::spool_plan::{
    artifacts_event, attempt_limit, journaled_artifacts, journaled_not_stored, logs_locator,
    warning_texts, ARTIFACTS_EVENT_KEY, MAX_WARNINGS, MAX_WARNING_BYTES,
};
use super::stop::{
    retries_for, stop_group_retrying_on, Os, StopResult, StopTarget, StopTimes, System,
};
use super::termination::{
    after_output, after_spool_failure, may_continue, pick_reason, termination, StopReason,
};
use super::{lease::LeaseClock, lease::LeaseStatus, timeouts};
use crate::ids::{AttemptId, NodeId, WorkerBootId};
use crate::platform::{self, Inhibit, StartIdentity};
use crate::secrets::mask::Masker;
use crate::state::{AttemptState, Exit, Receipt, Termination};
use crate::storage::{
    BlobKind, Finalized, LaunchClaim, LogPosition, ProcessIdentity, StorageError, WorkerStore,
};
use crate::wire::{ArtifactNotStored, ArtifactRecord, LogStream, NotStoredReason};
use serde_json::json;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use task_traffic_controller::config::Config;
use task_traffic_controller::context::Context;
use task_traffic_controller::exec::Opts;
use task_traffic_controller::managed::{
    self, CommandSpec, Loaded, Registration, TerminalKind, TryAdmit,
};
use task_traffic_controller::paths::Paths;
use task_traffic_controller::runner::Exit as TtcExit;

/// How a supervisor run ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// The attempt's result, or `None` when it could not be settled (see
    /// `unresolved`): the attempt then stays non-terminal and the parent keeps
    /// it as unknown.
    pub termination: Option<Termination>,
    /// This run fixed the termination (otherwise somebody had before).
    pub finalized_here: bool,
    /// Why the attempt was left unresolved, when it was. The parent retries
    /// by starting the supervisor again (it recovers and redoes the stop);
    /// this process does not wait for that.
    pub unresolved: Option<String>,
    /// The attempt is unresolved for no other reason than that whose a
    /// process or group is could not be told (nothing of it was signalled).
    /// That can clear up by itself, so the parent keeps looking again
    /// instead of counting it as a failure.
    pub identity_unknown: bool,
    /// What came of the idle-sleep inhibition ("held via ..." or
    /// "unavailable: ...", "disabled").
    pub sleep_inhibit: String,
}

/// How one node ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NodeEnd {
    pub reason: Option<StopReason>,
    pub exit: Option<Exit>,
    /// The command's group could not be confirmed stopped.
    pub unconfirmed: bool,
    /// It could not be confirmed because the identity of the command's
    /// process could not be read: nothing was signalled.
    pub identity_unknown: bool,
    /// How long the node waited to be admitted and how long its command ran.
    pub times: NodeTimes,
}

/// The two times of a node, kept apart: waiting for admission is never
/// counted as running (spec chapter 12).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct NodeTimes {
    pub waited_ms: u64,
    pub ran_ms: u64,
}

/// The times of a node that began to wait at `waiting_since` and whose
/// command started at `running_since`, as of `now` (all on the monotonic
/// clock). A node that was never started waited until now and ran for
/// nothing; one that never got to wait has neither.
pub(crate) fn node_times(
    waiting_since: Option<u64>,
    running_since: Option<u64>,
    now: u64,
) -> NodeTimes {
    let Some(waiting) = waiting_since else {
        return NodeTimes::default();
    };
    let admitted = running_since.unwrap_or(now);
    NodeTimes {
        waited_ms: admitted.saturating_sub(waiting),
        ran_ms: running_since.map_or(0, |since| now.saturating_sub(since)),
    }
}

pub(crate) fn exit_of(e: TtcExit) -> Option<Exit> {
    match e {
        TtcExit::Code(c) => Some(Exit::Code(c)),
        TtcExit::Signal(s) => Some(Exit::Signal(s)),
    }
}

pub(crate) struct Traffic {
    pub ctx: Context,
    pub cfg: Config,
}

impl Traffic {
    pub fn open(spec: &SuperviseSpec) -> Result<Self> {
        let paths = Paths::new(&spec.traffic_state_dir, spec.traffic_config_path());
        let cfg = Config::load(paths.config_file()).map_err(SupervisorError::traffic)?;
        Ok(Traffic {
            ctx: Context::new(paths),
            cfg,
        })
    }
}

pub(crate) fn stop_times(spec: &SuperviseSpec) -> StopTimes {
    StopTimes {
        grace_ms: spec.term_grace_ms,
        kill_wait_ms: spec.kill_wait_ms,
        poll_ms: spec.poll_ms.clamp(5, 100),
    }
}

/// Stop the group, with the bounded retries when it cannot be confirmed.
pub(crate) fn stop_confirmed_on(os: &dyn Os, t: &StopTarget, spec: &SuperviseSpec) -> StopResult {
    stop_group_retrying_on(os, t, stop_times(spec), retries_for(spec.kill_wait_ms))
}

/// A retryable storage error is not a fault: the same look may work next time.
pub(crate) fn absorb_retryable(r: Result<Option<StopReason>>) -> Result<Option<StopReason>> {
    match r {
        Err(SupervisorError::Storage(e)) if e.is_retryable() => Ok(None),
        other => other,
    }
}

/// At most this many hidden suspects are named in an `unresolved` event.
pub(crate) const MAX_HIDDEN_SUSPECTS: usize = 8;

/// The hidden processes that keep entry `id` from being resolved, as event
/// detail: who holds a stuck recovery (pid, start time, parent, session and
/// the reason it cannot be ruled out). At most [`MAX_HIDDEN_SUSPECTS`].
pub(crate) fn hidden_suspects_json(ctx: &Context, id: &str) -> Vec<serde_json::Value> {
    managed::hidden_suspects(ctx, id)
        .iter()
        .take(MAX_HIDDEN_SUSPECTS)
        .map(|h| {
            json!({
                "pid": h.proc.pid,
                "start_time": h.proc.start_time,
                "parent": h.parent,
                "session": h.sid,
                "reason": h.reason(),
            })
        })
        .collect()
}

/// The most of a failing check's text kept in a `supervisor_unresolved`
/// event (bytes, cut on a character boundary).
pub(crate) const UNRESOLVED_DETAIL_MAX: usize = 1024;

/// `text` cut to [`UNRESOLVED_DETAIL_MAX`] bytes, with "…" when it was cut.
pub(crate) fn bounded_detail(text: &str) -> String {
    if text.len() <= UNRESOLVED_DETAIL_MAX {
        return text.to_string();
    }
    let mut end = UNRESOLVED_DETAIL_MAX;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

/// The report for an attempt that cannot be settled, after recording why
/// (and for which nodes) in the worker database. `detail`: the text of the
/// check that failed (task-traffic-controller's `finish` error), when one
/// did; it is kept bounded.
#[allow(clippy::too_many_arguments)]
pub(crate) fn unresolved_report(
    store: &WorkerStore,
    attempt: &crate::ids::AttemptId,
    nodes: &[String],
    reason: String,
    identity_unknown: bool,
    sleep_inhibit: String,
    hidden_suspects: Vec<serde_json::Value>,
    detail: Option<&str>,
) -> Result<Report> {
    if let Some(a) = store.get(attempt)? {
        store.append_event(
            Some(&a.run_id),
            Some(attempt),
            "supervisor_unresolved",
            &json!({
                "reason": reason,
                "nodes": nodes,
                "identity_unknown": identity_unknown,
                "hidden_suspects": hidden_suspects,
                "detail": detail.map(bounded_detail),
            }),
            platform::wall_ms(),
        )?;
    }
    Ok(Report {
        termination: None,
        finalized_here: false,
        unresolved: Some(reason),
        identity_unknown,
        sleep_inhibit,
    })
}

/// Settle the attempt: move it to `Finalizing` (through `Cancelling` first
/// for a cancel, which the caller did earlier) and fix the termination once.
pub(crate) fn finalize(
    store: &WorkerStore,
    attempt: &crate::ids::AttemptId,
    term: Termination,
) -> Result<Finalized> {
    to_finalizing(store, attempt)?;
    Ok(store.finalize(attempt, term, platform::wall_ms())?)
}

/// Move the attempt to `Finalizing` unless it is there or terminal already.
/// The caller holds the attempt's supervisor lock: without it a supervisor
/// could be starting the attempt's command while it is moved to the end.
pub(crate) fn to_finalizing(store: &WorkerStore, attempt: &AttemptId) -> Result<()> {
    for _ in 0..3 {
        let state = store.get(attempt)?.map(|a| a.state);
        match state {
            Some(AttemptState::Finalizing) | Some(AttemptState::Terminal) => break,
            Some(_) => {
                match store.transition(attempt, AttemptState::Finalizing, platform::wall_ms()) {
                    Ok(_) => break,
                    // The state moved under us: look again.
                    Err(StorageError::Transition(_)) | Err(StorageError::IllegalState { .. }) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            None => {
                return Err(SupervisorError::State(format!(
                    "attempt {attempt} vanished"
                )));
            }
        }
    }
    Ok(())
}

/// The attempt's spool as the supervisor finds it.
#[derive(Debug)]
pub(crate) enum Spool {
    Open(AttemptSpool),
    /// Closed by a supervisor that did not live to settle the attempt: the
    /// final positions `(stdout, stderr)`.
    Closed(StreamStatus, StreamStatus),
}

impl Spool {
    pub fn end(&self) -> SpoolEnd<'_> {
        match self {
            Spool::Open(s) => SpoolEnd::Open(s),
            Spool::Closed(out, err) => SpoolEnd::Closed(*out, *err),
        }
    }
}

/// Open (or, after a crash, resume) the attempt's spool with what the task's
/// limit leaves it: the limit less what the task's other attempts stored.
/// A spool that is closed already (the supervisor crashed between closing it
/// and settling the attempt) is [`Spool::Closed`], which settles like an open
/// one. The inner error is the spool's own: the caller settles the attempt
/// without a spool then ([`settle_without_spool`]).
///
/// The limit is a known approximation when two attempts of one task run at
/// the same time: each sees only what the other had stored when it opened
/// its spool, so together they may exceed the task's limit (by at most the
/// limit itself for each attempt running beside another). Attempts of a task normally run one after another.
pub(crate) fn open_spool(
    spec: &SuperviseSpec,
    store: &WorkerStore,
) -> Result<std::result::Result<Spool, SpoolError>> {
    let others = store.log_bytes_of_other_attempts(&spec.attempt_id)?;
    let limit = attempt_limit(spec.log_limit_bytes, others);
    let root = spec.spool_dir();
    Ok(match AttemptSpool::open(&root, &spec.attempt_id, limit) {
        Ok(s) => Ok(Spool::Open(s)),
        Err(SpoolError::Finished) => match closed_status(&root, &spec.attempt_id) {
            Ok(Some((out, err))) => Ok(Spool::Closed(out, err)),
            Ok(None) => Err(SpoolError::Finished),
            Err(e) => Err(e),
        },
        Err(e) => Err(e),
    })
}

/// Record that the spool failed at `stage`, once per stage.
fn note_spool_failure(
    store: &WorkerStore,
    attempt: &AttemptId,
    stage: &str,
    why: &str,
) -> Result<()> {
    let Some(a) = store.get(attempt)? else {
        return Ok(());
    };
    store.append_events_unseen(
        Some(&a.run_id),
        attempt,
        "spool_failed",
        "stage",
        &[(stage.to_string(), json!({ "stage": stage, "error": why }))],
        platform::wall_ms(),
    )?;
    Ok(())
}

/// Settle the attempt as `term`: close its spool, fix the termination and
/// store the result ([`finish_attempt`]). When the spool cannot be completed
/// the attempt is settled without it. Returns the termination that holds and
/// whether this call fixed it.
pub(crate) fn settle<'a>(
    store: &WorkerStore,
    root: &Path,
    attempt: &AttemptId,
    spool: impl Into<SpoolEnd<'a>>,
    term: Termination,
) -> Result<(Termination, bool)> {
    to_finalizing(store, attempt)?;
    // The artifacts are the ones the journal fixed ([`keep_artifacts`]),
    // whoever settles: a supervisor that comes after a crash, when the
    // workspace may be gone, stores the same list. What was copied without
    // getting into that list is in no result, and is removed.
    let (artifacts, not_stored) = fixed_artifacts(store, attempt)?;
    remove_unlisted(root, attempt, &artifacts).map_err(outcome_error)?;
    match finish_attempt_with(
        store,
        root,
        attempt,
        spool,
        term,
        &artifacts,
        &not_stored,
        platform::wall_ms(),
    ) {
        Ok(recorded) => {
            let fixed = store
                .get(attempt)?
                .and_then(|a| a.termination)
                .ok_or_else(|| {
                    SupervisorError::State(format!(
                        "attempt {attempt} was finished but is not terminal"
                    ))
                })?;
            Ok((fixed, recorded.finalized))
        }
        Err(OutcomeError::SpoolFailed(e)) => {
            settle_without_spool(store, root, attempt, "finish", &e.to_string(), term)
        }
        Err(e) => Err(outcome_error(e)),
    }
}

fn outcome_error(e: OutcomeError) -> SupervisorError {
    match e {
        OutcomeError::Storage(e) => e.into(),
        OutcomeError::Io(e) => e.into(),
        e => SupervisorError::State(e.to_string()),
    }
}

/// The artifacts the attempt's journal fixed, and the declared ones it fixed
/// as not stored; none when it fixed none.
pub(crate) fn fixed_artifacts(
    store: &WorkerStore,
    attempt: &AttemptId,
) -> Result<(Vec<ArtifactRecord>, Vec<ArtifactNotStored>)> {
    let events = store.events_of(attempt, ARTIFACTS_EVENT)?;
    let payloads: Vec<&serde_json::Value> = events.iter().map(|e| &e.payload).collect();
    journaled_artifacts(&payloads)
        .zip(journaled_not_stored(&payloads))
        .ok_or_else(|| {
            SupervisorError::State(format!(
                "the artifacts entry in the journal of attempt {attempt} cannot be read"
            ))
        })
}

const ARTIFACTS_EVENT: &str = "artifacts_stored";

/// Why a declared artifact was not stored, for the result: `missing` only
/// when nothing is at the declared path (the file, or a directory on the way
/// to it, does not exist). A store that is not there is not a missing
/// artifact.
pub(super) fn not_stored_reason(e: &OutcomeError) -> NotStoredReason {
    match e {
        OutcomeError::SourceMissing(_) => NotStoredReason::Missing,
        _ => NotStoredReason::Refused,
    }
}

/// What refuses an artifact: the attempt's secret files and its vault
/// values. A value registered by `::add-mask::` only masks output: it may be
/// short or ordinary (an account id, a region), and GitHub refuses no
/// artifact for it either.
fn artifact_forbidden(
    secret_files: &[crate::secrets::place::FileIdentity],
    vault: &super::spec::MaskValues,
) -> Forbidden {
    Forbidden {
        files: secret_files.to_vec(),
        values: vault.masker(),
    }
}

/// Copy the declared artifacts out of the workspace and fix the list in the
/// journal, before the attempt is settled. Call it once the commands have
/// ended and are confirmed stopped (nothing writes the files any more), and
/// only then: the result is immutable and the workspace goes when the attempt
/// is terminal.
///
/// A file that cannot be kept (missing, not a regular file, reached through
/// a symlink, too large, one of the attempt's secret files, holding one of
/// its secret values, ...) is left out and said in the journal
/// (`artifact_not_stored`, once per name, with the masked reason); the
/// attempt's termination is not changed by it. Whether a missing artifact
/// fails the run is the coordinator's decision, which knows what was
/// required. The list is fixed once: a second call changes nothing.
///
/// `masker` (the vault values and the values `::add-mask::` registered)
/// masks the reasons only: what refuses an artifact is the vault values
/// alone ([`artifact_forbidden`]).
pub(crate) fn keep_artifacts(
    spec: &SuperviseSpec,
    store: &WorkerStore,
    masker: &Masker,
    termination: &Termination,
) -> Result<()> {
    let Some(plan) = &spec.artifacts else {
        return Ok(());
    };
    let attempt = &spec.attempt_id;
    if !store.events_of(attempt, ARTIFACTS_EVENT)?.is_empty() {
        return Ok(());
    }
    let Some(rec) = store.get(attempt)? else {
        return Err(SupervisorError::State(format!(
            "attempt {attempt} vanished"
        )));
    };
    let root = spec.spool_dir();
    sweep_tmp(&root, attempt).map_err(outcome_error)?;
    let mut kept = Vec::new();
    let mut not_stored = Vec::new();
    let mut refused = Vec::new();
    let forbidden = artifact_forbidden(&plan.secret_files, &spec.mask);
    // A CI task that started no command keeps its result only (the jobs
    // that need it wait for the outcomes): what was declared is looked for
    // only after a command ran, as for any attempt (spec chapter 13).
    let declared = spec.ci.is_none() || !store.launches(attempt)?.is_empty();
    for f in plan.files.iter().filter(|_| declared) {
        let input = ArtifactInput {
            name: &f.name,
            source: &f.source,
            source_id: plan.source_id.clone(),
            plan_digest: plan.plan_digest.clone(),
            profile_fingerprint: plan.profile_fingerprint.clone(),
            forbidden: &forbidden,
        };
        match store_artifact(&root, attempt, &plan.workspace, &input, plan.max_bytes) {
            Ok(record) => kept.push(record),
            Err(OutcomeError::Storage(e)) => return Err(e.into()),
            Err(e) => {
                not_stored.push(ArtifactNotStored {
                    name: f.name.clone(),
                    path: f.source.to_string_lossy().into_owned(),
                    if_missing: f.if_missing,
                    reason: not_stored_reason(&e),
                });
                let why =
                    String::from_utf8_lossy(&masker.mask(e.to_string().as_bytes())).into_owned();
                refused.push((f.name.clone(), json!({ "name": f.name, "why": why })));
            }
        }
    }
    if let Some(ci) = spec.ci.as_ref().filter(|ci| ci.result_path().is_file()) {
        // The result of a CI task (the outcomes and outputs of its jobs),
        // kept like a file the task declared: refused when it holds a
        // secret value, and then missing for the parent.
        let name = super::ci_task::RESULT_ARTIFACT;
        let input = ArtifactInput {
            name,
            source: ci.result_source(),
            source_id: plan.source_id.clone(),
            plan_digest: plan.plan_digest.clone(),
            profile_fingerprint: plan.profile_fingerprint.clone(),
            forbidden: &forbidden,
        };
        match store_artifact(&root, attempt, &ci.scratch, &input, plan.max_bytes) {
            Ok(record) => kept.push(record),
            Err(OutcomeError::Storage(e)) => return Err(e.into()),
            Err(e) => {
                not_stored.push(ArtifactNotStored {
                    name: name.to_string(),
                    path: name.to_string(),
                    if_missing: crate::wire::MissingPolicy::Required,
                    reason: not_stored_reason(&e),
                });
                let why =
                    String::from_utf8_lossy(&masker.mask(e.to_string().as_bytes())).into_owned();
                refused.push((name.to_string(), json!({ "name": name, "why": why })));
            }
        }
    }
    let mut remaining = crate::outputs::MAX_ATTEMPT_FILES;
    for d in plan.outputs.iter().filter(|_| declared) {
        if !crate::outputs::eligible(d.when, termination.outcome(), true) {
            continue;
        }
        match super::bundles::store_bundle(&root, attempt, plan, d, &forbidden, &mut remaining) {
            Ok(record) => kept.push(record),
            Err(e) => not_stored.push(ArtifactNotStored {
                name: d.name.clone(),
                path: d.paths.first().cloned().unwrap_or_default(),
                if_missing: d.if_missing,
                reason: not_stored_reason(&e),
            }),
        }
    }
    let at = platform::wall_ms();
    store.append_events_unseen(
        Some(&rec.run_id),
        attempt,
        "artifact_not_stored",
        "name",
        &refused,
        at,
    )?;
    let mut fixed_event = artifacts_event(&kept, &not_stored);
    if !plan.outputs.is_empty() {
        fixed_event["outputs_evaluated"] = json!(true);
    }
    store.append_events_unseen(
        Some(&rec.run_id),
        attempt,
        ARTIFACTS_EVENT,
        "set",
        &[(ARTIFACTS_EVENT_KEY.to_string(), fixed_event)],
        at,
    )?;
    Ok(())
}

/// Settle an attempt whose spool failed at `stage`: say so in the journal and
/// fix what [`after_spool_failure`] makes of `term` (never a success). No
/// result is stored: there is no complete output to describe, and the
/// `spool_failed` event (written first) is what tells this terminal attempt
/// from one whose supervisor crashed before storing its result
/// ([`complete_terminal`]). The spool is not marked closed either, so a
/// reader gets no `eof` from it and goes by the attempt's termination.
///
/// What the spool holds stays accounted for: the positions its index
/// publishes are stored (as far as they can be read), and its directory is
/// referenced before the termination is fixed, so GC collects it like any
/// other attempt's.
pub(crate) fn settle_without_spool(
    store: &WorkerStore,
    root: &Path,
    attempt: &AttemptId,
    stage: &str,
    why: &str,
    term: Termination,
) -> Result<(Termination, bool)> {
    settle_without_spool_as(store, root, attempt, stage, why, after_spool_failure(term))
}

/// [`settle_without_spool`] with the termination fixed as given: for an
/// attempt that never ran a command, so that no output of one was lost and
/// the lost log does not change how it ended.
pub(crate) fn settle_without_spool_as(
    store: &WorkerStore,
    root: &Path,
    attempt: &AttemptId,
    stage: &str,
    why: &str,
    term: Termination,
) -> Result<(Termination, bool)> {
    note_spool_failure(store, attempt, stage, why)?;
    if let Ok(reader) = SpoolReader::open(root, attempt) {
        for (stream, name) in [(LogStream::Stdout, "stdout"), (LogStream::Stderr, "stderr")] {
            if let Ok(st) = reader.status(stream) {
                store.update_log_position(attempt, name, st.into())?;
            }
        }
    }
    let at = platform::wall_ms();
    match add_ref(
        store,
        attempt,
        format!("{attempt}:logs"),
        BlobKind::Log,
        logs_locator(attempt),
        at,
    ) {
        Ok(()) => {}
        Err(OutcomeError::Storage(e)) => return Err(e.into()),
        Err(e) => return Err(SupervisorError::State(e.to_string())),
    }
    // No result will name an artifact, so none is kept: a file that stayed
    // would be in no reference and never collected.
    remove_unlisted(root, attempt, &[]).map_err(outcome_error)?;
    let fin = finalize(store, attempt, term)?;
    Ok((fin.termination(), fin.won()))
}

/// Keep `text` as the stderr of an attempt whose command never started (its
/// workspace could not be prepared), so that its log shows why. Written by
/// the agent while it settles the attempt, within what the task's log limit
/// leaves (`limit`, [`attempt_limit`]): the spool is closed, its positions are
/// stored and its directory is referenced like any attempt's logs, so the
/// readers find it and GC removes it with them.
///
/// It can be called again for the same attempt after any step failed: the
/// directory is referenced first (so what a later failure leaves is
/// collected), text that is in the spool already is not written twice, and a
/// spool that is closed already only gets its positions stored again. An
/// error means the log is not complete: the attempt must not become terminal.
pub(crate) fn record_unstarted_log(
    store: &WorkerStore,
    root: &Path,
    attempt: &AttemptId,
    limit: u64,
    text: &str,
) -> Result<()> {
    let spooled = |e: SpoolError| SupervisorError::State(e.to_string());
    match add_ref(
        store,
        attempt,
        format!("{attempt}:logs"),
        BlobKind::Log,
        logs_locator(attempt),
        platform::wall_ms(),
    ) {
        Ok(()) => {}
        Err(OutcomeError::Storage(e)) => return Err(e.into()),
        Err(e) => return Err(SupervisorError::State(e.to_string())),
    }
    let (out, err) = match AttemptSpool::open(root, attempt, limit) {
        Ok(spool) => {
            let writer = spool.writer(LogStream::Stderr);
            let held = writer.status();
            if held.end == 0 && held.dropped == 0 {
                writer.append(text.as_bytes()).map_err(spooled)?;
            }
            spool.finish().map_err(spooled)?
        }
        Err(SpoolError::Finished) => closed_status(root, attempt)
            .map_err(spooled)?
            .ok_or_else(|| SupervisorError::State("the closed spool cannot be read".into()))?,
        Err(e) => return Err(spooled(e)),
    };
    store.update_log_position(attempt, "stdout", out.into())?;
    store.update_log_position(attempt, "stderr", err.into())?;
    Ok(())
}

/// The log of an attempt that was not started, when its spool is closed
/// already: referenced and its positions stored, as
/// [`record_unstarted_log`] leaves it. `false` when the spool is not closed
/// (the caller then has a log that is lost, not one that is complete).
pub(crate) fn keep_closed_log(
    store: &WorkerStore,
    root: &Path,
    attempt: &AttemptId,
) -> Result<bool> {
    let Some((out, err)) =
        closed_status(root, attempt).map_err(|e| SupervisorError::State(e.to_string()))?
    else {
        return Ok(false);
    };
    match add_ref(
        store,
        attempt,
        format!("{attempt}:logs"),
        BlobKind::Log,
        logs_locator(attempt),
        platform::wall_ms(),
    ) {
        Ok(()) => {}
        Err(OutcomeError::Storage(e)) => return Err(e.into()),
        Err(e) => return Err(SupervisorError::State(e.to_string())),
    }
    store.update_log_position(attempt, "stdout", out.into())?;
    store.update_log_position(attempt, "stderr", err.into())?;
    Ok(true)
}

/// Finish what a supervisor that crashed while settling left of a terminal
/// attempt: one whose termination is fixed but which has no result (the crash
/// came between the two). The spool is closed or found closed, its files
/// referenced and the result stored for the termination that holds. An
/// attempt that has its result, or that was settled without its spool (it
/// has a `spool_failed` event of the stage `open` or `finish`, the two
/// [`settle_without_spool`] is called with, and no result by design), is
/// left as it is. A `spool_failed` event of another stage (`write`, `pipe`)
/// does not say that: such an attempt is settled through its spool, and a
/// crash on the way is completed like any other.
///
/// A terminal attempt has no command left, so the FIFOs of its nodes are
/// removed here as well.
pub(crate) fn complete_terminal(
    spec: &SuperviseSpec,
    store: &WorkerStore,
    fixed: Termination,
) -> Result<()> {
    let attempt = &spec.attempt_id;
    let root = spec.spool_dir();
    remove_fifos(spec, store);
    let without_spool = store
        .events_of(attempt, "spool_failed")?
        .iter()
        .any(|e| settled_without_spool_at(e.payload["stage"].as_str()));
    if store.get_result(attempt)?.is_some() || without_spool {
        return Ok(());
    }
    match open_spool(spec, store)? {
        Ok(spool) => settle(store, &root, attempt, spool.end(), fixed)?,
        Err(e) => settle_without_spool(store, &root, attempt, "open", &e.to_string(), fixed)?,
    };
    Ok(())
}

/// True for the stages of a `spool_failed` event that mean the attempt was
/// settled without its spool.
fn settled_without_spool_at(stage: Option<&str>) -> bool {
    matches!(stage, Some("open" | "finish"))
}

/// Remove the FIFOs the attempt's nodes got their output through. Only when
/// no command of the attempt is alive: they have no writer and no reader
/// then. Best effort: one that stays goes with the attempt's directory.
pub(crate) fn remove_fifos(spec: &SuperviseSpec, store: &WorkerStore) {
    use std::os::unix::fs::FileTypeExt;
    let root = spec.spool_dir();
    // The steps of a CI task are no nodes of the spec: the ones that were
    // launched are in the database, numbered by their names.
    let launched: Vec<String> = match &spec.ci {
        Some(_) => store
            .launches(&spec.attempt_id)
            .map(|l| l.into_iter().map(|(node, _, _)| node.to_string()).collect())
            .unwrap_or_default(),
        None => Vec::new(),
    };
    for index in fifo_indices(spec.nodes.len(), &launched) {
        let path = Pipe::path_for(&root, &spec.attempt_id, index);
        // Never anything but a FIFO: the name is ours, but a file found
        // there is not removed on the name alone.
        if std::fs::symlink_metadata(&path).is_ok_and(|m| m.file_type().is_fifo()) {
            let _ = std::fs::remove_file(&path);
        }
    }
}

/// The numbers of the nodes that may have left a FIFO: every node of the
/// spec, and every launched step of a CI task.
pub(crate) fn fifo_indices(nodes: usize, launched: &[String]) -> Vec<usize> {
    let steps = launched
        .iter()
        .filter_map(|node| super::ci_task::step_index(node));
    let mut all: Vec<usize> = (0..nodes).chain(steps).collect();
    all.sort_unstable();
    all.dedup();
    all
}

/// What the reader thread reported (`pump`) when the heartbeat did not get
/// to record it (a busy database made it skip): the `spool_failed` event is
/// written now, before the attempt is settled. Returns whether output was
/// lost, by either account.
pub(crate) fn account_for_reader(
    store: &WorkerStore,
    attempt: &AttemptId,
    beat: &SpoolBeat,
    pump: Option<String>,
) -> Result<bool> {
    match (&beat.failure, pump) {
        (Some(_), _) => Ok(true),
        (None, Some(why)) => {
            note_spool_failure(store, attempt, "write", &why)?;
            Ok(true)
        }
        (None, None) => Ok(false),
    }
}

/// The spool side of the supervisor's heartbeat.
#[derive(Debug, Default)]
pub(crate) struct SpoolBeat {
    /// Why the spool can no longer store the output, once it cannot.
    pub failure: Option<String>,
    /// The positions the worker database holds.
    synced: Option<(LogPosition, LogPosition)>,
    /// When the spool was last synced by [`Self::beat_every`].
    last: Option<std::time::Instant>,
}

/// The longest a small tail of output waits for its sync (and its stored
/// position) while a command runs. The cancel, lease and timeout checks keep
/// their own `poll_ms` pace; a tail of
/// [`MIN_RECORD_BYTES`](super::spool_plan::MIN_RECORD_BYTES) is synced at once
/// by the spool itself, and the node's end always syncs.
pub(crate) const SPOOL_SYNC_MAX_MS: u64 = 1000;

/// How often a running command's spool is synced: every five looks, at most
/// [`SPOOL_SYNC_MAX_MS`] apart, never more often than one look.
pub(crate) fn spool_sync_every(poll_ms: u64) -> std::time::Duration {
    std::time::Duration::from_millis(
        poll_ms
            .saturating_mul(5)
            .min(SPOOL_SYNC_MAX_MS)
            .max(poll_ms),
    )
}

impl SpoolBeat {
    /// [`Self::beat`] on the heartbeat of a running command: a failure the
    /// reader reported is recorded at once, the sync only once `every` passed
    /// since the last one.
    pub fn beat_every(
        &mut self,
        store: &WorkerStore,
        attempt: &AttemptId,
        spool: &AttemptSpool,
        pump_error: Option<String>,
        every: std::time::Duration,
    ) -> Result<()> {
        let now = std::time::Instant::now();
        if pump_error.is_none() && self.last.is_some_and(|t| now.duration_since(t) < every) {
            return Ok(());
        }
        // Only a beat that went through starts the wait: after a busy
        // database the next look tries again.
        self.beat(store, attempt, spool, pump_error)?;
        self.last = Some(now);
        Ok(())
    }

    /// One heartbeat: make what the spool holds durable and store its
    /// positions ([`sync_log_position_since`]); nothing is done when nothing
    /// was appended since the last one, and only a stream that moved is synced
    /// and stored. `pump_error` is what the thread feeding the
    /// spool reported. A spool failure is recorded here (the event, then
    /// `failure`) and is not an error of this call; a storage error is.
    pub fn beat(
        &mut self,
        store: &WorkerStore,
        attempt: &AttemptId,
        spool: &AttemptSpool,
        pump_error: Option<String>,
    ) -> Result<()> {
        if self.failure.is_some() {
            return Ok(());
        }
        let failed = match pump_error {
            Some(why) => Some(why),
            None => {
                let now: (LogPosition, LogPosition) = (
                    spool.writer(LogStream::Stdout).status().into(),
                    spool.writer(LogStream::Stderr).status().into(),
                );
                if self.synced == Some(now) {
                    return Ok(());
                }
                match sync_log_position_since(store, attempt, spool, self.synced) {
                    Ok(stored) => {
                        self.synced = Some(stored);
                        None
                    }
                    Err(OutcomeError::Storage(e)) => return Err(e.into()),
                    Err(e) => Some(e.to_string()),
                }
            }
        };
        if let Some(why) = failed {
            note_spool_failure(store, attempt, "write", &why)?;
            self.failure = Some(why);
        }
        Ok(())
    }
}

/// Move to `to` when the state machine allows it from where the attempt is;
/// leave it alone otherwise (already there, or past it).
fn move_to(store: &WorkerStore, attempt: &crate::ids::AttemptId, to: AttemptState) -> Result<()> {
    let Some(a) = store.get(attempt)? else {
        return Ok(());
    };
    if a.state == to || !a.state.can_transition(to) {
        return Ok(());
    }
    match store.transition(attempt, to, platform::wall_ms()) {
        Ok(_) | Err(StorageError::Transition(_)) | Err(StorageError::IllegalState { .. }) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Sets the flag when dropped: by the normal end of its scope or by a panic.
struct SetOnDrop<'a>(&'a AtomicBool);

impl Drop for SetOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// Sets the flag and wakes the thread when dropped: [`Control::run_admitted`]'s
/// watch learns at once that the runner is over, however it ended.
struct WakeOnDrop<'a>(&'a AtomicBool, &'a std::thread::Thread);

impl Drop for WakeOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
        self.1.unpark();
    }
}

pub(super) struct Control<'a> {
    pub(super) spec: &'a SuperviseSpec,
    store: &'a WorkerStore,
    traffic: Traffic,
    lease: LeaseClock,
    /// This boot: only a grant stamped in it is counted from its time.
    boot: Option<String>,
    started_ms: u64,
    spool: &'a AttemptSpool,
    /// The attempt's secret values and, once a command registered them, the
    /// values of `::add-mask::`.
    masker: Masker,
    /// What `::add-mask::` registered in the attempt's commands so far:
    /// masked in every later command too.
    pub(super) add_masks: Vec<Vec<u8>>,
    /// The run-time limit of the node being run, when it has its own.
    node_timeout_ms: Option<u64>,
    /// When the node being run began to wait for admission, and when its
    /// command started (monotonic).
    waiting_since_ms: Option<u64>,
    running_since_ms: Option<u64>,
    beat: SpoolBeat,
    /// The first failure of a thread feeding the spool.
    pump_error: Arc<Mutex<Option<String>>>,
    /// A file that gets a copy of the masked output of the node being run
    /// (the step log of a CI task); `None` for a command of `exec`.
    pub(super) tee: Option<std::fs::File>,
    /// Why task-traffic-controller's `finish` last refused to settle a node
    /// (for the `supervisor_unresolved` event).
    finish_error: Option<String>,
}

/// Notify only after a new grant was accepted by the clock. Diagnostics are
/// best effort: their storage failure cannot change the lease decision.
fn observe_lease(
    clock: &mut LeaseClock,
    now: u64,
    key: Option<crate::wire::LeaseKey>,
    granted: Option<u64>,
    db_expired: bool,
    note: impl FnOnce(crate::wire::LeaseKey) -> bool,
) -> LeaseStatus {
    let before = clock.applied_key();
    let status = clock.observe_granted(now, key, granted, db_expired);
    if matches!(status, LeaseStatus::Valid { .. }) && clock.applied_key() != before {
        if let Some(applied) = clock.applied_key() {
            let _ = note(applied);
        }
    }
    status
}

impl Control<'_> {
    /// One look at the cancel request, the lease and the timeouts.
    fn look(&mut self, stage: timeouts::Stage) -> Result<Option<StopReason>> {
        let policy = self.spec.timeout_policy().for_command(self.node_timeout_ms);
        self.look_under(policy, stage)
    }

    /// [`Self::look`] while no node is run or waits (a CI task between its
    /// steps): the lease is observed and renewed all the same, and only a
    /// cancel, its expiry or the deadline of the attempt is a reason to
    /// stop. A busy database is no reason and no error.
    /// How a CI task of this attempt divides the CPU with the others the
    /// worker runs: task-traffic-controller's budget, counted again at each
    /// step.
    pub(super) fn job_share(&self) -> super::ci_task::JobShare {
        super::ci_task::JobShare {
            store: self.store.clone(),
            attempt: self.spec.attempt_id.clone(),
            budget: self.traffic.cfg.budget,
            cores: task_traffic_controller::config::logical_cpus() as usize,
            max_active: self.spec.max_active_task,
        }
    }

    /// The weight a CI step given the CPU `share` asks for: a pattern of
    /// task-traffic-controller's configuration that matches the command
    /// keeps its fixed weight or its minimum ([`crate::worker::policy::shared_weight`]).
    pub(super) fn shared_weight(&self, argv: &[String], share: u32) -> u32 {
        let hint = self
            .traffic
            .cfg
            .hint_for(&task_traffic_controller::key::argv_string(argv));
        crate::worker::policy::shared_weight(share, hint.weight, hint.min_weight)
    }

    pub(super) fn look_between_nodes(&mut self) -> Result<Option<StopReason>> {
        let policy = self.spec.timeout_policy().between_commands();
        let stage = timeouts::Stage::Running {
            since_ms: platform::monotonic_ms(),
        };
        absorb_retryable(self.look_under(policy, stage))
    }

    fn look_under(
        &mut self,
        policy: timeouts::TimeoutPolicy,
        stage: timeouts::Stage,
    ) -> Result<Option<StopReason>> {
        let attempt = &self.spec.attempt_id;
        let Some(rec) = self.store.get(attempt)? else {
            return Err(SupervisorError::State(format!(
                "attempt {attempt} vanished"
            )));
        };
        let (key, granted, db_expired) =
            match self.store.lease_grant(attempt, self.boot.as_deref())? {
                Some((k, g, e)) => (Some(k), g, e),
                None => (None, None, false),
            };
        // Read after the database: the grant just read is not later than
        // `now`, and a slow read is not counted against it.
        let now = platform::monotonic_ms();
        let status = observe_lease(&mut self.lease, now, key, granted, db_expired, |applied| {
            // Like the identity diagnostic, this is not an authoritative
            // receipt or a condition for keeping the command alive.
            self.store
                .append_event(
                    Some(&rec.run_id),
                    Some(attempt),
                    "lease_renewal_observed",
                    &json!({ "key": applied }),
                    platform::wall_ms(),
                )
                .is_ok()
        });
        let expired = status == LeaseStatus::Expired;
        if expired && !db_expired {
            // Persist it: from now on a renewal is refused, and no new node
            // can be claimed.
            self.store.expire_lease(
                attempt,
                platform::wall_ms(),
                crate::storage::LeaseEnd::Expired,
            )?;
        }
        let timeout = timeouts::fired(&policy, self.started_ms, stage, now);
        Ok(pick_reason(
            rec.cancel_requested_at_ms.is_some() || rec.retired,
            expired,
            timeout,
        ))
    }

    pub(super) fn begin_stop(&self, reason: StopReason) -> Result<()> {
        let attempt = &self.spec.attempt_id;
        if reason == StopReason::Cancel {
            // The cancel was persisted by whoever asked; now the attempt shows
            // that it is being stopped.
            move_to(self.store, attempt, AttemptState::Cancelling)?;
        }
        if let Some(a) = self.store.get(attempt)? {
            self.store.append_event(
                Some(&a.run_id),
                Some(attempt),
                "supervisor_stop",
                &json!({ "reason": format!("{reason:?}") }),
                platform::wall_ms(),
            )?;
        }
        Ok(())
    }

    pub(super) fn run_node(&mut self, index: usize, node: &NodeSpec) -> Result<NodeEnd> {
        self.run_node_with_ci_history(index, node, None)
    }

    pub(super) fn run_node_with_ci_history(
        &mut self,
        index: usize,
        node: &NodeSpec,
        history: Option<&crate::ids::Digest>,
    ) -> Result<NodeEnd> {
        (self.waiting_since_ms, self.running_since_ms) = (None, None);
        let mut end = self.run_node_once(index, node, history)?;
        end.times = node_times(
            self.waiting_since_ms,
            self.running_since_ms,
            platform::monotonic_ms(),
        );
        Ok(end)
    }

    fn run_node_once(
        &mut self,
        index: usize,
        node: &NodeSpec,
        history: Option<&crate::ids::Digest>,
    ) -> Result<NodeEnd> {
        let spec = self.spec;
        self.node_timeout_ms = node.timeout_ms;
        let attempt = spec.attempt_id.clone();
        let id = command_id(&attempt, index);
        // The pipe the command's output comes through. Without it nothing is
        // registered or started.
        let pipe = match Pipe::open(&Pipe::path_for(&spec.spool_dir(), &attempt, index)) {
            Ok(p) => p,
            Err(e) => {
                let why = format!("the output pipe of node {}: {e}", node.node_id);
                note_spool_failure(self.store, &attempt, "pipe", &why)?;
                self.beat.failure = Some(why);
                return Ok(NodeEnd {
                    reason: Some(StopReason::SpoolFailed),
                    exit: None,
                    unconfirmed: false,
                    identity_unknown: false,
                    times: NodeTimes::default(),
                });
            }
        };
        let opts = Opts {
            label: None,
            parent: None,
            weight: node.weight,
            front: false,
            key: match history.zip(
                spec.artifacts
                    .as_ref()
                    .map(|a| &a.profile_fingerprint)
                    .or(spec.profile_fingerprint.as_ref()),
            ) {
                Some((step, profile)) => Some(crate::ci::timing::profile_key(step, profile)),
                None => profile_history_key(
                    &self.traffic.ctx,
                    &node.cwd,
                    &node.argv,
                    spec.profile_fingerprint.as_ref(),
                )?,
            },
            argv: node.argv.clone(),
            cwd: node.cwd.clone(),
            // (a workspace with a repository of its own keeps the clone's
            // history)
            key_repo: crate::workspace::history_repo(&node.cwd),
            env: Some(node.env.clone()),
            stdout_log: Some(pipe.path().to_path_buf()),
        };
        let limits = self.traffic.cfg.limits();
        let command = CommandSpec {
            command_id: id.clone(),
            spec_digest: spec_digest(node),
            opts: opts.clone(),
            attempt: Some(json!({
                "attempt_id": attempt,
                "node_id": node.node_id,
            })),
            services: vec![],
        };
        // Registration and admission. Nothing has been started yet, so any
        // stop reason just withdraws the registration. Waiting counts from
        // here: registering is part of the wait.
        let waiting_since = platform::monotonic_ms();
        self.waiting_since_ms = Some(waiting_since);
        let stage = timeouts::Stage::Waiting {
            since_ms: waiting_since,
        };
        let guard = match self.admit(&command, limits, stage)? {
            Admission::AlreadyTerminal(reason) => {
                // The id already ended: nothing may run for it again, and
                // it never waited here. A stop seen while `register` was in
                // flight was already recorded, so it is the reason.
                self.waiting_since_ms = None;
                return Ok(NodeEnd {
                    reason,
                    exit: None,
                    unconfirmed: false,
                    identity_unknown: false,
                    times: NodeTimes::default(),
                });
            }
            Admission::Stopped(guard, reason) => return self.release(guard, reason),
            Admission::Admitted(guard) => guard,
        };

        // The launch intent. The last look comes first so that an expired
        // lease or a cancel seen now never starts anything; the claim itself
        // is refused by the database in the same cases.
        let stage = timeouts::Stage::Waiting {
            since_ms: waiting_since,
        };
        if let Some(reason) = self.look(stage)? {
            return self.withdraw(guard, reason);
        }
        match self
            .store
            .claim_launch(&attempt, &node.node_id, platform::wall_ms())
        {
            Ok(LaunchClaim::Granted) => {}
            Ok(LaunchClaim::AlreadyClaimed { .. }) => {
                return Err(SupervisorError::State(format!(
                    "node {} was already claimed: it is never started twice",
                    node.node_id
                )))
            }
            Err(StorageError::IllegalState { .. }) | Err(StorageError::Retired(_)) => {
                // Refused: a cancel, a retire or a lease expiry got in first.
                return match self.look(stage)? {
                    Some(reason) => self.withdraw(guard, reason),
                    None => Err(SupervisorError::State(
                        "the launch was refused for an unknown reason".into(),
                    )),
                };
            }
            Err(e) => return Err(e.into()),
        }
        self.run_piped(guard, &opts, node, &id, limits, &pipe)
    }

    /// Register `command` with task-traffic-controller and wait for its
    /// admission. The calls to task-traffic-controller run on their own
    /// thread, one after another as before; this thread goes on looking at
    /// the cancel request, the lease and the timeouts every `poll_ms`, so a
    /// slow registration or admission round never delays noticing a renewal
    /// or an expiry. A stop reason seen meanwhile lets the call in flight
    /// end, and nothing is admitted after it.
    fn admit(
        &mut self,
        command: &CommandSpec,
        limits: task_traffic_controller::admit::Limits,
        stage: timeouts::Stage,
    ) -> Result<Admission> {
        let (ctx, cfg) = (self.traffic.ctx.clone(), self.traffic.cfg.clone());
        let poll = Duration::from_millis(self.spec.poll_ms);
        let stop = AtomicBool::new(false);
        let (tx, rx) = std::sync::mpsc::channel::<AdmitStep>();
        let attempt = self.spec.attempt_id.clone();
        std::thread::scope(|s| {
            let stop = &stop;
            let handle =
                s.spawn(move || admission_rounds(&ctx, &cfg, command, limits, poll, stop, &tx));
            let mut registered = false;
            let mut seen: Result<Option<StopReason>> = Ok(None);
            loop {
                match rx.recv_timeout(poll) {
                    Ok(AdmitStep::Registered) => registered = true,
                    // The thread has its result (or is gone): stop looking.
                    Ok(AdmitStep::Done) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        break
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                }
                if registered {
                    // Shown once, as soon as it is known.
                    registered = false;
                    if let Err(e) = self.store.mark_receipt(
                        &attempt,
                        Receipt::CommandRegistered,
                        platform::wall_ms(),
                    ) {
                        seen = Err(e.into());
                        break;
                    }
                }
                match absorb_retryable(self.look(stage)) {
                    Ok(None) => {}
                    other => {
                        seen = other;
                        break;
                    }
                }
            }
            stop.store(true, Ordering::SeqCst);
            // The stop is shown at once, not after the call in flight.
            if let Ok(Some(r)) = seen {
                if let Err(e) = self.begin_stop(r) {
                    seen = Err(e);
                }
            }
            let ended = handle
                .join()
                .map_err(|_| SupervisorError::State("the admission thread panicked".into()))?;
            // A registration that ended before this thread saw its step. A
            // failure to mark it does not keep a stop from being released.
            if let Ok(AdmitEnd::Admitted(_) | AdmitEnd::Withdrawn(_)) = &ended {
                while let Ok(step) = rx.try_recv() {
                    if !matches!(step, AdmitStep::Registered) {
                        continue;
                    }
                    if let Err(e) = self.store.mark_receipt(
                        &attempt,
                        Receipt::CommandRegistered,
                        platform::wall_ms(),
                    ) {
                        if matches!(seen, Ok(None)) {
                            seen = Err(e.into());
                        }
                    }
                }
            }
            let ended = ended.map_err(SupervisorError::traffic)?;
            let reason = seen?;
            Ok(match (ended, reason) {
                // A stop already recorded is the node's reason too.
                (AdmitEnd::AlreadyTerminal, r) => Admission::AlreadyTerminal(r),
                (AdmitEnd::Admitted(g) | AdmitEnd::Withdrawn(g), Some(r)) => {
                    Admission::Stopped(g, r)
                }
                (AdmitEnd::Admitted(g), None) => Admission::Admitted(g),
                (AdmitEnd::Withdrawn(_), None) => {
                    return Err(SupervisorError::State(
                        "admission was given up without a reason".into(),
                    ))
                }
            })
        })
    }

    /// Run the admitted command with its output pumped into the spool, and
    /// leave the spool's positions stored when it is over.
    fn run_piped(
        &mut self,
        guard: managed::OwnerGuard,
        opts: &Opts,
        node: &NodeSpec,
        id: &str,
        limits: task_traffic_controller::admit::Limits,
        pipe: &Pipe,
    ) -> Result<NodeEnd> {
        let out = self.spool.writer(LogStream::Stdout);
        let error = Arc::clone(&self.pump_error);
        let done = AtomicBool::new(false);
        // The copy of the output of this node, when one was asked for.
        let tee = self.tee.take();
        let end = std::thread::scope(|s| {
            let mask = OutputMask::new(self.masker.stream(), &self.add_masks);
            let feeder = s.spawn(|| pump(pipe, out, mask, &done, &error, tee.as_ref()));
            // The command is over (or given up on) when this is dropped, also
            // by a panic on the way: what it wrote is read to the end, within
            // a bound, and the reader never waits for a supervisor that is gone.
            let over = SetOnDrop(&done);
            let end = self.run_admitted(guard, opts, node, id, limits);
            drop(over);
            match feeder.join() {
                Ok(registered) => {
                    if registered != self.add_masks {
                        self.masker = Masker::new(
                            self.spec
                                .mask
                                .0
                                .iter()
                                .chain(&self.spec.mask_only.0)
                                .map(|v| v.clone().into_bytes())
                                .chain(registered.iter().cloned()),
                        );
                        self.add_masks = registered;
                    }
                }
                Err(_) => {
                    error
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get_or_insert_with(|| "the output reader panicked".into());
                }
            }
            end
        });
        let mut end = end?;
        match self.heartbeat() {
            // The final positions are stored again when the attempt is settled.
            Err(SupervisorError::Storage(e)) if e.is_retryable() => {}
            other => other?,
        }
        // Output was lost: whatever the command did, nothing follows it and
        // it is not a success. The reader's own report is looked at here, not
        // only what the heartbeat made of it: that one may have been skipped
        // (a busy database), and its event is then written before settling.
        let lost = self.beat.failure.is_some() || self.pump_failure().is_some();
        end.reason = after_output(end.reason, lost);
        Ok(end)
    }

    /// What the thread feeding the spool reported, if anything.
    fn pump_failure(&self) -> Option<String> {
        self.pump_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn heartbeat(&mut self) -> Result<()> {
        let pump_error = self.pump_failure();
        self.beat
            .beat(self.store, &self.spec.attempt_id, self.spool, pump_error)
    }

    /// Stop before anything was started: release the registration.
    fn withdraw(&self, guard: managed::OwnerGuard, reason: StopReason) -> Result<NodeEnd> {
        self.begin_stop(reason)?;
        self.release(guard, reason)
    }

    /// [`Self::withdraw`] once the stop has been shown.
    fn release(&self, guard: managed::OwnerGuard, reason: StopReason) -> Result<NodeEnd> {
        managed::finish(&self.traffic.ctx, guard, TerminalKind::Cancelled)
            .map_err(SupervisorError::traffic)?;
        Ok(NodeEnd {
            reason: Some(reason),
            exit: None,
            unconfirmed: false,
            identity_unknown: false,
            times: NodeTimes::default(),
        })
    }

    fn run_admitted(
        &mut self,
        guard: managed::OwnerGuard,
        opts: &Opts,
        node: &NodeSpec,
        id: &str,
        limits: task_traffic_controller::admit::Limits,
    ) -> Result<NodeEnd> {
        // Keep the actual registered key and weight, rather than deriving a
        // second identity after project execution may have changed its files.
        // An unreadable snapshot loses this sample, never invents one.
        let measurement_entry =
            task_traffic_controller::ledger::Ledger::load(&self.traffic.ctx.paths.ledger_file())
                .ok()
                .and_then(|ledger| ledger.entries.into_iter().find(|entry| entry.id == id));
        let run_since = platform::monotonic_ms();
        self.running_since_ms = Some(run_since);
        let ctx = self.traffic.ctx.clone();
        let mut watch = Watch {
            progress: Some(super::progress::ProgressWatch::new(
                self.spec
                    .stall_window_ms
                    .unwrap_or(super::stall::STALL_WINDOW_MS),
                self.store,
                &self.spec.attempt_id,
            )),
            ..Watch::default()
        };
        // What the command leaves under its group number once its leader has
        // ended is signalled only with evidence that a member is its own.
        let members = ManagedMembers::new(&ctx, id);
        let os = System(&members);
        // The runner wakes this thread when the command is over, so the end
        // is seen at once rather than after the rest of a poll.
        let watcher = std::thread::current();
        let over = AtomicBool::new(false);
        let ran = std::thread::scope(|s| {
            let handle = s.spawn(|| {
                // Also when the runner panics: the watch then ends and the
                // join reports it, instead of watching on for ever.
                let _over = WakeOnDrop(&over, &watcher);
                managed::run_command(&ctx, &guard, opts, limits)
            });
            while !over.load(Ordering::SeqCst) {
                if let Err(e) = self.tick(&ctx, id, node, run_since, &mut watch) {
                    if !matches!(&e, SupervisorError::Storage(se) if se.is_retryable()) {
                        // Supervision is lost: stop the command rather than
                        // leave it running unwatched.
                        watch.reason.get_or_insert(StopReason::LeaseExpired);
                        watch.fatal.get_or_insert(e);
                    }
                }
                if let (Some(_), Some(t), false) = (watch.reason, &watch.target, watch.stopped) {
                    let (pid, result) = (t.pid, stop_confirmed_on(&os, t, self.spec));
                    if watch.after_stop(result) {
                        // Nothing was signalled; the stop is tried again on
                        // the next look. Said once in the event log.
                        watch.deferred_noted = self.note_identity_unknown(&node.node_id, pid);
                    }
                }
                let poll = Duration::from_millis(self.spec.poll_ms);
                // Until a look has found the child, its spawn is news (once
                // found, a failure to record it is retried at the poll).
                let spawning = !watch.recorded && watch.target.is_none();
                let step = if spawning { SPAWN_LOOK } else { poll };
                pause_watching(poll, step, || {
                    over.load(Ordering::SeqCst) || (spawning && sidecar_child(&ctx, id).is_some())
                });
            }
            handle.join()
        });
        let ran = ran.map_err(|_| SupervisorError::State("the command runner panicked".into()))?;
        // The node is over: a stall it was in is over too. Best effort, like
        // every record of progress: it never changes how the node ends.
        if let Some(progress) = watch.progress.take() {
            progress.end(self.store, &self.spec.attempt_id);
        }
        let exit = ran.as_ref().ok().and_then(|r| exit_of(r.outcome.exit));
        // The leader has been reaped (even when it ended before its identity
        // could be read); whatever it left in its group is stopped too before
        // anything is recorded. The group is found from the sidecar's pid and
        // pgid. The leader is judged by what was read of it while it ran,
        // never by a new read: its PID may be another process's by now.
        let seen = watch.target.take();
        let leftover = sidecar_child(&ctx, id)
            .or_else(|| seen.as_ref().map(|t| (t.pid, t.pgid)))
            .map(|(pid, pgid)| StopTarget {
                pid,
                pgid,
                leader: reaped_leader(seen.as_ref(), pid),
            });
        if let (Some(t), false, false) = (&leftover, watch.recorded, watch.noted) {
            // The command ended before the watch saw it at all.
            self.note_not_recorded(&node.node_id, t.pid)?;
        }
        if let Some(t) = &leftover {
            let result = stop_confirmed_on(&os, t, self.spec);
            if watch.after_leftover_stop(result) && !watch.deferred_noted {
                self.note_identity_unknown(&node.node_id, t.pid);
            }
        }
        let (reason, unconfirmed) = (watch.reason, watch.unconfirmed);
        if let Some(e) = watch.fatal {
            // The entry is left for the reaper; the supervisor reports the fault.
            return Err(e);
        }
        if unconfirmed {
            // Do not release the budget or record a stop: the entry stays for
            // the reaper and the attempt stays unresolved.
            return Ok(NodeEnd {
                reason,
                exit,
                unconfirmed: true,
                identity_unknown: watch.identity_unknown,
                times: NodeTimes::default(),
            });
        }
        let kind = match (reason, exit) {
            (Some(StopReason::Cancel), _) => TerminalKind::Cancelled,
            (_, Some(Exit::Code(code))) => TerminalKind::Exited { code },
            (_, Some(Exit::Signal(signal))) => TerminalKind::Signaled { signal },
            (_, None) => TerminalKind::SpawnFailed,
        };
        let finished = managed::finish(&self.traffic.ctx, guard, kind);
        if let Err(e) = &finished {
            self.finish_error = Some(e.to_string());
        }
        let confirmed = finished.is_ok();
        if confirmed && reason.is_none() && exit == Some(Exit::Code(0)) {
            if let Ok(ran) = &ran {
                if !ran.outcome.tracker_unknown && !ran.outcome.descendants_left {
                    if let Some(index) = self
                        .spec
                        .nodes
                        .iter()
                        .position(|n| n.node_id == node.node_id)
                    {
                        // Telemetry is best effort and cannot change execution settlement.
                        let _ = crate::setup::observation::record_node(
                            self.spec,
                            index,
                            ran.outcome.wall_secs,
                        );
                    }
                }
            }
        }
        if confirmed && reason.is_none() {
            if let (Some(entry), Ok(ran)) = (measurement_entry, &ran) {
                if !ran.outcome.tracker_unknown && !ran.outcome.descendants_left {
                    let mut record = task_traffic_controller::history::Record {
                        key: entry.key,
                        repo: entry.repo,
                        subdir: entry.subdir,
                        argv: entry.argv,
                        key_argv: opts
                            .key
                            .as_deref()
                            .filter(|key| key.starts_with(crate::ci::timing::STEP_PREFIX))
                            .unwrap_or_default()
                            .to_owned(),
                        started_at: ran.started_at,
                        wall_secs: ran.outcome.wall_secs,
                        cpu_secs: ran.outcome.cpu_secs,
                        max_rss_bytes: ran.outcome.max_rss_bytes,
                        exit_code: ran.outcome.exit.code(),
                        weight_used: entry.weight,
                        contended: ran.contended,
                        measurement_id: None,
                        extra: Default::default(),
                    };
                    if let Some(profile) = self
                        .spec
                        .ci
                        .as_ref()
                        .and_then(|ci| ci.forecast_profile.as_ref())
                    {
                        record
                            .extra
                            .insert(crate::ci::timing::FORECAST_PROFILE.into(), json!(profile));
                    }
                    // The command id fences replay. A crash between durable
                    // finish and this append can lose one sample; recovery
                    // never executes or appends a second one for this id.
                    if managed::record_measurement(&self.traffic.ctx, id, &record).is_err() {
                        eprintln!(
                            "supervise: runtime history write failed; computation result retained"
                        );
                    }
                }
            }
        }

        Ok(NodeEnd {
            reason,
            exit,
            unconfirmed: !confirmed,
            identity_unknown: false,
            times: NodeTimes::default(),
        })
    }

    /// One look while the command runs: record the child once it exists,
    /// then check whether to stop it.
    fn tick(
        &mut self,
        ctx: &Context,
        id: &str,
        node: &NodeSpec,
        run_since: u64,
        w: &mut Watch,
    ) -> Result<()> {
        if !w.recorded {
            // Looked up again until the identity is recorded: it may become
            // readable on a later look.
            w.target = refreshed(w.target.take(), child_target(ctx, id));
        }
        if let (Some(t), false) = (&w.target, w.recorded) {
            if self.record_child(&node.node_id, t)? {
                w.recorded = true;
            } else if !w.noted {
                self.note_not_recorded(&node.node_id, t.pid)?;
                w.noted = true;
            }
        }
        if w.reason.is_none() {
            let stage = timeouts::Stage::Running {
                since_ms: run_since,
            };
            w.reason = self.look(stage)?;
            if let Some(r) = w.reason {
                self.begin_stop(r)?;
            }
        }
        // After the look: a database too busy for the positions must not
        // keep a cancel or an expired lease from being seen. The spool is
        // synced on a slower pace than the look (see `spool_sync_every`).
        let (pump_error, every) = (self.pump_failure(), spool_sync_every(self.spec.poll_ms));
        self.beat.beat_every(
            self.store,
            &self.spec.attempt_id,
            self.spool,
            pump_error,
            every,
        )?;
        if w.reason.is_none() && self.beat.failure.is_some() {
            // The output can no longer be stored: the command is stopped
            // rather than left to run with its output lost.
            w.reason = Some(StopReason::SpoolFailed);
            self.begin_stop(StopReason::SpoolFailed)?;
        }
        if w.reason.is_none() {
            self.watch_progress(ctx, id, w);
        }
        Ok(())
    }

    /// Whether the command still makes progress: only said, in the event
    /// journal, when that changes. A record that fails is tried again at
    /// the next look; it never stops the command.
    fn watch_progress(&self, ctx: &Context, id: &str, w: &mut Watch) {
        let pid = w.target.as_ref().map(|t| t.pid);
        let output = [LogStream::Stdout, LogStream::Stderr]
            .into_iter()
            .map(|stream| {
                let s = self.spool.writer(stream).status();
                s.end.saturating_add(s.dropped)
            })
            .fold(0u64, u64::saturating_add);
        if let Some(p) = w.progress.as_mut() {
            p.look(ctx, id, pid, output, self.store, &self.spec.attempt_id);
        }
    }

    /// Persist the child's identity (boot ID, PID, start identity) and show
    /// the attempt as running. False when there is no identity to persist
    /// (see [`Self::note_not_recorded`]).
    fn record_child(&self, node: &NodeId, t: &StopTarget) -> Result<bool> {
        let attempt = &self.spec.attempt_id;
        let boot = platform::boot_id()
            .and_then(|b| WorkerBootId::parse(&b).ok())
            .ok_or_else(|| SupervisorError::State("the boot id is not readable".into()))?;
        let Leader::Known(start) = t.leader.clone() else {
            return Ok(false);
        };
        // One commit: the identity, `Active` (when the state machine allows
        // it) and the `running` receipt.
        self.store.record_running(
            attempt,
            node,
            &ProcessIdentity {
                boot_id: boot,
                pid: t.pid,
                start_identity: start,
            },
            platform::wall_ms(),
        )?;
        Ok(true)
    }

    /// Say in the event log why no identity was recorded, so the launch is
    /// not a mystery later: the command ended before it could be read, or it
    /// was running but its start identity could not be read.
    fn note_not_recorded(&self, node: &NodeId, pid: u32) -> Result<()> {
        let attempt = &self.spec.attempt_id;
        let why = match platform::process_start_identity(pid) {
            StartIdentity::NoProcess | StartIdentity::Zombie(_) => {
                "the command ended before its identity could be read"
            }
            StartIdentity::Identity(_) | StartIdentity::Unknown => {
                "the start identity of the command could not be read"
            }
        };
        if let Some(a) = self.store.get(attempt)? {
            self.store.append_event(
                Some(&a.run_id),
                Some(attempt),
                "supervisor_identity_not_recorded",
                &json!({ "node": node, "pid": pid, "reason": why }),
                platform::wall_ms(),
            )?;
        }
        Ok(())
    }

    /// Say in the event log that a stop sent no signal because the identity
    /// of the command's process could not be read. True when it was written.
    fn note_identity_unknown(&self, node: &NodeId, pid: u32) -> bool {
        let attempt = &self.spec.attempt_id;
        let Ok(Some(a)) = self.store.get(attempt) else {
            return false;
        };
        self.store
            .append_event(
                Some(&a.run_id),
                Some(attempt),
                "supervisor_stop_identity_unknown",
                &json!({
                    "node": node,
                    "pid": pid,
                    "reason": "the identity of the command's process could not be read; \
                               nothing was signalled, the stop is tried again later",
                }),
                platform::wall_ms(),
            )
            .is_ok()
    }
}

/// What the watch loop has learned about a running command.
#[derive(Default)]
struct Watch {
    target: Option<StopTarget>,
    /// Whether the command still makes progress (spec 12, stalled commands).
    progress: Option<super::progress::ProgressWatch>,
    recorded: bool,
    /// The event for a missing identity was written.
    noted: bool,
    reason: Option<StopReason>,
    stopped: bool,
    unconfirmed: bool,
    /// The last stop sent nothing because the identity could not be read.
    identity_unknown: bool,
    /// The event for that was written.
    deferred_noted: bool,
    fatal: Option<SupervisorError>,
}

impl Watch {
    /// Take in the result of a stop tried while the command runs. A stop
    /// that could not tell whose the group is has done nothing: it is not
    /// marked as done, so the next look tries it again. True when that
    /// is to be said in the event log (once).
    fn after_stop(&mut self, result: StopResult) -> bool {
        match result {
            StopResult::Confirmed => self.stopped = true,
            StopResult::Unconfirmed => {
                self.stopped = true;
                self.unconfirmed = true;
            }
            StopResult::IdentityUnknown => return !self.deferred_noted,
        }
        false
    }

    /// Take in the result of the stop of what the reaped command left. There
    /// is no later look here: an unknown identity leaves the attempt
    /// unresolved, and the next `supervise` (recovery) tries again. True
    /// when the identity was the reason.
    fn after_leftover_stop(&mut self, result: StopResult) -> bool {
        match result {
            StopResult::Confirmed => false,
            StopResult::Unconfirmed => {
                self.unconfirmed = true;
                false
            }
            StopResult::IdentityUnknown => {
                self.unconfirmed = true;
                self.identity_unknown = true;
                true
            }
        }
    }
}

/// The watch's target after another look. A leader already seen to have
/// ended, or whose identity is known, is kept: whatever has its PID at a
/// later look may be another process, and must not become the target.
fn refreshed(old: Option<StopTarget>, new: Option<StopTarget>) -> Option<StopTarget> {
    match (old, new) {
        (Some(old), Some(new)) if old.pid == new.pid && old.leader != Leader::Unread => Some(old),
        (old, new) => new.or(old),
    }
}

/// What is known of a command's leader once it has been reaped: the identity
/// read while it ran (`seen`, when it is of the same PID), else only that it
/// ended. Never a new read of the PID.
fn reaped_leader(seen: Option<&StopTarget>, pid: u32) -> Leader {
    match seen {
        Some(StopTarget {
            pid: p,
            leader: Leader::Known(start),
            ..
        }) if *p == pid => Leader::Known(start.clone()),
        _ => Leader::Ended,
    }
}

/// The pid and process group of the registered command `id`'s child, once
/// task-traffic-controller has recorded it (the group defaults to the pid:
/// the child leads its own).
pub(crate) fn sidecar_child(ctx: &Context, id: &str) -> Option<(u32, i32)> {
    let Loaded::Ok(sidecar) = managed::load_sidecar(ctx, id) else {
        return None;
    };
    let child = sidecar.child?;
    Some((child.pid, child.pgid.unwrap_or(child.pid as i32)))
}

/// The child of the registered command `id` as a stop target, with what a
/// read of its PID says about it now: its identity, that it has ended, or
/// that it could not be read (and then nothing of it is signalled until a
/// later look can read it).
///
/// The command is a child of this process, and is reaped by the thread that
/// runs it. A read after that may find another process with the PID, so an
/// identity is taken only from a process whose parent (from the same read)
/// is this process ([`Leader::from_read`]).
/// How often, until the command's identity is recorded, the sidecar is
/// read for it between two looks: the attempt is shown active this soon
/// after the spawn, not up to a whole poll later.
const SPAWN_LOOK: Duration = Duration::from_millis(10);

/// Wait up to `poll` for the next look, or less once `news` holds (the
/// command ended, or its identity can now be recorded). `news` is asked
/// every `step`, and whenever the thread is unparked (the runner does that
/// when the command is over).
fn pause_watching(poll: Duration, step: Duration, news: impl Fn() -> bool) {
    let until = std::time::Instant::now() + poll;
    loop {
        let left = until.saturating_duration_since(std::time::Instant::now());
        if left.is_zero() || news() {
            return;
        }
        std::thread::park_timeout(left.min(step));
    }
}

fn child_target(ctx: &Context, id: &str) -> Option<StopTarget> {
    let (pid, pgid) = sidecar_child(ctx, id)?;
    Some(StopTarget {
        pid,
        pgid,
        leader: Leader::from_read(&platform::read_process(pid), std::process::id()),
    })
}

/// Supervise the attempt in `spec` from its start. An attempt that already
/// has a launch intent is never started again: it goes to
/// [`super::recover::recover`].
/// What [`Control::admit`] came to.
enum Admission {
    /// With the stop reason recorded meanwhile, if one was.
    AlreadyTerminal(Option<StopReason>),
    Admitted(managed::OwnerGuard),
    /// A stop reason was seen before the command was admitted (or in the
    /// same round): the registration is to be withdrawn.
    Stopped(managed::OwnerGuard, StopReason),
}

/// What the admission thread tells the supervisor's thread.
enum AdmitStep {
    Registered,
    Done,
}

enum AdmitEnd {
    AlreadyTerminal,
    Admitted(managed::OwnerGuard),
    /// `stop` was set before admission.
    Withdrawn(managed::OwnerGuard),
}

/// The task-traffic-controller side of [`Control::admit`]: register, then
/// try to be admitted every `poll` until admitted or `stop` is set.
fn admission_rounds(
    ctx: &Context,
    cfg: &Config,
    command: &CommandSpec,
    limits: task_traffic_controller::admit::Limits,
    poll: Duration,
    stop: &AtomicBool,
    tx: &std::sync::mpsc::Sender<AdmitStep>,
) -> std::result::Result<AdmitEnd, task_traffic_controller::error::Error> {
    let ended = (|| {
        let guard = match managed::register(ctx, cfg, command)? {
            Registration::Registered(_, guard) => guard,
            Registration::AlreadyTerminal(_) => return Ok(AdmitEnd::AlreadyTerminal),
        };
        let _ = tx.send(AdmitStep::Registered);
        let since = platform::monotonic_ms();
        loop {
            if stop.load(Ordering::SeqCst) {
                return Ok(AdmitEnd::Withdrawn(guard));
            }
            let waited = platform::monotonic_ms().saturating_sub(since) as f64 / 1000.0;
            match managed::try_admit_lean(ctx, limits, &command.command_id, waited, None)? {
                TryAdmit::Admitted => return Ok(AdmitEnd::Admitted(guard)),
                TryAdmit::Wait(_) | TryAdmit::LockBusy => std::thread::sleep(poll),
            }
        }
    })();
    let _ = tx.send(AdmitStep::Done);
    ended
}

/// Record what came of the idle-sleep inhibition.
fn record_inhibit(
    store: &WorkerStore,
    run_id: &crate::ids::RunId,
    attempt: &AttemptId,
    status: &str,
) -> Result<()> {
    store.append_event(
        Some(run_id),
        Some(attempt),
        "sleep_inhibit",
        &json!({ "status": status }),
        platform::wall_ms(),
    )?;
    Ok(())
}

pub fn run(spec: &SuperviseSpec) -> Result<Report> {
    run_using(spec, &super::ci_task::run_task)
}

/// [`run`]; `core` is what runs a CI task and asks for its steps (a test
/// gives one that takes its time between them).
pub(crate) fn run_using(spec: &SuperviseSpec, core: super::ci_task::Core<'_>) -> Result<Report> {
    spec.validate()?;
    let store = WorkerStore::open(&spec.state_dir, &spec.worker_id)?;
    let attempt = &spec.attempt_id;
    let Some(rec) = store.get(attempt)? else {
        return Err(SupervisorError::State(format!(
            "attempt {attempt} is unknown"
        )));
    };
    if let Some(t) = rec.termination {
        // Fixed already; a crash may have kept its result from being stored.
        complete_terminal(spec, &store, t)?;
        return Ok(Report {
            termination: Some(t),
            finalized_here: false,
            unresolved: None,
            identity_unknown: false,
            sleep_inhibit: "not needed".into(),
        });
    }
    if rec.state != AttemptState::Ready || !store.launches(attempt)?.is_empty() {
        return super::recover::recover(spec, &store);
    }

    // The helper needs its settle time to count as held. It is started now
    // and waited for just before the first command is launched, so the
    // setup below runs meanwhile and sleep is still inhibited before any
    // command runs.
    let inhibiting = spec
        .inhibit_sleep
        .then(|| std::thread::spawn(|| platform::inhibit::acquire("belt", "running a command")));
    let settle_inhibit = |inhibiting: Option<std::thread::JoinHandle<Inhibit>>| match inhibiting {
        None => (None, "disabled".to_string()),
        Some(handle) => match handle.join() {
            Ok(Inhibit::Held(g)) => {
                let how = format!("held via {}", g.via());
                (Some(g), how)
            }
            Ok(Inhibit::Unavailable(why)) => (None, format!("unavailable: {why}")),
            Err(_) => (
                None,
                "unavailable: the helper's thread panicked".to_string(),
            ),
        },
    };

    let masker = spec.mask.masker_with(&spec.mask_only);
    // A warning may quote what a tool printed: it is masked whole and cut
    // after, so no part of a secret is left at the cut. The position is the
    // key: two warnings that read the same once masked are both kept, and a
    // second start of this supervisor adds none.
    let warnings: Vec<_> = warning_texts(
        &spec.workspace_warnings,
        MAX_WARNINGS,
        MAX_WARNING_BYTES,
        |w| String::from_utf8_lossy(&masker.mask(w.as_bytes())).into_owned(),
    )
    .into_iter()
    .enumerate()
    .map(|(i, m)| {
        (
            i.to_string(),
            json!({ "index": i.to_string(), "message": m }),
        )
    })
    .collect();
    store.append_events_unseen(
        Some(&rec.run_id),
        attempt,
        "workspace_warning",
        "index",
        &warnings,
        platform::wall_ms(),
    )?;

    let root = spec.spool_dir();
    let spool = match open_spool(spec, &store)? {
        Ok(Spool::Open(s)) => s,
        other => {
            // Nothing is started without a place for its output. A spool
            // that is closed already was closed by a supervisor that died
            // while settling this attempt before any command (a cancel
            // before the start): the attempt is settled through it, which
            // is no spool failure. Any other spool is settled without.
            let reason =
                (rec.cancel_requested_at_ms.is_some() || rec.retired).then_some(StopReason::Cancel);
            if reason.is_some() {
                move_to(&store, attempt, AttemptState::Cancelling)?;
            }
            let (_guard, sleep_inhibit) = settle_inhibit(inhibiting);
            record_inhibit(&store, &rec.run_id, attempt, &sleep_inhibit)?;
            let term = termination(reason, None);
            let (termination, finalized_here) = match other {
                Ok(closed) => settle(&store, &root, attempt, closed.end(), term)?,
                Err(e) => {
                    settle_without_spool(&store, &root, attempt, "open", &e.to_string(), term)?
                }
            };
            return Ok(Report {
                termination: Some(termination),
                finalized_here,
                unresolved: None,
                identity_unknown: false,
                sleep_inhibit,
            });
        }
    };

    let now = platform::monotonic_ms();
    let applied = store.lease(attempt)?.map(|(k, _)| k);
    let mut ctl = Control {
        spec,
        store: &store,
        traffic: Traffic::open(spec)?,
        lease: LeaseClock::start_seeded(now, spec.lease_ms, spec.poll_ms, applied, spec.lease_seed),
        boot: platform::boot_id(),
        started_ms: now,
        spool: &spool,
        masker: masker.clone(),
        add_masks: Vec::new(),
        node_timeout_ms: None,
        waiting_since_ms: None,
        running_since_ms: None,
        beat: SpoolBeat::default(),
        pump_error: Arc::default(),
        tee: None,
        finish_error: None,
    };
    let mut end = NodeEnd {
        reason: None,
        exit: Some(Exit::Code(0)),
        unconfirmed: false,
        identity_unknown: false,
        times: NodeTimes::default(),
    };
    let mut last_node = String::new();
    // No command was started yet: the inhibition must be held by now.
    let (_guard, sleep_inhibit) = settle_inhibit(inhibiting);
    record_inhibit(&store, &rec.run_id, attempt, &sleep_inhibit)?;
    // A CI task could not be run to a result, and nothing stopped it.
    let mut ci_failure = None;
    let mut job_errors = Vec::new();
    if let Some(ci) = &spec.ci {
        // The steps are not known here: the core of the plan asks for each.
        let ran = super::ci_task::drive(&mut ctl, ci, core)?;
        (end, last_node, ci_failure) = (ran.end, ran.last_node, ran.failure);
        job_errors = ran.job_errors;
    }
    for (index, node) in spec.nodes.iter().enumerate() {
        last_node = node.node_id.to_string();
        end = ctl.run_node(index, node)?;
        if end.unconfirmed || !may_continue(end.reason, end.exit) {
            break;
        }
    }
    if end.unconfirmed {
        let why = if end.identity_unknown {
            "whose the command's processes are could not be told (an identity could not be \
             read, or nothing left in its group is known to be its own), so nothing was \
             signalled and they could not be confirmed stopped"
        } else {
            "the command's processes could not be confirmed stopped"
        };
        return unresolved_report(
            &store,
            attempt,
            &[last_node.clone()],
            format!("node {last_node}: {why}; the attempt stays unresolved"),
            end.identity_unknown,
            sleep_inhibit,
            Vec::new(),
            ctl.finish_error.as_deref(),
        );
    }
    // What is stored from here on is masked with the values `::add-mask::`
    // registered too.
    let masker = ctl.masker.clone();
    // The heartbeat that would have recorded a reader error may not have got
    // through; `run_piped` made the stop reason of it already.
    account_for_reader(&store, attempt, &ctl.beat, ctl.pump_failure())?;
    // Every command that was started has ended and is confirmed stopped.
    // With none started (a cancel got in first) there is nothing to keep.
    let term = if spec.ci.is_some() {
        // With no step asked for (every job skipped by its condition, or a
        // task that could not be run) nothing above looked for a cancel.
        // One that is recorded wins, as for an attempt without a command.
        let cancelled = end.reason.is_none()
            && store.launches(attempt)?.is_empty()
            && store
                .get(attempt)?
                .is_none_or(|r| r.cancel_requested_at_ms.is_some() || r.retired);
        let term = match &ci_failure {
            _ if cancelled => {
                move_to(&store, attempt, AttemptState::Cancelling)?;
                termination(Some(StopReason::Cancel), None)
            }
            Some(why) => {
                let why = String::from_utf8_lossy(&masker.mask(why.as_bytes())).into_owned();
                store.append_events_unseen(
                    Some(&rec.run_id),
                    attempt,
                    "ci_task_failed",
                    "what",
                    &[(
                        "task".to_string(),
                        json!({ "what": "task", "message": why }),
                    )],
                    platform::wall_ms(),
                )?;
                Termination::new(crate::state::Outcome::Failed, None, None)
                    .expect("a failure without an exit is valid")
            }
            None => {
                note_job_errors(&store, &rec.run_id, attempt, &spool, &masker, &job_errors)?;
                termination(end.reason, end.exit)
            }
        };
        // Also with no step started: jobs skipped by their own condition
        // have outcomes the jobs that need them wait for.
        keep_artifacts(spec, &store, &masker, &term)?;
        term
    } else if spec.nodes.is_empty() {
        // `prepared_only`: no command, so nothing above looked for a cancel.
        // One that is recorded wins. Otherwise the attempt succeeded by what
        // the template put into its workspace: it has no exit status (no
        // command ended), an empty log, and the artifacts it declared, which
        // are taken from the workspace as after any command.
        let cancelled = store
            .get(attempt)?
            .is_none_or(|r| r.cancel_requested_at_ms.is_some() || r.retired);
        if cancelled {
            move_to(&store, attempt, AttemptState::Cancelling)?;
            termination(Some(StopReason::Cancel), None)
        } else {
            store.append_events_unseen(
                Some(&rec.run_id),
                attempt,
                "prepared_only",
                "what",
                &[(
                    "setup".to_string(),
                    json!({
                        "what": "setup",
                        "message": "every command was a setup step a prepared template \
                                    holds; none was started",
                    }),
                )],
                platform::wall_ms(),
            )?;
            let term = Termination::new(crate::state::Outcome::Succeeded, None, None)
                .expect("a success without an exit is valid");
            keep_artifacts(spec, &store, &masker, &term)?;
            term
        }
    } else {
        let term = termination(end.reason, end.exit);
        if !store.launches(attempt)?.is_empty() {
            keep_artifacts(spec, &store, &masker, &term)?;
        }
        term
    };
    let (termination, finalized_here) = settle(&store, &root, attempt, &spool, term)?;
    Ok(Report {
        termination: Some(termination),
        finalized_here,
        unresolved: None,
        identity_unknown: false,
        sleep_inhibit,
    })
}

/// Say why the jobs of a CI task ended in an error of their own: a line each
/// in the attempt's stderr log (`belt logs`), masked like any output, and one
/// event whose reason `belt show` gives as the failure reason (the worker's
/// status carries it). The log is only a note: a spool that refuses it is the
/// spool's failure, found where it is closed.
fn note_job_errors(
    store: &WorkerStore,
    run: &crate::ids::RunId,
    attempt: &AttemptId,
    spool: &AttemptSpool,
    masker: &crate::secrets::mask::Masker,
    errors: &[(String, String)],
) -> Result<()> {
    if errors.is_empty() {
        return Ok(());
    }
    let lines: Vec<String> = errors
        .iter()
        .map(|(what, why)| {
            let text = format!("{what}: {why}");
            let masked = String::from_utf8_lossy(&masker.mask(text.as_bytes())).into_owned();
            crate::worker::agent::bounded_reason(&masked)
        })
        .collect();
    // A supervisor started again for the attempt finds the event and adds
    // neither of the two a second time.
    let added = store.append_events_unseen(
        Some(run),
        attempt,
        "ci_job_failed",
        "what",
        &[(
            "job".to_string(),
            json!({ "what": "job", "reason": lines.join("; ") }),
        )],
        platform::wall_ms(),
    )?;
    if added > 0 {
        let log: String = lines.iter().map(|l| format!("belt: {l}\n")).collect();
        let _ = spool.writer(LogStream::Stderr).append(log.as_bytes());
    }
    Ok(())
}

// TTC's explicit key replaces its command identity rather than extending it.
// Keep its normalized repo/subdir/work identity and add only an opaque profile
// namespace: neither raw argv nor profile environment enters the override.
pub(crate) fn profile_history_key(
    ctx: &Context,
    cwd: &Path,
    argv: &[String],
    profile: Option<&crate::ids::Digest>,
) -> Result<Option<String>> {
    let Some(profile) = profile else {
        return Ok(None);
    };
    let command = match crate::workspace::history_repo(cwd) {
        Some(repo) => task_traffic_controller::exec::command_key_in(
            ctx,
            Some(&repo),
            &task_traffic_controller::gitctx::subdir(cwd),
            None,
            argv,
        ),
        None => task_traffic_controller::exec::command_key(ctx, cwd, None, argv),
    }
    .map_err(SupervisorError::traffic)?;
    Ok(Some(format!(
        "belt-profile:{profile}:command:{}",
        command.hash
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_vault_values_refuse_an_artifact() {
        let vault = super::super::spec::MaskValues(vec!["vault-value".into()]);
        let f = artifact_forbidden(&[], &vault);
        assert_eq!(f.values, vault.masker());
        // a value `::add-mask::` registered is not among them
        assert_ne!(
            f.values,
            Masker::new([b"vault-value".to_vec(), b"us-east-1".to_vec()])
        );
    }

    #[test]
    fn a_pause_ends_as_soon_as_there_is_news() {
        let long = Duration::from_secs(600);
        let started = std::time::Instant::now();
        // News already there: no wait at all.
        pause_watching(long, long, || true);
        // News that comes from another thread, which unparks this one.
        let me = std::thread::current();
        let news = AtomicBool::new(false);
        std::thread::scope(|s| {
            s.spawn(|| {
                news.store(true, Ordering::SeqCst);
                me.unpark();
            });
            pause_watching(long, long, || news.load(Ordering::SeqCst));
        });
        // News that only a look finds (nothing unparks): found every step.
        let looks = std::sync::atomic::AtomicU32::new(0);
        pause_watching(long, Duration::from_millis(1), || {
            looks.fetch_add(1, Ordering::SeqCst) == 3
        });
        assert_eq!(looks.load(Ordering::SeqCst), 4);
        assert!(started.elapsed() < Duration::from_secs(60));
    }

    #[test]
    fn a_runner_that_panics_still_ends_the_pause() {
        let over = AtomicBool::new(false);
        let me = std::thread::current();
        let long = Duration::from_secs(600);
        let started = std::time::Instant::now();
        let joined = std::thread::scope(|s| {
            let runner = s.spawn(|| {
                let _over = WakeOnDrop(&over, &me);
                panic!("the runner panicked");
            });
            pause_watching(long, long, || over.load(Ordering::SeqCst));
            runner.join()
        });
        assert!(joined.is_err());
        assert!(over.load(Ordering::SeqCst));
        assert!(started.elapsed() < Duration::from_secs(60));
    }

    #[test]
    fn a_pause_without_news_lasts_the_poll() {
        let poll = Duration::from_millis(30);
        let started = std::time::Instant::now();
        let looks = std::sync::atomic::AtomicU32::new(0);
        pause_watching(poll, Duration::from_millis(5), || {
            looks.fetch_add(1, Ordering::SeqCst);
            false
        });
        assert!(started.elapsed() >= poll);
        assert!(looks.load(Ordering::SeqCst) >= 1);
    }

    #[test]
    fn profile_history_preserves_normalized_command_identity() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let ctx = Context::new(Paths::new(dir.path(), dir.path().join("config.toml")));
        let profile_a = crate::ids::Digest::of_bytes(b"profile-a");
        let profile_b = crate::ids::Digest::of_bytes(b"profile-b");
        let check = vec!["cargo".into(), "check".into()];
        let test = vec!["cargo".into(), "test".into()];
        let wrapped = vec!["sh".into(), "-c".into(), "cargo check".into()];
        let history = |argv: &[String], profile: &crate::ids::Digest| {
            let override_key = profile_history_key(&ctx, dir.path(), argv, Some(profile)).unwrap();
            task_traffic_controller::exec::command_key(
                &ctx,
                dir.path(),
                override_key.as_deref(),
                argv,
            )
            .unwrap()
            .hash
        };
        assert_ne!(history(&check, &profile_a), history(&test, &profile_a));
        assert_ne!(history(&check, &profile_a), history(&check, &profile_b));
        assert_eq!(history(&check, &profile_a), history(&check, &profile_a));
        assert_eq!(history(&check, &profile_a), history(&wrapped, &profile_a));
        assert!(profile_history_key(&ctx, dir.path(), &check, None)
            .unwrap()
            .is_none());
        let secret_argv = vec!["echo".into(), "private-value".into()];
        let key = profile_history_key(&ctx, dir.path(), &secret_argv, Some(&profile_a))
            .unwrap()
            .unwrap();
        assert!(!key.contains("private-value"));
    }

    #[test]
    fn only_a_new_valid_grant_is_noted_even_when_the_diagnostic_cannot_be_written() {
        use crate::ids::CoordinatorEpoch;
        use crate::wire::LeaseKey;
        let key = LeaseKey {
            coordinator_epoch: CoordinatorEpoch(1),
            lease_seq: 1,
        };
        let mut clock = LeaseClock::start(0, 100, 0, None);
        let mut noted = Vec::new();
        let status = observe_lease(&mut clock, 10, Some(key), None, false, |applied| {
            noted.push(applied);
            // A failed best-effort write has no result to feed back into
            // the clock or the caller's stop decision.
            false
        });
        assert_eq!(status, LeaseStatus::Valid { remaining_ms: 100 });
        assert_eq!(noted, vec![key]);
        assert_eq!(
            observe_lease(&mut clock, 20, Some(key), None, false, |_| panic!("replay")),
            LeaseStatus::Valid { remaining_ms: 90 }
        );
        let newer = LeaseKey {
            lease_seq: 2,
            ..key
        };
        assert_eq!(
            observe_lease(&mut clock, 110, Some(newer), None, false, |_| panic!(
                "late"
            )),
            LeaseStatus::Expired
        );
        let mut clock = LeaseClock::start(0, 100, 0, None);
        assert_eq!(
            observe_lease(&mut clock, 10, Some(key), None, true, |_| panic!(
                "expired in database"
            )),
            LeaseStatus::Expired
        );
    }

    #[test]
    fn waiting_for_admission_is_never_counted_as_running() {
        // Never got to wait (no pipe, or its id had ended already).
        assert_eq!(node_times(None, None, 900), NodeTimes::default());
        assert_eq!(node_times(None, Some(5), 900), NodeTimes::default());
        // Withdrawn while waiting: waited until now, ran for nothing.
        assert_eq!(
            node_times(Some(100), None, 900),
            NodeTimes {
                waited_ms: 800,
                ran_ms: 0
            }
        );
        // Admitted at 400: the wait ends there and the run begins.
        assert_eq!(
            node_times(Some(100), Some(400), 900),
            NodeTimes {
                waited_ms: 300,
                ran_ms: 500
            }
        );
        assert_eq!(node_times(Some(100), Some(100), 100), NodeTimes::default());
        // A clock that is behind never underflows.
        assert_eq!(node_times(Some(500), Some(400), 300), NodeTimes::default());
    }

    #[test]
    fn the_pipes_of_the_launched_steps_of_a_ci_task_are_found_by_their_numbers() {
        let names = |n: &[&str]| n.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(fifo_indices(0, &[]), Vec::<usize>::new());
        assert_eq!(fifo_indices(3, &[]), [0, 1, 2]);
        assert_eq!(fifo_indices(0, &names(&["step-2", "step-0"])), [0, 2]);
        // A launch that is no step has no number of its own.
        assert_eq!(
            fifo_indices(2, &names(&["main", "step-1", "step-7"])),
            [0, 1, 7]
        );
    }

    #[test]
    fn the_flag_is_set_when_its_guard_goes_also_by_a_panic() {
        let done = AtomicBool::new(false);
        {
            let _over = SetOnDrop(&done);
            assert!(!done.load(Ordering::SeqCst));
        }
        assert!(done.load(Ordering::SeqCst));
        // A thread that waits for the flag (the output reader does) is not
        // left waiting when the code between panics: the scope returns.
        let done = AtomicBool::new(false);
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            std::thread::scope(|s| {
                s.spawn(|| {
                    while !done.load(Ordering::SeqCst) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                });
                let _over = SetOnDrop(&done);
                panic!("the supervisor's own fault");
            })
        }));
        assert!(panicked.is_err());
        assert!(done.load(Ordering::SeqCst));
    }

    #[test]
    fn a_busy_database_is_absorbed_and_other_errors_are_not() {
        let busy = Err(SupervisorError::Storage(StorageError::Busy));
        assert!(matches!(absorb_retryable(busy), Ok(None)));
        let seen = Ok(Some(StopReason::Cancel));
        assert!(matches!(
            absorb_retryable(seen),
            Ok(Some(StopReason::Cancel))
        ));
        let fault = Err(SupervisorError::State("x".into()));
        assert!(matches!(
            absorb_retryable(fault),
            Err(SupervisorError::State(_))
        ));
        let other = Err(SupervisorError::Storage(StorageError::Retired(
            crate::ids::AttemptId::generate(),
        )));
        assert!(matches!(
            absorb_retryable(other),
            Err(SupervisorError::Storage(_))
        ));
    }
}

#[cfg(test)]
mod identity_tests {
    use super::*;

    fn target(pid: u32, leader: Leader) -> StopTarget {
        StopTarget {
            pid,
            pgid: pid as i32,
            leader,
        }
    }

    #[test]
    fn a_stop_that_could_not_tell_the_identity_is_left_to_be_tried_again() {
        let mut w = Watch::default();
        assert!(w.after_stop(StopResult::IdentityUnknown), "said once");
        assert!(!w.stopped && !w.unconfirmed && !w.identity_unknown);
        w.deferred_noted = true;
        assert!(!w.after_stop(StopResult::IdentityUnknown), "not said twice");
        assert!(!w.stopped && !w.unconfirmed);
        // A later look that can read the identity finishes the stop.
        assert!(!w.after_stop(StopResult::Confirmed));
        assert!(w.stopped && !w.unconfirmed);
    }

    #[test]
    fn a_stop_that_could_not_be_confirmed_is_not_tried_again_by_the_watch() {
        let mut w = Watch::default();
        assert!(!w.after_stop(StopResult::Unconfirmed));
        assert!(w.stopped && w.unconfirmed && !w.identity_unknown);
    }

    #[test]
    fn leftovers_with_an_unknown_identity_leave_the_node_unconfirmed() {
        let mut w = Watch::default();
        assert!(!w.after_leftover_stop(StopResult::Confirmed));
        assert!(!w.unconfirmed && !w.identity_unknown);
        assert!(!w.after_leftover_stop(StopResult::Unconfirmed));
        assert!(w.unconfirmed && !w.identity_unknown);
        let mut w = Watch::default();
        assert!(w.after_leftover_stop(StopResult::IdentityUnknown));
        assert!(w.unconfirmed && w.identity_unknown);
    }

    #[test]
    fn a_later_look_never_replaces_a_leader_that_ended_or_is_known() {
        let ended = target(0x7fff_fff0, Leader::Ended);
        let known = target(0x7fff_fff0, Leader::Known("linux:5".into()));
        let unread = target(0x7fff_fff0, Leader::Unread);
        let other = target(0x7fff_fff0, Leader::Known("linux:9".into()));
        // The PID was seen free (or with the command): what has it later is
        // not the command.
        for old in [&ended, &known] {
            assert_eq!(
                refreshed(Some(old.clone()), Some(other.clone())),
                Some(old.clone())
            );
            assert_eq!(refreshed(Some(old.clone()), None), Some(old.clone()));
        }
        // A read that failed is tried again, and whatever it says is taken.
        for new in [&ended, &known, &unread] {
            assert_eq!(
                refreshed(Some(unread.clone()), Some(new.clone())),
                Some(new.clone())
            );
        }
        assert_eq!(refreshed(Some(unread.clone()), None), Some(unread.clone()));
        assert_eq!(refreshed(None, Some(known.clone())), Some(known.clone()));
        assert_eq!(refreshed(None, None), None);
        // Another child (another PID) is another target.
        let next = target(0x7fff_fff1, Leader::Known("linux:9".into()));
        assert_eq!(
            refreshed(Some(ended.clone()), Some(next.clone())),
            Some(next)
        );
    }

    #[test]
    fn a_reaped_leader_keeps_only_the_identity_read_while_it_ran() {
        let known = target(0x7fff_fff0, Leader::Known("linux:5".into()));
        assert_eq!(
            reaped_leader(Some(&known), 0x7fff_fff0),
            Leader::Known("linux:5".into())
        );
        // Another PID, a leader that was never read, or nothing seen: all
        // that is known is that the command ended.
        assert_eq!(reaped_leader(Some(&known), 0x7fff_fff1), Leader::Ended);
        assert_eq!(
            reaped_leader(Some(&target(0x7fff_fff0, Leader::Unread)), 0x7fff_fff0),
            Leader::Ended
        );
        assert_eq!(
            reaped_leader(Some(&target(0x7fff_fff0, Leader::Ended)), 0x7fff_fff0),
            Leader::Ended
        );
        assert_eq!(reaped_leader(None, 0x7fff_fff0), Leader::Ended);
    }
}
