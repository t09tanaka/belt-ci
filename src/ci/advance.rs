//! The host of [`super::progress`]: what the parent reads and writes to let a
//! CI run go on.
//!
//! Nothing of a run is kept in memory between two passes. Every task of the
//! run is a row of the coordinator's store from the moment the run was
//! accepted (a task that waits for the jobs it needs is held there, not
//! placed), the frozen plan is a file under its digest, and the result of a
//! task is an artifact of its attempt. A pass replays what ended into a
//! fresh [`NeedsProgression`] and carries out what it makes ready: it writes
//! the inputs into the waiting task and lets it into the queue, in one
//! transaction that a cancel wins. A parent that restarts goes on from the
//! same rows, and a task is never made, or run, twice.
//!
//! The shards of a split job are rows like the others. With fail-fast, a
//! pass that finds a failed shard stops the shards that have not ended: one
//! that was never placed is cancelled with the reason, one that runs gets a
//! cancel that the coordinator delivers. A shard a cancel was requested for
//! is not asked again.

mod matrix;

/// An unstarted variant stopped by matrix fail-fast can participate in a run retry.
pub const MATRIX_FAIL_FAST_REASON: &str = "another variant of its matrix job failed (fail-fast)";
mod discovery;
mod pure;

use pure::{
    all_joined, discovery_project, ended_input, is_held, join_failure, never_ran, plan_agrees,
    release_step, result_of_kept, stop_step, timing_scope, unplaceable, unplaceable_reason,
    Release, Stop,
};
pub use pure::{inputs_fit, standing, status_without_result, Standing, MAX_RELEASED_INPUT_BYTES};

use super::progress::{ActionKind, Input, NeedsProgression, Progression};
use crate::coordinator::TaskSpec;
use crate::ids::{AttemptId, Digest, RunId, TaskId};
use crate::state::Outcome;
use crate::storage::{CiTaskRow, CoordinatorStore};
use crate::supervisor::ci_task::RESULT_ARTIFACT;
use local_ci::task::{JobStatus, TaskInputs};
use local_ci::{FrozenPlan, WireTaskResult};
use std::collections::BTreeMap;
use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

/// The result of a task is read only up to this size.
pub const MAX_RESULT_BYTES: u64 = 16 << 20;
/// How many runs one pass looks at.
const RUNS_PER_PASS: u32 = 64;

/// Keep the frozen plan of a run on the parent, under the digest of the
/// bytes a worker is sent. Returns the digest and the bytes.
pub fn keep_plan(state_dir: &Path, plan: &FrozenPlan) -> std::io::Result<(Digest, Vec<u8>)> {
    let bytes = serde_json::to_vec(plan).map_err(std::io::Error::other)?;
    let digest = crate::worker::ci_task::keep_plan(state_dir, &bytes)?;
    Ok((digest, bytes))
}

/// Why a run could not be looked at, or its plan not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fault {
    /// Something that may pass (the store was busy, a read failed): the same
    /// is tried again, and nothing of the run is changed.
    Transient(String),
    /// What the parent keeps of the run says it can never go on (its plan is
    /// gone or is not the plan, its tasks are not the tasks of the plan):
    /// trying again reads the same.
    Unrunnable(String),
}

impl Fault {
    pub fn reason(&self) -> &str {
        match self {
            Fault::Transient(why) | Fault::Unrunnable(why) => why,
        }
    }
}

fn transient(e: crate::storage::StorageError) -> Fault {
    Fault::Transient(e.to_string())
}

fn unrunnable(why: impl std::fmt::Display) -> Fault {
    Fault::Unrunnable(why.to_string())
}

/// A plan that cannot be read: one that is not there (or is larger than a
/// plan may be) will not be there the next time either; any other failure
/// of the read may pass.
fn plan_read_fault(digest: &Digest, e: &std::io::Error) -> Fault {
    let why = format!("the frozen plan {digest}: {e}");
    match e.kind() {
        std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidData => Fault::Unrunnable(why),
        _ => Fault::Transient(why),
    }
}

/// The bytes of a plan the parent keeps, only when they hash to `digest`.
pub fn read_plan(state_dir: &Path, digest: &Digest) -> Result<Vec<u8>, Fault> {
    let path = crate::worker::ci_task::plan_path(state_dir, digest);
    let limit = crate::supervisor::ci_task::MAX_PLAN_BYTES;
    let bytes = read_capped(&path, limit).map_err(|e| plan_read_fault(digest, &e))?;
    if &Digest::of_bytes(&bytes) != digest {
        return Err(unrunnable(format!(
            "the frozen plan {digest} does not have its digest"
        )));
    }
    Ok(bytes)
}

/// [`read_plan`], with only the words of the fault.
pub fn plan_bytes(state_dir: &Path, digest: &Digest) -> Result<Vec<u8>, String> {
    read_plan(state_dir, digest).map_err(|fault| fault.reason().to_string())
}

fn read_capped(path: &Path, limit: u64) -> std::io::Result<Vec<u8>> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)?;
    let mut bytes = Vec::new();
    file.take(limit.saturating_add(1)).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("it is larger than {limit} bytes"),
        ));
    }
    Ok(bytes)
}

/// Read the result of a CI task from the artifact the parent collected:
/// `results/<attempt>/artifacts/<hex of digest>`, only when the bytes hash
/// to the digest of its receipt.
pub fn read_result(
    results: &Path,
    attempt: &AttemptId,
    digest: &Digest,
) -> Result<WireTaskResult, String> {
    let text = digest.to_string();
    let hex = text.strip_prefix("sha256:").unwrap_or(&text);
    let path = results.join(attempt.as_str()).join("artifacts").join(hex);
    read_result_at(&path, digest)
}

/// [`read_result`] of the file at `path`.
pub fn read_result_at(path: &Path, digest: &Digest) -> Result<WireTaskResult, String> {
    let bytes = read_capped(path, MAX_RESULT_BYTES).map_err(|e| e.to_string())?;
    if &Digest::of_bytes(&bytes) != digest {
        return Err("the bytes do not have the digest of the receipt".into());
    }
    let text = String::from_utf8(bytes).map_err(|e| e.to_string())?;
    WireTaskResult::from_json(&text).map_err(|e| format!("{e:#}"))
}

/// Check the executor and the progression actually selected for this plan.
pub fn unsupported(plan: &FrozenPlan) -> Option<String> {
    if matrix::applies(plan) {
        if plan.tasks.iter().any(|t| t.dynamic_matrix) {
            return plan.verify().err().map(|e| e.to_string());
        }
        return matrix::driver(plan).err().map(|e| e.to_string());
    }
    super::progress::unsupported(plan)
}

/// What one pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Pass {
    /// Tasks that were let into the queue with their inputs.
    pub released: Vec<TaskId>,
    /// Tasks that cannot be run (and were cancelled), with the reason.
    pub unrunnable: Vec<(TaskId, String)>,
    /// Shards that were stopped because another shard of their job failed
    /// (fail-fast).
    pub stopped: Vec<TaskId>,
    /// Split jobs (by their id in the plan) that got their one outcome.
    pub joined: Vec<String>,
    /// Runs that can never go on, with the reason: their tasks that were
    /// not placed yet were cancelled (and are in `unrunnable`).
    pub failed: Vec<(RunId, String)>,
    /// Runs that could not be looked at this time, with the reason. They
    /// are looked at again.
    pub faults: Vec<(RunId, String)>,
    /// The plans of the runs that still have a task waiting.
    pub plans: std::collections::BTreeSet<Digest>,
}

/// Let every run that has a task waiting go on as far as it can.
/// `state_dir` holds the frozen plans, `results` what was collected. A run
/// that could not be read this time is left as it is (and reported in
/// `faults`). A run that can never go on ends here: every task of it that
/// was not placed yet is cancelled with the reason (`failed`), in one
/// transaction, so the run does not wait for a plan that will not come.
/// The others go on.
pub fn advance_runs(
    store: &CoordinatorStore,
    state_dir: &Path,
    results: &Path,
    now_ms: u64,
) -> crate::storage::Result<Pass> {
    let mut pass = Pass::default();
    for run in store.ci_waiting_runs(RUNS_PER_PASS)? {
        match advance_run(store, state_dir, results, &run, now_ms, &mut pass) {
            Ok(()) => {}
            Err(Fault::Transient(why)) => pass.faults.push((run, why)),
            Err(Fault::Unrunnable(why)) => match fail_run(store, &run, &why, now_ms) {
                Ok(tasks) => {
                    let tasks = tasks.into_iter().map(|task| (task, why.clone()));
                    pass.unrunnable.extend(tasks);
                    pass.failed.push((run, why));
                }
                Err(e) => pass.faults.push((run, e.to_string())),
            },
        }
    }
    Ok(pass)
}

/// A run of CI tasks cannot go on (`why`): cancel every task of it that was
/// not placed yet, with the reason. A task that runs is left to end; the run
/// settles (and is no success) when it has. Returns the tasks cancelled
/// here, none when a pass before this one did it already.
pub fn fail_run(
    store: &CoordinatorStore,
    run: &RunId,
    why: &str,
    now_ms: u64,
) -> crate::storage::Result<Vec<TaskId>> {
    // A split job whose shards will never be put together is a failure:
    // the run must not wait for its outcome.
    store.fail_ci_joins(run, why, now_ms)?;
    store.fail_ci_tasks(run, None, why, now_ms)
}

struct Member {
    row: CiTaskRow,
    spec: TaskSpec,
}

/// How many times one pass reads a run again after its rows changed under
/// it (a discovery stage applied, a dynamic matrix expanded). The new tasks
/// are then let into the queue in the same pass instead of a heartbeat
/// later. A run changes shape at most a few times, so the bound is only a
/// guard: a run still changing after it is left to the next pass.
const READS_PER_RUN: usize = 4;

/// Whether the run changed shape and must be read again before it goes on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Look {
    Done,
    Again,
}

fn advance_run(
    store: &CoordinatorStore,
    state_dir: &Path,
    results: &Path,
    run: &RunId,
    now_ms: u64,
    pass: &mut Pass,
) -> Result<(), Fault> {
    // Every look reads the rows afresh, and every write it makes is one
    // the next pass would make (and is idempotent there), so a second look
    // in the same pass does nothing twice.
    for _ in 0..READS_PER_RUN {
        if look_at_run(store, state_dir, results, run, now_ms, pass)? == Look::Done {
            break;
        }
    }
    Ok(())
}

fn look_at_run(
    store: &CoordinatorStore,
    state_dir: &Path,
    results: &Path,
    run: &RunId,
    now_ms: u64,
    pass: &mut Pass,
) -> Result<Look, Fault> {
    let fault = transient;
    let mut members: BTreeMap<String, Member> = BTreeMap::new();
    let rows = store.ci_run_tasks(run).map_err(fault)?;
    match discovery::advance(store, state_dir, results, run, &rows, now_ms, pass)? {
        discovery::Stage::Open => {}
        discovery::Stage::Waiting => return Ok(Look::Done),
        discovery::Stage::Applied => return Ok(Look::Again),
    }
    let project = discovery_project(rows.iter().map(|r| &r.spec));
    let mut digest = super::discovery::active_plan(&rows)
        .map(Digest::parse)
        .transpose()
        .map_err(unrunnable)?;
    let mut allowable = std::collections::BTreeSet::new();
    let mut probes = BTreeMap::new();
    for row in rows.iter().filter(|r| discovery::is_probe(r)) {
        let meta = discovery::metadata(row).expect("discovery row");
        let spec: TaskSpec = serde_json::from_value(row.spec.clone()).map_err(unrunnable)?;
        allowable.insert(spec.plan_digest.clone());
        if let Some(id) = meta["applied_plan"].as_str() {
            allowable.insert(Digest::parse(id).map_err(unrunnable)?);
        }
        if meta["applied"] == false {
            let original = meta["original_task"]
                .as_str()
                .ok_or_else(|| unrunnable("missing discovery target"))?;
            probes.insert(
                original.to_owned(),
                Member {
                    row: row.clone(),
                    spec,
                },
            );
        }
    }
    for row in rows.into_iter().filter(|r| !discovery::is_probe(r)) {
        let spec: TaskSpec = serde_json::from_value(row.spec.clone())
            .map_err(|e| unrunnable(format!("task {}: {e}", row.task_id)))?;
        let Some(ci) = &spec.ci else {
            return Err(unrunnable(format!("task {} is not a CI task", row.task_id)));
        };
        pass.plans.insert(ci.task.plan_digest.clone());
        let current = digest.get_or_insert_with(|| ci.task.plan_digest.clone());
        if !plan_agrees(current, &ci.task.plan_digest, &allowable) {
            return Err(unrunnable("the tasks of the run name different plans"));
        }
        if members
            .insert(ci.task.task_id.clone(), Member { row, spec })
            .is_some()
        {
            return Err(unrunnable(
                "two tasks of the run are the same task of the plan",
            ));
        }
    }
    let digest = digest.ok_or_else(|| unrunnable("the run has no task"))?;
    pass.plans.insert(digest.clone());
    let plan: FrozenPlan = serde_json::from_slice(&read_plan(state_dir, &digest)?)
        .map_err(|e| unrunnable(format!("the frozen plan {digest}: {e}")))?;
    if matrix::applies(&plan) {
        let journal = matrix::Journal::open(store, results, run, &plan, state_dir)?;
        let expanded = matrix::advance(journal, &plan, &members, project.as_deref(), now_ms, pass)?;
        return Ok(if expanded.0 { Look::Again } else { Look::Done });
    }
    let mut progress = replay(store, results, &plan, |task| {
        members.get(task).map(|member| &member.row)
    })?;
    // A split job whose shards all ended has its one outcome: it is kept
    // with the shards, where the result of the run is read. A job that is a
    // failure says so even when the attempt of every shard succeeded.
    for group in plan.shard_groups.iter().filter(|g| g.split) {
        let job = group.source_jobs.join("+");
        let Some(outcome) = progress.outcome(&group.workflow, &job) else {
            continue;
        };
        let joined = |id: &str| {
            let ci = members.get(id)?.spec.ci.as_ref()?;
            Some(ci.joined)
        };
        if all_joined(&group.shards, joined) {
            continue;
        }
        let failure = join_failure(outcome.status, progress.split_job_problems(&group.id));
        let rerun = progress.split_job_rerun(&group.id);
        let timings = (|| {
            let scope = group_timing_scope(&plan, group, project.as_deref())?;
            let observations = progress
                .timing_samples(group)
                .into_iter()
                .filter_map(|(shard, history)| {
                    let worker = &members.get(&shard)?.row.attempt.as_ref()?.worker;
                    Some((worker.clone(), history))
                })
                .collect();
            Some((scope, observations))
        })();
        let changed = store
            .join_ci_shards_with_timings(run, &group.id, failure.as_deref(), rerun, now_ms, timings)
            .map_err(fault)?;
        if changed {
            pass.joined.push(group.id.clone());
        }
    }
    for action in progress.pending_actions().to_vec() {
        let member = |task: &String| {
            members
                .get(task)
                .ok_or_else(|| unrunnable("the plan changed"))
        };
        match &action.kind {
            ActionKind::Ready { task, inputs } => {
                let member = match probes.get(task) {
                    Some(probe) => probe,
                    None => member(task)?,
                };
                if is_held(member.spec.ci.as_ref().map(|ci| ci.hold)) {
                    release(store, run, member, inputs, now_ms, pass).map_err(fault)?;
                }
            }
            ActionKind::Cancel { task, reason } => {
                stop(store, run, &member(task)?.row, reason, now_ms, pass).map_err(fault)?;
            }
            ActionKind::Finished => {}
        }
        progress
            .step(Input::Ack { action: action.id })
            .map_err(unrunnable)?;
    }
    Ok(Look::Done)
}

fn group_timing_scope(
    plan: &FrozenPlan,
    group: &local_ci::dag::ShardGroup,
    project: Option<&str>,
) -> Option<String> {
    let first = plan.task(group.shards.first()?)?.shard.as_ref()?;
    timing_scope(project, group, &first.dir)
}

/// The progression of a run of `plan` with everything that ended taken in:
/// the tasks a task depends on before the task itself. `row_of` gives the
/// row of a task of the plan. What is pending afterwards is what the run
/// may go on with now.
pub fn replay<'a>(
    store: &CoordinatorStore,
    results: &Path,
    plan: &FrozenPlan,
    row_of: impl Fn(&str) -> Option<&'a CiTaskRow>,
) -> Result<NeedsProgression, Fault> {
    let mut progress = NeedsProgression::new(plan).map_err(unrunnable)?;
    loop {
        let mut settled = false;
        for task in &plan.tasks {
            if progress.is_settled(&task.id) || !progress.dependencies_settled(&task.id) {
                continue;
            }
            let Some(row) = row_of(&task.id) else {
                return Err(unrunnable(format!(
                    "the run has no task `{}` of its plan",
                    task.id
                )));
            };
            let Some(input) = ended(store, results, &task.id, row).map_err(transient)? else {
                continue;
            };
            progress.step(input).map_err(unrunnable)?;
            settled = true;
        }
        if !settled {
            break;
        }
    }
    progress.step(Input::Advance).map_err(unrunnable)?;
    Ok(progress)
}

/// How the task of `row` ended, as an input of the progression; `None`
/// while it has not (or its result is still being collected).
fn ended(
    store: &CoordinatorStore,
    results: &Path,
    task: &str,
    row: &CiTaskRow,
) -> crate::storage::Result<Option<Input>> {
    let attempt = row
        .attempt
        .as_ref()
        .map(|a| (a.termination.as_ref(), a.collection.as_deref()));
    Ok(match (standing(row.cancelled, attempt), &row.attempt) {
        (Standing::NeverRan, _) => Some(match unplaceable_reason(&row.spec) {
            Some(why) => unplaceable(task, why),
            None => never_ran(task),
        }),
        (Standing::Ended(outcome), Some(attempt)) => {
            let kept = store.persisted_artifacts(&attempt.attempt_id)?;
            let read = result_of_kept(&kept, RESULT_ARTIFACT, |digest| {
                read_result(results, &attempt.attempt_id, digest)
            });
            Some(ended_input(task, outcome, read))
        }
        _ => None,
    })
}

/// Stop a shard that has not ended. One a cancel was requested for already
/// is left alone, so a pass that sees it again writes nothing. One that was
/// never placed is cancelled with the reason; if it was placed in between,
/// nothing changes here and the next pass cancels its attempt.
fn stop(
    store: &CoordinatorStore,
    run: &RunId,
    row: &CiTaskRow,
    reason: &str,
    now_ms: u64,
    pass: &mut Pass,
) -> crate::storage::Result<()> {
    match stop_step(row.cancelled, row.attempt.as_ref().map(|a| &a.attempt_id)) {
        Stop::Leave => {}
        Stop::Attempt(attempt) => {
            if store.stop_ci_attempt(run, &row.task_id, attempt, reason, now_ms)? {
                pass.stopped.push(row.task_id.clone());
            }
        }
        Stop::Unplaced => {
            let stopped = store.fail_ci_tasks(run, Some(&row.task_id), reason, now_ms)?;
            pass.stopped.extend(stopped);
        }
    }
    Ok(())
}

fn release(
    store: &CoordinatorStore,
    run: &RunId,
    member: &Member,
    inputs: &TaskInputs,
    now_ms: u64,
    pass: &mut Pass,
) -> crate::storage::Result<()> {
    let task_id = &member.row.task_id;
    let invalid = |e: serde_json::Error| crate::storage::StorageError::Invalid(e.to_string());
    match release_step(&member.spec, inputs).map_err(invalid)? {
        Release::Refuse(why) => {
            // The reason, the cancel and the event are one transaction: a pass
            // that sees the task again finds it cancelled and writes nothing.
            for task in store.fail_ci_tasks(run, Some(task_id), &why, now_ms)? {
                pass.unrunnable.push((task, why.clone()));
            }
        }
        Release::Send(spec) => {
            if store.release_ci_task(task_id, &spec, now_ms)? {
                pass.released.push(task_id.clone());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plan_and_a_result_are_read_only_when_they_hash_to_their_digest() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let f = crate::ci::execute::tests::fixture(crate::ci::execute::tests::WORKFLOW);
        let (digest, bytes) = keep_plan(dir.path(), &f.plan).unwrap();
        assert_eq!(digest, Digest::of_bytes(&bytes));
        assert_eq!(plan_bytes(dir.path(), &digest).unwrap(), bytes);
        let path = crate::worker::ci_task::plan_path(dir.path(), &digest);
        std::fs::write(&path, b"{}").unwrap();
        assert!(plan_bytes(dir.path(), &digest)
            .unwrap_err()
            .contains("digest"));
        let absent = Digest::of_bytes(b"absent");
        assert!(plan_bytes(dir.path(), &absent).is_err());
        // A plan that is gone, is not the plan, or is larger than a plan may
        // be stays that way; any other failure of the read may pass.
        assert!(matches!(
            read_plan(dir.path(), &digest),
            Err(Fault::Unrunnable(_))
        ));
        assert!(matches!(
            read_plan(dir.path(), &absent),
            Err(Fault::Unrunnable(_))
        ));
        let io = |kind| std::io::Error::new(kind, "x");
        for kind in [
            std::io::ErrorKind::NotFound,
            std::io::ErrorKind::InvalidData,
        ] {
            let fault = plan_read_fault(&absent, &io(kind));
            assert_eq!(
                fault,
                Fault::Unrunnable(format!("the frozen plan {absent}: x"))
            );
            assert_eq!(fault.reason(), format!("the frozen plan {absent}: x"));
        }
        for kind in [
            std::io::ErrorKind::PermissionDenied,
            std::io::ErrorKind::Interrupted,
            std::io::ErrorKind::Other,
        ] {
            let fault = plan_read_fault(&absent, &io(kind));
            assert_eq!(
                fault,
                Fault::Transient(format!("the frozen plan {absent}: x"))
            );
        }
        assert_eq!(Fault::Transient("busy".into()).reason(), "busy");
        let busy = transient(crate::storage::StorageError::Busy);
        assert_eq!(busy, Fault::Transient("database is busy (retry)".into()));

        let attempt = AttemptId::generate();
        let text = serde_json::json!({
            "schema_version": local_ci::wire::WIRE_SCHEMA_VERSION,
            "task": "t", "jobs": [], "outcomes": [], "receipt_ignored": null, "artifacts": [],
        })
        .to_string();
        let digest = Digest::of_bytes(text.as_bytes());
        let hex = digest.to_string().replace("sha256:", "");
        let kept = dir.path().join(attempt.as_str()).join("artifacts");
        std::fs::create_dir_all(&kept).unwrap();
        std::fs::write(kept.join(&hex), &text).unwrap();
        assert_eq!(
            read_result(dir.path(), &attempt, &digest).unwrap().task,
            "t"
        );
        // Not JSON of a result.
        let junk = Digest::of_bytes(b"junk");
        let junk_hex = junk.to_string().replace("sha256:", "");
        std::fs::write(kept.join(&junk_hex), b"junk").unwrap();
        assert!(read_result(dir.path(), &attempt, &junk).is_err());
        // Other bytes under the name of the receipt.
        std::fs::write(kept.join(&hex), b"{}").unwrap();
        let e = read_result(dir.path(), &attempt, &digest).unwrap_err();
        assert!(e.contains("digest"), "{e}");
        // Nothing there.
        assert!(read_result(dir.path(), &AttemptId::generate(), &digest).is_err());
        // Larger than a result may be.
        let large = dir.path().join("large");
        std::fs::write(&large, vec![b'x'; 9]).unwrap();
        let too_large = read_capped(&large, 8).unwrap_err();
        assert_eq!(too_large.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(read_capped(&large, 9).unwrap().len(), 9);
    }
}
