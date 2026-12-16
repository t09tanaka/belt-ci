//! Pure decisions of the coordinator: whether a worker has room, and what to
//! do next about an attempt given what the parent recorded and what its
//! worker answered.
//!
//! Nothing here touches the database, the clock or a connection. The rules
//! (spec chapters 9 to 12) in one place:
//!
//! * no answer is not an answer: the attempt becomes `unknown` and is kept;
//! * an attempt is sent again only to its own worker, and only while that
//!   worker never acknowledged it;
//! * a cancel or a retire is delivered before any resend;
//! * a task is free for another worker only after the retire was confirmed
//!   by the worker that held it.

use crate::error::ErrorCode;
use crate::state::{AttemptState, Outcome};
use crate::storage::WorkerLoad;
use crate::wire::{AdmissionWindow, RetireStatus};

/// How many tasks a worker may hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Tasks whose command may be running (`starting` onward).
    pub max_active_task: u32,
    /// Tasks placed beyond the active limit, waiting to start.
    pub prefetch_per_worker: u32,
}

impl Limits {
    /// The stricter of the coordinator's setting and the worker's own.
    pub fn stricter(self, other: Limits) -> Limits {
        Limits {
            max_active_task: self.max_active_task.min(other.max_active_task),
            prefetch_per_worker: self.prefetch_per_worker.min(other.prefetch_per_worker),
        }
    }
}

/// Whether one more task may be placed on a worker with this load: the
/// tasks it holds, started or not, stay below the active limit plus the
/// prefetch. So tasks that have not started fill the free active slots and
/// the prefetch, and a worker never holds more than both together.
pub fn has_room(load: WorkerLoad, limits: Limits) -> bool {
    let held = u64::from(load.active) + u64::from(load.pending);
    held < u64::from(limits.max_active_task) + u64::from(limits.prefetch_per_worker)
}

/// What the parent recorded about an attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Facts {
    /// The worker's acceptance was recorded.
    pub acked: bool,
    pub cancel_requested: bool,
    /// A retire was asked for and is not confirmed.
    pub retire_requested: bool,
}

/// What the worker answered when asked for the attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answer {
    /// The worker holds the attempt.
    Status(AttemptState),
    /// The worker has neither the attempt nor a tombstone for it.
    NotFound,
    /// A tombstone without an attempt behind it: it never arrived and can
    /// never start there.
    Tombstone,
    /// No answer. Nothing is known.
    Unreachable,
}

/// The next thing to do about an attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// Keep it as `unknown`: not sent again, not placed elsewhere, not failed.
    KeepUnknown,
    /// Ask the worker to retire it; only its answer frees the task.
    Retire,
    /// Deliver the cancel.
    Cancel,
    /// It was cancelled before it ever arrived: the parent fixes `cancelled`.
    SettleCancelled,
    /// Send the same attempt to the same worker (again).
    Submit,
    /// It lives on the worker: mirror its state and renew its lease.
    Follow,
    /// It ended on the worker: mirror the result.
    Settle,
}

/// Decide the next step. Retire comes before cancel, and both before a
/// resend.
pub fn next_step(facts: Facts, answer: Answer) -> Step {
    match answer {
        Answer::Unreachable => Step::KeepUnknown,
        _ if facts.retire_requested => Step::Retire,
        Answer::Status(AttemptState::Terminal) => Step::Settle,
        Answer::Status(state) => {
            if facts.cancel_requested && !cancel_delivered(state) {
                Step::Cancel
            } else {
                Step::Follow
            }
        }
        Answer::Tombstone => {
            if facts.cancel_requested {
                Step::SettleCancelled
            } else {
                Step::KeepUnknown
            }
        }
        Answer::NotFound => {
            if facts.cancel_requested {
                Step::Cancel
            } else if facts.acked {
                Step::KeepUnknown
            } else {
                Step::Submit
            }
        }
    }
}

/// A worker in one of these states is already acting on a cancel.
fn cancel_delivered(state: AttemptState) -> bool {
    matches!(state, AttemptState::Cancelling | AttemptState::Finalizing)
}

/// What a submit that was answered with an error means.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// Not taken now, and nothing says it never will be: the same attempt is
    /// sent to the same worker again later.
    Later,
    /// A tombstone answered: the next look at the attempt settles it.
    Tombstoned,
    /// A newer coordinator exists. This one stops.
    Fenced,
    /// The worker will never take this attempt: retire it there, then fail
    /// it here.
    Never,
    /// The worker stored nothing of the attempt and the answered send was
    /// the only one: no copy of it exists anywhere. The attempt is closed
    /// here without a retire and the task is placed again, as its next
    /// generation.
    Close(Unstored),
    /// The worker stored nothing of the attempt, but a copy of its submit
    /// may still be on its way (it was sent before, a send was never
    /// answered, or how often it was sent is not known). The attempt is
    /// retired on the worker first; the task is placed again once the
    /// worker confirmed that nothing started.
    Replace(Unstored),
}

/// Why a worker stored nothing of a submit it answered with `OVERLOADED`,
/// where the task goes on as its next generation instead of waiting for the
/// same attempt to be taken (spec 11 and 24.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unstored {
    /// The worker's admission window is full, with the attempts of every
    /// member.
    Capacity,
    /// An attempt of another member holds the attempt id there.
    AttemptIdInUse,
}

/// How often the submit of an attempt was sent before the one that was just
/// answered, as recorded before each send (`None`: not known).
///
/// Exactly one copy ever left only when none was sent before. With one or
/// more before (answered or not: an unanswered send is counted too), or an
/// unknown count, a late copy may still arrive.
pub fn sent_once(sends_before: Option<u64>) -> bool {
    sends_before == Some(0)
}

/// Whether a worker's `inspect` answers that its admission window has room.
/// This is what ends the exclusion of a worker that refused a submit for
/// capacity (spec 24.4). A worker that does not say (`None`) is not held
/// back.
pub fn answers_room(admission: Option<&AdmissionWindow>) -> bool {
    admission.is_none_or(|window| window.has_room())
}

/// Whether nothing new is placed on a worker because its admission window
/// is full with the work of every member.
///
/// `refused`: it refused a submit for capacity and its `inspect` has not
/// answered room since. That alone keeps it out, whatever is counted: the
/// worker is the one that knows.
///
/// Otherwise, before anything is refused: the attempts of the other members
/// its `inspect` counted in this tick, plus what this parent holds there by
/// its own record now (`load`; the worker's count of this parent's attempts
/// is as old as the `inspect`, and a retire confirmed since has freed a
/// place). A worker that did not say (`None`) is not held back by this.
pub fn window_closed(refused: bool, admission: Option<&AdmissionWindow>, load: WorkerLoad) -> bool {
    let held = u64::from(load.active) + u64::from(load.pending);
    refused || admission.is_some_and(|window| window.foreign.saturating_add(held) >= window.limit)
}

/// Read the error a worker answered a submit with.
///
/// Only an answer that is about the attempt itself is final: its input is
/// invalid, or the worker holds the same attempt with another payload
/// (`payload_mismatch` says so by its typed reason). Every other code, a
/// fault of the worker, a conflict with something else it holds, a code
/// this version does not know, is no verdict on the attempt and never fails
/// the task. `OVERLOADED` with a reason that says the worker stored nothing
/// and will not take this attempt as it is (`unstored`, from its typed
/// reason) moves the task on to its next generation: at once when this send
/// was the only one (`sent_once`), after a retire otherwise.
pub fn submit_refusal(
    code: ErrorCode,
    payload_mismatch: bool,
    unstored: Option<Unstored>,
    sent_once: bool,
) -> Refusal {
    match (code, unstored) {
        (ErrorCode::Retired, _) => Refusal::Tombstoned,
        (ErrorCode::StaleEpoch, _) => Refusal::Fenced,
        (ErrorCode::InvalidInput, _) => Refusal::Never,
        (ErrorCode::Conflict, _) if payload_mismatch => Refusal::Never,
        (ErrorCode::Overloaded, Some(why)) if sent_once => Refusal::Close(why),
        (ErrorCode::Overloaded, Some(why)) => Refusal::Replace(why),
        _ => Refusal::Later,
    }
}

/// How the attempt stands on its worker after a retire was answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// The worker holds only the tombstone: the attempt never arrived.
    Never,
    /// The attempt is terminal there, with this outcome.
    With(Outcome),
    /// No answer, or one that says neither of the above.
    Unknown,
}

/// What the answer to a retire means for the parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetireVerdict {
    /// Never started, or stopped without completing: the retire is
    /// confirmed and the task may be placed again.
    Confirmed,
    /// The command ran to an end of its own, before the retire or while it
    /// was carried out: its result stands and the task is not placed again.
    Adopt,
    /// The worker has not stopped it yet. The attempt keeps its task and
    /// its slot.
    Wait,
    /// The worker says it is over, and how it ended is not known: the
    /// attempt is kept as `unknown`.
    Unknown,
}

/// The attempt is judged by how it ended, not by which word the retire was
/// answered with. The command may end on its own between the worker's look
/// and its stop (answered `stopped`), and a retire whose first answer was
/// lost is answered `already_terminal` the second time: all of these must
/// come to the conclusion the outcome gives.
pub fn retire_verdict(status: RetireStatus, ended: Ended) -> RetireVerdict {
    match (status, ended) {
        (RetireStatus::Unconfirmed, _) => RetireVerdict::Wait,
        (_, Ended::Unknown) => RetireVerdict::Unknown,
        (_, Ended::With(outcome)) => {
            if ended_on_its_own(outcome) {
                RetireVerdict::Adopt
            } else {
                RetireVerdict::Confirmed
            }
        }
        (RetireStatus::NotStarted, Ended::Never) => RetireVerdict::Confirmed,
        // Stopped or ended, and yet not there: the two answers contradict.
        (RetireStatus::Stopped | RetireStatus::AlreadyTerminal, Ended::Never) => {
            RetireVerdict::Unknown
        }
    }
}

/// How many times the lease of a task's attempts may run out for each kind
/// of loss before the task ends as `interrupted` as it is (a task that is
/// placed again for it each time would never end if the fault is lasting).
/// Nothing ran in an attempt that lost its lease before the start, so a few
/// more are allowed than for a command that was stopped half-way.
pub const fn lease_loss_replaces(loss: LeaseLoss) -> u32 {
    match loss {
        LeaseLoss::BeforeStart => 3,
        LeaseLoss::WhileRunning => 1,
    }
}

/// An attempt a worker ended as `interrupted` because its lease ran out: the
/// coordinator did not renew it in time. That is a fault of the
/// infrastructure, not a result of the command, so the task is placed
/// again (at most [`lease_loss_replaces`] times) instead of ending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseLoss {
    /// The lease ran out before the command started.
    BeforeStart,
    /// The command was stopped because its lease ran out.
    WhileRunning,
}

impl LeaseLoss {
    /// The word kept with the retire and in the event that says why.
    pub const fn word(self) -> &'static str {
        match self {
            LeaseLoss::BeforeStart => "lease_lost_before_start",
            LeaseLoss::WhileRunning => "lease_lost_while_running",
        }
    }
}

/// Whether what a worker reports of an attempt is a lease loss: terminal,
/// `interrupted`, and the worker gave exactly the reason it has for that.
pub fn lease_loss(
    state: AttemptState,
    outcome: Option<Outcome>,
    failure_reason: Option<&str>,
) -> Option<LeaseLoss> {
    use crate::worker::agent::{LEASE_EXPIRED_BEFORE_START, LEASE_EXPIRED_WHILE_RUNNING};
    if state != AttemptState::Terminal || outcome != Some(Outcome::Interrupted) {
        return None;
    }
    match failure_reason {
        Some(r) if r == LEASE_EXPIRED_BEFORE_START => Some(LeaseLoss::BeforeStart),
        Some(r) if r == LEASE_EXPIRED_WHILE_RUNNING => Some(LeaseLoss::WhileRunning),
        _ => None,
    }
}

/// The command ran to an end of its own (`cancelled` and `interrupted` are
/// stops from outside).
pub fn ended_on_its_own(outcome: Outcome) -> bool {
    matches!(
        outcome,
        Outcome::Succeeded | Outcome::Failed | Outcome::TimedOut
    )
}

/// Whether an attempt that was just placed may be sent: not when a cancel or
/// a retire for it was recorded in the meantime (those are delivered first,
/// by the next look at it).
pub fn may_send(facts: Facts) -> bool {
    !facts.cancel_requested && !facts.retire_requested
}

/// What a worker that cannot be given a CI task lacks, as a placement
/// records it for the worker it left out.
pub fn unmet_ci(spec: &super::TaskSpec, link: &dyn super::WorkerLink) -> Option<&'static str> {
    if let Some(reason) = missing_ci_feature(
        spec,
        link.ci_task_negotiated(),
        link.ci_discovery_negotiated(),
    ) {
        return Some(reason);
    }
    if spec
        .ci
        .as_ref()
        .is_some_and(|ci| ci.task.dispatch.is_some())
        && !link.matrix_dispatch_negotiated()
    {
        return Some("protocol feature ci_matrix_dispatch_v1");
    }
    if spec
        .ci
        .as_ref()
        .is_some_and(|ci| ci.task.artifact_workflow.is_some())
        && !link.workflow_artifacts_negotiated()
    {
        return Some("protocol feature ci_workflow_artifacts_v1");
    }
    None
}

pub const DISCOVERY_UNMET: &str = "protocol feature ci_discovery_v1";
pub const CI_TASK_UNMET: &str = "protocol feature ci_task_v1";

/// How a worker answered the frozen toolchain question of a task, as one
/// placement pass keeps it.
#[derive(Debug, Clone, Copy)]
pub enum ToolchainVerdict<'a> {
    /// It provides the task's frozen bundle.
    Eligible,
    /// It refused, and said why.
    Refused(&'a crate::error::ApiError),
    /// Asked and silent, or not asked before the deadline: no answer.
    Silent,
    /// It answered with another bundle, or was not asked.
    Other,
}

/// Whether a placement may give `spec` to a worker that reports
/// `capabilities` (`None`), or the lines it records for leaving the worker
/// out. `unmet_ci` is [`unmet_ci`] of the worker's link. The one rule of a
/// placement and of `ci plan --placement` (spec 22.1), so the preview never
/// disagrees with dispatch.
pub fn capability_unmet(
    spec: &super::TaskSpec,
    capabilities: Option<&crate::toolchain::capability::WorkerCapabilities>,
    unmet_ci: Option<&str>,
    toolchain: ToolchainVerdict<'_>,
) -> Option<Vec<String>> {
    use crate::toolchain::{capability, envdiff};
    let eligible = matches!(toolchain, ToolchainVerdict::Eligible);
    let requires = &spec.requirements.requires;
    let native = capability::missing_with_installable(
        &spec.requirements,
        capabilities,
        spec.toolchains.as_ref(),
    );
    if unmet_ci.is_none() && (spec.toolchains.is_none() || eligible) && native.is_empty() {
        return None;
    }
    if let Some(why) = unmet_ci {
        return Some(vec![why.to_string()]);
    }
    // What it lacks that the frozen toolchain does not serve (a setup tool
    // without the rust it installs with, a component of another rust
    // version included): a tool the bundle activates is not named here, so
    // the worker's answer for the bundle is said instead.
    let mut unmet = envdiff::with_steps(native, requires, capabilities);
    // Left out by the frozen toolchain alone (nothing else is unmet, so the
    // early return above leaves a bundle that is not eligible): the worker's
    // own reason when it refused, else name what it asks for.
    if unmet.is_empty() {
        if let ToolchainVerdict::Refused(e) = toolchain {
            unmet.push(format!("worker refused: {}", e.message));
        } else {
            let silent = matches!(toolchain, ToolchainVerdict::Silent);
            let asked = spec.toolchains.iter().flat_map(|b| &b.frozen.requirements);
            unmet.extend(asked.map(|r| match silent {
                true => format!("toolchain {} not answered in time", r.describe()),
                false => format!("toolchain {} unavailable", r.describe()),
            }));
        }
    }
    Some(unmet)
}

/// Is a worker left out of the placement of `spec` because the task is a CI
/// task and its connection did not negotiate `ci_task_v1`?
pub fn lacks_ci_task(spec: &super::TaskSpec, negotiated: bool) -> bool {
    spec.ci.is_some() && !negotiated
}

pub fn missing_ci_feature(
    spec: &super::TaskSpec,
    ci: bool,
    discovery: bool,
) -> Option<&'static str> {
    if lacks_ci_task(spec, ci) {
        return Some(CI_TASK_UNMET);
    }
    (spec
        .ci
        .as_ref()
        .is_some_and(|s| crate::wire::requires_discovery_feature(&s.task))
        && !discovery)
        .then_some(DISCOVERY_UNMET)
}

/// The result of a CI task is one more required artifact of its attempt: do
/// the declarations of the task leave room for it?
pub fn ci_declarations_fit(artifacts: usize, outputs: usize) -> bool {
    artifacts.saturating_add(outputs) < crate::outputs::MAX_OUTPUTS
}

/// Why a worker is left out of the placement of a task of `run` although
/// it is attached: it did not take the input of the run. A worker where the
/// input is ready was not refused (a refusal that is still listed is stale).
pub fn input_refusal(
    ready: bool,
    refusals: Vec<(crate::ids::RunId, String)>,
    run: &crate::ids::RunId,
) -> Option<String> {
    if ready {
        return None;
    }
    refusals
        .into_iter()
        .find(|(refused, _)| refused == run)
        .map(|(_, why)| why)
}

/// The key a queued task's earlier durations are found by
/// (`ci.duration_key` of its spec).
pub fn duration_key(spec: &serde_json::Value) -> Option<&str> {
    spec.pointer("/ci/duration_key").and_then(|v| v.as_str())
}

/// The order the tasks of one submission are queued in, which is the order
/// they are placed in (spec 配置の手順 1): by the length of the longest chain
/// of work that starts with each task (its own measured duration plus the
/// longest such chain of the tasks that need it, see [`critical_paths`]),
/// longest first; then the tasks with no measured duration on any chain.
/// Among chains of the same length, and among those with no measure (the
/// first run of a workflow, or one whose durations aged out), the task that
/// more tasks wait for goes first ([`dependents`]): a build that four test
/// shards need takes the fastest worker before a job nothing needs. The sort
/// is stable, so what is still equal keeps the order given (the workflow's).
pub fn longest_first<T>(
    tasks: &mut Vec<(T, serde_json::Value)>,
    durations: &std::collections::BTreeMap<String, u64>,
) {
    let specs: Vec<&serde_json::Value> = tasks.iter().map(|(_, spec)| spec).collect();
    let paths = critical_paths(&specs, durations);
    let waiting = dependents(&specs);
    let mut ranked: Vec<_> = std::mem::take(tasks)
        .into_iter()
        .zip(paths.into_iter().zip(waiting))
        .collect();
    ranked.sort_by_key(|(_, (path, waiting))| {
        std::cmp::Reverse((path.map(|ms| ms.saturating_add(1)), *waiting))
    });
    tasks.extend(ranked.into_iter().map(|(task, _)| task));
}

/// For each task, the tasks of the submission that need it (`ci.depends_on`,
/// by the plan's task id `ci.task.task_id`), by their position.
fn successors(specs: &[&serde_json::Value]) -> Vec<Vec<usize>> {
    let ids: Vec<Option<&str>> = specs
        .iter()
        .map(|spec| spec.pointer("/ci/task/task_id").and_then(|v| v.as_str()))
        .collect();
    let mut successors: Vec<Vec<usize>> = vec![Vec::new(); specs.len()];
    for (at, spec) in specs.iter().enumerate() {
        let needs = spec.pointer("/ci/depends_on").and_then(|v| v.as_array());
        for need in needs.into_iter().flatten().filter_map(|v| v.as_str()) {
            for (before, id) in ids.iter().enumerate() {
                if *id == Some(need) {
                    successors[before].push(at);
                }
            }
        }
    }
    successors
}

/// For each task, how many other tasks of the submission cannot start until
/// it ends: those that need it, and those that need them, each counted once.
/// A cycle (not in a valid plan) does not count a task as its own.
pub fn dependents(specs: &[&serde_json::Value]) -> Vec<usize> {
    let successors = successors(specs);
    (0..specs.len())
        .map(|start| {
            let mut seen = vec![false; specs.len()];
            let mut stack = successors[start].clone();
            while let Some(at) = stack.pop() {
                if !std::mem::replace(&mut seen[at], true) {
                    stack.extend(&successors[at]);
                }
            }
            seen[start] = false;
            seen.iter().filter(|s| **s).count()
        })
        .collect()
}

/// For each task, the length of the longest chain of work that starts with
/// it: its own measured duration (none counts 0) plus the longest chain of
/// the tasks that depend on it (`ci.depends_on`, by the plan's task id
/// `ci.task.task_id`), `None` when no task on any such chain has a measured
/// duration. A task that starts a long chain is placed before a longer
/// single job: its successors cannot start until it ends. A name that is no
/// task of the submission is not followed; a cycle (not in a valid plan) is
/// followed at most once around per task.
pub fn critical_paths(
    specs: &[&serde_json::Value],
    durations: &std::collections::BTreeMap<String, u64>,
) -> Vec<Option<u64>> {
    let own: Vec<Option<u64>> = specs
        .iter()
        .map(|spec| {
            duration_key(spec)
                .and_then(|key| durations.get(key))
                .copied()
        })
        .collect();
    let successors = successors(specs);
    // Each pass lengthens every chain by one more task: as many passes as
    // there are tasks reach the end of the longest chain of a DAG.
    let mut path = own.clone();
    for _ in 0..specs.len() {
        for at in 0..specs.len() {
            let tail = successors[at].iter().filter_map(|s| path[*s]).max();
            path[at] = match (own[at], tail) {
                (None, None) => None,
                (mine, tail) => Some(mine.unwrap_or(0).saturating_add(tail.unwrap_or(0))),
            };
        }
    }
    path
}

/// The work a forecast is asked for: the commands of the task, or for a CI
/// task the commands its plan says it starts (one node per step, in order).
#[cfg(test)]
pub fn workload_of_spec(
    attempt_id: &crate::ids::AttemptId,
    spec: &super::TaskSpec,
    ready_delay_ms: Option<u64>,
) -> crate::wire::WorkloadPlan {
    workload_for_os(attempt_id, spec, ready_delay_ms, None)
}

pub fn workload_for_os(
    attempt_id: &crate::ids::AttemptId,
    spec: &super::TaskSpec,
    ready_delay_ms: Option<u64>,
    os: Option<&str>,
) -> crate::wire::WorkloadPlan {
    match &spec.ci {
        Some(ci) => {
            let (steps, keys) = ci.steps_on(os);
            let mut workload = crate::scheduler::ci_workload_of(
                attempt_id,
                &spec.plan_digest,
                steps,
                ready_delay_ms,
            );
            for (node, key) in workload.nodes.iter_mut().zip(keys) {
                node.ci_history_key.clone_from(key);
            }
            workload
        }
        None => crate::scheduler::workload_of(
            attempt_id,
            &spec.plan_digest,
            &spec.commands,
            ready_delay_ms,
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(active: u32, pending: u32) -> WorkerLoad {
        WorkerLoad { active, pending }
    }

    #[test]
    fn only_an_interrupted_end_with_the_leases_own_reason_is_a_lease_loss() {
        use crate::worker::agent::{LEASE_EXPIRED_BEFORE_START, LEASE_EXPIRED_WHILE_RUNNING};
        let t = AttemptState::Terminal;
        let i = Some(Outcome::Interrupted);
        assert_eq!(
            lease_loss(t, i, Some(LEASE_EXPIRED_BEFORE_START)),
            Some(LeaseLoss::BeforeStart)
        );
        assert_eq!(
            lease_loss(t, i, Some(LEASE_EXPIRED_WHILE_RUNNING)),
            Some(LeaseLoss::WhileRunning)
        );
        // Not the lease: another reason, none, or a result of the command.
        assert_eq!(lease_loss(t, i, Some("agent_prepare_failed: x")), None);
        // A lease ended on purpose (rekey, send-key, retired identity).
        assert_eq!(
            lease_loss(t, i, Some(crate::worker::agent::LEASE_ENDED_BEFORE_START)),
            None
        );
        assert_eq!(lease_loss(t, i, None), None);
        for outcome in [Outcome::Failed, Outcome::Cancelled, Outcome::Succeeded] {
            assert_eq!(
                lease_loss(t, Some(outcome), Some(LEASE_EXPIRED_WHILE_RUNNING)),
                None
            );
        }
        assert_eq!(lease_loss(t, None, Some(LEASE_EXPIRED_BEFORE_START)), None);
        assert_eq!(
            lease_loss(AttemptState::Active, i, Some(LEASE_EXPIRED_BEFORE_START)),
            None
        );
        // The words are stored with the retire and read back by the query.
        // black_box keeps the calls at run time: a const fn called with a
        // constant may be folded at compile time, past a mutation switch.
        let word = |loss: LeaseLoss| std::hint::black_box(loss).word();
        assert_eq!(word(LeaseLoss::BeforeStart), "lease_lost_before_start");
        assert_eq!(word(LeaseLoss::WhileRunning), "lease_lost_while_running");
        assert_eq!(lease_loss_replaces(LeaseLoss::WhileRunning), 1);
        assert_eq!(lease_loss_replaces(LeaseLoss::BeforeStart), 3);
    }

    fn limits(max_active_task: u32, prefetch_per_worker: u32) -> Limits {
        Limits {
            max_active_task,
            prefetch_per_worker,
        }
    }

    pub(super) fn task_spec(ci: bool) -> crate::coordinator::TaskSpec {
        let digest = crate::ids::Digest::of_bytes(b"plan");
        crate::coordinator::TaskSpec {
            ci: ci.then(|| crate::coordinator::CiSpec {
                skipped_on: Default::default(),
                history_keys: Vec::new(),
                duration_key: None,
                depends_on: Vec::new(),
                repository: None,
                dynamic_origin: false,
                core_outcome: None,
                matrix: None,
                shard_retry_forbidden: false,
                shard_preferred_worker: None,
                task: crate::wire::CiTask {
                    verify_shard_version: false,
                    artifact_workflow: None,
                    dispatch: None,
                    plan_digest: digest.clone(),
                    task_id: "ci.yml/build".into(),
                    inputs: serde_json::json!({"needs": {}}),
                },
                hold: false,
                steps: 1,
                unrunnable: None,
                unplaceable: None,
                shard_group: None,
                joined: false,
                join_failure: None,
                rerun: false,
                result_key: None,
                unit_key: None,
            }),
            toolchains: None,
            outputs: Vec::new(),
            requirements: Default::default(),
            in_place: false,
            local: false,
            setup: None,
            plan_digest: digest.clone(),
            manifest_digest: digest,
            commands: Vec::new(),
            command_timeout_ms: None,
            deadline_ms: None,
            resource_wait_timeout_ms: None,
            has_secret_bundle: false,
            artifacts: Vec::new(),
        }
    }

    #[test]
    fn placement_reports_the_first_required_ci_feature_the_worker_lacks() {
        use crate::coordinator::tests::Silent;
        use crate::wire::{
            CI_DISCOVERY_FEATURE, CI_TASK_FEATURE, MATRIX_DISPATCH_FEATURE,
            WORKFLOW_ARTIFACTS_FEATURE,
        };

        // Base CI support precedes discovery, matrix dispatch, and artifacts
        // when more than one required feature is absent from the worker.
        let features = [
            CI_TASK_FEATURE,
            CI_DISCOVERY_FEATURE,
            MATRIX_DISPATCH_FEATURE,
            WORKFLOW_ARTIFACTS_FEATURE,
        ];
        let subsets = |features: &[&'static str]| -> Vec<Vec<&'static str>> {
            (0..1usize << features.len())
                .map(|mask| {
                    features
                        .iter()
                        .enumerate()
                        .filter_map(|(index, feature)| {
                            (mask & (1 << index) != 0).then_some(*feature)
                        })
                        .collect()
                })
                .collect()
        };
        let optional_requirements = subsets(&features[1..]);
        for negotiated in subsets(&features) {
            let link = Silent::with_features(negotiated);
            assert_eq!(unmet_ci(&task_spec(false), &link), None);
            for optional in &optional_requirements {
                let mut spec = task_spec(true);
                let task = &mut spec.ci.as_mut().unwrap().task;
                task.verify_shard_version = optional.contains(&CI_DISCOVERY_FEATURE);
                task.dispatch = optional
                    .contains(&MATRIX_DISPATCH_FEATURE)
                    .then(|| serde_json::json!({}));
                task.artifact_workflow = optional
                    .contains(&WORKFLOW_ARTIFACTS_FEATURE)
                    .then(|| "ci.yml".into());
                let expected = std::iter::once(&CI_TASK_FEATURE)
                    .chain(optional)
                    .find(|feature| !link.features.contains(feature))
                    .map(|feature| format!("protocol feature {feature}"));
                assert_eq!(
                    unmet_ci(&spec, &link),
                    expected.as_deref(),
                    "optional {optional:?}, negotiated {:?}",
                    link.features
                );
            }
        }
    }

    #[test]
    fn a_version_bound_shard_requires_the_discovery_protocol_on_its_execution_worker() {
        let mut spec = task_spec(true);
        assert_eq!(missing_ci_feature(&spec, true, false), None);
        spec.ci.as_mut().unwrap().task.verify_shard_version = true;
        assert_eq!(
            missing_ci_feature(&spec, true, false),
            Some("protocol feature ci_discovery_v1")
        );
        assert_eq!(missing_ci_feature(&spec, true, true), None);
    }

    #[test]
    fn only_a_ci_task_is_kept_from_a_worker_that_did_not_negotiate_ci_tasks() {
        assert!(lacks_ci_task(&task_spec(true), false));
        assert!(!lacks_ci_task(&task_spec(true), true));
        assert!(!lacks_ci_task(&task_spec(false), false));
        assert!(!lacks_ci_task(&task_spec(false), true));
        assert_eq!(CI_TASK_UNMET, "protocol feature ci_task_v1");
    }

    #[test]
    fn a_worker_is_left_out_for_the_input_it_refused_only_while_it_is_not_ready() {
        let (a, b) = (crate::ids::RunId::generate(), crate::ids::RunId::generate());
        let refusals = || {
            vec![
                (a.clone(), "full".to_string()),
                (b.clone(), "part-way".to_string()),
            ]
        };
        assert_eq!(
            input_refusal(false, refusals(), &a).as_deref(),
            Some("full")
        );
        assert_eq!(
            input_refusal(false, refusals(), &b).as_deref(),
            Some("part-way")
        );
        assert_eq!(input_refusal(true, refusals(), &a), None);
        assert_eq!(input_refusal(false, Vec::new(), &a), None);
        let other = crate::ids::RunId::generate();
        assert_eq!(input_refusal(false, refusals(), &other), None);
    }

    #[test]
    fn the_declarations_of_a_ci_task_leave_room_for_its_result() {
        let max = crate::outputs::MAX_OUTPUTS;
        assert_eq!(max, 1024);
        assert!(ci_declarations_fit(0, 0));
        // 1023 declarations and the result are 1024.
        assert!(ci_declarations_fit(max - 2, 0));
        assert!(ci_declarations_fit(max - 1, 0));
        assert!(ci_declarations_fit(0, max - 1));
        assert!(ci_declarations_fit(1000, 23));
        assert!(!ci_declarations_fit(max, 0));
        assert!(!ci_declarations_fit(0, max));
        assert!(!ci_declarations_fit(1000, 24));
        assert!(!ci_declarations_fit(max + 1, 0));
        assert!(!ci_declarations_fit(1, max));
        assert!(!ci_declarations_fit(usize::MAX, 1));
        assert!(!ci_declarations_fit(usize::MAX, usize::MAX));
    }

    #[test]
    fn a_forecast_is_asked_for_the_steps_of_a_ci_task_or_the_commands_of_another() {
        let attempt = crate::ids::AttemptId::generate();
        let mut ci = task_spec(true);
        ci.ci.as_mut().unwrap().steps = 3;
        let plan = workload_of_spec(&attempt, &ci, Some(40));
        assert_eq!(
            plan,
            crate::scheduler::ci_workload_of(&attempt, &ci.plan_digest, 3, Some(40))
        );
        assert_eq!(plan.nodes.len(), 3);
        let info = ci.ci.as_mut().unwrap();
        let last = Some(crate::ids::Digest::of_bytes(b"final step"));
        info.history_keys = vec![None, None, last.clone()];
        info.skipped_on.insert("macos".into(), vec![1]);
        let filtered = workload_for_os(&attempt, &ci, Some(40), Some("macos"));
        assert_eq!(filtered.nodes.len(), 2);
        assert_eq!(filtered.nodes[1].ci_history_key, last);
        assert_eq!(
            workload_for_os(&attempt, &ci, None, Some("linux"))
                .nodes
                .len(),
            3
        );
        let plain = task_spec(false);
        assert_eq!(
            workload_of_spec(&attempt, &plain, None),
            crate::scheduler::workload_of(&attempt, &plain.plan_digest, &plain.commands, None)
        );
    }

    #[test]
    fn room_is_the_free_active_slots_plus_the_prefetch() {
        let l = limits(2, 1);
        assert!(has_room(load(0, 0), l));
        assert!(has_room(load(0, 2), l));
        assert!(!has_room(load(0, 3), l));
        assert!(has_room(load(1, 1), l));
        assert!(!has_room(load(1, 2), l));
        assert!(has_room(load(2, 0), l));
        assert!(!has_room(load(2, 1), l));
        assert!(!has_room(load(3, 0), l));
        assert!(!has_room(load(5, 0), l), "over the limit is not room");
        // No prefetch: only free active slots.
        assert!(has_room(load(1, 0), limits(2, 0)));
        assert!(!has_room(load(2, 0), limits(2, 0)));
        assert!(!has_room(load(0, 0), limits(0, 0)));
        assert!(has_room(load(0, 0), limits(0, 1)));
        // Neither sum wraps.
        assert!(!has_room(
            load(u32::MAX, u32::MAX),
            limits(u32::MAX, u32::MAX)
        ));
        assert!(has_room(load(u32::MAX, 0), limits(u32::MAX, 1)));
        assert!(has_room(load(1, u32::MAX), limits(u32::MAX, 2)));
        assert!(!has_room(load(1, u32::MAX), limits(u32::MAX, 1)));
    }

    #[test]
    fn the_stricter_limit_wins_field_by_field() {
        assert_eq!(limits(2, 1).stricter(limits(1, 3)), limits(1, 1));
        assert_eq!(limits(1, 3).stricter(limits(2, 1)), limits(1, 1));
        assert_eq!(limits(4, 0).stricter(limits(4, 0)), limits(4, 0));
    }

    fn facts(acked: bool, cancel_requested: bool, retire_requested: bool) -> Facts {
        Facts {
            acked,
            cancel_requested,
            retire_requested,
        }
    }

    const ANSWERS: [Answer; 5] = [
        Answer::Status(AttemptState::Active),
        Answer::Status(AttemptState::Terminal),
        Answer::NotFound,
        Answer::Tombstone,
        Answer::Unreachable,
    ];

    #[test]
    fn no_answer_keeps_the_attempt_unknown_whatever_was_asked_for() {
        for acked in [false, true] {
            for cancel in [false, true] {
                for retire in [false, true] {
                    let f = facts(acked, cancel, retire);
                    assert_eq!(next_step(f, Answer::Unreachable), Step::KeepUnknown);
                }
            }
        }
    }

    #[test]
    fn a_pending_retire_goes_first_on_every_answer() {
        for answer in ANSWERS {
            if answer == Answer::Unreachable {
                continue;
            }
            for acked in [false, true] {
                for cancel in [false, true] {
                    assert_eq!(
                        next_step(facts(acked, cancel, true), answer),
                        Step::Retire,
                        "{answer:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn an_attempt_the_worker_holds_is_followed_cancelled_or_settled() {
        for acked in [false, true] {
            for state in AttemptState::ALL {
                let plain = next_step(facts(acked, false, false), Answer::Status(state));
                let cancelled = next_step(facts(acked, true, false), Answer::Status(state));
                match state {
                    AttemptState::Terminal => {
                        assert_eq!(plain, Step::Settle);
                        assert_eq!(cancelled, Step::Settle);
                    }
                    AttemptState::Cancelling | AttemptState::Finalizing => {
                        assert_eq!(plain, Step::Follow);
                        assert_eq!(cancelled, Step::Follow, "{state:?} already stops");
                    }
                    _ => {
                        assert_eq!(plain, Step::Follow);
                        assert_eq!(cancelled, Step::Cancel, "{state:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn an_attempt_the_worker_does_not_hold_is_resent_only_while_unacknowledged() {
        assert_eq!(
            next_step(facts(false, false, false), Answer::NotFound),
            Step::Submit
        );
        assert_eq!(
            next_step(facts(true, false, false), Answer::NotFound),
            Step::KeepUnknown,
            "an acknowledged attempt that is gone is not started again"
        );
        // A cancel is delivered instead of a resend, then settled by the
        // tombstone it leaves.
        for acked in [false, true] {
            assert_eq!(
                next_step(facts(acked, true, false), Answer::NotFound),
                Step::Cancel
            );
            assert_eq!(
                next_step(facts(acked, true, false), Answer::Tombstone),
                Step::SettleCancelled
            );
            assert_eq!(
                next_step(facts(acked, false, false), Answer::Tombstone),
                Step::KeepUnknown
            );
        }
    }

    #[test]
    fn only_an_answer_about_the_attempt_itself_refuses_a_submit_for_good() {
        let whys = [
            None,
            Some(Unstored::Capacity),
            Some(Unstored::AttemptIdInUse),
        ];
        for code in ErrorCode::ALL {
            for mismatch in [false, true] {
                for why in whys {
                    for once in [false, true] {
                        let want = match (code, mismatch, why, once) {
                            (ErrorCode::Retired, _, _, _) => Refusal::Tombstoned,
                            (ErrorCode::StaleEpoch, _, _, _) => Refusal::Fenced,
                            (ErrorCode::InvalidInput, _, _, _) => Refusal::Never,
                            (ErrorCode::Conflict, true, _, _) => Refusal::Never,
                            (ErrorCode::Overloaded, _, Some(why), true) => Refusal::Close(why),
                            (ErrorCode::Overloaded, _, Some(why), false) => Refusal::Replace(why),
                            _ => Refusal::Later,
                        };
                        assert_eq!(
                            submit_refusal(code, mismatch, why, once),
                            want,
                            "{code:?} {mismatch} {why:?} {once}"
                        );
                    }
                }
            }
        }
        // A fault of the worker, or a conflict with something else it holds
        // (also one whose reason an older or newer peer did not name), is
        // not a verdict on the attempt.
        for code in [
            ErrorCode::Internal,
            ErrorCode::CommunicationUnknown,
            ErrorCode::Blocked,
            ErrorCode::NotImplemented,
            ErrorCode::ProtocolIncompatible,
            ErrorCode::NotFound,
            ErrorCode::Overloaded,
            ErrorCode::Conflict,
        ] {
            for once in [false, true] {
                assert_eq!(
                    submit_refusal(code, false, None, once),
                    Refusal::Later,
                    "{code:?}"
                );
            }
        }
        assert_eq!(
            submit_refusal(ErrorCode::Conflict, true, None, false),
            Refusal::Never
        );
        assert_eq!(
            submit_refusal(ErrorCode::Internal, true, None, false),
            Refusal::Later
        );
        // The reason belongs to `OVERLOADED`: under another code it says
        // nothing, and a plain `OVERLOADED` is sent again as before.
        for why in [Unstored::Capacity, Unstored::AttemptIdInUse] {
            assert_eq!(
                submit_refusal(ErrorCode::Overloaded, false, Some(why), true),
                Refusal::Close(why)
            );
            assert_eq!(
                submit_refusal(ErrorCode::Overloaded, false, Some(why), false),
                Refusal::Replace(why)
            );
            assert_eq!(
                submit_refusal(ErrorCode::Conflict, false, Some(why), true),
                Refusal::Later
            );
        }
    }

    #[test]
    fn only_a_first_send_that_was_answered_is_the_only_copy() {
        assert!(sent_once(Some(0)));
        // Sent before, answered or not; or not known (after a restart of a
        // database that did not count).
        assert!(!sent_once(Some(1)) && !sent_once(Some(2)) && !sent_once(Some(u64::MAX)));
        assert!(!sent_once(None));
    }

    #[test]
    fn a_window_is_closed_only_when_the_worker_said_it_is_full() {
        let window = |limit, own, foreign| AdmissionWindow {
            limit,
            used: own + foreign,
            own,
            foreign,
        };
        let load = |active, pending| WorkerLoad { active, pending };
        assert!(!window_closed(false, None, load(9, 9)));
        // The others' attempts and this parent's own fill it together.
        assert!(!window_closed(false, Some(&window(3, 0, 0)), load(0, 0)));
        assert!(!window_closed(false, Some(&window(3, 0, 2)), load(0, 0)));
        assert!(window_closed(false, Some(&window(3, 0, 3)), load(0, 0)));
        assert!(window_closed(false, Some(&window(3, 0, 4)), load(0, 0)));
        assert!(!window_closed(false, Some(&window(3, 1, 1)), load(1, 0)));
        assert!(window_closed(false, Some(&window(3, 1, 1)), load(1, 1)));
        assert!(window_closed(false, Some(&window(3, 1, 1)), load(0, 2)));
        assert!(window_closed(false, Some(&window(3, 0, 1)), load(2, 0)));
        assert!(window_closed(false, Some(&window(0, 0, 0)), load(0, 0)));
        // This parent's part is its own record now, not the worker's count
        // from the `inspect`: an attempt whose retire was confirmed since
        // has given its place back, and one placed since has taken one.
        assert!(!window_closed(false, Some(&window(1, 1, 0)), load(0, 0)));
        assert!(window_closed(false, Some(&window(2, 0, 1)), load(0, 1)));
        assert!(!window_closed(
            false,
            Some(&window(u64::MAX, 0, u64::MAX - 1)),
            load(0, 0)
        ));
        assert!(window_closed(
            false,
            Some(&window(u64::MAX, 0, u64::MAX)),
            load(1, 1)
        ));
        // A worker that refused for capacity stays out whatever is counted,
        // until its `inspect` answers room.
        assert!(window_closed(true, None, load(0, 0)));
        assert!(window_closed(true, Some(&window(3, 0, 0)), load(0, 0)));
        assert!(window_closed(true, Some(&window(3, 1, 2)), load(0, 0)));
        assert!(answers_room(None));
        assert!(answers_room(Some(&window(3, 0, 0))));
        assert!(answers_room(Some(&window(3, 1, 1))));
        assert!(!answers_room(Some(&window(3, 2, 1))));
        assert!(!answers_room(Some(&window(3, 3, 1))));
        assert!(!answers_room(Some(&window(0, 0, 0))));
    }

    #[test]
    fn a_retire_is_judged_by_how_the_attempt_ended_whatever_the_answer_was() {
        use Outcome::*;
        use RetireStatus::*;
        use RetireVerdict::{Adopt, Confirmed, Wait};
        let all = [Succeeded, Failed, Cancelled, TimedOut, Interrupted];
        // Not stopped yet: nothing else matters.
        assert_eq!(retire_verdict(Unconfirmed, Ended::Never), Wait);
        assert_eq!(retire_verdict(Unconfirmed, Ended::Unknown), Wait);
        for o in all {
            assert_eq!(retire_verdict(Unconfirmed, Ended::With(o)), Wait);
        }
        for status in [NotStarted, Stopped, AlreadyTerminal] {
            // How it ended is not known: never a reason to place it again.
            assert_eq!(
                retire_verdict(status, Ended::Unknown),
                RetireVerdict::Unknown
            );
            // The same conclusion for every word, also for `stopped` when
            // the command ended on its own while it was being stopped.
            assert_eq!(retire_verdict(status, Ended::With(Succeeded)), Adopt);
            assert_eq!(retire_verdict(status, Ended::With(Failed)), Adopt);
            assert_eq!(retire_verdict(status, Ended::With(TimedOut)), Adopt);
            assert_eq!(retire_verdict(status, Ended::With(Cancelled)), Confirmed);
            assert_eq!(retire_verdict(status, Ended::With(Interrupted)), Confirmed);
        }
        // Only a tombstone: it never arrived. Any other word contradicts.
        assert_eq!(retire_verdict(NotStarted, Ended::Never), Confirmed);
        assert_eq!(
            retire_verdict(Stopped, Ended::Never),
            RetireVerdict::Unknown
        );
        assert_eq!(
            retire_verdict(AlreadyTerminal, Ended::Never),
            RetireVerdict::Unknown
        );
        assert!(ended_on_its_own(Succeeded));
        assert!(ended_on_its_own(Failed));
        assert!(ended_on_its_own(TimedOut));
        assert!(!ended_on_its_own(Cancelled));
        assert!(!ended_on_its_own(Interrupted));
    }

    #[test]
    fn a_placed_attempt_is_sent_only_without_a_cancel_or_a_retire() {
        for acked in [false, true] {
            assert!(may_send(facts(acked, false, false)));
            assert!(!may_send(facts(acked, true, false)));
            assert!(!may_send(facts(acked, false, true)));
            assert!(!may_send(facts(acked, true, true)));
        }
    }

    /// Spec 配置の手順 1: measured jobs go first, longest first; the others
    /// keep the workflow's order after them; ties keep their order.
    #[test]
    fn a_submission_is_queued_longest_first() {
        let job = |name: &str, key: Option<&str>| {
            (
                name.to_string(),
                key.map_or_else(
                    || serde_json::json!({"ci": {}}),
                    |key| serde_json::json!({"ci": {"duration_key": key}}),
                ),
            )
        };
        let mut tasks = vec![
            job("test", Some("t")),
            job("msrv", None),
            job("wire", Some("w")),
            job("driver", Some("d")),
            job("coverage", None),
            job("shell", None),
            job("tie", Some("w2")),
        ];
        let durations = [("t", 400), ("w", 600), ("d", 800), ("w2", 600)]
            .map(|(k, v)| (k.to_string(), v))
            .into();
        longest_first(&mut tasks, &durations);
        let names: Vec<_> = tasks.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(
            names,
            ["driver", "wire", "tie", "test", "msrv", "coverage", "shell"]
        );
        // Without any measure the order is the workflow's.
        let mut tasks = vec![job("b", Some("b")), job("a", None), job("c", Some("c"))];
        longest_first(&mut tasks, &Default::default());
        let names: Vec<_> = tasks.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, ["b", "a", "c"]);
    }

    fn node(name: &str, key: Option<&str>, needs: &[&str]) -> (String, serde_json::Value) {
        let mut ci = serde_json::json!({"task": {"task_id": name}, "depends_on": needs});
        if let Some(key) = key {
            ci["duration_key"] = key.into();
        }
        (name.to_string(), serde_json::json!({ "ci": ci }))
    }

    fn durations(all: &[(&str, u64)]) -> std::collections::BTreeMap<String, u64> {
        all.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    }

    /// Spec 配置の手順 1: a task that starts a long chain of work goes
    /// before a single job that is longer than the task itself.
    #[test]
    fn a_submission_is_queued_by_the_longest_chain_each_task_starts() {
        // build (2 min) -> test (10 min) -> report (1 min); lint 5 min alone.
        let mut tasks = vec![
            node("lint", Some("l"), &[]),
            node("report", Some("r"), &["test"]),
            node("build", Some("b"), &[]),
            node("test", Some("t"), &["build"]),
        ];
        let times = durations(&[("l", 300), ("b", 120), ("t", 600), ("r", 60)]);
        let specs: Vec<&serde_json::Value> = tasks.iter().map(|(_, s)| s).collect();
        assert_eq!(
            critical_paths(&specs, &times),
            [Some(300), Some(60), Some(780), Some(660)]
        );
        longest_first(&mut tasks, &times);
        let names: Vec<_> = tasks.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, ["build", "test", "lint", "report"]);
    }

    #[test]
    fn a_chain_takes_its_longest_branch_and_unknown_parts_count_nothing() {
        let tasks = [
            // setup has no measure: its chain is that of its successors.
            node("setup", None, &[]),
            node("short", Some("s"), &["setup"]),
            node("long", Some("l"), &["setup"]),
            node("join", None, &["short", "long"]),
            // Names that are no task of the submission are not followed.
            node("alone", None, &["elsewhere"]),
            (
                "other".to_string(),
                serde_json::json!({"ci": {"depends_on": ["setup", 3]}}),
            ),
        ];
        let specs: Vec<&serde_json::Value> = tasks.iter().map(|(_, s)| s).collect();
        let times = durations(&[("s", 10), ("l", 40)]);
        assert_eq!(
            critical_paths(&specs, &times),
            [Some(40), Some(10), Some(40), None, None, None]
        );
        // A cycle ends after as many passes as there are tasks.
        let cycle = [node("a", Some("a"), &["b"]), node("b", Some("b"), &["a"])];
        let specs: Vec<&serde_json::Value> = cycle.iter().map(|(_, s)| s).collect();
        let times = durations(&[("a", 1), ("b", 2)]);
        assert_eq!(critical_paths(&specs, &times), [Some(6), Some(8)]);
        let one = [node("a", Some("a"), &["a"])];
        let specs: Vec<&serde_json::Value> = one.iter().map(|(_, s)| s).collect();
        assert_eq!(critical_paths(&specs, &times), [Some(2)]);
    }

    /// Without a measured duration on any chain (a workflow's first run),
    /// the build its test shards need still goes before the jobs nothing
    /// needs, however the workflow lists them.
    #[test]
    fn with_no_measure_the_task_more_tasks_wait_for_goes_first() {
        let mut tasks = vec![
            node("lint", None, &[]),
            node("docs", None, &[]),
            node("shard-1", None, &["build"]),
            node("shard-2", None, &["build"]),
            node("build", None, &[]),
            node("shard-3", None, &["build"]),
            node("report", None, &["shard-1", "shard-2", "shard-3"]),
            node("prepare", None, &[]),
            node("check", None, &["prepare"]),
        ];
        let specs: Vec<&serde_json::Value> = tasks.iter().map(|(_, s)| s).collect();
        assert_eq!(dependents(&specs), [0, 0, 1, 1, 4, 1, 0, 1, 0]);
        let times = durations(&[]);
        assert!(critical_paths(&specs, &times).iter().all(Option::is_none));
        longest_first(&mut tasks, &times);
        let names: Vec<_> = tasks.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(
            names,
            [
                "build", "shard-1", "shard-2", "shard-3", "prepare", "lint", "docs", "report",
                "check"
            ]
        );
        // A measured chain still goes before an unmeasured one, and equal
        // chains go by what waits for them.
        let mut tasks = vec![
            node("leaf", Some("x"), &[]),
            node("build", Some("x"), &[]),
            node("test", None, &["build"]),
            node("unmeasured", None, &[]),
            node("fan", None, &[]),
            node("after-fan", None, &["fan"]),
        ];
        longest_first(&mut tasks, &durations(&[("x", 100)]));
        let names: Vec<_> = tasks.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(
            names,
            ["build", "leaf", "fan", "test", "unmeasured", "after-fan"]
        );
        // A cycle counts each other task once and never the task itself.
        let cycle = [node("a", None, &["b"]), node("b", None, &["a"])];
        let specs: Vec<&serde_json::Value> = cycle.iter().map(|(_, s)| s).collect();
        assert_eq!(dependents(&specs), [1, 1]);
        let one = [node("a", None, &["a"])];
        let specs: Vec<&serde_json::Value> = one.iter().map(|(_, s)| s).collect();
        assert_eq!(dependents(&specs), [0]);
    }
}

#[cfg(test)]
mod capability_tests {
    use super::{capability_unmet, ToolchainVerdict};
    use crate::ids::Digest;
    use crate::toolchain::capability::{
        unmet_line, ExecutionRequirements, Requirement, WorkerCapabilities, FEATURE,
        SETUP_INSTALL_FEATURE, SETUP_TOOLS_FEATURE,
    };
    use crate::toolchain::versions::*;

    fn caps() -> WorkerCapabilities {
        WorkerCapabilities {
            disk_free_bytes: None,
            resource_budget: None,
            cpu_cores: None,
            memory_bytes: None,
            schema_version: 1,
            os: "macos".into(),
            arch: "aarch64".into(),
            profile: "default".into(),
            profile_digest: Digest::of_bytes(b"definition"),
            execution_uid: 1,
            protocol_versions: vec![1],
            profile_fingerprint: Digest::of_bytes(b"p"),
            tools: Default::default(),
            features: [
                FEATURE.into(),
                SETUP_TOOLS_FEATURE.into(),
                SETUP_INSTALL_FEATURE.into(),
            ]
            .into(),
            rustup: Vec::new(),
            installs: Vec::new(),
            path_tools: Vec::new(),
        }
    }
    fn node_bundle() -> crate::toolchain::contract::FrozenBundle {
        let scope = Scope::project("");
        crate::toolchain::contract::FrozenBundle::seal_exact(
            FrozenToolchains::freeze(
                Digest::of_bytes(b"source"),
                Digest::of_bytes(b"parent"),
                scope.clone(),
                &[Declaration {
                    tool: ToolId::parse("node").unwrap(),
                    constraint: Constraint::parse("20.0.0").unwrap(),
                    scope,
                    location: Location {
                        path: ".node-version".into(),
                        first_line: 1,
                        last_line: 1,
                    },
                }],
                &[],
                &Default::default(),
                MatchPolicy::Exact,
            )
            .unwrap(),
        )
        .unwrap()
    }
    fn spec(requires: Vec<Requirement>, bundle: bool) -> crate::coordinator::TaskSpec {
        let mut spec = super::tests::task_spec(true);
        spec.requirements = ExecutionRequirements {
            profile: None,
            requires,
        };
        spec.toolchains = bundle.then(node_bundle);
        spec
    }

    #[test]
    fn a_worker_that_has_everything_is_compatible() {
        let c = caps();
        let plain = spec(vec![], false);
        for answer in [ToolchainVerdict::Other, ToolchainVerdict::Silent] {
            assert_eq!(capability_unmet(&plain, Some(&c), None, answer), None);
        }
        let node = spec(vec![Requirement::Tool("node".into())], true);
        assert_eq!(
            capability_unmet(&node, Some(&c), None, ToolchainVerdict::Eligible),
            None
        );
    }

    #[test]
    fn a_missing_protocol_feature_is_the_only_reason() {
        let c = caps();
        let plain = spec(vec![], false);
        assert_eq!(
            capability_unmet(&plain, Some(&c), Some("feature x"), ToolchainVerdict::Other),
            Some(vec!["feature x".to_string()])
        );
        let node = spec(vec![Requirement::Tool("node".into())], true);
        assert_eq!(
            capability_unmet(
                &node,
                Some(&c),
                Some("feature x"),
                ToolchainVerdict::Eligible
            ),
            Some(vec!["feature x".to_string()])
        );
    }

    #[test]
    fn a_missing_tool_is_named_with_its_hint() {
        let c = caps();
        let node = Requirement::Tool("node".into());
        let unmet = capability_unmet(
            &spec(vec![node.clone()], false),
            Some(&c),
            None,
            ToolchainVerdict::Other,
        )
        .unwrap();
        assert_eq!(unmet[0], unmet_line(&node));
        assert_eq!(unmet.len(), 2);
        // Without a measured report nothing is met.
        let none = capability_unmet(
            &spec(vec![node], false),
            None,
            None,
            ToolchainVerdict::Other,
        )
        .unwrap();
        assert_eq!(none, ["worker_capabilities_v1 report unavailable"]);
    }

    #[test]
    fn a_frozen_toolchain_the_worker_does_not_provide_says_how_it_answered() {
        let c = caps();
        let task = spec(vec![], true);
        let requirement = node_bundle().frozen.requirements[0].describe();
        let refusal = crate::error::ApiError::new(crate::error::ErrorCode::Blocked, "no node");
        assert_eq!(
            capability_unmet(&task, Some(&c), None, ToolchainVerdict::Refused(&refusal)),
            Some(vec!["worker refused: no node".to_string()])
        );
        assert_eq!(
            capability_unmet(&task, Some(&c), None, ToolchainVerdict::Silent),
            Some(vec![format!(
                "toolchain {requirement} not answered in time"
            )])
        );
        assert_eq!(
            capability_unmet(&task, Some(&c), None, ToolchainVerdict::Other),
            Some(vec![format!("toolchain {requirement} unavailable")])
        );
    }

    /// A setup tool belt installs only with the rust the job sets up: the
    /// report alone would meet it, the placement does not.
    #[test]
    fn what_only_the_frozen_selection_leaves_unmet_is_named() {
        let c = caps();
        let setup = Requirement::Setup("cargo-nextest".into());
        let task = spec(vec![setup.clone()], false);
        assert_eq!(
            capability_unmet(&task, Some(&c), None, ToolchainVerdict::Other),
            Some(vec![unmet_line(&setup)])
        );
        let with_node = spec(vec![setup.clone()], true);
        assert_eq!(
            capability_unmet(&with_node, Some(&c), None, ToolchainVerdict::Eligible),
            Some(vec![unmet_line(&setup)])
        );
    }
}
