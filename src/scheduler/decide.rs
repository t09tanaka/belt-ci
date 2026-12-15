//! Which worker a task goes to, and why: the whole judgement, without I/O.
//!
//! The caller gathers the facts (who answered, what each worker forecast,
//! how old that answer is on a monotonic clock, what the parent holds on
//! each worker) and gets back a [`Decision`] that names the winner and
//! keeps everything that was compared, so the placement can be explained
//! later from the record alone.
//!
//! The rules (spec chapter 9):
//!
//! * A worker's predicted completion is its forecast for this task on top
//!   of its queue (transfer and setup are given to the worker as the delay
//!   before the task is ready, so they overlap the queue) plus the
//!   contention with the tasks the parent holds there ([`contention_ms`])
//!   plus collection. A fallback ranking is given the runtime the workers
//!   with a measured time recorded, when there is one.
//! * The compared value adds the priority correction.
//! * A worker without a number is `unknown`. It is never read as free: it
//!   is chosen only when no worker has a number.
//! * Values within the tie window of the smallest are "about the same";
//!   among those the order is priority, less waiting, less load held by
//!   the parent, warm cache, less to transfer, affinity, worker id.

use crate::error::{BlockedReason, ErrorCode};
use crate::forecast::plan::{validity, Validity};
use crate::ids::{AgentEpoch, PlanDigest, WorkerBootId, WorkerId};
use crate::wire::{ForecastField, ForecastResponse, RuntimeSource, Uncertainty};
use serde::{Deserialize, Serialize};

/// The numbers the judgement is tuned by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rules {
    /// What one step of priority is worth (`priority_step_seconds`).
    pub priority_step_ms: u64,
    /// Compared values this close to the smallest are about the same.
    pub tie_window_ms: u64,
    /// The parent's own limit on the age of a forecast; a worker's longer
    /// `ttl_ms` does not extend it.
    pub forecast_ttl_ms: u64,
}

/// Index of the transfer estimate in [`Costs::ms`].
pub const TRANSFER: usize = 0;
/// Index of the setup estimate in [`Costs::ms`].
pub const SETUP: usize = 1;
/// Index of the collection estimate in [`Costs::ms`].
pub const COLLECTION: usize = 2;

/// What the parent knows about putting this task on this worker, besides
/// the worker's own forecast. `None` is unknown, never zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Costs {
    /// Transfer, setup and collection, in that order.
    pub ms: [Option<u64>; 3],
    /// The part was unknown for this worker and known for another: it was
    /// given the worst known figure (see [`fill_costs`]).
    pub assumed: [bool; 3],
    pub transfer_bytes: Option<u64>,
    /// Whether the prepared state the task needs is there already.
    pub cache_warm: Option<bool>,
    /// The worker already holds work of the same run.
    pub affinity: bool,
}

/// Give every unknown part the worst figure any candidate has for it, so
/// that a worker the parent knows nothing about is not compared as if the
/// part were free. A part nobody knows stays unknown for all, and so does
/// not move the comparison.
pub fn fill_costs(all: &mut [Costs]) {
    for part in [TRANSFER, SETUP, COLLECTION] {
        let Some(worst) = all.iter().filter_map(|c| c.ms[part]).max() else {
            continue;
        };
        for c in all.iter_mut() {
            if c.ms[part].is_none() {
                c.ms[part] = Some(worst);
                c.assumed[part] = true;
            }
        }
    }
}

/// The delay before the task is ready on the worker: transfer and setup.
/// Unknown only when both are.
pub fn ready_delay_ms(c: &Costs) -> Option<u64> {
    match (c.ms[TRANSFER], c.ms[SETUP]) {
        (None, None) => None,
        (t, s) => Some(t.unwrap_or(0).saturating_add(s.unwrap_or(0))),
    }
}

/// Why a forecast answer is not used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unusable {
    /// Older than the worker's `ttl_ms` or the parent's own limit.
    Expired,
    /// The machine restarted since the worker was looked at.
    BootChanged,
    /// The agent restarted since the worker was looked at.
    EpochChanged,
    /// It is about another worker or another plan than was asked.
    NotAsked,
    /// The worker answered the question with an error.
    Refused,
}

/// What a worker's forecast says about this task, reduced to what the
/// judgement reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Outlook {
    /// A time the worker stands behind.
    pub finish_ms: Option<u64>,
    /// A fallback figure: for ordering only.
    pub ranking_ms: Option<u64>,
    /// When the fallback figure has the task start (its queue and ready
    /// delay): what [`decide`] keeps of it when it replaces the configured
    /// runtime with what other workers measured. Not written when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ranking_start_ms: Option<u64>,
    pub ready_ms: Option<u64>,
    pub wait_ms: Option<u64>,
    pub execution_ms: Option<u64>,
    pub source: RuntimeSource,
    pub conditional: bool,
    /// Why the worker gave no finish time.
    pub null_reason: Option<Uncertainty>,
    pub unusable: Option<Unusable>,
    /// How many attempts of other members the worker counted as demand in
    /// its answer (spec 24.5). Not written when there is none.
    #[serde(default, skip_serializing_if = "no_foreign_demand")]
    pub foreign_demand: u32,
}

fn no_foreign_demand(n: &u32) -> bool {
    *n == 0
}

fn is_zero_u32(n: &u32) -> bool {
    *n == 0
}

fn is_zero_u64(n: &u64) -> bool {
    *n == 0
}

/// How the demand of other members in a worker's forecast is shown, in a
/// placement reason and in an estimate; nothing when there is none.
pub fn foreign_demand_note(n: u32) -> String {
    match n {
        0 => String::new(),
        1 => " (includes 1 attempt of other members)".to_string(),
        n => format!(" (includes {n} attempts of other members)"),
    }
}

/// The reason a task that no worker could be chosen for waits, where one
/// reason says it all (`blocked_reason` of the event `task_waiting`): no
/// worker is able to run it, or a worker that could is full with the work
/// of every member (spec 24.4).
pub fn blocked_reason(decision: &Decision) -> Option<&'static str> {
    let all = |why: Exclusion| {
        !decision.excluded.is_empty() && decision.excluded.iter().all(|e| e.why == why)
    };
    if decision.winner.is_some() {
        None
    } else if all(Exclusion::CapabilityMismatch) {
        Some("no_compatible_worker")
    } else if decision
        .excluded
        .iter()
        .any(|e| e.why == Exclusion::Capacity)
    {
        Some("capacity")
    } else {
        None
    }
}

/// Whether a task no worker could be chosen for can never be placed as
/// things stand, so it is failed instead of left waiting (spec 5): every
/// worker the parent knows (`workers`: those configured and those
/// connected) was looked at for the task and left out for a lasting
/// capability mismatch or, once it took an attempt of the task off for a
/// reason of its own, for refusing the task (`lasting`, decided from what each
/// worker reported or answered, never from time or counts). One worker that is not connected,
/// still receiving the input, full, draining, silent, or left out for a
/// reason that may pass, and the task waits.
pub fn unplaceable(
    decision: &Decision,
    workers: &std::collections::BTreeSet<WorkerId>,
    lasting: &std::collections::BTreeSet<WorkerId>,
) -> bool {
    decision.winner.is_none()
        && !workers.is_empty()
        && workers.iter().all(|w| {
            lasting.contains(w)
                && decision
                    .excluded
                    .iter()
                    .filter(|e| &e.worker_id == w)
                    .all(|e| {
                        matches!(
                            e.why,
                            Exclusion::CapabilityMismatch | Exclusion::RefusedTask
                        )
                    })
                && decision.excluded.iter().any(|e| &e.worker_id == w)
        })
}

/// The reason an [`unplaceable`] task fails with: each worker and what it
/// lacks, bounded as placement diagnostics are (4 workers, 4 lines each, 128
/// characters a line).
pub fn unplaceable_reason(decision: &Decision) -> String {
    let mut parts: Vec<String> = decision
        .excluded
        .iter()
        .take(4)
        .map(|e| {
            let mut lines: Vec<String> = e
                .unmet
                .iter()
                .take(4)
                .map(|line| line.chars().take(128).collect())
                .collect();
            if e.unmet.len() > 4 {
                lines.push(format!("{} more", e.unmet.len() - 4));
            }
            if lines.is_empty() && e.why == Exclusion::RefusedTask {
                lines.push("keeps refusing this task".to_string());
            }
            format!("{}: {}", e.worker_id, lines.join("; "))
        })
        .collect();
    if decision.excluded.len() > 4 {
        parts.push(format!("{} more workers", decision.excluded.len() - 4));
    }
    format!("no compatible worker: {}", parts.join(" | "))
}

/// What an `unmet` line says of a member that is configured and not
/// connected.
pub const NOT_CONNECTED: &str = "not connected";

/// What an `unmet` line says of a connected member that does not hold the
/// source of the run yet.
pub const SOURCE_PENDING: &str = "source not delivered yet";

/// Most workers a [`Decision::digest`] names in each list.
const DIGEST_WORKERS: usize = 16;

/// A decision that placed nothing, with every member of `workers` (those
/// configured and those connected) that it does not name added first as
/// [`Exclusion::Unreached`]: one not among `connected` with
/// [`NOT_CONNECTED`]. What the task waits for then names each member that
/// has not answered for it, ahead of the bounded diagnostics. A decision
/// with a winner is returned as it is.
pub fn with_unanswered(
    mut decision: Decision,
    workers: &std::collections::BTreeSet<WorkerId>,
    connected: &std::collections::BTreeSet<WorkerId>,
) -> Decision {
    if decision.winner.is_some() {
        return decision;
    }
    let silent: Vec<Excluded> = workers
        .iter()
        .filter(|w| !decision.excluded.iter().any(|e| &e.worker_id == *w))
        .map(|w| Excluded {
            unmet: match connected.contains(w) {
                true => Vec::new(),
                false => vec![NOT_CONNECTED.to_string()],
            },
            worker_id: w.clone(),
            why: Exclusion::Unreached,
        })
        .collect();
    decision.excluded.splice(0..0, silent);
    decision
}

impl Outlook {
    /// An answer that says nothing.
    pub fn unusable(why: Unusable) -> Outlook {
        Outlook {
            finish_ms: None,
            ranking_ms: None,
            ranking_start_ms: None,
            ready_ms: None,
            wait_ms: None,
            execution_ms: None,
            source: RuntimeSource::Unknown,
            conditional: false,
            null_reason: None,
            unusable: Some(why),
            foreign_demand: 0,
        }
    }
}

/// What a forecast was asked of: the worker as this tick's `inspect` saw
/// it, and the plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Asked<'a> {
    pub worker_id: &'a WorkerId,
    pub plan_digest: &'a PlanDigest,
    pub boot_id: &'a WorkerBootId,
    pub agent_epoch: AgentEpoch,
}

/// Read a forecast answer. `age_ms` is how long ago the question was sent,
/// on a monotonic clock. An answer that is not about what was asked, is too
/// old, or comes from a worker that restarted since it was looked at is not
/// used at all.
pub fn outlook_of(
    asked: &Asked<'_>,
    answer: &ForecastResponse,
    age_ms: u64,
    own_ttl_ms: u64,
) -> Outlook {
    if &answer.worker_id != asked.worker_id || &answer.target.plan_digest != asked.plan_digest {
        return Outlook::unusable(Unusable::NotAsked);
    }
    if age_ms >= own_ttl_ms {
        return Outlook::unusable(Unusable::Expired);
    }
    match validity(answer, age_ms, asked.agent_epoch, asked.boot_id) {
        Validity::Fresh => {}
        Validity::Expired => return Outlook::unusable(Unusable::Expired),
        Validity::BootChanged => return Outlook::unusable(Unusable::BootChanged),
        Validity::EpochChanged => return Outlook::unusable(Unusable::EpochChanged),
    }
    let t = &answer.target;
    Outlook {
        finish_ms: t.finish_in_ms,
        ranking_ms: t.ranking.and_then(|r| r.finish_in_ms),
        ranking_start_ms: t.ranking.and_then(|r| r.start_in_ms),
        ready_ms: t.ready_in_ms,
        wait_ms: t.queue_wait_after_ready_ms,
        execution_ms: t.execution_ms,
        source: t.runtime_source,
        conditional: t.conditional,
        null_reason: t.null_reasons.get(&ForecastField::FinishInMs).copied(),
        unusable: None,
        foreign_demand: answer.foreign_demand,
    }
}

/// A worker that may be given the task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub worker_id: WorkerId,
    pub priority: i64,
    /// The tasks the parent holds on the worker now.
    pub load: u32,
    /// The worker's active slots (`max_active_task`, the stricter of the
    /// parent's limit and the worker's): the tasks it runs at once, sharing
    /// its CPU and disk. 0 when not known: no contention is added.
    pub slots: u32,
    /// The logical cores the worker reported at `inspect`; `None` when it
    /// did not say. Scales the runtime other workers measured to this one
    /// (see [`measured_core_baseline`]).
    pub cores: Option<u32>,
    /// What waits in the worker's task-traffic-controller; `None` when the
    /// worker did not say (no queue is assumed: the same as before).
    pub traffic: Option<Traffic>,
    pub costs: Costs,
    pub outlook: Outlook,
}

/// The queue of a worker's task-traffic-controller, as far as a placement
/// reads it: the CPU `budget` and the weight of the commands that wait for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Traffic {
    pub budget: u32,
    pub queued_weight: u32,
}

/// Why a worker was not compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Exclusion {
    /// Another available worker holds fewer active legs of this matrix.
    MatrixSpread,
    CapabilityMismatch,
    /// It did not answer `inspect` in this tick (or used up its time).
    Unreached,
    /// It is connected, but the source of the run has not reached it (it is
    /// being sent, or has not been sent): a placement does not offer it the
    /// task yet. Over when the source is there.
    SourcePending,
    Draining,
    /// The parent holds as many tasks there as the limits allow.
    Full,
    /// It keeps refusing this task for a reason that will not pass there.
    RefusedTask,
    /// It did not answer the forecast in time.
    NoForecast,
    /// It did not take a submit earlier in this tick.
    NotTaking,
    /// It did not take the input of the run (why is in `unmet`): the frozen
    /// plan of a CI run it has no room for. Over when the input arrives.
    InputRefused,
    /// Its admission window is full with the attempts of every member (it
    /// said so in `inspect`, or refused a submit for it in this tick). Over
    /// when its `inspect` answers room again.
    Capacity,
    /// It has no capability report (it had one and lost it, or refused a
    /// submit for its environment with none): every task would be refused
    /// there. Over when its `inspect` carries a report again; the reason is
    /// in `unmet`. Not a capability mismatch: the task is not failed for it.
    Unreported,
    /// A reason a newer version wrote that this one does not know: read, never
    /// written, so that a list of tasks with a newer reason still parses
    /// while members are at different versions.
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Excluded {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unmet: Vec<String>,
    pub worker_id: WorkerId,
    pub why: Exclusion,
}

/// What kind of number a worker was compared by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Label {
    /// A time from recorded runs.
    Measured,
    /// A figure from the configured fallback: an order, not a time.
    Fallback,
    /// No number. Not free: only chosen when nobody has a number.
    Unknown,
}

/// The rule that separated the winner from the next of those about the same.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rule {
    Priority,
    LessWaiting,
    Load,
    Cache,
    Transfer,
    Affinity,
    ShardAssignment,
    WorkerId,
}

const RULES: [Rule; 6] = [
    Rule::Priority,
    Rule::LessWaiting,
    Rule::Load,
    Rule::Cache,
    Rule::Transfer,
    Rule::Affinity,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "rule")]
pub enum Why {
    NoCandidate,
    OnlyCandidate,
    /// Its compared value is the smallest, and no other is about the same.
    Earliest,
    /// Others were about the same; this rule chose.
    TieBreak(Rule),
    /// Work-stealing took the task's last attempt off another worker for
    /// this one (`coordinator::steal::follow`).
    Stolen,
}

/// One compared worker with everything the comparison used.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Compared {
    pub worker_id: WorkerId,
    pub priority: i64,
    pub load: u32,
    /// See [`Candidate::slots`]. Not written when unknown.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub slots: u32,
    pub costs: Costs,
    pub outlook: Outlook,
    pub label: Label,
    /// The priority correction added to the predicted completion.
    pub penalty_ms: u64,
    /// For a `fallback` figure while another worker has a measured time:
    /// the measured runtime of the others (the lower median) it was given
    /// in place of the configured one. Not written otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_ms: Option<u64>,
    /// The cores `baseline_ms` was scaled to: the others' runtimes were
    /// weighed by their cores and divided by this worker's. Not written when
    /// it was not scaled (a worker that did not say its cores).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_cores: Option<u32>,
    /// What running beside the tasks the parent holds there adds (see
    /// [`contention_ms`]). Part of `predicted_ms`; not written when 0.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub contention_ms: u64,
    /// The forecast's number plus contention plus collection. For a
    /// `fallback` label this orders workers; it is not a time to show.
    pub predicted_ms: Option<u64>,
    /// `predicted_ms` plus `penalty_ms`.
    pub compare_ms: Option<u64>,
    /// About the same as the smallest.
    pub tied: bool,
}

/// A placement decision, as recorded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decision {
    pub winner: Option<WorkerId>,
    pub why: Why,
    /// In the order of preference: the winner first.
    pub compared: Vec<Compared>,
    pub excluded: Vec<Excluded>,
    pub rules: Rules,
}

/// What a compared value holds besides the worker's own forecast: the
/// contention with the tasks the parent holds there, and the runtime other
/// workers measured that a fallback figure was given. Empty when neither.
pub fn correction_note(c: &Compared) -> String {
    let mut note = String::new();
    if c.contention_ms > 0 {
        note += &format!(
            " (+{}ms beside {} of {} slots)",
            c.contention_ms,
            c.load.min(c.slots),
            c.slots
        );
    }
    match (c.baseline_ms, c.baseline_cores) {
        (Some(ms), Some(cores)) => {
            note += &format!(" (runtime {ms}ms measured on other workers, scaled to {cores} cores)")
        }
        (Some(ms), None) => note += &format!(" (runtime {ms}ms measured on other workers)"),
        (None, _) => {}
    }
    note
}

pub(crate) fn word<T: Serialize>(t: &T) -> String {
    let value = serde_json::to_value(t).ok();
    let text = value.as_ref().and_then(|v| v.as_str());
    text.unwrap_or_default().to_string()
}

impl Decision {
    /// One line for a person. A measured worker shows its compared value as
    /// a time; a fallback figure is shown as a rank, never as a time.
    pub fn summary(&self) -> String {
        let head = match (&self.winner, self.why) {
            (Some(w), Why::OnlyCandidate) => format!("{w}: the only candidate"),
            (Some(w), Why::Earliest) => format!("{w}: earliest predicted completion"),
            (Some(w), Why::Stolen) => {
                format!("{w}: work-stealing took the task off another worker for it")
            }
            (Some(w), Why::TieBreak(rule)) => {
                format!("{w}: about the same as others, chosen by {}", word(&rule))
            }
            _ => "no worker can take it".to_string(),
        };
        let compared: Vec<String> = self
            .compared
            .iter()
            .map(|c| {
                let number = match (c.compare_ms, c.label) {
                    (Some(ms), Label::Measured) => format!("{}={}ms measured", c.worker_id, ms),
                    (Some(rank), _) => format!("{}=rank {} fallback", c.worker_id, rank),
                    (None, _) => format!("{}=unknown (not counted as free)", c.worker_id),
                };
                format!(
                    "{number}{}{}",
                    correction_note(c),
                    foreign_demand_note(c.outlook.foreign_demand)
                )
            })
            .collect();
        let excluded: Vec<String> = self
            .excluded
            .iter()
            .map(|e| format!("{} {}", e.worker_id, word(&e.why)))
            .collect();
        format!(
            "{head}; compared: [{}]; excluded: [{}]",
            compared.join(", "),
            excluded.join(", ")
        )
    }
}

impl Decision {
    /// What a placement keeps of this decision in its `attempt_placed` event:
    /// why the winner won, whether it held the source already, and for each
    /// worker compared its id, priority and compared value, and for each one
    /// left out its id and reason (the codes, not the `unmet` lines, which
    /// may name paths). At most [`DIGEST_WORKERS`] of each.
    pub fn digest(&self, winner_source_ready: bool) -> serde_json::Value {
        let compared: Vec<serde_json::Value> = self
            .compared
            .iter()
            .take(DIGEST_WORKERS)
            .map(|c| {
                serde_json::json!({
                    "worker": c.worker_id,
                    "priority": c.priority,
                    "label": word(&c.label),
                    "compare_ms": c.compare_ms,
                    "tied": c.tied,
                    "chosen": self.winner.as_ref() == Some(&c.worker_id),
                })
            })
            .collect();
        let excluded: Vec<serde_json::Value> = self
            .excluded
            .iter()
            .take(DIGEST_WORKERS)
            .map(|e| serde_json::json!({"worker": e.worker_id, "why": word(&e.why)}))
            .collect();
        serde_json::json!({
            "why": serde_json::to_value(self.why).unwrap_or_default(),
            "winner_source_ready": winner_source_ready,
            "compared": compared,
            "excluded": excluded,
            "more_compared": self.compared.len().saturating_sub(DIGEST_WORKERS),
            "more_excluded": self.excluded.len().saturating_sub(DIGEST_WORKERS),
        })
    }
}

fn label_of(o: &Outlook) -> Label {
    match (o.finish_ms, o.ranking_ms) {
        (Some(_), _) if o.source == RuntimeSource::Measured => Label::Measured,
        (None, None) => Label::Unknown,
        _ => Label::Fallback,
    }
}

/// The runtime of this task that the workers with a measured time measured:
/// the lower median of their `execution_ms`, `None` when none has one. A
/// worker that has never run the task is given it in place of the configured
/// fallback runtime (see [`number_of`]), so that a fixed figure per step does
/// not beat (or lose to) a time the others recorded.
fn measured_baseline(candidates: &[Candidate]) -> Option<u64> {
    let mut times: Vec<u64> = candidates
        .iter()
        .filter(|c| label_of(&c.outlook) == Label::Measured)
        .filter_map(|c| c.outlook.execution_ms)
        .collect();
    times.sort_unstable();
    times.get(times.len().checked_sub(1)? / 2).copied()
}

/// The same lower median, of the measured runtimes times the cores of the
/// worker that measured each: the work of the task in core-milliseconds.
/// `None` unless every worker with a measured runtime said its cores. A
/// worker that never ran the task is given this divided by its own cores
/// (see [`baseline_for`]), so that an 8-core worker is not given the time a
/// 12-core one measured and tied with it.
fn measured_core_baseline(candidates: &[Candidate]) -> Option<u128> {
    let mut work: Vec<u128> = candidates
        .iter()
        .filter(|c| label_of(&c.outlook) == Label::Measured)
        .filter_map(|c| Some((c.outlook.execution_ms?, c.cores)))
        .map(|(ms, cores)| Some(u128::from(ms) * u128::from(cores.filter(|n| *n > 0)?)))
        .collect::<Option<_>>()?;
    work.sort_unstable();
    work.get(work.len().checked_sub(1)? / 2).copied()
}

/// The runtime a worker with `cores` that never ran the task is given, and
/// the cores it was scaled to: the others' work in core-milliseconds over
/// its cores (rounded up) when both are known, the plain median otherwise.
fn baseline_for(
    plain: Option<u64>,
    work: Option<u128>,
    cores: Option<u32>,
) -> (Option<u64>, Option<u32>) {
    match (plain, work, cores.filter(|n| *n > 0)) {
        (Some(_), Some(work), Some(cores)) => {
            let ms = work.div_ceil(u128::from(cores));
            (Some(u64::try_from(ms).unwrap_or(u64::MAX)), Some(cores))
        }
        (plain, ..) => (plain, None),
    }
}

/// The number a worker is compared by, the part of it that is running the
/// task, and the baseline it was given. A fallback ranking with a start,
/// while another worker has a measured runtime, keeps its start (its queue
/// and ready delay) and runs for that runtime instead of the configured one.
/// A worker that measured the task itself, and answers `fallback` only for
/// unmeasured work queued ahead of it, keeps its own runtime: its ranking
/// already ends at its start plus that runtime.
fn number_of(o: &Outlook, label: Label, baseline: Option<u64>) -> (Option<u64>, u64, Option<u64>) {
    let number = o.finish_ms.or(o.ranking_ms);
    match (label, o.finish_ms, o.ranking_start_ms, baseline) {
        (Label::Fallback, None, Some(start), Some(runtime)) if o.execution_ms.is_none() => {
            (Some(start.saturating_add(runtime)), runtime, Some(runtime))
        }
        _ => (number, o.execution_ms.or(number).unwrap_or(0), None),
    }
}

/// How much longer a task runs on a worker because of the tasks the parent
/// already holds there: they share its CPU and disk. Of the `load` held,
/// at most `slots` run at once; each running task stretches the `busy_ms`
/// of this one (its run and its setup) by `1 / slots`, so a worker whose
/// slots are all taken runs it about twice as long, and an idle one (or one
/// whose slots are not known) as forecast. A worker that is a little faster
/// but busy therefore loses to an idle one, and a run's heavy tasks spread
/// over the workers instead of piling up on the fastest.
pub fn contention_ms(busy_ms: u64, load: u32, slots: u32) -> u64 {
    let running = u128::from(load.min(slots));
    let share = u128::from(busy_ms) * running / u128::from(slots.max(1));
    u64::try_from(share).unwrap_or(u64::MAX)
}

/// How much longer a task runs on a worker because commands already wait in
/// its task-traffic-controller for the CPU budget: the share of `busy_ms`
/// that the waiting weight is of the budget, at most `busy_ms` (a queue as
/// deep as the budget about doubles the run). `None` (the worker did not say)
/// adds nothing, so a worker that does not report is compared as before.
pub fn queue_ms(busy_ms: u64, traffic: Option<Traffic>) -> u64 {
    let Some(t) = traffic else { return 0 };
    let share = u128::from(busy_ms) * u128::from(t.queued_weight) / u128::from(t.budget.max(1));
    u64::try_from(share).map_or(busy_ms, |n| n.min(busy_ms))
}

/// The order among workers that are about the same, smaller first.
fn key(c: &Compared) -> [u64; 6] {
    let priority = i128::from(i64::MAX) - i128::from(c.priority);
    let cache = match c.costs.cache_warm {
        Some(true) => 0,
        None => 1,
        Some(false) => 2,
    };
    [
        u64::try_from(priority).unwrap_or(u64::MAX),
        c.outlook.wait_ms.unwrap_or(u64::MAX),
        u64::from(c.load),
        cache,
        c.costs.transfer_bytes.unwrap_or(u64::MAX),
        u64::from(!c.costs.affinity),
    ]
}

/// Choose a worker for one task.
pub fn decide(candidates: Vec<Candidate>, excluded: Vec<Excluded>, rules: Rules) -> Decision {
    decide_for_shard(candidates, excluded, rules, None)
}

pub fn decide_for_shard(
    candidates: Vec<Candidate>,
    mut excluded: Vec<Excluded>,
    rules: Rules,
    preferred: Option<&WorkerId>,
) -> Decision {
    excluded.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
    let top = candidates.iter().map(|c| c.priority).max().unwrap_or(0);
    let baseline = measured_baseline(&candidates);
    let work = measured_core_baseline(&candidates);
    let mut compared: Vec<Compared> = candidates
        .into_iter()
        .map(|c| {
            let steps = u64::try_from(i128::from(top) - i128::from(c.priority)).unwrap_or(0);
            let penalty_ms = steps.saturating_mul(rules.priority_step_ms);
            let label = label_of(&c.outlook);
            let (given, cores) = baseline_for(baseline, work, c.cores);
            let (number, execution, baseline_ms) = number_of(&c.outlook, label, given);
            let busy = execution.saturating_add(c.costs.ms[SETUP].unwrap_or(0));
            let contention =
                contention_ms(busy, c.load, c.slots).saturating_add(queue_ms(busy, c.traffic));
            let predicted_ms = number.map(|n| {
                n.saturating_add(contention)
                    .saturating_add(c.costs.ms[COLLECTION].unwrap_or(0))
            });
            Compared {
                label,
                penalty_ms,
                baseline_cores: baseline_ms.and(cores),
                baseline_ms,
                contention_ms: number.map_or(0, |_| contention),
                predicted_ms,
                compare_ms: predicted_ms.map(|p| p.saturating_add(penalty_ms)),
                tied: false,
                worker_id: c.worker_id,
                priority: c.priority,
                load: c.load,
                slots: c.slots,
                costs: c.costs,
                outlook: c.outlook,
            }
        })
        .collect();
    let smallest = compared.iter().filter_map(|c| c.compare_ms).min();
    for c in compared.iter_mut() {
        c.tied = match (smallest, c.compare_ms) {
            (Some(least), Some(ms)) => ms <= least.saturating_add(rules.tie_window_ms),
            // Nobody has a number: all are equally unknown.
            (None, _) => true,
            (Some(_), None) => false,
        };
    }
    // The tied first, by the tie rules; then by number; unknown last.
    compared.sort_by(|a, b| {
        let rank = |c: &Compared| {
            if c.tied {
                (false, key(c), 0)
            } else {
                (true, [0; 6], c.compare_ms.unwrap_or(u64::MAX))
            }
        };
        (rank(a), Some(&a.worker_id) != preferred, &a.worker_id).cmp(&(
            rank(b),
            Some(&b.worker_id) != preferred,
            &b.worker_id,
        ))
    });
    let tied = compared.iter().filter(|c| c.tied).count();
    let why = match compared.as_slice() {
        [] => Why::NoCandidate,
        [_] => Why::OnlyCandidate,
        [_, ..] if tied == 1 => Why::Earliest,
        [first, second, ..] => {
            let (a, b) = (key(first), key(second));
            let at = (0..RULES.len()).find(|i| a[*i] != b[*i]);
            let last = if preferred == Some(&first.worker_id) {
                Rule::ShardAssignment
            } else {
                Rule::WorkerId
            };
            Why::TieBreak(at.map_or(last, |i| RULES[i]))
        }
    };
    Decision {
        winner: compared.first().map(|c| c.worker_id.clone()),
        why,
        compared,
        excluded,
        rules,
    }
}

/// Whether an attempt whose submit a worker deferred should be taken off
/// that worker and placed elsewhere. `refused_before` says the worker gave
/// the same answer (the same [`refusal_key`]) for this attempt before: one
/// such answer may pass, the second means the worker keeps refusing.
///
/// Only reasons the worker itself named as its own count: it does not speak
/// the protocol, or it blocks the task for what it is (environment,
/// capability). A secret that is unavailable is missing on every worker
/// alike, a `BLOCKED` without a reason says nothing about the worker, and an
/// overloaded or faulty worker will take the same attempt later.
pub fn moves_elsewhere(
    code: ErrorCode,
    blocked: Option<BlockedReason>,
    refused_before: bool,
) -> bool {
    let lies_with_worker = match (code, blocked) {
        (ErrorCode::ProtocolIncompatible, _) => true,
        (ErrorCode::Blocked, Some(reason)) => match reason {
            BlockedReason::EnvironmentMismatch | BlockedReason::NoCompatibleWorker => true,
            BlockedReason::SecretUnavailable => false,
        },
        _ => false,
    };
    refused_before && lies_with_worker
}

/// What makes two refusals of a submit the same answer: the code and, for
/// `BLOCKED`, its reason. `BLOCKED` for a missing secret followed by
/// `BLOCKED` for the environment is two first answers, not one repeated.
pub fn refusal_key(code: ErrorCode, blocked: Option<BlockedReason>) -> String {
    match blocked {
        Some(reason) => format!("{code}/{}", word(&reason)),
        None => code.to_string(),
    }
}

impl Exclusion {
    /// Whether the exclusion holds until something is done about it, as
    /// opposed to one that describes a single tick (a worker that was full,
    /// slow or silent just now).
    pub fn lasts(self) -> bool {
        match self {
            Exclusion::RefusedTask
            | Exclusion::Draining
            | Exclusion::CapabilityMismatch
            | Exclusion::InputRefused
            | Exclusion::Capacity
            | Exclusion::Unreported => true,
            Exclusion::MatrixSpread
            | Exclusion::Unreached
            | Exclusion::SourcePending
            | Exclusion::Full
            | Exclusion::NoForecast
            | Exclusion::NotTaking
            | Exclusion::Unknown => false,
        }
    }
}

/// Whether two decisions that placed nothing say the same about why the task
/// waits: the same outcome and the same lasting exclusions. What changes
/// from tick to tick (who was full, who did not answer, the numbers) is not
/// news.
pub fn same_wait(a: &Decision, b: &Decision) -> bool {
    fn lasting(d: &Decision) -> Vec<&Excluded> {
        d.excluded.iter().filter(|e| e.why.lasts()).collect()
    }
    a.why == b.why && lasting(a) == lasting(b)
}

#[cfg(test)]
mod tests {

    fn excluded(worker: &str, why: Exclusion, unmet: &[&str]) -> Excluded {
        Excluded {
            unmet: unmet.iter().map(|s| s.to_string()).collect(),
            worker_id: WorkerId::parse(worker).unwrap(),
            why,
        }
    }

    fn ids(names: &[&str]) -> std::collections::BTreeSet<WorkerId> {
        names.iter().map(|n| WorkerId::parse(n).unwrap()).collect()
    }

    /// Every member a waiting decision has no word from is named first, as
    /// not connected when it is not: what the task waits for.
    #[test]
    fn a_waiting_decision_names_the_members_that_have_not_answered() {
        let decision = |excluded: Vec<Excluded>| Decision {
            winner: None,
            why: Why::NoCandidate,
            compared: vec![],
            excluded,
            rules: RULES_1S,
        };
        let refused = excluded("a", Exclusion::CapabilityMismatch, &["z"]);
        let named = with_unanswered(
            decision(vec![refused.clone()]),
            &ids(&["a", "b", "off"]),
            &ids(&["a", "b"]),
        );
        assert_eq!(
            named.excluded,
            [
                excluded("b", Exclusion::Unreached, &[]),
                excluded("off", Exclusion::Unreached, &[NOT_CONNECTED]),
                refused.clone(),
            ]
        );
        // Every member answered: nothing to add, and it is no less
        // unplaceable.
        let all = decision(vec![refused.clone()]);
        assert_eq!(
            with_unanswered(all.clone(), &ids(&["a"]), &ids(&["a"])),
            all
        );
        // A decision that placed the task is left as it is.
        let mut won = decision(vec![refused]);
        won.winner = Some(WorkerId::parse("a").unwrap());
        assert_eq!(
            with_unanswered(won.clone(), &ids(&["a", "off"]), &ids(&["a"])),
            won
        );
    }

    /// A task is unplaceable only when every known worker was left out for a
    /// lasting capability mismatch; one that is not connected, not looked
    /// at, or out for a passing reason keeps it waiting.
    #[test]
    fn a_task_is_unplaceable_only_when_every_worker_lacks_something_for_good() {
        let decision = |excluded: Vec<Excluded>| Decision {
            winner: None,
            why: Why::NoCandidate,
            compared: vec![],
            excluded,
            rules: RULES_1S,
        };
        let both = decision(vec![
            excluded(
                "a",
                Exclusion::CapabilityMismatch,
                &["Os(\"x\") unavailable"],
            ),
            excluded("b", Exclusion::CapabilityMismatch, &["worker refused: y"]),
        ]);
        assert!(unplaceable(&both, &ids(&["a", "b"]), &ids(&["a", "b"])));
        // b's mismatch may pass (a silent worker, the Docker engine).
        assert!(!unplaceable(&both, &ids(&["a", "b"]), &ids(&["a"])));
        // c is configured and not connected, or was not looked at.
        assert!(!unplaceable(
            &both,
            &ids(&["a", "b", "c"]),
            &ids(&["a", "b"])
        ));
        // b is out for another reason in the same pass.
        let mixed = decision(vec![
            excluded("a", Exclusion::CapabilityMismatch, &["z"]),
            excluded("b", Exclusion::Unreached, &[]),
        ]);
        assert!(!unplaceable(&mixed, &ids(&["a", "b"]), &ids(&["a", "b"])));
        assert!(!unplaceable(&decision(vec![]), &ids(&[]), &ids(&[])));
        // Only a's own exclusions count for a: b, out for another reason and
        // not among the workers, changes nothing.
        let other = decision(vec![
            excluded("a", Exclusion::CapabilityMismatch, &["z"]),
            excluded("b", Exclusion::Unreached, &[]),
        ]);
        assert!(unplaceable(&other, &ids(&["a"]), &ids(&["a"])));
        // a was not looked at: another worker's exclusion is not a's.
        // A worker that keeps refusing the task counts as left out for good
        // when it is among the lasting ones; one that is not does not.
        let refused = decision(vec![
            excluded("a", Exclusion::RefusedTask, &[]),
            excluded("b", Exclusion::CapabilityMismatch, &["z"]),
        ]);
        assert!(unplaceable(&refused, &ids(&["a", "b"]), &ids(&["a", "b"])));
        assert!(!unplaceable(&refused, &ids(&["a", "b"]), &ids(&["b"])));
        assert!(unplaceable_reason(&refused).contains("a: keeps refusing this task"));
        let not_a = decision(vec![excluded("b", Exclusion::CapabilityMismatch, &["z"])]);
        assert!(!unplaceable(&not_a, &ids(&["a"]), &ids(&["a"])));
        let mut won = decision(vec![excluded("a", Exclusion::CapabilityMismatch, &["z"])]);
        won.winner = Some(WorkerId::parse("b").unwrap());
        assert!(!unplaceable(&won, &ids(&["a"]), &ids(&["a"])));
        assert_eq!(
            unplaceable_reason(&both),
            "no compatible worker: a: Os(\"x\") unavailable | b: worker refused: y"
        );
        let many = decision(
            (0..6)
                .map(|n| excluded(&format!("w{n}"), Exclusion::CapabilityMismatch, &["m"; 6]))
                .collect(),
        );
        // Exactly at the bounds: nothing is said to be left out.
        let four = decision(
            (0..4)
                .map(|n| excluded(&format!("w{n}"), Exclusion::CapabilityMismatch, &["m"; 4]))
                .collect(),
        );
        let reason = unplaceable_reason(&four);
        assert!(reason.ends_with("w3: m; m; m; m"), "{reason}");
        assert!(!reason.contains("more"), "{reason}");
        let reason = unplaceable_reason(&many);
        assert!(
            reason.ends_with("w3: m; m; m; m; 2 more | 2 more workers"),
            "{reason}"
        );
    }
    use super::*;
    use crate::ids::Digest;
    use crate::wire::{Confidence, ForecastRanking, ForecastTarget, SchemaVersion};
    use std::collections::BTreeMap;

    const RULES_1S: Rules = Rules {
        priority_step_ms: 60_000,
        tie_window_ms: 1000,
        forecast_ttl_ms: 2000,
    };

    fn w(name: &str) -> WorkerId {
        WorkerId::parse(name).unwrap()
    }

    fn measured(finish: u64) -> Outlook {
        Outlook {
            finish_ms: Some(finish),
            ranking_ms: None,
            ranking_start_ms: None,
            ready_ms: Some(0),
            wait_ms: Some(0),
            execution_ms: Some(finish),
            source: RuntimeSource::Measured,
            conditional: false,
            null_reason: None,
            unusable: None,
            foreign_demand: 0,
        }
    }

    fn fallback(rank: u64) -> Outlook {
        Outlook {
            finish_ms: None,
            ranking_ms: Some(rank),
            execution_ms: None,
            source: RuntimeSource::Fallback,
            null_reason: Some(Uncertainty::NoHistory),
            ..measured(0)
        }
    }

    fn unknown() -> Outlook {
        Outlook {
            finish_ms: None,
            wait_ms: None,
            execution_ms: None,
            null_reason: Some(Uncertainty::Overrun),
            ..measured(0)
        }
    }

    fn cand(name: &str, outlook: Outlook) -> Candidate {
        Candidate {
            worker_id: w(name),
            priority: 0,
            load: 0,
            slots: 0,
            cores: None,
            traffic: None,
            costs: Costs::default(),
            outlook,
        }
    }

    fn order(d: &Decision) -> Vec<&str> {
        d.compared.iter().map(|c| c.worker_id.as_str()).collect()
    }

    #[test]
    fn a_decision_that_follows_work_stealing_says_so() {
        let mut d = run(vec![cand("w-a", Outlook::unusable(Unusable::Refused))]);
        d.why = Why::Stolen;
        assert_eq!(
            serde_json::to_value(d.why).unwrap(),
            serde_json::json!({"kind": "stolen"})
        );
        assert!(
            d.summary()
                .starts_with("w-a: work-stealing took the task off another worker for it"),
            "{}",
            d.summary()
        );
    }

    fn run(candidates: Vec<Candidate>) -> Decision {
        decide(candidates, vec![], RULES_1S)
    }

    #[test]
    fn the_smallest_predicted_completion_wins_whatever_the_order_given() {
        let all = vec![
            cand("w-a", measured(80_000)),
            cand("w-b", measured(50_000)),
            cand("w-c", measured(51_001)),
        ];
        let mut turned = all.clone();
        turned.reverse();
        let d = run(all);
        assert_eq!(d.winner, Some(w("w-b")));
        assert_eq!(d.why, Why::Earliest);
        assert_eq!(order(&d), ["w-b", "w-c", "w-a"]);
        assert_eq!(d.compared[0].predicted_ms, Some(50_000));
        assert_eq!(d.compared[0].compare_ms, Some(50_000));
        assert_eq!(d.compared[0].label, Label::Measured);
        assert!(d.compared[0].tied && !d.compared[1].tied && !d.compared[2].tied);
        assert_eq!(d.rules, RULES_1S);
        // The same facts in another order give the same decision.
        assert_eq!(run(turned), d);
    }

    #[test]
    fn nobody_and_one_alone_are_said_as_such() {
        let d = run(vec![]);
        assert_eq!((d.winner.clone(), d.why), (None, Why::NoCandidate));
        assert!(d.compared.is_empty());
        let d = run(vec![cand("w-a", unknown())]);
        assert_eq!((d.winner, d.why), (Some(w("w-a")), Why::OnlyCandidate));
    }

    #[test]
    fn collection_is_added_to_the_forecast_and_the_priority_correction_to_that() {
        let mut a = cand("w-a", measured(10_000));
        a.costs.ms[COLLECTION] = Some(5000);
        a.priority = -1;
        let mut b = cand("w-b", measured(74_999));
        b.priority = 1;
        let d = run(vec![a.clone(), b.clone()]);
        // w-a: 10 s + 5 s collection + 2 steps of 60 s = 135 s.
        let of = |d: &Decision, name: &str| {
            let c = d.compared.iter().find(|c| c.worker_id == w(name)).unwrap();
            (c.predicted_ms, c.penalty_ms, c.compare_ms)
        };
        assert_eq!(of(&d, "w-a"), (Some(15_000), 120_000, Some(135_000)));
        assert_eq!(of(&d, "w-b"), (Some(74_999), 0, Some(74_999)));
        assert_eq!((d.winner, d.why), (Some(w("w-b")), Why::Earliest));
        // More than the correction faster: the lower priority wins.
        b.outlook = measured(136_001);
        let d = run(vec![a, b]);
        assert_eq!((d.winner, d.why), (Some(w("w-a")), Why::Earliest));
        // Equal priorities correct nothing.
        let d = run(vec![cand("w-a", measured(1)), cand("w-b", measured(2))]);
        assert!(d.compared.iter().all(|c| c.penalty_ms == 0));
    }

    #[test]
    fn the_numbers_saturate_instead_of_wrapping() {
        let mut a = cand("w-a", measured(u64::MAX - 1));
        a.costs.ms[COLLECTION] = Some(10);
        a.priority = i64::MIN;
        let mut b = cand("w-b", measured(5));
        b.priority = i64::MAX;
        let rules = Rules {
            tie_window_ms: u64::MAX,
            ..RULES_1S
        };
        let d = decide(vec![a, b], vec![], rules);
        let last = &d.compared[1];
        assert_eq!(last.worker_id, w("w-a"));
        assert_eq!(last.predicted_ms, Some(u64::MAX));
        assert_eq!(last.penalty_ms, u64::MAX);
        assert_eq!(last.compare_ms, Some(u64::MAX));
        // The window saturates too: everything is about the same.
        assert!(d.compared.iter().all(|c| c.tied));
        assert_eq!(d.why, Why::TieBreak(Rule::Priority));
    }

    #[test]
    fn a_fallback_figure_orders_workers_and_is_labelled() {
        let d = run(vec![
            cand("w-a", fallback(90_000)),
            cand("w-b", fallback(30_000)),
            cand("w-c", measured(60_000)),
        ]);
        assert_eq!(order(&d), ["w-b", "w-c", "w-a"]);
        let labels: Vec<Label> = d.compared.iter().map(|c| c.label).collect();
        assert_eq!(labels, [Label::Fallback, Label::Measured, Label::Fallback]);
        assert_eq!(d.compared[0].compare_ms, Some(30_000));
        // A finish time on a runtime that was not measured is no measured one.
        let mut odd = measured(10);
        odd.source = RuntimeSource::Fallback;
        assert_eq!(label_of(&odd), Label::Fallback);
        // The time is preferred to the ranking when a worker gives both.
        let mut both = measured(10);
        both.ranking_ms = Some(99);
        assert_eq!(
            run(vec![cand("w-a", both)]).compared[0].predicted_ms,
            Some(10)
        );
    }

    #[test]
    fn a_worker_without_a_number_is_unknown_and_never_beats_one_with_a_number() {
        let d = run(vec![
            cand("w-a", unknown()),
            cand("w-b", measured(3_600_000)),
            cand("w-c", Outlook::unusable(Unusable::Expired)),
        ]);
        assert_eq!(d.winner, Some(w("w-b")));
        assert_eq!(d.why, Why::Earliest);
        assert_eq!(order(&d), ["w-b", "w-a", "w-c"]);
        for c in &d.compared[1..] {
            assert_eq!(c.label, Label::Unknown);
            assert_eq!((c.predicted_ms, c.compare_ms, c.tied), (None, None, false));
        }
        assert_eq!(
            d.compared[1].outlook.null_reason,
            Some(Uncertainty::Overrun)
        );
        assert_eq!(d.compared[2].outlook.unusable, Some(Unusable::Expired));
    }

    #[test]
    fn when_nobody_has_a_number_the_tie_rules_choose_and_say_so() {
        let mut a = cand("w-a", unknown());
        a.load = 2;
        let mut b = cand("w-b", unknown());
        b.load = 1;
        let d = run(vec![a, b, cand("w-c", unknown())]);
        assert_eq!(order(&d), ["w-c", "w-b", "w-a"]);
        assert_eq!(d.why, Why::TieBreak(Rule::Load));
        assert!(d.compared.iter().all(|c| c.tied && c.compare_ms.is_none()));
    }

    #[test]
    fn shard_speed_assignment_only_breaks_a_final_tie() {
        let a = cand("w-a", measured(1000));
        let b = cand("w-b", measured(1000));
        let target = w("w-b");
        let choose = |a, b| decide_for_shard(vec![a, b], vec![], RULES_1S, Some(&target));
        let decision = choose(a.clone(), b.clone());
        assert_eq!(decision.winner, Some(target.clone()));
        assert_eq!(decision.why, Why::TieBreak(Rule::ShardAssignment));
        let mut busy = b;
        busy.load = 1;
        assert_eq!(choose(a, busy).why, Why::TieBreak(Rule::Load));
    }

    /// Two workers that are about the same, differing in one fact.
    fn pair(f: impl FnOnce(&mut Candidate, &mut Candidate)) -> Decision {
        let mut a = cand("w-a", measured(10_000));
        let mut b = cand("w-b", measured(10_000));
        f(&mut a, &mut b);
        run(vec![a, b])
    }

    #[test]
    fn the_tie_rules_apply_in_their_order() {
        // Each rule alone prefers w-b; the worker id would prefer w-a.
        type Tweak = Box<dyn Fn(&mut Candidate, &mut Candidate)>;
        let rules: Vec<(Rule, Tweak)> = vec![
            (Rule::Priority, Box::new(|a, _| a.priority = -1)),
            (
                Rule::LessWaiting,
                Box::new(|a, _| a.outlook.wait_ms = Some(1)),
            ),
            (Rule::Load, Box::new(|a, _| a.load = 1)),
            (
                Rule::Cache,
                Box::new(|_, b| b.costs.cache_warm = Some(true)),
            ),
            (
                Rule::Transfer,
                Box::new(|a, b| {
                    a.costs.transfer_bytes = Some(2);
                    b.costs.transfer_bytes = Some(1);
                }),
            ),
            (Rule::Affinity, Box::new(|_, b| b.costs.affinity = true)),
        ];
        // The priority correction is switched off so that priority is a
        // tie rule only.
        let flat = Rules {
            priority_step_ms: 0,
            ..RULES_1S
        };
        for at in 0..rules.len() {
            let mut a = cand("w-a", measured(10_000));
            let mut b = cand("w-b", measured(10_000));
            (rules[at].1)(&mut a, &mut b);
            // Every later rule points the other way and must not matter.
            for later in &rules[at + 1..] {
                (later.1)(&mut b, &mut a);
            }
            let d = decide(vec![a, b], vec![], flat);
            assert_eq!(d.winner, Some(w("w-b")));
            assert_eq!(d.why, Why::TieBreak(rules[at].0));
        }
        let d = pair(|_, _| {});
        assert_eq!(
            (d.winner, d.why),
            (Some(w("w-a")), Why::TieBreak(Rule::WorkerId))
        );
    }

    #[test]
    fn unknown_facts_come_after_known_ones_in_a_tie() {
        // An unknown wait is after any known wait.
        let d = pair(|a, b| {
            a.outlook.wait_ms = None;
            b.outlook.wait_ms = Some(u64::MAX - 1);
        });
        assert_eq!(d.winner, Some(w("w-b")));
        // warm, then unknown, then cold.
        let d = pair(|a, _| a.costs.cache_warm = Some(false));
        assert_eq!(
            (d.winner, d.why),
            (Some(w("w-b")), Why::TieBreak(Rule::Cache))
        );
        let d = pair(|a, b| {
            a.costs.cache_warm = Some(false);
            b.costs.cache_warm = Some(true);
        });
        assert_eq!(d.winner, Some(w("w-b")));
        // An unknown amount to transfer is after any known one.
        let d = pair(|_, b| b.costs.transfer_bytes = Some(u64::MAX - 1));
        assert_eq!(
            (d.winner, d.why),
            (Some(w("w-b")), Why::TieBreak(Rule::Transfer))
        );
        // The extremes of priority keep their order.
        let d = pair(|a, b| {
            a.priority = i64::MIN;
            b.priority = i64::MAX;
            a.outlook = unknown();
            b.outlook = unknown();
        });
        assert_eq!(
            (d.winner, d.why),
            (Some(w("w-b")), Why::TieBreak(Rule::Priority))
        );
        let d = pair(|a, b| {
            a.priority = i64::MAX - 1;
            b.priority = i64::MAX;
            a.outlook = unknown();
            b.outlook = unknown();
        });
        assert_eq!(d.winner, Some(w("w-b")));
    }

    #[test]
    fn about_the_same_is_within_the_window_of_the_smallest_inclusive() {
        let three = |last: u64| {
            let mut a = cand("w-a", measured(last));
            a.costs.cache_warm = Some(true);
            run(vec![
                a,
                cand("w-b", measured(10_000)),
                cand("w-c", measured(10_500)),
            ])
        };
        // 11 000 is within 1 s of 10 000: the warm cache decides.
        let d = three(11_000);
        assert_eq!(
            (d.winner.clone(), d.why),
            (Some(w("w-a")), Why::TieBreak(Rule::Cache))
        );
        assert!(d.compared.iter().all(|c| c.tied));
        // 11 001 is not. The two left are about the same, and the id decides.
        let d = three(11_001);
        assert_eq!(order(&d), ["w-b", "w-c", "w-a"]);
        assert_eq!(d.why, Why::TieBreak(Rule::WorkerId));
        assert!(!d.compared[2].tied);
        // Among those about the same the smaller number is no rule.
        let d = run(vec![
            cand("w-b", measured(10_500)),
            cand("w-c", measured(10_000)),
        ]);
        assert_eq!(order(&d), ["w-b", "w-c"]);
        // Those outside the window are in the order of their numbers, then ids.
        let d = run(vec![
            cand("w-a", measured(1)),
            cand("w-d", measured(30_000)),
            cand("w-c", measured(30_000)),
            cand("w-b", measured(40_000)),
            cand("w-e", measured(20_000)),
        ]);
        assert_eq!(order(&d), ["w-a", "w-e", "w-c", "w-d", "w-b"]);
        // The tie rules do not reorder those outside the window.
        let mut far = cand("w-z", measured(50_000));
        far.load = 0;
        let mut near = cand("w-y", measured(40_000));
        near.load = 9;
        let d = run(vec![cand("w-a", measured(1)), far, near]);
        assert_eq!(order(&d), ["w-a", "w-y", "w-z"]);
    }

    #[test]
    fn the_excluded_are_kept_in_the_order_of_their_ids() {
        let ex = |name: &str, why| Excluded {
            unmet: Vec::new(),
            worker_id: w(name),
            why,
        };
        let d = decide(
            vec![],
            vec![ex("w-b", Exclusion::Full), ex("w-a", Exclusion::Draining)],
            RULES_1S,
        );
        assert_eq!(
            d.excluded,
            vec![ex("w-a", Exclusion::Draining), ex("w-b", Exclusion::Full)]
        );
        assert_eq!(
            d.summary(),
            "no worker can take it; compared: []; excluded: [w-a draining, w-b full]"
        );
    }

    #[test]
    fn the_summary_names_the_winner_the_rule_and_every_number() {
        let d = run(vec![
            cand("w-a", measured(80_000)),
            cand("w-b", fallback(50_000)),
            cand("w-c", unknown()),
        ]);
        assert_eq!(
            d.summary(),
            "w-b: earliest predicted completion; compared: [w-b=rank 50000 fallback, \
             w-a=80000ms measured, w-c=unknown (not counted as free)]; excluded: []"
        );
        let d = pair(|a, _| a.load = 1);
        assert_eq!(
            d.summary(),
            "w-b: about the same as others, chosen by load; compared: [w-b=10000ms measured, \
             w-a=10000ms measured]; excluded: []"
        );
        let d = run(vec![cand("w-a", measured(1))]);
        assert_eq!(
            d.summary(),
            "w-a: the only candidate; compared: [w-a=1ms measured]; excluded: []"
        );
        // A value that is no plain word has no word.
        assert_eq!(word(&3), "");
        assert_eq!(word(&Rule::LessWaiting), "less_waiting");
    }

    #[test]
    fn running_beside_held_tasks_stretches_the_busy_part_by_their_share_of_the_slots() {
        // Idle, or slots not known: as forecast.
        assert_eq!(contention_ms(600, 0, 6), 0);
        assert_eq!(contention_ms(600, 4, 0), 0);
        // Each running task adds a sixth of six slots.
        assert_eq!(contention_ms(600, 1, 6), 100);
        assert_eq!(contention_ms(600, 3, 6), 300);
        // What waits beyond the slots runs later, not beside it.
        assert_eq!(contention_ms(600, 9, 6), 600);
        assert_eq!(contention_ms(400, 2, 4), 200);
        assert_eq!(contention_ms(u64::MAX, 6, 6), u64::MAX);
    }

    fn queued(budget: u32, queued_weight: u32) -> Option<Traffic> {
        Some(Traffic {
            budget,
            queued_weight,
        })
    }

    #[test]
    fn commands_that_wait_in_the_traffic_controller_stretch_the_busy_part_by_their_share_of_the_budget(
    ) {
        // Not said, or nothing waits: as forecast.
        assert_eq!(queue_ms(600, None), 0);
        assert_eq!(queue_ms(600, queued(12, 0)), 0);
        // A queue of a quarter, half and the whole budget.
        assert_eq!(queue_ms(600, queued(12, 3)), 150);
        assert_eq!(queue_ms(600, queued(12, 6)), 300);
        assert_eq!(queue_ms(600, queued(12, 12)), 600);
        // A queue deeper than the budget adds at most the run itself.
        assert_eq!(queue_ms(600, queued(12, 50)), 600);
        assert_eq!(queue_ms(u64::MAX, queued(1, u32::MAX)), u64::MAX);
        assert_eq!(queue_ms(u64::MAX, queued(12, 6)), u64::MAX / 2);
        // A budget of 0 is read as 1.
        assert_eq!(queue_ms(600, queued(0, 0)), 0);
        assert_eq!(queue_ms(600, queued(0, 1)), 600);
        assert_eq!(queue_ms(600, queued(1, 1)), 600);
    }

    #[test]
    fn a_worker_with_a_deep_traffic_queue_loses_to_an_otherwise_equal_one() {
        let queue = |name: &str, traffic| Candidate {
            traffic,
            ..heavy(300_000, 6, name, 0)
        };
        let d = run(vec![
            queue("w-busy", queued(12, 12)),
            queue("w-idle", queued(12, 0)),
        ]);
        assert_eq!(order(&d), ["w-idle", "w-busy"]);
        let (busy, idle) = (&d.compared[1], &d.compared[0]);
        assert_eq!((busy.contention_ms, idle.contention_ms), (300_000, 0));
        assert_eq!(busy.predicted_ms, Some(600_000));
        assert!(correction_note(busy).contains("+300000ms"));
        // Not said is the same as nothing waiting, and as before.
        let before = run(vec![
            heavy(300_000, 6, "w-a", 0),
            heavy(300_000, 6, "w-b", 0),
        ]);
        let silent = run(vec![queue("w-a", None), queue("w-b", None)]);
        assert_eq!(before, silent);
        let quiet = run(vec![queue("w-a", queued(12, 0)), queue("w-b", None)]);
        assert_eq!(quiet.compared[0].contention_ms, 0);
        assert_eq!(quiet.compared[1].contention_ms, 0);
        // It adds to the contention of the tasks the parent holds.
        let both = run(vec![Candidate {
            load: 3,
            ..queue("w-a", queued(12, 6))
        }]);
        assert_eq!(both.compared[0].contention_ms, 150_000 + 150_000);
    }

    fn heavy(finish: u64, slots: u32, name: &str, load: u32) -> Candidate {
        Candidate {
            load,
            slots,
            ..cand(name, measured(finish))
        }
    }

    /// Place `n` tasks one after the other as a tick does: each placement
    /// adds one to the load of its winner. The winners, in order.
    fn place(n: usize, fast_ms: u64, slow_ms: u64) -> Vec<String> {
        let mut loads = [0u32, 0u32];
        let mut winners = vec![];
        for _ in 0..n {
            let d = run(vec![
                heavy(fast_ms, 6, "w-mac", loads[0]),
                heavy(slow_ms, 4, "w-mini", loads[1]),
            ]);
            let winner = d.winner.unwrap().as_str().to_string();
            loads[usize::from(winner == "w-mini")] += 1;
            winners.push(winner);
        }
        winners
    }

    #[test]
    fn the_heavy_tasks_of_a_run_spread_over_a_slightly_faster_busy_worker_and_an_idle_one() {
        // 12 cores with 6 slots runs each alone in 300 s; 8 cores with 4
        // slots in 340 s. Without contention all six went to the first.
        let winners = place(6, 300_000, 340_000);
        assert_eq!(
            winners,
            ["w-mac", "w-mini", "w-mac", "w-mac", "w-mini", "w-mac"]
        );
        let on_mini = winners.iter().filter(|w| *w == "w-mini").count();
        assert_eq!((6 - on_mini, on_mini), (4, 2));
        // A worker that is far slower is still left alone: the busy one stays
        // ahead even with five of its six slots taken.
        assert!(place(6, 300_000, 900_000).iter().all(|w| w == "w-mac"));
    }

    #[test]
    fn contention_is_part_of_the_predicted_completion_and_said_in_the_reason() {
        let d = run(vec![
            heavy(300_000, 6, "w-mac", 1),
            Candidate {
                costs: Costs {
                    ms: [None, Some(60_000), Some(1_000)],
                    ..Costs::default()
                },
                ..heavy(340_000, 4, "w-mini", 2)
            },
        ]);
        assert_eq!(order(&d), ["w-mac", "w-mini"]);
        let mac = &d.compared[0];
        assert_eq!(
            (mac.contention_ms, mac.predicted_ms, mac.compare_ms),
            (50_000, Some(350_000), Some(350_000))
        );
        // The setup shares the machine too; collection does not.
        let mini = &d.compared[1];
        assert_eq!(
            (mini.contention_ms, mini.predicted_ms),
            (200_000, Some(541_000))
        );
        assert_eq!(
            d.summary(),
            "w-mac: earliest predicted completion; compared: [w-mac=350000ms measured \
             (+50000ms beside 1 of 6 slots), w-mini=541000ms measured (+200000ms beside 2 of 4 \
             slots)]; excluded: []"
        );
        // Written only when there is some, and read back as none when absent.
        let v = serde_json::to_value(&d.compared[0]).unwrap();
        assert_eq!(
            (v["contention_ms"].as_u64(), v["slots"].as_u64()),
            (Some(50_000), Some(6))
        );
        let idle = run(vec![cand("w-a", measured(5))]).compared.remove(0);
        let v = serde_json::to_value(&idle).unwrap();
        assert!(v.get("contention_ms").is_none() && v.get("slots").is_none());
        assert!(v.get("baseline_ms").is_none());
        assert_eq!(serde_json::from_value::<Compared>(v).unwrap(), idle);
        // A worker without a number has no contention to show.
        let d = run(vec![Candidate {
            load: 3,
            slots: 4,
            traffic: None,
            ..cand("w-a", unknown())
        }]);
        assert_eq!(d.compared[0].contention_ms, 0);
    }

    fn ranked(start: u64, finish: u64) -> Outlook {
        Outlook {
            ranking_start_ms: Some(start),
            ..fallback(finish)
        }
    }

    #[test]
    fn a_worker_that_never_ran_the_task_is_given_the_runtime_the_others_measured() {
        // The configured 60 s for the step would beat the 180 s measured.
        let d = run(vec![
            cand("w-a", measured(180_000)),
            cand("w-b", ranked(5_000, 65_000)),
        ]);
        assert_eq!(order(&d), ["w-a", "w-b"]);
        assert_eq!(d.why, Why::Earliest);
        let b = &d.compared[1];
        assert_eq!(
            (b.label, b.baseline_ms, b.predicted_ms),
            (Label::Fallback, Some(180_000), Some(185_000))
        );
        assert!(d
            .summary()
            .contains("w-b=rank 185000 fallback (runtime 180000ms measured on other workers)"));
        // When it is free and the measured one is busy, it wins on the same
        // runtime: it is not put behind for having no history.
        let d = run(vec![
            Candidate {
                outlook: Outlook {
                    wait_ms: Some(120_000),
                    finish_ms: Some(300_000),
                    ..measured(180_000)
                },
                ..cand("w-a", measured(0))
            },
            cand("w-b", ranked(5_000, 65_000)),
        ]);
        assert_eq!(order(&d), ["w-b", "w-a"]);
        // Without any measured runtime, or a start, the ranking is kept.
        let d = run(vec![
            cand("w-a", fallback(90_000)),
            cand("w-b", ranked(5_000, 65_000)),
        ]);
        assert_eq!(d.compared[0].predicted_ms, Some(65_000));
        assert_eq!(d.compared[0].baseline_ms, None);
        let d = run(vec![
            cand("w-a", measured(180_000)),
            cand("w-b", fallback(65_000)),
        ]);
        assert_eq!(
            (d.compared[0].predicted_ms, d.compared[0].baseline_ms),
            (Some(65_000), None)
        );
    }

    /// A worker that measured the task answers `fallback` when unmeasured
    /// work is queued ahead of it (the forecast's
    /// `a_measured_target_behind_fallback_demand_is_no_measured_answer`). It
    /// keeps its own runtime: given the others' 180 s, an 8-core worker that
    /// runs the task in 100 s lost to a 12-core one; now its own 100 s count.
    #[test]
    fn a_worker_behind_unmeasured_work_keeps_the_runtime_it_measured_itself() {
        let behind = Outlook {
            ranking_start_ms: Some(60_000),
            execution_ms: Some(100_000),
            ..fallback(160_000)
        };
        let d = run(vec![
            Candidate {
                cores: Some(12),
                ..cand("w-a", measured(180_000))
            },
            Candidate {
                cores: Some(8),
                ..cand("w-b", behind)
            },
        ]);
        assert_eq!(order(&d), ["w-b", "w-a"]);
        let b = at_of(&d, "w-b");
        assert_eq!(
            (b.label, b.baseline_ms, b.baseline_cores, b.predicted_ms),
            (Label::Fallback, None, None, Some(160_000))
        );
        assert!(d.summary().contains("w-b=rank 160000 fallback, "));
        // The part that runs the task is its own runtime too: contention
        // stretches 100 s, not 180 s or the 270 s scaled to 8 cores.
        let d = run(vec![
            cand("w-a", measured(180_000)),
            Candidate {
                load: 1,
                slots: 2,
                ..cand("w-b", behind)
            },
        ]);
        assert_eq!(at_of(&d, "w-b").contention_ms, 50_000);
    }

    #[test]
    fn a_worker_that_never_ran_the_task_is_given_the_others_runtime_scaled_by_its_cores() {
        // A 12-core worker measured 300 s but has 400 s queued ahead; two
        // that never ran the task are free: a 12-core one and an 8-core one.
        // Given the same 300 s, the 8-core one tied with the 12-core one and
        // won on its id.
        let busy = Outlook {
            finish_ms: Some(700_000),
            wait_ms: Some(400_000),
            execution_ms: Some(300_000),
            ..measured(0)
        };
        let with = |name: &str, cores: Option<u32>, outlook: Outlook| Candidate {
            cores,
            ..cand(name, outlook)
        };
        let d = run(vec![
            with("w-fast", Some(12), busy),
            with("w-mini", Some(8), ranked(5_000, 65_000)),
            with("w-new", Some(12), ranked(5_000, 65_000)),
        ]);
        assert_eq!(order(&d), ["w-new", "w-mini", "w-fast"]);
        assert_eq!(d.why, Why::Earliest);
        let new = at_of(&d, "w-new");
        assert_eq!(
            (new.baseline_ms, new.baseline_cores, new.predicted_ms),
            (Some(300_000), Some(12), Some(305_000))
        );
        let mini = at_of(&d, "w-mini");
        assert_eq!(
            (mini.baseline_ms, mini.baseline_cores, mini.predicted_ms),
            (Some(450_000), Some(8), Some(455_000))
        );
        assert!(d.summary().contains(
            "w-mini=rank 455000 fallback (runtime 450000ms measured on other workers, \
             scaled to 8 cores)"
        ));
        // Kept in the record and read back; absent when not scaled.
        let v = serde_json::to_value(mini).unwrap();
        assert_eq!(v["baseline_cores"].as_u64(), Some(8));
        assert_eq!(serde_json::from_value::<Compared>(v).unwrap(), *mini);
        // A worker with more cores than the one that measured is given less,
        // rounded up.
        let d = run(vec![
            with("w-mini", Some(8), measured(100_001)),
            with("w-big", Some(12), ranked(0, 60_000)),
        ]);
        assert_eq!(d.compared[0].worker_id, w("w-big"));
        assert_eq!(d.compared[0].baseline_ms, Some(66_668));
        // Without the cores of every worker that measured, or of the one
        // given the runtime, it is the plain lower median, as before.
        for (measuring, given) in [
            (None, Some(8)),
            (Some(12), None),
            (Some(0), Some(8)),
            (Some(12), Some(0)),
        ] {
            let d = run(vec![
                with("w-fast", measuring, measured(300_000)),
                with("w-mini", given, ranked(0, 60_000)),
            ]);
            let mini = at_of(&d, "w-mini");
            assert_eq!(
                (mini.baseline_ms, mini.baseline_cores),
                (Some(300_000), None)
            );
            let v = serde_json::to_value(mini).unwrap();
            assert!(v.get("baseline_cores").is_none());
        }
        let d = run(vec![
            with("w-a", Some(12), measured(300_000)),
            with("w-b", None, measured(200_000)),
            with("w-mini", Some(8), ranked(0, 60_000)),
        ]);
        assert_eq!(at_of(&d, "w-mini").baseline_ms, Some(200_000));
        // A measured worker keeps its own time, whatever its cores.
        assert_eq!(at_of(&d, "w-a").predicted_ms, Some(300_000));
        // The lower median of the work: 12 x 300 s and 8 x 600 s give
        // 3600 core-seconds, 450 s on 8 cores (not 600 s, nor the plain
        // lower median of 300 s).
        let d = run(vec![
            with("w-a", Some(12), measured(300_000)),
            with("w-b", Some(8), measured(600_000)),
            with("w-mini", Some(8), ranked(0, 60_000)),
        ]);
        assert_eq!(at_of(&d, "w-mini").baseline_ms, Some(450_000));
    }

    fn at_of<'a>(d: &'a Decision, name: &str) -> &'a Compared {
        d.compared.iter().find(|c| c.worker_id == w(name)).unwrap()
    }

    #[test]
    fn the_runtime_given_is_the_lower_median_of_the_measured_ones() {
        let of = |times: &[u64]| {
            let mut all: Vec<Candidate> = times
                .iter()
                .enumerate()
                .map(|(i, ms)| cand(&format!("w-{i}"), measured(*ms)))
                .collect();
            // Neither a fallback figure nor a measured answer without a
            // runtime counts.
            all.push(cand("w-x", ranked(0, 1)));
            all.push(Candidate {
                outlook: Outlook {
                    execution_ms: None,
                    ..measured(7)
                },
                ..cand("w-y", measured(0))
            });
            measured_baseline(&all)
        };
        assert_eq!(of(&[]), None);
        assert_eq!(of(&[400]), Some(400));
        assert_eq!(of(&[900, 100, 200]), Some(200));
        assert_eq!(of(&[400, 300, 200, 100]), Some(200));
    }

    #[test]
    fn a_digest_names_who_was_compared_and_who_was_left_out_within_a_bound() {
        let d = decide(
            vec![cand("w-a", measured(10)), cand("w-b", measured(20))],
            vec![Excluded {
                unmet: vec!["/private/path".into()],
                worker_id: w("w-c"),
                why: Exclusion::SourcePending,
            }],
            RULES_1S,
        );
        let v = d.digest(false);
        assert_eq!(v["why"]["kind"], "tie_break");
        assert_eq!(v["winner_source_ready"], false);
        assert_eq!(v["compared"][0]["worker"], "w-a");
        assert_eq!(v["compared"][0]["chosen"], true);
        assert_eq!(v["compared"][0]["label"], "measured");
        assert_eq!(v["compared"][0]["compare_ms"], 10);
        assert_eq!(v["compared"][1]["chosen"], false);
        assert_eq!(
            v["excluded"],
            serde_json::json!([{"worker": "w-c", "why": "source_pending"}])
        );
        assert_eq!(v["more_compared"], 0);
        assert_eq!(v["more_excluded"], 0);
        assert!(!v.to_string().contains("/private"));
        let many = decide(
            (0..20)
                .map(|i| cand(&format!("w-{i}"), measured(10)))
                .collect(),
            (20..42)
                .map(|i| Excluded {
                    unmet: Vec::new(),
                    worker_id: w(&format!("w-{i}")),
                    why: Exclusion::Full,
                })
                .collect(),
            RULES_1S,
        );
        let v = many.digest(true);
        assert_eq!(v["compared"].as_array().unwrap().len(), DIGEST_WORKERS);
        assert_eq!(v["excluded"].as_array().unwrap().len(), DIGEST_WORKERS);
        assert_eq!(v["more_compared"], 4);
        assert_eq!(v["more_excluded"], 6);
    }

    #[test]
    fn a_decision_reads_back_from_its_record() {
        let mut a = cand("w-a", measured(10));
        a.costs.ms = [Some(1), None, Some(3)];
        let d = decide(
            vec![a, cand("w-b", unknown())],
            vec![Excluded {
                unmet: Vec::new(),
                worker_id: w("w-c"),
                why: Exclusion::RefusedTask,
            }],
            RULES_1S,
        );
        let v = serde_json::to_value(&d).unwrap();
        assert_eq!(v["why"], serde_json::json!({"kind": "earliest"}));
        assert_eq!(v["excluded"][0]["why"], "refused_task");
        assert_eq!(v["compared"][1]["outlook"]["null_reason"], "overrun");
        assert_eq!(serde_json::from_value::<Decision>(v).unwrap(), d);
        let tie = serde_json::to_value(Why::TieBreak(Rule::Affinity)).unwrap();
        assert_eq!(
            tie,
            serde_json::json!({"kind": "tie_break", "rule": "affinity"})
        );
    }

    #[test]
    fn an_unknown_cost_gets_the_worst_known_figure_and_is_marked() {
        let c = |t: Option<u64>, s: Option<u64>, k: Option<u64>| Costs {
            ms: [t, s, k],
            ..Costs::default()
        };
        let mut all = vec![
            c(Some(5), None, None),
            c(None, Some(30), None),
            c(Some(9), Some(0), None),
        ];
        fill_costs(&mut all);
        assert_eq!(all[0].ms, [Some(5), Some(30), None]);
        assert_eq!(all[0].assumed, [false, true, false]);
        assert_eq!(all[1].ms, [Some(9), Some(30), None]);
        assert_eq!(all[1].assumed, [true, false, false]);
        assert_eq!(all[2].ms, [Some(9), Some(0), None]);
        assert_eq!(all[2].assumed, [false; 3]);
        // Collection is filled like the others.
        let mut all = vec![c(None, None, Some(7)), c(None, None, None)];
        fill_costs(&mut all);
        assert_eq!(all[1].ms, [None, None, Some(7)]);
        assert_eq!(all[1].assumed, [false, false, true]);
        fill_costs(&mut []);
    }

    #[test]
    fn the_ready_delay_is_transfer_plus_setup_and_unknown_only_when_both_are() {
        let c = |t: Option<u64>, s: Option<u64>| Costs {
            ms: [t, s, Some(1000)],
            ..Costs::default()
        };
        assert_eq!(ready_delay_ms(&c(None, None)), None);
        assert_eq!(ready_delay_ms(&c(Some(10), None)), Some(10));
        assert_eq!(ready_delay_ms(&c(None, Some(30))), Some(30));
        assert_eq!(ready_delay_ms(&c(Some(10), Some(30))), Some(40));
        assert_eq!(ready_delay_ms(&c(Some(u64::MAX), Some(1))), Some(u64::MAX));
    }

    fn answer(finish: Option<u64>, ranking: Option<ForecastRanking>) -> ForecastResponse {
        let mut null_reasons = BTreeMap::new();
        null_reasons.insert(ForecastField::ExecutionMs, Uncertainty::NoHistory);
        if finish.is_none() {
            null_reasons.insert(ForecastField::FinishInMs, Uncertainty::Overrun);
        }
        ForecastResponse {
            foreign_demand: 0,
            schema_version: SchemaVersion::CURRENT,
            worker_id: w("w-a"),
            worker_boot_id: WorkerBootId::parse("b1").unwrap(),
            agent_epoch: AgentEpoch(3),
            snapshot_digest: Digest::of_bytes(b"s"),
            policy_digest: Digest::of_bytes(b"p"),
            ttl_ms: 2000,
            coverage: vec![],
            target: ForecastTarget {
                plan_digest: Digest::of_bytes(b"plan"),
                ready_in_ms: Some(1),
                queue_wait_after_ready_ms: Some(2),
                execution_ms: Some(3),
                finish_in_ms: finish,
                confidence: Confidence::High,
                runtime_source: RuntimeSource::Fallback,
                history_count: 0,
                conditional: true,
                overrun: false,
                wait_reason: None,
                assumptions: vec![],
                null_reasons,
                ranking,
            },
        }
    }

    #[test]
    fn a_forecast_is_read_only_when_it_is_fresh_and_about_what_was_asked() {
        let (worker, plan) = (w("w-a"), Digest::of_bytes(b"plan"));
        let boot = WorkerBootId::parse("b1").unwrap();
        let asked = Asked {
            worker_id: &worker,
            plan_digest: &plan,
            boot_id: &boot,
            agent_epoch: AgentEpoch(3),
        };
        let a = answer(Some(6), None);
        let o = outlook_of(&asked, &a, 1999, 2000);
        assert_eq!(
            o,
            Outlook {
                finish_ms: Some(6),
                ranking_ms: None,
                ranking_start_ms: None,
                ready_ms: Some(1),
                wait_ms: Some(2),
                execution_ms: Some(3),
                source: RuntimeSource::Fallback,
                conditional: true,
                null_reason: None,
                unusable: None,
                foreign_demand: 0,
            }
        );
        // The ranking and the reason for the missing time are carried.
        let ranked = answer(
            None,
            Some(ForecastRanking {
                start_in_ms: Some(1),
                finish_in_ms: Some(61),
            }),
        );
        let o = outlook_of(&asked, &ranked, 0, 2000);
        assert_eq!(
            (o.finish_ms, o.ranking_start_ms, o.ranking_ms),
            (None, Some(1), Some(61))
        );
        assert_eq!(o.null_reason, Some(Uncertainty::Overrun));
        let no_finish = answer(
            None,
            Some(ForecastRanking {
                start_in_ms: Some(1),
                finish_in_ms: None,
            }),
        );
        assert_eq!(outlook_of(&asked, &no_finish, 0, 2000).ranking_ms, None);

        let unusable = |o: Outlook| {
            assert_eq!(o, Outlook::unusable(o.unusable.unwrap()));
            o.unusable.unwrap()
        };
        // The worker's ttl.
        assert_eq!(
            unusable(outlook_of(&asked, &a, 2000, 9000)),
            Unusable::Expired
        );
        // The parent's own limit, whatever the worker says.
        let mut long = a.clone();
        long.ttl_ms = 60_000;
        assert_eq!(
            unusable(outlook_of(&asked, &long, 2000, 2000)),
            Unusable::Expired
        );
        assert_eq!(outlook_of(&asked, &long, 1999, 2000).unusable, None);
        // The worker restarted since `inspect`.
        let other_boot = WorkerBootId::parse("b2").unwrap();
        let rebooted = Asked {
            boot_id: &other_boot,
            ..asked.clone()
        };
        assert_eq!(
            unusable(outlook_of(&rebooted, &a, 0, 2000)),
            Unusable::BootChanged
        );
        let restarted = Asked {
            agent_epoch: AgentEpoch(4),
            ..asked.clone()
        };
        assert_eq!(
            unusable(outlook_of(&restarted, &a, 0, 2000)),
            Unusable::EpochChanged
        );
        // Another worker, or another plan.
        let mut other = a.clone();
        other.worker_id = w("w-b");
        assert_eq!(
            unusable(outlook_of(&asked, &other, 0, 2000)),
            Unusable::NotAsked
        );
        let mut other = a.clone();
        other.target.plan_digest = Digest::of_bytes(b"other");
        assert_eq!(
            unusable(outlook_of(&asked, &other, 0, 2000)),
            Unusable::NotAsked
        );
        // An answer that is not about what was asked is that before it is old.
        assert_eq!(
            unusable(outlook_of(&asked, &other, 9999, 2000)),
            Unusable::NotAsked
        );
        assert_eq!(
            Outlook::unusable(Unusable::Refused).source,
            RuntimeSource::Unknown
        );
    }

    #[test]
    fn an_attempt_moves_only_when_its_worker_keeps_refusing_for_its_own_reasons() {
        use BlockedReason::*;
        use ErrorCode::*;
        let moves = [
            (ProtocolIncompatible, None),
            (Blocked, Some(EnvironmentMismatch)),
            (Blocked, Some(NoCompatibleWorker)),
        ];
        for (code, reason) in moves {
            assert!(moves_elsewhere(code, reason, true));
            // The first such answer may pass.
            assert!(!moves_elsewhere(code, reason, false));
        }
        let stays = [
            (Blocked, Some(SecretUnavailable)),
            // No reason given: nothing says it lies with the worker.
            (Blocked, None),
            // A reason on another code is not read.
            (Overloaded, Some(EnvironmentMismatch)),
            (Overloaded, None),
            (Internal, None),
            (CommunicationUnknown, None),
            (NotImplemented, None),
            (NotFound, None),
            (Conflict, None),
        ];
        for (code, reason) in stays {
            assert!(!moves_elsewhere(code, reason, true));
        }
    }

    #[test]
    fn two_refusals_are_the_same_answer_only_with_the_same_code_and_reason() {
        use BlockedReason::*;
        use ErrorCode::*;
        assert_eq!(refusal_key(Blocked, None), "BLOCKED");
        assert_eq!(
            refusal_key(Blocked, Some(SecretUnavailable)),
            "BLOCKED/secret_unavailable"
        );
        assert_eq!(
            refusal_key(Blocked, Some(EnvironmentMismatch)),
            "BLOCKED/environment_mismatch"
        );
        assert_eq!(
            refusal_key(Blocked, Some(NoCompatibleWorker)),
            "BLOCKED/no_compatible_worker"
        );
        assert_eq!(
            refusal_key(ProtocolIncompatible, None),
            "PROTOCOL_INCOMPATIBLE"
        );
    }

    #[test]
    fn only_exclusions_that_outlive_a_tick_last() {
        use Exclusion::*;
        let lasting = [RefusedTask, Draining, CapabilityMismatch, InputRefused];
        assert_eq!(
            serde_json::to_value(SourcePending).unwrap(),
            serde_json::json!("source_pending")
        );
        assert_eq!(
            serde_json::to_value(InputRefused).unwrap(),
            serde_json::json!("input_refused")
        );
        for e in [
            InputRefused,
            CapabilityMismatch,
            Unreached,
            SourcePending,
            Draining,
            Full,
            RefusedTask,
            NoForecast,
            MatrixSpread,
            NotTaking,
            Unknown,
        ] {
            assert_eq!(e.lasts(), lasting.contains(&e));
        }
        // Read from a newer version's record; never written back as another word.
        assert_eq!(
            serde_json::from_value::<Exclusion>(serde_json::json!("from_a_newer_version")).unwrap(),
            Unknown
        );
        assert_eq!(
            serde_json::from_value::<Exclusion>(serde_json::json!("full")).unwrap(),
            Full
        );
        assert_eq!(
            serde_json::from_value::<Excluded>(serde_json::json!(
                {"unmet": [], "worker_id": "w-a", "why": "from_a_newer_version"}
            ))
            .unwrap()
            .why,
            Unknown
        );
    }

    #[test]
    fn the_demand_of_other_members_is_shown_as_a_count_and_kept_out_when_none() {
        assert_eq!(foreign_demand_note(0), "");
        assert_eq!(
            foreign_demand_note(1),
            " (includes 1 attempt of other members)"
        );
        assert_eq!(
            foreign_demand_note(2),
            " (includes 2 attempts of other members)"
        );
        // From the worker's answer into the outlook, and from there into
        // the recorded decision and its one line.
        let mut said = answer(Some(7000), None);
        said.foreign_demand = 3;
        let asked = Asked {
            worker_id: &w("w-a"),
            plan_digest: &said.target.plan_digest.clone(),
            boot_id: &said.worker_boot_id.clone(),
            agent_epoch: said.agent_epoch,
        };
        let outlook = outlook_of(&asked, &said, 0, 2000);
        assert_eq!(outlook.unusable, None);
        assert_eq!(outlook.foreign_demand, 3);
        said.foreign_demand = 0;
        assert_eq!(outlook_of(&asked, &said, 0, 2000).foreign_demand, 0);
        assert_eq!(Outlook::unusable(Unusable::Refused).foreign_demand, 0);
        let d = run(vec![
            cand(
                "w-a",
                Outlook {
                    foreign_demand: 3,
                    ..measured(80_000)
                },
            ),
            cand("w-b", measured(90_000)),
        ]);
        assert_eq!(
            d.summary(),
            "w-a: earliest predicted completion; compared: [w-a=80000ms measured \
             (includes 3 attempts of other members), w-b=90000ms measured]; excluded: []"
        );
        // Written only when there is some, and read back either way.
        let v = serde_json::to_value(&d).unwrap();
        assert_eq!(v["compared"][0]["outlook"]["foreign_demand"], 3);
        assert!(v["compared"][1]["outlook"].get("foreign_demand").is_none());
        assert_eq!(serde_json::from_value::<Decision>(v).unwrap(), d);
    }

    #[test]
    fn a_wait_has_one_reason_when_no_worker_fits_or_one_that_fits_is_full() {
        fn waits(excluded: &[(&str, Exclusion)]) -> Decision {
            let excluded = excluded
                .iter()
                .map(|(w, why)| Excluded {
                    unmet: Vec::new(),
                    worker_id: WorkerId::parse(w).unwrap(),
                    why: *why,
                })
                .collect();
            decide(Vec::new(), excluded, RULES_1S)
        }
        use Exclusion::*;
        assert_eq!(blocked_reason(&waits(&[])), None);
        assert_eq!(
            blocked_reason(&waits(&[("w-a", CapabilityMismatch)])),
            Some("no_compatible_worker")
        );
        assert_eq!(
            blocked_reason(&waits(&[
                ("w-a", CapabilityMismatch),
                ("w-b", CapabilityMismatch)
            ])),
            Some("no_compatible_worker")
        );
        assert_eq!(
            blocked_reason(&waits(&[("w-a", Capacity)])),
            Some("capacity")
        );
        // One that could take it is full: that is why it waits, whatever
        // keeps the others out.
        for other in [CapabilityMismatch, Full, Unreached, Draining, RefusedTask] {
            assert_eq!(
                blocked_reason(&waits(&[("w-a", other), ("w-b", Capacity)])),
                Some("capacity"),
                "{other:?}"
            );
        }
        for other in [
            Full,
            Unreached,
            Draining,
            RefusedTask,
            NoForecast,
            MatrixSpread,
            NotTaking,
        ] {
            assert_eq!(blocked_reason(&waits(&[("w-a", other)])), None);
            assert_eq!(
                blocked_reason(&waits(&[("w-a", CapabilityMismatch), ("w-b", other)])),
                None
            );
        }
        // A task that was placed does not wait.
        let placed = Decision {
            excluded: waits(&[("w-b", Capacity)]).excluded,
            ..run(vec![cand("w-a", measured(1000))])
        };
        assert!(placed.winner.is_some());
        assert_eq!(blocked_reason(&placed), None);
        // A full window spans ticks: it is news when it comes and goes.
        assert!(Capacity.lasts());
        assert!(!same_wait(
            &waits(&[("w-a", Capacity)]),
            &waits(&[("w-a", Full)])
        ));
        assert_eq!(word(&Capacity), "capacity");
    }

    #[test]
    fn a_wait_is_the_same_while_its_outcome_and_lasting_exclusions_are() {
        fn waits(excluded: &[(&str, Exclusion)]) -> Decision {
            let excluded = excluded
                .iter()
                .map(|(w, why)| Excluded {
                    unmet: Vec::new(),
                    worker_id: WorkerId::parse(w).unwrap(),
                    why: *why,
                })
                .collect();
            decide(Vec::new(), excluded, RULES_1S)
        }
        use Exclusion::*;
        let base = waits(&[("w-a", RefusedTask), ("w-b", Full)]);
        // What describes one tick may come, go and change.
        for other in [
            waits(&[("w-a", RefusedTask), ("w-b", NoForecast)]),
            waits(&[("w-a", RefusedTask), ("w-b", NotTaking)]),
            waits(&[("w-a", RefusedTask), ("w-b", Unreached)]),
            waits(&[("w-a", RefusedTask)]),
            waits(&[("w-a", RefusedTask), ("w-b", Full), ("w-c", Full)]),
        ] {
            assert!(same_wait(&base, &other));
            assert!(same_wait(&other, &base));
        }
        // A lasting one that comes, goes, changes or names another worker.
        for other in [
            waits(&[("w-a", RefusedTask), ("w-b", RefusedTask)]),
            waits(&[("w-a", RefusedTask), ("w-b", Draining)]),
            waits(&[("w-b", Full)]),
            waits(&[("w-a", Draining), ("w-b", Full)]),
            waits(&[("w-c", RefusedTask), ("w-b", Full)]),
        ] {
            assert!(!same_wait(&base, &other));
        }
        // Another outcome with the same exclusions.
        let mut placed = base.clone();
        placed.why = Why::OnlyCandidate;
        assert!(!same_wait(&base, &placed));
    }

    /// The "keeps refusing" line is only for a refusing worker that has
    /// nothing else to say: neither a refusal with its own unmet lines nor
    /// an empty mismatch gets it.
    #[test]
    fn the_refusing_line_needs_a_refused_worker_with_nothing_unmet() {
        let decision = |excluded: Vec<Excluded>| Decision {
            winner: None,
            why: Why::NoCandidate,
            compared: vec![],
            excluded,
            rules: RULES_1S,
        };
        let refused_with_unmet = decision(vec![excluded("a", Exclusion::RefusedTask, &["why"])]);
        assert_eq!(
            unplaceable_reason(&refused_with_unmet),
            "no compatible worker: a: why"
        );
        let empty_mismatch = decision(vec![excluded("a", Exclusion::CapabilityMismatch, &[])]);
        assert_eq!(
            unplaceable_reason(&empty_mismatch),
            "no compatible worker: a: "
        );
    }
}
