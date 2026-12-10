//! Bounded metadata-only reads. No task specification or credential is returned.
use super::*;
use serde::{Deserialize, Serialize};

pub(crate) const RESULT_GC_NEXT_RUN: &str =
    "SELECT run_id FROM run WHERE run_id > coalesce(?1,'') ORDER BY run_id LIMIT 1";

pub const MAX_QUERY_ROWS: u32 = 64;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Run {
    pub run_id: RunId,
    pub created_at_ms: u64,
    pub closed_at_ms: Option<u64>,
    pub task_count: u64,
    pub facts: RunFacts,
    /// What became of the GitHub status of the run (`show` of one run
    /// only): the computed result and the posting, kept apart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github_status: Option<serde_json::Value>,
}
/// Public immutable export metadata. Execution identities and declaration paths stay private.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Artifact {
    pub name: String,
    pub encoding: crate::wire::ArtifactEncoding,
    pub digest: crate::ids::Digest,
    pub size: u64,
}
impl From<crate::wire::ArtifactRecord> for Artifact {
    fn from(record: crate::wire::ArtifactRecord) -> Self {
        Self {
            name: record.name,
            encoding: record.encoding,
            digest: record.digest,
            size: record.size,
        }
    }
}
/// Bounded public output facts. Declaration paths and execution inputs are omitted.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "availability", rename_all = "snake_case")]
pub enum Output {
    Artifact {
        record: Artifact,
    },
    Pending {
        name: String,
    },
    NotStored {
        name: String,
        reason: crate::wire::NotStoredReason,
        if_missing: crate::wire::MissingPolicy,
    },
}
/// Whole-run facts from one read snapshot, independently of the displayed page.
/// A computed attempt can still have pending or failed collection. These facts
/// do not claim a final outcome; an empty run is never marked complete.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunFacts {
    pub computed_tasks: u64,
    pub collected_tasks: u64,
    pub uncertain_tasks: u64,
    pub non_successful_tasks: u64,
    pub collection_failed_tasks: u64,
    pub required_artifact_missing_tasks: u64,
    pub compute_complete: bool,
    pub collection_complete: bool,
}
fn run_facts(
    c: &Connection,
    run: &str,
    cancel: bool,
    collections: bool,
    retry: bool,
) -> Result<RunFacts> {
    // Same current-attempt selection and cancelled-unplaced exception as
    // run_standing. The engine aggregates without materializing task rows.
    let cancelled = if cancel {
        "t.cancel_requested_at_ms IS NOT NULL AND a.attempt_id IS NULL"
    } else {
        "0"
    };
    let (join, closed, verdict) = if collections {
        (
            "LEFT JOIN collection x ON x.attempt_id=a.attempt_id",
            "x.closed_at_ms IS NOT NULL AND x.verdict IS NOT NULL",
            "x.verdict",
        )
    } else {
        ("", "0", "NULL")
    };
    // A matrix origin that was joined is a placeholder that never gets an
    // attempt: its outcome is `ci.core_outcome` (as `control.rs` reads it).
    // It is computed and has nothing to collect; unless it succeeded it is
    // a non-success.
    let origin = format!("(a.attempt_id IS NULL AND {JOINED_ORIGIN})");
    let boundary = current_boundary(retry);
    let sql=format!("SELECT count(*),coalesce(sum(a.termination_json IS NOT NULL OR ({cancelled}) OR {origin}),0),coalesce(sum((a.termination_json IS NOT NULL AND ({closed}) AND {verdict}='complete') OR ({cancelled}) OR {origin}),0),coalesce(sum(a.observation IN ('unknown','reconciling')),0),coalesce(sum((a.termination_json IS NOT NULL AND json_extract(a.termination_json,'$.outcome')<>'succeeded') OR ({cancelled}) OR ({origin} AND json_extract(t.spec_json,'$.ci.core_outcome')<>'success')),0),coalesce(sum(a.termination_json IS NOT NULL AND ({closed}) AND {verdict}='gave_up'),0),coalesce(sum(a.termination_json IS NOT NULL AND ({closed}) AND {verdict}='required_missing'),0) FROM task t LEFT JOIN attempt a ON a.attempt_id=(SELECT aa.attempt_id FROM attempt aa WHERE aa.task_id=t.task_id AND aa.retired=0 {boundary} ORDER BY aa.generation DESC LIMIT 1) {join} WHERE t.run_id=?1 AND coalesce(json_extract(t.spec_json,'$.ci.task.inputs.belt_discovery.applied'),0)=0");
    let values = c.query_row(&sql, [run], |r| {
        Ok([
            r.get::<_, i64>(0)?,
            r.get(1)?,
            r.get(2)?,
            r.get(3)?,
            r.get(4)?,
            r.get(5)?,
            r.get(6)?,
        ])
    })?;
    let [total, computed, collected, uncertain, non_success, failed, missing]: [u64; 7] = values
        .map(to_u64)
        .into_iter()
        .collect::<Result<Vec<_>>>()?
        .try_into()
        .expect("seven aggregate columns");
    Ok(RunFacts {
        computed_tasks: computed,
        collected_tasks: collected,
        uncertain_tasks: uncertain,
        non_successful_tasks: non_success,
        collection_failed_tasks: failed,
        required_artifact_missing_tasks: missing,
        compute_complete: total > 0 && computed == total,
        collection_complete: total > 0 && collected == total,
    })
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Task {
    /// Why a CI task that was never placed cannot be run (it was cancelled
    /// with this reason).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unrunnable: Option<String>,
    /// The task of the frozen CI plan this is (its job), as `ci` names
    /// its lines: what a task ID is mapped back to its job by.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<PlacementDiagnostics>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub in_place: bool,
    pub task_id: TaskId,
    pub run_id: RunId,
    pub created_at_ms: u64,
    pub cancel_requested_at_ms: Option<u64>,
    pub current_attempt: Option<CurrentAttempt>,
    /// The task was placed again because the lease of an attempt of it ran
    /// out (the infrastructure lost the attempt, not the command's result).
    /// Absent when that never happened.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_replaced: Option<LeaseReplaced>,
}
/// How often a task was placed again for a lease that ran out, and why the
/// last time (the tombstone's reason, see
/// [`crate::coordinator::policy::LeaseLoss::word`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseReplaced {
    pub count: u32,
    pub last: String,
    /// The generation the task is placed as after the last one that was lost.
    pub next_generation: u64,
}
fn lease_replaced(c: &Connection, task: &str) -> Result<Option<LeaseReplaced>> {
    use crate::coordinator::policy::LeaseLoss;
    let (before, running) = (
        LeaseLoss::BeforeStart.word(),
        LeaseLoss::WhileRunning.word(),
    );
    let last = c
        .query_row(
            "SELECT count(*), (SELECT rt2.reason FROM retire_tombstone rt2 JOIN attempt a2 USING (attempt_id)
                 WHERE a2.task_id = ?1 AND rt2.reason IN (?2, ?3) ORDER BY a2.generation DESC LIMIT 1),
                max(a.generation)
             FROM retire_tombstone rt JOIN attempt a USING (attempt_id)
             WHERE a.task_id = ?1 AND rt.reason IN (?2, ?3)",
            params![task, before, running],
            |r| {
                Ok((
                    r.get::<_, u32>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                ))
            },
        )?;
    Ok(match last {
        (count, Some(last), Some(lost)) if count > 0 => Some(LeaseReplaced {
            count,
            last,
            next_generation: to_u64(lost)? + 1,
        }),
        _ => None,
    })
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementDiagnostics {
    pub blocked_reason: Option<crate::error::BlockedReason>,
    pub excluded: Vec<crate::scheduler::decide::Excluded>,
    pub truncated: bool,
    /// A worker was chosen and the task waits only a moment: for the source
    /// to reach the chosen worker, or another worker it is on its way to.
    /// Not a task no worker can take.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub chosen: bool,
}
fn placement(
    c: &Connection,
    task: &str,
    waiting_index: bool,
) -> Result<Option<PlacementDiagnostics>> {
    // Readonly access to an older schema never migrates or scans its journal.
    if !waiting_index {
        return Ok(None);
    }

    let raw = c.query_row("SELECT substr(e.payload_json,1,65537),coalesce(json_extract(e.payload_json,'$.blocked_reason')='no_compatible_worker',0) FROM event e JOIN task t ON t.run_id=e.run_id WHERE t.task_id=?1 AND e.kind='task_waiting' AND json_extract(e.payload_json,'$.task')=?1 ORDER BY e.seq DESC LIMIT 1", [task], |r| Ok((r.get::<_,String>(0)?,r.get::<_,bool>(1)?))).optional()?;
    let Some((raw, blocked)) = raw else {
        return Ok(None);
    };
    let reason = blocked.then_some(crate::error::BlockedReason::NoCompatibleWorker);
    let decision = (raw.len() <= 65536)
        .then(|| serde_json::from_str::<serde_json::Value>(&raw).ok())
        .flatten()
        .and_then(|v| {
            serde_json::from_value::<crate::scheduler::decide::Decision>(v["decision"].clone()).ok()
        });
    let Some(mut decision) = decision else {
        return Ok(Some(PlacementDiagnostics {
            blocked_reason: reason,
            excluded: vec![],
            truncated: true,
            chosen: false,
        }));
    };
    let mut truncated = decision.excluded.len() > 4;
    decision.excluded.truncate(4);
    for excluded in &mut decision.excluded {
        truncated |= excluded.unmet.len() > 4;
        excluded.unmet.truncate(4);
        for text in &mut excluded.unmet {
            truncated |= text.chars().count() > 128;
            *text = text.chars().take(128).collect();
        }
    }
    Ok(Some(PlacementDiagnostics {
        blocked_reason: reason,
        chosen: decision.winner.is_some(),
        excluded: decision.excluded,
        truncated,
    }))
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CurrentAttempt {
    pub attempt_id: AttemptId,
    pub state: AttemptState,
    pub observation: Observation,
    pub termination: Option<Termination>,
    /// The running command has made no progress (no output, no CPU) since
    /// then, by what its worker reported (spec 12, stalled commands). Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stalled: Option<Stalled>,
    /// The running attempt has taken more than twice the usual duration of
    /// its CI job (spec 12, unusually slow commands). Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overrun: Option<Overrun>,
}
/// A command that has made no progress, on the coordinator's clock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stalled {
    pub since_ms: u64,
    pub worker_id: WorkerId,
}
/// What the last record of the attempt says of a stall, when it is not
/// terminal.
fn stalled(c: &Connection, a: &AttemptRecord) -> Result<Option<Stalled>> {
    // Only what a worker that answers says: a stall it can no longer be
    // asked about is not shown growing.
    if a.state == AttemptState::Terminal || a.observation != Observation::Known {
        return Ok(None);
    }
    let last = common::events_of(
        c,
        a.attempt_id.as_str(),
        crate::supervisor::stall::STALL_EVENT,
    )?;
    Ok(last
        .last()
        .and_then(|e| e.payload.get("stalled_since_ms"))
        .and_then(serde_json::Value::as_u64)
        .map(|since_ms| Stalled {
            since_ms,
            worker_id: a.worker_id.clone(),
        }))
}
pub use crate::service::overrun_notice::Overrun;
/// The tasks of `tasks` whose running attempt takes unusually long at
/// `now_ms` (spec 12, unusually slow commands), by task. Only a CI job with
/// a usual duration is looked at, with one read of the history for all of
/// them; like a stall, only an attempt a worker answers for. The time is
/// counted from when its command started running (the `running` receipt),
/// as the history is: an attempt that still waits for admission or
/// prepares is not looked at.
fn overruns(
    c: &Connection,
    tasks: &[&str],
    task_cancel: bool,
    now_ms: u64,
) -> Result<std::collections::BTreeMap<String, Overrun>> {
    let mut running = Vec::new();
    let mut started = c.prepare_cached(
        "SELECT json_extract(t.spec_json,'$.ci.duration_key'), json_extract(a.receipts_json,'$.running_at_ms')
         FROM attempt a JOIN task t ON t.task_id = a.task_id
         WHERE a.task_id = ?1 AND a.state <> 'terminal' AND a.retired = 0 AND a.observation = 'known'
           AND json_extract(a.receipts_json,'$.running_at_ms') IS NOT NULL
           AND json_extract(t.spec_json,'$.ci.duration_key') IS NOT NULL
           AND json_extract(t.spec_json,'$.ci.shard_group') IS NULL
           AND json_extract(t.spec_json,'$.ci.task.inputs.belt_discovery') IS NULL",
    )?;
    for task in tasks {
        let row = started
            .query_row([task], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
            })
            .optional()?;
        if let Some((key, created)) = row {
            running.push((*task, key, to_u64(created)?));
        }
    }
    let keys = running.iter().map(|(_, key, _)| key.clone()).collect();
    let since = now_ms.saturating_sub(super::ci::DURATION_MAX_AGE_MS);
    let samples = super::ci::ci_job_successes(c, &keys, since, task_cancel)?;
    Ok(running
        .into_iter()
        .filter_map(|(task, key, created)| {
            let history = samples.get(&key).map_or(&[][..], Vec::as_slice);
            crate::service::overrun_notice::overrun(created, now_ms, history)
                .map(|o| (task.to_owned(), o))
        })
        .collect())
}
/// Fill [`CurrentAttempt::overrun`] of `tasks` (see [`overruns`]).
fn mark_overruns(c: &Connection, tasks: &mut [Task], task_cancel: bool, now_ms: u64) -> Result<()> {
    let running: Vec<String> = tasks
        .iter()
        .filter(|t| {
            t.current_attempt
                .as_ref()
                .is_some_and(|a| a.state != AttemptState::Terminal)
        })
        .map(|t| t.task_id.to_string())
        .collect();
    if running.is_empty() {
        return Ok(());
    }
    let names: Vec<&str> = running.iter().map(String::as_str).collect();
    let found = overruns(c, &names, task_cancel, now_ms)?;
    for task in tasks {
        if let Some(a) = &mut task.current_attempt {
            a.overrun = found.get(task.task_id.as_str()).copied();
        }
    }
    Ok(())
}
fn unrunnable(c: &Connection, task: &str) -> Result<Option<String>> {
    Ok(c.query_row(
        "SELECT json_extract(spec_json,'$.ci.unrunnable') FROM task WHERE task_id=?1",
        [task],
        |r| r.get(0),
    )?)
}
fn plan_task(c: &Connection, task: &str) -> Result<Option<String>> {
    Ok(c.query_row(
        "SELECT json_extract(spec_json,'$.ci.task.task_id') FROM task WHERE task_id=?1",
        [task],
        |r| r.get(0),
    )?)
}
fn in_place(c: &Connection, task: &str) -> Result<bool> {
    Ok(c.query_row(
        "SELECT coalesce(json_extract(spec_json,'$.in_place'),0) FROM task WHERE task_id=?1",
        [task],
        |r| r.get(0),
    )?)
}
fn current(c: &Connection, task: &str, retry: bool) -> Result<Option<CurrentAttempt>> {
    let boundary = if !retry {
        ""
    } else {
        "AND generation >= (SELECT min_generation FROM task WHERE task_id=?1)"
    };
    let aid=c.query_row(&format!("SELECT attempt_id FROM attempt WHERE task_id=?1 AND retired=0 {boundary} ORDER BY generation DESC LIMIT 1"),[task],|r|r.get::<_,String>(0)).optional()?;
    aid.map(|aid| {
        let a = load_attempt(c, &aid)?.ok_or_else(|| not_found(format!("attempt {aid}")))?;
        let stalled = stalled(c, &a)?;
        Ok(CurrentAttempt {
            stalled,
            overrun: None,
            attempt_id: a.attempt_id,
            state: a.state,
            observation: a.observation,
            termination: a.termination,
        })
    })
    .transpose()
}
fn limit(n: u32) -> Result<i64> {
    if n == 0 || n > MAX_QUERY_ROWS {
        return Err(StorageError::Invalid("limit must be 1..64".into()));
    }
    Ok(i64::from(n) + 1)
}
fn page<T>(mut items: Vec<T>, n: u32, key: impl Fn(&T) -> String) -> Page<T> {
    let next_cursor = if items.len() > n as usize {
        items.truncate(n as usize);
        items.last().map(key)
    } else {
        None
    };
    Page { items, next_cursor }
}
/// Metadata shown by the live queue monitor. No command arguments or environment.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct MonitorTask {
    pub task_id: String,
    pub run_id: String,
    pub label: Option<String>,
    pub command: Option<String>,
    pub worker_id: Option<String>,
    pub state: String,
    pub observation: Option<String>,
    pub created_at_ms: u64,
    /// When the current attempt was created; `None` while the task has none.
    pub attempt_created_at_ms: Option<u64>,
    /// Since when its command has made no progress (spec 12, stalled commands), when it is
    /// stalled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stalled_since_ms: Option<u64>,
    /// Its running attempt has taken more than twice the usual duration of
    /// its CI job (spec 12, unusually slow commands).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overrun: Option<Overrun>,
}

/// Where a run was thrown from, as the run recorded it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct MonitorOrigin {
    pub project: Option<String>,
    pub branch: Option<String>,
    pub host: Option<String>,
}

/// An open run with its counts, from one grouped read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct MonitorRun {
    pub run_id: String,
    pub created_at_ms: u64,
    pub origin: Option<MonitorOrigin>,
    pub tasks: u64,
    /// Tasks whose latest attempt ended, whatever the outcome (`failed` is a part).
    pub done: u64,
    pub failed: u64,
}

/// A task of an open run whose current attempt ended without success.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct MonitorFailure {
    pub task_id: String,
    pub run_id: String,
    pub label: Option<String>,
    pub command: Option<String>,
    pub worker_id: Option<String>,
    /// `failed`, `cancelled`, `timed_out` or `interrupted`.
    pub outcome: String,
    /// `exit 1` or `signal 9`; `None` when no command ran.
    pub exit: Option<String>,
    pub created_at_ms: u64,
    pub terminal_at_ms: Option<u64>,
}

/// A task of an open run whose current attempt succeeded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct MonitorSuccess {
    pub run_id: String,
    pub label: Option<String>,
}

/// Why one worker was not chosen for a waiting task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct MonitorWait {
    pub worker_id: String,
    pub why: String,
    pub unmet: Vec<String>,
}

/// Open runs and what the live view needs beyond the unfinished tasks.
#[derive(Debug, Default, Serialize)]
pub(crate) struct MonitorOverview {
    pub runs: Vec<MonitorRun>,
    pub failures: Vec<MonitorFailure>,
    pub succeeded: Vec<MonitorSuccess>,
    /// The latest `task_waiting` decision of each asked task that has one.
    pub waiting: std::collections::BTreeMap<String, Vec<MonitorWait>>,
}

/// A matrix origin that was joined (`t` is the task): a placeholder that
/// never gets an attempt, whose outcome is `ci.core_outcome`. Nothing
/// releases it any more (`ci_waiting_runs` leaves it out); a retry that
/// removes `ci.core_outcome` makes it wait again.
const JOINED_ORIGIN: &str = "(coalesce(json_extract(t.spec_json,'$.ci.dynamic_origin'),0)=1 AND json_extract(t.spec_json,'$.ci.core_outcome') IS NOT NULL)";

pub(crate) const MONITOR_RUNS: usize = 64;
pub(crate) const MONITOR_FAILURES: usize = 128;
pub(crate) const MONITOR_SUCCESSES: usize = 512;
pub(crate) const MONITOR_WAITING: usize = 32;

fn termination_words(json: Option<&str>) -> (String, Option<String>) {
    let parsed = json.and_then(|j| serde_json::from_str::<crate::state::Termination>(j).ok());
    let Some(t) = parsed else {
        return ("failed".into(), None);
    };
    let exit = t.exit().map(|e| match e {
        crate::state::Exit::Code(c) => format!("exit {c}"),
        crate::state::Exit::Signal(s) => format!("signal {s}"),
    });
    (crate::scheduler::decide::word(&t.outcome()), exit)
}

// Keep argument values and local directory names out of monitor output.
fn executable(argv: &[String]) -> Option<String> {
    fn basename(value: &str) -> Option<String> {
        std::path::Path::new(value)
            .file_name()?
            .to_str()
            .map(str::to_owned)
    }
    let outer = basename(argv.first()?)?;
    if outer == "portool" && argv.get(1).is_some_and(|arg| arg == "exec") {
        let mut args = argv[2..].iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--" => {
                    return args
                        .next()
                        .and_then(|name| basename(name))
                        .map(|name| format!("{name} [portool]"))
                        .or(Some(outer))
                }
                "-e" | "--env-file" => {
                    args.next();
                }
                "--check-ports"
                | "--strict"
                | "--reallocate-on-conflict"
                | "--env-file-overrides" => {}
                value if value.starts_with("--env-file=") || value.starts_with("-e") => {}
                _ => break,
            }
        }
    }
    Some(outer)
}

#[cfg(test)]
mod monitor_command_tests {
    use super::executable;

    #[test]
    fn recognizes_only_a_leading_portool_exec_with_a_command() {
        for (args, expected) in [
            (
                vec!["/usr/bin/echo", "portool", "exec", "--", "secret"],
                "echo",
            ),
            (vec!["portool", "check"], "portool"),
            (vec!["portool", "exec", "--strict", "--"], "portool"),
            (
                vec![
                    "portool",
                    "exec",
                    "--env-file=a",
                    "-eb",
                    "--env-file-overrides",
                    "--",
                    "/bin/cat",
                    "secret",
                ],
                "cat [portool]",
            ),
        ] {
            assert_eq!(
                executable(&args.into_iter().map(String::from).collect::<Vec<_>>()).as_deref(),
                Some(expected)
            );
        }
    }
}

impl CoordinatorStore {
    /// The tasks that have not ended: those whose current attempt is not
    /// terminal, and those of open runs that were not placed and not
    /// cancelled. Unless `all`, a joined matrix origin ([`JOINED_ORIGIN`]) is
    /// left out: it is `held` but nothing will release it.
    pub(crate) fn monitor_tasks(&self, all: bool) -> Result<Vec<MonitorTask>> {
        let cancel = self.task_cancel;
        let pruning = self.pruning;
        let retry = self.retry_boundaries;
        self.db.call(move |c| {
            let boundary = current_boundary(retry);
            let uncancelled = match (cancel, all) {
                (true, true) => "t.cancel_requested_at_ms IS NULL".to_string(),
                (true, false) => format!("t.cancel_requested_at_ms IS NULL AND NOT {JOINED_ORIGIN}"),
                (false, true) => "1".into(),
                (false, false) => format!("NOT {JOINED_ORIGIN}"),
            };
            // A run that is being pruned is not shown (spec 25.3 (b)).
            let unmarked = unmarked("r", pruning);
            let sql = format!("SELECT t.task_id, t.run_id,
                coalesce(json_extract(t.spec_json,'$.ci.task.task_id'), json_extract(t.spec_json,'$.commands[0].node_id')),
                a.worker_id, coalesce(a.state, CASE WHEN json_extract(t.spec_json,'$.ci.hold') THEN 'held' ELSE 'queued' END),
                a.observation, t.created_at_ms, json_extract(t.spec_json,'$.commands[0].argv'), a.created_at_ms,
                CASE WHEN a.state <> 'terminal' AND a.observation = 'known' THEN (SELECT json_extract(e.payload_json,'$.stalled_since_ms') FROM event e
                    WHERE e.attempt_id=a.attempt_id AND e.kind='{stall}' ORDER BY e.seq DESC LIMIT 1) END
                FROM task t JOIN run r ON r.run_id=t.run_id
                LEFT JOIN attempt a ON a.attempt_id=(SELECT aa.attempt_id FROM attempt aa
                    WHERE aa.task_id=t.task_id AND aa.retired=0 {boundary} ORDER BY aa.generation DESC LIMIT 1)
                WHERE {unmarked} AND (a.state <> 'terminal' OR (a.attempt_id IS NULL AND r.closed_at_ms IS NULL AND {uncancelled}))
                ORDER BY t.created_at_ms, t.task_id", stall = crate::supervisor::stall::STALL_EVENT);
            let mut query = c.prepare(&sql)?;
            let mut rows = query.query([])?;
            let mut tasks = Vec::new();
            while let Some(row) = rows.next()? {
                let argv: Option<String> = row.get(7)?;
                let command = argv.as_deref().and_then(|json| serde_json::from_str::<Vec<String>>(json).ok()).and_then(|argv| executable(&argv));
                tasks.push(MonitorTask {
                    task_id: row.get(0)?, run_id: row.get(1)?, label: row.get(2)?, worker_id: row.get(3)?,
                    state: row.get(4)?, observation: row.get(5)?, created_at_ms: to_u64(row.get(6)?)?, command,
                    attempt_created_at_ms: row.get::<_, Option<i64>>(8)?.map(to_u64).transpose()?,
                    stalled_since_ms: row.get::<_, Option<i64>>(9)?.map(to_u64).transpose()?,
                    overrun: None,
                });
            }
            let running: Vec<&str> = tasks.iter().filter(|t| t.worker_id.is_some()).map(|t| t.task_id.as_str()).collect();
            let found = overruns(c, &running, cancel, crate::platform::wall_ms())?;
            for task in &mut tasks {
                task.overrun = found.get(&task.task_id).copied();
            }
            Ok(tasks)
        })
    }

    /// The open runs with their counts, the tasks that ended without success,
    /// the tasks that succeeded, and the latest waiting decision of each of
    /// `waiting` (at most `MONITOR_WAITING` of them are read). With `only`,
    /// the runs, failures and successes are those of the named runs alone,
    /// chosen before the bounds so that other runs do not take their places.
    pub(crate) fn monitor_overview(
        &self,
        waiting: &[String],
        only: Option<&[String]>,
    ) -> Result<MonitorOverview> {
        let pruning = self.pruning;
        let (retry, waiting_index) = (self.retry_boundaries, self.flags.waiting_index);
        let waiting: Vec<String> = waiting.iter().take(MONITOR_WAITING).cloned().collect();
        let only = only.map(|runs| serde_json::to_string(runs).expect("strings serialize"));
        self.db.call(move |c| {
            let boundary = current_boundary(retry);
            let unmarked = match only {
                Some(_) => format!(
                    "{} AND r.run_id IN (SELECT value FROM json_each(?1))",
                    unmarked("r", pruning)
                ),
                None => unmarked("r", pruning),
            };
            let bind: Vec<&dyn rusqlite::ToSql> = match &only {
                Some(runs) => vec![runs],
                None => vec![],
            };
            let text = |path: &str| format!("CASE WHEN json_type(r.spec_json,'$.origin.{path}')='text' THEN json_extract(r.spec_json,'$.origin.{path}') END");
            let outcome = "json_extract(a.termination_json,'$.outcome')";
            let latest = format!("LEFT JOIN attempt a ON a.attempt_id=(SELECT aa.attempt_id FROM attempt aa WHERE aa.task_id=t.task_id AND aa.retired=0 {boundary} ORDER BY aa.generation DESC LIMIT 1)");
            let real = "coalesce(json_extract(t.spec_json,'$.ci.task.inputs.belt_discovery.applied'),0)=0";
            let label = "coalesce(json_extract(t.spec_json,'$.ci.task.task_id'), json_extract(t.spec_json,'$.commands[0].node_id'))";
            let mut out = MonitorOverview::default();
            let runs_sql = format!("SELECT r.run_id, r.created_at_ms, {}, {}, {},
                count(t.task_id),
                coalesce(sum(a.state='terminal'),0),
                coalesce(sum(a.state='terminal' AND {outcome}<>'succeeded'),0)
                FROM run r LEFT JOIN task t ON t.run_id=r.run_id AND {real} {latest}
                WHERE r.closed_at_ms IS NULL AND {unmarked}
                GROUP BY r.run_id ORDER BY r.created_at_ms DESC, r.run_id DESC LIMIT {MONITOR_RUNS}",
                text("project"), text("branch"), text("host"));
            let mut q = c.prepare(&runs_sql)?;
            let mut rows = q.query(bind.as_slice())?;
            while let Some(row) = rows.next()? {
                let origin = MonitorOrigin { project: row.get(2)?, branch: row.get(3)?, host: row.get(4)? };
                let known = origin.project.is_some() || origin.branch.is_some() || origin.host.is_some();
                out.runs.push(MonitorRun {
                    run_id: row.get(0)?,
                    created_at_ms: to_u64(row.get(1)?)?,
                    origin: known.then_some(origin),
                    tasks: to_u64(row.get(5)?)?,
                    done: to_u64(row.get(6)?)?,
                    failed: to_u64(row.get(7)?)?,
                });
            }
            let ended = |cmp: &str, limit: usize| format!("SELECT t.task_id, t.run_id, {label}, a.worker_id, json_extract(t.spec_json,'$.commands[0].argv'), a.termination_json, a.created_at_ms, a.terminal_at_ms
                FROM task t JOIN run r ON r.run_id=t.run_id {latest}
                WHERE r.closed_at_ms IS NULL AND {unmarked} AND {real} AND a.state='terminal' AND {outcome}{cmp}'succeeded'
                ORDER BY t.created_at_ms, t.task_id LIMIT {limit}");
            let mut q = c.prepare(&ended("<>", MONITOR_FAILURES))?;
            let mut rows = q.query(bind.as_slice())?;
            while let Some(row) = rows.next()? {
                let argv: Option<String> = row.get(4)?;
                let command = argv.as_deref().and_then(|j| serde_json::from_str::<Vec<String>>(j).ok()).and_then(|a| executable(&a));
                let termination: Option<String> = row.get(5)?;
                let (outcome, exit) = termination_words(termination.as_deref());
                out.failures.push(MonitorFailure {
                    task_id: row.get(0)?, run_id: row.get(1)?, label: row.get(2)?, worker_id: row.get(3)?,
                    command, outcome, exit,
                    created_at_ms: to_u64(row.get(6)?)?,
                    terminal_at_ms: row.get::<_, Option<i64>>(7)?.map(to_u64).transpose()?,
                });
            }
            let mut q = c.prepare(&ended("=", MONITOR_SUCCESSES))?;
            let mut rows = q.query(bind.as_slice())?;
            while let Some(row) = rows.next()? {
                out.succeeded.push(MonitorSuccess { run_id: row.get(1)?, label: row.get(2)? });
            }
            for task in waiting {
                if let Some(found) = placement(c, &task, waiting_index)? {
                    let reasons = found.excluded.into_iter().map(|e| MonitorWait {
                        worker_id: e.worker_id.to_string(),
                        why: crate::scheduler::decide::word(&e.why),
                        unmet: e.unmet,
                    }).collect();
                    out.waiting.insert(task, reasons);
                }
            }
            Ok(out)
        })
    }
}

impl CoordinatorStore {
    /// Read only bounded collection status, never result_json or logs_json.
    pub fn query_collection_metadata(
        &self,
        attempt: &AttemptId,
    ) -> Result<(Option<String>, Option<u64>)> {
        if !self.collections {
            return Ok((None, None));
        }
        let attempt = attempt.to_string();
        self.db.call(move |c| {
            let row=c.query_row("SELECT CASE verdict WHEN 'complete' THEN 'complete' WHEN 'required_missing' THEN 'required_missing' WHEN 'gave_up' THEN 'gave_up' WHEN NULL THEN NULL ELSE CASE WHEN verdict IS NULL THEN NULL ELSE 'invalid' END END,closed_at_ms FROM collection WHERE attempt_id=?1",[attempt],|r|Ok((r.get::<_,Option<String>>(0)?,r.get::<_,Option<i64>>(1)?))).optional()?;
            let Some((verdict,closed))=row else {return Ok((None,None));};
            if verdict.as_deref()==Some("invalid") {return Err(StorageError::Corrupt("invalid collection verdict".into()));}
            let closed=closed.map(to_u64).transpose()?;
            Ok((verdict.filter(|_|closed.is_some()),closed))
        })
    }

    /// Why `attempt` ended without its command starting, as its worker last
    /// said (the `ci` failure line says the same); `None` when it did not.
    pub fn query_failure_reason(&self, attempt: &AttemptId) -> Result<Option<String>> {
        let attempt = attempt.to_string();
        self.db.call(move |c| {
            Ok(c.query_row(
                "SELECT json_extract(payload_json,'$.reason') FROM event WHERE attempt_id=?1 AND kind=?2 ORDER BY attempt_seq DESC LIMIT 1",
                params![attempt, crate::ci::FAILURE_REASON_EVENT],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten())
        })
    }

    /// One indexed run-ID step for GC; deliberately performs no task facts or counts.
    pub(crate) fn result_gc_next_run(&self, after: Option<RunId>) -> Result<Option<RunId>> {
        self.db.call(move |c| {
            let raw = c
                .query_row(RESULT_GC_NEXT_RUN, [after.map(String::from)], |r| {
                    r.get::<_, String>(0)
                })
                .optional()?;
            raw.map(|run| id("run", RunId::parse(&run))).transpose()
        })
    }

    pub fn query_runs(&self, n: u32, after: Option<RunId>) -> Result<Page<Run>> {
        let bound = limit(n)?;
        let (cancel, collections, retry) =
            (self.task_cancel, self.collections, self.retry_boundaries);
        // A run that is being pruned is not listed (spec 25.3 (b)).
        let unmarked = unmarked("r", self.pruning);
        self.db.call(move |c| {
            let c=c.unchecked_transaction()?;
            let mut q=c.prepare(&format!("SELECT r.run_id,r.created_at_ms,r.closed_at_ms,(SELECT count(*) FROM task t WHERE t.run_id=r.run_id) FROM run r WHERE r.run_id > coalesce(?1,'') AND {unmarked} ORDER BY r.run_id LIMIT ?2"))?;
            let raw=q.query_map(params![after.map(String::from),bound],|r|Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?,r.get::<_,Option<i64>>(2)?,r.get::<_,i64>(3)?)))?.collect::<std::result::Result<Vec<_>,_>>()?;
            let items=raw.into_iter().map(|(rid,created,closed,count)|Ok(Run{github_status:None,facts:run_facts(&c,&rid,cancel,collections,retry)?,run_id:id("run",RunId::parse(&rid))?,created_at_ms:to_u64(created)?,closed_at_ms:closed.map(to_u64).transpose()?,task_count:to_u64(count)?})).collect::<Result<Vec<_>>>()?;
            Ok(page(items,n,|r|r.run_id.to_string()))
        })
    }
    pub fn query_run(&self, run: RunId) -> Result<Option<Run>> {
        let (cancel, collections, retry) =
            (self.task_cancel, self.collections, self.retry_boundaries);
        // A run that is being pruned is not found; the mark and the facts
        // of the answer are one snapshot (spec 25.3 (b)).
        let unmarked = unmarked("run", self.pruning);
        self.db.call(move |c| {
            let c=c.unchecked_transaction()?;
            let raw=c.query_row(&format!("SELECT created_at_ms,closed_at_ms,(SELECT count(*) FROM task WHERE run_id=?1) FROM run WHERE run_id=?1 AND {unmarked}"),[run.as_str()],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,Option<i64>>(1)?,r.get::<_,i64>(2)?))).optional()?;
            raw.map(|(created,closed,count)|Ok(Run{github_status:super::ci::github_status(&c,run.as_str())?,facts:run_facts(&c,run.as_str(),cancel,collections,retry)?,run_id:run,created_at_ms:to_u64(created)?,closed_at_ms:closed.map(to_u64).transpose()?,task_count:to_u64(count)?})).transpose()
        })
    }
    /// Close the open runs that are complete: every task computed, every
    /// collection closed complete, nothing failed or uncertain, and no event
    /// for `grace_ms` (a submission that is still creating its tasks is not
    /// complete). A run that failed or was cancelled stays open: it can be
    /// retried, and a closed run cannot. At most `limit` runs are examined,
    /// the ones after `after` (oldest first); the cursor to resume from is
    /// returned (`None` once the end was reached, so the next call starts over:
    /// runs that stay open on purpose never hide a newer complete run). A run
    /// whose facts cannot be read is reported on stderr and skipped, so it
    /// never stalls the cursor. Returns the runs closed.
    pub fn close_complete_runs(
        &self,
        at_ms: u64,
        grace_ms: u64,
        limit: u32,
        after: Option<&str>,
    ) -> Result<(Vec<RunId>, Option<String>)> {
        let after = after.map(String::from);
        let (cancel, collections, retry) =
            (self.task_cancel, self.collections, self.retry_boundaries);
        let unmarked = unmarked("r", self.pruning);
        let quiet = to_i64(at_ms.saturating_sub(grace_ms))?;
        self.db.write(move |tx| {
            let candidates: Vec<String> = {
                let mut q = tx.prepare(&format!(
                    "SELECT r.run_id FROM run r WHERE r.closed_at_ms IS NULL AND {unmarked}
                     AND r.created_at_ms<=?1
                     AND coalesce((SELECT max(e.at_ms) FROM event e WHERE e.run_id=r.run_id),0)<=?1
                     AND EXISTS(SELECT 1 FROM task t WHERE t.run_id=r.run_id)
                     AND r.run_id>coalesce(?3,'')
                     ORDER BY r.run_id LIMIT ?2"
                ))?;
                let rows = q.query_map(params![quiet, i64::from(limit), after], |r| r.get(0))?;
                rows.collect::<std::result::Result<_, _>>()?
            };
            let next = if candidates.len() >= limit as usize {
                candidates.last().cloned()
            } else {
                None
            };
            let mut closed = Vec::new();
            for run in candidates {
                // A run that cannot be read is skipped, not retried in this
                // window: it must not stop the later runs from closing.
                let run_id = match id("run", RunId::parse(&run)) {
                    Ok(run_id) => run_id,
                    Err(error) => {
                        eprintln!("closing complete runs: skipped {run}: {error}");
                        continue;
                    }
                };
                let f = match run_facts(tx, &run, cancel, collections, retry) {
                    Ok(f) => f,
                    Err(error) => {
                        eprintln!("closing complete runs: skipped {run}: {error}");
                        continue;
                    }
                };
                if f.compute_complete
                    && f.collection_complete
                    && f.non_successful_tasks == 0
                    && f.uncertain_tasks == 0
                    && f.collection_failed_tasks == 0
                    && f.required_artifact_missing_tasks == 0
                {
                    tx.execute(
                        "UPDATE run SET closed_at_ms=?1 WHERE run_id=?2 AND closed_at_ms IS NULL",
                        params![to_i64(at_ms)?, run],
                    )?;
                    common::append_event(
                        tx,
                        Some(&run),
                        None,
                        "run_closed",
                        &serde_json::json!({}),
                        at_ms,
                    )?;
                    closed.push(run_id);
                }
            }
            Ok((closed, next))
        })
    }
    pub fn query_tasks(&self, run: RunId, n: u32, after: Option<TaskId>) -> Result<Page<Task>> {
        let bound = limit(n)?;
        let cancel = self.task_cancel;
        let task_cancel = cancel;
        let pruning = self.pruning;
        let (retry, waiting_index) = (self.retry_boundaries, self.flags.waiting_index);
        self.db.call(move |c| {
            let c=&c.unchecked_transaction()?;
            if run_marked(c,run.as_str(),pruning)? { return Err(run_pruned(run.as_str())); }
            if !c.query_row("SELECT EXISTS(SELECT 1 FROM run WHERE run_id=?1)",[run.as_str()],|r|r.get::<_,bool>(0))? { return Err(not_found(format!("run {run}"))); }
            let cancel=if cancel {"cancel_requested_at_ms"}else{"NULL"};
            let mut q=c.prepare(&format!("SELECT task_id,created_at_ms,{cancel} FROM task WHERE run_id=?1 AND task_id>coalesce(?2,'') ORDER BY task_id LIMIT ?3"))?;
            let raw=q.query_map(params![run.as_str(),after.map(String::from),bound],|r|Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?,r.get::<_,Option<i64>>(2)?)))?.collect::<std::result::Result<Vec<_>,_>>()?;
            let mut items=raw.into_iter().map(|(tid,created,cancel)|{let current_attempt=current(c,&tid,retry)?;Ok(Task{unrunnable:unrunnable(c,&tid)?,plan_task:plan_task(c,&tid)?,placement: if cancel.is_none() && current_attempt.is_none() {placement(c,&tid,waiting_index)?} else {None},in_place:in_place(c,&tid)?,current_attempt,lease_replaced:lease_replaced(c,&tid)?,task_id:id("task",TaskId::parse(&tid))?,run_id:run.clone(),created_at_ms:to_u64(created)?,cancel_requested_at_ms:cancel.map(to_u64).transpose()?})}).collect::<Result<Vec<_>>>()?;
            mark_overruns(c,&mut items,task_cancel,crate::platform::wall_ms())?;
            Ok(page(items,n,|t|t.task_id.to_string()))
        })
    }
    pub fn query_task(&self, task: TaskId) -> Result<Option<Task>> {
        let cancel = self.task_cancel;
        let task_cancel = cancel;
        let pruning = self.pruning;
        let (retry, waiting_index) = (self.retry_boundaries, self.flags.waiting_index);
        self.db.call(move |c| {
            let c = &c.unchecked_transaction()?;
            let cancel = if cancel {
                "cancel_requested_at_ms"
            } else {
                "NULL"
            };
            let raw = c
                .query_row(
                    &format!("SELECT run_id,created_at_ms,{cancel} FROM task WHERE task_id=?1"),
                    [task.as_str()],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, Option<i64>>(2)?,
                        ))
                    },
                )
                .optional()?;
            // A task of a run that is being pruned is not found.
            let raw = match raw {
                Some((run, ..)) if run_marked(c, &run, pruning)? => None,
                raw => raw,
            };
            let found = raw
                .map(|(run, created, cancel)| -> Result<Task> {
                    let current_attempt = current(c, task.as_str(), retry)?;
                    Ok(Task {
                        unrunnable: unrunnable(c, task.as_str())?,
                        plan_task: plan_task(c, task.as_str())?,
                        placement: if cancel.is_none() && current_attempt.is_none() {
                            placement(c, task.as_str(), waiting_index)?
                        } else {
                            None
                        },
                        in_place: in_place(c, task.as_str())?,
                        current_attempt,
                        lease_replaced: lease_replaced(c, task.as_str())?,
                        task_id: task,
                        run_id: id("run", RunId::parse(&run))?,
                        created_at_ms: to_u64(created)?,
                        cancel_requested_at_ms: cancel.map(to_u64).transpose()?,
                    })
                })
                .transpose()?;
            let mut tasks: Vec<Task> = found.into_iter().collect();
            mark_overruns(c, &mut tasks, task_cancel, crate::platform::wall_ms())?;
            Ok(tasks.pop())
        })
    }
    /// Ordered by generation, including retired attempts. The cursor is a generation.
    pub fn query_attempts(
        &self,
        task: TaskId,
        n: u32,
        after: Option<Generation>,
    ) -> Result<Page<AttemptRecord>> {
        let bound = limit(n)?;
        let pruning = self.pruning;
        self.db.call(move |c| {
            let c=&c.unchecked_transaction()?;
            if pruning { refuse_pruned_task(c,task.as_str())?; }
            if !c.query_row("SELECT EXISTS(SELECT 1 FROM task WHERE task_id=?1)",[task.as_str()],|r|r.get::<_,bool>(0))? { return Err(not_found(format!("task {task}"))); }
            let mut q=c.prepare(&format!("SELECT {ATTEMPT_COLS} FROM attempt WHERE task_id=?1 AND (?2 IS NULL OR generation>?2) ORDER BY generation LIMIT ?3"))?;
            let mut rows=q.query(params![task.as_str(),after.map(|g|to_i64(g.0)).transpose()?,bound])?;
            let mut items=Vec::new(); while let Some(row)=rows.next()? { items.push(attempt_from_row(row)?); }
            Ok(page(items,n,|a|a.generation.0.to_string()))
        })
    }
}

/// The condition that an attempt `aa` of task `t` is of the current retry
/// boundary, for a file that has `task.min_generation` (`retry`).
pub(super) fn current_boundary(retry: bool) -> &'static str {
    if retry {
        "AND aa.generation>=t.min_generation"
    } else {
        ""
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn metadata_pages_include_closed_runs_and_preserve_epoch() {
        let root = crate::test_tmp::tempdir().unwrap();
        let owner = CoordinatorStore::open(root.path(), 1).unwrap();
        let epoch = owner.epoch();
        let mut runs = Vec::new();
        for i in 0..3 {
            let run = RunId::generate();
            owner
                .create_run(&run, None, None, &json!({"secret":"DO_NOT_EXPOSE"}), i)
                .unwrap();
            owner.close_run(&run, i + 10).unwrap();
            runs.push(run);
        }
        runs.sort();
        let reader = CoordinatorStore::open_read_only(root.path()).unwrap();
        let first = reader.query_runs(2, None).unwrap();
        assert_eq!(first.items.len(), 2);
        assert_eq!(first.next_cursor.as_deref(), Some(runs[1].as_str()));
        assert!(first.items.iter().all(|r| r.closed_at_ms.is_some()));
        let last = reader.query_runs(2, Some(runs[1].clone())).unwrap();
        assert_eq!(last.items.len(), 1);
        assert!(last.next_cursor.is_none());
        assert_eq!(last.items[0].run_id, runs[2]);
        assert!(!serde_json::to_string(&first)
            .unwrap()
            .contains("DO_NOT_EXPOSE"));
        assert_eq!(reader.epoch(), epoch);
        assert_eq!(owner.epoch(), epoch);
        for n in [0, 65, u32::MAX] {
            assert!(reader.query_runs(n, None).is_err());
        }
        assert!(reader.query_run(RunId::generate()).unwrap().is_none());
    }
    #[test]
    fn task_pages_distinguish_missing_and_empty_parents() {
        let root = crate::test_tmp::tempdir().unwrap();
        let owner = CoordinatorStore::open(root.path(), 1).unwrap();
        let run = RunId::generate();
        owner.create_run(&run, None, None, &json!({}), 1).unwrap();
        assert!(owner
            .query_tasks(run.clone(), 1, None)
            .unwrap()
            .items
            .is_empty());
        assert!(matches!(
            owner.query_tasks(RunId::generate(), 1, None),
            Err(StorageError::NotFound { .. })
        ));
        let mut tasks = Vec::new();
        for _ in 0..3 {
            let t = TaskId::generate();
            owner
                .create_task(&t, &run, &json!({"argv":["PRIVATE"]}), 2)
                .unwrap();
            tasks.push(t);
        }
        tasks.sort();
        let first = owner.query_tasks(run.clone(), 2, None).unwrap();
        assert_eq!(first.next_cursor.as_deref(), Some(tasks[1].as_str()));
        let last = owner.query_tasks(run, 2, Some(tasks[1].clone())).unwrap();
        assert_eq!(last.items[0].task_id, tasks[2]);
        assert!(last.next_cursor.is_none());
        assert_eq!(
            owner.query_task(tasks[0].clone()).unwrap().unwrap().task_id,
            tasks[0]
        );
        assert!(owner.query_task(TaskId::generate()).unwrap().is_none());
        let empty = owner.query_attempts(tasks[0].clone(), 1, None).unwrap();
        assert!(empty.items.is_empty());
        assert!(empty.next_cursor.is_none());
        assert!(matches!(
            owner.query_attempts(TaskId::generate(), 1, None),
            Err(StorageError::NotFound { .. })
        ));
        assert!(!serde_json::to_string(&first).unwrap().contains("PRIVATE"));
    }
    #[test]
    fn history_keeps_retired_generations_and_resumes_exclusively() {
        let root = crate::test_tmp::tempdir().unwrap();
        let owner = CoordinatorStore::open(root.path(), 1).unwrap();
        let run = RunId::generate();
        let task = TaskId::generate();
        owner.create_run(&run, None, None, &json!({}), 1).unwrap();
        owner.create_task(&task, &run, &json!({}), 1).unwrap();
        for at in 2..5 {
            let aid = AttemptId::generate();
            owner
                .create_attempt(
                    NewAttempt {
                        attempt_id: aid.clone(),
                        task_id: task.clone(),
                        worker_id: WorkerId::parse("test").unwrap(),
                        payload_hash: Digest::of_bytes(b"payload"),
                        permit_id: None,
                    },
                    at,
                )
                .unwrap();
            owner.begin_retire(&aid, "test", at).unwrap();
            owner.confirm_retire(&aid, at).unwrap();
        }
        let first = owner.query_attempts(task.clone(), 2, None).unwrap();
        assert_eq!(first.items.len(), 2);
        assert!(first.items.iter().all(|a| a.retired));
        assert_eq!(first.next_cursor.as_deref(), Some("2"));
        let next = owner.query_attempts(task, 2, Some(Generation(2))).unwrap();
        assert_eq!(next.items.len(), 1);
        assert_eq!(next.items[0].generation, Generation(3));
        assert!(next.next_cursor.is_none());
    }
    #[test]
    fn whole_run_facts_include_failures_uncertainty_and_uncollected_outside_page() {
        use crate::results::plan::Verdict;
        use crate::state::Outcome;
        let root = crate::test_tmp::tempdir().unwrap();
        let owner = CoordinatorStore::open(root.path(), 1).unwrap();
        let run = RunId::generate();
        owner.create_run(&run, None, None, &json!({}), 1).unwrap();
        let mut tasks = (0..3).map(|_| TaskId::generate()).collect::<Vec<_>>();
        tasks.sort();
        let mut aids = Vec::new();
        for (index, task) in tasks.iter().enumerate() {
            owner.create_task(task, &run, &json!({}), 1).unwrap();
            let aid = AttemptId::generate();
            aids.push(aid.clone());
            owner
                .create_attempt(
                    NewAttempt {
                        attempt_id: aid.clone(),
                        task_id: task.clone(),
                        worker_id: WorkerId::parse("test").unwrap(),
                        payload_hash: Digest::of_bytes(b"payload"),
                        permit_id: None,
                    },
                    2,
                )
                .unwrap();
            if index == 2 {
                owner.set_observation(&aid, Observation::Unknown).unwrap();
                continue;
            }
            for state in [
                AttemptState::Preparing,
                AttemptState::Ready,
                AttemptState::Starting,
                AttemptState::Active,
                AttemptState::Finalizing,
            ] {
                owner.transition_attempt(&aid, state, 3).unwrap();
            }
            let outcome = if index == 0 {
                Outcome::Succeeded
            } else {
                Outcome::Failed
            };
            owner
                .finalize_attempt(&aid, Termination::new(outcome, None, None).unwrap(), 4)
                .unwrap();
            if index == 0 {
                let digest = Digest::of_bytes(b"result");
                owner
                    .begin_collection(&aid, &digest, &json!({}), &[], &[], 5)
                    .unwrap();
                owner
                    .close_collection(&aid, Some(&digest), Verdict::Complete, true, 6)
                    .unwrap();
            }
        }
        let first = owner.query_tasks(run.clone(), 1, None).unwrap();
        assert_eq!(first.items[0].task_id, tasks[0]);
        assert_eq!(
            first.items[0]
                .current_attempt
                .as_ref()
                .unwrap()
                .termination
                .as_ref()
                .unwrap()
                .outcome(),
            Outcome::Succeeded
        );
        assert!(first.next_cursor.is_some());
        let summary = owner.query_run(run.clone()).unwrap().unwrap();
        let facts = summary.facts;
        assert_eq!(summary.task_count, 3);
        assert_eq!(facts.computed_tasks, 2);
        assert_eq!(facts.collected_tasks, 1);
        assert_eq!(facts.uncertain_tasks, 1);
        assert_eq!(facts.non_successful_tasks, 1);
        assert!(!facts.compute_complete);
        assert!(!facts.collection_complete);
        let listed = owner.query_runs(1, None).unwrap();
        assert!(!listed.items[0].facts.collection_complete);
        owner
            .close_collection(&aids[1], None, Verdict::GaveUp, false, 7)
            .unwrap();
        for state in [
            AttemptState::Preparing,
            AttemptState::Ready,
            AttemptState::Starting,
            AttemptState::Active,
            AttemptState::Finalizing,
        ] {
            owner.transition_attempt(&aids[2], state, 8).unwrap();
        }
        owner
            .finalize_attempt(
                &aids[2],
                Termination::new(Outcome::Succeeded, None, None).unwrap(),
                9,
            )
            .unwrap();
        let digest = Digest::of_bytes(b"missing-result");
        owner
            .begin_collection(&aids[2], &digest, &json!({}), &[], &[], 10)
            .unwrap();
        owner
            .close_collection(&aids[2], Some(&digest), Verdict::RequiredMissing, true, 11)
            .unwrap();
        let facts = owner.query_run(run).unwrap().unwrap().facts;
        assert!(facts.compute_complete);
        assert!(!facts.collection_complete);
        assert_eq!(facts.collected_tasks, 1);
        assert_eq!(facts.collection_failed_tasks, 1);
        assert_eq!(facts.required_artifact_missing_tasks, 1);
        let aid = aids[0].to_string();
        owner.db.write(move |tx|{tx.execute("UPDATE collection SET result_json=zeroblob(8388608),logs_json=zeroblob(8388608) WHERE attempt_id=?1",[aid])?;Ok(())}).unwrap();
        let response = owner
            .query(crate::service::query::Query::Attempts {
                task_id: tasks[0].clone(),
                limit: 64,
                after: None,
            })
            .unwrap();
        let bytes = serde_json::to_vec(&response).unwrap();
        assert!(bytes.len() < crate::service::resident::MAX_REQUEST_BYTES);
        let crate::service::query::Response::Attempts { page } = response else {
            panic!("wrong response")
        };
        assert_eq!(
            page.items[0].collection_verdict.as_deref(),
            Some("complete")
        );
        assert_eq!(page.items[0].collection_closed_at_ms, Some(6));
        // No reason was given: none is shown (and none is serialized).
        assert_eq!(page.items[0].failure_reason, None);
        assert!(!String::from_utf8(bytes).unwrap().contains("failure_reason"));
        // The last reason the worker gave is shown with the attempt.
        for (why, at) in [("first", 12), ("agent_prepare_failed: BLOCKED x", 13)] {
            owner
                .append_event(
                    None,
                    Some(&aids[0]),
                    crate::ci::FAILURE_REASON_EVENT,
                    &json!({ "reason": why }),
                    at,
                )
                .unwrap();
        }
        owner
            .append_event(
                None,
                Some(&aids[0]),
                "other",
                &json!({ "reason": "no" }),
                14,
            )
            .unwrap();
        assert_eq!(
            owner.query_failure_reason(&aids[0]).unwrap().as_deref(),
            Some("agent_prepare_failed: BLOCKED x")
        );
        assert_eq!(owner.query_failure_reason(&aids[1]).unwrap(), None);
        let crate::service::query::Response::Attempts { page } = owner
            .query(crate::service::query::Query::Attempts {
                task_id: tasks[0].clone(),
                limit: 64,
                after: None,
            })
            .unwrap()
        else {
            panic!("wrong response")
        };
        assert_eq!(
            page.items[0].failure_reason.as_deref(),
            Some("agent_prepare_failed: BLOCKED x")
        );
    }
    fn matrix_origin_run(owner: &CoordinatorStore) -> (RunId, TaskId, TaskId) {
        let run = RunId::generate();
        owner.create_run(&run, None, None, &json!({}), 1).unwrap();
        let (origin, real) = (TaskId::generate(), TaskId::generate());
        owner
            .create_task(
                &origin,
                &run,
                &json!({"ci": {"dynamic_origin": true, "hold": true}}),
                1,
            )
            .unwrap();
        owner.create_task(&real, &run, &json!({}), 1).unwrap();
        (run, origin, real)
    }
    #[test]
    fn a_joined_matrix_origin_counts_as_computed_and_collected_like_control_reads_it() {
        let root = crate::test_tmp::tempdir().unwrap();
        let owner = CoordinatorStore::open(root.path(), 1).unwrap();
        let (run, origin, _) = matrix_origin_run(&owner);
        let before = owner.query_run(run.clone()).unwrap().unwrap().facts;
        assert!(!before.compute_complete);
        owner
            .db
            .write(move |tx| {
                tx.execute("UPDATE task SET spec_json=json_set(spec_json,'$.ci.core_outcome','success') WHERE task_id=?1", [origin.as_str()])?;
                Ok(())
            })
            .unwrap();
        let after = owner.query_run(run).unwrap().unwrap().facts;
        assert_eq!(after.computed_tasks, before.computed_tasks + 1);
        assert_eq!(after.collected_tasks, before.collected_tasks + 1);
        assert_eq!(after.non_successful_tasks, before.non_successful_tasks);
    }
    #[test]
    fn a_failed_matrix_origin_is_a_non_success() {
        let root = crate::test_tmp::tempdir().unwrap();
        let owner = CoordinatorStore::open(root.path(), 1).unwrap();
        let (run, origin, _) = matrix_origin_run(&owner);
        owner
            .db
            .write(move |tx| {
                tx.execute("UPDATE task SET spec_json=json_set(spec_json,'$.ci.core_outcome','failure') WHERE task_id=?1", [origin.as_str()])?;
                Ok(())
            })
            .unwrap();
        let facts = owner.query_run(run).unwrap().unwrap().facts;
        assert_eq!(facts.non_successful_tasks, 1);
    }
    #[test]
    fn a_run_is_closed_only_when_complete_and_quiet() {
        let root = crate::test_tmp::tempdir().unwrap();
        let owner = CoordinatorStore::open(root.path(), 1).unwrap();
        let join = |origin: &TaskId, status: &str| {
            let (origin, status) = (origin.to_string(), status.to_string());
            owner
                .db
                .write(move |tx| {
                    tx.execute("UPDATE task SET spec_json=json_set(spec_json,'$.ci.core_outcome',?2) WHERE task_id=?1", [&origin, &status])?;
                    Ok(())
                })
                .unwrap();
        };
        let (open, origin, real) = matrix_origin_run(&owner);
        join(&origin, "success");
        // The real task is still queued.
        assert!(owner
            .close_complete_runs(1_000_000, 10, 10, None)
            .unwrap()
            .0
            .is_empty());
        // A cancelled task makes the run non-successful: it stays open for retry.
        owner.cancel_task(&real, 5).unwrap();
        assert!(owner
            .close_complete_runs(1_000_000, 10, 10, None)
            .unwrap()
            .0
            .is_empty());
        assert!(owner
            .query_run(open)
            .unwrap()
            .unwrap()
            .closed_at_ms
            .is_none());
        // A run of one joined origin is complete, but only once it was quiet.
        let done = RunId::generate();
        owner
            .create_run(&done, None, None, &json!({}), 100)
            .unwrap();
        let only = TaskId::generate();
        owner
            .create_task(&only, &done, &json!({"ci": {"dynamic_origin": true}}), 100)
            .unwrap();
        join(&only, "success");
        assert!(owner
            .close_complete_runs(105, 10, 10, None)
            .unwrap()
            .0
            .is_empty());
        let closed = owner
            .close_complete_runs(1_000_000, 10, 10, None)
            .unwrap()
            .0;
        assert_eq!(closed, vec![done.clone()]);
        assert_eq!(
            owner.query_run(done).unwrap().unwrap().closed_at_ms,
            Some(1_000_000)
        );
        assert!(owner
            .close_complete_runs(2_000_000, 10, 10, None)
            .unwrap()
            .0
            .is_empty());
    }
    #[test]
    fn runs_that_stay_open_do_not_hide_a_newer_complete_run() {
        let root = crate::test_tmp::tempdir().unwrap();
        let owner = CoordinatorStore::open(root.path(), 1).unwrap();
        // Three older runs that never close (cancelled: kept for a retry).
        for _ in 0..3 {
            let (_, origin, real) = matrix_origin_run(&owner);
            owner
                .db
                .write(move |tx| {
                    tx.execute("UPDATE task SET spec_json=json_set(spec_json,'$.ci.core_outcome','success') WHERE task_id=?1", [origin.as_str()])?;
                    Ok(())
                })
                .unwrap();
            owner.cancel_task(&real, 5).unwrap();
        }
        let done = RunId::generate();
        owner
            .create_run(&done, None, None, &json!({}), 100)
            .unwrap();
        let only = TaskId::generate();
        owner
            .create_task(&only, &done, &json!({"ci": {"dynamic_origin": true}}), 100)
            .unwrap();
        owner
            .db
            .write({
                let only = only.to_string();
                move |tx| {
                    tx.execute("UPDATE task SET spec_json=json_set(spec_json,'$.ci.core_outcome','success') WHERE task_id=?1", [&only])?;
                    Ok(())
                }
            })
            .unwrap();
        // A window of two sees only stuck runs; the cursor moves on past them.
        let (closed, next) = owner.close_complete_runs(1_000_000, 10, 2, None).unwrap();
        assert!(closed.is_empty());
        let next = next.expect("a full window leaves a cursor");
        let (closed, next) = owner
            .close_complete_runs(1_000_000, 10, 2, Some(next.as_str()))
            .unwrap();
        assert_eq!(closed, vec![done.clone()]);
        // The end of the runs is reached: the next call starts over.
        let (closed, next) = owner
            .close_complete_runs(1_000_000, 10, 2, next.as_deref())
            .unwrap();
        assert!(closed.is_empty() && next.is_none());
        assert_eq!(
            owner.query_run(done).unwrap().unwrap().closed_at_ms,
            Some(1_000_000)
        );
    }
    #[test]
    fn a_run_that_cannot_be_read_does_not_stall_the_cursor() {
        let root = crate::test_tmp::tempdir().unwrap();
        let owner = CoordinatorStore::open(root.path(), 1).unwrap();
        // Sorts before every generated run id and is not a run id.
        owner
            .db
            .write(|tx| {
                tx.execute("INSERT INTO run(run_id,spec_json,created_at_ms) VALUES('bad','{}',100)", [])?;
                tx.execute("INSERT INTO task(task_id,run_id,spec_json,created_at_ms) VALUES('bad-task','bad','{}',100)", [])?;
                Ok(())
            })
            .unwrap();
        let done = RunId::generate();
        owner
            .create_run(&done, None, None, &json!({}), 100)
            .unwrap();
        let only = TaskId::generate();
        owner
            .create_task(&only, &done, &json!({"ci": {"dynamic_origin": true}}), 100)
            .unwrap();
        let t = only.to_string();
        owner
            .db
            .write(move |tx| {
                tx.execute("UPDATE task SET spec_json=json_set(spec_json,'$.ci.core_outcome','success') WHERE task_id=?1", [&t])?;
                Ok(())
            })
            .unwrap();
        // A window of one holds only the bad run; the cursor still moves on.
        let (closed, next) = owner.close_complete_runs(1_000_000, 10, 1, None).unwrap();
        assert!(closed.is_empty());
        assert_eq!(next.as_deref(), Some("bad"));
        let (closed, _) = owner
            .close_complete_runs(1_000_000, 10, 1, next.as_deref())
            .unwrap();
        assert_eq!(closed, vec![done]);
    }
}
