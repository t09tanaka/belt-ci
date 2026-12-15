//! The coordinator against workers that keep the worker side of the
//! contract (spec chapter 11) in memory: A19 (lost ACK, retire before a new
//! placement), A21 (a link that is gone), A22 (the parent stopped for long),
//! A23 (a restarted parent adopts), with a crash of the parent at each
//! boundary of a placement: recorded and not sent, sent and the ACK lost,
//! retire sent and not confirmed.
//!
//! No process is started here. A "crash" is the coordinator dropped where it
//! stands and its database opened again.

use crate::common::{alive, read_pid};
use crate::worker_agent;
use belt::coordinator::policy::Limits;
use belt::coordinator::{
    Coordinator, CoordinatorConfig, CoordinatorError, LinkError, TaskSpec, WorkerLink,
};
use belt::error::{ApiError, BlockedReason, ConflictReason, ErrorCode};
use belt::ids::*;
use belt::results::{CollectConfig, CollectReport, ResultStore};
use belt::scheduler::{CostModel, Scheduler, SchedulerConfig, UnknownCosts};
use belt::state::{AttemptState, Observation, Outcome, Receipt, Receipts, Termination};
use belt::storage::{AttemptRecord, CoordinatorStore, StorageError};
use belt::wire::*;
use belt::worker::policy::{load_counts, retire_status};
use belt::worker::Agent;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;

mod shared_admission;

// ------------------------------------------------------------ the workers

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Inspect,
    Forecast,
    Get,
    Submit,
    Cancel,
    Retire,
    Renew,
}

/// What a fake worker says when it is asked for a forecast.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Says {
    /// A finish time (`measured`), or a ranking (`fallback`).
    Number(RuntimeSource),
    /// No number: a command of its own ran past its history.
    Nothing,
    /// An error.
    Error,
    /// It never answers.
    Silence,
}

/// How a fake worker forecasts: every task it holds, and every one the
/// question says is on its way, takes `run_ms`, one after the other; the
/// asked task is ready after the delay the question names, which overlaps
/// that queue.
#[derive(Debug, Clone)]
pub(crate) struct Forecasting {
    pub(crate) run_ms: u64,
    pub(crate) says: Says,
    pub(crate) boot: &'static str,
    pub(crate) epoch: u64,
    pub(crate) ttl_ms: u64,
    /// The answer takes this long.
    pub(crate) delay_ms: u64,
}

/// Where a request is lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lost {
    /// It never arrives.
    Request,
    /// It is carried out and its answer never arrives.
    Answer,
}

#[derive(Debug, Clone)]
pub(crate) struct Held {
    pub(crate) payload: AttemptPayload,
    pub(crate) hash: PayloadHash,
    pub(crate) state: AttemptState,
    pub(crate) termination: Option<Termination>,
    pub(crate) receipts: Receipts,
    pub(crate) retired: bool,
    pub(crate) launches: u32,
    pub(crate) lease: Option<LeaseKey>,
    pub(crate) renewals: u32,
    /// How long its command has made no progress, as the worker answers.
    pub(crate) stalled_for_ms: Option<u64>,
    /// When it began a step that starts no command, as the worker answers.
    pub(crate) in_process_step_at_ms: Option<u64>,
    /// The worker stopped it because its lease ran out, and says so.
    pub(crate) lease_lost: bool,
}

/// Which worker runs which task now, over all workers of a test: a task
/// that runs in two places at once is the failure everything here prevents.
#[derive(Default)]
pub(crate) struct Cluster {
    running: Mutex<BTreeMap<TaskId, String>>,
    starts: Mutex<Vec<(TaskId, AttemptId, String)>>,
}

impl Cluster {
    pub(crate) fn starts_of(&self, task: &TaskId) -> Vec<String> {
        let starts = self.starts.lock().unwrap();
        starts
            .iter()
            .filter(|(t, _, _)| t == task)
            .map(|(_, _, w)| w.clone())
            .collect()
    }
}

pub(crate) struct State {
    pub(crate) capabilities: Option<belt::toolchain::capability::WorkerCapabilities>,
    pub(crate) max_epoch: u64,
    pub(crate) held: BTreeMap<AttemptId, Held>,
    pub(crate) tombstones: BTreeSet<AttemptId>,
    pub(crate) offline: bool,
    pub(crate) lose: Vec<(Op, Lost)>,
    pub(crate) lose_forecast_at: Option<usize>,
    pub(crate) overloaded: bool,
    pub(crate) refuse: bool,
    /// What a new submit is answered with instead of being taken.
    pub(crate) fault: Option<ApiError>,
    pub(crate) slow_stop: bool,
    /// How a command that is being retired ends, when not by the stop.
    pub(crate) ends_in_retire: Option<Outcome>,
    /// The `get_attempt` that follows a retire gets no answer.
    pub(crate) lose_get_after_retire: bool,
    /// After `inspect`, nothing is answered and nothing returns.
    pub(crate) stall: bool,
    pub(crate) draining: bool,
    pub(crate) limits: (u32, u32),
    /// Attempts of other members that are not terminal here: they fill the
    /// window like this member's own, and nothing else of them is seen.
    pub(crate) foreign: u32,
    /// The requests that were carried out, in order.
    pub(crate) log: Vec<(Op, AttemptId)>,
    /// What `inspect` says its id is.
    pub(crate) says: WorkerId,
    pub(crate) forecasting: Forecasting,
    /// Every forecast question that arrived, in order.
    pub(crate) asked: Vec<ForecastRequest>,
    /// Every request that arrived, answered or not, in order.
    pub(crate) received: Vec<Op>,
}

impl State {
    /// The admission window as the worker counts it.
    fn window(&self) -> belt::wire::AdmissionWindow {
        let (active, pending) = load_counts(self.held.values().map(|h| h.state));
        let own = u64::from(active + pending);
        belt::wire::AdmissionWindow {
            limit: u64::from(self.limits.0) + u64::from(self.limits.1),
            used: own + u64::from(self.foreign),
            own,
            foreign: u64::from(self.foreign),
        }
    }
}

pub(crate) struct FakeWorker {
    pub(crate) id: WorkerId,
    cluster: Arc<Cluster>,
    pub(crate) state: Mutex<State>,
}

fn err(code: ErrorCode) -> ApiError {
    ApiError::new(code, format!("{code}"))
}

fn ended(outcome: Outcome) -> Termination {
    Termination::new(outcome, None, None).unwrap()
}

impl FakeWorker {
    fn new(name: &str, cluster: &Arc<Cluster>, limits: (u32, u32)) -> Arc<FakeWorker> {
        let id = WorkerId::parse(name).unwrap();
        Arc::new(FakeWorker {
            id: id.clone(),
            cluster: Arc::clone(cluster),
            state: Mutex::new(State {
                capabilities: None,
                max_epoch: 0,
                held: BTreeMap::new(),
                tombstones: BTreeSet::new(),
                offline: false,
                lose: Vec::new(),
                lose_forecast_at: None,
                overloaded: false,
                refuse: false,
                fault: None,
                slow_stop: false,
                ends_in_retire: None,
                lose_get_after_retire: false,
                stall: false,
                draining: false,
                limits,
                foreign: 0,
                log: Vec::new(),
                says: id,
                forecasting: Forecasting {
                    run_ms: 10_000,
                    says: Says::Number(RuntimeSource::Measured),
                    boot: "boot-1",
                    epoch: 1,
                    // Long: a test that is about something else must not
                    // turn on how fast the machine is.
                    ttl_ms: 600_000,
                    delay_ms: 0,
                },
                asked: Vec::new(),
                received: Vec::new(),
            }),
        })
    }

    pub(crate) fn set(&self, f: impl FnOnce(&mut State)) {
        f(&mut self.state.lock().unwrap());
    }

    pub(crate) fn held(&self, a: &AttemptId) -> Option<Held> {
        self.state.lock().unwrap().held.get(a).cloned()
    }

    pub(crate) fn holds(&self) -> Vec<AttemptId> {
        self.state.lock().unwrap().held.keys().cloned().collect()
    }

    pub(crate) fn count(&self, op: Op) -> usize {
        let s = self.state.lock().unwrap();
        s.log.iter().filter(|(o, _)| *o == op).count()
    }

    /// How many requests of a kind arrived, answered or not.
    pub(crate) fn received(&self, op: Op) -> usize {
        let s = self.state.lock().unwrap();
        s.received.iter().filter(|o| **o == op).count()
    }

    /// The worker starts the command of an accepted attempt.
    pub(crate) fn start(&self, a: &AttemptId) {
        self.start_at(a, 1);
    }

    /// [`Self::start`], the worker saying it happened at `at_ms` on its clock.
    pub(crate) fn start_at(&self, a: &AttemptId, at_ms: u64) {
        let mut s = self.state.lock().unwrap();
        let h = s.held.get_mut(a).expect("the worker holds the attempt");
        assert_eq!(
            h.state,
            AttemptState::Accepted,
            "started once, from accepted"
        );
        assert!(!h.retired);
        h.state = AttemptState::Active;
        h.launches += 1;
        h.receipts.mark(Receipt::CommandRegistered, at_ms);
        h.receipts.mark(Receipt::Running, at_ms);
        let task = h.payload.task_id.clone();
        let name = self.id.to_string();
        let other = self
            .cluster
            .running
            .lock()
            .unwrap()
            .insert(task.clone(), name.clone());
        assert_eq!(other, None, "task {task} already runs on another worker");
        self.cluster
            .starts
            .lock()
            .unwrap()
            .push((task, a.clone(), name));
    }

    fn stop(&self, h: &mut Held, outcome: Outcome) {
        if h.state == AttemptState::Active {
            self.cluster
                .running
                .lock()
                .unwrap()
                .remove(&h.payload.task_id);
        }
        h.state = AttemptState::Terminal;
        h.termination = Some(ended(outcome));
    }

    /// The command ends, or the worker stops it by itself (lease expiry).
    pub(crate) fn finish(&self, a: &AttemptId, outcome: Outcome) {
        let mut s = self.state.lock().unwrap();
        let mut h = s.held.remove(a).expect("the worker holds the attempt");
        self.stop(&mut h, outcome);
        s.held.insert(a.clone(), h);
    }

    /// The worker ends the attempt `interrupted` because its lease ran out
    /// (before the command started, or while it ran) and says why.
    pub(crate) fn lose_lease(&self, a: &AttemptId) {
        let mut s = self.state.lock().unwrap();
        let mut h = s.held.remove(a).expect("the worker holds the attempt");
        self.stop(&mut h, Outcome::Interrupted);
        h.lease_lost = true;
        s.held.insert(a.clone(), h);
    }

    fn status(&self, a: &AttemptId, h: &Held) -> AttemptStatus {
        AttemptStatus {
            schema_version: SchemaVersion::CURRENT,
            attempt_id: a.clone(),
            run_id: h.payload.run_id.clone(),
            task_id: h.payload.task_id.clone(),
            generation: h.payload.generation,
            worker_boot_id: WorkerBootId::parse("boot-1").unwrap(),
            agent_epoch: AgentEpoch(1),
            state: h.state,
            receipts: h.receipts,
            spawned_at_ms: None,
            observation: Observation::Known,
            termination: h.termination,
            nodes: vec![],
            steps: vec![],
            retired: h.retired,
            log_truncated: false,
            log_dropped_bytes: 0,
            // A failed attempt whose command never started says why.
            failure_reason: (h.state == AttemptState::Terminal
                && h.launches == 0
                && h.termination
                    .is_some_and(|t| t.outcome() == Outcome::Failed))
            .then(|| "agent_prepare_failed: BLOCKED node: command not found".to_string())
            .or_else(|| {
                (h.state == AttemptState::Terminal && h.lease_lost).then(|| {
                    if h.launches == 0 {
                        belt::worker::agent::LEASE_EXPIRED_BEFORE_START
                    } else {
                        belt::worker::agent::LEASE_EXPIRED_WHILE_RUNNING
                    }
                    .to_string()
                })
            }),
            stalled_for_ms: h.stalled_for_ms,
            in_process_step_at_ms: h.in_process_step_at_ms,
        }
    }

    fn epoch(s: &mut State, epoch: CoordinatorEpoch) -> Result<(), ApiError> {
        if epoch.0 < s.max_epoch {
            return Err(err(ErrorCode::StaleEpoch));
        }
        s.max_epoch = epoch.0;
        Ok(())
    }

    /// Carry one request out as a worker would.
    fn handle(&self, request: Request) -> Result<Response, ApiError> {
        let mut s = self.state.lock().unwrap();
        match request {
            Request::Inspect(_) => {
                let (active, pending) = load_counts(s.held.values().map(|h| h.state));
                Ok(Response::Inspect(InspectResponse {
                    own_runs_active: None,
                    admission: Some(s.window()),
                    traffic: None,
                    preparation_observations: None,
                    capabilities: s.capabilities.clone(),
                    schema_version: SchemaVersion::CURRENT,
                    worker_id: s.says.clone(),
                    worker_boot_id: WorkerBootId::parse("boot-1").unwrap(),
                    agent_epoch: AgentEpoch(1),
                    snapshot_digest: Digest::of_bytes(b"s"),
                    policy_digest: Digest::of_bytes(b"p"),
                    active_task: active,
                    prefetch_pending: pending,
                    max_active_task: s.limits.0,
                    prefetch_per_worker: s.limits.1,
                    disk_free_bytes: 1,
                    draining: s.draining,
                }))
            }
            Request::GetAttempt(r) => match s.held.get(&r.attempt_id) {
                Some(h) => Ok(Response::GetAttempt(self.status(&r.attempt_id, h))),
                None if s.tombstones.contains(&r.attempt_id) => Err(err(ErrorCode::Retired)),
                None => Err(err(ErrorCode::NotFound)),
            },
            Request::SubmitAttempt(r) => {
                if !r.hash_matches().unwrap() {
                    return Err(err(ErrorCode::InvalidInput));
                }
                Self::epoch(&mut s, r.coordinator_epoch)?;
                let retired = s.held.get(&r.attempt_id).is_some_and(|h| h.retired);
                if retired || s.tombstones.contains(&r.attempt_id) {
                    return Err(err(ErrorCode::Retired));
                }
                if let Some(h) = s.held.get(&r.attempt_id) {
                    if h.hash != r.payload_hash {
                        return Err(ApiError::conflict(
                            ConflictReason::PayloadMismatch,
                            "another payload",
                        ));
                    }
                    return Ok(Response::SubmitAttempt(SubmitAttemptResponse {
                        schema_version: SchemaVersion::CURRENT,
                        attempt_id: r.attempt_id,
                        generation: h.payload.generation,
                        state: h.state,
                        receipts: h.receipts,
                        duplicate: true,
                    }));
                }
                if s.refuse {
                    return Err(err(ErrorCode::InvalidInput));
                }
                if let Some(fault) = s.fault.clone() {
                    return Err(fault);
                }
                if s.overloaded {
                    return Err(err(ErrorCode::Overloaded));
                }
                // The window is the worker's own, over every member; a
                // submit beyond it leaves nothing, no tombstone either.
                if !s.window().has_room() {
                    return Err(ApiError::overloaded(
                        belt::error::OverloadedReason::Capacity,
                        "the window is full",
                    ));
                }
                let mut receipts = Receipts::default();
                receipts.mark(Receipt::WorkerAccepted, 1);
                let generation = r.payload.generation;
                s.log.push((Op::Submit, r.attempt_id.clone()));
                s.held.insert(
                    r.attempt_id.clone(),
                    Held {
                        payload: r.payload,
                        hash: r.payload_hash,
                        state: AttemptState::Accepted,
                        termination: None,
                        receipts,
                        retired: false,
                        launches: 0,
                        lease: None,
                        renewals: 0,
                        stalled_for_ms: None,
                        in_process_step_at_ms: None,
                        lease_lost: false,
                    },
                );
                Ok(Response::SubmitAttempt(SubmitAttemptResponse {
                    schema_version: SchemaVersion::CURRENT,
                    attempt_id: r.attempt_id,
                    generation,
                    state: AttemptState::Accepted,
                    receipts,
                    duplicate: false,
                }))
            }
            Request::CancelAttempt(r) => {
                Self::epoch(&mut s, r.coordinator_epoch)?;
                s.log.push((Op::Cancel, r.attempt_id.clone()));
                let Some(mut h) = s.held.remove(&r.attempt_id) else {
                    s.tombstones.insert(r.attempt_id.clone());
                    return Ok(Response::CancelAttempt(CancelAttemptResponse {
                        schema_version: SchemaVersion::CURRENT,
                        attempt_id: r.attempt_id,
                        phase: CancelPhase::Accepted,
                        state: None,
                        tombstone: true,
                    }));
                };
                if h.state != AttemptState::Terminal {
                    self.stop(&mut h, Outcome::Cancelled);
                }
                s.held.insert(r.attempt_id.clone(), h);
                Ok(Response::CancelAttempt(CancelAttemptResponse {
                    schema_version: SchemaVersion::CURRENT,
                    attempt_id: r.attempt_id,
                    phase: CancelPhase::Completed,
                    state: Some(AttemptState::Terminal),
                    tombstone: false,
                }))
            }
            Request::RetireAttempt(r) => {
                Self::epoch(&mut s, r.coordinator_epoch)?;
                s.log.push((Op::Retire, r.attempt_id.clone()));
                s.tombstones.insert(r.attempt_id.clone());
                let slow = s.slow_stop;
                let stopped_as = s.ends_in_retire.unwrap_or(Outcome::Cancelled);
                let (known, was, now, launched) = match s.held.remove(&r.attempt_id) {
                    None => (false, false, false, false),
                    Some(mut h) => {
                        let was = h.state == AttemptState::Terminal;
                        h.retired = true;
                        if !was && !slow {
                            self.stop(&mut h, stopped_as);
                        }
                        let out = (true, was, h.state == AttemptState::Terminal, h.launches > 0);
                        s.held.insert(r.attempt_id.clone(), h);
                        out
                    }
                };
                Ok(Response::RetireAttempt(RetireAttemptResponse {
                    schema_version: SchemaVersion::CURRENT,
                    attempt_id: r.attempt_id,
                    tombstone: true,
                    status: retire_status(known, was, now, launched),
                }))
            }
            Request::RenewLease(r) => {
                Self::epoch(&mut s, r.coordinator_epoch)?;
                let key = r.key();
                let Some(h) = s.held.get_mut(&r.attempt_id) else {
                    return Err(err(ErrorCode::NotFound));
                };
                if h.retired || h.state == AttemptState::Terminal {
                    return Err(err(ErrorCode::LeaseNotRenewable));
                }
                let extended = key.extends(h.lease);
                if extended {
                    h.lease = Some(key);
                    h.renewals += 1;
                }
                let state = h.state;
                s.log.push((Op::Renew, r.attempt_id.clone()));
                Ok(Response::RenewLease(RenewLeaseResponse {
                    schema_version: SchemaVersion::CURRENT,
                    attempt_id: r.attempt_id,
                    lease_seq: r.lease_seq,
                    extended,
                    lease_remaining_ms: r.lease_ms,
                    state,
                }))
            }
            Request::Forecast(r) => {
                Self::epoch(&mut s, r.coordinator_epoch)?;
                s.asked.push(r.clone());
                s.log.push((Op::Forecast, r.workload.attempt_id.clone()));
                let f = s.forecasting.clone();
                if f.says == Says::Error {
                    return Err(err(ErrorCode::Internal));
                }
                let held = s
                    .held
                    .iter()
                    .filter(|(_, h)| h.state != AttemptState::Terminal)
                    .count();
                let coming = r
                    .pending
                    .iter()
                    .filter(|p| !s.held.contains_key(&p.attempt_id))
                    .count();
                let queue = (held + coming) as u64 * f.run_ms;
                let nodes = r.workload.nodes.iter();
                let ready = nodes.filter_map(|n| n.external_delay_ms).max().unwrap_or(0);
                let finish = ready.max(queue) + f.run_ms;
                let wait = queue.saturating_sub(ready);
                let mut null_reasons = BTreeMap::new();
                let (finish_in_ms, execution_ms, ranking, runtime_source) = match f.says {
                    Says::Number(RuntimeSource::Measured) => {
                        (Some(finish), Some(f.run_ms), None, RuntimeSource::Measured)
                    }
                    Says::Number(source) => {
                        null_reasons.insert(ForecastField::ExecutionMs, Uncertainty::NoHistory);
                        null_reasons.insert(ForecastField::FinishInMs, Uncertainty::NoHistory);
                        let ranking = ForecastRanking {
                            start_in_ms: Some(ready.max(queue)),
                            finish_in_ms: Some(finish),
                        };
                        (None, None, Some(ranking), source)
                    }
                    _ => {
                        null_reasons.insert(ForecastField::FinishInMs, Uncertainty::Overrun);
                        (None, Some(f.run_ms), None, RuntimeSource::Measured)
                    }
                };
                let known = f.says != Says::Nothing;
                Ok(Response::Forecast(ForecastResponse {
                    foreign_demand: s.foreign,
                    schema_version: SchemaVersion::CURRENT,
                    worker_id: s.says.clone(),
                    worker_boot_id: WorkerBootId::parse(f.boot).unwrap(),
                    agent_epoch: AgentEpoch(f.epoch),
                    snapshot_digest: Digest::of_bytes(b"s"),
                    policy_digest: Digest::of_bytes(b"p"),
                    ttl_ms: f.ttl_ms,
                    coverage: vec![],
                    target: ForecastTarget {
                        plan_digest: r.workload.plan_digest.clone(),
                        ready_in_ms: Some(ready),
                        queue_wait_after_ready_ms: known.then_some(wait),
                        execution_ms,
                        finish_in_ms,
                        confidence: Confidence::Medium,
                        runtime_source,
                        history_count: 0,
                        conditional: false,
                        overrun: !known,
                        wait_reason: None,
                        assumptions: vec![],
                        null_reasons,
                        ranking,
                    },
                }))
            }
            other => panic!("the coordinator core does not send {other:?}"),
        }
    }
}

fn op_of(request: &Request) -> Op {
    match request {
        Request::Inspect(_) => Op::Inspect,
        Request::Forecast(_) => Op::Forecast,
        Request::GetAttempt(_) => Op::Get,
        Request::SubmitAttempt(_) => Op::Submit,
        Request::CancelAttempt(_) => Op::Cancel,
        Request::RetireAttempt(_) => Op::Retire,
        Request::RenewLease(_) => Op::Renew,
        other => panic!("{other:?}"),
    }
}

impl WorkerLink for FakeWorker {
    fn call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        Box::pin(async move {
            let op = op_of(&request);
            self.state.lock().unwrap().received.push(op);
            let stall = self.state.lock().unwrap().stall;
            if stall && op != Op::Inspect {
                // Never answered; only the caller's own deadline ends it.
                std::future::pending::<()>().await;
            }
            if op == Op::Forecast {
                let f = self.state.lock().unwrap().forecasting.clone();
                if f.says == Says::Silence {
                    std::future::pending::<()>().await;
                }
                if f.delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(f.delay_ms)).await;
                }
            }
            let lost = {
                let mut s = self.state.lock().unwrap();
                let after_retire = matches!(s.log.last(), Some((Op::Retire, _)));
                let lost_forecast = op == Op::Forecast
                    && s.lose_forecast_at
                        .is_some_and(|at| s.received.iter().filter(|o| **o == op).count() == at);
                if lost_forecast
                    || s.offline
                    || (s.lose_get_after_retire && op == Op::Get && after_retire)
                {
                    Some(Lost::Request)
                } else {
                    let at = s.lose.iter().position(|(o, _)| *o == op);
                    at.map(|i| s.lose.remove(i).1)
                }
            };
            match lost {
                Some(Lost::Request) => Err(LinkError::Unconfirmed),
                Some(Lost::Answer) => {
                    let _ = self.handle(request);
                    Err(LinkError::Unconfirmed)
                }
                None => self.handle(request).map_err(LinkError::Remote),
            }
        })
    }
}

// ------------------------------------------------------------ the fixture

pub(crate) struct Fx {
    dir: TempDir,
    pub(crate) cluster: Arc<Cluster>,
    pub(crate) cfg: CoordinatorConfig,
    pub(crate) sched: SchedulerConfig,
    pub(crate) costs: Arc<dyn CostModel>,
}

pub(crate) fn fx() -> Fx {
    Fx {
        dir: crate::test_tmp::tempdir().unwrap(),
        cluster: Arc::default(),
        cfg: CoordinatorConfig {
            limits: Limits {
                max_active_task: 2,
                prefetch_per_worker: 1,
            },
            lease_ms: 60_000,
            worker_budget_ms: 10_000,
        },
        sched: {
            let mut sched = SchedulerConfig::default();
            // See the fake's `ttl_ms`.
            sched.rules.forecast_ttl_ms = 600_000;
            sched
        },
        costs: Arc::new(UnknownCosts),
    }
}

impl Fx {
    /// Start a coordinator on the state directory: the first, or the next
    /// after the one before was dropped.
    pub(crate) fn open(&self, workers: &[&Arc<FakeWorker>]) -> Coordinator {
        // The lock of the coordinator before is released when it is dropped,
        // but a child another test forks at that moment holds a copy of the
        // lock file until it execs: wait that moment out.
        let started = std::time::Instant::now();
        let store = loop {
            match CoordinatorStore::open(self.dir.path(), 1) {
                Err(StorageError::Locked(_)) if started.elapsed() < Duration::from_secs(5) => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                other => break other.unwrap(),
            }
        };
        let sched = Scheduler::new(self.sched, Arc::clone(&self.costs)).unwrap();
        let c = Coordinator::start_with(store, self.cfg, sched).unwrap();
        for w in workers {
            c.try_attach(w.id.clone(), Arc::clone(w) as Arc<dyn WorkerLink>)
                .unwrap();
        }
        c
    }

    pub(crate) fn worker(&self, name: &str, limits: (u32, u32)) -> Arc<FakeWorker> {
        FakeWorker::new(name, &self.cluster, limits)
    }
}

pub(crate) fn spec() -> TaskSpec {
    TaskSpec {
        ci: None,
        toolchains: None,
        outputs: Vec::new(),
        requirements: Default::default(),
        in_place: false,
        local: false,
        setup: None,
        plan_digest: Digest::of_bytes(b"plan"),
        manifest_digest: Digest::of_bytes(b"manifest"),
        commands: vec![CommandSpec {
            setup_step: None,
            node_id: NodeId::parse("main").unwrap(),
            argv: vec!["/bin/true".into()],
            cwd: String::new(),
            env: BTreeMap::new(),
            depends_on: vec![],
            timeout_ms: None,
        }],
        command_timeout_ms: None,
        deadline_ms: None,
        resource_wait_timeout_ms: None,
        has_secret_bundle: false,
        artifacts: vec![],
    }
}

/// A source the parent holds (a run refers to one).
pub(crate) fn source(c: &Coordinator) -> SourceId {
    let id = SourceId::generate();
    c.store()
        .put_source_ref(&id, &Digest::of_bytes(b"manifest"), 1)
        .unwrap();
    id
}

pub(crate) async fn enqueue(c: &Coordinator, n: usize) -> Vec<TaskId> {
    let tasks: Vec<TaskId> = (0..n).map(|_| TaskId::generate()).collect();
    let specs = tasks.iter().map(|t| (t.clone(), spec())).collect();
    c.enqueue(RunId::generate(), source(c), specs)
        .await
        .unwrap();
    tasks
}

pub(crate) fn attempts(c: &Coordinator, task: &TaskId) -> Vec<AttemptRecord> {
    c.store().attempts_of_task(task).unwrap()
}

/// The one attempt of a task.
pub(crate) fn only(c: &Coordinator, task: &TaskId) -> AttemptRecord {
    let mut all = attempts(c, task);
    assert_eq!(all.len(), 1, "{all:?}");
    all.remove(0)
}

pub(crate) fn queued(c: &Coordinator) -> Vec<TaskId> {
    let q = c.store().queued_tasks(100).unwrap();
    q.into_iter().map(|t| t.task_id).collect()
}

// --------------------------------------------------------------- dispatch

#[tokio::test]
async fn a_tick_says_whether_the_next_one_should_come_soon() {
    let f = fx();
    let a = f.worker("w-a", (1, 1));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 3).await;
    // Placed this tick, and a task still queued.
    c.tick().await.unwrap();
    let hints = c.take_pace_hints().await.unwrap();
    assert!(
        hints.unacked && hints.queued && !hints.preparing && !hints.running,
        "{hints:?}"
    );
    let mut pace = belt::coordinator::pace::FollowPace::default();
    assert_eq!(pace.after(hints), Some(belt::coordinator::pace::FAST));
    // Both held and answered `accepted`: waiting for a free slot is the
    // running pace, not the fast one.
    c.tick().await.unwrap();
    let hints = c.take_pace_hints().await.unwrap();
    assert!(
        hints.running && !hints.preparing && !hints.unacked,
        "{hints:?}"
    );
    // The first runs, the second waits to start.
    a.start(&only(&c, &tasks[0]).attempt_id);
    c.tick().await.unwrap();
    let hints = c.take_pace_hints().await.unwrap();
    assert!(
        hints.running && !hints.preparing && !hints.unacked,
        "{hints:?}"
    );
    // The flags are taken: nothing seen since, only the queue remains.
    let hints = c.take_pace_hints().await.unwrap();
    assert!(
        !hints.preparing && !hints.unacked && !hints.running && hints.queued,
        "{hints:?}"
    );
}

#[tokio::test]
async fn running_attempts_are_followed_at_the_running_pace_and_idle_ones_not_at_all() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let id = only(&c, &tasks[0]).attempt_id;
    a.start(&id);
    c.tick().await.unwrap();
    c.take_pace_hints().await.unwrap();
    c.tick().await.unwrap();
    let hints = c.take_pace_hints().await.unwrap();
    assert!(
        hints.running && !hints.preparing && !hints.unacked && !hints.queued,
        "{hints:?}"
    );
    a.finish(&id, Outcome::Succeeded);
    c.tick().await.unwrap();
    c.take_pace_hints().await.unwrap();
    c.tick().await.unwrap();
    assert_eq!(
        c.take_pace_hints().await.unwrap(),
        belt::coordinator::pace::Hints::default()
    );
}

#[tokio::test]
async fn a_receipt_has_the_workers_time_kept_between_what_was_known_and_now() {
    use belt::platform::wall_ms;
    let mut f = fx();
    f.cfg.limits.max_active_task = 3;
    let a = f.worker("w-a", (3, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 3).await;
    c.tick().await.unwrap();
    let ids: Vec<_> = tasks.iter().map(|t| only(&c, t).attempt_id).collect();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let reported = wall_ms();
    tokio::time::sleep(Duration::from_millis(30)).await;
    // The worker's clock: exact, behind everything, ahead of everything.
    a.start_at(&ids[0], reported);
    a.start_at(&ids[1], 1);
    a.start_at(&ids[2], reported + 3_600_000);
    c.tick().await.unwrap();
    let after = wall_ms();
    let exact = only(&c, &tasks[0]);
    assert_eq!(exact.receipts.at_ms(Receipt::Running), Some(reported));
    assert_eq!(
        exact.receipts.at_ms(Receipt::CommandRegistered),
        Some(reported)
    );
    let behind = only(&c, &tasks[1]);
    let floor = behind.receipts.at_ms(Receipt::WorkerAccepted).unwrap();
    assert!(behind.receipts.at_ms(Receipt::Running).unwrap() >= floor);
    let ahead = only(&c, &tasks[2]);
    let at = ahead.receipts.at_ms(Receipt::Running).unwrap();
    assert!(at <= after && at >= reported, "{at} {reported} {after}");
}

#[tokio::test]
async fn dispatch_fills_the_free_active_slots_and_the_prefetch_and_no_more() {
    let f = fx();
    // The worker's own limits (1 active, 1 prefetch) are stricter than the
    // coordinator's (2, 1).
    let a = f.worker("w-a", (1, 1));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 5).await;

    let report = c.tick().await.unwrap();
    assert_eq!(report.placed.len(), 2, "one to run and one prefetched");
    assert_eq!(a.holds().len(), 2);
    let first = only(&c, &tasks[0]);
    let second = only(&c, &tasks[1]);
    assert_eq!(
        report.placed,
        vec![first.attempt_id.clone(), second.attempt_id.clone()]
    );
    assert_eq!(queued(&c), tasks[2..].to_vec(), "oldest first");
    assert!(first.receipts.reached(Receipt::WorkerAccepted));
    assert!(c.store().unacked_demand().unwrap().is_empty());

    // Nothing more while both slots are held, started or not.
    assert!(c.tick().await.unwrap().placed.is_empty());
    a.start(&first.attempt_id);
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert_eq!(only(&c, &tasks[0]).state, AttemptState::Active);
    assert!(only(&c, &tasks[0]).receipts.reached(Receipt::Running));

    // The end of one frees one.
    a.finish(&first.attempt_id, Outcome::Succeeded);
    let report = c.tick().await.unwrap();
    assert_eq!(report.settled, vec![first.attempt_id.clone()]);
    assert_eq!(report.placed.len(), 1);
    assert_eq!(only(&c, &tasks[2]).worker_id, a.id);
    assert_eq!(
        only(&c, &tasks[0]).termination.unwrap().outcome(),
        Outcome::Succeeded
    );
    assert_eq!(queued(&c), tasks[3..].to_vec());

    // A second worker takes what the first has no room for; a draining one
    // takes nothing.
    let b = f.worker("w-b", (9, 9));
    let d = f.worker("w-d", (9, 9));
    d.set(|s| s.draining = true);
    c.attach(b.id.clone(), b.clone()).await;
    c.attach(d.id.clone(), d.clone()).await;
    let report = c.tick().await.unwrap();
    assert_eq!(report.placed.len(), 2);
    assert_eq!(only(&c, &tasks[3]).worker_id, b.id);
    assert_eq!(only(&c, &tasks[4]).worker_id, b.id);
    assert!(d.holds().is_empty());
    assert!(queued(&c).is_empty());
}

/// Five runs of two tasks each, enqueued at once, against a worker whose
/// forecast takes as long as a question over ssh: one tick places all ten,
/// and a worker is not asked again what it answered while nothing was placed
/// on it (the same workload beside the same pending work). The placements are
/// the ones of asking every time: the tasks alternate between the two.
#[tokio::test]
async fn five_runs_enqueued_together_are_placed_in_one_tick() {
    let mut f = fx();
    f.cfg.limits = Limits {
        max_active_task: 5,
        prefetch_per_worker: 0,
    };
    let near = f.worker("w-near", (9, 9));
    let far = f.worker("w-far", (9, 9));
    far.set(|s| s.forecasting.delay_ms = 100);
    let c = f.open(&[&near, &far]);
    let mut tasks: Vec<TaskId> = vec![];
    for _ in 0..5 {
        tasks.extend(enqueue(&c, 2).await);
    }
    let report = c.tick().await.unwrap();
    assert_eq!(report.placed.len(), 10);
    assert!(queued(&c).is_empty());
    assert_eq!((near.holds().len(), far.holds().len()), (5, 5));
    let on: Vec<_> = tasks.iter().map(|t| only(&c, t).worker_id).collect();
    for pair in on.windows(2) {
        assert_ne!(pair[0], pair[1], "{on:?}");
    }
    // Asking the far worker for every task takes ten answers of 100 ms in a
    // row; one question per change of what it holds takes about half of that
    // (counted, not timed: a loaded machine stretches any clock bound).
    let asked = far.state.lock().unwrap().asked.len();
    assert!(asked <= 6, "{asked} questions to the far worker");
}

/// A resident that stops lets a running tick finish its step, but no
/// submit starts after the stop: the tasks stay queued for the next one.
#[tokio::test]
async fn a_stopping_coordinator_starts_no_submit() {
    let f = fx();
    let a = f.worker("w-a", (1, 1));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 2).await;
    c.stop_submitting();
    let report = c.tick().await.unwrap();
    assert!(report.placed.is_empty(), "{:?}", report.placed);
    assert!(a.holds().is_empty());
    assert_eq!(queued(&c).len(), tasks.len());
}

/// Nor is an attempt sent again while stopping: the next coordinator
/// sends it.
#[tokio::test]
async fn a_stopping_coordinator_sends_no_attempt_again() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    a.set(|s| s.lose.push((Op::Submit, Lost::Request)));
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    assert!(a.holds().is_empty(), "the submit never arrived");
    drop(c);
    let c = f.open(&[&a]);
    c.stop_submitting();
    c.tick().await.unwrap();
    assert!(a.holds().is_empty(), "sent again while stopping");
    drop(c);
    let c = f.open(&[&a]);
    c.tick().await.unwrap();
    assert_eq!(a.holds(), vec![first.attempt_id]);
}

#[tokio::test]
async fn the_coordinators_own_limits_hold_when_the_worker_allows_more() {
    let f = fx();
    let a = f.worker("w-a", (50, 50));
    let c = f.open(&[&a]);
    enqueue(&c, 6).await;
    assert_eq!(
        c.tick().await.unwrap().placed.len(),
        3,
        "2 active + 1 prefetch"
    );
    assert!(c.tick().await.unwrap().placed.is_empty());
    for id in a.holds() {
        a.start(&id);
    }
    // Started or not, three is all it ever holds.
    for _ in 0..3 {
        assert!(c.tick().await.unwrap().placed.is_empty());
    }
    assert_eq!(a.holds().len(), 3);
}

#[tokio::test]
async fn a_worker_that_did_not_take_a_submit_gets_no_more_in_that_tick() {
    for fault in ["silent", "overloaded"] {
        let f = fx();
        let a = f.worker("w-a", (2, 1));
        let b = f.worker("w-b", (2, 1));
        let c = f.open(&[&a, &b]);
        let tasks = enqueue(&c, 4).await;
        match fault {
            "silent" => a.set(|s| s.lose.push((Op::Submit, Lost::Request))),
            _ => a.set(|s| s.overloaded = true),
        }
        let report = c.tick().await.unwrap();
        // One attempt is pinned to the worker that did not answer for it,
        // not the three it has room for; the rest go to the other worker.
        assert_eq!(only(&c, &tasks[0]).worker_id, a.id, "{fault}");
        assert_eq!(c.store().worker_load(&a.id).unwrap().pending, 1, "{fault}");
        assert_eq!(report.placed.len(), 4, "{fault}");
        for t in &tasks[1..] {
            assert_eq!(only(&c, t).worker_id, b.id, "{fault}");
        }
        assert_eq!(b.holds().len(), 3);
        assert!(a.holds().is_empty());
        assert_eq!(c.store().unacked_demand().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn a_worker_that_is_not_who_it_should_be_gets_nothing() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    a.set(|s| s.says = WorkerId::parse("w-other").unwrap());
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert!(a.holds().is_empty());
    assert_eq!(queued(&c), tasks);
}

// ------------------------------------ recorded, and the parent dies unsent

#[tokio::test]
async fn a_placement_that_was_recorded_and_never_sent_is_sent_by_the_next_parent() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 2).await;
    a.set(|s| s.lose.push((Op::Submit, Lost::Request)));

    let report = c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    assert_eq!(report.placed, vec![first.attempt_id.clone()]);
    assert_eq!(report.unknown, vec![first.attempt_id.clone()]);
    assert!(a.holds().is_empty(), "the submit never arrived");
    // The decision and the demand are durable together, before any send.
    assert_eq!(first.observation, Observation::Unknown);
    assert_eq!(first.state, AttemptState::Accepted);
    let demand = c.store().unacked_demand().unwrap();
    assert_eq!(demand.len(), 1);
    assert_eq!(demand[0].attempt_id, Some(first.attempt_id.clone()));
    assert_eq!(demand[0].worker_id, a.id);
    let recorded: AttemptPayload =
        serde_json::from_value(demand[0].demand["payload"].clone()).unwrap();
    assert_eq!(payload_hash(&recorded).unwrap(), first.payload_hash);
    assert_eq!(recorded.task_id, tasks[0]);
    assert_eq!(recorded.generation, Generation(1));
    assert_eq!(recorded.lease_ms, 60_000);

    // The parent dies here. The next one finds the demand, counts it against
    // the worker (the second task does not go there) and sends the same
    // attempt to the same worker, not to the idle one.
    drop(c);
    let c = f.open(&[&a, &b]);
    assert_eq!(c.epoch(), CoordinatorEpoch(2));
    assert_eq!(only(&c, &tasks[0]).observation, Observation::Reconciling);
    let report = c.tick().await.unwrap();
    assert_eq!(a.holds(), vec![first.attempt_id.clone()]);
    let held = a.held(&first.attempt_id).unwrap();
    assert_eq!(held.hash, first.payload_hash);
    assert_eq!(held.payload, recorded);
    let now = only(&c, &tasks[0]);
    assert_eq!(now.attempt_id, first.attempt_id);
    assert_eq!(now.observation, Observation::Known);
    assert_eq!(
        now.coordinator_epoch,
        CoordinatorEpoch(1),
        "the same attempt"
    );
    assert!(c.store().unacked_demand().unwrap().is_empty());
    // The second task went to the other worker, and only that.
    assert_eq!(report.placed.len(), 1);
    assert_eq!(only(&c, &tasks[1]).worker_id, b.id);
    assert_eq!(b.holds().len(), 1);
}

// --------------------------------------------------- A19: the ACK is lost

#[tokio::test]
async fn a19_a_lost_ack_is_asked_on_the_same_worker_and_the_task_runs_nowhere_else() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a, &b]);
    let tasks = enqueue(&c, 1).await;
    a.set(|s| s.lose.push((Op::Submit, Lost::Answer)));

    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    assert_eq!(first.worker_id, a.id);
    assert_eq!(first.observation, Observation::Unknown);
    assert!(!first.receipts.reached(Receipt::WorkerAccepted));
    assert_eq!(c.store().unacked_demand().unwrap().len(), 1);
    // The worker took it and starts it; the parent does not know.
    a.start(&first.attempt_id);
    a.set(|s| s.offline = true);

    // However long the worker is silent, with an idle worker next to it:
    // not placed again, not failed, not forgotten.
    for _ in 0..20 {
        let report = c.tick().await.unwrap();
        assert!(report.placed.is_empty());
        assert_eq!(report.unknown, vec![first.attempt_id.clone()]);
    }
    assert!(b.holds().is_empty());
    assert!(queued(&c).is_empty());
    let kept = only(&c, &tasks[0]);
    assert_eq!(kept.state, AttemptState::Accepted);
    assert_eq!(kept.observation, Observation::Unknown);

    // A parent restart in the middle changes nothing about that.
    drop(c);
    let c = f.open(&[&a, &b]);
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert!(b.holds().is_empty());

    // The worker is back: the same attempt is found there, running.
    a.set(|s| s.offline = false);
    let report = c.tick().await.unwrap();
    assert!(report.placed.is_empty() && report.unknown.is_empty());
    let found = only(&c, &tasks[0]);
    assert_eq!(found.attempt_id, first.attempt_id);
    assert_eq!(found.state, AttemptState::Active);
    assert_eq!(found.observation, Observation::Known);
    assert!(found.receipts.reached(Receipt::WorkerAccepted));
    assert!(c.store().unacked_demand().unwrap().is_empty());
    assert_eq!(a.count(Op::Submit), 1, "accepted once, never sent anew");
    assert_eq!(f.cluster.starts_of(&tasks[0]), vec!["w-a"]);
}

#[tokio::test]
async fn a19_the_task_moves_only_after_the_retire_and_the_late_submit_is_refused() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a, &b]);
    let tasks = enqueue(&c, 1).await;
    // The submit is on its way for a long time: it has not arrived.
    a.set(|s| s.lose.push((Op::Submit, Lost::Request)));
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    let demand = c.store().unacked_demand().unwrap().remove(0);
    let late = SubmitAttemptRequest::new(
        RequestId::generate(),
        CoordinatorEpoch(1),
        first.attempt_id.clone(),
        serde_json::from_value(demand.demand["payload"].clone()).unwrap(),
    )
    .unwrap();

    // Someone wants the task elsewhere. While the worker cannot confirm the
    // retire, the task stays where it is.
    a.set(|s| s.offline = true);
    c.request_retire(&first.attempt_id, "move").await.unwrap();
    for _ in 0..5 {
        let report = c.tick().await.unwrap();
        assert!(report.placed.is_empty() && report.retired.is_empty());
    }
    assert!(b.holds().is_empty());
    assert_eq!(only(&c, &tasks[0]).observation, Observation::Unknown);
    assert!(!only(&c, &tasks[0]).retired);

    // The worker answers: tombstone written, never started. Only now is the
    // next generation placed (the first worker is draining by then).
    a.set(|s| {
        s.offline = false;
        s.draining = true;
    });
    let report = c.tick().await.unwrap();
    assert_eq!(report.retired, vec![first.attempt_id.clone()]);
    let all = attempts(&c, &tasks[0]);
    assert_eq!(all.len(), 2);
    assert!(all[0].retired);
    assert_eq!(all[1].generation, Generation(2));
    assert_eq!(all[1].worker_id, b.id);
    assert_eq!(report.placed, vec![all[1].attempt_id.clone()]);
    let (_, confirmed) = c
        .store()
        .retire_tombstone(&first.attempt_id)
        .unwrap()
        .unwrap();
    assert!(confirmed.is_some());
    assert!(c.store().unacked_demand().unwrap().is_empty());

    // The old submit arrives at last, and again: refused, never started.
    for _ in 0..3 {
        let e = a.handle(Request::SubmitAttempt(late.clone())).unwrap_err();
        assert_eq!(e.code, ErrorCode::Retired);
    }
    assert!(a.holds().is_empty());
    b.start(&all[1].attempt_id);
    assert_eq!(f.cluster.starts_of(&tasks[0]), vec!["w-b"]);
    // Nothing more is placed for the task.
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert_eq!(attempts(&c, &tasks[0]).len(), 2);
}

// ----------------------------------- retire sent, and its answer is lost

#[tokio::test]
async fn a_retire_whose_answer_was_lost_frees_the_task_exactly_once_after_a_restart() {
    for lose_answer in [false, true] {
        let f = fx();
        let a = f.worker("w-a", (1, 0));
        let b = f.worker("w-b", (1, 0));
        let c = f.open(&[&a]);
        let tasks = enqueue(&c, 1).await;
        c.tick().await.unwrap();
        let first = only(&c, &tasks[0]);
        a.start(&first.attempt_id);
        c.tick().await.unwrap();

        c.request_retire(&first.attempt_id, "move").await.unwrap();
        let c = if lose_answer {
            // The worker stops the command and writes the tombstone; the
            // parent never hears it, and dies.
            a.set(|s| s.lose.push((Op::Retire, Lost::Answer)));
            let report = c.tick().await.unwrap();
            assert_eq!(report.unknown, vec![first.attempt_id.clone()]);
            assert!(report.retired.is_empty() && report.placed.is_empty());
            let held = a.held(&first.attempt_id).unwrap();
            assert!(held.retired);
            assert_eq!(held.termination, Some(ended(Outcome::Cancelled)));
            assert!(queued(&c).is_empty(), "not confirmed: the task stays");
            drop(c);
            f.open(&[&a])
        } else {
            c
        };
        a.set(|s| s.draining = true);
        c.attach(b.id.clone(), b.clone()).await;

        // The retire is sent (again). What the worker did is the same in
        // both runs, and so is what the parent concludes.
        let report = c.tick().await.unwrap();
        assert_eq!(
            report.retired,
            vec![first.attempt_id.clone()],
            "{lose_answer}"
        );
        assert!(report.settled.is_empty());
        let all = attempts(&c, &tasks[0]);
        assert_eq!(all.len(), 2, "{lose_answer}");
        assert!(all[0].retired && all[0].termination.is_none());
        assert_eq!(all[1].generation, Generation(2));
        assert_eq!(all[1].worker_id, b.id);
        b.start(&all[1].attempt_id);
        for _ in 0..3 {
            assert!(c.tick().await.unwrap().placed.is_empty());
        }
        assert_eq!(
            attempts(&c, &tasks[0]).len(),
            2,
            "one new generation, not more"
        );
        assert_eq!(f.cluster.starts_of(&tasks[0]), vec!["w-a", "w-b"]);
        assert_eq!(a.count(Op::Retire), if lose_answer { 2 } else { 1 });
    }
}

#[tokio::test]
async fn an_attempt_that_had_ended_by_itself_keeps_its_result_and_is_not_placed_again() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a, &b]);
    let tasks = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    a.start(&first.attempt_id);
    c.tick().await.unwrap();
    // It succeeds, and before the parent sees that, a retire is asked for.
    a.finish(&first.attempt_id, Outcome::Succeeded);
    c.request_retire(&first.attempt_id, "move").await.unwrap();
    let report = c.tick().await.unwrap();
    assert!(report.retired.is_empty() && report.placed.is_empty());
    assert_eq!(report.settled, vec![first.attempt_id.clone()]);
    let rec = only(&c, &tasks[0]);
    assert_eq!(rec.termination.unwrap().outcome(), Outcome::Succeeded);
    assert!(!rec.retired);
    assert!(queued(&c).is_empty());
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert!(b.holds().is_empty());
}

#[tokio::test]
async fn a_retire_the_worker_cannot_confirm_yet_keeps_the_task_and_its_slot() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a, &b]);
    let tasks = enqueue(&c, 2).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    assert_eq!(first.worker_id, a.id);
    assert_eq!(only(&c, &tasks[1]).worker_id, b.id);
    a.start(&first.attempt_id);
    a.set(|s| s.slow_stop = true);
    c.request_retire(&first.attempt_id, "move").await.unwrap();
    for _ in 0..3 {
        let report = c.tick().await.unwrap();
        assert!(report.retired.is_empty() && report.placed.is_empty());
    }
    assert_eq!(attempts(&c, &tasks[0]).len(), 1);
    assert_eq!(only(&c, &tasks[0]).observation, Observation::Known);
    // It stops at last.
    a.set(|s| s.slow_stop = false);
    let report = c.tick().await.unwrap();
    assert_eq!(report.retired, vec![first.attempt_id.clone()]);
    // The freed task goes back to the first worker with room: the same one.
    assert_eq!(attempts(&c, &tasks[0])[1].worker_id, a.id);
    assert_eq!(a.holds().len(), 2);
}

// ------------------------------------------- A21: the link is gone for long

#[tokio::test]
async fn a21_an_attempt_whose_link_is_gone_is_kept_and_followed_again_on_return() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a, &b]);
    let tasks = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    a.start(&first.attempt_id);
    c.tick().await.unwrap();
    c.tick().await.unwrap();
    let renewed = a.held(&first.attempt_id).unwrap();
    assert_eq!(renewed.renewals, 2, "each look renews the lease");
    assert_eq!(
        renewed.lease.unwrap().coordinator_epoch,
        CoordinatorEpoch(1)
    );

    // The connection is gone. The worker keeps running within its lease.
    c.detach(&a.id).await.unwrap();
    assert_eq!(only(&c, &tasks[0]).observation, Observation::Unknown);
    for _ in 0..30 {
        let report = c.tick().await.unwrap();
        assert!(report.placed.is_empty() && report.settled.is_empty());
    }
    let kept = only(&c, &tasks[0]);
    assert_eq!(kept.state, AttemptState::Active, "a cut link ends nothing");
    assert_eq!(kept.observation, Observation::Unknown);
    assert_eq!(kept.termination, None);
    assert!(b.holds().is_empty());
    assert_eq!(a.held(&first.attempt_id).unwrap().renewals, 2);

    // Reconnected: the same attempt, known again, its lease renewed with a
    // higher key.
    c.attach(a.id.clone(), a.clone()).await;
    let report = c.tick().await.unwrap();
    assert!(report.unknown.is_empty());
    let back = only(&c, &tasks[0]);
    assert_eq!(back.attempt_id, first.attempt_id);
    assert_eq!(back.observation, Observation::Known);
    let held = a.held(&first.attempt_id).unwrap();
    assert_eq!(held.renewals, 3);
    assert!(held.lease.unwrap() > renewed.lease.unwrap());
    assert_eq!(f.cluster.starts_of(&tasks[0]), vec!["w-a"]);
    assert_eq!(a.count(Op::Submit), 1);
}

// ------------------------------------ A22: the parent is stopped for long

#[tokio::test]
async fn a22_after_a_long_stop_the_parent_keeps_unknown_until_the_worker_says_it_stopped() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    a.start(&first.attempt_id);
    c.tick().await.unwrap();

    // The parent is gone for longer than the lease. The worker stops the
    // command by itself.
    drop(c);
    a.finish(&first.attempt_id, Outcome::Interrupted);
    a.set(|s| s.offline = true);

    // The parent returns and cannot reach the worker. The lease has surely
    // run out, and an idle worker is there: still nothing is placed and
    // nothing is concluded.
    let c = f.open(&[&b]);
    for _ in 0..5 {
        assert!(c.tick().await.unwrap().placed.is_empty());
    }
    assert_eq!(only(&c, &tasks[0]).observation, Observation::Reconciling);
    c.attach(a.id.clone(), a.clone()).await;
    for _ in 0..5 {
        let report = c.tick().await.unwrap();
        assert_eq!(report.unknown, vec![first.attempt_id.clone()]);
        assert!(report.placed.is_empty() && report.settled.is_empty());
    }
    let kept = only(&c, &tasks[0]);
    assert_eq!(kept.state, AttemptState::Active);
    assert_eq!(kept.observation, Observation::Unknown);
    assert!(b.holds().is_empty() && queued(&c).is_empty());

    // The worker's word that it stopped is what ends the attempt.
    a.set(|s| s.offline = false);
    let report = c.tick().await.unwrap();
    assert_eq!(report.settled, vec![first.attempt_id.clone()]);
    let rec = only(&c, &tasks[0]);
    assert_eq!(rec.termination.unwrap().outcome(), Outcome::Interrupted);
    assert_eq!(rec.observation, Observation::Known);
    // Interrupted is a result; a retry is the user's to ask for.
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert!(b.holds().is_empty());
    assert_eq!(f.cluster.starts_of(&tasks[0]), vec!["w-a"]);
}

// ------------------------------------------- A23: the parent is restarted

#[tokio::test]
async fn a23_a_restarted_parent_adopts_what_runs_and_starts_nothing_again() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 3).await;
    c.tick().await.unwrap();
    let before: Vec<AttemptRecord> = tasks.iter().map(|t| only(&c, t)).collect();
    a.start(&before[0].attempt_id);
    a.start(&before[1].attempt_id);
    c.tick().await.unwrap();
    assert_eq!(a.count(Op::Submit), 3);

    drop(c);
    let c = f.open(&[&a]);
    assert_eq!(c.epoch(), CoordinatorEpoch(2));
    for t in &tasks {
        assert_eq!(only(&c, t).observation, Observation::Reconciling);
    }
    let report = c.tick().await.unwrap();
    assert!(report.placed.is_empty() && report.unknown.is_empty());
    for (t, was) in tasks.iter().zip(&before) {
        let now = only(&c, t);
        assert_eq!(now.attempt_id, was.attempt_id, "the same attempt, adopted");
        assert_eq!(now.generation, Generation(1));
        assert_eq!(now.observation, Observation::Known);
        assert_eq!(now.coordinator_epoch, CoordinatorEpoch(1));
    }
    assert_eq!(only(&c, &tasks[0]).state, AttemptState::Active);
    assert_eq!(only(&c, &tasks[2]).state, AttemptState::Accepted);
    assert_eq!(a.count(Op::Submit), 3, "nothing was submitted again");
    assert_eq!(a.holds().len(), 3);
    // The new epoch controls the old attempts.
    let lease = a.held(&before[0].attempt_id).unwrap().lease.unwrap();
    assert_eq!(lease.coordinator_epoch, CoordinatorEpoch(2));
    assert_eq!(a.state.lock().unwrap().max_epoch, 2);

    // A result of an attempt made under the old epoch is taken.
    a.finish(&before[0].attempt_id, Outcome::Succeeded);
    let report = c.tick().await.unwrap();
    assert_eq!(report.settled, vec![before[0].attempt_id.clone()]);
    assert_eq!(
        only(&c, &tasks[0]).termination.unwrap().outcome(),
        Outcome::Succeeded
    );
    for t in &tasks {
        assert_eq!(f.cluster.starts_of(t).len(), usize::from(t != &tasks[2]));
    }
}

#[tokio::test]
async fn a_parent_that_a_newer_one_replaced_stops_for_good() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 2).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    a.start(&first.attempt_id);
    // The worker has heard from a newer coordinator.
    a.set(|s| s.max_epoch = 7);
    let e = c.tick().await.unwrap_err();
    assert!(
        matches!(e, CoordinatorError::Fenced(CoordinatorEpoch(1))),
        "{e:?}"
    );
    assert!(c.is_fenced());
    let renewals = a.held(&first.attempt_id).unwrap().renewals;
    let calls = a.count(Op::Renew) + a.count(Op::Submit) + a.count(Op::Cancel);
    assert!(matches!(c.tick().await, Err(CoordinatorError::Fenced(_))));
    let more = c.enqueue(
        RunId::generate(),
        source(&c),
        vec![(TaskId::generate(), spec())],
    );
    assert!(matches!(more.await, Err(CoordinatorError::Fenced(_))));
    assert_eq!(a.held(&first.attempt_id).unwrap().renewals, renewals);
    assert_eq!(
        a.count(Op::Renew) + a.count(Op::Submit) + a.count(Op::Cancel),
        calls
    );
    // What it knew stays as it was: nothing is failed by the fencing.
    assert_eq!(only(&c, &tasks[0]).termination, None);
}

// ----------------------------------------------------------------- cancel

#[tokio::test]
async fn a_cancel_is_durable_first_and_reaches_the_worker_also_after_a_restart() {
    let f = fx();
    let a = f.worker("w-a", (1, 1));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 3).await;
    c.tick().await.unwrap();
    let running = only(&c, &tasks[0]);
    a.start(&running.attempt_id);
    c.tick().await.unwrap();

    // A queued task: never placed. A running one: the worker is offline, so
    // the request waits in the database, across a restart.
    assert_eq!(c.cancel_task(&tasks[2]).await.unwrap(), None);
    a.set(|s| s.offline = true);
    let hit = c.cancel_task(&tasks[0]).await.unwrap().unwrap();
    assert_eq!(hit.attempt_id, running.attempt_id);
    c.tick().await.unwrap();
    assert_eq!(a.count(Op::Cancel), 0);
    drop(c);
    let c = f.open(&[&a]);
    a.set(|s| s.offline = false);

    let report = c.tick().await.unwrap();
    assert_eq!(a.count(Op::Cancel), 1);
    assert_eq!(
        a.held(&running.attempt_id).unwrap().termination,
        Some(ended(Outcome::Cancelled))
    );
    assert!(report.settled.is_empty(), "accepted is not completed");
    let report = c.tick().await.unwrap();
    assert_eq!(report.settled, vec![running.attempt_id.clone()]);
    assert_eq!(
        only(&c, &tasks[0]).termination.unwrap().outcome(),
        Outcome::Cancelled
    );
    assert_eq!(
        a.count(Op::Cancel),
        1,
        "a settled attempt is not cancelled again"
    );
    for _ in 0..3 {
        c.tick().await.unwrap();
    }
    assert!(
        attempts(&c, &tasks[2]).is_empty(),
        "the cancelled task was never placed"
    );
    assert_eq!(attempts(&c, &tasks[0]).len(), 1);
}

#[tokio::test]
async fn a_cancel_of_an_attempt_that_never_arrived_leaves_a_tombstone_and_is_settled_here() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    a.set(|s| s.lose.push((Op::Submit, Lost::Request)));
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    let demand = c.store().unacked_demand().unwrap().remove(0);
    c.cancel_task(&tasks[0]).await.unwrap();

    // The cancel goes instead of a resend, and the worker remembers it.
    let report = c.tick().await.unwrap();
    assert!(report.settled.is_empty());
    assert_eq!(a.count(Op::Cancel), 1);
    assert_eq!(a.count(Op::Submit), 0);
    let report = c.tick().await.unwrap();
    assert_eq!(report.settled, vec![first.attempt_id.clone()]);
    let rec = only(&c, &tasks[0]);
    assert_eq!(rec.termination.unwrap().outcome(), Outcome::Cancelled);
    assert!(c.store().unacked_demand().unwrap().is_empty());
    // The submit that was on its way cannot start anything.
    let late = SubmitAttemptRequest::new(
        RequestId::generate(),
        CoordinatorEpoch(1),
        first.attempt_id.clone(),
        serde_json::from_value(demand.demand["payload"].clone()).unwrap(),
    )
    .unwrap();
    let e = a.handle(Request::SubmitAttempt(late)).unwrap_err();
    assert_eq!(e.code, ErrorCode::Retired);
    assert!(f.cluster.starts_of(&tasks[0]).is_empty());
    assert!(c.tick().await.unwrap().placed.is_empty());
}

// ----------------------------------------------------------- refused submits

#[tokio::test]
async fn an_overloaded_worker_gets_the_same_attempt_again_later() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a, &b]);
    let tasks = enqueue(&c, 1).await;
    a.set(|s| s.overloaded = true);
    for _ in 0..3 {
        c.tick().await.unwrap();
    }
    let first = only(&c, &tasks[0]);
    assert_eq!(first.worker_id, a.id);
    assert_eq!(first.observation, Observation::Known);
    assert!(a.holds().is_empty() && b.holds().is_empty());
    assert_eq!(c.store().unacked_demand().unwrap().len(), 1);
    a.set(|s| s.overloaded = false);
    c.tick().await.unwrap();
    assert_eq!(a.holds(), vec![first.attempt_id.clone()]);
    assert!(c.store().unacked_demand().unwrap().is_empty());
}

#[tokio::test]
async fn an_attempt_a_worker_will_never_take_is_retired_there_and_failed_here() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a, &b]);
    let tasks = enqueue(&c, 1).await;
    a.set(|s| s.refuse = true);
    let report = c.tick().await.unwrap();
    assert!(report.settled.is_empty());
    let first = only(&c, &tasks[0]);
    assert_eq!(
        c.store()
            .events_of(&first.attempt_id, "submit_refused")
            .unwrap()
            .len(),
        1
    );
    // The tombstone goes to the worker first; then the parent fixes failed.
    let report = c.tick().await.unwrap();
    assert_eq!(a.count(Op::Retire), 1);
    assert_eq!(report.settled, vec![first.attempt_id.clone()]);
    assert!(report.retired.is_empty());
    let rec = only(&c, &tasks[0]);
    assert_eq!(rec.termination.unwrap().outcome(), Outcome::Failed);
    assert!(!rec.retired, "its result is the task's last word");
    let tombstone = c.store().retire_tombstone(&first.attempt_id).unwrap();
    assert!(
        matches!(tombstone, Some((_, Some(_)))),
        "the confirmed retire is on record here too: {tombstone:?}"
    );
    assert!(c.store().unacked_demand().unwrap().is_empty());
    for _ in 0..3 {
        assert!(c.tick().await.unwrap().placed.is_empty());
    }
    assert!(
        b.holds().is_empty(),
        "a refusal is not a reason to try elsewhere"
    );
    assert_eq!(attempts(&c, &tasks[0]).len(), 1);
}

#[tokio::test]
async fn the_same_attempt_with_another_payload_is_refused_for_good() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    a.set(|s| {
        s.fault = Some(ApiError::conflict(
            ConflictReason::PayloadMismatch,
            "another payload",
        ))
    });
    c.tick().await.unwrap();
    let report = c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    assert_eq!(report.settled, vec![first.attempt_id.clone()]);
    assert_eq!(first.termination.unwrap().outcome(), Outcome::Failed);
}

#[tokio::test]
async fn a_fault_of_the_worker_is_not_a_verdict_on_the_attempt() {
    // Every answer that says nothing about the attempt itself, a conflict
    // without the reason that names the payload included, and `BLOCKED`
    // without a reason or for a secret that is missing (which is missing on
    // every worker alike). (A worker that keeps answering `BLOCKED` for a
    // reason of its own, or `PROTOCOL_INCOMPATIBLE`, is left for another
    // one: see the scheduler's tests.)
    let secret = ApiError::blocked(BlockedReason::SecretUnavailable, "no bundle");
    for fault in [
        err(ErrorCode::Internal),
        err(ErrorCode::CommunicationUnknown),
        err(ErrorCode::NotImplemented),
        err(ErrorCode::NotFound),
        err(ErrorCode::Conflict),
        err(ErrorCode::Blocked),
        secret,
    ] {
        let code = (fault.code, fault.blocked_reason);
        let f = fx();
        let a = f.worker("w-a", (1, 0));
        let b = f.worker("w-b", (1, 0));
        let c = f.open(&[&a, &b]);
        let tasks = enqueue(&c, 1).await;
        a.set(|s| s.fault = Some(fault));
        // However often: the same attempt is sent to the same worker again.
        for sent in 1..=6 {
            let report = c.tick().await.unwrap();
            assert!(report.settled.is_empty() && report.retired.is_empty());
            assert_eq!(a.received(Op::Submit), sent, "{code:?}");
        }
        assert_eq!(a.received(Op::Retire), 0, "{code:?}");
        assert!(b.holds().is_empty() && b.received(Op::Submit) == 0);
        let first = only(&c, &tasks[0]);
        assert_eq!(c.store().retire_tombstone(&first.attempt_id).unwrap(), None);
        assert_eq!(first.worker_id, a.id, "{code:?}");
        assert_eq!(first.state, AttemptState::Accepted, "{code:?}");
        assert_eq!(first.termination, None, "{code:?}: the task did not fail");
        assert_eq!(first.observation, Observation::Known);
        assert_eq!(c.store().retire_tombstone(&first.attempt_id).unwrap(), None);
        assert_eq!(a.count(Op::Retire), 0);
        assert!(b.holds().is_empty(), "and it is not tried elsewhere");
        // Why it waits is on record, once however often it is asked.
        let why = c
            .store()
            .events_of(&first.attempt_id, "submit_deferred")
            .unwrap();
        assert_eq!(why.len(), 1, "{code:?}");
        assert_eq!(why[0].payload["code"], code.0.to_string());
        // The fault passes: the same attempt goes to the same worker.
        a.set(|s| s.fault = None);
        c.tick().await.unwrap();
        assert_eq!(a.holds(), vec![first.attempt_id.clone()], "{code:?}");
        assert!(c.store().unacked_demand().unwrap().is_empty());
    }
}

#[tokio::test]
async fn an_attempt_that_waits_on_its_worker_is_moved_by_a_retire() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a, &b]);
    let tasks = enqueue(&c, 1).await;
    a.set(|s| s.fault = Some(err(ErrorCode::Blocked)));
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    assert_eq!(first.worker_id, a.id);
    // Whoever sees that it will not run there asks for the retire; the
    // worker never had it, and the task is free for another one (this
    // worker takes nothing new).
    a.set(|s| s.draining = true);
    c.request_retire(&first.attempt_id, "blocked")
        .await
        .unwrap();
    let report = c.tick().await.unwrap();
    assert_eq!(report.retired, vec![first.attempt_id.clone()]);
    let second = attempts(&c, &tasks[0]).remove(1);
    assert_eq!(second.worker_id, b.id);
    assert_eq!(b.holds(), vec![second.attempt_id.clone()]);
    assert!(a.holds().is_empty());
}

#[tokio::test]
async fn a_command_that_ends_by_itself_while_it_is_retired_keeps_its_result() {
    // `lost`: the first answer to the retire does not arrive, so the worker
    // answers `already_terminal` to the second. Both ways end the same.
    for lost in [false, true] {
        let f = fx();
        let a = f.worker("w-a", (1, 0));
        let b = f.worker("w-b", (1, 0));
        let c = f.open(&[&a, &b]);
        let tasks = enqueue(&c, 1).await;
        c.tick().await.unwrap();
        let first = only(&c, &tasks[0]);
        a.start(&first.attempt_id);
        c.tick().await.unwrap();
        // The command succeeds between the worker's look and its stop: the
        // retire is answered `stopped`.
        a.set(|s| s.ends_in_retire = Some(Outcome::Succeeded));
        c.request_retire(&first.attempt_id, "move").await.unwrap();
        if lost {
            a.set(|s| s.lose.push((Op::Retire, Lost::Answer)));
            let report = c.tick().await.unwrap();
            assert_eq!(report.unknown, vec![first.attempt_id.clone()]);
        }
        let report = c.tick().await.unwrap();
        assert!(
            report.retired.is_empty() && report.placed.is_empty(),
            "lost={lost}: {report:?}"
        );
        assert_eq!(report.settled, vec![first.attempt_id.clone()]);
        let rec = only(&c, &tasks[0]);
        assert_eq!(rec.termination.unwrap().outcome(), Outcome::Succeeded);
        assert!(!rec.retired);
        assert!(queued(&c).is_empty());
        for _ in 0..2 {
            assert!(c.tick().await.unwrap().placed.is_empty());
        }
        assert!(b.holds().is_empty(), "lost={lost}: it ran once");
        assert_eq!(f.cluster.starts_of(&tasks[0]), vec!["w-a".to_string()]);
    }
}

#[tokio::test]
async fn a_stop_whose_ending_is_not_known_frees_nothing() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a, &b]);
    let tasks = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    a.start(&first.attempt_id);
    c.tick().await.unwrap();
    // The retire is answered `stopped`; how it ended is not answered.
    a.set(|s| s.lose_get_after_retire = true);
    c.request_retire(&first.attempt_id, "move").await.unwrap();
    for _ in 0..3 {
        let report = c.tick().await.unwrap();
        assert_eq!(report.unknown, vec![first.attempt_id.clone()]);
        assert!(report.retired.is_empty() && report.placed.is_empty());
    }
    let rec = only(&c, &tasks[0]);
    assert_eq!(rec.observation, Observation::Unknown);
    assert!(!rec.retired);
    assert!(queued(&c).is_empty() && b.holds().is_empty());
    // It answers: stopped without completing, so the task is free.
    a.set(|s| s.lose_get_after_retire = false);
    let report = c.tick().await.unwrap();
    assert_eq!(report.retired, vec![first.attempt_id.clone()]);
    assert_eq!(attempts(&c, &tasks[0]).len(), 2);
}

#[tokio::test]
async fn the_reason_a_worker_gives_for_an_unstarted_failed_attempt_is_kept_once() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    a.finish(&first.attempt_id, Outcome::Failed);
    c.tick().await.unwrap();
    c.tick().await.unwrap();
    let kept = c
        .store()
        .events_of(&first.attempt_id, belt::ci::FAILURE_REASON_EVENT)
        .unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(
        kept[0].payload["reason"],
        "agent_prepare_failed: BLOCKED node: command not found"
    );
}

// -------------------------------------------------------- a lease that ran out

/// The lease of the attempt the task has now runs out on its worker, which
/// ends it `interrupted` and says why. Two ticks: the first notices it and
/// asks for the retire, the second has the worker confirm it, which frees
/// the task, and places it again.
async fn lose_lease_and_settle(
    c: &Coordinator,
    w: &Arc<FakeWorker>,
    task: &TaskId,
) -> AttemptRecord {
    let live = attempts(c, task).pop().unwrap();
    w.lose_lease(&live.attempt_id);
    c.tick().await.unwrap();
    c.tick().await.unwrap();
    c.store().get_attempt(&live.attempt_id).unwrap().unwrap()
}

#[tokio::test]
async fn a_lease_lost_while_the_attempt_prepared_places_the_task_again_and_it_passes() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    // No command started: the lease ran out while the workspace was prepared.
    let gone = lose_lease_and_settle(&c, &a, &tasks[0]).await;
    assert!(gone.retired, "the attempt is retired, not ended");
    assert_eq!(gone.termination, None);
    // Confirmed under its own reason, which leaves no worker out of the
    // placement of the task (only the reasons that are asked for do).
    assert!(c
        .store()
        .retire_tombstone(&first.attempt_id)
        .unwrap()
        .is_some_and(|(_, confirmed)| confirmed.is_some()));
    assert_eq!(
        c.store()
            .excluded_workers(&tasks[0], "lease_lost_before_start")
            .unwrap(),
        [a.id.clone()].into()
    );
    let all = attempts(&c, &tasks[0]);
    assert_eq!(all.len(), 2);
    assert_eq!(all[1].generation, Generation(2));
    assert_eq!(a.holds().last(), Some(&all[1].attempt_id));
    // Why, once, on the attempt that went.
    let why = c
        .store()
        .events_of(
            &first.attempt_id,
            belt::coordinator::EVENT_LEASE_LOSS_REPLACED,
        )
        .unwrap();
    assert_eq!(why.len(), 1);
    assert_eq!(why[0].payload["reason"], "lease_lost_before_start");
    assert_eq!(why[0].payload["worker"], "w-a");
    // The task says it was placed again, for `belt ci` to tell the user.
    let shown = c.store().query_task(tasks[0].clone()).unwrap().unwrap();
    assert_eq!(
        shown.lease_replaced,
        Some(belt::storage::query::LeaseReplaced {
            count: 1,
            last: "lease_lost_before_start".into(),
            next_generation: 2
        })
    );
    // The next generation runs and passes.
    a.start(&all[1].attempt_id);
    a.finish(&all[1].attempt_id, Outcome::Succeeded);
    c.tick().await.unwrap();
    let last = attempts(&c, &tasks[0]).pop().unwrap();
    assert_eq!(last.termination.unwrap().outcome(), Outcome::Succeeded);
    assert!(!last.retired);
    assert_eq!(attempts(&c, &tasks[0]).len(), 2);
}

#[tokio::test]
async fn a_lease_lost_while_the_command_ran_places_the_task_again_once_and_a_second_loss_ends_it() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    a.start(&first.attempt_id);
    c.tick().await.unwrap();
    let gone = lose_lease_and_settle(&c, &a, &tasks[0]).await;
    assert!(gone.retired && gone.termination.is_none());
    let why = c
        .store()
        .events_of(
            &first.attempt_id,
            belt::coordinator::EVENT_LEASE_LOSS_REPLACED,
        )
        .unwrap();
    assert_eq!(why.len(), 1);
    assert_eq!(why[0].payload["reason"], "lease_lost_while_running");
    // The reason the worker gave stays on the attempt, where `belt show` and
    // `ci` read it.
    let kept = c
        .store()
        .events_of(&first.attempt_id, belt::ci::FAILURE_REASON_EVENT)
        .unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(
        kept[0].payload["reason"],
        belt::worker::agent::LEASE_EXPIRED_WHILE_RUNNING
    );
    let second = attempts(&c, &tasks[0]).pop().unwrap();
    assert_eq!(second.generation, Generation(2));
    // Lost again on the next generation: this one ends, as the worker said.
    a.start(&second.attempt_id);
    c.tick().await.unwrap();
    let ended = lose_lease_and_settle(&c, &a, &tasks[0]).await;
    assert_eq!(ended.attempt_id, second.attempt_id);
    assert!(!ended.retired);
    assert_eq!(ended.termination.unwrap().outcome(), Outcome::Interrupted);
    for _ in 0..2 {
        assert!(c.tick().await.unwrap().placed.is_empty());
    }
    assert_eq!(attempts(&c, &tasks[0]).len(), 2, "no third generation");
    let shown = c.store().query_task(tasks[0].clone()).unwrap().unwrap();
    assert_eq!(
        shown.lease_replaced.unwrap().last,
        "lease_lost_while_running"
    );
    assert_eq!(
        c.store()
            .events_of(
                &second.attempt_id,
                belt::coordinator::EVENT_LEASE_LOSS_REPLACED
            )
            .unwrap()
            .len(),
        0
    );
}

#[tokio::test]
async fn a_lease_lost_before_the_start_again_and_again_ends_after_the_bound() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let bound = belt::coordinator::policy::lease_loss_replaces(
        belt::coordinator::policy::LeaseLoss::BeforeStart,
    ) as usize;
    for n in 1..=bound {
        assert!(lose_lease_and_settle(&c, &a, &tasks[0]).await.retired);
        assert_eq!(attempts(&c, &tasks[0]).len(), n + 1);
    }
    let last = lose_lease_and_settle(&c, &a, &tasks[0]).await;
    assert!(!last.retired);
    assert_eq!(last.termination.unwrap().outcome(), Outcome::Interrupted);
    assert_eq!(attempts(&c, &tasks[0]).len(), bound + 1);
}

#[tokio::test]
async fn a_lease_lost_by_a_cancelled_task_is_not_placed_again() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    a.start(&first.attempt_id);
    c.tick().await.unwrap();
    // Cancelled while the worker is away; the lease runs out meanwhile.
    a.set(|s| s.offline = true);
    c.cancel_task(&tasks[0]).await.unwrap();
    a.lose_lease(&first.attempt_id);
    a.set(|s| s.offline = false);
    c.tick().await.unwrap();
    c.tick().await.unwrap();
    assert_eq!(attempts(&c, &tasks[0]).len(), 1);
    assert!(!only(&c, &tasks[0]).retired);
}

#[tokio::test]
async fn an_in_place_task_whose_lease_ran_out_is_not_placed_again() {
    let f = fx();
    let local = f.worker("z-local", (1, 0));
    let c = f.open(&[&local]);
    c.set_parent_local(local.id.clone());
    let task = TaskId::generate();
    let mut input = spec();
    input.in_place = true;
    c.enqueue(RunId::generate(), source(&c), vec![(task.clone(), input)])
        .await
        .unwrap();
    c.tick().await.unwrap();
    let first = only(&c, &task);
    local.start(&first.attempt_id);
    c.tick().await.unwrap();
    let ended = lose_lease_and_settle(&c, &local, &task).await;
    assert!(!ended.retired);
    assert_eq!(ended.termination.unwrap().outcome(), Outcome::Interrupted);
    assert_eq!(attempts(&c, &task).len(), 1);
}

#[tokio::test]
async fn a_stall_the_worker_reports_is_shown_on_this_clock_until_it_ends() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    a.start(&first.attempt_id);
    let stalled = |c: &belt::coordinator::Coordinator| {
        c.store()
            .query_task(tasks[0].clone())
            .unwrap()
            .unwrap()
            .current_attempt
            .unwrap()
            .stalled
    };
    c.tick().await.unwrap();
    assert_eq!(stalled(&c), None);
    let set =
        |ms: Option<u64>| a.set(|s| s.held.get_mut(&first.attempt_id).unwrap().stalled_for_ms = ms);
    set(Some(11 * 60_000));
    let before = belt::platform::wall_ms();
    c.tick().await.unwrap();
    let after = belt::platform::wall_ms();
    let seen = stalled(&c).expect("shown stalled");
    assert_eq!(seen.worker_id.as_str(), "w-a");
    assert!(seen.since_ms >= before - 11 * 60_000 && seen.since_ms <= after - 11 * 60_000);
    // Reported again, later: the same stall, recorded once.
    set(Some(12 * 60_000));
    c.tick().await.unwrap();
    assert_eq!(stalled(&c), Some(seen.clone()));
    let kept = c
        .store()
        .events_of(&first.attempt_id, belt::supervisor::stall::STALL_EVENT)
        .unwrap();
    assert_eq!(kept.len(), 1);
    // A worker that no longer answers: its last word is not shown growing.
    a.set(|s| s.offline = true);
    c.tick().await.unwrap();
    assert_ne!(only(&c, &tasks[0]).observation, Observation::Known);
    assert_eq!(stalled(&c), None);
    a.set(|s| s.offline = false);
    c.tick().await.unwrap();
    assert_eq!(stalled(&c), Some(seen.clone()));
    // Progress again.
    set(None);
    c.tick().await.unwrap();
    assert_eq!(stalled(&c), None);
    // A stall of an attempt that ended is not shown.
    set(Some(11 * 60_000));
    c.tick().await.unwrap();
    assert!(stalled(&c).is_some());
    a.finish(&first.attempt_id, Outcome::Succeeded);
    c.tick().await.unwrap();
    assert_eq!(stalled(&c), None);
}

#[tokio::test]
async fn a_cancel_while_a_retire_is_pending_settles_the_attempt_cancelled() {
    // The cancel before or after the retire request: the same end.
    for cancel_first in [false, true] {
        let f = fx();
        let a = f.worker("w-a", (1, 0));
        let b = f.worker("w-b", (1, 0));
        let c = f.open(&[&a, &b]);
        let tasks = enqueue(&c, 1).await;
        c.tick().await.unwrap();
        let first = only(&c, &tasks[0]);
        a.start(&first.attempt_id);
        c.tick().await.unwrap();
        if cancel_first {
            c.cancel_task(&tasks[0]).await.unwrap();
            c.request_retire(&first.attempt_id, "move").await.unwrap();
        } else {
            c.request_retire(&first.attempt_id, "move").await.unwrap();
            c.cancel_task(&tasks[0]).await.unwrap();
        }
        let report = c.tick().await.unwrap();
        assert_eq!(report.settled, vec![first.attempt_id.clone()]);
        assert!(report.retired.is_empty() && report.placed.is_empty());
        let rec = only(&c, &tasks[0]);
        assert_eq!(rec.state, AttemptState::Terminal);
        assert_eq!(rec.termination.unwrap().outcome(), Outcome::Cancelled);
        assert!(!rec.retired);
        let tombstone = c.store().retire_tombstone(&first.attempt_id).unwrap();
        assert!(matches!(tombstone, Some((_, Some(_)))), "{tombstone:?}");
        assert!(c.store().live_attempts(None).unwrap().is_empty());
        assert!(c.store().unacked_demand().unwrap().is_empty());
        assert!(queued(&c).is_empty());
        assert!(c.tick().await.unwrap().placed.is_empty());
        assert!(b.holds().is_empty());
    }
}

#[tokio::test]
async fn a_worker_that_stalls_does_not_keep_the_leases_of_the_others_from_renewal() {
    let mut f = fx();
    f.cfg.worker_budget_ms = 1_500;
    // It is asked first (by id), and holds two attempts: the first task
    // goes to it, the second to the other (which is free), and the third
    // to it again (both are as busy, and its id is the smaller).
    let stalled = f.worker("w-a", (2, 0));
    let healthy = f.worker("w-b", (2, 0));
    let c = f.open(&[&stalled, &healthy]);
    let mut tasks = enqueue(&c, 3).await;
    c.tick().await.unwrap();
    tasks.swap(1, 2);
    for t in &tasks[..2] {
        assert_eq!(only(&c, t).worker_id, stalled.id);
        stalled.start(&only(&c, t).attempt_id);
    }
    let on_healthy = only(&c, &tasks[2]);
    assert_eq!(on_healthy.worker_id, healthy.id);
    healthy.start(&on_healthy.attempt_id);
    c.tick().await.unwrap();
    let before = healthy.held(&on_healthy.attempt_id).unwrap().renewals;

    stalled.set(|s| s.stall = true);
    let more = enqueue(&c, 1).await;
    let started = std::time::Instant::now();
    let report = tokio::time::timeout(Duration::from_secs(20), c.tick())
        .await
        .expect("the tick ends although a worker never answers")
        .unwrap();
    // Far below the lease (60 s), and not one wait per attempt.
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
    let after = healthy.held(&on_healthy.attempt_id).unwrap().renewals;
    assert_eq!(after, before + 1, "the healthy worker's lease was renewed");
    let mut unknown = report.unknown.clone();
    unknown.sort();
    let mut want: Vec<AttemptId> = tasks[..2].iter().map(|t| only(&c, t).attempt_id).collect();
    want.sort();
    assert_eq!(unknown, want, "what did not answer is unknown, and kept");
    // Nothing new goes to the worker that used up its time.
    assert_eq!(only(&c, &more[0]).worker_id, healthy.id);
    assert_eq!(f.cluster.starts_of(&tasks[0]), vec!["w-a".to_string()]);

    // It answers again: its attempts are followed as before.
    stalled.set(|s| s.stall = false);
    let report = c.tick().await.unwrap();
    assert!(report.unknown.is_empty());
    for t in &tasks[..2] {
        assert_eq!(only(&c, t).observation, Observation::Known);
    }
}

#[tokio::test]
async fn a_task_no_payload_can_be_made_for_is_passed_over_and_the_rest_is_placed() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    let c = f.open(&[&a]);
    // Queued by something else than this coordinator: not a task spec.
    let (run, broken) = (RunId::generate(), TaskId::generate());
    let src = source(&c);
    c.store()
        .enqueue(
            &run,
            Some(&src),
            &serde_json::json!({}),
            &[(broken.clone(), serde_json::json!({"nope": 1}))],
            1,
        )
        .unwrap();
    let tasks = enqueue(&c, 2).await;
    for _ in 0..2 {
        c.tick().await.expect("one task does not fail the tick");
    }
    assert!(attempts(&c, &broken).is_empty());
    assert_eq!(queued(&c), vec![broken.clone()], "it stays queued");
    assert_eq!(a.holds().len(), 2);
    for t in &tasks {
        assert_eq!(only(&c, t).worker_id, a.id);
    }
    let events = c.store().events_after(0, 1_000).unwrap();
    let noted: Vec<_> = events
        .iter()
        .filter(|e| e.kind == "task_unplaceable")
        .collect();
    assert_eq!(noted.len(), 1, "recorded once");
    assert_eq!(noted[0].payload["task"], broken.to_string());
}

#[tokio::test]
async fn a_status_about_another_generation_is_no_answer() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    a.set(|s| {
        let h = s.held.get_mut(&first.attempt_id).unwrap();
        h.payload.generation = Generation(9);
        h.state = AttemptState::Terminal;
        h.termination = Some(ended(Outcome::Succeeded));
    });
    let report = c.tick().await.unwrap();
    assert_eq!(report.unknown, vec![first.attempt_id.clone()]);
    assert!(report.settled.is_empty());
    assert_eq!(only(&c, &tasks[0]).termination, None);
}

#[tokio::test]
async fn a_run_without_a_command_is_refused_whole() {
    let f = fx();
    let c = f.open(&[]);
    let mut empty = spec();
    empty.commands.clear();
    let tasks = vec![(TaskId::generate(), spec()), (TaskId::generate(), empty)];
    let e = c.enqueue(RunId::generate(), source(&c), tasks).await;
    assert!(matches!(e, Err(CoordinatorError::Invalid(_))), "{e:?}");
    assert!(queued(&c).is_empty());
}

// ------------------------------------------------- against a real worker

/// Use the same real worker transport and lost-answer injection as the one-host scenarios.
async fn link_to(c: &Coordinator, agent: &Arc<Agent>, lose_retire: bool) -> Arc<dyn WorkerLink> {
    let faults = Arc::new(crate::one_host::Faults::default());
    if lose_retire {
        faults.lose(Operation::RetireAttempt, Lost::Answer);
    }
    crate::one_host::connect_agent(c, agent.clone(), faults).await
}

fn count_lines(p: &std::path::Path) -> usize {
    std::fs::read_to_string(p).map_or(0, |s| s.lines().count())
}

/// The attempt of a task that is not retired.
fn only_live(c: &Coordinator, task: &TaskId) -> AttemptRecord {
    let mut live: Vec<AttemptRecord> = attempts(c, task)
        .into_iter()
        .filter(|a| !a.retired)
        .collect();
    assert_eq!(live.len(), 1);
    live.remove(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a19_a_real_worker_stops_the_retired_run_and_the_resent_retire_frees_the_task_once() {
    let mut w = worker_agent::fx();
    let dir = crate::test_tmp::tempdir().unwrap();
    let open = || {
        // The agent of this test lives in this process and forks its
        // supervisors: a child between fork and exec still holds a copy of
        // the lock of the coordinator that was just dropped. Wait for it.
        let end = std::time::Instant::now() + Duration::from_secs(10);
        let store = loop {
            match CoordinatorStore::open(dir.path(), 1) {
                Ok(store) => break store,
                Err(StorageError::Locked(_)) if std::time::Instant::now() < end => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(e) => panic!("{e:?}"),
            }
        };
        Coordinator::start(store, CoordinatorConfig::default()).unwrap()
    };
    let c = open();
    w.cluster = c.store().cluster_id().clone();
    let agent = w.start("boot-a");
    let id = WorkerId::parse("w-test").unwrap();
    c.attach(id.clone(), link_to(&c, &agent, true).await).await;

    let (script, marker, pidfile) = worker_agent::stay(&w);
    let mut task_spec = spec();
    task_spec.commands[0].argv = vec!["/bin/sh".into(), "-c".into(), script];
    task_spec.commands[0]
        .env
        .insert("PATH".into(), "/usr/bin:/bin".into());
    let task = TaskId::generate();
    c.enqueue(
        RunId::generate(),
        source(&c),
        vec![(task.clone(), task_spec)],
    )
    .await
    .unwrap();
    assert_eq!(c.tick().await.unwrap().placed.len(), 1);
    let first = only(&c, &task);
    // The real worker answered the scheduler's forecast question with a
    // number to compare by (a ranking: nothing has run here before).
    let decision = belt::scheduler::reason_of(c.store(), &first.attempt_id)
        .unwrap()
        .unwrap();
    let outlook = decision.compared[0].outlook;
    assert_eq!(outlook.unusable, None, "{decision:?}");
    assert!(
        outlook.finish_ms.or(outlook.ranking_ms).is_some(),
        "{decision:?}"
    );
    worker_agent::wait_for("the command", || read_pid(&pidfile).is_some());
    let pid = read_pid(&pidfile).unwrap();
    c.tick().await.unwrap();
    assert!(only(&c, &task).receipts.reached(Receipt::WorkerAccepted));

    // The retire reaches the worker, which stops the command; the answer
    // is lost and the parent dies not knowing.
    c.request_retire(&first.attempt_id, "move").await.unwrap();
    let report = c.tick().await.unwrap();
    assert_eq!(report.unknown, vec![first.attempt_id.clone()]);
    assert!(report.retired.is_empty() && report.placed.is_empty());
    assert!(!alive(pid), "the worker stopped the command");
    assert!(queued(&c).is_empty());
    drop(c);

    // The next parent, in a new epoch, sends the retire again. The worker
    // says the attempt had ended already; that it was stopped, not finished,
    // is what frees the task. It is placed once more, and only once.
    let c = open();
    assert_eq!(c.epoch(), CoordinatorEpoch(2));
    c.attach(id.clone(), link_to(&c, &agent, false).await).await;
    let report = c.tick().await.unwrap();
    assert_eq!(report.retired, vec![first.attempt_id.clone()]);
    assert_eq!(report.placed.len(), 1);
    let all = attempts(&c, &task);
    assert_eq!(all.len(), 2);
    assert!(all[0].retired);
    assert_eq!(all[1].generation, Generation(2));
    worker_agent::wait_for("the second run", || count_lines(&marker) == 2);
    for _ in 0..3 {
        assert!(c.tick().await.unwrap().placed.is_empty());
    }
    assert_eq!(attempts(&c, &task).len(), 2);
    // The marker is written a moment before the worker reports `active`.
    let state = only_live(&c, &task).state;
    assert!(
        matches!(state, AttemptState::Starting | AttemptState::Active),
        "{state:?}"
    );

    // Cancel what still runs, and see it end.
    c.cancel_task(&task).await.unwrap();
    let second = all[1].attempt_id.clone();
    let mut ended = None;
    for _ in 0..200 {
        c.tick().await.unwrap();
        ended = c.store().get_attempt(&second).unwrap().unwrap().termination;
        if ended.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(ended.map(|t| t.outcome()), Some(Outcome::Cancelled));
    assert_eq!(count_lines(&marker), 2, "one start per generation");
}

/// A lease that ran out on a real worker (the coordinator did not tick for
/// longer than the lease) ends the command `interrupted`; the coordinator
/// places the task again. `released`: the worker's record of the ended
/// attempt is gone when the retire reaches it, which must not leave the
/// attempt `unknown`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_real_worker_that_lost_the_lease_has_the_attempt_retired_and_the_task_placed_again() {
    for released in [false, true] {
        let mut w = worker_agent::fx();
        let dir = crate::test_tmp::tempdir().unwrap();
        let store = CoordinatorStore::open(dir.path(), 1).unwrap();
        let cfg = CoordinatorConfig {
            lease_ms: 3_000,
            ..CoordinatorConfig::default()
        };
        let c = Coordinator::start(store, cfg).unwrap();
        w.cluster = c.store().cluster_id().clone();
        let agent = w.start("boot-a");
        let id = WorkerId::parse("w-test").unwrap();
        let link = link_to(&c, &agent, false).await;
        c.attach(id.clone(), link.clone()).await;

        let (script, marker, pidfile) = worker_agent::stay(&w);
        let mut task_spec = spec();
        task_spec.commands[0].argv = vec!["/bin/sh".into(), "-c".into(), script];
        task_spec.commands[0]
            .env
            .insert("PATH".into(), "/usr/bin:/bin".into());
        let task = TaskId::generate();
        c.enqueue(
            RunId::generate(),
            source(&c),
            vec![(task.clone(), task_spec)],
        )
        .await
        .unwrap();
        assert_eq!(c.tick().await.unwrap().placed.len(), 1);
        let first = only(&c, &task);
        worker_agent::wait_for("the command", || read_pid(&pidfile).is_some());
        // No tick renews the lease: the worker ends the command by itself.
        assert_eq!(w.wait_terminal(&first.attempt_id), Outcome::Interrupted);
        // The first look sees the lease reason and asks for the retire.
        c.tick().await.unwrap();
        let asked = c.store().retire_tombstone(&first.attempt_id).unwrap();
        assert!(asked.is_some_and(|(_, confirmed)| confirmed.is_none()));
        if released {
            // Its record is gone before the retire arrives.
            let answer = link
                .call(Request::ReleaseAttempt(ReleaseAttemptRequest {
                    schema_version: SchemaVersion::CURRENT,
                    request_id: RequestId::generate(),
                    attempt_id: first.attempt_id.clone(),
                }))
                .await;
            assert!(answer.is_ok(), "{answer:?}");
            assert!(w.store().get(&first.attempt_id).unwrap().is_none());
        }
        // The retire is confirmed, never left unknown, and the task is
        // placed again.
        let report = c.tick().await.unwrap();
        assert_eq!(
            report.retired,
            vec![first.attempt_id.clone()],
            "released={released}"
        );
        let all = attempts(&c, &task);
        assert_eq!(all.len(), 2, "released={released}");
        assert!(all[0].retired && all[0].termination.is_none());
        assert_eq!(all[1].generation, Generation(2));
        worker_agent::wait_for("the second run", || count_lines(&marker) == 2);
        c.cancel_task(&task).await.unwrap();
    }
}

/// A30 against a real worker: what a command left is fetched through the
/// worker's own `get_result`, `read_log`, `blob_get` and `ack_collected`,
/// over a connection that is replaced in the middle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a30_a_real_workers_outputs_are_collected_over_two_connections_and_the_worker_is_told() {
    let mut w = worker_agent::fx();
    let dir = crate::test_tmp::tempdir().unwrap();
    let store = CoordinatorStore::open(dir.path(), 1).unwrap();
    let c = Coordinator::start(store, CoordinatorConfig::default()).unwrap();
    w.cluster = c.store().cluster_id().clone();
    let agent = w.start("boot-a");
    let id = WorkerId::parse("w-test").unwrap();
    c.attach(id.clone(), link_to(&c, &agent, false).await).await;
    let files = Arc::new(ResultStore::open(&dir.path().join("results")).unwrap());

    let mut task_spec = spec();
    let script = "printf 0123456789 > out.txt; echo hello";
    task_spec.commands[0].argv = vec!["/bin/sh".into(), "-c".into(), script.into()];
    task_spec.commands[0]
        .env
        .insert("PATH".into(), "/usr/bin:/bin".into());
    task_spec.artifacts = vec![
        ArtifactDecl {
            name: "report/out.txt".into(),
            path: "out.txt".into(),
            if_missing: MissingPolicy::Required,
        },
        ArtifactDecl {
            name: "maybe".into(),
            path: "maybe.txt".into(),
            if_missing: MissingPolicy::Optional,
        },
    ];
    let task = TaskId::generate();
    c.enqueue(
        RunId::generate(),
        source(&c),
        vec![(task.clone(), task_spec)],
    )
    .await
    .unwrap();
    assert_eq!(c.tick().await.unwrap().placed.len(), 1);
    let a = only(&c, &task).attempt_id;
    let mut ended = None;
    for _ in 0..400 {
        c.tick().await.unwrap();
        ended = c.store().get_attempt(&a).unwrap().unwrap().termination;
        if ended.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(ended.map(|t| t.outcome()), Some(Outcome::Succeeded));

    // A pass whose time is up before it starts does nothing and gives nothing up.
    let slow = CollectConfig {
        chunk_bytes: 4,
        budget_ms: 0,
        ..CollectConfig::default()
    };
    let report = c.collect(&files, slow).await.unwrap();
    assert_eq!(report.pending, vec![a.clone()]);
    assert!(agent
        .store()
        .events_of(&a, "ack_collected")
        .unwrap()
        .is_empty());

    // A new connection; the collection goes on, in small chunks.
    c.attach(id, link_to(&c, &agent, false).await).await;
    let cfg = CollectConfig {
        chunk_bytes: 4,
        ..CollectConfig::default()
    };
    let report = c.collect(&files, cfg).await.unwrap();
    assert_eq!(report.collected, vec![a.clone()]);
    let out = files.artifact_path(&a, &Digest::of_bytes(b"0123456789"));
    assert_eq!(std::fs::read(out).unwrap(), b"0123456789");
    assert_eq!(files.read_log(&a, LogStream::Stdout).unwrap(), b"hello\n");
    let row = c.store().collection(&a).unwrap().unwrap();
    let logs = row.logs.unwrap();
    assert_eq!(logs["stdout"]["complete"], true);
    assert_eq!(logs["stdout"]["bytes"], 6);
    assert!(only(&c, &task).receipts.reached(Receipt::Collected));
    // The worker accepted the acknowledgement: its copy and its events are
    // gone, and with no submit of it in flight its record went in the same
    // acceptance (spec 25.6 (i)).
    let worker = agent.store();
    assert!(worker.get(&a).unwrap().is_none());
    assert!(worker.events_of(&a, "ack_collected").unwrap().is_empty());
    assert!(worker.attempt_record(&a).unwrap().is_none());
    assert_eq!(
        c.collect(&files, cfg).await.unwrap(),
        CollectReport::default()
    );
}

// Readiness constrains only new placements; control traffic still reaches the peer.
pub(crate) struct InputGatedWorker {
    worker: Arc<FakeWorker>,
    pub(crate) gate: Arc<belt::coordinator::InputGate>,
    invalidate_forecast: AtomicBool,
    attestor: Option<Arc<ToolchainAttestor>>,
}
impl WorkerLink for InputGatedWorker {
    fn read_only_call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        match &self.attestor {
            Some(attestor) => attestor.read_only_call(request),
            None => self.call(request),
        }
    }

    fn cost_transport(&self) -> Option<belt::scheduler::measured::Transport> {
        self.gate.cost_transport()
    }
    fn cold_eligible(&self, task: &TaskId) -> bool {
        self.gate.cold_eligible(task)
    }
    fn prefer(&self, task: &belt::storage::QueuedTask, expected: u64, ttl: u64) -> bool {
        self.gate.prefer(task, expected, ttl)
    }
    fn clear_preference(&self, task: Option<&TaskId>, run: Option<&RunId>) {
        self.gate.clear_preference(task, run);
    }

    fn placement_fence(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        Some(self.gate.placement_fence())
    }
    fn inputs_evaluated(&self, generation: u64, run: &RunId) {
        self.gate.evaluated(generation, run);
    }
    fn placement_inputs(&self) -> Option<belt::coordinator::PlacementInputs> {
        Some(self.gate.placement_inputs())
    }
    fn input_refusals(&self) -> Vec<(RunId, String)> {
        self.gate.input_refusals()
    }
    fn call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        Box::pin(async move {
            let forecast = matches!(request, Request::Forecast(_));
            let answer = self.worker.call(request).await;
            if forecast && self.invalidate_forecast.swap(false, Ordering::SeqCst) {
                let previous = self.gate.snapshot();
                self.gate
                    .observe(WorkerBootId::parse("changed-boot").unwrap(), AgentEpoch(5))
                    .await;
                for input in previous {
                    self.gate.publish(self.gate.generation(), input);
                }
            }
            answer
        })
    }
}
pub(crate) fn gated_worker(worker: &Arc<FakeWorker>) -> Arc<InputGatedWorker> {
    Arc::new(InputGatedWorker {
        worker: worker.clone(),
        gate: Arc::default(),
        invalidate_forecast: AtomicBool::new(false),
        attestor: None,
    })
}
pub(crate) fn ready_input(task: &belt::storage::QueuedTask) -> belt::coordinator::ReadyInput {
    belt::coordinator::ReadyInput {
        run_id: task.run_id.clone(),
        source_id: task.source_id.clone().unwrap(),
        manifest_digest: spec().manifest_digest,
    }
}
#[tokio::test]
async fn source_gate_requires_exact_input_and_preserves_existing_attempt_control() {
    let f = fx();
    let worker = f.worker("w-a", (2, 1));
    let c = f.open(&[]);
    let gated = gated_worker(&worker);
    c.attach(worker.id.clone(), gated.clone()).await;
    let tasks = enqueue(&c, 1).await;
    let input = ready_input(&c.store().queued_tasks(1).unwrap()[0]);
    for _ in 0..3 {
        assert!(c.tick().await.unwrap().placed.is_empty());
    }
    assert!(attempts(&c, &tasks[0]).is_empty());
    assert!(worker.state.lock().unwrap().asked.is_empty());
    assert!(c.scheduler().waiting_reason(&tasks[0]).is_none());
    let mut wrong = input.clone();
    wrong.run_id = RunId::generate();
    gated.gate.publish(gated.gate.generation(), wrong);
    let mut wrong = input.clone();
    wrong.manifest_digest = Digest::of_bytes(b"wrong");
    gated.gate.publish(gated.gate.generation(), wrong);
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert!(worker.state.lock().unwrap().asked.is_empty());
    gated.gate.publish(gated.gate.generation(), input);
    assert_eq!(c.tick().await.unwrap().placed.len(), 1);
    let attempt = only(&c, &tasks[0]);
    gated.gate.retain(|_| false);
    c.tick().await.unwrap();
    assert_eq!(only(&c, &tasks[0]).attempt_id, attempt.attempt_id);
    assert!(worker.state.lock().unwrap().received.contains(&Op::Renew));
}
#[tokio::test]
async fn source_gate_rechecks_after_forecast_and_replacement_starts_empty() {
    let f = fx();
    let worker = f.worker("w-a", (2, 1));
    let c = f.open(&[]);
    let gated = gated_worker(&worker);
    c.attach(worker.id.clone(), gated.clone()).await;
    let tasks = enqueue(&c, 1).await;
    let input = ready_input(&c.store().queued_tasks(1).unwrap()[0]);
    gated.gate.publish(gated.gate.generation(), input.clone());
    let initial = gated.gate.generation();
    gated.invalidate_forecast.store(true, Ordering::SeqCst);
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert!(attempts(&c, &tasks[0]).is_empty());
    gated.gate.publish(initial, input.clone());
    assert_eq!(gated.gate.snapshot().len(), 1);
    assert!(
        !gated.gate.evict_evaluated(),
        "old dispatch cannot evaluate a reset generation"
    );
    let replacement = gated_worker(&worker);
    c.attach(worker.id.clone(), replacement.clone()).await;
    assert!(c.tick().await.unwrap().placed.is_empty());
    replacement
        .gate
        .publish(replacement.gate.generation(), input);
    assert_eq!(c.tick().await.unwrap().placed.len(), 1);
}
#[tokio::test]
async fn source_gate_places_later_ready_run_beyond_dispatch_scan_and_keeps_wait_state() {
    let f = fx();
    let worker = f.worker("w-a", (1, 0));
    let c = f.open(&[&worker]);
    let initial = enqueue(&c, 2).await;
    c.tick().await.unwrap();
    c.tick().await.unwrap();
    let waiting = c.scheduler().waiting_reason(&initial[1]).unwrap();
    let gated = gated_worker(&worker);
    c.attach(worker.id.clone(), gated.clone()).await;
    let _blocked = enqueue(&c, 300).await;
    let ready_tasks = enqueue(&c, 1).await;
    let last = c.store().queued_tasks(400).unwrap().last().unwrap().clone();
    gated
        .gate
        .publish(gated.gate.generation(), ready_input(&last));
    // The occupied worker prevents placement but filtered discovery must not
    // erase the unrelated wait recorded by the earlier complete scan.
    c.tick().await.unwrap();
    assert_eq!(c.scheduler().waiting_reason(&initial[1]), Some(waiting));
    worker.set(|s| s.limits = (2, 1));
    let report = c.tick().await.unwrap();
    assert_eq!(report.placed.len(), 1);
    assert_eq!(only(&c, &ready_tasks[0]).task_id, ready_tasks[0]);
    let mut cursor = None;
    let mut count = 0;
    loop {
        let page = c.store().input_page(cursor, 1000, None).unwrap();
        assert!(page.len() <= 64);
        if page.is_empty() {
            break;
        }
        count += page.len();
        cursor = page.last().map(|(cursor, _)| *cursor);
    }
    assert_eq!(count, 301);
}

fn source_gate_exclude_task(c: &Coordinator, task: &TaskId, worker: &WorkerId) {
    let attempt = AttemptId::generate();
    let placed = c
        .store()
        .place(
            task,
            worker,
            &attempt,
            |_| true,
            |_| Ok((Digest::of_bytes(b"demand"), serde_json::json!({}))),
            1,
        )
        .unwrap();
    assert!(matches!(placed, belt::storage::PlaceOutcome::Placed(_)));
    c.store()
        .begin_retire(&attempt, belt::scheduler::REASON_WORKER_CANNOT_RUN, 2)
        .unwrap();
    c.store().confirm_retire(&attempt, 3).unwrap();
}
#[tokio::test]
async fn source_gate_full_cache_evicts_only_evaluated_inputs_for_later_compatible_run() {
    let f = fx();
    let worker = f.worker("w-a", (2, 1));
    let c = f.open(&[]);
    let gated = gated_worker(&worker);
    c.attach(worker.id.clone(), gated.clone()).await;
    for _ in 0..64 {
        enqueue(&c, 1).await;
    }
    for task in c.store().queued_tasks(64).unwrap() {
        source_gate_exclude_task(&c, &task.task_id, &worker.id);
        gated
            .gate
            .publish(gated.gate.generation(), ready_input(&task));
    }
    assert_eq!(gated.gate.snapshot().len(), 64);
    assert!(!gated.gate.evict_evaluated());
    let run = RunId::generate();
    let task = TaskId::generate();
    let mut compatible = spec();
    compatible.plan_digest = Digest::of_bytes(b"compatible");
    let source_id = source(&c);
    c.enqueue(
        run.clone(),
        source_id.clone(),
        vec![(task.clone(), compatible)],
    )
    .await
    .unwrap();
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert!(gated.gate.evict_evaluated());
    let input = belt::coordinator::ReadyInput {
        run_id: run,
        source_id,
        manifest_digest: spec().manifest_digest,
    };
    gated.gate.publish(gated.gate.generation(), input);
    assert_eq!(gated.gate.snapshot().len(), 64);
    assert_eq!(c.tick().await.unwrap().placed.len(), 1);
    assert_eq!(attempts(&c, &task).len(), 1);
}
#[tokio::test]
async fn source_gate_advances_within_one_ready_run_beyond_dispatch_scan() {
    let f = fx();
    let worker = f.worker("w-a", (2, 1));
    let c = f.open(&[]);
    let gated = gated_worker(&worker);
    c.attach(worker.id.clone(), gated.clone()).await;
    let run = RunId::generate();
    let source = source(&c);
    let mut tasks: Vec<_> = (0..300).map(|_| (TaskId::generate(), spec())).collect();
    tasks.last_mut().unwrap().1.plan_digest = Digest::of_bytes(b"compatible");
    let compatible = tasks.last().unwrap().0.clone();
    let incompatible: Vec<_> = tasks[..299].iter().map(|(id, _)| id.clone()).collect();
    c.enqueue(run.clone(), source.clone(), tasks).await.unwrap();
    for task in incompatible {
        source_gate_exclude_task(&c, &task, &worker.id);
    }
    gated.gate.publish(
        gated.gate.generation(),
        belt::coordinator::ReadyInput {
            run_id: run,
            source_id: source,
            manifest_digest: spec().manifest_digest,
        },
    );
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert_eq!(c.tick().await.unwrap().placed.len(), 1);
    assert_eq!(attempts(&c, &compatible).len(), 1);
}

/// A member that is connected and has not got the source is left out as
/// `source_pending`, not `unreached`, in the decision; the placement then keeps a summary of
/// the decision in its `attempt_placed` event.
#[tokio::test]
async fn source_pending_is_told_from_unreached_and_the_placement_event_keeps_the_decision() {
    let f = fx();
    let ready = f.worker("w-b", (2, 1));
    let cold = f.worker("w-a", (2, 1));
    let c = f.open(&[&ready]);
    c.attach(cold.id.clone(), gated_worker(&cold)).await;
    let tasks = enqueue(&c, 1).await;
    assert_eq!(c.tick().await.unwrap().placed.len(), 1);
    let attempt = only(&c, &tasks[0]);
    let events = c
        .store()
        .events_of(&attempt.attempt_id, "attempt_placed")
        .unwrap();
    let decision = &events[0].payload["decision"];
    assert_eq!(events[0].payload["worker"], "w-b");
    assert_eq!(decision["why"]["kind"], "only_candidate");
    assert_eq!(decision["winner_source_ready"], true);
    assert_eq!(decision["compared"][0]["worker"], "w-b");
    assert_eq!(decision["compared"][0]["chosen"], true);
    assert_eq!(
        decision["excluded"],
        serde_json::json!([{"worker": "w-a", "why": "source_pending"}])
    );
}
#[tokio::test]
async fn source_gate_keeps_unrestricted_draining_and_unreached_wait_reasons() {
    let f = fx();
    let worker = f.worker("w-a", (2, 1));
    let c = f.open(&[&worker]);
    let tasks = enqueue(&c, 1).await;
    worker.set(|s| s.draining = true);
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert!(c.scheduler().waiting_reason(&tasks[0]).is_some());
    worker.set(|s| {
        s.draining = false;
        s.offline = true;
    });
    c.tick().await.unwrap();
    assert!(c.scheduler().waiting_reason(&tasks[0]).is_some());
    assert!(attempts(&c, &tasks[0]).is_empty());
}

/// The SQLite writer is taken only after forecasting, so all preflight reads
/// finish and the placement itself has to wait at BEGIN IMMEDIATE.
struct DbCommitWorker {
    inner: Arc<InputGatedWorker>,
    database: std::path::PathBuf,
    blocker: Mutex<Option<rusqlite::Connection>>,
    lock_forecast: AtomicBool,
    commit_entered: tokio::sync::Notify,
}
impl WorkerLink for DbCommitWorker {
    fn placement_inputs(&self) -> Option<belt::coordinator::PlacementInputs> {
        self.inner.placement_inputs()
    }
    fn placement_fence(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        self.commit_entered.notify_one();
        self.inner.placement_fence()
    }
    fn inputs_evaluated(&self, generation: u64, run: &RunId) {
        self.inner.inputs_evaluated(generation, run);
    }
    fn call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        Box::pin(async move {
            let forecast = matches!(request, Request::Forecast(_));
            let response = self.inner.call(request).await;
            if forecast && self.lock_forecast.swap(false, Ordering::SeqCst) {
                let connection = rusqlite::Connection::open(&self.database).unwrap();
                connection.execute_batch("BEGIN IMMEDIATE").unwrap();
                *self.blocker.lock().unwrap() = Some(connection);
            }
            response
        })
    }
}
impl DbCommitWorker {
    fn unlock(&self) {
        self.blocker
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .execute_batch("ROLLBACK")
            .unwrap();
    }
}
async fn committing_fixture(
    f: &Fx,
) -> (
    Arc<Coordinator>,
    Arc<FakeWorker>,
    Arc<DbCommitWorker>,
    TaskId,
) {
    let worker = f.worker("w-a", (2, 1));
    let c = Arc::new(f.open(&[]));
    let tasks = enqueue(&c, 1).await;
    let inner = gated_worker(&worker);
    inner.gate.publish(
        inner.gate.generation(),
        ready_input(&c.store().queued_tasks(1).unwrap()[0]),
    );
    let link = Arc::new(DbCommitWorker {
        inner,
        database: f.dir.path().join("coordinator.db"),
        blocker: Mutex::new(None),
        lock_forecast: AtomicBool::new(true),
        commit_entered: tokio::sync::Notify::new(),
    });
    c.attach(worker.id.clone(), link.clone()).await;
    (c, worker, link, tasks[0].clone())
}
async fn assert_pending_once<F: Future>(future: Pin<&mut F>) {
    let mut future = future;
    std::future::poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_gate_sqlite_commit_linearizes_before_same_worker_replacement() {
    let f = fx();
    let (c, worker, link, task) = committing_fixture(&f).await;
    let tick_owner = c.clone();
    let tick = tokio::spawn(async move { tick_owner.tick().await });
    tokio::time::timeout(Duration::from_secs(2), link.commit_entered.notified())
        .await
        .unwrap();
    let replacement = gated_worker(&worker);
    let mut attaching = Box::pin(c.attach(worker.id.clone(), replacement.clone()));
    assert_pending_once(attaching.as_mut()).await;
    assert!(
        c.try_attach(worker.id.clone(), replacement.clone())
            .is_err(),
        "busy attachment must not silently succeed"
    );
    link.unlock();
    assert_eq!(tick.await.unwrap().unwrap().placed.len(), 1);
    attaching.await;
    assert!(replacement.gate.snapshot().is_empty());
    let before = only(&c, &task);
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert_eq!(only(&c, &task).attempt_id, before.attempt_id);
    assert_eq!(before.generation, Generation(1));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_gate_sqlite_commit_linearizes_before_detach() {
    let f = fx();
    let (c, worker, link, task) = committing_fixture(&f).await;
    let tick_owner = c.clone();
    let tick = tokio::spawn(async move { tick_owner.tick().await });
    tokio::time::timeout(Duration::from_secs(2), link.commit_entered.notified())
        .await
        .unwrap();
    let mut detaching = Box::pin(c.detach(&worker.id));
    assert_pending_once(detaching.as_mut()).await;
    link.unlock();
    assert_eq!(tick.await.unwrap().unwrap().placed.len(), 1);
    detaching.await.unwrap();
    let before = only(&c, &task);
    assert_eq!(before.observation, Observation::Unknown);
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert_eq!(only(&c, &task).attempt_id, before.attempt_id);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_gate_dropped_tick_keeps_registry_and_generation_fences_through_db_commit() {
    let f = fx();
    let (c, worker, link, task) = committing_fixture(&f).await;
    let tick_owner = c.clone();
    let tick = tokio::spawn(async move { tick_owner.tick().await });
    tokio::time::timeout(Duration::from_secs(2), link.commit_entered.notified())
        .await
        .unwrap();
    tick.abort();
    assert!(tick.await.unwrap_err().is_cancelled());
    let generation = link.inner.gate.generation();
    let mut resetting = Box::pin(link.inner.gate.observe(
        WorkerBootId::parse("replacement-boot").unwrap(),
        AgentEpoch(9),
    ));
    assert_pending_once(resetting.as_mut()).await;
    let replacement = gated_worker(&worker);
    let mut attaching = Box::pin(c.attach(worker.id.clone(), replacement.clone()));
    assert_pending_once(attaching.as_mut()).await;
    assert!(c.try_attach(worker.id.clone(), replacement).is_err());
    assert_eq!(link.inner.gate.generation(), generation);
    link.unlock();
    resetting.await;
    attaching.await;
    assert_ne!(link.inner.gate.generation(), generation);
    let attempt = only(&c, &task);
    assert_eq!(attempt.generation, Generation(1));
    assert!(!attempt.receipts.reached(Receipt::WorkerAccepted));
}
struct ReplacesDuringForecast {
    inner: Arc<InputGatedWorker>,
    owner: std::sync::Weak<Coordinator>,
    replacement: Arc<InputGatedWorker>,
    replace: AtomicBool,
    unrestricted: bool,
}
impl WorkerLink for ReplacesDuringForecast {
    fn placement_inputs(&self) -> Option<belt::coordinator::PlacementInputs> {
        if self.unrestricted {
            None
        } else {
            self.inner.placement_inputs()
        }
    }
    fn placement_fence(&self) -> Option<Arc<tokio::sync::Mutex<()>>> {
        if self.unrestricted {
            None
        } else {
            self.inner.placement_fence()
        }
    }
    fn call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        Box::pin(async move {
            let forecast = matches!(request, Request::Forecast(_));
            let answer = self.inner.call(request).await;
            if forecast && self.replace.swap(false, Ordering::SeqCst) {
                self.owner
                    .upgrade()
                    .unwrap()
                    .attach(self.inner.worker.id.clone(), self.replacement.clone())
                    .await;
            }
            answer
        })
    }
}
#[tokio::test]
async fn source_gate_replacement_during_forecast_finishes_and_rejects_old_decision() {
    let f = fx();
    let c = Arc::new(f.open(&[]));
    let worker = f.worker("w-a", (2, 1));
    let tasks = enqueue(&c, 1).await;
    let inner = gated_worker(&worker);
    inner.gate.publish(
        inner.gate.generation(),
        ready_input(&c.store().queued_tasks(1).unwrap()[0]),
    );
    let replacement = gated_worker(&worker);
    let link = Arc::new(ReplacesDuringForecast {
        inner,
        owner: Arc::downgrade(&c),
        replacement: replacement.clone(),
        replace: AtomicBool::new(true),
        unrestricted: false,
    });
    c.attach(worker.id.clone(), link).await;
    assert!(tokio::time::timeout(Duration::from_secs(2), c.tick())
        .await
        .unwrap()
        .unwrap()
        .placed
        .is_empty());
    assert!(attempts(&c, &tasks[0]).is_empty());
    assert!(replacement.gate.snapshot().is_empty());
}

#[tokio::test]
async fn source_gate_unrestricted_forecast_cannot_commit_into_a_gated_replacement() {
    let f = fx();
    let c = Arc::new(f.open(&[]));
    let worker = f.worker("w-a", (2, 1));
    let tasks = enqueue(&c, 1).await;
    let replacement = gated_worker(&worker);
    let link = Arc::new(ReplacesDuringForecast {
        inner: gated_worker(&worker),
        owner: Arc::downgrade(&c),
        replacement: replacement.clone(),
        replace: AtomicBool::new(true),
        unrestricted: true,
    });
    c.attach(worker.id.clone(), link).await;
    assert!(tokio::time::timeout(Duration::from_secs(2), c.tick())
        .await
        .unwrap()
        .unwrap()
        .placed
        .is_empty());
    assert!(attempts(&c, &tasks[0]).is_empty());
    assert!(replacement.gate.snapshot().is_empty());
}

#[tokio::test]
async fn in_place_scheduler_uses_only_explicit_parent_local_and_never_automatic_retry() {
    let f = fx();
    let remote = f.worker("a-remote", (1, 0));
    let local = f.worker("z-local", (1, 0));
    let c = f.open(&[&remote, &local]);
    let task = TaskId::generate();
    let mut input = spec();
    input.in_place = true;
    c.enqueue(RunId::generate(), source(&c), vec![(task.clone(), input)])
        .await
        .unwrap();
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert!(remote.holds().is_empty());
    c.set_parent_local(local.id.clone());
    c.tick().await.unwrap();
    let attempt = only(&c, &task);
    assert_eq!(attempt.worker_id, local.id);
    assert!(remote.holds().is_empty());
    c.request_retire(&attempt.attempt_id, "move").await.unwrap();
    c.tick().await.unwrap();
    assert_eq!(
        only(&c, &task).termination.unwrap().outcome(),
        Outcome::Failed
    );
    for _ in 0..3 {
        assert!(c.tick().await.unwrap().placed.is_empty());
    }
    assert_eq!(attempts(&c, &task).len(), 1);
    assert!(remote.holds().is_empty());
}

/// A50: `exec --local` is placed only on the submitting member's own local
/// worker, even when another worker could take it.
#[tokio::test]
async fn a50_a_local_task_is_placed_only_on_the_parent_local_worker() {
    let f = fx();
    let remote = f.worker("a-remote", (1, 0));
    let local = f.worker("z-local", (1, 0));
    let c = f.open(&[&remote, &local]);
    let task = TaskId::generate();
    let mut input = spec();
    input.local = true;
    assert!(input.pinned_local() && !input.in_place);
    c.enqueue(RunId::generate(), source(&c), vec![(task.clone(), input)])
        .await
        .unwrap();
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert!(remote.holds().is_empty());
    c.set_parent_local(local.id.clone());
    c.tick().await.unwrap();
    let attempt = only(&c, &task);
    assert_eq!(attempt.worker_id, local.id);
    assert!(remote.holds().is_empty());
    // Without the flag the other worker takes the next task (the local one is full).
    let other = TaskId::generate();
    c.enqueue(RunId::generate(), source(&c), vec![(other.clone(), spec())])
        .await
        .unwrap();
    c.tick().await.unwrap();
    assert_eq!(only(&c, &other).worker_id, remote.id);
}

/// An in-place task is not placed again by itself, so the refusal of its
/// attempt id (held on the worker by another member's attempt) neither
/// retires nor fails it: the same attempt is sent again until it is taken.
#[tokio::test]
async fn an_in_place_task_whose_attempt_id_is_in_use_waits_and_is_neither_moved_nor_failed() {
    let f = fx();
    let local = f.worker("z-local", (1, 0));
    let c = f.open(&[&local]);
    c.set_parent_local(local.id.clone());
    local.set(|s| {
        s.fault = Some(ApiError::overloaded(
            belt::error::OverloadedReason::AttemptIdInUse,
            "in use",
        ))
    });
    let task = TaskId::generate();
    let mut input = spec();
    input.in_place = true;
    c.enqueue(RunId::generate(), source(&c), vec![(task.clone(), input)])
        .await
        .unwrap();
    for sent in 1..=4 {
        let report = c.tick().await.unwrap();
        assert!(report.settled.is_empty() && report.retired.is_empty());
        assert_eq!(local.received(Op::Submit), sent);
    }
    let first = only(&c, &task);
    assert_eq!(c.store().retire_tombstone(&first.attempt_id).unwrap(), None);
    assert_eq!(local.count(Op::Retire), 0);
    assert_eq!(first.termination, None, "the task did not fail");
    let why = c
        .store()
        .events_of(&first.attempt_id, "submit_deferred")
        .unwrap();
    assert_eq!(why.len(), 1);
    assert_eq!(why[0].payload["code"], "OVERLOADED");
    // The id is free again: the same attempt is taken.
    local.set(|s| s.fault = None);
    c.tick().await.unwrap();
    assert_eq!(local.holds(), vec![first.attempt_id.clone()]);
    assert_eq!(attempts(&c, &task).len(), 1);
}

#[tokio::test]
async fn capability_filter_runs_before_forecast_and_records_unmet_requirements() {
    use belt::toolchain::capability::*;
    let f = fx();
    let old = f.worker("old", (1, 1));
    let capable = f.worker("capable", (1, 1));
    capable.set(|s| {
        s.capabilities = Some(WorkerCapabilities {
            schema_version: 1,
            os: "linux".into(),
            arch: "x86_64".into(),
            profile: "node22".into(),
            profile_digest: Digest::of_bytes(b"definition"),
            execution_uid: 1,
            protocol_versions: vec![1],
            profile_fingerprint: Digest::of_bytes(b"p"),
            tools: [(
                "node".into(),
                ToolObservation::Available {
                    version: "v22.0.0".into(),
                    identity: Digest::of_bytes(b"node"),
                },
            )]
            .into(),
            features: [FEATURE.into()].into(),
            rustup: Vec::new(),
            installs: Vec::new(),
            path_tools: Vec::new(),
            disk_free_bytes: None,
            resource_budget: None,
            cpu_cores: None,
            memory_bytes: None,
        })
    });
    let c = f.open(&[&old, &capable]);
    let task = TaskId::generate();
    let run = RunId::generate();
    let mut task_spec = spec();
    task_spec.requirements =
        ExecutionRequirements::parse(Some("node22".into()), &["node".into(), "linux".into()])
            .unwrap();
    c.enqueue(
        run.clone(),
        source(&c),
        vec![(task.clone(), task_spec.clone())],
    )
    .await
    .unwrap();
    let report = c.tick().await.unwrap();
    assert_eq!(report.placed.len(), 1);
    assert_eq!(old.received(Op::Forecast), 0);
    assert_eq!(capable.received(Op::Forecast), 1);
    assert_eq!(only(&c, &task).worker_id, capable.id);
    assert_eq!(
        capable
            .held(&only(&c, &task).attempt_id)
            .unwrap()
            .payload
            .requirements,
        task_spec.requirements
    );
    let mismatch_task = TaskId::generate();
    task_spec.requirements.profile = Some("unknown".into());
    c.enqueue(
        RunId::generate(),
        source(&c),
        vec![(mismatch_task.clone(), task_spec)],
    )
    .await
    .unwrap();
    c.tick().await.unwrap();
    assert!(attempts(&c, &mismatch_task).is_empty());
    assert_eq!(old.received(Op::Forecast), 0);
    let event = c
        .store()
        .events_after(0, 100)
        .unwrap()
        .into_iter()
        .find(|e| {
            e.kind == belt::scheduler::EVENT_TASK_WAITING
                && e.payload["task"] == mismatch_task.to_string()
        })
        .unwrap();
    assert_eq!(event.payload["blocked_reason"], "no_compatible_worker");
    let public = c
        .store()
        .query_task(mismatch_task)
        .unwrap()
        .unwrap()
        .placement
        .unwrap();
    assert_eq!(
        public.blocked_reason,
        Some(BlockedReason::NoCompatibleWorker)
    );
    assert!(!public.truncated);
    assert!(public.excluded.iter().all(|w| !w.unmet.is_empty()));

    assert!(event.payload["decision"]["excluded"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["why"] == "capability_mismatch" && !e["unmet"].as_array().unwrap().is_empty()));
}

struct ToolchainAttestor {
    worker: Arc<FakeWorker>,
    stall_resolution: bool,
}
impl WorkerLink for ToolchainAttestor {
    fn call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        self.worker.call(request)
    }
    fn read_only_call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        Box::pin(async move {
            match request {
                Request::ResolveToolchains(r) if !self.stall_resolution => {
                    Ok(Response::ResolveToolchains(ResolveToolchainsResponse {
                        schema_version: SchemaVersion::CURRENT,
                        bundle: r.bundle,
                    }))
                }
                Request::ResolveToolchains(_) => std::future::pending().await,
                other => self.worker.call(other).await,
            }
        })
    }
}
// Paused time: the stalled peer's budget is virtual, so a round that waited
// for it would end 1.5 s later on the test clock whatever the machine's load.
#[tokio::test(start_paused = true)]
async fn slow_toolchain_attestation_respects_round_budget_and_other_lease_progress() {
    use belt::toolchain::{contract::FrozenBundle, versions::*};
    let mut f = fx();
    f.cfg.worker_budget_ms = 1500;
    f.sched.forecast_wait_ms = 50;
    let healthy = f.worker("w-b", (2, 0));
    let c = f.open(&[&healthy]);
    let first = enqueue(&c, 1).await;
    c.tick().await.unwrap();
    let active = only(&c, &first[0]);
    healthy.start(&active.attempt_id);
    c.tick().await.unwrap();
    let before = healthy.held(&active.attempt_id).unwrap().renewals;
    let stalled = f.worker("w-a", (2, 0));
    c.attach(
        stalled.id.clone(),
        Arc::new(ToolchainAttestor {
            worker: stalled,
            stall_resolution: true,
        }),
    )
    .await;
    c.attach(
        healthy.id.clone(),
        Arc::new(ToolchainAttestor {
            worker: healthy.clone(),
            stall_resolution: false,
        }),
    )
    .await;
    let mut task_spec = spec();
    let scope = Scope::project("");
    task_spec.toolchains = Some(
        FrozenBundle::seal_exact(
            FrozenToolchains::freeze(
                task_spec.manifest_digest.clone(),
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
                &BTreeMap::new(),
                MatchPolicy::Exact,
            )
            .unwrap(),
        )
        .unwrap(),
    );
    let task = TaskId::generate();
    c.enqueue(
        RunId::generate(),
        source(&c),
        vec![(task.clone(), task_spec)],
    )
    .await
    .unwrap();
    let begun = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(3), c.tick())
        .await
        .unwrap()
        .unwrap();
    assert!(
        begun.elapsed() < Duration::from_secs(1),
        "a complete attestation cannot spend the full peer budget"
    );
    assert_eq!(
        healthy.held(&active.attempt_id).unwrap().renewals,
        before + 1
    );
    assert_eq!(only(&c, &task).worker_id, healthy.id);
    healthy.finish(&active.attempt_id, Outcome::Succeeded);
    c.tick().await.unwrap();
    assert_eq!(only(&c, &first[0]).state, AttemptState::Terminal);
}

/// Answers a frozen-toolchain question with a bundle that is not the one asked
/// (the worker cannot provide it), or with `error` when there is one, and
/// counts the questions.
struct RefusingAttestor {
    worker: Arc<FakeWorker>,
    asked: Arc<std::sync::atomic::AtomicUsize>,
    error: Option<ApiError>,
}
impl WorkerLink for RefusingAttestor {
    fn call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        self.worker.call(request)
    }
    fn read_only_call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        Box::pin(async move {
            match request {
                Request::ResolveToolchains(mut r) => {
                    self.asked.fetch_add(1, Ordering::SeqCst);
                    if let Some(e) = &self.error {
                        return Err(LinkError::Remote(e.clone()));
                    }
                    r.bundle.frozen.profile_definition = Digest::of_bytes(b"another profile");
                    Ok(Response::ResolveToolchains(ResolveToolchainsResponse {
                        schema_version: SchemaVersion::CURRENT,
                        bundle: r.bundle,
                    }))
                }
                other => self.worker.call(other).await,
            }
        })
    }
}

/// A worker that cannot provide the frozen toolchain is left out by a line
/// that names the tool and version, and the tasks of a run that share the
/// bundle ask it once in a tick, not once each.
#[tokio::test]
async fn a_worker_left_out_by_the_frozen_toolchain_names_it_and_is_asked_once_a_tick() {
    toolchain_left_out(None, "toolchain node=20.0.0 unavailable").await;
}

/// A worker that refused the frozen toolchain is left out with its own
/// reason, not with a line that says the toolchain is unavailable.
#[tokio::test]
async fn a_worker_that_refused_the_frozen_toolchain_is_left_out_with_its_reason() {
    toolchain_left_out(
        Some(ApiError::blocked(
            BlockedReason::EnvironmentMismatch,
            "proposal baseline mismatch",
        )),
        "worker refused: proposal baseline mismatch",
    )
    .await;
}

async fn toolchain_left_out(error: Option<ApiError>, unmet: &str) {
    use belt::toolchain::{contract::FrozenBundle, versions::*};
    let f = fx();
    let worker = f.worker("w-a", (4, 0));
    let c = f.open(&[]);
    let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    c.attach(
        worker.id.clone(),
        Arc::new(RefusingAttestor {
            worker: worker.clone(),
            asked: asked.clone(),
            error,
        }),
    )
    .await;
    let mut task_spec = spec();
    let scope = Scope::project("");
    task_spec.toolchains = Some(
        FrozenBundle::seal_exact(
            FrozenToolchains::freeze(
                task_spec.manifest_digest.clone(),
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
                &BTreeMap::new(),
                MatchPolicy::Exact,
            )
            .unwrap(),
        )
        .unwrap(),
    );
    let run = RunId::generate();
    let tasks: Vec<_> = (0..3)
        .map(|_| (TaskId::generate(), task_spec.clone()))
        .collect();
    c.enqueue(run, source(&c), tasks).await.unwrap();
    let report = c.tick().await.unwrap();
    assert!(report.placed.is_empty());
    assert_eq!(asked.load(Ordering::SeqCst), 1, "one question per worker");
    let waiting: Vec<_> = c
        .store()
        .events_after(0, 100)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == "task_waiting")
        .collect();
    assert_eq!(waiting.len(), 3);
    for event in waiting {
        let excluded = &event.payload["decision"]["excluded"][0];
        assert_eq!(excluded["why"], "capability_mismatch");
        assert_eq!(excluded["unmet"], serde_json::json!([unmet]));
    }
}

#[tokio::test]
async fn measured_cold_choice_waits_without_attempt_then_failed_prefetch_places_healthy_warm() {
    measured_cold_fixture(true, false, false).await;
}
#[tokio::test]
async fn unknown_cold_candidate_keeps_existing_ready_gate_eligibility() {
    measured_cold_fixture(false, false, false).await;
}
#[tokio::test]
async fn measured_cold_candidate_cannot_bypass_frozen_toolchain_eligibility() {
    measured_cold_fixture(true, true, false).await;
}
#[tokio::test]
async fn measured_cold_frozen_attested_candidate_prefetches_before_attempt() {
    measured_cold_fixture(true, true, true).await;
}
async fn measured_cold_fixture(known: bool, frozen: bool, cold_attests: bool) {
    use belt::scheduler::measured::{CostQuery, MeasuredCosts, Phase, Sample};
    let mut f = fx();
    let stats = crate::test_tmp::tempdir().unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(stats.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let model = Arc::new(
        MeasuredCosts::open(
            &std::fs::canonicalize(stats.path()).unwrap(),
            Default::default(),
        )
        .unwrap(),
    );
    f.costs = model.clone();
    let warm = f.worker("warm", (2, 1));
    let cold = f.worker("cold", (2, 1));
    warm.set(|s| s.forecasting.run_ms = 100_000);
    cold.set(|s| s.forecasting.run_ms = 1000);
    let c = f.open(&[]);
    let warm_link = Arc::new(InputGatedWorker {
        worker: warm.clone(),
        gate: Arc::new(belt::coordinator::InputGate::with_transport_policy(
            "fixture-rpc-v1".into(),
        )),
        invalidate_forecast: AtomicBool::new(false),
        attestor: frozen.then(|| {
            Arc::new(ToolchainAttestor {
                worker: warm.clone(),
                stall_resolution: false,
            })
        }),
    });
    let cold_link = Arc::new(InputGatedWorker {
        worker: cold.clone(),
        gate: Arc::new(belt::coordinator::InputGate::with_transport_policy(
            "fixture-rpc-v1".into(),
        )),
        invalidate_forecast: AtomicBool::new(false),
        attestor: frozen.then(|| {
            Arc::new(ToolchainAttestor {
                worker: cold.clone(),
                stall_resolution: !cold_attests,
            })
        }),
    });
    for link in [&warm_link, &cold_link] {
        link.gate
            .observe(WorkerBootId::parse("boot-1").unwrap(), AgentEpoch(1))
            .await;
    }
    c.attach(warm.id.clone(), warm_link.clone()).await;
    c.attach(cold.id.clone(), cold_link.clone()).await;
    let tasks = if frozen {
        use belt::toolchain::{contract::FrozenBundle, versions::*};
        let mut task_spec = spec();
        let scope = Scope::project("");
        task_spec.toolchains = Some(
            FrozenBundle::seal_exact(
                FrozenToolchains::freeze(
                    task_spec.manifest_digest.clone(),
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
                    &BTreeMap::new(),
                    MatchPolicy::Exact,
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let id = TaskId::generate();
        c.enqueue(RunId::generate(), source(&c), vec![(id.clone(), task_spec)])
            .await
            .unwrap();
        vec![id]
    } else {
        enqueue(&c, 1).await
    };
    let task = c.store().queued_tasks(1).unwrap().remove(0);
    warm_link
        .gate
        .publish(warm_link.gate.generation(), ready_input(&task));
    if known {
        let query = CostQuery::task(
            &task.spec,
            task.source_id.as_ref().map(|s| s.as_str()),
            cold_link.cost_transport(),
        );
        let now = belt::platform::monotonic_ms();
        model.record(
            Sample::verified(
                &cold.id,
                &query,
                Phase::Transfer,
                "verified-fixture-exchange".into(),
                now.saturating_sub(10),
                10,
            )
            .unwrap(),
        );
    }
    model.drain();
    let report = c.tick().await.unwrap();
    if known && (!frozen || cold_attests) {
        assert!(report.placed.is_empty());
        assert!(attempts(&c, &tasks[0]).is_empty());
        assert_eq!(cold_link.gate.preferred().unwrap().task_id, task.task_id);
        assert!(cold.count(Op::Forecast) > 0);
        // A real delivery error suppresses the cold choice; the next normal
        // scheduler comparison places the healthy ready worker.
        cold_link.gate.fail_preference(&task.run_id);
        assert_eq!(c.tick().await.unwrap().placed.len(), 1);
    } else {
        assert_eq!(report.placed.len(), 1);
        assert_eq!(cold.count(Op::Forecast), 0);
    }
    assert_eq!(only(&c, &tasks[0]).worker_id, warm.id);
    let evidence = belt::scheduler::cost_evidence_of(c.store(), &only(&c, &tasks[0]).attempt_id)
        .unwrap()
        .unwrap();
    let warm_evidence = &evidence
        .iter()
        .find(|e| e.worker_id == warm.id)
        .unwrap()
        .costs;
    assert_eq!(
        warm_evidence.transfer.kind,
        belt::scheduler::measured::EvidenceKind::VerifiedReady
    );
    assert_eq!(warm_evidence.transfer.sample_count, Some(0));
    assert_eq!(warm_evidence.setup.ms, None);
    assert!(cold_link.gate.preferred().is_none());
    assert_eq!(warm.count(Op::Submit), 1);
    assert_eq!(cold.count(Op::Submit), 0);
    if frozen && !cold_attests {
        assert_eq!(warm.count(Op::Forecast), 1);
        assert_eq!(cold.count(Op::Forecast), 0);
    }
}

// ------------------------------------------- more live attempts than a page

/// The live attempts of a worker are walked a page at a time (64). With more
/// than that, every one is still followed, and one that ends while the walk
/// is under way neither hides another nor is settled twice.
#[tokio::test]
async fn a_worker_with_more_live_attempts_than_a_page_is_followed_completely() {
    const MANY: usize = 150;
    let mut f = fx();
    f.cfg.limits = Limits {
        max_active_task: MANY as u32,
        prefetch_per_worker: 0,
    };
    let a = f.worker("w-a", (MANY as u32, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, MANY).await;
    // A tick places what fits in its time: a loaded machine takes several.
    let mut placed = Vec::new();
    for _ in 0..MANY {
        placed.extend(c.tick().await.unwrap().placed);
        if placed.len() == MANY {
            break;
        }
    }
    assert_eq!(placed.len(), MANY);
    assert_eq!(a.holds().len(), MANY);

    // Each of them is seen running, the ones of the later pages too. A tick
    // that runs out of time leaves the rest for the next: tick until all are.
    for id in &placed {
        a.start(id);
    }
    let mut early = Vec::new();
    for _ in 0..MANY {
        early.extend(c.tick().await.unwrap().settled);
        if tasks
            .iter()
            .all(|t| only(&c, t).state == AttemptState::Active)
        {
            break;
        }
    }
    assert!(early.is_empty());
    for task in &tasks {
        assert_eq!(only(&c, task).state, AttemptState::Active);
    }

    // All end at once: each page read finds the earlier ones gone already.
    // Every one is settled exactly once, in whatever tick reaches it.
    for id in &placed {
        a.finish(id, Outcome::Succeeded);
    }
    let mut settled = Vec::new();
    for _ in 0..MANY {
        settled.extend(c.tick().await.unwrap().settled);
        if settled.len() >= MANY {
            break;
        }
    }
    assert_eq!(settled.len(), MANY, "settled twice or not at all");
    let (settled, placed): (std::collections::HashSet<_>, std::collections::HashSet<_>) =
        (settled.into_iter().collect(), placed.into_iter().collect());
    assert_eq!(settled, placed);
    assert!(c.tick().await.unwrap().settled.is_empty());
    for task in &tasks {
        assert_eq!(
            only(&c, task).termination.unwrap().outcome(),
            Outcome::Succeeded
        );
    }
}

// ------------------------------------------------- A56: a call never answered

/// A count that a test can wait for without a clock.
#[derive(Default)]
struct Count {
    n: std::sync::atomic::AtomicUsize,
    changed: tokio::sync::Notify,
}

impl Count {
    fn bump(&self) {
        self.n.fetch_add(1, Ordering::SeqCst);
        self.changed.notify_waiters();
    }

    fn get(&self) -> usize {
        self.n.load(Ordering::SeqCst)
    }

    async fn reaches(&self, at_least: usize) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.get() >= at_least {
                return;
            }
            changed.await;
        }
    }
}

/// A fake worker behind a link that can hold every request but `inspect`:
/// a held request reaches nobody and gets no answer until it is released,
/// and in a test of "never" it is never released.
struct Holding {
    worker: Arc<FakeWorker>,
    hold: AtomicBool,
    release: tokio::sync::Semaphore,
    /// Held requests so far.
    entered: Count,
    /// Held requests that have not returned yet, answered or dropped.
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
    /// Submits the worker answered.
    submits: Count,
}

struct InFlight(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Holding {
    fn new(worker: &Arc<FakeWorker>) -> Arc<Holding> {
        Arc::new(Holding {
            worker: Arc::clone(worker),
            hold: AtomicBool::new(false),
            release: tokio::sync::Semaphore::new(0),
            entered: Count::default(),
            in_flight: Arc::default(),
            submits: Count::default(),
        })
    }

    fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::SeqCst)
    }
}

impl WorkerLink for Holding {
    fn call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        Box::pin(async move {
            let op = op_of(&request);
            if op != Op::Inspect && self.hold.load(Ordering::SeqCst) {
                self.in_flight.fetch_add(1, Ordering::SeqCst);
                let _flight = InFlight(Arc::clone(&self.in_flight));
                self.entered.bump();
                self.release.acquire().await.unwrap().forget();
            }
            let answer = self.worker.call(request).await;
            if op == Op::Submit {
                self.submits.bump();
            }
            answer
        })
    }
}

type A56Worker = (Arc<FakeWorker>, Arc<Holding>);

/// Two workers each run one attempt, followed and renewed by the parent.
async fn a56_two_running(f: &Fx) -> (Arc<Coordinator>, A56Worker, A56Worker, AttemptId, AttemptId) {
    let stalled = f.worker("w-a", (2, 0));
    let healthy = f.worker("w-b", (2, 0));
    let (held, watched) = (Holding::new(&stalled), Holding::new(&healthy));
    let c = Arc::new(f.open(&[]));
    c.attach(stalled.id.clone(), held.clone()).await;
    c.attach(healthy.id.clone(), watched.clone()).await;
    let tasks = enqueue(&c, 2).await;
    c.tick().await.unwrap();
    let on: Vec<AttemptRecord> = tasks.iter().map(|t| only(&c, t)).collect();
    let on_a = on
        .iter()
        .find(|a| a.worker_id == stalled.id)
        .unwrap()
        .attempt_id
        .clone();
    let on_b = on
        .iter()
        .find(|a| a.worker_id == healthy.id)
        .unwrap()
        .attempt_id
        .clone();
    stalled.start(&on_a);
    healthy.start(&on_b);
    c.tick().await.unwrap();
    (c, (stalled, held), (healthy, watched), on_a, on_b)
}

fn record_of(c: &Coordinator, a: &AttemptId) -> AttemptRecord {
    c.store().get_attempt(a).unwrap().unwrap()
}

#[tokio::test(start_paused = true)]
async fn a56_a_db_only_request_and_the_other_worker_go_on_while_a_call_is_never_answered() {
    let mut f = fx();
    f.cfg.worker_budget_ms = 15_000;
    let (c, (stalled, held), (healthy, watched), on_a, on_b) = a56_two_running(&f).await;
    held.hold.store(true, Ordering::SeqCst);
    // The first look that gets no answer waits the budget out, as before.
    let report = c.tick().await.unwrap();
    assert_eq!(report.unknown, vec![on_a.clone()]);
    assert_eq!(held.in_flight(), 0, "the call was given up at the budget");

    let gets = stalled.received(Op::Get);
    let renewed = healthy.held(&on_b).unwrap().renewals;
    let submits = watched.submits.get();
    let more = enqueue(&c, 1).await;
    let begun = tokio::time::Instant::now();
    let ticking = tokio::spawn({
        let c = Arc::clone(&c);
        async move { c.tick().await }
    });
    // The next look at w-a is stuck in a call that is never answered.
    held.entered.reaches(2).await;
    // Meanwhile the other worker is renewed and placed on.
    watched.submits.reaches(submits + 1).await;
    assert_eq!(held.in_flight(), 1, "the call to w-a is still pending");
    assert!(
        begun.elapsed() < Duration::from_secs(2),
        "{:?}",
        begun.elapsed()
    );
    assert_eq!(healthy.held(&on_b).unwrap().renewals, renewed + 1);
    assert_eq!(only(&c, &more[0]).worker_id, healthy.id);
    // A request the parent answers from its own database does not wait
    // for that call.
    let gone = WorkerId::parse("w-gone").unwrap();
    tokio::time::timeout(Duration::from_secs(2), c.forget_worker(&gone, Some(true)))
        .await
        .expect("forget is answered while the call is pending")
        .unwrap()
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        c.admit_identity(&gone, &WorkerBootId::parse("boot-gone").unwrap()),
    )
    .await
    .expect("an identity is admitted while the call is pending")
    .unwrap();
    assert_eq!(held.in_flight(), 1, "the call to w-a is still pending");
    assert!(
        begun.elapsed() < Duration::from_secs(2),
        "{:?}",
        begun.elapsed()
    );

    // The tick gives the call up at the budget, and w-a keeps its attempt.
    let report = ticking.await.unwrap().unwrap();
    assert_eq!(report.unknown, vec![on_a.clone()]);
    assert_eq!(held.in_flight(), 0);
    assert!(begun.elapsed() >= Duration::from_millis(15_000));
    assert_eq!(record_of(&c, &on_a).observation, Observation::Unknown);
    assert_eq!(
        stalled.received(Op::Get),
        gets,
        "the held calls never reached it"
    );
}

#[tokio::test(start_paused = true)]
async fn a56_an_answer_that_comes_after_the_parent_gave_it_up_changes_nothing() {
    let mut f = fx();
    f.cfg.worker_budget_ms = 15_000;
    let (c, (stalled, held), _, on_a, _) = a56_two_running(&f).await;
    let renewals = stalled.held(&on_a).unwrap().renewals;
    let gets = stalled.received(Op::Get);

    // The connection is dropped while a call on it is pending: that does
    // not wait for the call.
    held.hold.store(true, Ordering::SeqCst);
    let ticking = tokio::spawn({
        let c = Arc::clone(&c);
        async move { c.tick().await }
    });
    held.entered.reaches(1).await;
    let link: Arc<dyn WorkerLink> = held.clone();
    let begun = tokio::time::Instant::now();
    let detached = tokio::time::timeout(Duration::from_secs(2), c.detach_link(&stalled.id, &link))
        .await
        .expect("detached while the call is pending")
        .unwrap();
    assert!(detached);
    assert!(begun.elapsed() < Duration::from_secs(2));
    assert_eq!(record_of(&c, &on_a).observation, Observation::Unknown);
    // The answer arrives now: the worker says the attempt runs. It is about
    // a connection that is gone, and changes nothing.
    held.release.add_permits(1);
    let report = ticking.await.unwrap().unwrap();
    assert!(!report.unknown.contains(&on_a));
    assert_eq!(
        stalled.received(Op::Get),
        gets + 1,
        "the late answer was given"
    );
    assert_eq!(record_of(&c, &on_a).observation, Observation::Unknown);
    assert_eq!(
        stalled.held(&on_a).unwrap().renewals,
        renewals,
        "no renewal"
    );

    // On the same connection, after the budget: the call is given up, and
    // what is released afterwards reaches nobody.
    c.attach(stalled.id.clone(), held.clone()).await;
    let report = c.tick().await.unwrap();
    assert_eq!(report.unknown, vec![on_a.clone()]);
    assert_eq!(held.in_flight(), 0);
    held.release.add_permits(1);
    tokio::task::yield_now().await;
    assert_eq!(stalled.received(Op::Get), gets + 1);
    assert_eq!(record_of(&c, &on_a).observation, Observation::Unknown);
    // It answers again: followed and renewed as before.
    held.hold.store(false, Ordering::SeqCst);
    held.release.forget_permits(1);
    let report = c.tick().await.unwrap();
    assert!(report.unknown.is_empty());
    assert_eq!(record_of(&c, &on_a).observation, Observation::Known);
    assert_eq!(stalled.held(&on_a).unwrap().renewals, renewals + 1);
}

/// A fake worker behind a link that holds the requests of the kinds in
/// `ops` until released; every other request goes straight through.
struct Gate {
    worker: Arc<FakeWorker>,
    ops: Mutex<Vec<Op>>,
    release: tokio::sync::Semaphore,
    /// Held requests so far.
    entered: Count,
}

impl Gate {
    fn new(worker: &Arc<FakeWorker>, ops: &[Op]) -> Arc<Gate> {
        Arc::new(Gate {
            worker: Arc::clone(worker),
            ops: Mutex::new(ops.to_vec()),
            release: tokio::sync::Semaphore::new(0),
            entered: Count::default(),
        })
    }

    fn hold(&self, ops: &[Op]) {
        *self.ops.lock().unwrap() = ops.to_vec();
    }
}

impl WorkerLink for Gate {
    fn call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        Box::pin(async move {
            let held = self.ops.lock().unwrap().contains(&op_of(&request));
            if held {
                self.entered.bump();
                self.release.acquire().await.unwrap().forget();
            }
            self.worker.call(request).await
        })
    }
}

#[tokio::test(start_paused = true)]
async fn a56_the_answer_of_a_connection_replaced_before_it_was_asked_changes_nothing() {
    let mut f = fx();
    f.cfg.worker_budget_ms = 15_000;
    let (c, (_, held), (healthy, watched), _, on_b) = a56_two_running(&f).await;
    // w-b went away: its attempt is unknown until it is followed again.
    c.detach(&healthy.id).await.unwrap();
    assert_eq!(record_of(&c, &on_b).observation, Observation::Unknown);
    let renewals = healthy.held(&on_b).unwrap().renewals;
    let gets = healthy.received(Op::Get);
    enqueue(&c, 1).await;

    // The tick looks at w-a only. While it does, w-ab and w-b are attached:
    // placing looks at them as newcomers, one after the other.
    held.hold.store(true, Ordering::SeqCst);
    let ticking = tokio::spawn({
        let c = Arc::clone(&c);
        async move { c.tick().await }
    });
    held.entered.reaches(1).await;
    let newcomer = f.worker("w-ab", (2, 0));
    let first = Gate::new(&newcomer, &[Op::Inspect]);
    c.attach(newcomer.id.clone(), first.clone()).await;
    c.attach(healthy.id.clone(), watched.clone()).await;
    held.hold.store(false, Ordering::SeqCst);
    held.release.add_permits(1);
    // While w-ab is asked, the connection of w-b is replaced by another:
    // the one the tick took for w-b is not attached any more when it is
    // asked.
    first.entered.reaches(1).await;
    c.detach(&healthy.id).await.unwrap();
    let replacement = Holding::new(&healthy);
    c.attach(healthy.id.clone(), replacement.clone()).await;
    first.hold(&[]);
    first.release.add_permits(1);
    ticking.await.unwrap().unwrap();
    // What the old connection said is not applied: the attempt is not
    // marked known, followed or renewed through it.
    assert_eq!(record_of(&c, &on_b).observation, Observation::Unknown);
    assert_eq!(
        healthy.received(Op::Get),
        gets,
        "not followed on the old link"
    );
    assert_eq!(healthy.held(&on_b).unwrap().renewals, renewals);

    // The next tick follows it on the connection attached now.
    c.tick().await.unwrap();
    assert_eq!(record_of(&c, &on_b).observation, Observation::Known);
    assert_eq!(healthy.held(&on_b).unwrap().renewals, renewals + 1);
}

#[tokio::test(start_paused = true)]
async fn a56_workers_that_stall_in_both_rounds_of_placing_keep_the_tick_within_twice_the_budget() {
    let mut f = fx();
    f.cfg.worker_budget_ms = 15_000;
    f.sched.forecast_wait_ms = 8_000;
    let budget = Duration::from_millis(f.cfg.worker_budget_ms);
    let late = f.worker("w-l", (2, 0));
    let prompt = f.worker("w-p", (2, 0));
    let (l, p) = (Gate::new(&late, &[Op::Inspect]), Gate::new(&prompt, &[]));
    let c = Arc::new(f.open(&[]));
    c.attach(late.id.clone(), l.clone()).await;
    // A look that gets no answer: w-l is not waited for by the next tick.
    c.tick().await.unwrap();
    c.attach(prompt.id.clone(), p.clone()).await;
    let task = enqueue(&c, 1).await;
    l.hold(&[Op::Inspect, Op::Submit]);
    p.hold(&[Op::Inspect, Op::Forecast]);

    let begun = tokio::time::Instant::now();
    let ticking = tokio::spawn({
        let c = Arc::clone(&c);
        async move { c.tick().await }
    });
    // w-p answers its look late in the budget, but in time.
    p.entered.reaches(1).await;
    l.entered.reaches(2).await;
    tokio::time::sleep(budget * 2 / 3).await;
    p.release.add_permits(1);
    // The first round of placing stalls on its forecast. Meanwhile w-l
    // answers, and the second round stalls on the submit to it.
    p.entered.reaches(2).await;
    l.release.add_permits(1);
    let report = ticking.await.unwrap().unwrap();
    assert_eq!(l.entered.get(), 3, "the submit to w-l was held");
    assert_eq!(report.placed, vec![only(&c, &task[0]).attempt_id]);
    assert!(
        begun.elapsed() <= budget * 2,
        "a tick takes twice the budget at most: {:?}",
        begun.elapsed()
    );
}

#[tokio::test]
async fn a57_a_parent_on_trial_adopts_and_renews_and_promises_nothing_more() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    let c = f.open(&[&a]);
    let run = RunId::generate();
    let tasks: Vec<TaskId> = (0..3).map(|_| TaskId::generate()).collect();
    let specs = tasks.iter().map(|t| (t.clone(), spec())).collect();
    c.enqueue(run.clone(), source(&c), specs).await.unwrap();
    c.tick().await.unwrap();
    let before: Vec<AttemptRecord> = tasks.iter().map(|t| only(&c, t)).collect();
    a.start(&before[0].attempt_id);
    a.start(&before[1].attempt_id);
    c.tick().await.unwrap();
    // Asked before the trial: the tombstone is durable and is sent later.
    c.request_retire(&before[1].attempt_id, "moved by an operator")
        .await
        .unwrap();
    drop(c);

    // The new version starts on trial.
    let marker = f.dir.path().join("upgrade-trial.json");
    std::fs::write(&marker, b"{}").unwrap();
    let c = f.open(&[&a]);
    c.set_trial_marker(marker.clone());
    assert!(c.in_trial());
    let renewals = a.count(Op::Renew);
    // A change asked during the trial is refused, "send again later", and
    // nothing of it is saved: a rollback would lose it.
    let overloaded = |e: CoordinatorError| {
        assert!(
            matches!(e, CoordinatorError::Storage(StorageError::Overloaded(_))),
            "{e:?}"
        )
    };
    let recorded: Vec<AttemptRecord> = tasks.iter().map(|t| only(&c, t)).collect();
    overloaded(
        c.request_retire(&before[2].attempt_id, "moved during the trial")
            .await
            .unwrap_err(),
    );
    overloaded(c.cancel_task(&tasks[2]).await.unwrap_err());
    overloaded(c.cancel_run(run.clone()).await.unwrap_err());
    let unchanged: Vec<AttemptRecord> = tasks.iter().map(|t| only(&c, t)).collect();
    assert_eq!(unchanged, recorded, "no attempt row changed");
    a.finish(&before[0].attempt_id, Outcome::Succeeded);
    let more = vec![(TaskId::generate(), spec())];
    assert!(c
        .enqueue(RunId::generate(), source(&c), more)
        .await
        .is_err());
    let report = c.tick().await.unwrap();
    assert!(report.placed.is_empty() && report.settled.is_empty());
    assert_eq!(a.count(Op::Submit), 3, "nothing placed or sent again");
    assert_eq!(a.count(Op::Retire), 0, "no retire is sent");
    assert!(a.count(Op::Renew) > renewals, "leases are renewed");
    // The renewal is proven to the upgrade, by an attempt that was adopted.
    let proof = belt::worker::control::trial_proof(f.dir.path()).unwrap();
    assert!(
        before
            .iter()
            .any(|b| proof.renewed.contains(&b.attempt_id.to_string())),
        "{proof:?}"
    );
    // The attempt that finished has no lease left, and a worker said so.
    assert!(
        proof.unrenewed.contains(&before[0].attempt_id.to_string()),
        "{proof:?}"
    );
    // The attempts are adopted by the new epoch, not placed again.
    let lease = a.held(&before[2].attempt_id).unwrap().lease.unwrap();
    assert_eq!(lease.coordinator_epoch, CoordinatorEpoch(2));
    for (t, was) in tasks.iter().zip(&before) {
        assert_eq!(only(&c, t).attempt_id, was.attempt_id);
    }

    // After the commit the result is taken and the retire is sent.
    std::fs::remove_file(&marker).unwrap();
    let report = c.tick().await.unwrap();
    assert_eq!(report.settled, vec![before[0].attempt_id.clone()]);
    assert_eq!(a.count(Op::Retire), 1);
}

/// Stays silent on a frozen-toolchain question until `answer` is set, then
/// answers with the bundle asked; counts the questions.
struct LateAttestor {
    worker: Arc<FakeWorker>,
    answer: Arc<AtomicBool>,
    asked: Arc<std::sync::atomic::AtomicUsize>,
}
impl WorkerLink for LateAttestor {
    fn call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        self.worker.call(request)
    }
    fn read_only_call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        Box::pin(async move {
            match request {
                Request::ResolveToolchains(r) => {
                    self.asked.fetch_add(1, Ordering::SeqCst);
                    if !self.answer.load(Ordering::SeqCst) {
                        std::future::pending::<()>().await;
                    }
                    Ok(Response::ResolveToolchains(ResolveToolchainsResponse {
                        schema_version: SchemaVersion::CURRENT,
                        bundle: r.bundle,
                    }))
                }
                other => self.worker.call(other).await,
            }
        })
    }
}

/// run5: a worker that does not answer the frozen-toolchain question within
/// the wait is "not answered in time", never "unavailable", and is asked
/// again on the next tick: once it answers, the task is placed on it.
#[tokio::test]
async fn a_silent_toolchain_answer_is_no_answer_and_is_asked_again() {
    use belt::toolchain::{contract::FrozenBundle, versions::*};
    let mut f = fx();
    f.sched.forecast_wait_ms = 50;
    let worker = f.worker("w-a", (4, 0));
    let c = f.open(&[]);
    let answer = Arc::new(AtomicBool::new(false));
    let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    c.attach(
        worker.id.clone(),
        Arc::new(LateAttestor {
            worker: worker.clone(),
            answer: answer.clone(),
            asked: asked.clone(),
        }),
    )
    .await;
    let mut task_spec = spec();
    let scope = Scope::project("");
    task_spec.toolchains = Some(
        FrozenBundle::seal_exact(
            FrozenToolchains::freeze(
                task_spec.manifest_digest.clone(),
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
                &BTreeMap::new(),
                MatchPolicy::Exact,
            )
            .unwrap(),
        )
        .unwrap(),
    );
    let task = TaskId::generate();
    c.enqueue(
        RunId::generate(),
        source(&c),
        vec![(task.clone(), task_spec)],
    )
    .await
    .unwrap();
    assert!(c.tick().await.unwrap().placed.is_empty());
    let waiting = c
        .store()
        .events_after(0, 100)
        .unwrap()
        .into_iter()
        .find(|e| e.kind == "task_waiting")
        .unwrap();
    let excluded = &waiting.payload["decision"]["excluded"][0];
    assert_eq!(excluded["why"], "capability_mismatch");
    assert_eq!(
        excluded["unmet"],
        serde_json::json!(["toolchain node=20.0.0 not answered in time"])
    );
    assert!(c.tick().await.unwrap().placed.is_empty());
    assert_eq!(
        asked.load(Ordering::SeqCst),
        2,
        "the silent worker is asked again"
    );
    answer.store(true, Ordering::SeqCst);
    c.tick().await.unwrap();
    assert_eq!(only(&c, &task).worker_id, worker.id);
}

/// A toolchain attestor whose forecasts are refused or never answered.
struct HolderOut {
    inner: ToolchainAttestor,
    silent: bool,
}
impl WorkerLink for HolderOut {
    fn call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        Box::pin(async move {
            match request {
                Request::Forecast(_) if self.silent => std::future::pending().await,
                Request::Forecast(_) => Err(LinkError::Remote(ApiError::new(
                    ErrorCode::Internal,
                    "no forecast",
                ))),
                other => self.inner.call(other).await,
            }
        })
    }
    fn read_only_call(
        &self,
        request: Request,
    ) -> Pin<Box<dyn Future<Output = Result<Response, LinkError>> + Send + '_>> {
        self.inner.read_only_call(request)
    }
}

/// I-b (spec 22.1): a job whose setup step installs `cargo-x` and that
/// sets up rust goes to a worker with `cargo-x` on its PATH while one is a
/// candidate; with none, or when the holder refuses or does not answer its
/// forecast, a worker that installs cargo tools takes it.
#[tokio::test]
async fn a_worker_with_the_setup_tool_is_preferred_to_one_that_installs_it() {
    use belt::toolchain::{capability::*, contract::FrozenBundle, versions::*};
    let caps = |path_tools: &[&str], installs: bool| {
        let mut features: std::collections::BTreeSet<String> =
            [FEATURE.into(), SETUP_TOOLS_FEATURE.into()].into();
        if installs {
            features.insert(SETUP_INSTALL_FEATURE.into());
        }
        WorkerCapabilities {
            schema_version: 1,
            os: "linux".into(),
            arch: "x86_64".into(),
            profile: "default".into(),
            profile_digest: Digest::of_bytes(b"definition"),
            execution_uid: 1,
            protocol_versions: vec![1],
            profile_fingerprint: Digest::of_bytes(b"p"),
            tools: BTreeMap::new(),
            features,
            rustup: Vec::new(),
            installs: Vec::new(),
            path_tools: path_tools.iter().map(|t| t.to_string()).collect(),
            disk_free_bytes: None,
            resource_budget: None,
            cpu_cores: None,
            memory_bytes: None,
        }
    };
    let job = |manifest: &Digest| {
        let mut task_spec = spec();
        let scope = Scope::project("");
        task_spec.requirements = ExecutionRequirements {
            profile: None,
            requires: vec![Requirement::Setup("cargo-x".into())],
        };
        task_spec.toolchains = Some(
            FrozenBundle::seal_exact(
                FrozenToolchains::freeze(
                    manifest.clone(),
                    Digest::of_bytes(b"parent"),
                    scope.clone(),
                    &[Declaration {
                        tool: ToolId::parse("rust").unwrap(),
                        constraint: Constraint::parse("1.92.0").unwrap(),
                        scope,
                        location: Location {
                            path: "rust-toolchain".into(),
                            first_line: 1,
                            last_line: 1,
                        },
                    }],
                    &[],
                    &BTreeMap::new(),
                    MatchPolicy::Exact,
                )
                .unwrap(),
            )
            .unwrap(),
        );
        task_spec
    };
    // (holder attached, holder's forecast: None = answers, Some(silent))
    for (with_holder, holder_out) in [
        (true, None),
        (false, None),
        (true, Some(false)),
        (true, Some(true)),
    ] {
        let f = fx();
        let installer = f.worker("a-installer", (1, 1));
        installer.set(|s| s.capabilities = Some(caps(&[], true)));
        let plain = f.worker("b-plain", (1, 1));
        plain.set(|s| s.capabilities = Some(caps(&[], false)));
        let holder = f.worker("c-holder", (1, 1));
        holder.set(|s| s.capabilities = Some(caps(&["cargo-x"], false)));
        let mut workers = vec![&installer, &plain];
        if with_holder {
            workers.push(&holder);
        }
        let c = f.open(&workers);
        for w in workers {
            let inner = ToolchainAttestor {
                worker: w.clone(),
                stall_resolution: false,
            };
            let link: Arc<dyn WorkerLink> = match holder_out {
                Some(silent) if w.id == holder.id => Arc::new(HolderOut { inner, silent }),
                _ => Arc::new(inner),
            };
            c.attach(w.id.clone(), link).await;
        }
        let task_spec = job(&spec().manifest_digest);
        let task = TaskId::generate();
        c.enqueue(
            RunId::generate(),
            source(&c),
            vec![(task.clone(), task_spec)],
        )
        .await
        .unwrap();
        c.tick().await.unwrap();
        let case = format!("{with_holder} {holder_out:?}");
        let expected = if with_holder && holder_out.is_none() {
            &holder.id
        } else {
            &installer.id
        };
        assert_eq!(&only(&c, &task).worker_id, expected, "{case}");
        // A worker without cargo installs is never asked.
        assert_eq!(plain.received(Op::Forecast), 0, "{case}");
        if with_holder && holder_out.is_none() {
            assert_eq!(installer.received(Op::Forecast), 0);
        }
    }
}

/// A task with frozen toolchains waits on a busy worker while another one
/// is idle: it is taken off only for an idle worker that says it provides
/// the toolchains (work-stealing asks it as a placement would).
async fn steal_with_toolchains(
    idle_provides: bool,
) -> (Coordinator, belt::coordinator::TickReport, usize) {
    use belt::toolchain::{contract::FrozenBundle, versions::*};
    let f = fx();
    let a = f.worker("w-a", (1, 1));
    let b = f.worker("w-b", (1, 1));
    let c = f.open(&[&a, &b]);
    c.set_steal_wait_for_test(0);
    c.attach(
        a.id.clone(),
        Arc::new(ToolchainAttestor {
            worker: a.clone(),
            stall_resolution: false,
        }),
    )
    .await;
    let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let idle: Arc<dyn WorkerLink> = if idle_provides {
        Arc::new(ToolchainAttestor {
            worker: b.clone(),
            stall_resolution: false,
        })
    } else {
        Arc::new(RefusingAttestor {
            worker: b.clone(),
            asked: asked.clone(),
            error: None,
        })
    };
    c.attach(b.id.clone(), idle).await;
    b.set(|s| s.offline = true);
    let mut task_spec = spec();
    let scope = Scope::project("");
    task_spec.toolchains = Some(
        FrozenBundle::seal_exact(
            FrozenToolchains::freeze(
                task_spec.manifest_digest.clone(),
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
                &BTreeMap::new(),
                MatchPolicy::Exact,
            )
            .unwrap(),
        )
        .unwrap(),
    );
    let tasks = [TaskId::generate(), TaskId::generate()];
    c.enqueue(
        RunId::generate(),
        source(&c),
        tasks
            .iter()
            .map(|t| (t.clone(), task_spec.clone()))
            .collect(),
    )
    .await
    .unwrap();
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    assert_eq!(only(&c, &tasks[1]).worker_id, a.id);
    a.start(&first.attempt_id);
    b.set(|s| s.offline = false);
    let report = c.tick().await.unwrap();
    (c, report, asked.load(Ordering::SeqCst))
}

#[tokio::test]
async fn a_task_with_frozen_toolchains_is_taken_off_only_for_a_worker_that_provides_them() {
    let (_c, report, _) = steal_with_toolchains(true).await;
    assert_eq!(report.stolen.len(), 1);
    let (c, report, asked) = steal_with_toolchains(false).await;
    assert!(report.stolen.is_empty(), "{report:?}");
    assert!(asked >= 1, "the idle worker was asked");
    // Asked once a tick, not once a candidate or a pass.
    let again = c.tick().await.unwrap();
    assert!(again.stolen.is_empty());
}
