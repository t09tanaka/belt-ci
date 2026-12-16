//! The scheduler inside the coordinator, against several in-memory workers
//! on one machine: A01 (nobody names a host, and the work spreads), A02 (a
//! worker that joins takes the backlog), A03 (a busy worker against a cold
//! one, with the reason), A04 (submits from several sides, one decision at
//! a time, un-acknowledged demand counted), and what the forecast and the
//! coordinator left to the scheduler: two `fallback` answers, the age of a
//! forecast, a worker that keeps refusing a task, a worker without a number.
//!
//! No process is started here.

use crate::coordinator::{
    attempts, enqueue, fx, gated_worker, only, queued, ready_input, FakeWorker, Fx, Lost, Op, Says,
};
use belt::coordinator::{Coordinator, CoordinatorError, WorkerLink};
use belt::error::{ApiError, BlockedReason, ErrorCode};
use belt::ids::*;
use belt::scheduler::decide::{
    Costs, Decision, Exclusion, Label, Rule, Unusable, Why, COLLECTION, SETUP, TRANSFER,
};
use belt::scheduler::{
    decision_seq_of, reason_of, CostModel, Scheduler, SchedulerConfig, UnknownCosts,
    EVENT_TASK_WAITING, EVENT_WORKER_EXCLUDED, REASON_WORKER_CANNOT_RUN,
};
use belt::state::Outcome;
use belt::storage::QueuedTask;
use belt::wire::{RuntimeSource, Uncertainty};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

fn reason(c: &Coordinator, attempt: &AttemptId) -> Decision {
    reason_of(c.store(), attempt)
        .unwrap()
        .expect("the decision is recorded with the placement")
}

fn compared(d: &Decision) -> Vec<&str> {
    d.compared.iter().map(|c| c.worker_id.as_str()).collect()
}

fn excluded(d: &Decision) -> Vec<(&str, Exclusion)> {
    let all = d.excluded.iter();
    all.map(|e| (e.worker_id.as_str(), e.why)).collect()
}

fn worker_of(c: &Coordinator, task: &TaskId) -> String {
    only(c, task).worker_id.to_string()
}

/// The last attempt of a task.
fn last(c: &Coordinator, task: &TaskId) -> belt::storage::AttemptRecord {
    attempts(c, task).pop().unwrap()
}

fn events(c: &Coordinator, kind: &str) -> Vec<serde_json::Value> {
    let all = c.store().events_after(0, 10_000).unwrap();
    let of_kind = all.into_iter().filter(|e| e.kind == kind);
    of_kind.map(|e| e.payload).collect()
}

/// Estimates per worker, fixed by the test.
#[derive(Default)]
struct Fixed(Mutex<BTreeMap<String, Costs>>);

impl Fixed {
    fn set(&self, worker: &str, costs: Costs) {
        self.0.lock().unwrap().insert(worker.to_string(), costs);
    }
}

impl CostModel for Fixed {
    fn costs(&self, worker_id: &WorkerId, _task: &QueuedTask) -> Costs {
        let all = self.0.lock().unwrap();
        all.get(worker_id.as_str()).copied().unwrap_or_default()
    }
}

// ------------------------------------------------------------------- A01

#[tokio::test]
async fn a01_tasks_given_to_no_host_run_on_the_parent_and_on_both_children() {
    let f = fx();
    // Each of them alone could hold all three tasks.
    let parent = f.worker("local", (2, 1));
    let child_a = f.worker("w-a", (2, 1));
    let child_b = f.worker("w-b", (2, 1));
    let c = f.open(&[&parent, &child_a, &child_b]);
    let tasks = enqueue(&c, 3).await;
    let report = c.tick().await.unwrap();
    assert_eq!(report.placed.len(), 3);
    let on: Vec<String> = tasks.iter().map(|t| worker_of(&c, t)).collect();
    assert_eq!(on, ["local", "w-a", "w-b"], "one each, the free one next");
    for (worker, task) in [&parent, &child_a, &child_b].iter().zip(&tasks) {
        let a = only(&c, task);
        worker.start(&a.attempt_id);
        worker.finish(&a.attempt_id, Outcome::Succeeded);
        assert_eq!(f.cluster.starts_of(task), vec![worker.id.to_string()]);
    }
    c.tick().await.unwrap();
    for task in &tasks {
        let a = only(&c, task);
        assert_eq!(a.termination.unwrap().outcome(), Outcome::Succeeded);
    }
    // Why each went where it went is on record.
    let first = reason(&c, &only(&c, &tasks[0]).attempt_id);
    assert_eq!(first.why, Why::TieBreak(Rule::WorkerId));
    assert_eq!(compared(&first), ["local", "w-a", "w-b"]);
    let second = reason(&c, &only(&c, &tasks[1]).attempt_id);
    // The parent holds one now: the other two are about the same. The
    // parent's own runs beside the one it holds (half of its two slots).
    assert_eq!(compared(&second), ["w-a", "w-b", "local"]);
    assert_eq!(second.compared[2].compare_ms, Some(25_000));
    assert_eq!(second.compared[2].contention_ms, 5_000);
    let third = reason(&c, &only(&c, &tasks[2]).attempt_id);
    assert_eq!(third.why, Why::Earliest);
    assert_eq!(third.compared[0].compare_ms, Some(10_000));
}

#[tokio::test]
async fn the_same_facts_give_the_same_placements() {
    let mut runs = Vec::new();
    for _ in 0..2 {
        let f = fx();
        let workers = [
            f.worker("w-c", (2, 1)),
            f.worker("w-a", (2, 1)),
            f.worker("w-b", (1, 0)),
        ];
        let c = f.open(&[&workers[0], &workers[1], &workers[2]]);
        let tasks = enqueue(&c, 8).await;
        c.tick().await.unwrap();
        let on: Vec<Option<String>> = tasks
            .iter()
            .map(|t| attempts(&c, t).pop().map(|a| a.worker_id.to_string()))
            .collect();
        runs.push(on);
    }
    assert_eq!(runs[0], runs[1]);
    let w = |name: &str| Some(name.to_string());
    assert_eq!(
        runs[0],
        [
            w("w-a"),
            w("w-b"),
            w("w-c"),
            w("w-a"),
            w("w-c"),
            w("w-a"),
            w("w-c"),
            None
        ]
    );
}

#[tokio::test]
async fn a_preferred_worker_is_taken_while_the_others_are_not_faster_by_the_correction() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    let b = f.worker("w-b", (2, 1));
    let c = f.open(&[&a, &b]);
    c.scheduler().set_priority(&b.id, 1);
    let tasks = enqueue(&c, 3).await;
    c.tick().await.unwrap();
    // 10 s, 25 s and 40 s on w-b (the queue, and running beside what it
    // holds in its two slots) against 10 s + 60 s on w-a.
    for t in &tasks {
        assert_eq!(worker_of(&c, t), "w-b");
    }
    let d = reason(&c, &only(&c, &tasks[2]).attempt_id);
    assert_eq!(compared(&d), ["w-b", "w-a"]);
    assert_eq!(
        (d.compared[0].penalty_ms, d.compared[0].compare_ms),
        (0, Some(40_000))
    );
    assert_eq!(d.compared[1].penalty_ms, 60_000);
    assert_eq!(d.compared[1].predicted_ms, Some(10_000));
    assert_eq!(d.compared[1].compare_ms, Some(70_000));
}

// ------------------------------------------------------------------- A02

#[tokio::test]
async fn a02_a_worker_that_joins_takes_the_backlog_the_parent_kept() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 3).await;
    c.tick().await.unwrap();
    c.tick().await.unwrap();
    assert_eq!(worker_of(&c, &tasks[0]), "w-a");
    assert_eq!(
        queued(&c),
        tasks[1..].to_vec(),
        "the rest stays with the parent"
    );
    // Why the next one waits can be shown, and is recorded once.
    let waits = c.scheduler().waiting_reason(&tasks[1]).unwrap();
    assert_eq!(waits.why, Why::NoCandidate);
    assert_eq!(excluded(&waits), [("w-a", Exclusion::Full)]);
    let recorded = events(&c, EVENT_TASK_WAITING);
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0]["task"], tasks[1].to_string());
    assert_eq!(recorded[0]["decision"]["why"]["kind"], "no_candidate");

    let b = f.worker("w-b", (1, 1));
    c.attach(b.id.clone(), Arc::clone(&b) as Arc<dyn WorkerLink>)
        .await;
    let report = c.tick().await.unwrap();
    assert_eq!(report.placed.len(), 2);
    assert!(queued(&c).is_empty());
    for t in &tasks[1..] {
        assert_eq!(worker_of(&c, t), "w-b");
        let d = reason(&c, &only(&c, t).attempt_id);
        assert_eq!(compared(&d), ["w-b"]);
        assert_eq!(d.why, Why::OnlyCandidate);
        assert_eq!(excluded(&d), [("w-a", Exclusion::Full)]);
    }
    assert_eq!(b.holds().len(), 2);
    assert_eq!(c.scheduler().waiting_reason(&tasks[1]), None);
}

/// Attaches a worker in the middle of a tick: when the first decision asks
/// for its estimates.
struct JoinsMidway {
    coordinator: OnceLock<Arc<Coordinator>>,
    late: Arc<FakeWorker>,
    joined: Mutex<bool>,
}

impl CostModel for JoinsMidway {
    fn costs(&self, _worker_id: &WorkerId, _task: &QueuedTask) -> Costs {
        let mut joined = self.joined.lock().unwrap();
        if !*joined {
            *joined = true;
            let c = self.coordinator.get().unwrap();
            c.try_attach(
                self.late.id.clone(),
                Arc::clone(&self.late) as Arc<dyn WorkerLink>,
            )
            .unwrap();
        }
        Costs::default()
    }
}

#[tokio::test]
async fn a02_a_worker_that_joins_during_a_tick_is_counted_in_from_the_next_decision() {
    let mut f = fx();
    let a = f.worker("w-b", (1, 0));
    let late = f.worker("w-a", (1, 0));
    let model = Arc::new(JoinsMidway {
        coordinator: OnceLock::new(),
        late: Arc::clone(&late),
        joined: Mutex::new(false),
    });
    f.costs = Arc::clone(&model) as Arc<dyn CostModel>;
    let c = Arc::new(f.open(&[&a]));
    assert!(model.coordinator.set(Arc::clone(&c)).is_ok());
    let tasks = enqueue(&c, 2).await;
    let report = c.tick().await.unwrap();
    assert_eq!(report.placed.len(), 2, "both in the one tick");
    // The first decision did not know it yet.
    let first = reason(&c, &only(&c, &tasks[0]).attempt_id);
    assert_eq!((compared(&first), excluded(&first)), (vec!["w-b"], vec![]));
    assert_eq!(worker_of(&c, &tasks[1]), "w-a");
    let second = reason(&c, &only(&c, &tasks[1]).attempt_id);
    assert_eq!(compared(&second), ["w-a"]);
    assert_eq!(excluded(&second), [("w-b", Exclusion::Full)]);
}

// ------------------------------------------------------------------- A03

/// A worker that runs two tasks (20 s of queue) and has everything
/// prepared, and an idle one that must be set up first.
async fn busy_and_cold_queued(
    cold_setup_ms: u64,
) -> (Fx, Coordinator, Arc<FakeWorker>, Arc<FakeWorker>, TaskId) {
    let mut f = fx();
    let model = Arc::new(Fixed::default());
    model.set(
        "w-busy",
        Costs {
            ms: [Some(1000), Some(0), Some(1000)],
            cache_warm: Some(true),
            transfer_bytes: Some(1 << 10),
            affinity: true,
            ..Costs::default()
        },
    );
    model.set(
        "w-cold",
        Costs {
            ms: [Some(5000), Some(cold_setup_ms), Some(1000)],
            cache_warm: Some(false),
            transfer_bytes: Some(1 << 30),
            ..Costs::default()
        },
    );
    f.costs = model as Arc<dyn CostModel>;
    let busy = f.worker("w-busy", (2, 1));
    let cold = f.worker("w-cold", (2, 1));
    let c = f.open(&[&busy]);
    for t in enqueue(&c, 2).await {
        c.tick().await.unwrap();
        busy.start(&only(&c, &t).attempt_id);
    }
    c.tick().await.unwrap();
    c.attach(cold.id.clone(), Arc::clone(&cold) as Arc<dyn WorkerLink>)
        .await;
    let task = enqueue(&c, 1).await.remove(0);
    (f, c, busy, cold, task)
}

async fn busy_and_cold(cold_setup_ms: u64) -> (Fx, Coordinator, Arc<FakeWorker>, Decision) {
    let (f, c, _busy, cold, task) = busy_and_cold_queued(cold_setup_ms).await;
    c.tick().await.unwrap();
    let d = reason(&c, &only(&c, &task).attempt_id);
    (f, c, cold, d)
}

/// Everything a preview could have moved: the queue, the attempts, the
/// reason a task waits for, the events, and what each worker holds and was
/// told to do.
#[derive(Debug, PartialEq)]
struct Demand {
    queued: Vec<TaskId>,
    attempts: usize,
    waiting: Option<Decision>,
    events: usize,
    workers: Vec<(Vec<AttemptId>, [usize; 4])>,
}

fn demand(c: &Coordinator, task: &TaskId, workers: &[&Arc<FakeWorker>]) -> Demand {
    let told = |w: &&Arc<FakeWorker>| {
        let received = [Op::Submit, Op::Cancel, Op::Retire, Op::Renew].map(|op| w.received(op));
        (w.holds(), received)
    };
    Demand {
        queued: queued(c),
        attempts: attempts(c, task).len(),
        waiting: c.scheduler().waiting_reason(task),
        events: c.store().events_after(0, 10_000).unwrap().len(),
        workers: workers.iter().map(told).collect(),
    }
}

/// `estimate --task` and the placement that follows are the same judgement
/// of the same facts: the worker, the rule, the order and every compared
/// figure. The preview itself leaves the queue, the attempts and what the
/// workers hold as they were, however often it is asked.
#[tokio::test]
async fn a_preview_names_the_worker_the_placement_then_takes_and_moves_nothing() {
    for (cold_setup_ms, winner) in [(45_000, "w-busy"), (5000, "w-cold")] {
        let (_f, c, busy, cold, task) = busy_and_cold_queued(cold_setup_ms).await;
        let before = demand(&c, &task, &[&busy, &cold]);
        assert_eq!((&before.queued, before.attempts), (&vec![task.clone()], 0));
        let mut previews = Vec::new();
        for _ in 0..100 {
            let preview = c.estimate_task(task.clone()).await.unwrap();
            assert!(preview.online && preview.conditional);
            previews.push(preview.decision.expect("an online preview decides"));
        }
        assert_eq!(demand(&c, &task, &[&busy, &cold]), before);
        c.tick().await.unwrap();
        let placed = reason(&c, &only(&c, &task).attempt_id);
        assert_eq!(placed.winner.as_ref().unwrap().as_str(), winner);
        assert_eq!(worker_of(&c, &task), winner);
        for preview in previews {
            assert_eq!(preview, placed);
        }
    }
}

fn with_cores(cores: u32) -> belt::toolchain::capability::WorkerCapabilities {
    belt::toolchain::capability::WorkerCapabilities {
        schema_version: 1,
        os: "linux".into(),
        arch: "x86_64".into(),
        profile: "plain".into(),
        profile_digest: Digest::of_bytes(b"definition"),
        execution_uid: 1,
        protocol_versions: vec![1],
        profile_fingerprint: Digest::of_bytes(b"p"),
        tools: BTreeMap::new(),
        features: BTreeSet::new(),
        rustup: Vec::new(),
        installs: Vec::new(),
        path_tools: Vec::new(),
        disk_free_bytes: None,
        resource_budget: None,
        cpu_cores: Some(cores),
        memory_bytes: None,
    }
}

/// Workers that never ran the task are given the runtime a 12-core worker
/// measured, scaled by the cores each reported at `inspect`. Given the same
/// 10 s, the 8-core `w-a` tied with the others and won on its id; now it is
/// given 15 s. The preview and the placement read the same cores.
#[tokio::test]
async fn a_worker_that_never_ran_the_task_is_given_the_measured_runtime_scaled_by_its_cores() {
    let f = fx();
    let mini = f.worker("w-a", (2, 1));
    let measured = f.worker("w-b", (2, 1));
    let new = f.worker("w-c", (2, 1));
    for (w, cores) in [(&mini, 8), (&measured, 12), (&new, 12)] {
        w.set(|s| s.capabilities = Some(with_cores(cores)));
    }
    for w in [&mini, &new] {
        w.set(|s| s.forecasting.says = Says::Number(RuntimeSource::Fallback));
    }
    let c = f.open(&[&mini, &measured, &new]);
    let task = enqueue(&c, 1).await.remove(0);
    let preview = c.estimate_task(task.clone()).await.unwrap();
    let preview = preview.decision.expect("an online preview decides");
    c.tick().await.unwrap();
    let placed = reason(&c, &only(&c, &task).attempt_id);
    assert_eq!(preview, placed);
    assert_eq!(worker_of(&c, &task), "w-b");
    let at = |name: &str| {
        placed
            .compared
            .iter()
            .find(|w| w.worker_id.as_str() == name)
            .unwrap()
    };
    let given = |name: &str| (at(name).baseline_ms, at(name).baseline_cores);
    assert_eq!(given("w-a"), (Some(15_000), Some(8)));
    assert_eq!(given("w-c"), (Some(10_000), Some(12)));
    assert_eq!(given("w-b"), (None, None));
    assert_eq!(at("w-a").predicted_ms, Some(15_000));
    assert!(!at("w-a").tied);
}

#[tokio::test]
async fn a03_a_busy_worker_beats_a_cold_one_and_the_reason_shows_queue_setup_and_transfer() {
    let (_f, _c, cold, d) = busy_and_cold(45_000).await;
    assert_eq!(d.winner.as_ref().unwrap().as_str(), "w-busy");
    assert_eq!(d.why, Why::Earliest);
    assert_eq!(compared(&d), ["w-busy", "w-cold"]);
    let (busy, slow) = (&d.compared[0], &d.compared[1]);
    // Busy: ready after 1 s of transfer, which the 20 s of queue overlap;
    // then 10 s of run, 10 s more beside the two tasks it holds in its two
    // slots, and 1 s of collection.
    assert_eq!(busy.costs.ms[TRANSFER], Some(1000));
    assert_eq!(busy.costs.ms[SETUP], Some(0));
    assert_eq!(busy.costs.ms[COLLECTION], Some(1000));
    assert_eq!(busy.outlook.ready_ms, Some(1000));
    assert_eq!(busy.outlook.wait_ms, Some(19_000));
    assert_eq!(busy.outlook.execution_ms, Some(10_000));
    assert_eq!(busy.outlook.finish_ms, Some(30_000));
    assert_eq!(busy.contention_ms, 10_000);
    assert_eq!(busy.predicted_ms, Some(41_000));
    assert_eq!((busy.load, busy.costs.cache_warm), (2, Some(true)));
    assert_eq!(busy.label, Label::Measured);
    // Cold: nothing queued, but 5 s of transfer and 45 s of setup first.
    assert_eq!(slow.costs.ms, [Some(5000), Some(45_000), Some(1000)]);
    assert_eq!(slow.outlook.ready_ms, Some(50_000));
    assert_eq!(slow.outlook.wait_ms, Some(0));
    assert_eq!(slow.predicted_ms, Some(61_000));
    assert_eq!((slow.load, slow.costs.cache_warm), (0, Some(false)));
    assert_eq!(slow.costs.transfer_bytes, Some(1 << 30));
    assert_eq!(
        d.summary(),
        "w-busy: earliest predicted completion; compared: [w-busy=41000ms measured \
         (+10000ms beside 2 of 2 slots), w-cold=61000ms measured]; excluded: []"
    );
    // The worker was asked with the time before the task is ready there.
    let asked = cold.state.lock().unwrap().asked.last().cloned().unwrap();
    assert_eq!(asked.workload.nodes[0].external_delay_ms, Some(50_000));
    assert!(asked.pending.is_empty());
}

#[tokio::test]
async fn a03_a_cold_worker_that_is_set_up_quickly_beats_the_queue() {
    let (_f, _c, _cold, d) = busy_and_cold(5000).await;
    assert_eq!(compared(&d), ["w-cold", "w-busy"]);
    assert_eq!(d.compared[0].predicted_ms, Some(21_000));
    assert_eq!(d.compared[1].predicted_ms, Some(41_000));
    assert_eq!(d.why, Why::Earliest);
}

/// With input gates, the preview of a queued task follows the input of its
/// run as the placement does: no decision while no worker holds the source,
/// only the workers that hold it are asked, and a worker that refused the
/// input is left out by name.
#[tokio::test]
async fn a_preview_of_a_queued_task_follows_the_input_of_its_run_as_the_placement_does() {
    for refuses in [false, true] {
        let f = fx();
        let (a, b) = (f.worker("w-a", (2, 1)), f.worker("w-b", (2, 1)));
        let c = f.open(&[]);
        let (gate_a, gate_b) = (gated_worker(&a), gated_worker(&b));
        c.attach(a.id.clone(), gate_a.clone()).await;
        c.attach(b.id.clone(), gate_b.clone()).await;
        let task = enqueue(&c, 1).await.remove(0);
        let input = c.store().queued_tasks(1).unwrap().remove(0);

        // Nobody holds the source: a tick decides nothing, and so does the preview.
        let before = demand(&c, &task, &[&a, &b]);
        let preview = c.estimate_task(task.clone()).await.unwrap();
        assert!(preview.online && preview.conditional);
        assert_eq!(preview.decision, None);
        let waits = |note: &String| note.starts_with("no decision yet");
        assert!(preview.assumptions.iter().any(waits), "{}", preview.human());
        assert_eq!(demand(&c, &task, &[&a, &b]), before);
        assert!(c.tick().await.unwrap().placed.is_empty());
        assert_eq!(c.scheduler().waiting_reason(&task), None);

        // The source is ready on `w-b` only; `w-a` (the lower id, which
        // would win a tie) does not hold it, or refused it.
        if refuses {
            let generation = gate_a.gate.generation();
            assert!(gate_a
                .gate
                .refuse_input(generation, &input.run_id, "no room for the plan"));
        }
        gate_b
            .gate
            .publish(gate_b.gate.generation(), ready_input(&input));
        let before = demand(&c, &task, &[&a, &b]);
        let mut previews = Vec::new();
        for _ in 0..10 {
            previews.push(c.estimate_task(task.clone()).await.unwrap());
        }
        assert_eq!(demand(&c, &task, &[&a, &b]), before);
        c.tick().await.unwrap();
        let placed = reason(&c, &only(&c, &task).attempt_id);
        assert_eq!(compared(&placed), ["w-b"]);
        let out: &[(&str, Exclusion)] = if refuses {
            &[("w-a", Exclusion::InputRefused)]
        } else {
            &[("w-a", Exclusion::SourcePending)]
        };
        assert_eq!(excluded(&placed), out);
        for preview in previews {
            let not_asked = |note: &String| note.starts_with("w-a: not asked");
            assert_eq!(preview.assumptions.iter().any(not_asked), !refuses);
            assert_eq!(preview.decision, Some(placed.clone()));
        }
    }
}

/// A task pinned to the submitting member's local worker (`in_place` or
/// `--local`) never gets the source anywhere else: a placement and a preview
/// leave the other workers out of the list (they are not `source_pending`).
#[tokio::test]
async fn a_pinned_task_does_not_name_the_other_workers_as_source_pending() {
    for in_place in [true, false] {
        let f = fx();
        let (remote, local) = (f.worker("w-a", (2, 1)), f.worker("w-z", (2, 1)));
        let c = f.open(&[]);
        let (gate_remote, gate_local) = (gated_worker(&remote), gated_worker(&local));
        c.attach(remote.id.clone(), gate_remote.clone()).await;
        c.attach(local.id.clone(), gate_local.clone()).await;
        c.set_parent_local(local.id.clone());
        let task = TaskId::generate();
        let mut input = crate::coordinator::spec();
        input.in_place = in_place;
        input.local = !in_place;
        c.enqueue(
            RunId::generate(),
            crate::coordinator::source(&c),
            vec![(task.clone(), input)],
        )
        .await
        .unwrap();
        let queued_task = c.store().queued_tasks(1).unwrap().remove(0);
        gate_local
            .gate
            .publish(gate_local.gate.generation(), ready_input(&queued_task));
        let preview = c.estimate_task(task.clone()).await.unwrap();
        c.tick().await.unwrap();
        let placed = reason(&c, &only(&c, &task).attempt_id);
        assert_eq!(compared(&placed), ["w-z"]);
        assert_eq!(excluded(&placed), []);
        assert_eq!(preview.decision, Some(placed));
    }
}

// ------------------------------------------------------------------- A04

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a04_submits_from_many_sides_are_decided_one_at_a_time() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    let b = f.worker("w-b", (2, 1));
    let c = Arc::new(f.open(&[&a, &b]));
    let mut clients = Vec::new();
    for _ in 0..8 {
        let c = Arc::clone(&c);
        clients.push(tokio::spawn(async move {
            let task = enqueue(&c, 1).await.remove(0);
            c.tick().await.unwrap();
            task
        }));
    }
    let mut tasks = Vec::new();
    for client in clients {
        tasks.push(client.await.unwrap());
    }
    c.tick().await.unwrap();
    // Six slots in all: six tasks are placed once each, two wait.
    let mut seqs = BTreeSet::new();
    let mut per_worker: BTreeMap<String, u32> = BTreeMap::new();
    let mut placed = 0;
    for task in &tasks {
        let all = attempts(&c, task);
        assert!(all.len() <= 1, "{all:?}");
        for attempt in all {
            placed += 1;
            *per_worker.entry(attempt.worker_id.to_string()).or_default() += 1;
            let seq = decision_seq_of(c.store(), &attempt.attempt_id).unwrap();
            assert!(seqs.insert(seq.unwrap()), "one decision, one placement");
        }
    }
    assert_eq!(placed, 6);
    assert_eq!(
        per_worker,
        BTreeMap::from([("w-a".to_string(), 3), ("w-b".to_string(), 3)])
    );
    assert_eq!(seqs, (1..=6).collect::<BTreeSet<u64>>());
    assert_eq!(queued(&c).len(), 2);
    assert_eq!(a.holds().len(), 3);
    assert_eq!(b.holds().len(), 3);
}

#[tokio::test]
async fn a04_a_placement_no_worker_acknowledged_is_counted_by_the_next_decision() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    let b = f.worker("w-b", (2, 1));
    let c = f.open(&[&a, &b]);
    // The submit to w-a does not arrive, twice.
    a.set(|s| s.lose = vec![(Op::Submit, Lost::Request), (Op::Submit, Lost::Request)]);
    let first = enqueue(&c, 1).await.remove(0);
    c.tick().await.unwrap();
    let on_a = only(&c, &first);
    assert_eq!(on_a.worker_id, a.id);
    assert!(a.holds().is_empty());
    assert_eq!(c.store().unacked_demand().unwrap().len(), 1);

    let second = enqueue(&c, 1).await.remove(0);
    c.tick().await.unwrap();
    // The question to w-a named what is on its way there.
    let asked = a.state.lock().unwrap().asked.last().cloned().unwrap();
    assert_eq!(asked.pending.len(), 1);
    assert_eq!(asked.pending[0].attempt_id, on_a.attempt_id);
    assert_eq!(asked.pending[0].nodes.len(), 1);
    let asked_b = b.state.lock().unwrap().asked.last().cloned().unwrap();
    assert!(asked_b.pending.is_empty());
    // So w-a is one task behind, and the second goes to w-b.
    assert_eq!(worker_of(&c, &second), "w-b");
    let d = reason(&c, &only(&c, &second).attempt_id);
    assert_eq!(compared(&d), ["w-b", "w-a"]);
    assert_eq!(d.compared[1].outlook.wait_ms, Some(10_000));
    assert_eq!(d.compared[1].compare_ms, Some(25_000));
    assert_eq!(d.compared[1].load, 1);
    // The first is still only on w-a, and arrives there in the end.
    c.tick().await.unwrap();
    assert_eq!(a.holds(), vec![on_a.attempt_id.clone()]);
    assert_eq!(attempts(&c, &first).len(), 1);
}

// ------------------------------------------- two workers that say `fallback`

#[tokio::test]
async fn two_workers_without_history_are_ordered_by_their_ranking() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    let b = f.worker("w-b", (2, 1));
    a.set(|s| {
        s.forecasting.says = Says::Number(RuntimeSource::Fallback);
        s.forecasting.run_ms = 30_000;
    });
    b.set(|s| s.forecasting.says = Says::Number(RuntimeSource::Fallback));
    let c = f.open(&[&a, &b]);
    let task = enqueue(&c, 1).await.remove(0);
    c.tick().await.unwrap();
    assert_eq!(worker_of(&c, &task), "w-b");
    let d = reason(&c, &only(&c, &task).attempt_id);
    assert_eq!(d.why, Why::Earliest);
    for (at, ms) in [(0, 10_000), (1, 30_000)] {
        let w = &d.compared[at];
        assert_eq!(w.label, Label::Fallback);
        // No time, only the figure to order by.
        assert_eq!(
            (w.outlook.finish_ms, w.outlook.ranking_ms),
            (None, Some(ms))
        );
        assert_eq!(w.outlook.null_reason, Some(Uncertainty::NoHistory));
    }
    assert!(d
        .summary()
        .contains("w-b=rank 10000 fallback, w-a=rank 30000 fallback"));
}

// ------------------------------------------------- the age of a forecast

#[tokio::test]
async fn a_forecast_that_is_old_or_from_a_worker_that_restarted_is_not_used() {
    type Tweak = fn(&mut crate::coordinator::Forecasting);
    let cases: [(Tweak, Unusable); 3] = [
        (|f| f.ttl_ms = 0, Unusable::Expired),
        (|f| f.boot = "boot-2", Unusable::BootChanged),
        (|f| f.epoch = 2, Unusable::EpochChanged),
    ];
    for (tweak, why) in cases {
        let f = fx();
        // By its number w-a would win: it is the faster one.
        let a = f.worker("w-a", (2, 1));
        let b = f.worker("w-b", (2, 1));
        a.set(|s| {
            s.forecasting.run_ms = 1000;
            tweak(&mut s.forecasting);
        });
        let c = f.open(&[&a, &b]);
        let task = enqueue(&c, 1).await.remove(0);
        c.tick().await.unwrap();
        assert_eq!(worker_of(&c, &task), "w-b", "{why:?}");
        let d = reason(&c, &only(&c, &task).attempt_id);
        assert_eq!(compared(&d), ["w-b", "w-a"]);
        let unused = &d.compared[1];
        assert_eq!(unused.outlook.unusable, Some(why));
        assert_eq!((unused.label, unused.compare_ms), (Label::Unknown, None));
    }
}

#[tokio::test]
async fn the_age_of_a_forecast_is_measured_by_the_parent_from_before_it_asked() {
    let mut f = fx();
    // Long enough that w-b is waited for however busy the machine is (and
    // below the parent's own limit, which the fixture sets far off).
    f.sched.forecast_wait_ms = 30_000;
    let a = f.worker("w-a", (2, 1));
    let b = f.worker("w-b", (2, 1));
    // Both answers say they are good for 50 ms. w-b takes 200 ms; the
    // decision waits for it, and by then both answers are too old, also the
    // one that came at once: its age counts from before the question left,
    // not from when it arrived. A slower machine only makes them older.
    for w in [&a, &b] {
        w.set(|s| s.forecasting.ttl_ms = 50);
    }
    b.set(|s| s.forecasting.delay_ms = 200);
    let c = f.open(&[&a, &b]);
    let task = enqueue(&c, 1).await.remove(0);
    c.tick().await.unwrap();
    let d = reason(&c, &only(&c, &task).attempt_id);
    assert_eq!(compared(&d), ["w-a", "w-b"]);
    for w in &d.compared {
        assert_eq!(
            w.outlook.unusable,
            Some(Unusable::Expired),
            "{}",
            w.worker_id
        );
        assert_eq!(w.label, Label::Unknown);
    }
    // Still placed: by the tie rules, on the first by id.
    assert_eq!(d.why, Why::TieBreak(Rule::WorkerId));
    assert_eq!(worker_of(&c, &task), "w-a");
}

// ------------------------------------- a worker that keeps refusing a task

fn refusal(code: ErrorCode) -> ApiError {
    let mut e = ApiError::new(code, format!("{code}"));
    if code == ErrorCode::Blocked {
        e.blocked_reason = Some(BlockedReason::EnvironmentMismatch);
    }
    e
}

#[tokio::test]
async fn a_task_its_worker_keeps_refusing_is_retired_there_and_placed_elsewhere() {
    for code in [ErrorCode::Blocked, ErrorCode::ProtocolIncompatible] {
        let f = fx();
        let a = f.worker("w-a", (1, 0));
        let b = f.worker("w-b", (1, 0));
        let c = f.open(&[&a, &b]);
        a.set(|s| s.fault = Some(refusal(code)));
        let task = enqueue(&c, 1).await.remove(0);
        // Placed on w-a (the first by id), which refuses it.
        c.tick().await.unwrap();
        let first = only(&c, &task);
        assert_eq!(first.worker_id, a.id);
        assert_eq!(c.store().retire_tombstone(&first.attempt_id).unwrap(), None);
        // Refused again: the retire is asked for, and nothing moves yet.
        let report = c.tick().await.unwrap();
        assert!(report.retired.is_empty() && report.placed.is_empty());
        assert!(c
            .store()
            .retire_tombstone(&first.attempt_id)
            .unwrap()
            .is_some());
        assert_eq!(a.count(Op::Retire), 0);
        assert!(b.holds().is_empty(), "not before the retire is confirmed");
        let marked = c
            .store()
            .events_of(&first.attempt_id, EVENT_WORKER_EXCLUDED)
            .unwrap();
        assert_eq!(marked.len(), 1);
        assert_eq!(marked[0].payload["worker"], "w-a");
        assert_eq!(marked[0].payload["code"], code.to_string());
        // Confirmed: the task goes to the other worker, in the same tick.
        let report = c.tick().await.unwrap();
        assert_eq!(report.retired, vec![first.attempt_id.clone()]);
        assert_eq!(a.count(Op::Retire), 1);
        let all = attempts(&c, &task);
        assert_eq!(all.len(), 2, "{code:?}");
        assert!(
            all[0].retired && all[0].termination.is_none(),
            "it did not fail"
        );
        assert_eq!(all[1].worker_id, b.id);
        assert_eq!(b.holds(), vec![all[1].attempt_id.clone()]);
        let d = reason(&c, &all[1].attempt_id);
        assert_eq!(compared(&d), ["w-b"]);
        assert_eq!(excluded(&d), [("w-a", Exclusion::RefusedTask)]);
        // Another task is still offered to w-a.
        a.set(|s| s.fault = None);
        let other = enqueue(&c, 1).await.remove(0);
        c.tick().await.unwrap();
        assert_eq!(worker_of(&c, &other), "w-a");
    }
}

/// A worker that holds the attempt id for another member stored nothing
/// (spec 24.4). The submit was sent once and answered, so the attempt is
/// closed at the first such answer, without a retire (spec 11); the task
/// does not fail and no worker is left out: it is placed again under a new
/// attempt id, on the same worker if that one is still the best. (With a
/// send that was never answered before it, the attempt is retired first:
/// `coordinator::shared_admission`.)
#[tokio::test]
async fn a_task_whose_attempt_id_is_in_use_on_its_worker_is_placed_again_under_a_new_id() {
    use belt::coordinator::{EVENT_SUBMIT_REFUSED_ATTEMPT_ID, REASON_ATTEMPT_ID_IN_USE};
    use belt::error::OverloadedReason;
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    a.set(|s| {
        s.fault = Some(ApiError::overloaded(
            OverloadedReason::AttemptIdInUse,
            "in use",
        ))
    });
    let task = enqueue(&c, 1).await.remove(0);
    // Placed and refused: the attempt is closed at once, with the reason.
    let report = c.tick().await.unwrap();
    let first = only(&c, &task);
    assert_eq!(report.retired, vec![first.attempt_id.clone()]);
    assert!(report.settled.is_empty());
    assert_eq!(a.received(Op::Submit), 1);
    let (asked, confirmed) = tombstone(&c, &task).unwrap();
    assert_eq!(confirmed, Some(asked));
    let noted = c
        .store()
        .events_of(&first.attempt_id, EVENT_SUBMIT_REFUSED_ATTEMPT_ID)
        .unwrap();
    assert_eq!(noted.len(), 1);
    assert_eq!(noted[0].payload["worker"], "w-a");
    assert_eq!(noted[0].payload["code"], "OVERLOADED");
    assert_eq!(noted[0].payload["reason"], REASON_ATTEMPT_ID_IN_USE);
    assert_eq!(noted[0].payload["retire"], false);
    assert_eq!(REASON_ATTEMPT_ID_IN_USE, "attempt_id_in_use");
    assert!(events(&c, EVENT_WORKER_EXCLUDED).is_empty());
    // Nothing of the attempt exists on the worker, so no retire is sent:
    // the task is free, did not fail, and goes to the same worker under
    // another attempt id.
    a.set(|s| s.fault = None);
    let report = c.tick().await.unwrap();
    assert!(report.retired.is_empty());
    assert_eq!(a.received(Op::Retire), 0);
    let all = attempts(&c, &task);
    assert_eq!(all.len(), 2);
    assert!(
        all[0].retired && all[0].termination.is_none(),
        "it did not fail"
    );
    assert_ne!(all[1].attempt_id, first.attempt_id);
    assert_eq!(all[1].worker_id, a.id);
    assert_eq!(a.holds(), vec![all[1].attempt_id.clone()]);
    assert_eq!(
        a.received(Op::Submit),
        2,
        "the refused attempt is not sent again"
    );
    // A plain OVERLOADED is sent again as before, however often.
    let g = fx();
    let w = g.worker("w-a", (1, 0));
    let d = g.open(&[&w]);
    w.set(|s| s.fault = Some(ApiError::new(ErrorCode::Overloaded, "busy")));
    let waiting = enqueue(&d, 1).await.remove(0);
    for _ in 0..3 {
        d.tick().await.unwrap();
    }
    assert_eq!(
        d.store()
            .retire_tombstone(&only(&d, &waiting).attempt_id)
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn the_workers_that_refused_a_task_stay_excluded_across_a_restart() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let last_one = f.worker("w-c", (1, 0));
    for w in [&a, &b] {
        w.set(|s| s.fault = Some(refusal(ErrorCode::Blocked)));
    }
    let c = f.open(&[&a, &b, &last_one]);
    let task = enqueue(&c, 1).await.remove(0);
    // w-a: refused, refused again, retired; then w-b the same way.
    for _ in 0..3 {
        c.tick().await.unwrap();
    }
    assert_eq!(last(&c, &task).worker_id, b.id);
    c.tick().await.unwrap();
    assert!(c
        .store()
        .retire_tombstone(&last(&c, &task).attempt_id)
        .unwrap()
        .is_some());
    // The parent stops before the retire on w-b is confirmed.
    drop(c);
    let c = f.open(&[&a, &b, &last_one]);
    c.tick().await.unwrap();
    let all = attempts(&c, &task);
    assert_eq!(all.len(), 3);
    assert_eq!(all[2].worker_id, last_one.id);
    assert_eq!(last_one.holds(), vec![all[2].attempt_id.clone()]);
    let d = reason(&c, &all[2].attempt_id);
    assert_eq!(
        excluded(&d),
        [
            ("w-a", Exclusion::RefusedTask),
            ("w-b", Exclusion::RefusedTask)
        ]
    );
    assert_eq!(f.cluster.starts_of(&task), Vec::<String>::new());
}

#[tokio::test]
async fn a_task_every_worker_refused_waits_and_says_why() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    a.set(|s| s.fault = Some(refusal(ErrorCode::Blocked)));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 2).await;
    for _ in 0..6 {
        c.tick().await.unwrap();
    }
    // The first was taken off w-a and has nowhere to go. It did not fail.
    let all = attempts(&c, &tasks[0]);
    assert_eq!(all.len(), 1);
    assert!(all[0].retired && all[0].termination.is_none());
    let waits = c.scheduler().waiting_reason(&tasks[0]).unwrap();
    assert_eq!(waits.why, Why::NoCandidate);
    assert!(excluded(&waits).contains(&("w-a", Exclusion::RefusedTask)));
    // Once nothing changes any more, the reason is not recorded again.
    let recorded = events(&c, EVENT_TASK_WAITING).len();
    for _ in 0..3 {
        c.tick().await.unwrap();
    }
    assert_eq!(events(&c, EVENT_TASK_WAITING).len(), recorded);
    // It does not keep the one behind it from being tried.
    assert_eq!(attempts(&c, &tasks[1])[0].worker_id, a.id);
}

// ------------------------------------------------ a worker without a number

#[tokio::test]
async fn a_worker_that_gives_no_number_is_unknown_and_not_taken_for_free() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    let b = f.worker("w-b", (2, 1));
    let d_worker = f.worker("w-d", (2, 1));
    // w-a cannot say when it would be done; w-b can, and it is far off.
    a.set(|s| s.forecasting.says = Says::Nothing);
    b.set(|s| s.forecasting.run_ms = 3_600_000);
    d_worker.set(|s| s.draining = true);
    let c = f.open(&[&a, &b, &d_worker]);
    let task = enqueue(&c, 1).await.remove(0);
    c.tick().await.unwrap();
    assert_eq!(worker_of(&c, &task), "w-b");
    let d = reason(&c, &only(&c, &task).attempt_id);
    assert_eq!(compared(&d), ["w-b", "w-a"]);
    let unknown = &d.compared[1];
    assert_eq!(unknown.label, Label::Unknown);
    assert_eq!(unknown.outlook.null_reason, Some(Uncertainty::Overrun));
    assert_eq!((unknown.predicted_ms, unknown.compare_ms), (None, None));
    assert_eq!(excluded(&d), [("w-d", Exclusion::Draining)]);
    assert_eq!(
        d.summary(),
        "w-b: earliest predicted completion; compared: [w-b=3600000ms measured, \
         w-a=unknown (not counted as free)]; excluded: [w-d draining]"
    );
}

#[tokio::test]
async fn when_no_worker_gives_a_number_the_tasks_are_still_placed_by_what_the_parent_holds() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    let b = f.worker("w-b", (2, 1));
    a.set(|s| s.forecasting.says = Says::Nothing);
    // An error instead of an answer says as little.
    b.set(|s| s.forecasting.says = Says::Error);
    let c = f.open(&[&a, &b]);
    let tasks = enqueue(&c, 3).await;
    c.tick().await.unwrap();
    let on: Vec<String> = tasks.iter().map(|t| worker_of(&c, t)).collect();
    assert_eq!(on, ["w-a", "w-b", "w-a"]);
    let d = reason(&c, &only(&c, &tasks[1]).attempt_id);
    assert_eq!(d.why, Why::TieBreak(Rule::Load));
    assert_eq!(compared(&d), ["w-b", "w-a"]);
    assert_eq!(d.compared[0].outlook.unusable, Some(Unusable::Refused));
    assert!(d.compared.iter().all(|w| w.label == Label::Unknown));
}

// ------------------------------------------- slow and silent workers

#[tokio::test]
async fn a_worker_that_does_not_answer_the_forecast_is_waited_for_once_per_tick() {
    let mut f = fx();
    f.sched.forecast_wait_ms = 300;
    let silent = f.worker("w-a", (2, 1));
    let b = f.worker("w-b", (2, 1));
    silent.set(|s| s.forecasting.says = Says::Silence);
    let c = f.open(&[&silent, &b]);
    let tasks = enqueue(&c, 3).await;
    let report = tokio::time::timeout(Duration::from_secs(60), c.tick())
        .await
        .expect("the tick ends although a worker never answers")
        .unwrap();
    assert_eq!(report.placed.len(), 3);
    // One wait, not one per task: it was asked once, and the two tasks
    // behind the first were decided without it.
    assert_eq!(silent.received(Op::Forecast), 1);
    assert_eq!(silent.count(Op::Forecast), 0, "it never answered");
    assert_eq!(b.count(Op::Forecast), 3);
    for t in &tasks {
        assert_eq!(worker_of(&c, t), "w-b");
        let d = reason(&c, &only(&c, t).attempt_id);
        assert_eq!(compared(&d), ["w-b"]);
        assert_eq!(excluded(&d), [("w-a", Exclusion::NoForecast)]);
    }
    // It is asked again by the next tick, and taken when it answers.
    silent.set(|s| s.forecasting.says = Says::Number(RuntimeSource::Measured));
    let more = enqueue(&c, 1).await.remove(0);
    c.tick().await.unwrap();
    assert_eq!(worker_of(&c, &more), "w-a");
}

#[tokio::test]
async fn a_forecast_lost_after_an_answer_defers_the_rest_until_both_workers_are_rechecked() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    let b = f.worker("w-b", (2, 1));
    a.set(|s| s.lose_forecast_at = Some(2));
    let c = f.open(&[&a, &b]);
    let tasks = enqueue(&c, 3).await;
    assert_eq!(c.tick().await.unwrap().placed.len(), 2);
    assert_eq!(worker_of(&c, &tasks[1]), "w-b");
    assert!(attempts(&c, &tasks[2]).is_empty());
    assert_eq!(c.tick().await.unwrap().placed.len(), 1);
    let decision = reason(&c, &only(&c, &tasks[2]).attempt_id);
    assert_eq!(decision.compared.len(), 2);
}

#[tokio::test]
async fn the_ready_queue_retries_a_missed_forecast_before_filling_the_last_slot() {
    let f = fx();
    let worker = f.worker("w-a", (1, 1));
    worker.set(|s| s.lose_forecast_at = Some(2));
    let c = f.open(&[]);
    let gated = gated_worker(&worker);
    c.attach(worker.id.clone(), gated.clone()).await;
    let tasks = enqueue(&c, 3).await;
    let input = ready_input(&c.store().queued_tasks(1).unwrap()[0]);
    gated.gate.publish(gated.gate.generation(), input);
    assert_eq!(c.tick().await.unwrap().placed.len(), 1);
    assert_eq!(worker_of(&c, &tasks[0]), "w-a");
    assert_eq!(c.tick().await.unwrap().placed.len(), 1);
    assert_eq!(worker_of(&c, &tasks[1]), "w-a");
    assert!(attempts(&c, &tasks[2]).is_empty());
}

#[tokio::test]
async fn a_worker_that_stalls_altogether_does_not_keep_tasks_from_the_others() {
    let mut f = fx();
    f.cfg.worker_budget_ms = 1000;
    let stalled = f.worker("w-a", (2, 1));
    let b = f.worker("w-b", (2, 1));
    let c = f.open(&[&stalled, &b]);
    // It holds one attempt, and then answers nothing but `inspect`.
    let held = enqueue(&c, 1).await.remove(0);
    c.tick().await.unwrap();
    assert_eq!(worker_of(&c, &held), "w-a");
    stalled.set(|s| {
        s.stall = true;
        s.received.clear();
    });
    let tasks = enqueue(&c, 2).await;
    tokio::time::timeout(Duration::from_secs(60), c.tick())
        .await
        .expect("the tick ends although a worker stalls")
        .unwrap();
    // It was waited for once, for the attempt it holds: after that nothing
    // was asked of it, and no decision waited for it.
    let asked = stalled.state.lock().unwrap().received.clone();
    assert_eq!(asked, [Op::Inspect, Op::Get]);
    for t in &tasks {
        assert_eq!(worker_of(&c, t), "w-b");
        let d = reason(&c, &only(&c, t).attempt_id);
        assert_eq!(excluded(&d), [("w-a", Exclusion::Unreached)]);
    }
}

#[tokio::test]
async fn a_forecast_answered_with_a_newer_coordinators_epoch_stops_this_one() {
    let f = fx();
    let a = f.worker("w-a", (2, 1));
    let c = f.open(&[&a]);
    a.set(|s| s.max_epoch = u64::MAX);
    let task = enqueue(&c, 1).await.remove(0);
    let end = c.tick().await;
    assert!(
        matches!(end, Err(CoordinatorError::Fenced { .. })),
        "{end:?}"
    );
    assert!(c.is_fenced());
    assert!(attempts(&c, &task).is_empty(), "nothing was placed");
}

// ------------------------------------------- what counts as the same refusal

fn blocked(reason: Option<BlockedReason>) -> ApiError {
    let mut e = ApiError::new(ErrorCode::Blocked, "blocked");
    e.blocked_reason = reason;
    e
}

fn tombstone(c: &Coordinator, task: &TaskId) -> Option<(u64, Option<u64>)> {
    c.store()
        .retire_tombstone(&last(c, task).attempt_id)
        .unwrap()
}

#[tokio::test]
async fn blocked_for_another_reason_is_a_first_refusal_not_a_second() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a, &b]);
    a.set(|s| s.fault = Some(blocked(Some(BlockedReason::SecretUnavailable))));
    let task = enqueue(&c, 1).await.remove(0);
    for _ in 0..3 {
        c.tick().await.unwrap();
    }
    assert_eq!(tombstone(&c, &task), None);
    // Now the environment: the first answer of this kind passes.
    a.set(|s| s.fault = Some(blocked(Some(BlockedReason::EnvironmentMismatch))));
    c.tick().await.unwrap();
    assert_eq!(tombstone(&c, &task), None, "one such answer may pass");
    let noted = c
        .store()
        .events_of(&only(&c, &task).attempt_id, "submit_deferred")
        .unwrap();
    let answers: Vec<&str> = noted
        .iter()
        .map(|e| e.payload["answer"].as_str().unwrap())
        .collect();
    assert_eq!(
        answers,
        ["BLOCKED/secret_unavailable", "BLOCKED/environment_mismatch"]
    );
    assert_eq!(noted[1].payload["code"], "BLOCKED");
    assert_eq!(noted[1].payload["reason"], "environment_mismatch");
    // The second one takes the attempt off the worker.
    c.tick().await.unwrap();
    assert!(tombstone(&c, &task).is_some());
    let marked = c
        .store()
        .events_of(&only(&c, &task).attempt_id, EVENT_WORKER_EXCLUDED)
        .unwrap();
    assert_eq!(marked.len(), 1);
    assert_eq!(marked[0].payload["reason"], "environment_mismatch");
    c.tick().await.unwrap();
    assert_eq!(last(&c, &task).worker_id, b.id);
}

#[tokio::test]
async fn blocked_without_a_reason_never_moves_the_task() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a, &b]);
    a.set(|s| s.fault = Some(blocked(None)));
    let task = enqueue(&c, 1).await.remove(0);
    for _ in 0..5 {
        c.tick().await.unwrap();
    }
    assert_eq!(only(&c, &task).worker_id, a.id);
    assert_eq!(tombstone(&c, &task), None);
    assert!(b.holds().is_empty());
    assert!(events(&c, EVENT_WORKER_EXCLUDED).is_empty());
}

#[tokio::test]
async fn an_answer_that_did_not_arrive_as_one_is_never_counted_as_a_refusal() {
    // What the link makes of an answer it cannot read is "no answer"
    // (`protocol`: `Unconfirmed::Unreadable`): the worker may hold the
    // attempt. However often it happens, the attempt stays where it is.
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a, &b]);
    a.set(|s| s.lose = vec![(Op::Submit, Lost::Answer); 4]);
    let task = enqueue(&c, 1).await.remove(0);
    for _ in 0..4 {
        c.tick().await.unwrap();
        assert_eq!(tombstone(&c, &task), None);
    }
    let first = only(&c, &task);
    assert_eq!(first.worker_id, a.id);
    assert!(c
        .store()
        .events_of(&first.attempt_id, "submit_deferred")
        .unwrap()
        .is_empty());
    assert!(b.holds().is_empty());
}

// ------------------------------------------- what excludes a worker

#[tokio::test]
async fn a_retire_for_another_reason_does_not_exclude_the_worker() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let task = enqueue(&c, 1).await.remove(0);
    c.tick().await.unwrap();
    let first = only(&c, &task);
    // The mark alone (as a parent that stopped between two writes of an
    // older version left it) and a later retire for something else.
    let mark = serde_json::json!({"worker": "w-a", "code": "BLOCKED"});
    c.store()
        .append_event(
            None,
            Some(&first.attempt_id),
            EVENT_WORKER_EXCLUDED,
            &mark,
            1,
        )
        .unwrap();
    c.request_retire(&first.attempt_id, "moved by hand")
        .await
        .unwrap();
    let report = c.tick().await.unwrap();
    assert_eq!(report.retired, vec![first.attempt_id.clone()]);
    // The task goes back to the same worker.
    let all = attempts(&c, &task);
    assert_eq!(all.len(), 2);
    assert_eq!(all[1].worker_id, a.id);
    assert_eq!(excluded(&reason(&c, &all[1].attempt_id)), []);
}

// ------------------------------------------- many tasks nobody can take

#[tokio::test]
async fn tasks_every_worker_is_excluded_for_do_not_keep_newer_ones_from_being_placed() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let b = f.worker("w-b", (1, 0));
    let c = f.open(&[&a]);
    // More tasks than one scan reads, all taken off w-a because it cannot
    // run them, in front of one it can take.
    let tasks = enqueue(&c, 258).await;
    let hash = PayloadHash::parse(&format!("sha256:{}", "a".repeat(64))).unwrap();
    for task in &tasks[..257] {
        let id = AttemptId::generate();
        let h = hash.clone();
        let placed = c
            .store()
            .place(
                task,
                &a.id,
                &id,
                |_| true,
                move |_| Ok((h, serde_json::json!({}))),
                1,
            )
            .unwrap();
        assert!(matches!(placed, belt::storage::PlaceOutcome::Placed(_)));
        c.store()
            .begin_retire(&id, REASON_WORKER_CANNOT_RUN, 2)
            .unwrap();
        c.store().confirm_retire(&id, 3).unwrap();
    }
    let report = c.tick().await.unwrap();
    assert_eq!(report.placed.len(), 1);
    assert_eq!(worker_of(&c, &tasks[257]), "w-a");
    assert_eq!(a.holds().len(), 1);
    // They wait, and did not fail; this holds for a parent that starts anew.
    drop(c);
    let c = f.open(&[&a]);
    c.tick().await.unwrap();
    for task in &tasks[..257] {
        let all = attempts(&c, task);
        assert_eq!(all.len(), 1);
        assert!(all[0].retired && all[0].termination.is_none());
    }
    // A worker that joins later takes the oldest of them.
    c.attach(b.id.clone(), Arc::clone(&b) as Arc<dyn WorkerLink>)
        .await;
    let report = c.tick().await.unwrap();
    assert_eq!(report.placed.len(), 1);
    let moved = attempts(&c, &tasks[0]);
    assert_eq!(moved.len(), 2);
    assert_eq!(moved[1].worker_id, b.id);
    assert_eq!(compared(&reason(&c, &moved[1].attempt_id)), ["w-b"]);
}

// ------------------------------------------- the record of a task that waits

#[tokio::test]
async fn a_wait_is_recorded_again_only_when_something_lasting_changes() {
    let f = fx();
    let a = f.worker("w-a", (1, 0));
    let c = f.open(&[&a]);
    let tasks = enqueue(&c, 2).await;
    c.tick().await.unwrap();
    assert_eq!(worker_of(&c, &tasks[0]), "w-a");
    let waits = |c: &Coordinator| events(c, EVENT_TASK_WAITING).len();
    let now = |c: &Coordinator| -> Vec<(String, Exclusion)> {
        let d = c.scheduler().waiting_reason(&tasks[1]).unwrap();
        let all = d.excluded.iter();
        all.map(|e| (e.worker_id.to_string(), e.why)).collect()
    };
    assert_eq!(waits(&c), 1);
    assert_eq!(now(&c), [("w-a".to_string(), Exclusion::Full)]);
    // What one tick saw changes back and forth: the worker is full, then
    // does not answer, then is full again. Nothing more is written, and the
    // reason that is kept is the latest.
    for _ in 0..2 {
        a.set(|s| s.offline = true);
        c.tick().await.unwrap();
        assert_eq!(now(&c), [("w-a".to_string(), Exclusion::Unreached)]);
        a.set(|s| s.offline = false);
        c.tick().await.unwrap();
        assert_eq!(now(&c), [("w-a".to_string(), Exclusion::Full)]);
    }
    assert_eq!(waits(&c), 1);
    // The worker drains: that lasts, and is news once.
    a.set(|s| s.draining = true);
    for _ in 0..2 {
        c.tick().await.unwrap();
    }
    assert_eq!(now(&c), [("w-a".to_string(), Exclusion::Draining)]);
    assert_eq!(waits(&c), 2);
    // A task that is not queued any more is forgotten.
    c.cancel_task(&tasks[1]).await.unwrap();
    c.tick().await.unwrap();
    assert_eq!(c.scheduler().waiting_reason(&tasks[1]), None);
    assert_eq!(waits(&c), 2);
}

// ------------------------------------------- settings

#[test]
fn a_forecast_wait_that_is_not_below_the_lifetime_of_a_forecast_is_refused() {
    let mut cfg = SchedulerConfig::default();
    assert_eq!(cfg.check(), Ok(()));
    cfg.forecast_wait_ms = cfg.rules.forecast_ttl_ms - 1;
    assert!(Scheduler::new(cfg, Arc::new(UnknownCosts)).is_ok());
    for wait in [cfg.rules.forecast_ttl_ms, cfg.rules.forecast_ttl_ms + 1] {
        cfg.forecast_wait_ms = wait;
        let refused = Scheduler::new(cfg, Arc::new(UnknownCosts)).err().unwrap();
        assert_eq!(
            refused,
            format!("forecast_wait_ms ({wait}) must be below forecast_ttl_ms (2000)")
        );
    }
}

#[test]
fn a_priority_outside_the_range_is_taken_as_its_nearest_end() {
    let s = Scheduler::default();
    let w = WorkerId::parse("w-a").unwrap();
    for (given, kept) in [
        (0, 0),
        (100, 100),
        (-100, -100),
        (101, 100),
        (-101, -100),
        (i64::MAX, 100),
        (i64::MIN, -100),
        (7, 7),
    ] {
        s.set_priority(&w, given);
        assert_eq!(s.priority_of(&w), kept);
    }
}

// ------------------------------------------------------------ work-stealing

/// Two tasks on `w-a` (one active slot, one prefetch) while `w-b` cannot be
/// reached: the first started there, the second waits for the slot. Then
/// `w-b` answers again, with nothing to do.
async fn one_waits_on_a_busy_worker() -> (
    Fx,
    Coordinator,
    Arc<FakeWorker>,
    Arc<FakeWorker>,
    TaskId,
    belt::storage::AttemptRecord,
) {
    let f = fx();
    let a = f.worker("w-a", (1, 1));
    let b = f.worker("w-b", (1, 1));
    let c = f.open(&[&a, &b]);
    c.set_steal_wait_for_test(0);
    b.set(|s| s.offline = true);
    let tasks = enqueue(&c, 2).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    let second = only(&c, &tasks[1]);
    assert_eq!((&first.worker_id, &second.worker_id), (&a.id, &a.id));
    a.start(&first.attempt_id);
    b.set(|s| s.offline = false);
    (f, c, a, b, tasks[1].clone(), second)
}

fn steal_tombstone(c: &Coordinator, attempt: &AttemptId) -> Option<String> {
    c.store()
        .events_of(attempt, belt::coordinator::EVENT_STOLEN)
        .unwrap()
        .first()
        .map(|e| e.payload["to"].as_str().unwrap().to_string())
}

#[tokio::test]
async fn a_task_waiting_on_a_busy_worker_is_taken_off_it_and_runs_on_an_idle_one() {
    let (_f, c, a, b, task, waiting) = one_waits_on_a_busy_worker().await;
    // The idle worker has a free slot: the waiting attempt is asked off.
    let report = c.tick().await.unwrap();
    assert_eq!(report.stolen, vec![waiting.attempt_id.clone()]);
    assert_eq!(
        steal_tombstone(&c, &waiting.attempt_id).as_deref(),
        Some("w-b")
    );
    assert!(b.holds().is_empty(), "not before the retire is confirmed");
    // The next tick sends the retire; the worker confirms the attempt never
    // started, and the task is placed on the idle worker in the same tick.
    let report = c.tick().await.unwrap();
    assert_eq!(report.retired, vec![waiting.attempt_id.clone()]);
    assert_eq!(a.count(Op::Retire), 1);
    let all = attempts(&c, &task);
    assert_eq!(all.len(), 2);
    assert!(
        all[0].retired && all[0].termination.is_none(),
        "it did not fail"
    );
    assert_eq!(all[1].worker_id, b.id);
    assert_eq!(a.held(&waiting.attempt_id).unwrap().launches, 0);
    // It runs there and ends.
    b.start(&all[1].attempt_id);
    b.finish(&all[1].attempt_id, Outcome::Succeeded);
    c.tick().await.unwrap();
    let ended = last(&c, &task);
    assert_eq!(ended.attempt_id, all[1].attempt_id);
    assert_eq!(
        ended.termination.map(|t| t.outcome()),
        Some(Outcome::Succeeded)
    );
}

/// Once the retire is confirmed the task goes where work-stealing chose,
/// even when, by then, the worker it was taken off would finish it first:
/// it does not go back.
#[tokio::test]
async fn the_task_taken_off_a_worker_goes_where_work_stealing_chose() {
    let (_f, c, a, b, task, waiting) = one_waits_on_a_busy_worker().await;
    let report = c.tick().await.unwrap();
    assert_eq!(report.stolen, vec![waiting.attempt_id.clone()]);
    // Before the retire is confirmed `w-a` frees its slot and `w-b` says it
    // would take far longer: by the forecasts alone `w-a` wins.
    let first = a
        .holds()
        .into_iter()
        .find(|id| *id != waiting.attempt_id)
        .unwrap();
    a.finish(&first, Outcome::Succeeded);
    b.set(|s| s.forecasting.run_ms = 3_600_000);
    let report = c.tick().await.unwrap();
    assert_eq!(report.retired, vec![waiting.attempt_id.clone()]);
    let moved = last(&c, &task);
    assert_ne!(moved.attempt_id, waiting.attempt_id);
    assert_eq!(moved.worker_id, b.id);
    let d = reason(&c, &moved.attempt_id);
    assert_eq!(d.why, Why::Stolen, "{}", d.summary());
    assert_eq!(compared(&d), ["w-b", "w-a"]);
}

/// A worker work-stealing chose that cannot take the task when it is placed
/// again (gone) is not waited for: the task is placed as any other.
#[tokio::test]
async fn the_task_taken_off_a_worker_is_placed_as_usual_when_the_chosen_one_is_gone() {
    let (_f, c, a, b, task, waiting) = one_waits_on_a_busy_worker().await;
    let report = c.tick().await.unwrap();
    assert_eq!(report.stolen, vec![waiting.attempt_id.clone()]);
    let first = a
        .holds()
        .into_iter()
        .find(|id| *id != waiting.attempt_id)
        .unwrap();
    a.finish(&first, Outcome::Succeeded);
    b.set(|s| s.offline = true);
    let report = c.tick().await.unwrap();
    assert_eq!(report.retired, vec![waiting.attempt_id.clone()]);
    let moved = last(&c, &task);
    assert_ne!(moved.attempt_id, waiting.attempt_id);
    assert_eq!(moved.worker_id, a.id);
    assert_ne!(reason(&c, &moved.attempt_id).why, Why::Stolen);
}

/// The waiting attempt's first command waits in admission on `w-a`; with
/// `in_process`, a step of its own that starts no command (an artifact
/// download) ran before it.
fn waits_in_admission(a: &FakeWorker, attempt: &AttemptId, in_process: bool) {
    a.set(|s| {
        let held = s.held.get_mut(attempt).unwrap();
        held.receipts
            .mark(belt::state::Receipt::CommandRegistered, 1_000);
        if in_process {
            held.in_process_step_at_ms = Some(900);
        }
    });
}

/// An attempt that began a step without a command (an artifact download)
/// works: it is not taken off its worker, even once its first command
/// waits in admission, and what it fetched is not fetched again elsewhere.
#[tokio::test]
async fn an_attempt_that_began_a_step_without_a_command_is_never_taken_off_its_worker() {
    let (_f, c, a, b, task, waiting) = one_waits_on_a_busy_worker().await;
    waits_in_admission(&a, &waiting.attempt_id, true);
    for _ in 0..3 {
        let report = c.tick().await.unwrap();
        assert!(report.stolen.is_empty(), "{report:?}");
    }
    assert_eq!(
        c.store()
            .events_of(
                &waiting.attempt_id,
                belt::supervisor::ci_task::IN_PROCESS_STEP_EVENT
            )
            .unwrap()
            .len(),
        1,
        "recorded once"
    );
    assert_eq!(
        c.store().retire_tombstone(&waiting.attempt_id).unwrap(),
        None
    );
    assert_eq!(a.count(Op::Retire), 0);
    assert!(b.holds().is_empty());
    assert_eq!(attempts(&c, &task).len(), 1);
}

/// Without such a step, an attempt whose first command waits in admission
/// is still taken off for an idle worker.
#[tokio::test]
async fn an_attempt_waiting_in_admission_with_no_step_begun_is_still_taken_off() {
    let (_f, c, a, _b, _task, waiting) = one_waits_on_a_busy_worker().await;
    waits_in_admission(&a, &waiting.attempt_id, false);
    let report = c.tick().await.unwrap();
    assert_eq!(report.stolen, vec![waiting.attempt_id.clone()]);
}

#[tokio::test]
async fn an_attempt_that_started_is_never_taken_off_its_worker() {
    let (_f, c, a, b, task, waiting) = one_waits_on_a_busy_worker().await;
    a.start(&waiting.attempt_id);
    for _ in 0..3 {
        let report = c.tick().await.unwrap();
        assert!(report.stolen.is_empty());
    }
    assert_eq!(
        c.store().retire_tombstone(&waiting.attempt_id).unwrap(),
        None
    );
    assert_eq!(a.count(Op::Retire), 0);
    assert!(b.holds().is_empty());
    assert_eq!(attempts(&c, &task).len(), 1);
}

#[tokio::test]
async fn an_attempt_that_starts_before_the_retire_arrives_is_stopped_before_the_task_moves() {
    let (_f, c, a, b, task, waiting) = one_waits_on_a_busy_worker().await;
    let report = c.tick().await.unwrap();
    assert_eq!(report.stolen, vec![waiting.attempt_id.clone()]);
    // The worker starts it before the retire reaches it: the retire stops
    // it, and only then is the task placed again (the cluster fails the test
    // if a task ever runs on two workers at once).
    a.start(&waiting.attempt_id);
    let report = c.tick().await.unwrap();
    assert_eq!(report.retired, vec![waiting.attempt_id.clone()]);
    let stopped = a.held(&waiting.attempt_id).unwrap();
    assert_eq!(stopped.state, belt::state::AttemptState::Terminal);
    let all = attempts(&c, &task);
    assert_eq!(all.len(), 2);
    assert_eq!(all[1].worker_id, b.id);
    b.start(&all[1].attempt_id);
}

#[tokio::test]
async fn a_task_is_taken_off_a_worker_once_and_never_moves_back() {
    let (_f, c, a, b, task, waiting) = one_waits_on_a_busy_worker().await;
    c.tick().await.unwrap();
    c.tick().await.unwrap();
    let moved = last(&c, &task);
    assert_eq!(moved.worker_id, b.id);
    assert_ne!(moved.attempt_id, waiting.attempt_id);
    // Now the other way round: `w-b` is full with other members' work and
    // the attempt waits there, while `w-a` has nothing left to run.
    let first = a
        .holds()
        .into_iter()
        .find(|id| *id != waiting.attempt_id)
        .unwrap();
    a.finish(&first, Outcome::Succeeded);
    b.set(|s| s.foreign = 1);
    for _ in 0..3 {
        let report = c.tick().await.unwrap();
        assert!(report.stolen.is_empty(), "{report:?}");
    }
    assert_eq!(c.store().retire_tombstone(&moved.attempt_id).unwrap(), None);
    assert_eq!(attempts(&c, &task).len(), 2);
}

#[tokio::test]
async fn nothing_is_taken_off_a_worker_before_the_attempt_waited_long_enough() {
    let (_f, c, _a, b, task, waiting) = one_waits_on_a_busy_worker().await;
    c.set_steal_wait_for_test(belt::coordinator::steal::MIN_WAIT_MS);
    let report = c.tick().await.unwrap();
    assert!(report.stolen.is_empty());
    assert_eq!(
        c.store().retire_tombstone(&waiting.attempt_id).unwrap(),
        None
    );
    assert!(b.holds().is_empty());
    assert_eq!(attempts(&c, &task).len(), 1);
}

fn node_worker() -> belt::toolchain::capability::WorkerCapabilities {
    use belt::toolchain::capability::*;
    WorkerCapabilities {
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
    }
}

#[tokio::test]
async fn a_task_is_not_taken_off_for_an_idle_worker_that_does_not_meet_its_requirements() {
    use belt::toolchain::capability::ExecutionRequirements;
    let f = fx();
    let a = f.worker("w-a", (1, 1));
    let b = f.worker("w-b", (1, 1));
    a.set(|s| s.capabilities = Some(node_worker()));
    let c = f.open(&[&a, &b]);
    c.set_steal_wait_for_test(0);
    b.set(|s| s.offline = true);
    let mut needs_node = crate::coordinator::spec();
    needs_node.requirements =
        ExecutionRequirements::parse(Some("node22".into()), &["node".into(), "linux".into()])
            .unwrap();
    let tasks = [TaskId::generate(), TaskId::generate()];
    c.enqueue(
        RunId::generate(),
        crate::coordinator::source(&c),
        tasks
            .iter()
            .map(|t| (t.clone(), needs_node.clone()))
            .collect(),
    )
    .await
    .unwrap();
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    let waiting = only(&c, &tasks[1]);
    assert_eq!((&first.worker_id, &waiting.worker_id), (&a.id, &a.id));
    a.start(&first.attempt_id);
    // `w-b` was not reached when the task was placed, so nothing said it
    // could not take it; it has no node, and is not asked to.
    b.set(|s| s.offline = false);
    for _ in 0..3 {
        let report = c.tick().await.unwrap();
        assert!(report.stolen.is_empty(), "{report:?}");
    }
    assert_eq!(
        c.store().retire_tombstone(&waiting.attempt_id).unwrap(),
        None
    );
    // Once it reports node, it takes the task.
    b.set(|s| s.capabilities = Some(node_worker()));
    let report = c.tick().await.unwrap();
    assert_eq!(report.stolen, vec![waiting.attempt_id.clone()]);
}

#[tokio::test]
async fn a_task_waiting_in_admission_is_taken_off_a_worker_that_has_free_slots() {
    let f = fx();
    let a = f.worker("w-a", (4, 1));
    let b = f.worker("w-b", (1, 1));
    let c = f.open(&[&a, &b]);
    c.set_steal_wait_for_test(0);
    b.set(|s| s.offline = true);
    let tasks = enqueue(&c, 2).await;
    c.tick().await.unwrap();
    let first = only(&c, &tasks[0]);
    let waiting = only(&c, &tasks[1]);
    assert_eq!((&first.worker_id, &waiting.worker_id), (&a.id, &a.id));
    a.start(&first.attempt_id);
    b.set(|s| s.offline = false);
    // `w-a` has free active slots: nothing says the attempt waits.
    let report = c.tick().await.unwrap();
    assert!(report.stolen.is_empty(), "{report:?}");
    // Its first command is registered with `w-a`'s admission and not
    // admitted: the CPU there is taken.
    a.set(|s| {
        let h = s.held.get_mut(&waiting.attempt_id).unwrap();
        h.state = belt::state::AttemptState::Ready;
        h.receipts.mark(belt::state::Receipt::CommandRegistered, 1);
    });
    let report = c.tick().await.unwrap();
    assert_eq!(report.stolen, vec![waiting.attempt_id.clone()]);
    assert_eq!(
        steal_tombstone(&c, &waiting.attempt_id).as_deref(),
        Some("w-b")
    );
}
