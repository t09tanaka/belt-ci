//! The steps of the coordinator that cannot be reached from outside at the
//! moment they matter: what happens between a placement and its submit.

use super::link::LinkFuture;
use super::*;
use crate::ids::{Digest, NodeId};
use std::sync::atomic::AtomicUsize;

/// A worker that counts what it is sent and answers nothing.
#[derive(Default)]
pub(super) struct Silent {
    calls: AtomicUsize,
    pub(super) features: Vec<&'static str>,
}

impl Silent {
    pub(super) fn with_features(features: Vec<&'static str>) -> Self {
        Self {
            features,
            ..Self::default()
        }
    }
}

impl WorkerLink for Silent {
    fn ci_task_negotiated(&self) -> bool {
        self.features.contains(&crate::wire::CI_TASK_FEATURE)
    }

    fn ci_discovery_negotiated(&self) -> bool {
        self.features.contains(&crate::wire::CI_DISCOVERY_FEATURE)
    }

    fn matrix_dispatch_negotiated(&self) -> bool {
        self.features
            .contains(&crate::wire::MATRIX_DISPATCH_FEATURE)
    }

    fn workflow_artifacts_negotiated(&self) -> bool {
        self.features
            .contains(&crate::wire::WORKFLOW_ARTIFACTS_FEATURE)
    }

    fn call(&self, _request: Request) -> LinkFuture<'_> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(LinkError::Unconfirmed) })
    }
}

fn spec() -> TaskSpec {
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

pub(super) struct Fx {
    _dir: tempfile::TempDir,
    pub(super) c: Coordinator,
    pub(super) worker: WorkerId,
}

pub(super) fn fx() -> Fx {
    let dir = crate::test_tmp::tempdir().unwrap();
    let store = CoordinatorStore::open(dir.path(), 1).unwrap();
    let c = Coordinator::start(store, CoordinatorConfig::default()).unwrap();
    Fx {
        _dir: dir,
        c,
        worker: WorkerId::parse("w-a").unwrap(),
    }
}

impl Fx {
    /// Queue one task and commit its placement, as `dispatch` does before it
    /// sends anything.
    pub(super) async fn placed(&self) -> (TaskId, AttemptId) {
        self.placed_spec(spec()).await
    }

    async fn placed_spec(&self, spec: TaskSpec) -> (TaskId, AttemptId) {
        let source = SourceId::generate();
        self.c
            .store()
            .put_source_ref(&source, &Digest::of_bytes(b"manifest"), 1)
            .unwrap();
        let task = TaskId::generate();
        self.c
            .enqueue(RunId::generate(), source, vec![(task.clone(), spec)])
            .await
            .unwrap();
        let attempt = AttemptId::generate();
        let outcome = self
            .c
            .store()
            .place(
                &task,
                &self.worker,
                &attempt,
                |_| true,
                |input| demand_of(input, 60_000),
                2,
            )
            .unwrap();
        assert!(matches!(outcome, PlaceOutcome::Placed(_)), "{outcome:?}");
        (task, attempt)
    }

    /// Send on `link`, attached for the worker as a tick finds it.
    async fn send(&self, link: &Arc<Silent>, attempt: &AttemptId) -> Sent {
        let attached: Attached = link.clone();
        self.c.attach(self.worker.clone(), attached.clone()).await;
        let mut report = TickReport::default();
        self.c
            .send_placed(&self.worker, &**link, &attached, attempt, &mut report)
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn a_placed_attempt_is_sent_as_it_was_committed() {
    let f = fx();
    let link = Arc::new(Silent::default());
    let (_task, attempt) = f.placed().await;
    // Sent; this worker gives no answer, so it did not take it.
    assert_eq!(f.send(&link, &attempt).await, Sent::NotTaken);
    assert_eq!(link.calls.load(Ordering::SeqCst), 1);
    // An attempt that is not there (any more) is not sent.
    assert_eq!(f.send(&link, &AttemptId::generate()).await, Sent::NotTaken);
    assert_eq!(link.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_cancel_recorded_after_the_placement_holds_the_submit_back() {
    let f = fx();
    let link = Arc::new(Silent::default());
    let (task, attempt) = f.placed().await;
    f.c.cancel_task(&task).await.unwrap();
    assert_eq!(f.send(&link, &attempt).await, Sent::Withheld);
    assert_eq!(link.calls.load(Ordering::SeqCst), 0, "nothing was sent");
}

#[tokio::test]
async fn a_retire_recorded_after_the_placement_holds_the_submit_back() {
    let f = fx();
    let link = Arc::new(Silent::default());
    let (_task, attempt) = f.placed().await;
    f.c.request_retire(&attempt, "move").await.unwrap();
    assert_eq!(f.send(&link, &attempt).await, Sent::Withheld);
    assert_eq!(link.calls.load(Ordering::SeqCst), 0, "nothing was sent");
}

#[test]
fn a_spec_is_checked_with_the_construction_every_placement_uses() {
    let (run, source, task) = (RunId::generate(), SourceId::generate(), TaskId::generate());
    let good = serde_json::to_value(spec()).unwrap();
    check_spec(&run, &source, &task, &good, 60_000).unwrap();
    // Not a task spec at all, and one whose command is not a command.
    let mut broken = good.clone();
    broken["commands"][0]["node_id"] = json!("");
    for bad in [json!({"nope": 1}), json!(7), broken] {
        let e = check_spec(&run, &source, &task, &bad, 60_000).unwrap_err();
        assert!(matches!(e, CoordinatorError::Invalid(_)), "{e:?}");
        assert!(e.to_string().contains(&task.to_string()), "{e}");
    }
    // The demand is the payload itself, under the hash that is recorded.
    let input = PlaceInput {
        permit_id: None,
        run_id: run.clone(),
        task_id: task.clone(),
        generation: Generation(3),
        source_id: Some(source.clone()),
        spec: good,
    };
    let (hash, demand) = demand_of(&input, 60_000).unwrap();
    let payload: AttemptPayload = serde_json::from_value(demand["payload"].clone()).unwrap();
    assert_eq!(payload.generation, Generation(3));
    assert_eq!(payload.lease_ms, 60_000);
    assert_eq!(payload_hash(&payload).unwrap(), hash);
    // A run without a source has no payload.
    let no_source = PlaceInput {
        source_id: None,
        ..input
    };
    assert!(matches!(
        demand_of(&no_source, 60_000),
        Err(StorageError::Invalid(_))
    ));
}

#[tokio::test]
async fn futures_are_joined_in_their_order_whichever_ends_first() {
    let slow = Box::pin(async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        1u32
    }) as Pin<Box<dyn Future<Output = u32> + Send>>;
    let fast = Box::pin(async { 2u32 }) as Pin<Box<dyn Future<Output = u32> + Send>>;
    assert_eq!(join_all(vec![slow, fast]).await, vec![1, 2]);
    assert_eq!(join_all::<u32>(vec![]).await, Vec::<u32>::new());
}

#[test]
fn declared_artifacts_reach_the_payload_and_its_hash() {
    use crate::wire::MissingPolicy;
    let input = |spec: &TaskSpec| PlaceInput {
        permit_id: None,
        run_id: RunId::generate(),
        task_id: TaskId::generate(),
        generation: Generation(1),
        source_id: Some(SourceId::generate()),
        spec: serde_json::to_value(spec).unwrap(),
    };
    // A spec that declares none is stored as before the field existed.
    let none = spec();
    assert!(serde_json::to_value(&none)
        .unwrap()
        .get("artifacts")
        .is_none());
    let mut declared = spec();
    declared.artifacts = vec![ArtifactDecl {
        name: "report".into(),
        path: "out/report.txt".into(),
        if_missing: MissingPolicy::Required,
    }];
    let at = input(&declared);
    let read: TaskSpec = serde_json::from_value(at.spec.clone()).unwrap();
    let payload = build_payload(&at, &read, 60_000).unwrap();
    assert_eq!(payload.artifacts, declared.artifacts);
    // The same attempt with another list is another payload.
    let without = build_payload(&at, &none, 60_000).unwrap();
    assert!(without.artifacts.is_empty());
    assert_ne!(
        payload_hash(&payload).unwrap(),
        payload_hash(&without).unwrap()
    );
}

#[test]
fn setup_survives_queue_serialization_and_payload_construction() {
    let mut task = spec();
    // Old persisted queue records have no setup field.
    let mut legacy = serde_json::to_value(&task).unwrap();
    legacy.as_object_mut().unwrap().remove("setup");
    assert!(serde_json::from_value::<TaskSpec>(legacy)
        .unwrap()
        .setup
        .is_none());
    let input = PlaceInput {
        permit_id: None,
        run_id: RunId::generate(),
        task_id: TaskId::generate(),
        generation: Generation(1),
        source_id: Some(SourceId::generate()),
        spec: serde_json::Value::Null,
    };
    assert!(build_payload(&input, &task, 1234).unwrap().setup.is_none());
    task.setup = Some(crate::wire::SetupSpec {
        steps: vec![],
        toolchain: vec![],
        scope: crate::wire::ReuseScope::Run,
        freshness_secs: Some(90),
        secrets: vec![],
        no_cache: true,
        step_timeout_ms: Some(123),
    });
    let read: TaskSpec = serde_json::from_slice(&serde_json::to_vec(&task).unwrap()).unwrap();
    let payload = build_payload(&input, &read, 1234).unwrap();
    assert_eq!(payload.setup, task.setup);
    let roundtrip: AttemptPayload =
        serde_json::from_slice(&serde_json::to_vec(&payload).unwrap()).unwrap();
    assert_eq!(roundtrip.setup, task.setup);
}

// ------------------------------------------------------------- CI tasks

/// A task of a CI plan, with `steps` commands in the plan.
fn ci_spec(hold: bool, steps: u32) -> TaskSpec {
    TaskSpec {
        ci: Some(CiSpec {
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
                plan_digest: Digest::of_bytes(b"plan"),
                task_id: "ci.yml/build".into(),
                inputs: serde_json::json!({"needs": {}}),
            },
            hold,
            steps,
            unrunnable: None,
            unplaceable: None,
            shard_group: None,
            joined: false,
            join_failure: None,
            rerun: false,
            result_key: None,
            unit_key: None,
        }),
        commands: vec![],
        ..spec()
    }
}

#[test]
fn a_worker_without_ci_tasks_is_left_out_of_ci_tasks_only() {
    assert!(policy::lacks_ci_task(&ci_spec(false, 1), false));
    assert!(!policy::lacks_ci_task(&ci_spec(false, 1), true));
    assert!(!policy::lacks_ci_task(&spec(), false));
    assert!(!policy::lacks_ci_task(&spec(), true));
    assert_eq!(policy::CI_TASK_UNMET, "protocol feature ci_task_v1");
}

#[test]
fn the_declarations_of_a_ci_task_leave_room_for_its_result() {
    let max = crate::outputs::MAX_OUTPUTS;
    assert!(policy::ci_declarations_fit(0, 0));
    assert!(policy::ci_declarations_fit(max - 1, 0));
    assert!(policy::ci_declarations_fit(1, max - 2));
    assert!(!policy::ci_declarations_fit(max, 0));
    assert!(!policy::ci_declarations_fit(1, max - 1));
    assert!(!policy::ci_declarations_fit(usize::MAX, 1));
}

#[test]
fn the_forecast_of_a_ci_task_is_asked_for_every_step_of_the_plan() {
    let a = AttemptId::generate();
    let plan = policy::workload_of_spec(&a, &ci_spec(false, 3), Some(40));
    let names: Vec<&str> = plan.nodes.iter().map(|n| n.node_id.as_str()).collect();
    assert_eq!(names, ["step-0", "step-1", "step-2"]);
    assert_eq!(plan.plan_digest, Digest::of_bytes(b"plan"));
    assert_eq!(plan.attempt_id, a);
    assert!(plan.nodes[0].depends_on.is_empty());
    assert_eq!(plan.nodes[1].depends_on, [plan.nodes[0].node_id.clone()]);
    assert_eq!(plan.nodes[2].depends_on, [plan.nodes[1].node_id.clone()]);
    // Only the first step waits for the workspace.
    let delays: Vec<_> = plan.nodes.iter().map(|n| n.external_delay_ms).collect();
    assert_eq!(delays, [Some(40), None, None]);
    assert!(plan.nodes.iter().all(|n| n.correlation.attempt_id == a));
    assert_eq!(plan.nodes[2].correlation.node_id, plan.nodes[2].node_id);
    assert!(policy::workload_of_spec(&a, &ci_spec(false, 0), None)
        .nodes
        .is_empty());
    // A task of commands is asked for its commands, as before.
    let commands = policy::workload_of_spec(&a, &spec(), Some(40));
    assert_eq!(commands.nodes.len(), 1);
    assert_eq!(commands.nodes[0].node_id.as_str(), "main");
    assert_eq!(commands.nodes[0].external_delay_ms, Some(40));
}

#[tokio::test]
async fn a_ci_task_is_queued_without_commands_and_what_no_worker_takes_is_refused() {
    let f = fx();
    let source = SourceId::generate();
    let store = f.c.store();
    store
        .put_source_ref(&source, &Digest::of_bytes(b"manifest"), 1)
        .unwrap();
    let enqueue = |spec: TaskSpec| {
        let (c, source) = (&f.c, source.clone());
        async move {
            let task = TaskId::generate();
            let run = RunId::generate();
            let result = c.enqueue(run, source, vec![(task.clone(), spec)]).await;
            result.map(|()| task).map_err(|e| e.to_string())
        }
    };
    // A task of commands still needs one.
    let mut bare = spec();
    bare.commands.clear();
    assert!(enqueue(bare).await.unwrap_err().contains("no command"));
    let mut both = ci_spec(false, 1);
    both.commands = spec().commands;
    assert!(enqueue(both).await.unwrap_err().contains("no commands"));
    let mut secrets = ci_spec(false, 1);
    secrets.has_secret_bundle = true;
    assert!(enqueue(secrets).await.unwrap_err().contains("secret files"));
    let mut reserved = ci_spec(false, 1);
    reserved.artifacts = vec![ArtifactDecl {
        name: "belt-ci-task-result.json".into(),
        path: "x".into(),
        if_missing: crate::wire::MissingPolicy::Optional,
    }];
    assert!(enqueue(reserved).await.unwrap_err().contains("reserved"));
    let mut many = ci_spec(false, 1);
    many.artifacts = (0..crate::outputs::MAX_OUTPUTS)
        .map(|n| ArtifactDecl {
            name: format!("a{n}"),
            path: format!("a{n}"),
            if_missing: crate::wire::MissingPolicy::Optional,
        })
        .collect();
    assert!(enqueue(many).await.unwrap_err().contains("too many"));

    // A task that waits is a task of its run, and is not in the queue.
    let ready = enqueue(ci_spec(false, 2)).await.unwrap();
    let held = enqueue(ci_spec(true, 2)).await.unwrap();
    let queued: Vec<TaskId> = store
        .queued_tasks(16)
        .unwrap()
        .into_iter()
        .map(|t| t.task_id)
        .collect();
    assert_eq!(queued, std::slice::from_ref(&ready));
    let waiting = store.ci_waiting_runs(16).unwrap();
    assert_eq!(waiting.len(), 1);
    let rows = store.ci_run_tasks(&waiting[0]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].task_id, held);
    assert!(rows[0].attempt.is_none() && !rows[0].cancelled);
    // It cannot be placed while it waits.
    let attempt = AttemptId::generate();
    let place = |task: &TaskId, attempt: &AttemptId| {
        store
            .place(
                task,
                &f.worker,
                attempt,
                |_| true,
                |input| demand_of(input, 60_000),
                2,
            )
            .unwrap()
    };
    assert!(!matches!(place(&held, &attempt), PlaceOutcome::Placed(_)));
    // Released with its inputs, it is queued like any other.
    let mut released = ci_spec(false, 2);
    let history = Digest::of_bytes(b"second step");
    released.ci.as_mut().unwrap().history_keys = vec![None, Some(history.clone())];
    let released = serde_json::to_value(released).unwrap();
    assert!(store.release_ci_task(&held, &released, 5).unwrap());
    assert!(!store.release_ci_task(&held, &released, 6).unwrap(), "once");
    assert_eq!(store.queued_tasks(16).unwrap().len(), 2);
    assert!(store.ci_waiting_runs(16).unwrap().is_empty());

    // The placement keeps the number of steps: the payload does not say
    // it, and the next forecast question carries the work that was placed.
    assert!(matches!(place(&held, &attempt), PlaceOutcome::Placed(_)));
    let demand = store.placement_demand(&attempt).unwrap().unwrap();
    assert_eq!(demand["ci_steps"], 2);
    assert!(demand["payload"]["ci_task"].is_object());
    let pending = crate::scheduler::pending_plans(store, &f.worker).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].attempt_id, attempt);
    let names: Vec<&str> = pending[0]
        .nodes
        .iter()
        .map(|n| n.node_id.as_str())
        .collect();
    assert_eq!(names, ["step-0", "step-1"]);
    assert_eq!(pending[0].nodes[0].ci_history_key, None);
    assert_eq!(pending[0].nodes[1].ci_history_key.as_ref(), Some(&history));
    // A task of commands has no such number.
    let (_task, other) = f.placed().await;
    let demand = store.placement_demand(&other).unwrap().unwrap();
    assert!(demand.get("ci_steps").is_none());
    let pending = crate::scheduler::pending_plans(store, &f.worker).unwrap();
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[1].nodes[0].node_id.as_str(), "main");
}

/// A run of three tasks of one plan: `first` is queued, `placed` has an
/// attempt, `held` waits for the jobs it needs.
async fn ci_run_of_three(f: &Fx) -> (RunId, TaskId, TaskId, TaskId) {
    let source = SourceId::generate();
    f.c.store()
        .put_source_ref(&source, &Digest::of_bytes(b"manifest"), 1)
        .unwrap();
    let named = |name: &str, hold: bool| {
        let mut spec = ci_spec(hold, 1);
        spec.ci.as_mut().unwrap().task.task_id = name.into();
        spec
    };
    let (run, first, placed, held) = (
        RunId::generate(),
        TaskId::generate(),
        TaskId::generate(),
        TaskId::generate(),
    );
    let tasks = vec![
        (first.clone(), named("ci.yml/first", false)),
        (placed.clone(), named("ci.yml/placed", false)),
        (held.clone(), named("ci.yml/held", true)),
    ];
    f.c.enqueue(run.clone(), source, tasks).await.unwrap();
    let outcome =
        f.c.store()
            .place(
                &placed,
                &f.worker,
                &AttemptId::generate(),
                |_| true,
                |input| demand_of(input, 60_000),
                2,
            )
            .unwrap();
    assert!(matches!(outcome, PlaceOutcome::Placed(_)));
    (run, first, placed, held)
}

#[tokio::test]
async fn a_submission_wakes_the_placer_after_its_tasks_are_committed() {
    let f = fx();
    let mut dispatch = f.c.subscribe_dispatch();
    dispatch.borrow_and_update();
    let (run, ..) = ci_run_of_three(&f).await;
    assert!(dispatch.has_changed().unwrap());
    assert_eq!(f.c.store().ci_run_tasks(&run).unwrap().len(), 3);
    // Many wakes before the placer looks are one change.
    dispatch.borrow_and_update();
    for _ in 0..10 {
        f.c.wake_dispatch();
    }
    assert!(dispatch.has_changed().unwrap());
    dispatch.borrow_and_update();
    assert!(!dispatch.has_changed().unwrap());
}

fn unrunnable_events(store: &CoordinatorStore) -> Vec<(String, String)> {
    store
        .events_after(0, 1000)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == "ci_task_unrunnable")
        .map(|e| {
            (
                e.payload["task"].as_str().unwrap().to_string(),
                e.payload["reason"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

#[tokio::test]
async fn a_ci_run_whose_plan_is_gone_ends_with_the_reason_instead_of_waiting() {
    let f = fx();
    let store = f.c.store();
    let (run, first, placed, held) = ci_run_of_three(&f).await;
    let state = f._dir.path().join("parent");
    let results = state.join("results");

    // The parent has no file of the plan: the run can never go on.
    let pass = crate::ci::advance::advance_runs(store, &state, &results, 7).unwrap();
    assert!(
        pass.faults.is_empty() && pass.released.is_empty(),
        "{pass:?}"
    );
    assert_eq!(pass.failed.len(), 1);
    assert_eq!(pass.failed[0].0, run);
    let why = pass.failed[0].1.clone();
    assert!(why.contains("the frozen plan"), "{why}");
    // What was not placed yet is cancelled, in the order it was made; the
    // task that has an attempt is left to end.
    let cancelled: Vec<&TaskId> = pass.unrunnable.iter().map(|(task, _)| task).collect();
    assert_eq!(cancelled, [&first, &held]);
    assert!(pass.unrunnable.iter().all(|(_, reason)| reason == &why));
    let rows = store.ci_run_tasks(&run).unwrap();
    let row = |task: &TaskId| rows.iter().find(|row| &row.task_id == task).unwrap();
    assert!(row(&first).cancelled && row(&held).cancelled);
    assert!(!row(&placed).cancelled);
    assert_eq!(row(&held).spec["ci"]["unrunnable"], why.as_str());
    assert_eq!(row(&first).spec["ci"]["unrunnable"], why.as_str());
    assert!(row(&placed).spec["ci"].get("unrunnable").is_none());
    assert!(store.queued_tasks(16).unwrap().is_empty());
    // The reason is an event of the run, once per task, and is shown where
    // the task is shown.
    assert_eq!(
        unrunnable_events(store),
        [
            (first.to_string(), why.clone()),
            (held.to_string(), why.clone())
        ]
    );
    let shown = store.query_task(held.clone()).unwrap().unwrap();
    assert_eq!(shown.unrunnable.as_deref(), Some(why.as_str()));
    assert!(shown.cancel_requested_at_ms.is_some());
    // A task is shown with the job of the plan it is, placed or not.
    assert_eq!(shown.plan_task.as_deref(), Some("ci.yml/held"));
    let shown = store.query_task(placed.clone()).unwrap().unwrap();
    assert_eq!(shown.unrunnable, None);
    assert_eq!(shown.plan_task.as_deref(), Some("ci.yml/placed"));
    let page = store.query_tasks(run.clone(), 16, None).unwrap();
    let reasons = page.items.iter().filter(|t| t.unrunnable.is_some()).count();
    assert_eq!(reasons, 2);
    let named = |task: &TaskId| {
        let item = page.items.iter().find(|t| &t.task_id == task).unwrap();
        item.plan_task.clone()
    };
    assert_eq!(named(&held).as_deref(), Some("ci.yml/held"));
    assert_eq!(named(&placed).as_deref(), Some("ci.yml/placed"));
    let lines = crate::service::ci_run::job_lines(store, &state, &results, &run).unwrap();
    let line = |task: &TaskId| lines.iter().find(|line| &line.task_id == task).unwrap();
    assert_eq!(line(&held).reason.as_deref(), Some(why.as_str()));
    assert_eq!(line(&placed).reason, None);
    let text = crate::service::ci_run::render_jobs(&lines);
    assert!(
        text.contains(&format!("ci.yml/held: no_result ({why})")),
        "{text}"
    );

    // Nothing waits any more: the next pass does not see the run, and
    // nothing is written twice.
    assert!(store.ci_waiting_runs(16).unwrap().is_empty());
    let again = crate::ci::advance::advance_runs(store, &state, &results, 8).unwrap();
    assert_eq!(again, crate::ci::advance::Pass::default());
    assert!(crate::ci::advance::fail_run(store, &run, "again", 9)
        .unwrap()
        .is_empty());
    assert_eq!(unrunnable_events(store).len(), 2);
}

#[tokio::test]
async fn a_task_that_left_no_result_shows_why_its_attempt_ended() {
    let f = fx();
    let store = f.c.store();
    let (run, _first, placed, _held) = ci_run_of_three(&f).await;
    let (state, results) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let line = |lines: &[crate::service::ci_run::JobLine]| {
        lines.iter().find(|l| l.task_id == placed).unwrap().clone()
    };
    let before =
        crate::service::ci_run::job_lines(store, state.path(), results.path(), &run).unwrap();
    assert_eq!(line(&before).reason, None);
    let attempt = store
        .ci_run_tasks(&run)
        .unwrap()
        .into_iter()
        .find(|r| r.task_id == placed)
        .and_then(|r| r.attempt)
        .unwrap()
        .attempt_id;
    let why = "agent_prepare_failed: BLOCKED fast-worktree add failed: node: command not found";
    store
        .append_event(
            None,
            Some(&attempt),
            crate::ci::FAILURE_REASON_EVENT,
            &serde_json::json!({ "reason": why }),
            3,
        )
        .unwrap();
    let lines =
        crate::service::ci_run::job_lines(store, state.path(), results.path(), &run).unwrap();
    assert_eq!(line(&lines).reason.as_deref(), Some(why));
    let text = crate::service::ci_run::render_jobs(&lines);
    assert!(
        text.contains(&format!("ci.yml/placed: no_result ({why})")),
        "{text}"
    );
}

#[tokio::test]
async fn a_ci_run_that_only_could_not_be_read_now_is_left_as_it_is_and_tried_again() {
    let f = fx();
    let store = f.c.store();
    let (run, first, _placed, held) = ci_run_of_three(&f).await;
    let state = f._dir.path().join("parent");
    let results = state.join("results");
    // Something that is not a file is where the plan is kept: the read
    // fails, but not because the plan is gone.
    let path = crate::worker::ci_task::plan_path(&state, &Digest::of_bytes(b"plan"));
    std::fs::create_dir_all(&path).unwrap();
    for _ in 0..2 {
        let pass = crate::ci::advance::advance_runs(store, &state, &results, 7).unwrap();
        assert!(pass.failed.is_empty() && pass.unrunnable.is_empty());
        assert_eq!(pass.faults.len(), 1);
        assert_eq!(pass.faults[0].0, run);
        assert!(pass.faults[0].1.contains("the frozen plan"));
        // The plan of a run that waits is kept.
        assert!(pass.plans.contains(&Digest::of_bytes(b"plan")));
    }
    let rows = store.ci_run_tasks(&run).unwrap();
    assert!(rows.iter().all(|row| !row.cancelled));
    assert!(unrunnable_events(store).is_empty());
    assert_eq!(
        store.ci_waiting_runs(16).unwrap(),
        std::slice::from_ref(&run)
    );

    // A file that is there but is not the plan: that will not pass.
    std::fs::remove_dir(&path).unwrap();
    std::fs::write(&path, b"{}").unwrap();
    let pass = crate::ci::advance::advance_runs(store, &state, &results, 8).unwrap();
    assert_eq!(pass.failed.len(), 1);
    assert!(pass.failed[0].1.contains("digest"), "{}", pass.failed[0].1);
    assert!(store.ci_waiting_runs(16).unwrap().is_empty());

    // Only one task, when one is named; one that is cancelled is not
    // cancelled again, and a task of commands is never touched.
    let (other, first_2, _placed_2, held_2) = ci_run_of_three(&f).await;
    let one = store
        .fail_ci_tasks(&other, Some(&held_2), "too large", 9)
        .unwrap();
    assert_eq!(one, std::slice::from_ref(&held_2));
    assert!(store
        .fail_ci_tasks(&other, Some(&held_2), "too large", 9)
        .unwrap()
        .is_empty());
    let rows = store.ci_run_tasks(&other).unwrap();
    let cancelled: Vec<&TaskId> = rows
        .iter()
        .filter(|r| r.cancelled)
        .map(|r| &r.task_id)
        .collect();
    assert_eq!(cancelled, [&held_2]);
    assert_eq!(
        store.fail_ci_tasks(&other, None, "gone", 10).unwrap(),
        [first_2]
    );
    let (plain, _attempt) = f.placed().await;
    let plain_run = store.query_task(plain.clone()).unwrap().unwrap().run_id;
    assert!(store
        .fail_ci_tasks(&plain_run, None, "gone", 11)
        .unwrap()
        .is_empty());
    let _ = (first, held);
}

/// Room at inspect time does not guarantee room when the submit arrives.
struct RefusesCapacity {
    worker: WorkerId,
    submits: AtomicUsize,
}

impl WorkerLink for RefusesCapacity {
    fn call(&self, request: Request) -> LinkFuture<'_> {
        Box::pin(async move {
            match request {
                Request::Inspect(_) => Ok(Response::Inspect(InspectResponse {
                    own_runs_active: None,
                    admission: Some(crate::wire::AdmissionWindow {
                        limit: 1,
                        used: 0,
                        own: 0,
                        foreign: 0,
                    }),
                    traffic: None,
                    preparation_observations: None,
                    capabilities: None,
                    schema_version: SchemaVersion::CURRENT,
                    worker_id: self.worker.clone(),
                    worker_boot_id: WorkerBootId::parse("boot-1").unwrap(),
                    agent_epoch: AgentEpoch(1),
                    snapshot_digest: Digest::of_bytes(b"s"),
                    policy_digest: Digest::of_bytes(b"p"),
                    active_task: 0,
                    prefetch_pending: 0,
                    max_active_task: 1,
                    prefetch_per_worker: 0,
                    disk_free_bytes: 1,
                    draining: false,
                })),
                Request::GetAttempt(_) => Err(LinkError::Remote(ApiError::new(
                    ErrorCode::NotFound,
                    "absent",
                ))),
                Request::SubmitAttempt(_) => {
                    self.submits.fetch_add(1, Ordering::SeqCst);
                    Err(LinkError::Remote(ApiError::overloaded(
                        OverloadedReason::Capacity,
                        "full",
                    )))
                }
                _ => panic!("unexpected request: {request:?}"),
            }
        })
    }
}

/// A worker that answers every submit with `BLOCKED/environment_mismatch`
/// and `message`.
struct RefusesEnvironment {
    worker: WorkerId,
    message: &'static str,
}

impl WorkerLink for RefusesEnvironment {
    fn call(&self, request: Request) -> LinkFuture<'_> {
        Box::pin(async move {
            match request {
                Request::Inspect(_) => Ok(Response::Inspect(InspectResponse {
                    own_runs_active: None,
                    admission: None,
                    traffic: None,
                    preparation_observations: None,
                    capabilities: None,
                    schema_version: SchemaVersion::CURRENT,
                    worker_id: self.worker.clone(),
                    worker_boot_id: WorkerBootId::parse("boot-1").unwrap(),
                    agent_epoch: AgentEpoch(1),
                    snapshot_digest: Digest::of_bytes(b"s"),
                    policy_digest: Digest::of_bytes(b"p"),
                    active_task: 0,
                    prefetch_pending: 0,
                    max_active_task: 1,
                    prefetch_per_worker: 0,
                    disk_free_bytes: 1,
                    draining: false,
                })),
                Request::GetAttempt(_) => Err(LinkError::Remote(ApiError::new(
                    ErrorCode::NotFound,
                    "absent",
                ))),
                Request::SubmitAttempt(_) => Err(LinkError::Remote(ApiError::blocked(
                    crate::error::BlockedReason::EnvironmentMismatch,
                    self.message,
                ))),
                _ => panic!("unexpected request: {request:?}"),
            }
        })
    }
}

/// Two identical refusals of a submit retire the attempt; returns the
/// reason of the retire and the workers the task is then left out of.
async fn retire_after_two_refusals(
    message: &'static str,
) -> (Option<String>, std::collections::BTreeSet<WorkerId>) {
    let f = fx();
    let (task, attempt) = f.placed().await;
    let link = Arc::new(RefusesEnvironment {
        worker: f.worker.clone(),
        message,
    });
    f.c.try_attach(f.worker.clone(), link).unwrap();
    let reason = || {
        f.c.store()
            .live_attempt(&f.worker, &attempt)
            .unwrap()
            .and_then(|a| a.retire_reason)
    };
    for _ in 0..4 {
        f.c.tick().await.unwrap();
        if reason().is_some() {
            break;
        }
    }
    // The worker confirms the retire: the tombstone then counts.
    let why = reason();
    if why.is_some() {
        f.c.store()
            .finish_retire(&attempt, REASON_SUBMIT_REFUSED, 1)
            .unwrap();
    }
    let excluded = f.c.refused_by(&task).await.unwrap();
    (why, excluded)
}

#[tokio::test]
async fn a_drifted_worker_taking_an_attempt_off_leaves_no_exclusion() {
    let (reason, excluded) =
        retire_after_two_refusals(crate::toolchain::identity_failure::CONTEXT_CHANGED).await;
    assert_eq!(reason.as_deref(), Some(scheduler::REASON_WORKER_DRIFTED));
    assert!(excluded.is_empty(), "{excluded:?}");
}

#[tokio::test]
async fn a_worker_that_refuses_the_task_itself_stays_excluded() {
    let (reason, excluded) =
        retire_after_two_refusals("worker capabilities changed or unmet: profile tool node").await;
    assert_eq!(reason.as_deref(), Some(scheduler::REASON_WORKER_CANNOT_RUN));
    assert_eq!(excluded.len(), 1);
}

#[tokio::test]
async fn a_capacity_refusal_during_follow_survives_until_the_next_inspect() {
    let f = fx();
    let (_, attempt) = f.placed().await;
    let link = Arc::new(RefusesCapacity {
        worker: f.worker.clone(),
        submits: AtomicUsize::new(0),
    });
    f.c.try_attach(f.worker.clone(), link.clone()).unwrap();
    let report = f.c.tick().await.unwrap();
    assert_eq!(report.retired, vec![attempt]);
    assert_eq!(link.submits.load(Ordering::SeqCst), 1);
    assert!(f.c.refused_for_capacity().contains(&f.worker));

    // Observe the next inspect before dispatch can submit anything new.
    f.c.follow(
        f.worker.clone(),
        link.clone(),
        Instant::now() + Duration::from_secs(30),
        &Mutex::default(),
    )
    .await
    .unwrap();
    assert!(!f.c.refused_for_capacity().contains(&f.worker));
    assert_eq!(link.submits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn close_unstored_preserves_a_serialized_in_place_task() {
    let f = fx();
    let input = TaskSpec {
        in_place: true,
        ..spec()
    };
    assert_eq!(serde_json::to_value(&input).unwrap()["in_place"], true);
    let (_, attempt) = f.placed_spec(input).await;
    assert!(!f
        .c
        .store()
        .close_unstored(
            &attempt,
            REASON_CAPACITY_REFUSED,
            (
                EVENT_SUBMIT_REFUSED_CAPACITY,
                &json!({"reason": "capacity"})
            ),
            3,
        )
        .unwrap());
    let stored = f.c.store().get_attempt(&attempt).unwrap().unwrap();
    assert!(!stored.retired && stored.termination.is_none());
    assert!(f.c.store().retire_tombstone(&attempt).unwrap().is_none());
}

#[tokio::test]
async fn in_place_capacity_retries_keep_the_attempt_and_deduplicate_events() {
    let f = fx();
    let (_, attempt) = f
        .placed_spec(TaskSpec {
            in_place: true,
            ..spec()
        })
        .await;
    let link = Arc::new(RefusesCapacity {
        worker: f.worker.clone(),
        submits: AtomicUsize::new(0),
    });
    f.c.try_attach(f.worker.clone(), link.clone()).unwrap();
    for sent in 1..=4 {
        let report = f.c.tick().await.unwrap();
        assert!(report.retired.is_empty() && report.settled.is_empty() && report.placed.is_empty());
        assert_eq!(link.submits.load(Ordering::SeqCst), sent);
        let live = f.c.store().live_attempts(Some(&f.worker)).unwrap();
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].record.attempt_id, attempt);
        assert!(live[0].retire_reason.is_none());
        assert_eq!(
            f.c.store()
                .events_of(&attempt, "submit_deferred")
                .unwrap()
                .len(),
            1
        );
    }
    assert!(f.c.store().retire_tombstone(&attempt).unwrap().is_none());
}

/// A worker that refuses every submit with `INPUT_MISSING` and keeps a
/// `ready` the test fills, as the delivery loop does.
#[derive(Default)]
struct Missing {
    calls: AtomicUsize,
    ready: std::sync::Mutex<Vec<super::input_gate::ReadyInput>>,
}

impl WorkerLink for Missing {
    fn placement_inputs(&self) -> Option<super::input_gate::PlacementInputs> {
        Some(super::input_gate::PlacementInputs {
            generation: 1,
            ready: self.ready.lock().unwrap().clone(),
            identity: None,
        })
    }
    fn withdraw_input(&self, source: &SourceId) {
        self.ready
            .lock()
            .unwrap()
            .retain(|i| &i.source_id != source);
    }
    fn call(&self, request: Request) -> LinkFuture<'_> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let source = match &request {
            Request::SubmitAttempt(r) => r.payload.source_id.to_string(),
            _ => String::new(),
        };
        Box::pin(async move {
            Err(LinkError::Remote(crate::error::ApiError::input_missing(
                source,
                Vec::new(),
                "not here",
            )))
        })
    }
}

#[tokio::test]
async fn a_full_round_keeps_the_first_unplaced_task_at_the_head() {
    let f = fx();
    let run = RunId::generate();
    let source = SourceId::generate();
    let manifest_digest = spec().manifest_digest;
    f.c.store()
        .put_source_ref(&source, &manifest_digest, 1)
        .unwrap();
    f.c.enqueue(
        run.clone(),
        source.clone(),
        vec![(TaskId::generate(), spec()), (TaskId::generate(), spec())],
    )
    .await
    .unwrap();
    let link = Arc::new(Missing::default());
    link.ready
        .lock()
        .unwrap()
        .push(super::input_gate::ReadyInput {
            run_id: run,
            source_id: source,
            manifest_digest,
        });
    f.c.attach(f.worker.clone(), link).await;
    let mut round = Round::new(
        [f.worker.clone()].into(),
        Vec::new(),
        Instant::now() + Duration::from_secs(1),
    );
    round.close(&f.worker, Exclusion::Full);
    let mut report = TickReport::default();
    f.c.dispatch(&mut round, &mut report, &Mutex::new(Vec::new()))
        .await
        .unwrap();
    assert!(report.placed.is_empty());
    assert!(f.c.input_cursor.lock().unwrap().is_none());
}

/// Spec 25.8 5b (b), (g)5: an attempt refused with `INPUT_MISSING` loses its
/// input from the worker's `ready` and is not sent again, on either path,
/// however many times it is looked at, until `ready` holds it again. Only
/// the refusals after `ready` came back count; the third retires it with
/// `input_missing`.
#[tokio::test]
async fn input_missing_withholds_the_attempt_until_its_input_is_ready_again() {
    let f = fx();
    let link = Arc::new(Missing::default());
    let attached: Attached = link.clone();
    f.c.attach(f.worker.clone(), attached.clone()).await;
    let (task, attempt) = f.placed().await;
    let live = |f: &Fx| {
        f.c.store()
            .live_attempt(&f.worker, &attempt)
            .unwrap()
            .unwrap()
    };
    let payload = live(&f).placement.unwrap().demand["payload"].clone();
    let input = super::input_gate::ReadyInput {
        run_id: RunId::parse(payload["run_id"].as_str().unwrap()).unwrap(),
        source_id: SourceId::parse(payload["source_id"].as_str().unwrap()).unwrap(),
        manifest_digest: Digest::of_bytes(b"manifest"),
    };
    macro_rules! send {
        () => {{
            let mut report = TickReport::default();
            f.c.send_placed(&f.worker, &*link, &attached, &attempt, &mut report)
                .await
                .unwrap()
        }};
    }
    // The resend of a placed attempt (the tick's `Step::Submit`).
    macro_rules! resend {
        () => {{
            let mut report = TickReport::default();
            let placed = live(&f);
            f.c.submit(&*link, &placed, &mut report, &attached)
                .await
                .unwrap()
        }};
    }
    let calls = || link.calls.load(Ordering::SeqCst);
    let retired = |f: &Fx| live(f).retire_reason;
    link.ready.lock().unwrap().push(input.clone());

    // Refused the first time: `ready` loses the input; nothing counts.
    assert_eq!(send!(), Sent::NotTaken);
    assert_eq!(calls(), 1);
    assert!(link.ready.lock().unwrap().is_empty());
    for _ in 0..5 {
        assert_eq!(send!(), Sent::Withheld);
        assert_eq!(resend!(), Sent::Withheld);
    }
    assert_eq!(calls(), 1, "nothing is sent while ready is not back");
    assert_eq!(retired(&f), None);

    // Each time `ready` comes back the attempt is sent; the third refusal
    // after that retires it.
    for round in 1..=3 {
        link.ready.lock().unwrap().push(input.clone());
        let sent = if round % 2 == 0 { resend!() } else { send!() };
        assert_eq!(sent, Sent::NotTaken);
        assert_eq!(calls(), 1 + round);
        if round < 3 {
            assert_eq!(retired(&f), None, "round {round}");
            assert_eq!(resend!(), Sent::Withheld);
        }
    }
    assert_eq!(
        retired(&f).as_deref(),
        Some(scheduler::REASON_WORKER_CANNOT_RUN)
    );
    assert_excluded_for_input(&f, &attempt, &task, "refused_three_times").await;
    // Each mark wrote why the attempt waits, on its run.
    let waits = f.c.store().events_of(&attempt, EVENT_INPUT_WAIT).unwrap();
    assert_eq!(waits.len(), 3, "{waits:?}");
}

/// The exclusion of an attempt taken off for its input: the worker event
/// says why, and once the retire is confirmed the task's next placement
/// leaves that worker out (review M2).
async fn assert_excluded_for_input(f: &Fx, attempt: &AttemptId, task: &TaskId, why: &str) {
    let ev =
        f.c.store()
            .events_of(attempt, scheduler::EVENT_WORKER_EXCLUDED)
            .unwrap();
    assert_eq!(ev.len(), 1, "{ev:?}");
    let text = format!("{ev:?}");
    assert!(
        text.contains(REASON_INPUT_MISSING) && text.contains(why),
        "{text}"
    );
    f.c.store().confirm_retire(attempt, wall_ms()).unwrap();
    let out = f.c.refused_by(task).await.unwrap();
    assert!(out.contains(&f.worker), "{out:?}");
}

async fn missing_fx() -> (Fx, Arc<Missing>, Attached, TaskId, AttemptId) {
    let f = fx();
    let link = Arc::new(Missing::default());
    let attached: Attached = link.clone();
    f.c.attach(f.worker.clone(), attached.clone()).await;
    let (task, attempt) = f.placed().await;
    (f, link, attached, task, attempt)
}

/// Review M1: a marked attempt whose input never comes back to `ready` is
/// taken off its worker after [`INPUT_WAIT`], not withheld forever.
#[tokio::test]
async fn input_missing_mark_expires_when_ready_never_returns() {
    let (f, link, attached, task, attempt) = missing_fx().await;
    let send = || async {
        let mut report = TickReport::default();
        f.c.send_placed(&f.worker, &*link, &attached, &attempt, &mut report)
            .await
            .unwrap()
    };
    assert_eq!(send().await, Sent::NotTaken);
    assert_eq!(send().await, Sent::Withheld);
    assert_eq!(
        f.c.store()
            .events_of(&attempt, EVENT_INPUT_WAIT)
            .unwrap()
            .len(),
        1
    );
    {
        let mut marks = f.c.input_missing.lock().unwrap();
        let mark = marks.get_mut(&attempt).unwrap();
        mark.marked = Instant::now()
            .checked_sub(INPUT_WAIT + Duration::from_secs(1))
            .unwrap();
    }
    assert_eq!(send().await, Sent::NotTaken);
    assert!(f.c.input_missing.lock().unwrap().is_empty());
    assert_eq!(link.calls.load(Ordering::SeqCst), 1, "not sent again");
    assert_excluded_for_input(&f, &attempt, &task, "not_delivered_again").await;
}

/// Review L3: a mark goes once its attempt is no longer live (here
/// cancelled), at the next placement pass; on overflow the oldest goes.
#[tokio::test]
async fn input_missing_marks_are_pruned_and_the_oldest_evicted() {
    let (f, link, attached, _task, attempt) = missing_fx().await;
    let mut report = TickReport::default();
    f.c.send_placed(&f.worker, &*link, &attached, &attempt, &mut report)
        .await
        .unwrap();
    assert!(f.c.input_missing.lock().unwrap().contains_key(&attempt));
    f.c.store().request_cancel(&attempt, wall_ms()).unwrap();
    f.c.prune_missing().await.unwrap();
    assert!(f.c.input_missing.lock().unwrap().is_empty());

    let (run, source) = (RunId::generate(), SourceId::generate());
    let ids: Vec<AttemptId> = (0..=INPUT_MISSING_MARKS)
        .map(|_| AttemptId::generate())
        .collect();
    for id in &ids {
        f.c.refused_for_input(id, run.clone(), source.clone());
    }
    let marks = f.c.input_missing.lock().unwrap();
    assert_eq!(marks.len(), INPUT_MISSING_MARKS);
    assert!(!marks.contains_key(&ids[0]), "the oldest goes");
    assert!(ids[1..].iter().all(|id| marks.contains_key(id)));
}

/// A worker that reports these tools in its capabilities.
struct Reports {
    worker: WorkerId,
    tools: Vec<&'static str>,
}

impl WorkerLink for Reports {
    fn call(&self, request: Request) -> LinkFuture<'_> {
        Box::pin(async move {
            use crate::toolchain::capability::{ToolObservation, WorkerCapabilities, FEATURE};
            let Request::Inspect(_) = request else {
                return Err(LinkError::Unconfirmed);
            };
            let known = self
                .tools
                .iter()
                .filter(|t| crate::toolchain::capability::TOOLS.contains(t));
            let tools = known.map(|t| {
                let seen = ToolObservation::Available {
                    version: "1.0.0".into(),
                    identity: Digest::of_bytes(t.as_bytes()),
                };
                (t.to_string(), seen)
            });
            Ok(Response::Inspect(InspectResponse {
                own_runs_active: None,
                admission: None,
                traffic: None,
                preparation_observations: None,
                capabilities: Some(WorkerCapabilities {
                    disk_free_bytes: None,
                    cpu_cores: None,
                    memory_bytes: None,
                    resource_budget: None,
                    schema_version: 1,
                    os: "macos".into(),
                    arch: "aarch64".into(),
                    profile: "default".into(),
                    profile_digest: Digest::of_bytes(b"definition"),
                    execution_uid: 1,
                    protocol_versions: vec![1],
                    profile_fingerprint: Digest::of_bytes(b"p"),
                    tools: tools.collect(),
                    features: [
                        FEATURE.into(),
                        crate::toolchain::capability::SETUP_TOOLS_FEATURE.into(),
                    ]
                    .into(),
                    rustup: Vec::new(),
                    installs: Vec::new(),
                    path_tools: self
                        .tools
                        .iter()
                        .filter(|t| crate::toolchain::capability::path_tool_name(t))
                        .map(|t| t.to_string())
                        .collect(),
                }),
                schema_version: SchemaVersion::CURRENT,
                worker_id: self.worker.clone(),
                worker_boot_id: WorkerBootId::parse("boot-1").unwrap(),
                agent_epoch: AgentEpoch(1),
                snapshot_digest: Digest::of_bytes(b"s"),
                policy_digest: Digest::of_bytes(b"p"),
                active_task: 0,
                prefetch_pending: 0,
                max_active_task: 1,
                prefetch_per_worker: 0,
                disk_free_bytes: 1,
                draining: false,
            }))
        })
    }
}

/// A run whose preparation runs a tool no worker reports is refused at
/// submit with the reason, instead of waiting unplaced (spec 22.1).
#[tokio::test]
async fn preparation_no_worker_reports_is_refused_with_what_each_lacks() {
    use crate::toolchain::capability::ExecutionRequirements;
    let f = fx();
    let node: Vec<String> = vec!["node".into(), "npm".into()];
    let prepare = ExecutionRequirements::default()
        .with_prepare(&node)
        .unwrap();
    // Requirements without a preparation tool ask no worker.
    f.c.check_preparation(ExecutionRequirements::default())
        .await
        .unwrap();
    // No worker at all: nothing can prepare.
    assert!(f.c.check_preparation(prepare.clone()).await.is_err());
    let mini = Arc::new(Reports {
        worker: f.worker.clone(),
        tools: vec!["cargo", "rustc"],
    });
    f.c.try_attach(f.worker.clone(), mini).unwrap();
    let refused = f.c.check_preparation(prepare.clone()).await.unwrap_err();
    assert_eq!(refused.code, ErrorCode::Blocked);
    assert!(refused.message.contains("node, npm"), "{}", refused.message);
    assert!(
        refused.message.contains(&f.worker.to_string())
            && refused.message.contains("Prepare(\"node\") unavailable"),
        "{}",
        refused.message
    );
    let studio = WorkerId::parse("studio").unwrap();
    let link = Arc::new(Reports {
        worker: studio.clone(),
        tools: vec!["node", "npm"],
    });
    f.c.try_attach(studio, link).unwrap();
    f.c.check_preparation(prepare).await.unwrap();
}

/// A worker whose report goes through the hello negotiation of this build
/// (`WorkerIdentity::response`), as a connected worker's does.
struct Negotiates {
    worker: WorkerId,
    engine: bool,
    /// A feature this worker (an older build) neither offers nor reports.
    lacks: Option<&'static str>,
}

impl WorkerLink for Negotiates {
    fn call(&self, request: Request) -> LinkFuture<'_> {
        Box::pin(async move {
            use crate::protocol::hello::*;
            let reports = Reports {
                worker: self.worker.clone(),
                tools: vec![],
            };
            let Response::Inspect(mut r) = reports.call(request).await? else {
                return Err(LinkError::Unconfirmed);
            };
            let mut report = r.capabilities.take().unwrap();
            if self.engine {
                report
                    .features
                    .insert(crate::toolchain::capability::DOCKER_ENGINE_FEATURE.into());
            }
            // a current build reports `origin_base_v1`
            let origin_base = crate::toolchain::capability::ORIGIN_BASE_FEATURE;
            if self.lacks != Some(origin_base) {
                report.features.insert(origin_base.into());
            }
            let ours: Vec<String> = SUPPORTED_FEATURES
                .iter()
                .filter(|f| Some(**f) != self.lacks)
                .map(|f| f.to_string())
                .collect();
            let cluster = crate::ids::ClusterId::generate();
            let local = LocalHello {
                cluster_id: cluster.clone(),
                versions: PROTOCOL_VERSIONS.to_vec(),
                features: ours.clone(),
                required_features: vec![],
            };
            let offered = crate::wire::HelloRequest {
                schema_version: SchemaVersion::CURRENT,
                request_id: RequestId::generate(),
                cluster_id: cluster,
                coordinator_id: crate::ids::CoordinatorId::generate(),
                coordinator_epoch: crate::ids::CoordinatorEpoch(1),
                protocol_versions: PROTOCOL_VERSIONS.to_vec(),
                features: ours,
            };
            let negotiated = negotiate(&local, &offered).unwrap();
            let identity = WorkerIdentity {
                capabilities: Some(report),
                worker_id: self.worker.clone(),
                worker_boot_id: WorkerBootId::parse("boot-1").unwrap(),
                agent_epoch: AgentEpoch(1),
                profile: "default".into(),
                profile_fingerprint: Digest::of_bytes(b"p"),
                coordinator_epoch: crate::ids::CoordinatorEpoch(1),
            };
            r.capabilities = identity.response(&negotiated, String::new()).capabilities;
            Ok(Response::Inspect(r))
        })
    }
}

/// A task with service containers is placed on a worker whose negotiated
/// report carries `docker_engine_v1`, and is refused while none does.
#[tokio::test]
async fn a_task_with_services_needs_a_worker_that_negotiated_the_docker_engine() {
    use crate::toolchain::capability::{ExecutionRequirements, Requirement};
    let f = fx();
    let services = ExecutionRequirements {
        profile: None,
        requires: vec![Requirement::Feature(
            crate::toolchain::capability::DOCKER_ENGINE_FEATURE.into(),
        )],
    };
    f.c.try_attach(
        f.worker.clone(),
        Arc::new(Negotiates {
            worker: f.worker.clone(),
            engine: false,
            lacks: None,
        }),
    )
    .unwrap();
    let refused = f.c.check_preparation(services.clone()).await.unwrap_err();
    assert_eq!(refused.code, ErrorCode::Blocked);
    assert!(
        refused.message.contains("service containers"),
        "{}",
        refused.message
    );
    let studio = WorkerId::parse("studio").unwrap();
    f.c.try_attach(
        studio.clone(),
        Arc::new(Negotiates {
            worker: studio,
            engine: true,
            lacks: None,
        }),
    )
    .unwrap();
    f.c.check_preparation(services).await.unwrap();
}

/// A task of a source that records an origin base is refused while only an
/// older worker (without `origin_base_v1`) is attached, and is placed once a
/// worker that reports it is there.
#[tokio::test]
async fn a_task_with_an_origin_base_needs_a_worker_that_reports_it() {
    use crate::toolchain::capability::{ExecutionRequirements, Requirement, ORIGIN_BASE_FEATURE};
    let f = fx();
    let source = ExecutionRequirements {
        profile: None,
        requires: vec![Requirement::Feature(ORIGIN_BASE_FEATURE.into())],
    };
    f.c.try_attach(
        f.worker.clone(),
        Arc::new(Negotiates {
            worker: f.worker.clone(),
            engine: false,
            lacks: Some(ORIGIN_BASE_FEATURE),
        }),
    )
    .unwrap();
    let refused = f.c.check_preparation(source.clone()).await.unwrap_err();
    assert_eq!(refused.code, ErrorCode::Blocked);
    assert!(
        refused.message.contains("origin base"),
        "{}",
        refused.message
    );
    let current = WorkerId::parse("current").unwrap();
    f.c.try_attach(
        current.clone(),
        Arc::new(Negotiates {
            worker: current,
            engine: false,
            lacks: None,
        }),
    )
    .unwrap();
    f.c.check_preparation(source).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn preparation_uses_an_answering_worker_while_another_inspection_is_pending() {
    struct Pending;
    impl WorkerLink for Pending {
        fn call(&self, _: Request) -> LinkFuture<'_> {
            Box::pin(std::future::pending())
        }
    }
    let f = fx();
    f.c.try_attach(f.worker.clone(), Arc::new(Pending)).unwrap();
    let worker = WorkerId::parse("w-b").unwrap();
    f.c.try_attach(
        worker.clone(),
        Arc::new(Reports {
            worker,
            tools: vec!["npm"],
        }),
    )
    .unwrap();
    let requirements = crate::toolchain::capability::ExecutionRequirements::default()
        .with_prepare(&["npm".into()])
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), f.c.check_preparation(requirements))
        .await
        .expect("a responsive worker must not wait behind an unresponsive one")
        .unwrap();
}

#[tokio::test]
async fn preparation_does_not_mark_a_task_unplaceable_after_a_lost_reply() {
    let f = fx();
    f.c.try_attach(f.worker.clone(), Arc::new(Silent::default()))
        .unwrap();
    let requirements = crate::toolchain::capability::ExecutionRequirements::default()
        .with_prepare(&["npm".into()])
        .unwrap();
    let error = f.c.check_preparation(requirements).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::CommunicationUnknown);
    assert!(error.blocked_reason.is_none());
}

/// A task whose setup step installs a tool no worker has is refused with
/// what is missing; a worker with it on its PATH serves it (spec 22.1).
#[tokio::test]
async fn setup_tools_no_worker_has_are_refused_with_the_reason() {
    use crate::toolchain::capability::{ExecutionRequirements, Requirement};
    let f = fx();
    let setup = ExecutionRequirements {
        profile: None,
        requires: vec![Requirement::Setup("cargo-llvm-cov".into())],
    };
    let mini = Arc::new(Reports {
        worker: f.worker.clone(),
        tools: vec!["cargo", "cargo-schemata"],
    });
    f.c.try_attach(f.worker.clone(), mini).unwrap();
    let refused = f.c.check_preparation(setup.clone()).await.unwrap_err();
    assert_eq!(refused.code, ErrorCode::Blocked);
    assert!(
        refused
            .message
            .starts_with("the job's setup steps install cargo-llvm-cov: no worker reports them"),
        "{}",
        refused.message
    );
    assert!(
        refused
            .message
            .contains("cargo install --locked cargo-llvm-cov"),
        "{}",
        refused.message
    );
    let studio = WorkerId::parse("studio").unwrap();
    let link = Arc::new(Reports {
        worker: studio.clone(),
        tools: vec!["cargo", "cargo-llvm-cov"],
    });
    f.c.try_attach(studio, link).unwrap();
    f.c.check_preparation(setup).await.unwrap();
}

/// Spec 配置の手順 1: a submission is queued, so placed, longest job first
/// by what the same jobs took when they last succeeded; a job never
/// measured keeps the workflow's order after them.
#[tokio::test]
async fn a_ci_run_is_queued_longest_job_first() {
    let f = fx();
    let source = SourceId::generate();
    let store = f.c.store();
    store
        .put_source_ref(&source, &Digest::of_bytes(b"manifest"), 1)
        .unwrap();
    let job = |key: &str| {
        let mut spec = ci_spec(false, 1);
        spec.ci.as_mut().unwrap().duration_key = Some(Digest::of_bytes(key.as_bytes()));
        spec
    };
    let now = wall_ms();
    let earlier: Vec<_> = [("short", 1_000), ("long", 9_000)]
        .into_iter()
        .map(|(key, took)| (TaskId::generate(), job(key), took))
        .collect();
    f.c.enqueue(
        RunId::generate(),
        source.clone(),
        earlier
            .iter()
            .map(|(task, spec, _)| (task.clone(), spec.clone()))
            .collect(),
    )
    .await
    .unwrap();
    for (task, _, took) in &earlier {
        let a = store
            .create_attempt(
                crate::storage::NewAttempt {
                    attempt_id: AttemptId::generate(),
                    task_id: task.clone(),
                    worker_id: f.worker.clone(),
                    payload_hash: crate::ids::PayloadHash::parse(&format!(
                        "sha256:{}",
                        "a".repeat(64)
                    ))
                    .unwrap(),
                    permit_id: None,
                },
                now,
            )
            .unwrap();
        for s in [
            AttemptState::Preparing,
            AttemptState::Ready,
            AttemptState::Starting,
            AttemptState::Active,
            AttemptState::Finalizing,
        ] {
            store.transition_attempt(&a.attempt_id, s, now).unwrap();
        }
        let done = crate::state::Termination::new(
            crate::state::Outcome::Succeeded,
            Some(crate::state::Exit::Code(0)),
            None,
        )
        .unwrap();
        store
            .finalize_attempt(&a.attempt_id, done, now + took)
            .unwrap();
    }
    let (short, new, long) = (TaskId::generate(), TaskId::generate(), TaskId::generate());
    f.c.enqueue(
        RunId::generate(),
        source,
        vec![
            (short.clone(), job("short")),
            (new.clone(), job("new")),
            (long.clone(), job("long")),
        ],
    )
    .await
    .unwrap();
    let queued: Vec<TaskId> = store
        .queued_tasks(16)
        .unwrap()
        .into_iter()
        .map(|t| t.task_id)
        .collect();
    assert_eq!(queued, [long, short, new]);
}

/// [`Reports`] on a connection that negotiated CI tasks.
struct CiReports(Reports);

impl WorkerLink for CiReports {
    fn ci_task_negotiated(&self) -> bool {
        true
    }
    fn call(&self, request: Request) -> LinkFuture<'_> {
        self.0.call(request)
    }
}

/// One tick with a CI task that requires `requires` on the one connected
/// worker (macos, aarch64, no Docker engine), and `configured` as the
/// configuration's workers: the reason the task failed with, if it did, and
/// the `unmet` lines it waited with.
async fn ci_task_after_a_tick(
    requires: Vec<crate::toolchain::capability::Requirement>,
    configured: &[&str],
) -> (Option<String>, serde_json::Value) {
    ci_task_after_a_tick_on(true, requires, configured).await
}

/// [`ci_task_after_a_tick`], on a connection that negotiated CI tasks or
/// not (`negotiated`).
async fn ci_task_after_a_tick_on(
    negotiated: bool,
    requires: Vec<crate::toolchain::capability::Requirement>,
    configured: &[&str],
) -> (Option<String>, serde_json::Value) {
    let f = fx();
    let reports = Reports {
        worker: f.worker.clone(),
        tools: vec![],
    };
    let link: Arc<dyn WorkerLink> = match negotiated {
        true => Arc::new(CiReports(reports)),
        false => Arc::new(reports),
    };
    f.c.try_attach(f.worker.clone(), link).unwrap();
    f.c.set_configured_workers(
        configured
            .iter()
            .map(|w| WorkerId::parse(w).unwrap())
            .collect(),
    );
    let source = SourceId::generate();
    f.c.store()
        .put_source_ref(&source, &Digest::of_bytes(b"manifest"), 1)
        .unwrap();
    let mut task = ci_spec(false, 1);
    task.requirements = crate::toolchain::capability::ExecutionRequirements {
        profile: None,
        requires,
    };
    let run = RunId::generate();
    f.c.enqueue(run.clone(), source, vec![(TaskId::generate(), task)])
        .await
        .unwrap();
    f.c.tick().await.unwrap();
    let rows = f.c.store().ci_run_tasks(&run).unwrap();
    let failed = rows[0].spec["ci"]["unrunnable"]
        .as_str()
        .map(str::to_string);
    let waiting =
        f.c.store()
            .events_after(0, 1000)
            .unwrap()
            .into_iter()
            .rfind(|e| e.kind == "task_waiting")
            .map(|e| e.payload["decision"]["excluded"][0]["unmet"].clone())
            .unwrap_or_default();
    (failed, waiting)
}

/// A CI task every configured worker leaves out for good fails with each
/// worker and what it lacks, instead of waiting for ever.
#[tokio::test]
async fn a_ci_task_no_configured_worker_can_ever_take_fails_with_what_they_lack() {
    use crate::toolchain::capability::Requirement;
    let (failed, waiting) =
        ci_task_after_a_tick(vec![Requirement::Os("linux".into())], &["w-a"]).await;
    assert_eq!(waiting, serde_json::json!(["Os(\"linux\") unavailable"]));
    assert_eq!(
        failed.as_deref(),
        Some("no compatible worker: w-a: Os(\"linux\") unavailable")
    );
}

/// The same task waits while a configured worker is not connected: that one
/// may have what it lacks.
#[tokio::test]
async fn a_ci_task_waits_while_a_configured_worker_is_not_connected() {
    use crate::toolchain::capability::Requirement;
    let (failed, waiting) =
        ci_task_after_a_tick(vec![Requirement::Os("linux".into())], &["w-a", "w-off"]).await;
    assert_eq!(failed, None);
    // The member it waits for is named first.
    assert_eq!(
        waiting,
        serde_json::json!([crate::scheduler::decide::NOT_CONNECTED])
    );
}

/// A task with services waits while no Docker engine answers: the engine is
/// a live observation, and the task is placed once one answers again.
#[tokio::test]
async fn a_ci_task_with_services_waits_for_a_docker_engine() {
    use crate::toolchain::capability::{Requirement, DOCKER_ENGINE_FEATURE};
    let (failed, waiting) = ci_task_after_a_tick(
        vec![Requirement::Feature(DOCKER_ENGINE_FEATURE.into())],
        &["w-a"],
    )
    .await;
    assert_eq!(failed, None);
    assert!(
        waiting[0]
            .as_str()
            .is_some_and(|line| line.starts_with(DOCKER_ENGINE_FEATURE)),
        "{waiting}"
    );
}

/// A worker whose build has not negotiated CI tasks yet keeps the task
/// waiting: in a rolling upgrade it gains the feature.
#[tokio::test]
async fn a_ci_task_waits_for_a_worker_of_an_older_build() {
    let (failed, waiting) = ci_task_after_a_tick_on(false, vec![], &["w-a"]).await;
    assert_eq!(failed, None);
    assert_eq!(
        waiting,
        serde_json::json!([crate::coordinator::policy::CI_TASK_UNMET])
    );
}

/// The preview of a CI task requiring `requires` on two connected workers,
/// `w-a` (no tools) and `w-node` (node), with `w-off` configured but not
/// connected; then what one tick of the placement of the same task left out.
async fn preview_then_tick(
    requires: Vec<crate::toolchain::capability::Requirement>,
) -> (crate::ci::placement::Placement, serde_json::Value) {
    let f = fx();
    let node = WorkerId::parse("w-node").unwrap();
    for (worker, tools) in [(f.worker.clone(), vec![]), (node.clone(), vec!["node"])] {
        let link = CiReports(Reports {
            worker: worker.clone(),
            tools,
        });
        f.c.try_attach(worker, Arc::new(link)).unwrap();
    }
    f.c.set_configured_workers(
        ["w-a", "w-node", "w-off"]
            .iter()
            .map(|w| WorkerId::parse(w).unwrap())
            .collect(),
    );
    let mut task = ci_spec(false, 1);
    task.requirements = crate::toolchain::capability::ExecutionRequirements {
        profile: None,
        requires,
    };
    let preview =
        f.c.placement_preview(vec![("ci.yml/build".into(), task.clone())])
            .await
            .unwrap();
    let source = SourceId::generate();
    f.c.store()
        .put_source_ref(&source, &Digest::of_bytes(b"manifest"), 1)
        .unwrap();
    f.c.enqueue(RunId::generate(), source, vec![(TaskId::generate(), task)])
        .await
        .unwrap();
    f.c.tick().await.unwrap();
    let excluded =
        f.c.store()
            .events_after(0, 1000)
            .unwrap()
            .into_iter()
            .rfind(|e| e.kind == "task_waiting")
            .map(|e| e.payload["decision"]["excluded"].clone())
            .unwrap();
    (preview, excluded)
}

fn excluded_why(excluded: &serde_json::Value, worker: &str) -> (String, serde_json::Value) {
    let entry = excluded
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["worker_id"] == worker)
        .unwrap_or_else(|| panic!("{worker} not in {excluded}"));
    (
        entry["why"].as_str().unwrap().to_string(),
        entry.get("unmet").cloned().unwrap_or(serde_json::json!([])),
    )
}

/// `ci plan --placement` answers what a placement of the same task decides:
/// the worker without node is left out for the same reasons, the one with
/// node is not left out for its capabilities, and a configured worker that
/// is not connected is listed offline (spec 22.1).
#[tokio::test]
async fn the_placement_preview_agrees_with_the_placement_of_a_tick() {
    use crate::ci::placement::{Answer, MemberState};
    use crate::toolchain::capability::Requirement;
    let (preview, excluded) = preview_then_tick(vec![Requirement::Tool("node".into())]).await;
    let states: Vec<_> = preview
        .members
        .iter()
        .map(|m| (m.name.as_str(), m.state))
        .collect();
    assert_eq!(
        states,
        [
            ("w-a", MemberState::Measured),
            ("w-node", MemberState::Measured),
            ("w-off", MemberState::Offline),
        ]
    );
    let verdicts = &preview.tasks[0].verdicts;
    assert_eq!(preview.tasks[0].placeable_on(), ["w-node"]);
    assert_eq!(verdicts[0].member, "w-a");
    let Answer::Refuses { reasons, .. } = &verdicts[0].answer else {
        panic!("{verdicts:?}");
    };
    let (why, unmet) = excluded_why(&excluded, "w-a");
    assert_eq!(why, "capability_mismatch");
    assert_eq!(unmet, serde_json::json!(reasons));
    let (why, _) = excluded_why(&excluded, "w-node");
    assert_ne!(why, "capability_mismatch");
}

/// A task that requires nothing: the preview accepts it on both connected
/// workers, and the placement leaves neither out for its capabilities.
#[tokio::test]
async fn the_placement_preview_agrees_on_a_task_every_worker_takes() {
    let (preview, excluded) = preview_then_tick(vec![]).await;
    assert_eq!(preview.tasks[0].placeable_on(), ["w-a", "w-node"]);
    for worker in ["w-a", "w-node"] {
        let (why, _) = excluded_why(&excluded, worker);
        assert_ne!(why, "capability_mismatch");
    }
}

/// The preview names the tools of a task a worker has no measured version
/// of: a probe that gave no answer refuses as a missing tool does.
#[test]
fn the_preview_names_the_tools_a_worker_did_not_measure() {
    use crate::toolchain::capability::{
        ExecutionRequirements, Requirement, ToolObservation, WorkerCapabilities, FEATURE,
    };
    let mut task = spec();
    task.requirements = ExecutionRequirements {
        profile: None,
        requires: vec![
            Requirement::Prepare("npm".into()),
            Requirement::Tool("node".into()),
            Requirement::Tool("flutter".into()),
            Requirement::Os("macos".into()),
        ],
    };
    let caps = WorkerCapabilities {
        disk_free_bytes: None,
        cpu_cores: None,
        memory_bytes: None,
        resource_budget: None,
        schema_version: 1,
        os: "macos".into(),
        arch: "aarch64".into(),
        profile: "default".into(),
        profile_digest: Digest::of_bytes(b"definition"),
        execution_uid: 1,
        protocol_versions: vec![1],
        profile_fingerprint: Digest::of_bytes(b"p"),
        tools: [
            ("node".to_string(), ToolObservation::Unknown),
            ("npm".to_string(), ToolObservation::Unknown),
            ("flutter".to_string(), ToolObservation::Unavailable),
        ]
        .into(),
        features: [FEATURE.into()].into(),
        rustup: Vec::new(),
        installs: Vec::new(),
        path_tools: Vec::new(),
    };
    assert_eq!(
        super::placement_preview::not_measured(&task, &caps),
        ["node", "npm"]
    );
}

/// The one connected worker of [`flutter_task_after_a_tick`], which reports
/// a flutter that is never probed (`Unknown`) and refuses the frozen flutter
/// as one no install serves.
struct RefusesFlutter(CiReports, Duration);

impl WorkerLink for RefusesFlutter {
    fn ci_task_negotiated(&self) -> bool {
        true
    }
    fn call(&self, request: Request) -> LinkFuture<'_> {
        Box::pin(async move {
            use crate::toolchain::capability::{ToolObservation, TOOLCHAIN_UNSERVABLE};
            match request {
                Request::ResolveToolchains(_) => {
                    tokio::time::sleep(self.1).await;
                    Err(LinkError::Remote(ApiError::blocked(
                        crate::error::BlockedReason::EnvironmentMismatch,
                        format!(
                            "{TOOLCHAIN_UNSERVABLE}Unconfigured (flutter 3.0.0); fix: install flutter 3.0.0 on that worker"
                        ),
                    )))
                }
                other => {
                    let mut answer = self.0.call(other).await?;
                    if let Response::Inspect(inspect) = &mut answer {
                        if let Some(caps) = inspect.capabilities.as_mut() {
                            caps.tools
                                .insert("flutter".into(), ToolObservation::Unknown);
                        }
                    }
                    Ok(answer)
                }
            }
        })
    }
}

/// A frozen toolchain bundle: flutter 3.0.0, exactly.
fn flutter_bundle() -> crate::toolchain::contract::FrozenBundle {
    use crate::toolchain::versions::*;
    let scope = Scope::project("");
    crate::toolchain::contract::FrozenBundle::seal_exact(
        FrozenToolchains::freeze(
            Digest::of_bytes(b"manifest"),
            Digest::of_bytes(b"parent"),
            scope.clone(),
            &[Declaration {
                tool: ToolId::parse("flutter").unwrap(),
                constraint: Constraint::parse("3.0.0").unwrap(),
                scope,
                location: Location {
                    path: "ci.yml".into(),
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

/// One tick with a CI task whose frozen toolchain is flutter, on the one
/// connected worker that refuses it for good, and `configured` as the
/// configuration's workers: the reason the task failed with, if it did, the
/// workers its wait named, and the completion of its run.
async fn flutter_task_after_a_tick(
    configured: &[&str],
) -> (
    Option<String>,
    serde_json::Value,
    crate::service::completion::Snapshot,
) {
    let (failed, waiting, settled, _) =
        flutter_task_after_a_tick_with(configured, &[], Duration::ZERO).await;
    (failed, waiting, settled)
}

/// [`flutter_task_after_a_tick`] with `others` connected as well, every worker
/// taking `delay` to refuse the toolchain; also how long the tick took.
async fn flutter_task_after_a_tick_with(
    configured: &[&str],
    others: &[&str],
    delay: Duration,
) -> (
    Option<String>,
    serde_json::Value,
    crate::service::completion::Snapshot,
    Duration,
) {
    let f = fx();
    for worker in
        std::iter::once(f.worker.clone()).chain(others.iter().map(|w| WorkerId::parse(w).unwrap()))
    {
        let link: Arc<dyn WorkerLink> = Arc::new(RefusesFlutter(
            CiReports(Reports {
                worker: worker.clone(),
                tools: vec![],
            }),
            delay,
        ));
        f.c.try_attach(worker, link).unwrap();
    }
    f.c.set_configured_workers(
        configured
            .iter()
            .map(|w| WorkerId::parse(w).unwrap())
            .collect(),
    );
    let source = SourceId::generate();
    f.c.store()
        .put_source_ref(&source, &Digest::of_bytes(b"manifest"), 1)
        .unwrap();
    let mut task = ci_spec(false, 1);
    task.toolchains = Some(flutter_bundle());
    let run = RunId::generate();
    f.c.enqueue(run.clone(), source, vec![(TaskId::generate(), task)])
        .await
        .unwrap();
    let started = std::time::Instant::now();
    f.c.tick().await.unwrap();
    let took = started.elapsed();
    let rows = f.c.store().ci_run_tasks(&run).unwrap();
    let failed = rows[0].spec["ci"]["unrunnable"]
        .as_str()
        .map(str::to_string);
    let waiting =
        f.c.store()
            .events_after(0, 1000)
            .unwrap()
            .into_iter()
            .rfind(|e| e.kind == "task_waiting")
            .map(|e| e.payload["decision"]["excluded"].clone())
            .unwrap_or_default();
    let settled =
        f.c.store()
            .completion(crate::service::completion::Target::Run(run))
            .unwrap();
    (failed, waiting, settled, took)
}

/// The workers are asked about the frozen toolchain together, not one after
/// the other: three that take 300 ms each answer a tick in about 300 ms.
#[tokio::test]
async fn toolchain_questions_to_several_workers_are_asked_together() {
    let (_, _, _, took) = flutter_task_after_a_tick_with(
        &["w-a", "w-b", "w-c"],
        &["w-b", "w-c"],
        Duration::from_millis(300),
    )
    .await;
    eprintln!("tick with three slow workers took {took:?}");
    assert!(took < Duration::from_millis(700), "{took:?}");
}

/// Every configured member answered, and each refused the task for what
/// only a person fixes (a toolchain no install serves, beside a flutter that
/// is never probed): the task fails with the worker's reason, and its run
/// settles instead of waiting for ever.
#[tokio::test]
async fn a_ci_task_every_member_refuses_for_good_fails_and_its_run_settles() {
    let (failed, waiting, settled) = flutter_task_after_a_tick(&["w-a"]).await;
    let failed = failed.expect("the task fails");
    assert!(
        failed.starts_with(
            "no compatible worker: w-a: worker refused: toolchain cannot be served: Unconfigured (flutter 3.0.0); fix: install flutter"
        ),
        "{failed}"
    );
    assert_eq!(waiting[0]["why"], "capability_mismatch", "{waiting}");
    // Settled, as a failure: nothing waits on it any more.
    assert_eq!(settled.computed_tasks, settled.task_count, "{settled:?}");
    assert!(settled.first_compute_failure.is_some(), "{settled:?}");
}

/// The same refusal while a configured member is not connected: the task
/// waits, and what it waits for names that member.
#[tokio::test]
async fn a_ci_task_refused_for_good_waits_for_a_member_that_has_not_answered() {
    let (failed, waiting, settled) = flutter_task_after_a_tick(&["w-a", "w-off"]).await;
    assert_eq!(failed, None);
    assert_eq!(
        waiting[0],
        serde_json::json!({"unmet": ["not connected"], "worker_id": "w-off", "why": "unreached"})
    );
    assert_eq!(waiting[1]["worker_id"], "w-a", "{waiting}");
    assert_eq!(settled.computed_tasks, 0, "{settled:?}");
    assert!(settled.first_compute_failure.is_none(), "{settled:?}");
}

/// A worker whose capability report can be switched off, and which refuses
/// every submit for its environment (as one that cannot vouch for itself
/// does). It remembers which attempts were submitted to it.
struct Unvouched {
    reports: Reports,
    reporting: std::sync::atomic::AtomicBool,
    refusal: &'static str,
    submitted: Mutex<BTreeSet<AttemptId>>,
}

impl Unvouched {
    fn new(worker: &WorkerId, reporting: bool) -> Arc<Self> {
        Arc::new(Self {
            reports: Reports {
                worker: worker.clone(),
                tools: vec![],
            },
            reporting: std::sync::atomic::AtomicBool::new(reporting),
            refusal: "worker profile native observation changed",
            submitted: Mutex::default(),
        })
    }
    fn report(&self, on: bool) {
        self.reporting.store(on, Ordering::SeqCst);
    }
    fn tried(&self) -> usize {
        self.submitted.lock().unwrap().len()
    }
}

impl WorkerLink for Unvouched {
    fn call(&self, request: Request) -> LinkFuture<'_> {
        Box::pin(async move {
            match request {
                Request::Inspect(_) => {
                    let mut answer = self.reports.call(request).await?;
                    if let Response::Inspect(inspect) = &mut answer {
                        inspect.max_active_task = 8;
                        if !self.reporting.load(Ordering::SeqCst) {
                            inspect.capabilities = None;
                        }
                    }
                    Ok(answer)
                }
                Request::Forecast(forecast) => {
                    Ok(Response::Forecast(crate::wire::ForecastResponse {
                        foreign_demand: 0,
                        schema_version: SchemaVersion::CURRENT,
                        worker_id: self.reports.worker.clone(),
                        worker_boot_id: WorkerBootId::parse("boot-1").unwrap(),
                        agent_epoch: AgentEpoch(1),
                        snapshot_digest: Digest::of_bytes(b"s"),
                        policy_digest: Digest::of_bytes(b"p"),
                        ttl_ms: 5000,
                        coverage: vec![],
                        target: crate::wire::ForecastTarget {
                            plan_digest: forecast.workload.plan_digest.clone(),
                            ready_in_ms: None,
                            queue_wait_after_ready_ms: None,
                            execution_ms: None,
                            finish_in_ms: None,
                            confidence: crate::wire::Confidence::Low,
                            runtime_source: crate::wire::RuntimeSource::Unknown,
                            history_count: 0,
                            conditional: true,
                            overrun: false,
                            wait_reason: None,
                            assumptions: vec![],
                            null_reasons: BTreeMap::new(),
                            ranking: None,
                        },
                    }))
                }
                Request::GetAttempt(_) => Err(LinkError::Remote(ApiError::new(
                    ErrorCode::NotFound,
                    "absent",
                ))),
                Request::SubmitAttempt(submit) => {
                    self.submitted.lock().unwrap().insert(submit.attempt_id);
                    Err(LinkError::Remote(ApiError::blocked(
                        crate::error::BlockedReason::EnvironmentMismatch,
                        self.refusal,
                    )))
                }
                _ => Err(LinkError::Unconfirmed),
            }
        })
    }
}

async fn queue_plain_tasks(f: &Fx, count: usize) -> RunId {
    let source = SourceId::generate();
    f.c.store()
        .put_source_ref(&source, &Digest::of_bytes(b"manifest"), 1)
        .unwrap();
    let run = RunId::generate();
    let tasks = (0..count).map(|_| (TaskId::generate(), spec())).collect();
    f.c.enqueue(run.clone(), source, tasks).await.unwrap();
    run
}

/// The `excluded` of the latest `task_waiting` of the run's tasks.
fn latest_waiting(f: &Fx) -> Option<serde_json::Value> {
    f.c.store()
        .events_after(0, 10_000)
        .unwrap()
        .into_iter()
        .rfind(|e| e.kind == "task_waiting")
        .map(|e| e.payload["decision"]["excluded"].clone())
}

/// A worker that reported and now cannot is offered no task, requirements or
/// not, and says why where the wait is shown; it is offered tasks again when
/// its `inspect` carries a report.
#[tokio::test]
async fn a_worker_whose_report_is_unavailable_is_offered_no_task_until_it_reports() {
    let f = fx();
    let link = Unvouched::new(&f.worker, true);
    f.c.try_attach(f.worker.clone(), link.clone()).unwrap();
    f.c.tick().await.unwrap();
    assert_eq!(f.c.report_unavailable(&f.worker), None);

    link.report(false);
    queue_plain_tasks(&f, 2).await;
    f.c.tick().await.unwrap();
    assert_eq!(
        link.tried(),
        0,
        "nothing was sent to a worker with no report"
    );
    assert_eq!(
        f.c.report_unavailable(&f.worker).as_deref(),
        Some(super::report_ledger::LOST)
    );
    let excluded = latest_waiting(&f).expect("the task waits");
    assert_eq!(excluded[0]["why"], "unreported", "{excluded}");
    assert_eq!(excluded[0]["unmet"][0], super::report_ledger::LOST);
    // For `doctor`, which reads the parent's record.
    let state = f.c.store().state_dir();
    assert_eq!(
        super::report_ledger::observed(state, &f.worker)
            .unwrap()
            .as_deref(),
        Some(super::report_ledger::LOST)
    );

    link.report(true);
    f.c.tick().await.unwrap();
    assert_eq!(f.c.report_unavailable(&f.worker), None);
    assert!(link.tried() >= 1, "offered tasks again");
    assert_eq!(
        super::report_ledger::observed(state, &f.worker).unwrap(),
        None
    );
}

/// A worker that never reported (the parent attached after the host
/// changed) is tried: the first refusal for the environment, with no report,
/// holds it, so the other tasks are not tried there one by one.
#[tokio::test]
async fn a_refusal_for_the_environment_with_no_report_holds_the_worker() {
    let f = fx();
    let link = Unvouched::new(&f.worker, false);
    f.c.try_attach(f.worker.clone(), link.clone()).unwrap();
    queue_plain_tasks(&f, 4).await;
    for _ in 0..3 {
        f.c.tick().await.unwrap();
    }
    assert_eq!(
        link.tried(),
        1,
        "one task was tried, the rest were held back"
    );
    assert_eq!(
        f.c.report_unavailable(&f.worker).as_deref(),
        Some("worker profile native observation changed")
    );
    let excluded = latest_waiting(&f).expect("the tasks wait");
    assert_eq!(excluded[0]["why"], "unreported", "{excluded}");

    // Released by a report, not by time.
    link.report(true);
    f.c.tick().await.unwrap();
    assert_eq!(f.c.report_unavailable(&f.worker), None);
    assert!(link.tried() >= 2, "tried again once it reports");
}

/// With a report, a refusal for the environment is about the task: the
/// worker is not held, and the next task is tried there.
#[tokio::test]
async fn a_refusal_for_one_task_with_a_report_does_not_hold_the_worker() {
    let f = fx();
    let link = Unvouched::new(&f.worker, true);
    f.c.try_attach(f.worker.clone(), link.clone()).unwrap();
    queue_plain_tasks(&f, 3).await;
    for _ in 0..4 {
        f.c.tick().await.unwrap();
    }
    assert_eq!(f.c.report_unavailable(&f.worker), None);
    assert!(link.tried() >= 2, "{} tried", link.tried());
}

/// A worker that has not reported yet (still starting) is placed on as
/// before, so a fresh start is not left out for good.
#[tokio::test]
async fn a_worker_that_has_not_reported_yet_is_still_offered_tasks() {
    let f = fx();
    let link = Unvouched::new(&f.worker, false);
    f.c.try_attach(f.worker.clone(), link.clone()).unwrap();
    queue_plain_tasks(&f, 1).await;
    f.c.tick().await.unwrap();
    assert_eq!(link.tried(), 1);
}

/// A worker that answers like [`Unvouched`], holds the inputs the test makes
/// ready, and says when the delivery of a run there started, as the delivery
/// loop's gate does. Submits are left unconfirmed: where a task went is read
/// from `attempt_placed`.
struct Delivers {
    answers: Arc<Unvouched>,
    ready: Mutex<Vec<super::input_gate::ReadyInput>>,
    started: Mutex<Option<(RunId, u64)>>,
    cold_eligible: std::sync::atomic::AtomicBool,
    /// Lands this input on that worker while this one answers a forecast
    /// (or, with `lands_on_toolchains`, the question about the frozen
    /// toolchains), as a delivery that ends while a placement waits.
    lands: Mutex<Option<(Arc<Delivers>, super::input_gate::ReadyInput)>>,
    lands_on_toolchains: std::sync::atomic::AtomicBool,
}

impl Delivers {
    fn new(worker: &WorkerId) -> Arc<Self> {
        Arc::new(Self {
            answers: Unvouched::new(worker, true),
            ready: Mutex::default(),
            started: Mutex::default(),
            cold_eligible: std::sync::atomic::AtomicBool::new(true),
            lands: Mutex::default(),
            lands_on_toolchains: std::sync::atomic::AtomicBool::new(false),
        })
    }
    fn holds(&self, input: &super::input_gate::ReadyInput) {
        self.ready.lock().unwrap().push(input.clone());
        *self.started.lock().unwrap() = None;
    }
    fn delivering_since(&self, run: &RunId, started: u64) {
        *self.started.lock().unwrap() = Some((run.clone(), started));
    }
}

impl WorkerLink for Delivers {
    fn placement_inputs(&self) -> Option<super::input_gate::PlacementInputs> {
        Some(super::input_gate::PlacementInputs {
            generation: 1,
            ready: self.ready.lock().unwrap().clone(),
            identity: None,
        })
    }
    fn cold_eligible(&self, _task: &TaskId) -> bool {
        self.cold_eligible.load(Ordering::SeqCst)
    }
    fn delivery_started(&self, run: &RunId) -> Option<u64> {
        self.started
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(of, _)| of == run)
            .map(|(_, started)| *started)
    }
    fn call(&self, request: Request) -> LinkFuture<'_> {
        match request {
            Request::SubmitAttempt(_) => Box::pin(async { Err(LinkError::Unconfirmed) }),
            request => {
                let on = match request {
                    Request::ResolveToolchains(_) => {
                        self.lands_on_toolchains.load(Ordering::SeqCst)
                    }
                    Request::Forecast(_) => !self.lands_on_toolchains.load(Ordering::SeqCst),
                    _ => false,
                };
                if on {
                    if let Some((to, input)) = self.lands.lock().unwrap().take() {
                        to.holds(&input);
                    }
                }
                if let Request::ResolveToolchains(asked) = request {
                    // It provides whatever it is asked about.
                    return Box::pin(async move {
                        Ok(Response::ResolveToolchains(
                            crate::wire::ResolveToolchainsResponse {
                                schema_version: SchemaVersion::CURRENT,
                                bundle: asked.bundle,
                            },
                        ))
                    });
                }
                self.answers.call(request)
            }
        }
    }
}

/// Two workers, `w-a` holding the source of a run of `tasks` tasks and
/// `w-b` without it.
struct OneHolds {
    f: Fx,
    a: Arc<Delivers>,
    b: Arc<Delivers>,
    run: RunId,
    input: super::input_gate::ReadyInput,
    first: TaskId,
}

async fn one_holds_the_source(tasks: usize) -> OneHolds {
    one_holds_the_source_of(tasks, spec()).await
}

/// [`one_holds_the_source`] with tasks of `task`.
async fn one_holds_the_source_of(tasks: usize, task: TaskSpec) -> OneHolds {
    let f = fx();
    let source = SourceId::generate();
    let manifest_digest = task.manifest_digest.clone();
    f.c.store()
        .put_source_ref(&source, &manifest_digest, 1)
        .unwrap();
    let run = RunId::generate();
    let queued: Vec<_> = (0..tasks)
        .map(|_| (TaskId::generate(), task.clone()))
        .collect();
    let first = queued[0].0.clone();
    f.c.enqueue(run.clone(), source.clone(), queued)
        .await
        .unwrap();
    let input = super::input_gate::ReadyInput {
        run_id: run.clone(),
        source_id: source,
        manifest_digest,
    };
    let other = WorkerId::parse("w-b").unwrap();
    let (a, b) = (Delivers::new(&f.worker), Delivers::new(&other));
    a.holds(&input);
    f.c.try_attach(f.worker.clone(), a.clone()).unwrap();
    f.c.try_attach(other, b.clone()).unwrap();
    OneHolds {
        f,
        a,
        b,
        run,
        input,
        first,
    }
}

/// The worker each task of the run was placed on, by name.
fn placed_on(f: &Fx) -> Vec<String> {
    let mut workers: Vec<String> =
        f.c.store()
            .events_after(0, 10_000)
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == "attempt_placed")
            .map(|e| e.payload["worker"].as_str().unwrap().to_string())
            .collect();
    workers.sort();
    workers
}

/// A task is not given at once to the one worker holding the source while
/// the source is on its way to another: it waits, with the other worker
/// named as `source_pending`, and once the source is there the tasks are
/// spread over both.
#[tokio::test]
async fn a_task_waits_for_a_worker_its_source_is_on_the_way_to_then_spreads() {
    let OneHolds {
        f,
        b,
        run,
        input,
        first,
        ..
    } = one_holds_the_source(2).await;
    b.delivering_since(&run, crate::platform::monotonic_ms());
    // The estimate of the queued task says a placement may wait.
    let estimate = f.c.estimate_task(first).await.unwrap();
    assert!(
        estimate.assumptions.iter().any(|note| note
            .starts_with("w-b: the source of the run is on its way there: a placement may wait for it, up to 30 s")),
        "{:?}",
        estimate.assumptions
    );
    f.c.tick().await.unwrap();
    assert_eq!(placed_on(&f), Vec::<String>::new(), "nothing placed yet");
    let excluded = latest_waiting(&f).expect("the task waits");
    assert_eq!(excluded[0]["worker_id"], "w-b", "{excluded}");
    assert_eq!(excluded[0]["why"], "source_pending", "{excluded}");

    b.holds(&input);
    f.c.tick().await.unwrap();
    assert_eq!(placed_on(&f), ["w-a", "w-b"]);
}

/// The wait ends at the ceiling counted from the first try of the
/// delivery: then the task goes to the worker that holds the source.
#[tokio::test]
async fn a_delivery_still_under_way_at_the_ceiling_is_not_waited_for() {
    let OneHolds { f, b, run, .. } = one_holds_the_source(1).await;
    let now = crate::platform::monotonic_ms();
    b.delivering_since(&run, now.saturating_sub(super::prefetch::WAIT_CEILING_MS));
    f.c.tick().await.unwrap();
    assert_eq!(placed_on(&f), ["w-a"]);
}

/// A worker whose delivery of the run is not under way, or whose cold wait
/// for the task is spent, is not waited for.
#[tokio::test]
async fn a_worker_with_no_delivery_under_way_is_not_waited_for() {
    let OneHolds { f, .. } = one_holds_the_source(1).await;
    f.c.tick().await.unwrap();
    assert_eq!(placed_on(&f), ["w-a"], "no delivery under way");

    let OneHolds { f, b, .. } = one_holds_the_source(1).await;
    b.delivering_since(&RunId::generate(), crate::platform::monotonic_ms());
    f.c.tick().await.unwrap();
    assert_eq!(placed_on(&f), ["w-a"], "another run on its way");

    let OneHolds { f, b, run, .. } = one_holds_the_source(1).await;
    b.delivering_since(&run, crate::platform::monotonic_ms());
    b.cold_eligible.store(false, Ordering::SeqCst);
    f.c.tick().await.unwrap();
    assert_eq!(placed_on(&f), ["w-a"], "its wait for the task is spent");
}

/// The source reaches the other worker while the placement waits for the
/// forecasts: the delivery is no longer under way and that worker was not
/// compared. No task is given to the only worker compared: the one that
/// passed waits for the next tick, and every placement compares both.
#[tokio::test]
async fn a_delivery_that_lands_while_the_forecasts_are_asked_is_compared_next_tick() {
    for under_way in [true, false] {
        let OneHolds {
            f,
            a,
            b,
            run,
            input,
            ..
        } = one_holds_the_source(2).await;
        if under_way {
            b.delivering_since(&run, crate::platform::monotonic_ms());
        }
        *a.lands.lock().unwrap() = Some((b.clone(), input.clone()));
        f.c.tick().await.unwrap();
        assert!(b.delivery_started(&run).is_none());
        assert!(placed_on(&f).len() < 2, "under way: {under_way}");
        f.c.tick().await.unwrap();
        assert_eq!(placed_on(&f), ["w-a", "w-b"], "under way: {under_way}");
        for e in f.c.store().events_after(0, 10_000).unwrap() {
            if e.kind != "attempt_placed" {
                continue;
            }
            let attempt = AttemptId::parse(e.attempt_id.as_deref().unwrap()).unwrap();
            let decision = crate::scheduler::reason_of(f.c.store(), &attempt)
                .unwrap()
                .unwrap();
            assert_eq!(
                decision.compared.len(),
                2,
                "under way: {under_way}: {}",
                decision.summary()
            );
        }
    }
}

/// The source reaches the other worker after the frozen toolchains were
/// asked about and before the workers it reached are counted: that worker
/// was not asked, so it would be left out as not providing them. No task is
/// given to the only worker compared: every placement compares both.
#[tokio::test]
async fn a_delivery_that_lands_while_the_toolchains_are_asked_is_compared_next_tick() {
    let mut task = spec();
    task.toolchains = Some(flutter_bundle());
    let OneHolds { f, a, b, input, .. } = one_holds_the_source_of(2, task).await;
    a.lands_on_toolchains.store(true, Ordering::SeqCst);
    *a.lands.lock().unwrap() = Some((b.clone(), input.clone()));
    f.c.tick().await.unwrap();
    assert!(placed_on(&f).len() < 2);
    f.c.tick().await.unwrap();
    assert_eq!(placed_on(&f), ["w-a", "w-b"]);
    for e in f.c.store().events_after(0, 10_000).unwrap() {
        if e.kind != "attempt_placed" {
            continue;
        }
        let attempt = AttemptId::parse(e.attempt_id.as_deref().unwrap()).unwrap();
        let decision = crate::scheduler::reason_of(f.c.store(), &attempt)
            .unwrap()
            .unwrap();
        assert_eq!(decision.compared.len(), 2, "{}", decision.summary());
    }
}
