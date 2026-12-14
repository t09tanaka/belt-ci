//! The worker agent against real supervisors (separate processes) and real
//! connections: A18 (a resent attempt starts once), A19 (lost ACK, retire
//! tombstone), A23 (an agent restart adopts the supervisor), A24 (a changed
//! boot ID, simulated), GC protection until `ack_collected`, and the order of
//! the startup steps.

use crate::common::{alive, read_pid};
use crate::proto_common;

use belt::error::{ApiError, ConflictReason, ErrorCode};
use belt::ids::*;
use belt::protocol::transport::duplex_pair;
use belt::protocol::{connect, CallError, Client};
use belt::secrets::envfile::secret_values;
use belt::secrets::place::{FileIdentity, Placed};
use belt::state::{AttemptState, Outcome, Receipt};
use belt::storage::{AcceptedAttempt, BlobKind, NewBlobRef, WorkerStore};
use belt::wire::*;
use belt::worker::policy::{Step, STARTUP_ORDER};
use belt::worker::serve::serve_connection;
use belt::worker::{Agent, AgentConfig, Host, ProbePoint, Session};
use belt::workspace::{Workspace, WorkspaceKind};
use proto_common::client_cfg;
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

const T: Duration = Duration::from_secs(20);

mod group_membership;
mod release;

/// The machine, reduced to plain directories, with a record of every call.
struct DirHost {
    base: PathBuf,
    calls: Mutex<Vec<String>>,
    secrets_ready: AtomicBool,
    fail_core_dumps: AtomicBool,
    /// `prepare` does not return while this is set.
    block_prepare: AtomicBool,
    preparing_now: AtomicUsize,
    preparing_max: AtomicUsize,
    /// `secrets_ready` panics (it runs on the attempt's watcher thread).
    panic_secrets: AtomicBool,
    /// A secret value that is not text is among the ones to mask.
    binary_secret: AtomicBool,
    fail_cleanup: AtomicBool,
    slow_cleanup_ms: AtomicU64,
    /// The attempts being cleaned right now, and whether one ever was twice.
    cleaning: Mutex<Vec<String>>,
    /// A cleanup waits here after it started: a test holds the guard to keep
    /// one pass running for as long as it needs, without a sleep.
    cleanup_gate: Mutex<()>,
    overlap: AtomicBool,
    /// Called by `placed_secrets` once it has read the values.
    on_mask: Mutex<Option<MaskHook>>,
    /// The secret files of every source; `None`: the source is not here.
    secret_paths: Mutex<Option<Vec<String>>>,
    /// The source is here and its secret files cannot be told.
    secret_paths_error: Mutex<Option<ApiError>>,
    /// `setup_poll` answers `Pending` while this is set; then it is done,
    /// with the setup steps of `setup_skip` in the workspace.
    setup_pending: AtomicBool,
    setup_skip: Mutex<std::collections::BTreeSet<String>>,
    /// What `toolchain_poll` answers: `Some(None)` pending, `Some(Some(why))`
    /// failed. `None`: this host prepares no toolchains.
    tool_poll: Mutex<Option<Option<String>>>,
    /// While set, `toolchain_poll` does not come back (a slow disk).
    tool_poll_hold: AtomicBool,
    /// What `received_pass` runs, given its `stop`; `None`: no source store.
    pass_hook: Mutex<Option<PassHook>>,
    /// The reports `received_pass` gives, first to last (then a default one).
    pass_reports: Mutex<std::collections::VecDeque<belt::source::retention::ReceivedPassReport>>,
    /// The toolchain each `prepare` was given, in order.
    prepared_with: Mutex<Vec<Option<belt::worker::host::PrepareToolchain>>>,
}

type PassHook = Arc<dyn Fn(&dyn Fn() -> bool) + Send + Sync>;

type MaskHook = Box<dyn Fn(&AttemptId) + Send + Sync>;

impl DirHost {
    fn log(&self, what: impl Into<String>) {
        self.calls.lock().unwrap().push(what.into());
    }
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
    fn count(&self, what: &str) -> usize {
        self.calls().iter().filter(|c| c.as_str() == what).count()
    }
    fn ws_dir(&self, a: &AttemptId) -> PathBuf {
        self.base.join("ws").join(a.as_str())
    }
}

impl Host for DirHost {
    fn received_pass(
        &self,
        _attempts: &belt::worker::host::SourceAttempts,
        stop: &dyn Fn() -> bool,
    ) -> Option<anyhow::Result<belt::source::retention::ReceivedPassReport>> {
        let hook = self.pass_hook.lock().unwrap().clone()?;
        hook(stop);
        let next = self.pass_reports.lock().unwrap().pop_front();
        Some(Ok(next.unwrap_or_default()))
    }
    fn preparation_observation_page(
        &self,
        _request: &belt::setup::observation_transport::ObservationPageRequest,
    ) -> Option<belt::setup::observation_transport::ObservationPage> {
        use belt::setup::observation_transport::*;
        self.log("observation_page");
        Some(ObservationPage::Unavailable {
            reason: UnavailableReason::OwnerChanged,
        })
    }
    fn disable_core_dumps(&self) -> Result<(), ApiError> {
        self.log("core_dumps");
        if self.fail_core_dumps.load(Ordering::SeqCst) {
            return Err(ApiError::new(ErrorCode::Internal, "no rlimit"));
        }
        Ok(())
    }
    fn sweep_store_copies(&self) -> Result<(), ApiError> {
        self.log("store_copies");
        Ok(())
    }
    fn sweep_vault(&self) -> Result<(), ApiError> {
        self.log("vault");
        Ok(())
    }
    fn reconcile_secrets(&self, erase: &dyn Fn(&AttemptId) -> bool) -> Result<(), ApiError> {
        // An attempt nobody knows is erased.
        assert!(erase(&AttemptId::generate()));
        self.log("secrets");
        Ok(())
    }
    fn sweep_workspaces(&self, has_record: &dyn Fn(&AttemptId) -> bool) -> Result<(), ApiError> {
        assert!(!has_record(&AttemptId::generate()));
        self.log("workspaces");
        Ok(())
    }
    fn prepare(
        &self,
        a: &AcceptedAttempt,
        _: &AttemptPayload,
        toolchain: Option<&belt::worker::host::PrepareToolchain>,
    ) -> Result<Workspace, ApiError> {
        self.log(format!("prepare {}", a.attempt_id));
        self.prepared_with.lock().unwrap().push(toolchain.cloned());
        let now = self.preparing_now.fetch_add(1, Ordering::SeqCst) + 1;
        self.preparing_max.fetch_max(now, Ordering::SeqCst);
        while self.block_prepare.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
        self.preparing_now.fetch_sub(1, Ordering::SeqCst);
        let dir = self.ws_dir(&a.attempt_id);
        std::fs::create_dir_all(&dir).unwrap();
        Ok(Workspace {
            root: dir.clone(),
            cwd: dir,
            kind: WorkspaceKind::Directory,
            index_reproduced: true,
            warnings: Vec::new(),
            prepared: Vec::new(),
        })
    }
    fn setup_poll(
        &self,
        a: &AcceptedAttempt,
        _: &AttemptPayload,
        _: &Workspace,
    ) -> Result<belt::setup::builder::SetupPoll, ApiError> {
        use belt::setup::builder::SetupPoll;
        self.log(format!("setup_poll {}", a.attempt_id));
        if self.setup_pending.load(Ordering::SeqCst) {
            return Ok(SetupPoll::Pending);
        }
        Ok(SetupPoll::Done {
            skip: self.setup_skip.lock().unwrap().clone(),
            note: Some("a note".into()),
        })
    }
    fn setup_release(&self, a: &AttemptId) {
        self.log(format!("setup_release {a}"));
    }
    fn toolchain_registry(
        &self,
        profile: &belt::toolchain::profile::Profile,
        base: Digest,
    ) -> Result<Option<belt::toolchain::registry::Registry>, ApiError> {
        let state = self.base.join("state");
        // As the real worker, a private tool root alone is a registry: the
        // user's mise or rustup may install into it.
        if !state.join("toolchains.toml").exists() && !state.join("toolchains").is_dir() {
            return Ok(None);
        }
        belt::toolchain::registry::Registry::load(&state, profile, base)
            .map(Some)
            .map_err(|e| ApiError::new(ErrorCode::Internal, e))
    }
    fn toolchain_retry(&self, request: &belt::toolchain::preparation::PreparationRequest) {
        self.log(format!("tool_retry {}", request.tool.as_str()));
    }
    fn toolchain_poll(
        &self,
        a: &AttemptId,
        request: &belt::toolchain::preparation::PreparationRequest,
    ) -> Result<belt::toolchain::preparation::ToolPreparationPoll, ApiError> {
        use belt::toolchain::preparation::{PreparationFailure, ToolPreparationPoll};
        self.log(format!("tool_poll {a} {}", request.tool.as_str()));
        while self.tool_poll_hold.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(10));
        }
        match self.tool_poll.lock().unwrap().clone() {
            None => Err(ApiError::new(ErrorCode::Internal, "no toolchains here")),
            Some(None) => Ok(ToolPreparationPoll::Pending),
            Some(Some(why)) => Ok(ToolPreparationPoll::Failed(PreparationFailure(why))),
        }
    }
    fn secret_paths(
        &self,
        _: &AttemptPayload,
        _: bool,
        _: Option<&belt::source::retention::Guard>,
    ) -> Result<Option<Vec<String>>, ApiError> {
        if let Some(e) = self.secret_paths_error.lock().unwrap().clone() {
            return Err(e);
        }
        Ok(self.secret_paths.lock().unwrap().clone())
    }
    fn place_secrets(
        &self,
        a: &AcceptedAttempt,
        ws: &Workspace,
        files: &[SecretFile],
    ) -> Result<u32, ApiError> {
        self.log(format!("place {}", a.attempt_id));
        for f in files {
            std::fs::write(ws.root.join(&f.path), &f.content.0).unwrap();
        }
        self.secrets_ready.store(true, Ordering::SeqCst);
        Ok(files.len() as u32)
    }
    fn secrets_ready(&self, _: &AcceptedAttempt) -> Result<bool, ApiError> {
        if self.panic_secrets.load(Ordering::SeqCst) {
            panic!("the host broke (a test of the watcher's panic handling)");
        }
        Ok(self.secrets_ready.load(Ordering::SeqCst))
    }
    /// From the file in the workspace, like the real host: nothing is kept
    /// in memory between the bundle's arrival and the start.
    fn placed_secrets(&self, a: &AcceptedAttempt) -> Result<Placed, ApiError> {
        let env = self.ws_dir(&a.attempt_id).join(".env");
        let files = std::fs::symlink_metadata(&env)
            .iter()
            .map(FileIdentity::of)
            .collect();
        let content = std::fs::read(&env).unwrap_or_default();
        let mut values = secret_values(&content);
        if self.binary_secret.load(Ordering::SeqCst) {
            values
                .values
                .push(vec![0xff, 0xfe, 0xfd, 0xfc, 0xfb, 0xfa, 0xf9, 0xf8]);
        }
        if let Some(hook) = self.on_mask.lock().unwrap().as_ref() {
            hook(&a.attempt_id);
        }
        Ok(Placed { values, files })
    }
    fn cleanup(&self, a: &AttemptId, ws: Option<&Workspace>) -> Result<(), ApiError> {
        self.log(format!("cleanup {a}"));
        {
            let mut cleaning = self.cleaning.lock().unwrap();
            if cleaning.iter().any(|c| c == a.as_str()) {
                self.overlap.store(true, Ordering::SeqCst);
            }
            cleaning.push(a.to_string());
        }
        std::thread::sleep(Duration::from_millis(
            self.slow_cleanup_ms.load(Ordering::SeqCst),
        ));
        drop(self.cleanup_gate.lock().unwrap());
        self.cleaning.lock().unwrap().retain(|c| c != a.as_str());
        if self.fail_cleanup.load(Ordering::SeqCst) {
            return Err(ApiError::new(ErrorCode::Internal, "the workspace is busy"));
        }
        if let Some(ws) = ws {
            let _ = std::fs::remove_dir_all(&ws.root);
        }
        Ok(())
    }
}

pub(crate) struct Fx {
    dir: crate::test_tmp::TargetTmp,
    host: Arc<DirHost>,
    pub(crate) cluster: ClusterId,
    /// The id its agents say they are.
    worker: WorkerId,
    agents: Mutex<Vec<Arc<Agent>>>,
}

pub(crate) fn fx() -> Fx {
    fx_named("w-test")
}

/// [`fx`] for a worker with another id: several of them, each with its own
/// state directory, are the workers of one machine in `one_host`.
pub(crate) fn fx_named(worker: &str) -> Fx {
    // Not under the system temp directory: a supervisor a failed test leaves
    // behind must not write into a directory a test runner clears.
    let dir = crate::test_tmp::target_tmp(env!("CARGO_TARGET_TMPDIR"), "belt-agent-");
    let host = Arc::new(DirHost {
        base: dir.path().to_path_buf(),
        calls: Mutex::default(),
        secrets_ready: AtomicBool::new(true),
        fail_core_dumps: AtomicBool::new(false),
        block_prepare: AtomicBool::new(false),
        preparing_now: AtomicUsize::new(0),
        preparing_max: AtomicUsize::new(0),
        panic_secrets: AtomicBool::new(false),
        binary_secret: AtomicBool::new(false),
        fail_cleanup: AtomicBool::new(false),
        slow_cleanup_ms: AtomicU64::new(0),
        cleaning: Mutex::default(),
        cleanup_gate: Mutex::default(),
        overlap: AtomicBool::new(false),
        on_mask: Mutex::default(),
        secret_paths: Mutex::new(Some(Vec::new())),
        secret_paths_error: Mutex::new(None),
        setup_pending: AtomicBool::new(false),
        setup_skip: Mutex::default(),
        tool_poll: Mutex::new(None),
        tool_poll_hold: AtomicBool::new(false),
        pass_hook: Mutex::default(),
        pass_reports: Mutex::default(),
        prepared_with: Mutex::default(),
    });
    Fx {
        dir,
        host,
        cluster: ClusterId::generate(),
        worker: WorkerId::parse(worker).unwrap(),
        agents: Mutex::default(),
    }
}

impl Drop for Fx {
    fn drop(&mut self) {
        for a in self.agents.lock().unwrap().iter() {
            a.shutdown();
        }
        // Whatever still runs for this fixture: supervisors (their spec path
        // is under the directory) and the commands they started.
        let state = self.state();
        if let Ok(store) = WorkerStore::open_read_only(&state) {
            for rec in store.list_attempts(None, true, 500).unwrap_or_default() {
                for (_, _, ident) in store.launches(&rec.attempt_id).unwrap_or_default() {
                    // By the recorded identity, never by the number alone.
                    if let Some(i) = ident {
                        crate::common::kill_recorded_group(i.pid, &i.start_identity);
                    }
                }
            }
        }
        // What a search by the fixture's directory finds is killed only
        // while it still is the process with that directory in its command
        // line: a number alone is not signalled.
        let pattern = state.to_string_lossy().into_owned();
        for pid in pgrep(&pattern) {
            crate::common::kill_if_command(pid, &pattern);
        }
        // Prepared templates are read-only by design, and the removal of the
        // directory stops at the first one it cannot empty.
        belt::platform::owned_temp::make_writable(self.dir.path());
    }
}

#[test]
fn fixture_with_a_sealed_template_leaves_no_directory() {
    use std::os::unix::fs::PermissionsExt;
    let fx = fx();
    let path = fx.dir.path().to_path_buf();
    let template = fx.state().join("setup/templates/sha256-sealed");
    std::fs::create_dir_all(template.join("tree")).unwrap();
    std::fs::write(template.join("tree/prepared.txt"), b"x").unwrap();
    for dir in [template.join("tree"), template] {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    }
    drop(fx);
    assert!(!path.exists(), "the fixture left {path:?}");
}

/// What only the command line of the attempt's supervisor contains.
fn supervisor_pattern(a: &AttemptId) -> String {
    format!("{}/supervise.json", a.as_str())
}

fn pgrep(pattern: &str) -> Vec<i32> {
    let out = std::process::Command::new("pgrep")
        .args(["-f", pattern])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|l| l.trim().parse().ok())
        .collect()
}

pub(crate) fn wait_for(what: &str, f: impl Fn() -> bool) {
    let end = Instant::now() + T;
    while !f() {
        assert!(Instant::now() < end, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

impl Fx {
    fn state(&self) -> PathBuf {
        self.dir.path().join("state")
    }
    pub(crate) fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }
    fn cfg(&self, boot: &str) -> AgentConfig {
        let mut cfg = AgentConfig::new(
            self.state(),
            self.worker.clone(),
            WorkerBootId::parse(boot).unwrap(),
            PathBuf::from(env!("CARGO_BIN_EXE_belt")),
        );
        cfg.poll_ms = 25;
        cfg.inhibit_sleep = false;
        cfg.retry_ms = 200;
        cfg.retire_wait_ms = 15_000;
        cfg.secret_wait_ms = 15_000;
        cfg.term_grace_ms = 2_000;
        cfg.kill_wait_ms = 2_000;
        crate::proto_common::place_group_key(&cfg.group_key_path);
        cfg
    }
    fn start_with(&self, cfg: AgentConfig) -> Arc<Agent> {
        let agent = Agent::start(cfg, self.host.clone()).unwrap();
        self.agents.lock().unwrap().push(agent.clone());
        agent
    }
    /// The commands of this worker are admitted by their own budget, not by
    /// the cores and the load of the machine the test runs on: by default
    /// the budget is the number of logical CPUs, and a command weighs 2, so a
    /// small CI machine admits one command at a time and the next waits.
    /// `commands` is how many may run at once.
    pub(crate) fn admit_commands(&self, commands: u32) {
        crate::common::fixture_traffic_budget(&self.state(), commands * 2);
    }
    pub(crate) fn start(&self, boot: &str) -> Arc<Agent> {
        self.start_with(self.cfg(boot))
    }
    /// An agent whose admission window holds `window` attempts that are not
    /// terminal, of every member together (the default is 1 + 1).
    pub(crate) fn start_holding(&self, boot: &str, window: u32) -> Arc<Agent> {
        let mut cfg = self.cfg(boot);
        cfg.max_active_task = window;
        cfg.prefetch_per_worker = 0;
        self.start_with(cfg)
    }
    /// A new connection to the agent: its own stream and its own `hello`.
    async fn connect(&self, agent: &Arc<Agent>) -> Client {
        let (a, b) = duplex_pair(64 * 1024);
        let permits = Arc::new(Semaphore::new(64));
        tokio::spawn(serve_connection(
            agent.clone(),
            b,
            self.cluster.clone(),
            permits,
        ));
        connect(a, client_cfg(&self.cluster)).await.unwrap().client
    }
    /// [`Fx::connect`] for a parent that does not know `input_missing_v1`
    /// (spec 25.8 5b (b), old peers).
    async fn connect_old(&self, agent: &Arc<Agent>) -> Client {
        let (a, b) = duplex_pair(64 * 1024);
        tokio::spawn(serve_connection(
            agent.clone(),
            b,
            self.cluster.clone(),
            Arc::new(Semaphore::new(64)),
        ));
        let mut cfg = client_cfg(&self.cluster);
        cfg.features.retain(|v| v != INPUT_MISSING_FEATURE);
        connect(a, cfg).await.unwrap().client
    }
    /// [`Fx::connect`] with `ci_task_v1` offered by both sides explicitly
    /// (every build that delivers the frozen plan offers it anyway).
    async fn connect_ci(&self, agent: &Arc<Agent>) -> Client {
        use belt::worker::serve::serve_connection_offering;
        let (a, b) = duplex_pair(64 * 1024);
        let permits = Arc::new(Semaphore::new(64));
        let (agent, cluster) = (agent.clone(), self.cluster.clone());
        tokio::spawn(async move {
            serve_connection_offering(agent, b, cluster, permits, &[CI_TASK_FEATURE]).await
        });
        let mut cfg = client_cfg(&self.cluster);
        cfg.features.push(CI_TASK_FEATURE.to_string());
        connect(a, cfg).await.unwrap().client
    }
    pub(crate) fn store(&self) -> WorkerStore {
        WorkerStore::open_read_only(&self.state()).unwrap()
    }
    fn rec(&self, a: &AttemptId) -> AcceptedAttempt {
        self.store().get(a).unwrap().unwrap()
    }
    pub(crate) fn wait_terminal(&self, a: &AttemptId) -> Outcome {
        self.wait_terminal_within(a, T)
    }
    /// As `wait_terminal`, with a bound of the caller's choosing.
    ///
    /// The bound is on an attempt that stopped moving, not on the whole of
    /// it: it counts from the last step the attempt took (a new state or a
    /// command started), so a busy machine that only makes every step slower
    /// does not fail a test whose attempt keeps going. The steps are finite,
    /// so an attempt that never ends still fails.
    fn wait_terminal_within(&self, a: &AttemptId, within: Duration) -> Outcome {
        let store = self.store();
        let step = || {
            (
                store.get(a).unwrap().unwrap().state,
                store.launches(a).unwrap().len(),
            )
        };
        let mut last = step();
        let mut end = Instant::now() + within;
        while last.0 != AttemptState::Terminal {
            // Say where it stopped, not only that it did: the journal of the
            // attempt is what tells a stuck recovery from a slow one.
            assert!(
                Instant::now() < end,
                "timed out waiting for the attempt to end: {:?}; events: {:?}",
                store.get(a).unwrap().unwrap().state,
                store
                    .events_of_attempt(a, 200)
                    .unwrap()
                    .iter()
                    .map(|e| format!("{}@{} {}", e.kind, e.at_ms, e.payload))
                    .collect::<Vec<_>>()
            );
            std::thread::sleep(Duration::from_millis(20));
            let now = step();
            if now != last {
                last = now;
                end = Instant::now() + within;
            }
        }
        self.rec(a).termination.unwrap().outcome()
    }
    pub(crate) fn supervisors(&self, a: &AttemptId) -> Vec<i32> {
        pgrep(&supervisor_pattern(a))
    }
    /// The supervisors whose spec is under `dir`.
    fn supervisors_under(&self, dir: &Path) -> Vec<i32> {
        pgrep(&dir.to_string_lossy())
    }
    /// SIGKILL the attempt's supervisors: each only while it still is the
    /// process the search found (its identity and command line are read
    /// again right before the signal).
    pub(crate) fn kill_supervisors(&self, a: &AttemptId) {
        let pattern = supervisor_pattern(a);
        for pid in pgrep(&pattern) {
            crate::common::kill_if_command(pid, &pattern);
        }
    }
}

fn payload(script: &str) -> AttemptPayload {
    let d = Digest::of_bytes(b"x");
    let mut env = BTreeMap::new();
    env.insert("PATH".to_string(), "/usr/bin:/bin".to_string());
    AttemptPayload {
        ci_task: None,
        toolchains: None,
        outputs: Vec::new(),
        requirements: Default::default(),
        in_place: false,
        setup: None,
        run_id: RunId::generate(),
        task_id: TaskId::generate(),
        generation: Generation(1),
        source_id: SourceId::generate(),
        plan_digest: d.clone(),
        manifest_digest: d,
        permit_id: None,
        commands: vec![CommandSpec {
            setup_step: None,
            node_id: NodeId::parse("main").unwrap(),
            argv: vec!["/bin/sh".into(), "-c".into(), script.into()],
            cwd: String::new(),
            env,
            depends_on: vec![],
            timeout_ms: None,
        }],
        lease_ms: 60_000,
        command_timeout_ms: None,
        deadline_ms: None,
        resource_wait_timeout_ms: None,
        has_secret_bundle: false,
        artifacts: Vec::new(),
    }
}

fn decl(name: &str, path: &str, if_missing: MissingPolicy) -> ArtifactDecl {
    ArtifactDecl {
        name: name.into(),
        path: path.into(),
        if_missing,
    }
}

fn submit_req(a: &AttemptId, p: &AttemptPayload) -> Request {
    Request::SubmitAttempt(
        SubmitAttemptRequest::new(
            RequestId::generate(),
            CoordinatorEpoch(1),
            a.clone(),
            p.clone(),
        )
        .unwrap(),
    )
}

async fn call(c: &Client, r: Request) -> Result<Response, ApiError> {
    match c.call(r, T).await {
        Ok(r) => Ok(r),
        Err(CallError::Remote(e)) => Err(e),
        Err(e) => panic!("{e:?}"),
    }
}

async fn submit(c: &Client, a: &AttemptId, p: &AttemptPayload) -> SubmitAttemptResponse {
    match call(c, submit_req(a, p)).await.unwrap() {
        Response::SubmitAttempt(r) => r,
        other => panic!("{other:?}"),
    }
}

fn cancel_req(a: &AttemptId) -> Request {
    Request::CancelAttempt(CancelAttemptRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        coordinator_epoch: CoordinatorEpoch(1),
        attempt_id: a.clone(),
        generation: Generation(1),
        reason: None,
    })
}

fn retire_req(a: &AttemptId) -> Request {
    Request::RetireAttempt(RetireAttemptRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        coordinator_epoch: CoordinatorEpoch(1),
        attempt_id: a.clone(),
        generation: Generation(1),
    })
}

fn lines(p: &Path) -> usize {
    std::fs::read_to_string(p)
        .map(|t| t.lines().count())
        .unwrap_or(0)
}

/// A command that records each start and its PID, then stays.
pub(crate) fn stay(f: &Fx) -> (String, PathBuf, PathBuf) {
    let (marker, pidfile) = (f.path("starts"), f.path("pid"));
    let script = crate::fixture_process::script(&format!(
        "echo start >> {}; echo $$ > {}; while [ -d '{guard}' ]; do sleep 0.05; done",
        marker.display(),
        pidfile.display(),
        guard = pidfile.parent().unwrap().display()
    ));
    (script, marker, pidfile)
}

// ---------------------------------------------------------------- A18

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a18_an_attempt_resent_100_times_starts_its_command_once() {
    let f = fx();
    let agent = f.start("boot-a");
    let marker = f.path("starts");
    let p = payload(&format!("echo start >> {}; sleep 0.3", marker.display()));
    let a = AttemptId::generate();
    let mut tasks = Vec::new();
    // Four connections, 25 submits each, all at once.
    for _ in 0..4 {
        let c = f.connect(&agent).await;
        let (a, p) = (a.clone(), p.clone());
        tasks.push(tokio::spawn(async move {
            let mut fresh = 0;
            for _ in 0..25 {
                let r = submit(&c, &a, &p).await;
                assert_eq!(r.attempt_id, a);
                fresh += usize::from(!r.duplicate);
            }
            fresh
        }));
    }
    let mut fresh = 0;
    for t in tasks {
        fresh += t.await.unwrap();
    }
    assert_eq!(fresh, 1, "exactly one submit is the acceptance");
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    // Resends after the end change nothing either.
    let c = f.connect(&agent).await;
    let r = submit(&c, &a, &p).await;
    assert!(r.duplicate);
    assert_eq!(r.state, AttemptState::Terminal);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(lines(&marker), 1, "the command started once");
    assert_eq!(f.store().launches(&a).unwrap().len(), 1);
    assert_eq!(f.host.count(&format!("prepare {a}")), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_attempt_with_another_payload_is_a_conflict() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    let marker = f.path("starts");
    let p = payload(&format!("echo start >> {}", marker.display()));
    let a = AttemptId::generate();
    assert!(!submit(&c, &a, &p).await.duplicate);
    assert!(submit(&c, &a, &p).await.duplicate);

    // Another payload under the same attempt id, with its own correct hash.
    let mut other = p.clone();
    other.commands[0].argv[2] = "echo other".into();
    let e = call(&c, submit_req(&a, &other)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Conflict);
    assert_eq!(e.conflict_reason, Some(ConflictReason::PayloadMismatch));

    // A hash that is not the payload's is refused before anything is stored.
    let fresh = AttemptId::generate();
    let Request::SubmitAttempt(mut bad) = submit_req(&fresh, &p) else {
        unreachable!()
    };
    bad.payload.lease_ms += 1;
    let e = call(&c, Request::SubmitAttempt(bad)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput);
    assert!(f.store().get(&fresh).unwrap().is_none());

    // A working directory that leaves the workspace is refused too.
    let mut escape = p.clone();
    escape.commands[0].cwd = "../x".into();
    let e = call(&c, submit_req(&AttemptId::generate(), &escape))
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput);
    // So is a per-command timeout that is none.
    let mut timed = p.clone();
    timed.commands[0].timeout_ms = Some(0);
    let e = call(&c, submit_req(&AttemptId::generate(), &timed))
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput);

    // The stored attempt is still the first payload.
    let stored: AttemptPayload = serde_json::from_value(f.rec(&a).spec).unwrap();
    assert_eq!(stored, p);
    assert_eq!(lines(&marker), 0);
}

// ---------------------------------------------------------------- A19

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a19_a_submit_that_arrives_after_the_retire_is_refused() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let marker = f.path("starts");
    let p = payload(&format!("echo start >> {}", marker.display()));
    let a = AttemptId::generate();

    // The coordinator gave up on a submit it never saw answered and retires
    // the attempt before placing the task elsewhere.
    let Response::RetireAttempt(r) = call(&c, retire_req(&a)).await.unwrap() else {
        panic!()
    };
    assert!(r.tombstone);
    assert_eq!(r.status, RetireStatus::NotStarted);

    // The delayed submit arrives, on another connection, again and again.
    let late = f.connect(&agent).await;
    for _ in 0..3 {
        let e = call(&late, submit_req(&a, &p)).await.unwrap_err();
        assert_eq!(e.code, ErrorCode::Retired);
    }
    // The tombstone survives an agent restart.
    agent.shutdown();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Retired);
    let e = call(
        &c,
        Request::GetAttempt(GetAttemptRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, ErrorCode::Retired, "a tombstone is not NOT_FOUND");
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(lines(&marker), 0);
    assert_eq!(f.host.count(&format!("prepare {a}")), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a19_a_lost_ack_is_answered_by_the_resend_and_retire_stops_the_run() {
    let f = fx();
    let agent = f.start("boot-a");
    let (script, marker, pidfile) = stay(&f);
    let p = payload(&script);
    let a = AttemptId::generate();

    // The first submit is accepted, but its connection dies before the answer
    // is read: the coordinator does not know.
    {
        let c = f.connect(&agent).await;
        let _ = tokio::time::timeout(Duration::from_millis(1), c.call(submit_req(&a, &p), T)).await;
    }
    wait_for("the acceptance", || f.store().get(&a).unwrap().is_some());
    // It asks the same worker again and gets the existing attempt.
    let c = f.connect(&agent).await;
    let r = submit(&c, &a, &p).await;
    assert!(r.duplicate);
    wait_for("the command", || read_pid(&pidfile).is_some());
    let pid = read_pid(&pidfile).unwrap();

    // Retire: tombstone first, then the stop is confirmed.
    let Response::RetireAttempt(r) = call(&c, retire_req(&a)).await.unwrap() else {
        panic!()
    };
    assert!(r.tombstone);
    assert_eq!(r.status, RetireStatus::Stopped);
    assert!(!alive(pid), "the command is gone when retire says stopped");
    assert_eq!(f.rec(&a).termination.unwrap().outcome(), Outcome::Cancelled);
    assert!(f.rec(&a).retired);

    // Old submits and a second retire.
    let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Retired);
    let Response::RetireAttempt(r) = call(&c, retire_req(&a)).await.unwrap() else {
        panic!()
    };
    assert_eq!(r.status, RetireStatus::AlreadyTerminal);
    assert_eq!(lines(&marker), 1);
}

// ---------------------------------------------------------------- A23

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a23_a_restarted_agent_adopts_the_living_supervisor() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let (script, marker, pidfile) = stay(&f);
    let a = AttemptId::generate();
    submit(&c, &a, &payload(&script)).await;
    wait_for("the command", || read_pid(&pidfile).is_some());
    wait_for("the running state", || {
        f.rec(&a).state == AttemptState::Active
    });
    let pid = read_pid(&pidfile).unwrap();
    let sup = f.supervisors(&a);
    assert_eq!(sup.len(), 1);
    let epoch = agent.agent_epoch();

    // The agent goes away; the supervisor and the command do not.
    agent.shutdown();
    drop(c);
    assert!(alive(pid));

    let agent = f.start("boot-a");
    assert!(agent.agent_epoch() > epoch);
    let report = agent.startup_report();
    assert!(!report.boot_changed);
    assert_eq!(report.watched, vec![a.clone()]);
    assert!(report.settled.is_empty());
    // Give the watcher time to do something wrong.
    std::thread::sleep(Duration::from_millis(500));
    assert!(alive(pid), "the same command still runs");
    assert_eq!(f.supervisors(&a), sup, "no second supervisor");
    assert_eq!(lines(&marker), 1, "the command was not started again");
    assert_eq!(f.store().launches(&a).unwrap().len(), 1);
    assert_eq!(f.host.count(&format!("prepare {a}")), 1);
    assert_eq!(f.rec(&a).state, AttemptState::Active);

    // The adopted attempt obeys the new agent.
    let c = f.connect(&agent).await;
    let Response::CancelAttempt(r) = call(&c, cancel_req(&a)).await.unwrap() else {
        panic!()
    };
    assert_eq!(r.phase, CancelPhase::Accepted);
    assert_eq!(f.wait_terminal(&a), Outcome::Cancelled);
    assert!(!alive(pid));
    wait_for("the cleanup", || !f.host.ws_dir(&a).exists());
    let Response::CancelAttempt(r) = call(&c, cancel_req(&a)).await.unwrap() else {
        panic!()
    };
    assert_eq!(r.phase, CancelPhase::Completed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a23_a_dead_supervisor_is_recovered_and_the_command_is_not_started_again() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let (script, marker, pidfile) = stay(&f);
    let a = AttemptId::generate();
    submit(&c, &a, &payload(&script)).await;
    wait_for("the command", || read_pid(&pidfile).is_some());
    wait_for("the running state", || {
        f.rec(&a).state == AttemptState::Active
    });
    let pid = read_pid(&pidfile).unwrap();
    agent.shutdown();
    f.kill_supervisors(&a);
    wait_for("the supervisor to die", || f.supervisors(&a).is_empty());
    assert!(alive(pid), "the command outlives its supervisor");

    // The database still says active. The agent must not run it again: the
    // new supervisor stops what is left and fixes the result.
    assert_eq!(f.rec(&a).state, AttemptState::Active);
    let _agent = f.start("boot-a");
    assert_eq!(f.wait_terminal(&a), Outcome::Interrupted);
    assert!(!alive(pid));
    assert_eq!(lines(&marker), 1);
    assert_eq!(f.store().launches(&a).unwrap().len(), 1);
}

// ---------------------------------------------------------------- A24

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a24_a_changed_boot_id_interrupts_everything_and_a_retry_runs() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let (script, marker, pidfile) = stay(&f);
    let running = AttemptId::generate();
    let p_running = payload(&script);
    submit(&c, &running, &p_running).await;
    wait_for("the command", || read_pid(&pidfile).is_some());
    let pid = read_pid(&pidfile).unwrap();
    // Read while the command runs: what the simulated restart kills is this
    // process and its group, never whatever has the number later.
    let pid_start = crate::common::identity_of(pid as u32).expect("the running command");

    // A second attempt is accepted but still waits for its secret bundle.
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    let waiting = AttemptId::generate();
    let waiting_marker = f.path("waiting-starts");
    let p_waiting = payload(&format!("echo start >> {}", waiting_marker.display()));
    submit(&c, &waiting, &p_waiting).await;
    wait_for("the preparation", || {
        f.rec(&waiting).state == AttemptState::Preparing
            && f.host.count(&format!("prepare {waiting}")) == 1
    });

    // The machine restarts: nothing survives. (Simulated: the processes are
    // killed and the next agent is told another boot ID.)
    agent.shutdown();
    f.kill_supervisors(&running);
    crate::common::kill_recorded_group(pid as u32, &pid_start);
    wait_for("the processes to die", || {
        f.supervisors(&running).is_empty() && !alive(pid)
    });
    f.host.secrets_ready.store(true, Ordering::SeqCst);

    let agent = f.start("boot-b");
    let report = agent.startup_report().clone();
    assert!(report.boot_changed);
    // The one that never started is fixed before the agent serves anything.
    assert_eq!(report.settled, vec![waiting.clone()]);
    assert_eq!(
        f.rec(&waiting).termination.unwrap().outcome(),
        Outcome::Interrupted
    );
    assert_eq!(f.wait_terminal(&running), Outcome::Interrupted);
    wait_for("the cleanup", || {
        !f.host.ws_dir(&running).exists() && !f.host.ws_dir(&waiting).exists()
    });
    assert_eq!(lines(&marker), 1);
    assert_eq!(
        lines(&waiting_marker),
        0,
        "it is not started after a reboot"
    );
    assert_eq!(f.host.count(&format!("prepare {waiting}")), 1);

    // After `interrupted` the same task can be tried again as a new attempt.
    let c = f.connect(&agent).await;
    let mut again = p_waiting.clone();
    again.generation = Generation(2);
    let retry = AttemptId::generate();
    assert!(!submit(&c, &retry, &again).await.duplicate);
    assert_eq!(f.wait_terminal(&retry), Outcome::Succeeded);
    assert_eq!(lines(&waiting_marker), 1);

    // The next start under the same boot ID is an ordinary restart.
    agent.shutdown();
    let agent = f.start("boot-b");
    assert!(!agent.startup_report().boot_changed);
}

// ------------------------------------------------------- cancel, secrets

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_before_the_start_means_the_command_never_starts() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    let marker = f.path("starts");
    let p = payload(&format!("echo start >> {}", marker.display()));
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    wait_for("the workspace", || f.host.ws_dir(&a).exists());
    let Response::CancelAttempt(r) = call(&c, cancel_req(&a)).await.unwrap() else {
        panic!()
    };
    assert_eq!((r.phase, r.tombstone), (CancelPhase::Accepted, false));
    assert_eq!(f.wait_terminal(&a), Outcome::Cancelled);
    wait_for("the cleanup", || !f.host.ws_dir(&a).exists());
    assert!(f.supervisors(&a).is_empty());
    assert_eq!(lines(&marker), 0);
    assert!(f.store().launches(&a).unwrap().is_empty());

    // A cancel for an attempt that has not arrived keeps a tombstone.
    let unknown = AttemptId::generate();
    let Response::CancelAttempt(r) = call(&c, cancel_req(&unknown)).await.unwrap() else {
        panic!()
    };
    assert!(r.tombstone);
    assert_eq!(r.state, None);
    let e = call(&c, submit_req(&unknown, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Retired);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_command_waits_for_its_secret_bundle() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    let mut p = payload("cat .env > out; test \"$(cat out)\" = token");
    p.has_secret_bundle = true;
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    wait_for("the workspace record", || {
        f.state()
            .join("attempts")
            .join(a.as_str())
            .join("workspace.json")
            .exists()
    });
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(f.rec(&a).state, AttemptState::Preparing);
    let put = Request::SecretBundlePut(SecretBundlePutRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        coordinator_epoch: CoordinatorEpoch(1),
        attempt_id: a.clone(),
        generation: Generation(1),
        files: vec![SecretFile {
            path: ".env".into(),
            hmac_digest: HmacDigest::parse(&format!("hmac-sha256:{}", "a".repeat(64))).unwrap(),
            content: Bytes(b"token".to_vec()),
        }],
    });
    let Response::SecretBundlePut(r) = call(&c, put.clone()).await.unwrap() else {
        panic!()
    };
    assert_eq!(r.placed, 1);
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    // Once it started, nothing more is placed.
    let e = call(&c, put).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Conflict);
}

// ------------------------------------- receipts, masking, order, timeouts

async fn watched(c: &Client, a: &AttemptId) -> Vec<AttemptEvent> {
    let Response::WatchEvents(w) = call(
        c,
        Request::WatchEvents(WatchEventsRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: Some(a.clone()),
            after_seq: 0,
            limit: 500,
        }),
    )
    .await
    .unwrap() else {
        panic!()
    };
    w.events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_events_shows_the_receipts_of_the_command_in_the_order_they_were_reached() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    submit(&c, &a, &payload("sleep 0.5")).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    assert_eq!(failure_reason_of(&c, &a).await, None);
    let ev = watched(&c, &a).await;
    let receipts: Vec<Receipt> = ev.iter().filter_map(|e| e.receipt).collect();
    assert_eq!(
        receipts,
        [
            Receipt::WorkerAccepted,
            Receipt::CommandRegistered,
            Receipt::Running,
            Receipt::Terminal
        ],
        "{ev:?}"
    );
    for r in [Receipt::CommandRegistered, Receipt::Running] {
        let e = ev.iter().find(|e| e.receipt == Some(r)).unwrap();
        assert_eq!((e.kind, e.state), (EventKind::ReceiptReached, None));
    }
    assert!(ev.iter().all(|e| e.kind != EventKind::LeaseExpired));
    // The same receipts, with the same times, as the status shows.
    let rec = f.rec(&a);
    assert!(rec.receipts.reached(Receipt::CommandRegistered));
    assert!(rec.receipts.reached(Receipt::Running));
}

/// Every regular file below `dir` that holds `needle`.
fn files_holding(dir: &Path, needle: &[u8]) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        // The directory is alive: one that went meanwhile holds nothing.
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in entries.flatten() {
            let p = e.path();
            let Ok(meta) = std::fs::symlink_metadata(&p) else {
                continue;
            };
            if meta.is_dir() {
                stack.push(p);
            } else if meta.is_file() {
                let name = e.file_name();
                let bytes = if matches!(
                    name.to_str(),
                    Some("worker.db" | "worker.db-wal" | "worker.db-shm")
                ) {
                    // A raw close in this process would release SQLite's POSIX
                    // locks. A separate process preserves those locks and scans
                    // all physical bytes, including WAL and deleted-row pages.
                    let output = std::process::Command::new("/bin/cat")
                        .arg(&p)
                        .output()
                        .unwrap();
                    if output.status.success() {
                        output.stdout
                    } else if !p.exists() {
                        Vec::new() // SQLite can retire a WAL/SHM between entries.
                    } else {
                        panic!("could not inspect SQLite file {}", p.display());
                    }
                } else {
                    std::fs::read(&p).unwrap_or_default()
                };
                if bytes.windows(needle.len()).any(|w| w == needle) {
                    found.push(p);
                }
            }
        }
    }
    found
}

async fn read_all(c: &Client, a: &AttemptId, stream: LogStream) -> Vec<u8> {
    let Response::ReadLog(log) = call(
        c,
        Request::ReadLog(ReadLogRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
            node_id: NodeId::parse("main").unwrap(),
            stream,
            offset: 0,
            max_bytes: 1 << 20,
        }),
    )
    .await
    .unwrap() else {
        panic!()
    };
    log.data.0
}

#[test]
fn secret_scan_uses_an_isolated_reader_including_live_wal_events() {
    let dir = crate::test_tmp::tempdir().unwrap();
    let worker = WorkerId::parse("snapshot-worker").unwrap();
    let store = WorkerStore::open(dir.path(), &worker).unwrap();
    // An event of an attempt is written only while the attempt has a row.
    let attempt = AttemptId::generate();
    store
        .for_member(&CoordinatorId::generate())
        .submit(
            belt::storage::NewAcceptance {
                lease: None,
                attempt_id: attempt.clone(),
                run_id: RunId::generate(),
                task_id: TaskId::generate(),
                generation: Generation(1),
                payload_hash: PayloadHash::parse(&format!("sha256:{}", "a".repeat(64))).unwrap(),
                coordinator_epoch: CoordinatorEpoch(1),
                spec: serde_json::json!({"cmd": "true"}),
            },
            1,
        )
        .unwrap();
    // Put the schema in the main DB first. The following single event commit
    // then stays below SQLite's automatic WAL checkpoint threshold.
    let checkpoint = rusqlite::Connection::open(dir.path().join("worker.db")).unwrap();
    checkpoint
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    drop(checkpoint);
    let marker = "synthetic-snapshot-marker-123456789";
    store
        .append_event(
            None,
            Some(&attempt),
            "snapshot-check",
            &serde_json::json!({"marker": marker}),
            1,
        )
        .unwrap();
    assert!(
        std::fs::metadata(dir.path().join("worker.db-wal"))
            .unwrap()
            .len()
            > 32
    );
    assert!(
        files_holding(dir.path(), marker.as_bytes()).contains(&dir.path().join("worker.db-wal"))
    );
    let readonly = WorkerStore::open_read_only(dir.path()).unwrap();
    assert_eq!(
        readonly
            .events_of(&attempt, "snapshot-check")
            .unwrap()
            .len(),
        1
    );
    drop(readonly);
    let connection = rusqlite::Connection::open(dir.path().join("worker.db")).unwrap();
    let deleted_marker = "synthetic-deleted-scan-marker-987654321";
    connection
        .execute_batch("CREATE TABLE physical_scan_probe(value TEXT)")
        .unwrap();
    connection
        .execute(
            "INSERT INTO physical_scan_probe VALUES (?1)",
            [deleted_marker],
        )
        .unwrap();
    connection
        .execute("DELETE FROM physical_scan_probe", [])
        .unwrap();
    assert_eq!(
        connection
            .query_row("SELECT count(*) FROM physical_scan_probe", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    drop(connection);
    // Logical deletion must not hide bytes still present in physical WAL pages.
    assert!(files_holding(dir.path(), deleted_marker.as_bytes())
        .contains(&dir.path().join("worker.db-wal")));
    assert_eq!(
        WorkerStore::open_read_only(dir.path())
            .unwrap()
            .events_of(&attempt, "snapshot-check")
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_secret_of_the_bundle_never_reaches_the_spool_the_journal_or_a_file_left_behind() {
    const SECRET: &str = "s3cr3t-Value-0123456789";
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    let go = f.path("go");
    // Printed whole, on both streams, and split over two writes.
    let script = format!(
        "cat .env; cat .env >&2; printf 'half=%s' s3cr3t-Value-; sleep 0.2; echo 0123456789; \
         while [ ! -e {} ] && [ -d '{guard}' ]; do sleep 0.05; done; echo end-of-output",
        go.display(),
        guard = go.parent().unwrap().display()
    );
    let mut p = payload(&script);
    p.has_secret_bundle = true;
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    wait_for("the workspace record", || workspace_record(&f, &a).exists());
    let put = Request::SecretBundlePut(SecretBundlePutRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        coordinator_epoch: CoordinatorEpoch(1),
        attempt_id: a.clone(),
        generation: Generation(1),
        files: vec![SecretFile {
            path: ".env".into(),
            hmac_digest: HmacDigest::parse(&format!("hmac-sha256:{}", "a".repeat(64))).unwrap(),
            content: Bytes(format!("API_TOKEN={SECRET}\nPORT=80\n").into_bytes()),
        }],
    });
    call(&c, put).await.unwrap();
    wait_for("the running state", || {
        f.rec(&a).state == AttemptState::Active
    });
    // While it runs, the one file of the state directory that holds the
    // value is the supervisor's spec, readable by this user alone.
    let spec = f
        .state()
        .join("attempts")
        .join(a.as_str())
        .join("supervise.json");
    let mode = std::fs::metadata(&spec).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    wait_for("the output", || {
        let log = f.state().join("attempts").join(a.as_str()).join("logs");
        !files_holding(&log, b"half=").is_empty()
    });
    assert_eq!(
        files_holding(&f.state(), SECRET.as_bytes()).as_slice(),
        std::slice::from_ref(&spec)
    );
    f.host.fail_cleanup.store(true, Ordering::SeqCst);
    std::fs::write(&go, "").unwrap();
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);

    wait_for("the failed terminal cleanup", || {
        events(&f, &a, "agent_cleanup_failed") == 1
    });
    assert!(f.host.ws_dir(&a).join(".env").exists());
    assert!(
        !spec.exists(),
        "the masking spec goes even if host cleanup fails"
    );
    f.host.fail_cleanup.store(false, Ordering::SeqCst);
    wait_for("supervise-only terminal cleanup", || {
        agent.supervise();
        !f.host.ws_dir(&a).exists() && !workspace_record(&f, &a).exists()
    });
    assert!(f.rec(&a).acked_at_ms.is_none());
    assert!(f
        .state()
        .join("attempts")
        .join(a.as_str())
        .join("logs")
        .exists());
    let _retained_result = result_of(&c, &a).await;

    let out = String::from_utf8(read_all(&c, &a, LogStream::Stdout).await).unwrap();
    assert!(out.contains("API_TOKEN=***"), "{out}");
    assert!(out.contains("half=***"), "{out}");
    assert!(out.contains("end-of-output"), "{out}");
    // A value too short to mask stays, and is counted once in the journal.
    assert!(out.contains("PORT=80"), "{out}");
    assert_eq!(events(&f, &a, "agent_mask_skipped"), 1);
    assert!(
        !out.contains(SECRET) && !out.contains("0123456789"),
        "{out}"
    );
    // The spec that carried the values goes with the workspace, and then
    // nothing the worker keeps (spool, database, its journal) holds it.
    wait_for("the spec to go", || !spec.exists());
    assert_eq!(
        files_holding(&f.state(), SECRET.as_bytes()),
        Vec::<PathBuf>::new()
    );
    let journal = f.store().events_of_attempt(&a, 1000).unwrap();
    assert!(journal
        .iter()
        .all(|e| !e.payload.to_string().contains(SECRET)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_agent_restarted_after_the_bundle_arrived_still_masks_it() {
    const SECRET: &str = "another-S3cret-value";
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    let mut p = payload("cat .env");
    p.has_secret_bundle = true;
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    wait_for("the workspace record", || workspace_record(&f, &a).exists());
    // The file is in place, but the agent goes before it says "ready".
    std::fs::write(f.host.ws_dir(&a).join(".env"), format!("KEY={SECRET}\n")).unwrap();
    agent.shutdown();
    drop(c);
    assert_eq!(f.rec(&a).state, AttemptState::Preparing);
    f.host.secrets_ready.store(true, Ordering::SeqCst);
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    let out = String::from_utf8(read_all(&c, &a, LogStream::Stdout).await).unwrap();
    assert_eq!(out.trim(), "KEY=***");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_secret_file_sent_while_the_mask_is_made_is_refused_and_never_placed() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    let mut p = payload("cat .env");
    p.has_secret_bundle = true;
    let a = AttemptId::generate();
    let put = |content: &str| {
        let Request::SecretBundlePut(mut r) = put_req(&a) else {
            panic!()
        };
        r.files[0].content = Bytes(content.as_bytes().to_vec());
        Request::SecretBundlePut(r)
    };
    // The values are read for the mask; before the attempt is `Ready`,
    // another file for the same path arrives (this host would overwrite).
    let late = put("KEY=a-later-S3cret-value\n");
    type Answer = Result<Response, ApiError>;
    let (seen_tx, seen_rx) = mpsc::channel::<(Option<Answer>, mpsc::Receiver<Answer>)>();
    {
        let agent = agent.clone();
        let member = super::proto_common::coordinator_of(&f.cluster);
        *f.host.on_mask.lock().unwrap() = Some(Box::new(move |_| {
            let (tx, rx) = mpsc::channel();
            let (agent, late, member) = (agent.clone(), late.clone(), member.clone());
            std::thread::spawn(move || {
                let session = Session {
                    coordinator_id: member,
                    coordinator_epoch: CoordinatorEpoch(1),
                };
                let _ = tx.send(agent.handle(session.clone(), late));
            });
            // Long enough for a put that is not kept out to be answered; a
            // put that is kept out is never answered in here.
            let early = rx.recv_timeout(Duration::from_millis(500)).ok();
            let _ = seen_tx.send((early, rx));
        }));
    }
    submit(&c, &a, &p).await;
    wait_for("the workspace record", || workspace_record(&f, &a).exists());
    call(&c, put("KEY=the-first-S3cret-value\n")).await.unwrap();
    let (early, later) = seen_rx.recv_timeout(T).unwrap();
    assert!(
        early.is_none(),
        "answered while the mask was made: {early:?}"
    );
    // Answered once the attempt is `Ready`: too late, for good.
    let e = later.recv_timeout(T).unwrap().unwrap_err();
    assert_eq!(e.code, ErrorCode::Conflict, "{e:?}");
    *f.host.on_mask.lock().unwrap() = None;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    assert_eq!(f.host.count(&format!("place {a}")), 1);
    // What the command read is what the mask was made of.
    let out = String::from_utf8(read_all(&c, &a, LogStream::Stdout).await).unwrap();
    assert_eq!(out.trim(), "KEY=***");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_secret_that_cannot_be_masked_keeps_the_command_from_starting() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.binary_secret.store(true, Ordering::SeqCst);
    let marker = f.path("ran");
    let a = AttemptId::generate();
    submit(&c, &a, &payload(&format!("touch {}", marker.display()))).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Failed);
    assert!(!marker.exists());
    assert!(f.store().launches(&a).unwrap().is_empty());
    assert_eq!(events(&f, &a, "agent_prepare_failed"), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_preparation_is_in_the_attempts_log_and_the_attempt_never_starts() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.binary_secret.store(true, Ordering::SeqCst);
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Failed);
    assert!(f.store().launches(&a).unwrap().is_empty());
    let log = String::from_utf8(read_all(&c, &a, LogStream::Stderr).await).unwrap();
    assert!(
        log.starts_with("belt: preparing the workspace failed: "),
        "{log}"
    );
    assert!(read_all(&c, &a, LogStream::Stdout).await.is_empty());
    // Referenced like any attempt's logs: it counts for the task and GC.
    let again = f
        .store()
        .add_blob_ref(
            &NewBlobRef {
                ref_id: format!("{a}:logs"),
                attempt_id: a.to_string(),
                kind: BlobKind::Log,
                locator: belt::supervisor::spool_plan::logs_locator(&a),
            },
            1,
        )
        .unwrap_err();
    assert!(
        matches!(&again, belt::storage::StorageError::Sqlite(_)),
        "{again:?}"
    );
}

/// The log of a failed preparation is written once the attempt is past
/// `Preparing`, so an agent that died with the log half written finds an
/// attempt it settles: it does not prepare it again (the preparation could
/// succeed this time and start commands over a closed log), and the text is
/// not written twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attempt_whose_failure_log_was_begun_is_settled_not_prepared_again() {
    let f = fx();
    let state = f.state();
    std::fs::create_dir_all(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o755)).unwrap();
    let a = AttemptId::generate();
    {
        let store = WorkerStore::open(&state, &WorkerId::parse("w-test").unwrap()).unwrap();
        let p = payload("true");
        let req = SubmitAttemptRequest::new(
            RequestId::generate(),
            CoordinatorEpoch(1),
            a.clone(),
            p.clone(),
        )
        .unwrap();
        store
            .submit(
                belt::storage::NewAcceptance {
                    lease: None,
                    attempt_id: a.clone(),
                    run_id: p.run_id.clone(),
                    task_id: p.task_id.clone(),
                    generation: p.generation,
                    payload_hash: req.payload_hash,
                    coordinator_epoch: CoordinatorEpoch(1),
                    spec: serde_json::to_value(&p).unwrap(),
                },
                belt::platform::wall_ms(),
            )
            .unwrap();
        for to in [AttemptState::Preparing, AttemptState::Finalizing] {
            store.transition(&a, to, belt::platform::wall_ms()).unwrap();
        }
        // The first failure's text is in the spool; the process died before
        // it was closed.
        let spool =
            belt::supervisor::spool::AttemptSpool::open(&state.join("attempts"), &a, 1 << 20)
                .unwrap();
        spool
            .writer(LogStream::Stderr)
            .append(b"belt: preparing the workspace failed: the first time\n")
            .unwrap();
    }
    std::fs::write(state.join("boot_id"), "boot-a").unwrap();
    let agent = f.start("boot-a");
    f.wait_terminal(&a);
    drop(agent);
    assert!(f.store().launches(&a).unwrap().is_empty());
    assert_eq!(f.host.count(&format!("prepare {a}")), 0);
    // Closed, and the text is there once.
    let reader = belt::supervisor::spool::SpoolReader::open(&state.join("attempts"), &a).unwrap();
    assert!(reader.finished());
    let chunk = reader.read(LogStream::Stderr, 0, 1 << 20).unwrap();
    assert_eq!(
        chunk.data,
        b"belt: preparing the workspace failed: the first time\n"
    );
    assert_eq!(
        f.store().log_position(&a, "stderr").unwrap().written_bytes,
        chunk.data.len() as u64
    );
}

/// Put an attempt that failed its preparation in `Finalizing` in the state
/// directory of `f`, as an agent that died there leaves it, with the journal
/// record that says it was closed for the failure. Returns the state directory.
fn seed_failed_preparation(f: &Fx, a: &AttemptId) -> PathBuf {
    seed_preparation(f, a, true)
}

/// `closed`: the attempt is `Finalizing` with the record of its failed
/// preparation; otherwise it is `Preparing` and only the failure is in the
/// journal (a second try is to follow).
fn seed_preparation(f: &Fx, a: &AttemptId, closed: bool) -> PathBuf {
    let state = f.state();
    std::fs::create_dir_all(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o755)).unwrap();
    let store = WorkerStore::open(&state, &WorkerId::parse("w-test").unwrap()).unwrap();
    let p = payload("true");
    let req = SubmitAttemptRequest::new(
        RequestId::generate(),
        CoordinatorEpoch(1),
        a.clone(),
        p.clone(),
    )
    .unwrap();
    store
        .submit(
            belt::storage::NewAcceptance {
                lease: None,
                attempt_id: a.clone(),
                run_id: p.run_id.clone(),
                task_id: p.task_id.clone(),
                generation: p.generation,
                payload_hash: req.payload_hash,
                coordinator_epoch: CoordinatorEpoch(1),
                spec: serde_json::to_value(&p).unwrap(),
            },
            belt::platform::wall_ms(),
        )
        .unwrap();
    let to: &[AttemptState] = if closed {
        &[AttemptState::Preparing, AttemptState::Finalizing]
    } else {
        &[AttemptState::Preparing]
    };
    for to in to {
        store.transition(a, *to, belt::platform::wall_ms()).unwrap();
    }
    store
        .append_event(
            Some(&p.run_id),
            Some(a),
            if closed {
                "agent_prepare_closed"
            } else {
                "agent_prepare_failed"
            },
            &serde_json::json!({}),
            belt::platform::wall_ms(),
        )
        .unwrap();
    std::fs::write(state.join("boot_id"), "boot-a").unwrap();
    state
}

/// A settle of a failed preparation that fails once (here: the log cannot be
/// referenced) is repeated in the same process with what it had: the attempt
/// ends as failed, not as interrupted (the recovery of an attempt that is
/// already `Finalizing` knows nothing of the failure), and the log is
/// written once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_preparation_whose_log_failed_once_is_settled_as_failed_with_the_log_once() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.binary_secret.store(true, Ordering::SeqCst);
    let db = rusqlite::Connection::open(f.state().join("worker.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fixture_deny_log_ref BEFORE INSERT ON blob_ref WHEN NEW.kind='log' BEGIN SELECT RAISE(ABORT,'fixture log reference failure'); END;",
    )
    .unwrap();
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    wait_for("the failed settle", || {
        events(&f, &a, "agent_settle_failed") == 1
    });
    assert_eq!(f.rec(&a).state, AttemptState::Finalizing);
    db.execute_batch("DROP TRIGGER fixture_deny_log_ref")
        .unwrap();
    assert_eq!(f.wait_terminal(&a), Outcome::Failed);
    assert!(f.store().launches(&a).unwrap().is_empty());
    assert_eq!(events(&f, &a, "agent_prepare_failed"), 1);
    assert_eq!(events(&f, &a, "spool_failed"), 0);
    let log = String::from_utf8(read_all(&c, &a, LogStream::Stderr).await).unwrap();
    assert_eq!(
        log.matches("belt: preparing the workspace failed: ")
            .count(),
        1,
        "{log}"
    );
}

/// A log that cannot be kept for good does not keep the attempt from ending:
/// after a few settles in a row the attempt is settled without it, still as
/// failed, and the journal says the log was given up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_preparation_whose_log_cannot_be_kept_still_ends_as_failed() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    cfg.retry_ms = 10;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    f.host.binary_secret.store(true, Ordering::SeqCst);
    let db = rusqlite::Connection::open(f.state().join("worker.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fixture_deny_log_ref BEFORE INSERT ON blob_ref WHEN NEW.kind='log' BEGIN SELECT RAISE(ABORT,'fixture log reference failure'); END;",
    )
    .unwrap();
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    // The fallback notes the failure first and references the log after: the
    // fixture still denies the reference, so the attempt waits for it.
    wait_for("the log to be given up", || {
        events(&f, &a, "spool_failed") == 1
    });
    assert_ne!(f.rec(&a).state, AttemptState::Terminal);
    db.execute_batch("DROP TRIGGER fixture_deny_log_ref")
        .unwrap();
    assert_eq!(f.wait_terminal(&a), Outcome::Failed);
    assert_eq!(events(&f, &a, "spool_failed"), 1);
    assert!(f.store().launches(&a).unwrap().is_empty());
}

/// An attempt whose spool cannot be looked at (a file where its log
/// directory goes) is settled without one when no log was to be written: an
/// attempt that cannot end is worse than one whose log is lost. A restarted
/// agent ends an attempt whose preparation failed as failed, from the
/// journal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attempt_whose_spool_is_unusable_is_settled_without_it() {
    let f = fx();
    // A failed preparation that was settled by an agent that died.
    let failed = AttemptId::generate();
    let state = seed_failed_preparation(&f, &failed);
    let dir = belt::supervisor::spool::logs_dir(&state.join("attempts"), &failed);
    std::fs::create_dir_all(dir.parent().unwrap()).unwrap();
    std::fs::write(&dir, b"a file where the directory goes").unwrap();
    let agent = f.start("boot-a");
    assert_eq!(f.wait_terminal(&failed), Outcome::Failed);
    assert_eq!(events(&f, &failed, "spool_failed"), 1);
    assert!(f.store().launches(&failed).unwrap().is_empty());
    assert_eq!(f.host.count(&format!("prepare {failed}")), 0);
    drop(agent);
}

/// A preparation that failed and was done again, then stopped before any
/// command ran, ends as the stop says (interrupted after a restart, which
/// the coordinator places again; cancelled after a cancel), not as failed:
/// only an attempt closed for its failed preparation ends as failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_preparation_that_failed_and_was_done_again_ends_as_the_stop_says() {
    for cancel in [false, true] {
        let f = fx();
        let a = AttemptId::generate();
        let state = seed_preparation(&f, &a, false);
        {
            let store = WorkerStore::open(&state, &WorkerId::parse("w-test").unwrap()).unwrap();
            if cancel {
                store
                    .cancel(&a, CoordinatorEpoch(1), belt::platform::wall_ms())
                    .unwrap();
            }
        }
        // The same boot after a cancel; another one for a restart.
        let agent = f.start(if cancel { "boot-a" } else { "boot-b" });
        let term = f.wait_terminal(&a);
        drop(agent);
        assert_eq!(
            term,
            if cancel {
                Outcome::Cancelled
            } else {
                Outcome::Interrupted
            }
        );
        assert!(f.store().launches(&a).unwrap().is_empty());
    }
}

fn command(name: &str, script: &str, depends_on: &[&str]) -> CommandSpec {
    let mut c = payload(script).commands.remove(0);
    c.node_id = NodeId::parse(name).unwrap();
    c.depends_on = depends_on
        .iter()
        .map(|d| NodeId::parse(d).unwrap())
        .collect();
    c
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_command_runs_after_the_ones_it_depends_on_also_when_they_are_given_later() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let order = f.path("order");
    let say = |name: &str| format!("echo {name} >> {}", order.display());
    let mut p = payload("true");
    p.commands = vec![
        command("test", &say("test"), &["build", "fetch"]),
        command("build", &say("build"), &["fetch"]),
        command("lint", &say("lint"), &[]),
        command("fetch", &say("fetch"), &[]),
    ];
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    assert_eq!(
        std::fs::read_to_string(&order).unwrap(),
        "lint\nfetch\nbuild\ntest\n"
    );
    let launched: Vec<String> = f
        .store()
        .launches(&a)
        .unwrap()
        .into_iter()
        .map(|l| l.0.to_string())
        .collect();
    assert_eq!(launched, ["lint", "fetch", "build", "test"]);

    // A dependency that fails: what waits for it never starts.
    let mut p = payload("true");
    p.commands = vec![
        command("test", &say("never"), &["build"]),
        command("build", "exit 7", &[]),
    ];
    let b = AttemptId::generate();
    submit(&c, &b, &p).await;
    assert_eq!(f.wait_terminal(&b), Outcome::Failed);
    assert_eq!(f.store().launches(&b).unwrap().len(), 1);
    assert!(!std::fs::read_to_string(&order).unwrap().contains("never"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_command_s_own_timeout_overrides_the_default_of_the_attempt() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    // Longer than the default: the command may take its time.
    let mut p = payload("sleep 1.2");
    p.command_timeout_ms = Some(400);
    p.commands[0].timeout_ms = Some(30_000);
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    // Shorter than the default, and with no default at all.
    for default in [Some(60_000), None] {
        let mut p = payload(&crate::fixture_process::script("sleep 30"));
        p.command_timeout_ms = default;
        p.commands[0].timeout_ms = Some(400);
        let b = AttemptId::generate();
        let started = Instant::now();
        submit(&c, &b, &p).await;
        assert_eq!(f.wait_terminal(&b), Outcome::TimedOut);
        assert!(started.elapsed() < Duration::from_secs(15));
        let t = f.rec(&b).termination.unwrap();
        assert_eq!(t.timeout().unwrap().kind, belt::state::TimeoutKind::Command);
    }
}

// ------------------------------------------------- results, events, GC

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_is_collected_before_ack_collected_and_the_acknowledged_attempt_goes_at_once() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    // Keep nothing longer than necessary: only the missing ACK protects.
    cfg.retention_ms = 0;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    submit(&c, &a, &payload("echo output")).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);

    // The supervisor stored the command's output and references it.
    let logs = f.state().join("attempts").join(a.as_str()).join("logs");
    let stored = || std::fs::read_dir(&logs).is_ok_and(|mut d| d.next().is_some());
    assert!(stored(), "the output of the command is in the spool");

    std::thread::sleep(Duration::from_millis(5));
    for _ in 0..3 {
        let report = agent.gc().unwrap();
        assert!(report.removed.is_empty(), "{report:?}");
        agent.tick();
        assert!(stored());
    }

    let get = |generation| {
        Request::GetResult(GetResultRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
            generation: Generation(generation),
        })
    };
    let e = call(&c, get(2)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Conflict);
    let Response::GetResult(result) = call(&c, get(1)).await.unwrap() else {
        panic!()
    };
    assert_eq!(result.termination.outcome(), Outcome::Succeeded);
    let ack = |digest: Digest| {
        Request::AckCollected(AckCollectedRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
            generation: Generation(1),
            result_digest: digest,
        })
    };
    // An ACK for something else than this result releases nothing.
    let e = call(&c, ack(Digest::of_bytes(b"other"))).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Conflict);
    assert!(agent.gc().unwrap().removed.is_empty());
    assert!(stored());

    let spec: AttemptPayload = serde_json::from_value(f.rec(&a).spec).unwrap();
    wait_for("the supervisor exits", || f.supervisors(&a).is_empty());
    let Response::AckCollected(r) = call(&c, ack(result.result_digest.clone())).await.unwrap()
    else {
        panic!()
    };
    assert!(r.released);
    // Spec 25.6 (i): with attempt_release_v1 the acknowledged attempt goes
    // at once: its directory, its row, its children and its events; a
    // record answers for it.
    assert!(!logs.exists());
    assert!(!f.state().join("attempts").join(a.as_str()).exists());
    assert!(!f
        .state()
        .join("supervisors")
        .join(format!("{a}.lock"))
        .exists());
    assert!(f.store().get(&a).unwrap().is_none());
    assert!(f.store().events_of_attempt(&a, 10).unwrap().is_empty());
    // The acknowledgement sent again finds nothing (the parent closes on it).
    let e = call(&c, ack(result.result_digest.clone()))
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::NotFound);
    // No submit was in flight: the released record went at once.
    assert_eq!(agent.releases_waiting(), 0);
    let _ = spec;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_events_logs_lease_and_inspect_answer_from_the_store() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let (script, _marker, pidfile) = stay(&f);
    let a = AttemptId::generate();
    submit(&c, &a, &payload(&script)).await;
    wait_for("the command", || read_pid(&pidfile).is_some());
    wait_for("the running state", || {
        f.rec(&a).state == AttemptState::Active
    });

    let renew = |seq| {
        Request::RenewLease(RenewLeaseRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            coordinator_epoch: CoordinatorEpoch(1),
            attempt_id: a.clone(),
            generation: Generation(1),
            lease_seq: seq,
            lease_ms: 60_000,
        })
    };
    let Response::RenewLease(r) = call(&c, renew(1)).await.unwrap() else {
        panic!()
    };
    assert!(r.extended);
    assert_eq!(r.lease_remaining_ms, 60_000);
    let Response::RenewLease(r) = call(&c, renew(1)).await.unwrap() else {
        panic!()
    };
    assert!(!r.extended, "a replay does not extend");

    let Response::Inspect(i) = call(
        &c,
        Request::Inspect(InspectRequest {
            preparation_observations: None,
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
        }),
    )
    .await
    .unwrap() else {
        panic!()
    };
    assert_eq!((i.active_task, i.prefetch_pending), (1, 0));
    assert_eq!(i.agent_epoch, agent.agent_epoch());
    assert!(i.disk_free_bytes > 0);

    let list = |include_terminal, states| {
        Request::ListAttempts(ListAttemptsRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            states,
            include_terminal,
        })
    };
    let Response::ListAttempts(l) = call(&c, list(false, None)).await.unwrap() else {
        panic!()
    };
    assert_eq!(l.attempts.len(), 1);
    assert_eq!(l.attempts[0].state, AttemptState::Active);
    assert_eq!(l.attempts[0].worker_boot_id.as_str(), "boot-a");
    let Response::ListAttempts(l) = call(&c, list(false, Some(vec![AttemptState::Ready])))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(l.attempts.is_empty());

    call(&c, cancel_req(&a)).await.unwrap();
    assert_eq!(f.wait_terminal(&a), Outcome::Cancelled);
    let e = call(&c, renew(2)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::LeaseNotRenewable);
    let Response::ListAttempts(l) = call(&c, list(false, None)).await.unwrap() else {
        panic!()
    };
    assert!(l.attempts.is_empty());
    let Response::ListAttempts(l) = call(&c, list(true, None)).await.unwrap() else {
        panic!()
    };
    assert_eq!(l.attempts.len(), 1);
    assert!(l.attempts[0].termination.is_some());

    // Events: a per-attempt sequence without holes, resumable.
    let watch = |attempt: Option<AttemptId>, after_seq, limit| {
        Request::WatchEvents(WatchEventsRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: attempt,
            after_seq,
            limit,
        })
    };
    let Response::WatchEvents(w) = call(&c, watch(Some(a.clone()), 0, 500)).await.unwrap() else {
        panic!()
    };
    let seqs: Vec<u64> = w.events.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, (1..=seqs.len() as u64).collect::<Vec<_>>());
    assert_eq!(w.next_seq, seqs.len() as u64);
    assert_eq!(w.events[0].kind, EventKind::ReceiptReached);
    assert_eq!(w.events.last().unwrap().state, Some(AttemptState::Terminal));
    let mut cursor = belt::protocol::chunk::EventCursor::new(a.clone(), 0);
    assert_eq!(
        cursor.fresh(&w.events, w.next_seq).unwrap().len(),
        seqs.len()
    );
    let Response::WatchEvents(page) = call(&c, watch(Some(a.clone()), 2, 2)).await.unwrap() else {
        panic!()
    };
    assert_eq!(page.events, w.events[2..4].to_vec());
    assert_eq!(page.next_seq, 4);
    let Response::WatchEvents(end) = call(&c, watch(Some(a.clone()), w.next_seq, 10))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(end.events.is_empty());
    assert_eq!(end.next_seq, w.next_seq);
    let e = call(&c, watch(None, 0, 10)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput);
    let e = call(&c, watch(Some(AttemptId::generate()), 0, 10))
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::NotFound);

    // No spool was written: an ended attempt has an empty, complete log.
    let Response::ReadLog(log) = call(
        &c,
        Request::ReadLog(ReadLogRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
            node_id: NodeId::parse("main").unwrap(),
            stream: LogStream::Stdout,
            offset: 0,
            max_bytes: 1024,
        }),
    )
    .await
    .unwrap() else {
        panic!()
    };
    assert!(log.eof && log.data.0.is_empty());

    // Operations of other rows say so instead of pretending.
    let e = call(
        &c,
        Request::BlobVerify(BlobVerifyRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            source_id: SourceId::generate(),
            blobs: vec![],
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, ErrorCode::NotImplemented);
}

// ------------------------------------------------- limits and failures

fn list_req(states: Option<Vec<AttemptState>>, include_terminal: bool) -> Request {
    Request::ListAttempts(ListAttemptsRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        states,
        include_terminal,
    })
}

async fn listed(c: &Client, states: Option<Vec<AttemptState>>, terminal: bool) -> Vec<AttemptId> {
    match call(c, list_req(states, terminal)).await.unwrap() {
        Response::ListAttempts(l) => l.attempts.into_iter().map(|s| s.attempt_id).collect(),
        other => panic!("{other:?}"),
    }
}

fn put_req(a: &AttemptId) -> Request {
    Request::SecretBundlePut(SecretBundlePutRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        coordinator_epoch: CoordinatorEpoch(1),
        attempt_id: a.clone(),
        generation: Generation(1),
        files: vec![SecretFile {
            path: ".env".into(),
            hmac_digest: HmacDigest::parse(&format!("hmac-sha256:{}", "a".repeat(64))).unwrap(),
            content: Bytes(b"token".to_vec()),
        }],
    })
}

fn events(f: &Fx, a: &AttemptId, kind: &str) -> usize {
    f.store().events_of(a, kind).unwrap().len()
}

fn workspace_record(f: &Fx, a: &AttemptId) -> PathBuf {
    f.state()
        .join("attempts")
        .join(a.as_str())
        .join("workspace.json")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn list_attempts_filters_in_the_database_and_never_answers_with_a_part() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    cfg.max_list_attempts = 3;
    cfg.secret_wait_ms = 120_000;
    // Two attempts wait here while a third and more come and go.
    cfg.max_active_task = 3;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    // The two oldest attempts are still being prepared (they wait for their
    // secret bundle); four newer ones have ended. No command runs, so the
    // test does not depend on how many commands the machine admits at once.
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    let mut running = Vec::new();
    for _ in 0..2 {
        let a = AttemptId::generate();
        submit(&c, &a, &payload("true")).await;
        running.push(a);
    }
    wait_for("both to wait for their secrets", || {
        running
            .iter()
            .all(|a| f.rec(a).state == AttemptState::Preparing && workspace_record(&f, a).exists())
    });
    for _ in 0..4 {
        let a = AttemptId::generate();
        submit(&c, &a, &payload("true")).await;
        call(&c, cancel_req(&a)).await.unwrap();
        f.wait_terminal(&a);
    }

    // Six attempts, three fit. The filter runs before the limit: the two
    // live ones are found behind four newer ones.
    let mut got = listed(&c, Some(vec![AttemptState::Preparing]), true).await;
    got.sort();
    running.sort();
    assert_eq!(got, running);
    assert_eq!(listed(&c, None, false).await.len(), 2);
    assert!(listed(&c, Some(vec![]), true).await.is_empty());
    assert!(listed(&c, Some(vec![AttemptState::Terminal]), false)
        .await
        .is_empty());
    // More than fit is an error, not the newest three.
    for req in [
        list_req(None, true),
        list_req(Some(vec![AttemptState::Terminal]), true),
    ] {
        let e = call(&c, req).await.unwrap_err();
        assert_eq!(e.code, ErrorCode::InvalidInput);
        assert!(e.message.contains("more than 3"), "{}", e.message);
    }
    for a in &running {
        call(&c, retire_req(a)).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watch_events_refuses_a_journal_longer_than_it_reads() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    cfg.max_event_scan = 2;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    f.wait_terminal(&a);
    let e = call(
        &c,
        Request::WatchEvents(WatchEventsRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: Some(a.clone()),
            after_seq: 0,
            limit: 10,
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, ErrorCode::Internal);
    assert!(e.message.contains("more than 2"), "{}", e.message);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_attempt_beyond_the_live_cap_is_refused_and_a_resend_is_not() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    cfg.max_live_attempts = 2;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    // They wait for a secret bundle that does not come.
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    let (a1, a2, a3) = (
        AttemptId::generate(),
        AttemptId::generate(),
        AttemptId::generate(),
    );
    let (p1, p3) = (payload("true"), payload("true"));
    submit(&c, &a1, &p1).await;
    submit(&c, &a2, &payload("true")).await;
    let e = call(&c, submit_req(&a3, &p3)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Overloaded);
    assert!(f.store().get(&a3).unwrap().is_none(), "nothing was stored");
    // The cap is about new load: an accepted attempt is answered as before.
    assert!(submit(&c, &a1, &p1).await.duplicate);
    // And another payload under an accepted id is still a conflict.
    let e = call(&c, submit_req(&a1, &p3)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Conflict);

    call(&c, cancel_req(&a1)).await.unwrap();
    assert_eq!(f.wait_terminal(&a1), Outcome::Cancelled);
    assert!(!submit(&c, &a3, &p3).await.duplicate);
    for a in [&a2, &a3] {
        call(&c, cancel_req(a)).await.unwrap();
        f.wait_terminal(a);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_submit_that_no_supervisor_could_honour_is_refused_before_it_is_stored() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    let mut p = payload("true");
    // The fixture's supervisors look every 25 ms.
    p.lease_ms = 25;
    let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput);
    p.lease_ms = 25 * 60 * 60 * 1000;
    let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput);
    p.lease_ms = 60_000;
    p.commands[0].env.insert("A=B".into(), "x".into());
    let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput);
    // A command that waits for itself, or for one that does not exist.
    let mut p = payload("true");
    p.commands[0].depends_on = vec![NodeId::parse("main").unwrap()];
    let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput);
    p.commands[0].depends_on = vec![NodeId::parse("nowhere").unwrap()];
    let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput);
    let mut p = payload("true");
    p.commands[0].timeout_ms = Some(0);
    let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput);
    assert!(f.store().get(&a).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_submit_with_a_refused_artifact_declaration_is_refused_before_it_is_stored() {
    use MissingPolicy::{Optional, Required};
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    *f.host.secret_paths.lock().unwrap() =
        Some(vec![".env".to_string(), "config/local.json".to_string()]);
    let a = AttemptId::generate();
    let refused = |artifacts: Vec<ArtifactDecl>| {
        let mut p = payload("true");
        p.artifacts = artifacts;
        submit_req(&a, &p)
    };
    let cases: Vec<(&str, Vec<ArtifactDecl>)> = vec![
        (
            "too many",
            (0..1025)
                .map(|i| decl(&format!("n{i}"), &format!("p{i}"), Optional))
                .collect(),
        ),
        ("no name", vec![decl("", "a", Required)]),
        ("long name", vec![decl(&"n".repeat(256), "a", Required)]),
        ("long path", vec![decl("a", &"p".repeat(1025), Required)]),
        ("absolute", vec![decl("a", "/etc/hosts", Required)]),
        ("dot dot", vec![decl("a", "out/../../a", Required)]),
        ("name leaves the store", vec![decl("../a", "a", Required)]),
        (
            "same name",
            vec![decl("a", "x", Required), decl("a", "y", Optional)],
        ),
        (
            "same path",
            vec![decl("a", "x", Required), decl("b", "x", Optional)],
        ),
        (
            "a secret file",
            vec![decl("a", "out/a", Required), decl("env", ".env", Optional)],
        ),
        (
            "a secret file spelled in another case",
            vec![decl("a", "Config/Local.json", Required)],
        ),
    ];
    for (what, artifacts) in cases {
        let e = call(&c, refused(artifacts)).await.expect_err(what);
        assert_eq!(e.code, ErrorCode::InvalidInput, "{what}: {e:?}");
    }
    assert!(f.store().get(&a).unwrap().is_none());
    assert_eq!(f.host.count(&format!("prepare {a}")), 0);

    // The same declarations without the fault are accepted, and the stored
    // payload holds them.
    let mut p = payload("true");
    p.artifacts = vec![decl("a", "out/a", Required), decl("b", "out/b", Optional)];
    assert!(!submit(&c, &a, &p).await.duplicate);
    let stored: AttemptPayload = serde_json::from_value(f.rec(&a).spec).unwrap();
    assert_eq!(stored.artifacts, p.artifacts);
    // A resend is the same attempt; the same attempt declaring otherwise is
    // another payload (the declarations are part of the hash).
    assert!(submit(&c, &a, &p).await.duplicate);
    p.artifacts[1].if_missing = Required;
    let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Conflict);
    f.wait_terminal(&a);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_secret_file_declared_as_an_artifact_starts_no_command_when_the_source_came_late() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    // The source is not on the worker at the acceptance, so nothing can be
    // compared yet; it is there when the workspace has been made.
    *f.host.secret_paths.lock().unwrap() = None;
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let marker = f.path("ran");
    let a = AttemptId::generate();
    let mut p = payload(&format!("touch {}", marker.display()));
    p.artifacts = vec![decl("env", ".env", MissingPolicy::Optional)];
    submit(&c, &a, &p).await;
    *f.host.secret_paths.lock().unwrap() = Some(vec![".env".to_string()]);
    f.host.block_prepare.store(false, Ordering::SeqCst);
    assert_eq!(f.wait_terminal(&a), Outcome::Failed);
    assert!(!marker.exists());
    assert!(f.store().launches(&a).unwrap().is_empty());
    let failed = f.store().events_of(&a, "agent_prepare_failed").unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].payload["code"], "INVALID_INPUT");
    // The status says why no command started.
    let Response::GetAttempt(status) = call(
        &c,
        Request::GetAttempt(GetAttemptRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
        }),
    )
    .await
    .unwrap() else {
        panic!()
    };
    let why = status.failure_reason.expect("a reason");
    assert!(
        why.starts_with("agent_prepare_failed: INVALID_INPUT "),
        "{why}"
    );
    assert!(why.chars().count() <= belt::wire::FAILURE_REASON_MAX);

    // A source that never came: the declarations cannot be told from its
    // secret files, and nothing is started either.
    *f.host.secret_paths.lock().unwrap() = None;
    let b = AttemptId::generate();
    let mut p = payload(&format!("touch {}", marker.display()));
    p.artifacts = vec![decl("out", "out.txt", MissingPolicy::Optional)];
    submit(&c, &b, &p).await;
    assert_eq!(f.wait_terminal(&b), Outcome::Failed);
    assert!(!marker.exists());
    assert!(f.store().launches(&b).unwrap().is_empty());
    assert_eq!(events(&f, &b, "agent_prepare_failed"), 1);

    // An attempt that declares nothing does not need the list.
    let d = AttemptId::generate();
    submit(&c, &d, &payload("true")).await;
    assert_eq!(f.wait_terminal(&d), Outcome::Succeeded);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_whose_secret_files_cannot_be_told_refuses_the_submit_that_declares_artifacts() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    // The source is here, and it is not the one the payload names; or the
    // store cannot be read. Neither is "not here yet": the answer is the
    // error, and nothing is accepted.
    for code in [ErrorCode::Conflict, ErrorCode::Internal] {
        *f.host.secret_paths_error.lock().unwrap() = Some(ApiError::new(code, "the manifest"));
        let a = AttemptId::generate();
        let mut p = payload("true");
        p.artifacts = vec![decl("out", "out.txt", MissingPolicy::Optional)];
        let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
        assert_eq!(e.code, code, "{e:?}");
        assert!(f.store().get(&a).unwrap().is_none());
        assert_eq!(f.host.count(&format!("prepare {a}")), 0);
    }
    // An attempt that declares nothing does not ask.
    let b = AttemptId::generate();
    submit(&c, &b, &payload("true")).await;
    assert_eq!(f.wait_terminal(&b), Outcome::Succeeded);
}

async fn result_of(c: &Client, a: &AttemptId) -> GetResultResponse {
    match call(
        c,
        Request::GetResult(GetResultRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
            generation: Generation(1),
        }),
    )
    .await
    .unwrap()
    {
        Response::GetResult(r) => r,
        other => panic!("{other:?}"),
    }
}

/// Why the journal says the artifact `name` of `a` was not stored.
fn why_not_stored(f: &Fx, a: &AttemptId, name: &str) -> String {
    let said = f.store().events_of(a, "artifact_not_stored").unwrap();
    let of_name: Vec<_> = said.iter().filter(|e| e.payload["name"] == name).collect();
    assert_eq!(of_name.len(), 1, "{name}");
    of_name[0].payload["why"].as_str().unwrap().to_string()
}

/// The link is refused for the file it is and the copy for what it holds.
fn refused_as_link_and_copy(f: &Fx, a: &AttemptId) {
    let (leak, copy) = (why_not_stored(f, a, "leak"), why_not_stored(f, a, "copy"));
    assert!(
        leak.contains("is one of the attempt's secret files"),
        "{leak}"
    );
    assert!(copy.contains("contains a secret value"), "{copy}");
    assert!(!format!("{leak}{copy}").contains("s3cr3t"));
}

/// `(name, reason)` of what the result says was not stored, by name.
fn not_stored(r: &GetResultResponse) -> Vec<(String, NotStoredReason)> {
    let mut v: Vec<_> = r
        .artifacts_not_stored
        .iter()
        .map(|n| (n.name.clone(), n.reason))
        .collect();
    v.sort_by(|a, b| a.0.cmp(&b.0));
    v
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_link_to_a_placed_secret_file_and_a_copy_of_its_value_are_not_kept_as_artifacts() {
    const SECRET: &str = "s3cr3t-Value-0123456789";
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    // Neither declared path is a secret file's path: the acceptance has
    // nothing to refuse. What the names lead to is known only at the end.
    let mut p = payload("ln .env leak.txt && cp .env copy.txt && printf fine > fine.txt");
    p.has_secret_bundle = true;
    p.artifacts = vec![
        decl("leak", "leak.txt", MissingPolicy::Required),
        decl("copy", "copy.txt", MissingPolicy::Required),
        decl("fine", "fine.txt", MissingPolicy::Required),
    ];
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    wait_for("the workspace record", || workspace_record(&f, &a).exists());
    let put = Request::SecretBundlePut(SecretBundlePutRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        coordinator_epoch: CoordinatorEpoch(1),
        attempt_id: a.clone(),
        generation: Generation(1),
        files: vec![SecretFile {
            path: ".env".into(),
            hmac_digest: HmacDigest::parse(&format!("hmac-sha256:{}", "a".repeat(64))).unwrap(),
            content: Bytes(format!("API_TOKEN={SECRET}\n").into_bytes()),
        }],
    });
    call(&c, put).await.unwrap();
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    let result = result_of(&c, &a).await;
    let names: Vec<&str> = result.artifacts.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(names, ["fine"]);
    assert_eq!(
        not_stored(&result),
        [
            ("copy".to_string(), NotStoredReason::Refused),
            ("leak".to_string(), NotStoredReason::Refused),
        ]
    );
    refused_as_link_and_copy(&f, &a);
    let kept = f
        .state()
        .join("attempts")
        .join(a.as_str())
        .join("artifacts");
    let files: Vec<_> = std::fs::read_dir(&kept)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(files, ["fine"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn declared_artifacts_reach_the_supervisor_and_the_result_tells_required_from_optional() {
    use MissingPolicy::{Optional, Required};
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    cfg.profile_fingerprint = Digest::of_bytes(b"the profile of this worker");
    let agent = f.start_with(cfg.clone());
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    let mut p = payload("mkdir out && printf abc > out/report.txt && printf x > note.txt");
    p.source_id = SourceId::generate();
    p.plan_digest = Digest::of_bytes(b"the plan");
    p.artifacts = vec![
        decl("reports/unit.txt", "out/report.txt", Required),
        decl("note", "note.txt", Optional),
        decl("needed", "out/never.txt", Required),
        decl("nice", "nowhere/nice.txt", Optional),
        decl("dir", "out", Required),
    ];
    submit(&c, &a, &p).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);

    let Response::GetResult(result) = call(
        &c,
        Request::GetResult(GetResultRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
            generation: Generation(1),
        }),
    )
    .await
    .unwrap() else {
        panic!()
    };
    // Everything chapter 13 lists, per artifact.
    let record = |name: &str, content: &[u8]| ArtifactRecord {
        encoding: belt::wire::ArtifactEncoding::Raw,
        name: name.to_string(),
        path: name.to_string(),
        size: content.len() as u64,
        digest: Digest::of_bytes(content),
        source_id: p.source_id.clone(),
        plan_digest: p.plan_digest.clone(),
        attempt_id: a.clone(),
        profile_fingerprint: cfg.profile_fingerprint.clone(),
    };
    assert_eq!(
        result.artifacts,
        vec![record("note", b"x"), record("reports/unit.txt", b"abc")]
    );
    let unstored = |name: &str, path: &str, if_missing, reason| ArtifactNotStored {
        name: name.to_string(),
        path: path.to_string(),
        if_missing,
        reason,
    };
    assert_eq!(
        result.artifacts_not_stored,
        vec![
            unstored("dir", "out", Required, NotStoredReason::Refused),
            unstored(
                "needed",
                "out/never.txt",
                Required,
                NotStoredReason::Missing
            ),
            unstored(
                "nice",
                "nowhere/nice.txt",
                Optional,
                NotStoredReason::Missing
            ),
        ]
    );
    // The files are in the attempt's store, under their names, and the
    // stored result (what the digest is over) holds both lists.
    let kept = f
        .state()
        .join("attempts")
        .join(a.as_str())
        .join("artifacts");
    assert_eq!(
        std::fs::read(kept.join("reports/unit.txt")).unwrap(),
        b"abc"
    );
    assert_eq!(std::fs::read(kept.join("note")).unwrap(), b"x");
    assert!(!kept.join("needed").exists() && !kept.join("dir").exists());
    let stored = f.store().get_result(&a).unwrap().unwrap();
    assert_eq!(stored["artifacts"].as_array().unwrap().len(), 2);
    assert_eq!(stored["artifacts_not_stored"].as_array().unwrap().len(), 3);
    assert_eq!(
        result.result_digest,
        belt::wire::payload_hash(&stored).unwrap()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workspaces_are_prepared_no_more_than_the_limit_at_once() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    cfg.max_concurrent_prepares = 1;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let (a1, a2) = (AttemptId::generate(), AttemptId::generate());
    submit(&c, &a1, &payload("true")).await;
    submit(&c, &a2, &payload("true")).await;
    wait_for("both to be in preparation", || {
        [&a1, &a2]
            .iter()
            .all(|a| f.rec(a).state == AttemptState::Preparing)
    });
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(f.host.preparing_max.load(Ordering::SeqCst), 1);
    f.host.block_prepare.store(false, Ordering::SeqCst);
    assert_eq!(f.wait_terminal(&a1), Outcome::Succeeded);
    assert_eq!(f.wait_terminal(&a2), Outcome::Succeeded);
    assert_eq!(f.host.preparing_max.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_watcher_that_panics_fails_its_attempt_and_frees_it() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.panic_secrets.store(true, Ordering::SeqCst);
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Failed);
    assert_eq!(events(&f, &a, "agent_drive_panicked"), 1);
    // `give_up` settles the attempt first and notes the event after: the
    // event is waited for, not read the moment the attempt is terminal.
    wait_for("the agent_gave_up event", || {
        events(&f, &a, "agent_gave_up") >= 1
    });
    assert_eq!(events(&f, &a, "agent_gave_up"), 1);
    wait_for("the cleanup", || f.host.count(&format!("cleanup {a}")) > 0);
    // The agent goes on: the next attempt runs.
    f.host.panic_secrets.store(false, Ordering::SeqCst);
    let b = AttemptId::generate();
    submit(&c, &b, &payload("true")).await;
    assert_eq!(f.wait_terminal(&b), Outcome::Succeeded);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_preparation_that_takes_too_long_fails_the_attempt_and_its_late_workspace_goes() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    cfg.prepare_timeout_ms = 150;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Failed);
    assert_eq!(events(&f, &a, "agent_prepare_failed"), 1);
    // The host is still at it and holds its permit. When it returns, the
    // workspace nobody waits for is removed.
    assert_eq!(f.host.preparing_now.load(Ordering::SeqCst), 1);
    f.host.block_prepare.store(false, Ordering::SeqCst);
    wait_for("the late workspace to go", || {
        f.host.preparing_now.load(Ordering::SeqCst) == 0
            && f.host.count(&format!("cleanup {a}")) >= 2
            && !f.host.ws_dir(&a).exists()
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lease_that_ran_out_during_the_preparation_starts_no_command() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let (script, marker, _) = stay(&f);
    let mut p = payload(&script);
    p.lease_ms = 300;
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    std::thread::sleep(Duration::from_millis(500));
    f.host.block_prepare.store(false, Ordering::SeqCst);
    assert_eq!(f.wait_terminal(&a), Outcome::Interrupted);
    assert_eq!(lines(&marker), 0);
    assert!(f.store().launches(&a).unwrap().is_empty());
    assert!(matches!(f.store().lease(&a).unwrap(), Some((_, true))));
    let Response::WatchEvents(w) = call(
        &c,
        Request::WatchEvents(WatchEventsRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: Some(a.clone()),
            after_seq: 0,
            limit: 100,
        }),
    )
    .await
    .unwrap() else {
        panic!()
    };
    let expired = |e: &&AttemptEvent| e.kind == EventKind::LeaseExpired;
    assert_eq!(w.events.iter().filter(expired).count(), 1, "{:?}", w.events);
    // From the journal entry the database wrote with the expiry itself.
    assert_eq!(events(&f, &a, "lease_expired"), 1);
    // The status says why no command started, for `ci` to print on the
    // task's line instead of a missing result.
    let Response::GetAttempt(status) = call(
        &c,
        Request::GetAttempt(GetAttemptRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
        }),
    )
    .await
    .unwrap() else {
        panic!()
    };
    assert_eq!(
        status.failure_reason.as_deref(),
        Some(belt::worker::agent::LEASE_EXPIRED_BEFORE_START)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_error_the_supervisor_noted_is_the_failure_reason_of_the_attempt() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    assert_eq!(failure_reason_of(&c, &a).await, None);
    let note = |reason: &str| {
        WorkerStore::open(&f.state(), &f.worker)
            .unwrap()
            .append_events_unseen(
                None,
                &a,
                "ci_job_failed",
                "what",
                &[(
                    reason.to_string(),
                    serde_json::json!({ "what": "job", "reason": reason }),
                )],
                1,
            )
            .unwrap();
    };
    note("the job failed before any step ran: services: port is already allocated");
    assert_eq!(
        failure_reason_of(&c, &a).await.as_deref(),
        Some("the job failed before any step ran: services: port is already allocated")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_preparation_failure_is_still_the_reason_when_a_job_error_is_noted_too() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    cfg.prepare_timeout_ms = 150;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Failed);
    WorkerStore::open(&f.state(), &f.worker)
        .unwrap()
        .append_events_unseen(
            None,
            &a,
            "ci_job_failed",
            "what",
            &[("k".into(), serde_json::json!({ "reason": "other" }))],
            1,
        )
        .unwrap();
    let why = failure_reason_of(&c, &a).await.unwrap();
    assert!(why.starts_with("agent_prepare_failed:"), "{why}");
    f.host.block_prepare.store(false, Ordering::SeqCst);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_supervisor_gets_what_is_left_of_the_deadline_and_none_left_starts_nothing() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let (script, marker, pidfile) = stay(&f);
    let mut p = payload(&script);
    p.deadline_ms = Some(60_000);
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    std::thread::sleep(Duration::from_millis(300));
    f.host.block_prepare.store(false, Ordering::SeqCst);
    wait_for("the command", || read_pid(&pidfile).is_some());
    let spec: serde_json::Value = serde_json::from_slice(
        &std::fs::read(
            f.state()
                .join("attempts")
                .join(a.as_str())
                .join("supervise.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let left = spec["deadline_ms"].as_u64().unwrap();
    assert!(left > 0 && left <= 60_000 - 300, "{left}");
    call(&c, retire_req(&a)).await.unwrap();
    f.wait_terminal(&a);
    assert_eq!(lines(&marker), 1);

    // The whole deadline passes while the workspace is made.
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let mut p = payload(&script);
    p.deadline_ms = Some(200);
    let b = AttemptId::generate();
    submit(&c, &b, &p).await;
    std::thread::sleep(Duration::from_millis(400));
    f.host.block_prepare.store(false, Ordering::SeqCst);
    assert_eq!(f.wait_terminal(&b), Outcome::TimedOut);
    assert_eq!(lines(&marker), 1, "the second command never started");
    assert!(f.store().launches(&b).unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lease_counts_from_its_grant_not_from_the_supervisors_start() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    // Never renewed: the supervisor starts after the acceptance, and is
    // given what is left of the grant, not a full lease of its own. The
    // seed it gets is checked, so how long the start takes on a loaded
    // host does not matter.
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let (script, marker, _) = stay(&f);
    let p = payload(&script);
    let a = AttemptId::generate();
    let before = belt::platform::monotonic_ms();
    submit(&c, &a, &p).await;
    let after = belt::platform::monotonic_ms();
    wait_for("preparation to begin", || {
        f.host.count(&format!("prepare {a}")) == 1
    });
    // A distinct tick: a lease counted from the start ends after the grant.
    wait_for("a tick after acceptance", || {
        belt::platform::monotonic_ms() > after
    });
    f.host.block_prepare.store(false, Ordering::SeqCst);
    wait_for("the command to start", || lines(&marker) == 1);
    let end = seed_of(&f, &a)["ends_mono_ms"].as_u64().unwrap();
    assert!(
        (before + p.lease_ms..=after + p.lease_ms).contains(&end),
        "seed {end}, acceptance bracket {before}..={after}"
    );
    assert_eq!(events(&f, &a, "agent_lease_expired"), 0);
    call(&c, cancel_req(&a)).await.unwrap();
    assert_eq!(f.wait_terminal(&a), Outcome::Cancelled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_before_the_start_seeds_the_supervisor_with_what_is_left_of_it() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let (script, marker, _) = stay(&f);
    let p = payload(&script);
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    let accepted = belt::platform::monotonic_ms();
    wait_for("preparation to begin", || {
        f.host.count(&format!("prepare {a}")) == 1
    });
    // Distinct clock ticks make the wrong acceptance/start origin fail
    // without requiring any operation to finish within a small budget.
    wait_for("a tick after acceptance", || {
        belt::platform::monotonic_ms() > accepted
    });
    let before = belt::platform::monotonic_ms();
    let Response::RenewLease(r) = call(&c, renew_req(&a, 1, p.lease_ms)).await.unwrap() else {
        panic!()
    };
    let after = belt::platform::monotonic_ms();
    assert!(r.extended);
    assert_eq!(f.store().lease(&a).unwrap().unwrap().0.lease_seq, 1);
    assert!(f.store().lease_renewed_at(&a).unwrap().is_some());
    assert_eq!(lines(&marker), 0, "preparation still owns the start gate");
    wait_for("a tick after renewal", || {
        belt::platform::monotonic_ms() > after
    });
    f.host.block_prepare.store(false, Ordering::SeqCst);
    wait_for("the command to start", || lines(&marker) == 1);
    let seed = seed_of(&f, &a);
    assert_eq!(seed["key"]["lease_seq"], 1);
    // The seed ends at the renewal's grant, regardless of how long the
    // real supervisor needed to start. It is neither the acceptance's
    // deadline nor a full lease counted from the supervisor's start.
    let end = seed["ends_mono_ms"].as_u64().unwrap();
    assert!(
        (before + p.lease_ms..=after + p.lease_ms).contains(&end),
        "seed {end}, renewal bracket {before}..={after}"
    );
    assert_eq!(events(&f, &a, "lease_expired"), 0);
    call(&c, cancel_req(&a)).await.unwrap();
    assert_eq!(f.wait_terminal(&a), Outcome::Cancelled);
}

fn renew_req(a: &AttemptId, seq: u64, lease_ms: u64) -> Request {
    Request::RenewLease(RenewLeaseRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        coordinator_epoch: CoordinatorEpoch(1),
        attempt_id: a.clone(),
        generation: Generation(1),
        lease_seq: seq,
        lease_ms,
    })
}

fn seed_of(f: &Fx, a: &AttemptId) -> serde_json::Value {
    let spec = f
        .state()
        .join("attempts")
        .join(a.as_str())
        .join("supervise.json");
    let spec: serde_json::Value = serde_json::from_slice(&std::fs::read(spec).unwrap()).unwrap();
    spec["lease_seed"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_that_meets_a_renewal_half_done_waits_for_all_of_it() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let (script, marker, _) = stay(&f);
    let mut p = payload(&script);
    // As long as its neighbours': the supervisor of a busy machine needs
    // more than a moment to start the command within the renewed lease.
    p.lease_ms = 4_000;
    let a = AttemptId::generate();
    // The order, made by the probe and not by luck: the renewal is
    // committed (the new key is in the database), then the start comes to
    // measure the lease, and only then is the renewal's grant time recorded.
    let (measure_tx, measure_rx) = mpsc::channel::<()>();
    let measure_rx = Mutex::new(measure_rx);
    let host = f.host.clone();
    agent.set_probe(Arc::new(move |point, _| match point {
        ProbePoint::LeaseMeasure => {
            let _ = measure_tx.send(());
        }
        ProbePoint::LeaseRenewed => {
            host.block_prepare.store(false, Ordering::SeqCst);
            measure_rx
                .lock()
                .unwrap()
                .recv_timeout(T)
                .expect("the start came to measure the lease");
            // A start that is not kept out reads the new key with the first
            // grant's time now. Time for it to do that; a start that is
            // kept out does nothing however long this is.
            std::thread::sleep(Duration::from_millis(300));
        }
    }));
    submit(&c, &a, &p).await;
    // Half of the first grant passes during the preparation; the renewal
    // comes in time (a later one is refused: spec 12). A start that read
    // the new key with the first grant's time would cut the renewed lease
    // to what is left of the first one, which the end below tells apart.
    std::thread::sleep(Duration::from_millis(2_000));
    let Response::RenewLease(r) = call(&c, renew_req(&a, 1, 4_000)).await.unwrap() else {
        panic!()
    };
    assert!(r.extended);
    // The renewed lease is neither ended by the agent nor cut short by the
    // seed: the command starts, and the seed is the renewal's.
    wait_for("the command to start", || lines(&marker) == 1);
    assert_eq!(events(&f, &a, "lease_expired"), 0);
    assert_eq!(seed_of(&f, &a)["key"]["lease_seq"], 1);
    let renewed_at = f.store().lease_renewed_at(&a).unwrap().unwrap();
    assert_eq!(f.wait_terminal(&a), Outcome::Interrupted);
    let expired = f.store().events_of(&a, "lease_expired").unwrap();
    assert_eq!(expired.len(), 1);
    let after = expired[0].at_ms - renewed_at;
    assert!((3_500..6_500).contains(&after), "{after} ms");
    // A command the lease stopped says so, for the coordinator to place the
    // task again.
    assert_eq!(
        failure_reason_of(&c, &a).await.as_deref(),
        Some(belt::worker::agent::LEASE_EXPIRED_WHILE_RUNNING)
    );
}

async fn failure_reason_of(c: &Client, a: &AttemptId) -> Option<String> {
    let Response::GetAttempt(status) = call(
        c,
        Request::GetAttempt(GetAttemptRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
        }),
    )
    .await
    .unwrap() else {
        panic!()
    };
    status.failure_reason
}

/// Spec 12: a supervisor counts the lease from the last grant however late
/// it looks, so a renewal after that grant ran out is refused and cannot
/// revive the lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_after_the_last_grant_ran_out_is_refused() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let (script, marker, _) = stay(&f);
    let mut p = payload(&script);
    p.lease_ms = 1_000;
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    std::thread::sleep(Duration::from_millis(1_300));
    let e = call(&c, renew_req(&a, 1, 1_000)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::LeaseNotRenewable, "{e:?}");
    f.host.block_prepare.store(false, Ordering::SeqCst);
    assert_eq!(f.wait_terminal(&a), Outcome::Interrupted);
    assert_eq!(lines(&marker), 0);
}

fn renew_at(a: &AttemptId, epoch: u64, seq: u64) -> Request {
    let Request::RenewLease(mut r) = renew_req(a, seq, 1_000) else {
        unreachable!()
    };
    r.coordinator_epoch = CoordinatorEpoch(epoch);
    Request::RenewLease(r)
}

/// An attempt held in preparation with a lease of `lease_ms`, accepted by an
/// agent polling every `poll_ms`.
async fn held(f: &Fx, lease_ms: u64, poll_ms: u64) -> (Arc<Agent>, Client, AttemptId) {
    let mut cfg = f.cfg("boot-a");
    cfg.poll_ms = poll_ms;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let (script, _, _) = stay(f);
    let mut p = payload(&script);
    p.lease_ms = lease_ms;
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    (agent, c, a)
}

/// Spec 12: after the agent restarts it keeps nothing in memory; the base
/// for the first renewal is the acceptance stamp in the database. A renewal
/// later than a window after it is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_restart_a_first_renewal_past_the_acceptance_window_is_refused() {
    let f = fx();
    let (agent, _c, a) = held(&f, 1_000, 400).await;
    let accepted = Instant::now();
    agent.shutdown();
    let mut cfg = f.cfg("boot-a");
    cfg.poll_ms = 400;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    // The window is 1_000 - 400 = 600 ms.
    std::thread::sleep(Duration::from_millis(800).saturating_sub(accepted.elapsed()));
    let e = call(&c, renew_req(&a, 1, 1_000)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::LeaseNotRenewable, "{e:?}");
    f.host.block_prepare.store(false, Ordering::SeqCst);
}

/// Spec 12: a lease row without a grant stamp (an older binary wrote it)
/// proves nothing; the next renewal is refused, however soon it comes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_after_an_unstamped_grant_is_refused() {
    let f = fx();
    let (agent, c, a) = held(&f, 30_000, 25).await;
    let Response::RenewLease(r) = call(&c, renew_req(&a, 1, 30_000)).await.unwrap() else {
        panic!()
    };
    assert!(r.extended);
    agent.shutdown();
    let db = rusqlite::Connection::open(f.state().join("worker.db")).unwrap();
    assert_eq!(
        db.execute("UPDATE lease SET renewed_mono_ms = NULL", [])
            .unwrap(),
        1
    );
    drop(db);
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let e = call(&c, renew_req(&a, 2, 30_000)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::LeaseNotRenewable, "{e:?}");
    f.host.block_prepare.store(false, Ordering::SeqCst);
}

/// Spec 12: the window is the one persisted at acceptance, not the poll of
/// the agent that happens to run now.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_renewal_window_is_the_one_persisted_at_acceptance() {
    let f = fx();
    let (agent, c, a) = held(&f, 1_000, 400).await;
    let Response::RenewLease(r) = call(&c, renew_req(&a, 1, 1_000)).await.unwrap() else {
        panic!()
    };
    assert!(r.extended);
    let granted = Instant::now();
    agent.shutdown();
    // The new agent polls every 25 ms: by its own poll the window would be
    // 975 ms; the persisted one is 600 ms.
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    std::thread::sleep(Duration::from_millis(700).saturating_sub(granted.elapsed()));
    let e = call(&c, renew_req(&a, 2, 1_000)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::LeaseNotRenewable, "{e:?}");
    f.host.block_prepare.store(false, Ordering::SeqCst);
}

/// A refused late renewal still leaves the newer coordinator epoch it
/// carried, and a replay of an applied renewal stays a no-op, not an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_renewal_keeps_its_epoch_and_a_late_replay_stays_a_replay() {
    let f = fx();
    let (_agent, c, a) = held(&f, 1_000, 25).await;
    let Response::RenewLease(r) = call(&c, renew_at(&a, 1, 1)).await.unwrap() else {
        panic!()
    };
    assert!(r.extended);
    std::thread::sleep(Duration::from_millis(1_300));
    let Response::RenewLease(r) = call(&c, renew_at(&a, 1, 1)).await.unwrap() else {
        panic!()
    };
    assert!(!r.extended);
    let e = call(&c, renew_at(&a, 5, 1)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::LeaseNotRenewable, "{e:?}");
    let e = call(&c, renew_at(&a, 4, 9)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::StaleEpoch, "{e:?}");
    f.host.block_prepare.store(false, Ordering::SeqCst);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lease_that_cannot_be_read_starts_nothing_until_it_can_be() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let (script, marker, _) = stay(&f);
    let a = AttemptId::generate();
    submit(&c, &a, &payload(&script)).await;
    let Response::RenewLease(r) = call(&c, renew_req(&a, 1, 60_000)).await.unwrap() else {
        panic!()
    };
    assert!(r.extended);
    // Only the lease cannot be read: the table is away, the rest of the
    // database answers.
    let db = rusqlite::Connection::open(f.state().join("worker.db")).unwrap();
    db.busy_timeout(T).unwrap();
    db.execute_batch("ALTER TABLE lease RENAME TO lease_away")
        .unwrap();
    assert!(f.store().lease(&a).is_err());
    f.host.block_prepare.store(false, Ordering::SeqCst);
    wait_for("the unreadable lease to be noted", || {
        events(&f, &a, "agent_lease_unreadable") == 1
    });
    // Several looks later (one every 200 ms): prepared, nothing started,
    // nothing given up, one entry in the journal.
    std::thread::sleep(Duration::from_millis(1_000));
    assert_eq!(f.rec(&a).state, AttemptState::Ready);
    assert_eq!(lines(&marker), 0);
    assert!(f.store().launches(&a).unwrap().is_empty());
    assert!(f.supervisors(&a).is_empty());
    assert_eq!(seed_of(&f, &a), serde_json::Value::Null);
    assert_eq!(events(&f, &a, "agent_lease_unreadable"), 1);
    assert_eq!(events(&f, &a, "agent_gave_up"), 0);
    db.execute_batch("ALTER TABLE lease_away RENAME TO lease")
        .unwrap();
    // The next look reads it: the start is seeded with the applied key.
    wait_for("the command to start", || lines(&marker) == 1);
    assert_eq!(seed_of(&f, &a)["key"]["lease_seq"], 1);
    call(&c, cancel_req(&a)).await.unwrap();
    assert_eq!(f.wait_terminal(&a), Outcome::Cancelled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_after_the_start_is_observed_by_the_running_supervisor() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let (script, marker, _) = stay(&f);
    let p = payload(&script);
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    // The command can create its marker before the supervisor commits Running.
    // Wait for both observations before testing a renewal after that receipt.
    wait_for("the command and its running receipt", || {
        lines(&marker) == 1 && f.rec(&a).receipts.at_ms(Receipt::Running).is_some()
    });
    assert_eq!(seed_of(&f, &a)["key"], serde_json::Value::Null);
    let Response::RenewLease(r) = call(&c, renew_req(&a, 1, p.lease_ms)).await.unwrap() else {
        panic!()
    };
    assert!(r.extended);
    assert_eq!(f.store().lease(&a).unwrap().unwrap().0.lease_seq, 1);
    assert!(f.store().lease_renewed_at(&a).unwrap().is_some());
    // A durable ACK alone does not prove that the separate supervisor
    // process has read the new key and moved its clock. Its diagnostic does.
    wait_for("the supervisor to observe the renewal", || {
        events(&f, &a, "lease_renewal_observed") == 1
    });
    let observed = f.store().events_of(&a, "lease_renewal_observed").unwrap();
    assert_eq!(observed[0].payload["key"]["lease_seq"], 1);
    assert_eq!(f.rec(&a).state, AttemptState::Active);
    assert_eq!(events(&f, &a, "lease_expired"), 0);
    call(&c, cancel_req(&a)).await.unwrap();
    assert_eq!(f.wait_terminal(&a), Outcome::Cancelled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_supervisor_that_cannot_be_started_is_tried_five_times_then_the_attempt_ends() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    cfg.supervisor_exe = f.path("no-such-binary");
    cfg.retry_ms = 10;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Interrupted);
    assert_eq!(events(&f, &a, "agent_spawn_failed"), 5);
    // `give_up` settles the attempt first and notes the event after: the
    // event is waited for, not read the moment the attempt is terminal.
    wait_for("the agent_gave_up event", || {
        events(&f, &a, "agent_gave_up") >= 1
    });
    assert_eq!(events(&f, &a, "agent_gave_up"), 1);
    wait_for("the cleanup", || f.host.count(&format!("cleanup {a}")) > 0);

    // The attempt ended without a result. While a supervisor of it may
    // live (its lock is held), one could still be stored: the
    // acknowledgement waits, and nothing is released.
    let Response::GetResult(result) = call(
        &c,
        Request::GetResult(GetResultRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
            generation: Generation(1),
        }),
    )
    .await
    .unwrap() else {
        panic!()
    };
    let ack = || {
        Request::AckCollected(AckCollectedRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
            generation: Generation(1),
            result_digest: result.result_digest.clone(),
        })
    };
    let held = belt::supervisor::lock::SupervisorLock::try_acquire(&f.state(), &a)
        .unwrap()
        .expect("no supervisor lives");
    let e = call(&c, ack()).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Overloaded);
    assert!(f.rec(&a).acked_at_ms.is_none());
    drop(held);
    let Response::AckCollected(r) = call(&c, ack()).await.unwrap() else {
        panic!()
    };
    assert!(r.released);
    // Accepted under the lock: the attempt and its lock are gone (spec 25.6).
    assert!(f.store().get(&a).unwrap().is_none());
    assert!(!f
        .state()
        .join("supervisors")
        .join(format!("{a}.lock"))
        .exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_supervisor_that_cannot_tell_an_identity_is_started_again_and_never_given_up() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    // A supervisor that only ever says "an identity could not be told".
    let stub = f.path("identity-unknown-supervisor");
    crate::common::write_executable(&stub, "#!/bin/sh\nexit 5\n");
    cfg.supervisor_exe = stub;
    cfg.retry_ms = 10;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    // Said at the first one and when the pause stops growing (the sixth):
    // well past the five failures after which a failing supervisor is
    // given up.
    wait_for("the longest pause", || {
        events(&f, &a, "agent_identity_unknown") == 2
    });
    assert_eq!(events(&f, &a, "agent_gave_up"), 0);
    assert_eq!(events(&f, &a, "agent_supervisor_exit"), 0);
    assert_ne!(f.rec(&a).state, AttemptState::Terminal);
    assert_eq!(f.rec(&a).termination, None);
    // It goes on, without another word in the log.
    std::thread::sleep(Duration::from_millis(700));
    assert_eq!(events(&f, &a, "agent_identity_unknown"), 2);
    assert_eq!(events(&f, &a, "agent_gave_up"), 0);
    assert_ne!(f.rec(&a).state, AttemptState::Terminal);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_boot_record_next_to_live_attempts_counts_as_a_reboot() {
    let f = fx();
    let agent = f.start("boot-a");
    assert!(!agent.startup_report().boot_changed, "a first start");
    let c = f.connect(&agent).await;
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    wait_for("the workspace record", || workspace_record(&f, &a).exists());
    agent.shutdown();
    std::fs::remove_file(f.state().join("boot_id")).unwrap();

    let agent = f.start("boot-a");
    assert!(agent.startup_report().boot_changed);
    assert_eq!(agent.startup_report().settled, vec![a.clone()]);
    assert_eq!(f.wait_terminal(&a), Outcome::Interrupted);
    agent.shutdown();
    // With nothing live and nothing launched, a missing record is a first
    // start again... but a launch intent anywhere keeps it a reboot.
    std::fs::remove_file(f.state().join("boot_id")).unwrap();
    assert!(!f.start("boot-a").startup_report().boot_changed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_cleanup_of_an_attempt_at_a_time_and_a_failing_one_is_said_once() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.fail_cleanup.store(true, Ordering::SeqCst);
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    wait_for("the first cleanup", || {
        events(&f, &a, "agent_cleanup_failed") == 1
    });
    for _ in 0..5 {
        agent.tick();
    }
    assert!(f.host.count(&format!("cleanup {a}")) >= 6);
    assert_eq!(events(&f, &a, "agent_cleanup_failed"), 1);

    // Now it works, slowly, and everybody comes at once.
    f.host.fail_cleanup.store(false, Ordering::SeqCst);
    f.host.slow_cleanup_ms.store(100, Ordering::SeqCst);
    let racers: Vec<_> = (0..6)
        .map(|i| {
            let agent = agent.clone();
            std::thread::spawn(move || {
                if i % 2 == 0 {
                    agent.clean_ended()
                } else {
                    agent.tick()
                }
            })
        })
        .collect();
    for r in racers {
        crate::common::join_within(r, "a racer");
    }
    assert!(!f.host.overlap.load(Ordering::SeqCst));
    assert!(!f.host.ws_dir(&a).exists());
    assert!(!workspace_record(&f, &a).exists());

    // A tick during a tick returns at once instead of queueing behind it.
    f.host.fail_cleanup.store(true, Ordering::SeqCst);
    let b = AttemptId::generate();
    submit(&c, &b, &payload("true")).await;
    assert_eq!(f.wait_terminal(&b), Outcome::Succeeded);
    wait_for("the watcher's cleanup to end", || {
        events(&f, &b, "agent_cleanup_failed") == 1
    });
    // Hold the next cleanup inside its pass until the second tick is done.
    let gate = f.host.cleanup_gate.lock().unwrap();
    let slow = {
        let agent = agent.clone();
        std::thread::spawn(move || agent.tick())
    };
    wait_for("the slow pass", || {
        !f.host.cleaning.lock().unwrap().is_empty()
    });
    let second = {
        let agent = agent.clone();
        std::thread::spawn(move || agent.tick())
    };
    wait_for("the second tick to return while the first is held", || {
        second.is_finished()
    });
    assert!(
        !f.host.cleaning.lock().unwrap().is_empty() && !slow.is_finished(),
        "the first pass ended before the second tick returned"
    );
    drop(gate);
    crate::common::join_within(second, "the second tick");
    crate::common::join_within(slow, "the slow tick");
    f.host.fail_cleanup.store(false, Ordering::SeqCst);
    f.host.slow_cleanup_ms.store(0, Ordering::SeqCst);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exited_supervisor_does_not_stay_a_zombie() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let (script, _, pidfile) = stay(&f);
    let a = AttemptId::generate();
    submit(&c, &a, &payload(&script)).await;
    wait_for("the command", || read_pid(&pidfile).is_some());
    let supervisors = f.supervisors(&a);
    assert_eq!(supervisors.len(), 1);
    call(&c, retire_req(&a)).await.unwrap();
    f.wait_terminal(&a);
    // A zombie still answers a signal 0; a reaped process does not.
    wait_for("the supervisor to be reaped", || {
        agent.tick();
        !alive(supervisors[0])
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_secret_bundle_for_a_workspace_that_is_not_there_yet_is_sent_again() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.block_prepare.store(true, Ordering::SeqCst);
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    // Not `OVERLOADED`, and not the final `CONFLICT`.
    let e = call(&c, put_req(&a)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::NotFound);
    f.host.block_prepare.store(false, Ordering::SeqCst);
    wait_for("the workspace record", || workspace_record(&f, &a).exists());
    call(&c, cancel_req(&a)).await.unwrap();
    let e = call(&c, put_req(&a)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Retired);
    assert_eq!(f.wait_terminal(&a), Outcome::Cancelled);
    assert_eq!(f.host.count(&format!("place {a}")), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attempt_nobody_can_recover_is_unknown_until_a_retire_after_a_reboot() {
    let real = belt::platform::boot_id().expect("this machine has a boot id");
    let f = fx();
    let mut cfg = f.cfg(&real);
    let instance = WorkerBootId::parse("ephemeral-start").unwrap();
    cfg.instance_id = Some(instance.clone());
    cfg.retire_wait_ms = 300;
    let agent = f.start_with(cfg.clone());
    let c = f.connect(&agent).await;
    let (script, marker, pidfile) = stay(&f);
    let a = AttemptId::generate();
    submit(&c, &a, &payload(&script)).await;
    wait_for("the command", || read_pid(&pidfile).is_some());
    wait_for("the running state", || {
        f.rec(&a).state == AttemptState::Active
    });
    agent.shutdown();
    f.kill_supervisors(&a);
    wait_for("the supervisor to die", || f.supervisors(&a).is_empty());
    std::fs::remove_file(
        f.state()
            .join("attempts")
            .join(a.as_str())
            .join("supervise.json"),
    )
    .unwrap();

    // Same boot: the command may still run, and nothing can recover it.
    let agent = f.start_with(cfg.clone());
    assert_eq!(agent.startup_report().unresolved, vec![a.clone()]);
    let c = f.connect(&agent).await;
    let get = || {
        Request::GetAttempt(GetAttemptRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
        })
    };
    let Response::GetAttempt(status) = call(&c, get()).await.unwrap() else {
        panic!()
    };
    assert_eq!(status.worker_boot_id, instance);
    assert_eq!(status.observation, belt::state::Observation::Unknown);
    let Response::RetireAttempt(r) = call(&c, retire_req(&a)).await.unwrap() else {
        panic!()
    };
    assert_eq!(r.status, RetireStatus::Unconfirmed);
    assert_eq!(f.rec(&a).state, AttemptState::Active);
    agent.shutdown();

    // Another boot: whatever was launched is gone with the old boot.
    cfg.boot_id = WorkerBootId::parse("boot-next").unwrap();
    let agent = f.start_with(cfg);
    assert!(agent.startup_report().boot_changed);
    assert_eq!(agent.startup_report().unresolved, vec![a.clone()]);
    let c = f.connect(&agent).await;
    let Response::RetireAttempt(r) = call(&c, retire_req(&a)).await.unwrap() else {
        panic!()
    };
    assert_eq!(r.status, RetireStatus::Stopped);
    assert_eq!(f.wait_terminal(&a), Outcome::Interrupted);
    assert_eq!(events(&f, &a, "agent_settled_lost"), 1);
    let Response::GetAttempt(status) = call(&c, get()).await.unwrap() else {
        panic!()
    };
    assert_eq!(status.observation, belt::state::Observation::Known);
    assert_eq!(lines(&marker), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn gc_writes_down_what_it_cannot_delete() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    cfg.retention_ms = 0;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    submit(&c, &a, &payload("true")).await;
    f.wait_terminal(&a);
    agent
        .store()
        .add_blob_ref(
            &NewBlobRef {
                ref_id: format!("{a}/elsewhere"),
                attempt_id: a.to_string(),
                kind: BlobKind::Log,
                locator: "../elsewhere".into(),
            },
            1,
        )
        .unwrap();
    let Response::GetResult(result) = call(
        &c,
        Request::GetResult(GetResultRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
            generation: Generation(1),
        }),
    )
    .await
    .unwrap() else {
        panic!()
    };
    call(
        &c,
        Request::AckCollected(AckCollectedRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            attempt_id: a.clone(),
            generation: Generation(1),
            result_digest: result.result_digest,
        }),
    )
    .await
    .unwrap();
    std::thread::sleep(Duration::from_millis(5));
    for _ in 0..3 {
        agent.gc().unwrap();
    }
    let said = f
        .store()
        .events_after(0, 10_000)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == "agent_gc_foreign_locator")
        .count();
    assert_eq!(said, 1, "still queued, said once");
    assert_eq!(f.store().pending_deletes().unwrap().len(), 1);
}

/// A stop and a secret bundle race the submit, each on its own connection.
/// Whatever the order: the attempt ends (or never exists), its command starts
/// at most once, and no workspace or secret file is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_and_retire_race_the_submit_and_the_preparation() {
    let f = fx();
    let agent = f.start("boot-a");
    let (c1, c2, c3) = (
        f.connect(&agent).await,
        f.connect(&agent).await,
        f.connect(&agent).await,
    );
    for i in 0..16 {
        let marker = f.path(&format!("race-{i}"));
        let a = AttemptId::generate();
        let mut p = payload(&format!("echo start >> {}; sleep 0.05", marker.display()));
        p.has_secret_bundle = i % 4 < 2;
        let stop = if i % 2 == 0 {
            cancel_req(&a)
        } else {
            retire_req(&a)
        };
        let (submitted, stopped, put) = tokio::join!(
            call(&c1, submit_req(&a, &p)),
            call(&c2, stop),
            call(&c3, put_req(&a)),
        );
        stopped.unwrap();
        match submitted {
            Ok(_) => {
                f.wait_terminal(&a);
            }
            // The tombstone was first.
            Err(e) => {
                assert_eq!(e.code, ErrorCode::Retired, "{e:?}");
                assert!(f.store().get(&a).unwrap().is_none());
            }
        }
        if let Err(e) = put {
            assert!(
                matches!(
                    e.code,
                    ErrorCode::NotFound | ErrorCode::Retired | ErrorCode::Conflict
                ),
                "{e:?}"
            );
        }
        wait_for("the workspace to go", || {
            !f.host.ws_dir(&a).exists() && !workspace_record(&f, &a).exists()
        });
        assert!(lines(&marker) <= 1);
        // A late resend never brings it back.
        match call(&c1, submit_req(&a, &p)).await {
            Ok(Response::SubmitAttempt(r)) => assert!(r.duplicate),
            Ok(other) => panic!("{other:?}"),
            Err(e) => assert_eq!(e.code, ErrorCode::Retired),
        }
        assert_eq!(f.store().count_nonterminal().unwrap(), 0);
    }
}

// ---------------------------------------------------------------- startup

#[test]
fn startup_runs_every_sweep_in_order_before_any_attempt_is_prepared() {
    let f = fx();
    // An attempt accepted by an agent that died before preparing it.
    let state = f.state();
    std::fs::create_dir_all(&state).unwrap();
    std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o755)).unwrap();
    let a = AttemptId::generate();
    {
        let store = WorkerStore::open(&state, &WorkerId::parse("w-test").unwrap()).unwrap();
        let p = payload("true");
        let req = SubmitAttemptRequest::new(
            RequestId::generate(),
            CoordinatorEpoch(1),
            a.clone(),
            p.clone(),
        )
        .unwrap();
        store
            .submit(
                belt::storage::NewAcceptance {
                    lease: None,
                    attempt_id: a.clone(),
                    run_id: p.run_id.clone(),
                    task_id: p.task_id.clone(),
                    generation: p.generation,
                    payload_hash: req.payload_hash,
                    coordinator_epoch: CoordinatorEpoch(1),
                    spec: serde_json::to_value(&p).unwrap(),
                },
                belt::platform::wall_ms(),
            )
            .unwrap();
    }
    // That agent had recorded the boot (without the record, an attempt in
    // the database means the record was lost: a reboot).
    std::fs::write(state.join("boot_id"), "boot-a").unwrap();
    let agent = f.start("boot-a");
    assert_eq!(agent.startup_report().steps, STARTUP_ORDER.to_vec());
    assert_eq!(agent.startup_report().watched, vec![a.clone()]);
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    let calls = f.host.calls();
    assert_eq!(
        calls[..6],
        [
            "core_dumps".to_string(),
            "store_copies".into(),
            "vault".into(),
            "secrets".into(),
            "workspaces".into(),
            format!("prepare {a}"),
        ]
    );
    // The state directory is private whatever it was before.
    let mode = std::fs::metadata(&state).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o700);
    assert_eq!(
        std::fs::read_to_string(state.join("boot_id")).unwrap(),
        "boot-a"
    );

    // One agent per state directory.
    let mut cfg = f.cfg("boot-a");
    cfg.lock_wait_ms = 300;
    let second = Agent::start(cfg, f.host.clone());
    assert_eq!(second.err().unwrap().code, ErrorCode::Conflict);
    // The refused start changed nothing: the sweeps did not run again.
    assert_eq!(f.host.count("store_copies"), 1);
}

#[test]
fn a_failing_startup_step_refuses_the_start_and_runs_nothing_after_it() {
    let f = fx();
    f.host.fail_core_dumps.store(true, Ordering::SeqCst);
    let e = Agent::start(f.cfg("boot-a"), f.host.clone()).err().unwrap();
    assert_eq!(e.code, ErrorCode::Internal);
    assert_eq!(f.host.calls(), vec!["core_dumps".to_string()]);
    assert!(!f.state().join("worker.db").exists());
    assert!(!f.state().join("boot_id").exists());
    assert_eq!(STARTUP_ORDER[1], Step::CoreDumps);
}

// ------------------------------------------------------------ real host

/// The real host, except for the process-wide core dump limit (this test
/// shares its process with the others).
struct RealButCore(belt::worker::machine::Machine);

impl Host for RealButCore {
    fn disable_core_dumps(&self) -> Result<(), ApiError> {
        Ok(())
    }
    fn sweep_store_copies(&self) -> Result<(), ApiError> {
        self.0.sweep_store_copies()
    }
    fn sweep_vault(&self) -> Result<(), ApiError> {
        self.0.sweep_vault()
    }
    fn reconcile_secrets(&self, e: &dyn Fn(&AttemptId) -> bool) -> Result<(), ApiError> {
        self.0.reconcile_secrets(e)
    }
    fn sweep_workspaces(&self, h: &dyn Fn(&AttemptId) -> bool) -> Result<(), ApiError> {
        self.0.sweep_workspaces(h)
    }
    fn prepare(
        &self,
        a: &AcceptedAttempt,
        p: &AttemptPayload,
        t: Option<&belt::worker::host::PrepareToolchain>,
    ) -> Result<Workspace, ApiError> {
        self.0.prepare(a, p, t)
    }
    fn check_toolchain_source(
        &self,
        a: &AcceptedAttempt,
        p: &AttemptPayload,
    ) -> Result<(), ApiError> {
        self.0.check_toolchain_source(a, p)
    }
    fn setup_poll(
        &self,
        a: &AcceptedAttempt,
        p: &AttemptPayload,
        w: &Workspace,
    ) -> Result<belt::setup::builder::SetupPoll, ApiError> {
        self.0.setup_poll(a, p, w)
    }
    fn setup_release(&self, a: &AttemptId) {
        self.0.setup_release(a)
    }
    fn hold_source(&self) -> Result<Option<belt::source::retention::Guard>, ApiError> {
        self.0.hold_source()
    }
    fn source_used(&self, held: &belt::source::retention::Guard, p: &AttemptPayload) {
        self.0.source_used(held, p)
    }
    fn source_present(
        &self,
        held: &belt::source::retention::Guard,
        p: &AttemptPayload,
    ) -> Result<bool, ApiError> {
        self.0.source_present(held, p)
    }
    fn source_ended(&self, s: &SourceId) {
        self.0.source_ended(s)
    }
    fn received_pass(
        &self,
        attempts: &belt::worker::host::SourceAttempts,
        stop: &dyn Fn() -> bool,
    ) -> Option<anyhow::Result<belt::source::retention::ReceivedPassReport>> {
        self.0.received_pass(attempts, stop)
    }
    fn secret_paths(
        &self,
        p: &AttemptPayload,
        w: bool,
        h: Option<&belt::source::retention::Guard>,
    ) -> Result<Option<Vec<String>>, ApiError> {
        self.0.secret_paths(p, w, h)
    }
    fn place_secrets(
        &self,
        a: &AcceptedAttempt,
        ws: &Workspace,
        files: &[SecretFile],
    ) -> Result<u32, ApiError> {
        self.0.place_secrets(a, ws, files)
    }
    fn secrets_ready(&self, a: &AcceptedAttempt) -> Result<bool, ApiError> {
        self.0.secrets_ready(a)
    }
    fn placed_secrets(&self, a: &AcceptedAttempt) -> Result<Placed, ApiError> {
        self.0.placed_secrets(a)
    }
    fn cleanup(&self, a: &AttemptId, ws: Option<&Workspace>) -> Result<(), ApiError> {
        self.0.cleanup(a, ws)
    }
}

/// Spec 25.8 5b (a), (c): a new attempt's acceptance takes the shared
/// source lock without waiting. While a deleting step holds it exclusively
/// the answer is `OVERLOADED` (`source_store`) and nothing is stored; once
/// it is free the attempt is accepted and its source's root gets the time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn acceptance_answers_a_busy_source_store_with_overloaded_and_records_the_use() {
    use belt::source::{capture_for_run, CaptureParams, SourceRequest, SourceStore};
    let f = fx();
    let state = f.state();
    let env: BTreeMap<String, String> = [
        ("PATH", "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin"),
        ("HOME", f.path("home").to_str().unwrap()),
        ("GIT_CONFIG_GLOBAL", "/dev/null"),
        ("GIT_CONFIG_NOSYSTEM", "1"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    std::fs::create_dir_all(f.path("home")).unwrap();
    let plain = f.path("plain");
    std::fs::create_dir_all(&plain).unwrap();
    std::fs::write(plain.join("x.txt"), "x\n").unwrap();
    let run = RunId::generate();
    let store = SourceStore::open(&state).unwrap();
    let captured = capture_for_run(
        &env,
        &store,
        &run,
        &SourceRequest::Directory { dir: plain.clone() },
        &CaptureParams::default(),
    )
    .unwrap();
    let id = captured.manifest.ci_source_id.clone();
    crate::common::publish_as_received(&store, &id);
    let index = rusqlite::Connection::open(state.join("sources/retention.db")).unwrap();
    let used = |c: &rusqlite::Connection| -> Option<i64> {
        c.query_row(
            "SELECT used_ms FROM root WHERE id='receive:'||?1",
            [&id],
            |r| r.get(0),
        )
        .unwrap()
    };
    index
        .execute("UPDATE root SET used_ms=1 WHERE id='receive:'||?1", [&id])
        .unwrap();
    let machine = belt::worker::machine::Machine::open(
        &state,
        env,
        state.join("cluster.key"),
        crate::common::belt_tool_bin().to_path_buf(),
    )
    .unwrap();
    let agent = Agent::start(f.cfg("boot-a"), Arc::new(RealButCore(machine))).unwrap();
    f.agents.lock().unwrap().push(agent.clone());
    let c = f.connect(&agent).await;
    let mut p = payload("true");
    p.run_id = run;
    p.source_id = captured.manifest.source_id.clone();
    let digest = &captured.manifest.manifest_digest;
    p.manifest_digest = Digest::parse(digest)
        .or_else(|_| Digest::parse(&format!("sha256:{digest}")))
        .unwrap();

    // A deleting step holds the lock (as its pass takes it: exclusive).
    let lock = std::fs::File::open(state.join("sources/mutation.lock")).unwrap();
    lock.try_lock().unwrap();
    let a = AttemptId::generate();
    let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Overloaded, "{e:?}");
    assert_eq!(
        e.overloaded_reason,
        Some(belt::error::OverloadedReason::SourceStore)
    );
    assert!(f.store().get(&a).unwrap().is_none());
    assert!(f.store().tombstone(&a).unwrap().is_none());
    assert_eq!(used(&index), Some(1));

    // Free again: the same attempt is accepted, and the source was used.
    lock.unlock().unwrap();
    submit(&c, &a, &p).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    assert!(used(&index).unwrap() > 1);
}

/// A captured and received source in a fresh store under `f`, with a
/// payload that names it.
fn received_source(
    f: &Fx,
) -> (
    belt::source::SourceStore,
    BTreeMap<String, String>,
    String,
    AttemptPayload,
) {
    use belt::source::{capture_for_run, CaptureParams, SourceRequest, SourceStore};
    let state = f.state();
    let env: BTreeMap<String, String> = [
        ("PATH", "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin"),
        ("HOME", f.path("home").to_str().unwrap()),
        ("GIT_CONFIG_GLOBAL", "/dev/null"),
        ("GIT_CONFIG_NOSYSTEM", "1"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    std::fs::create_dir_all(f.path("home")).unwrap();
    let plain = f.path("plain");
    std::fs::create_dir_all(&plain).unwrap();
    std::fs::write(plain.join("x.txt"), "x\n").unwrap();
    let run = RunId::generate();
    let store = SourceStore::open(&state).unwrap();
    let captured = capture_for_run(
        &env,
        &store,
        &run,
        &SourceRequest::Directory { dir: plain.clone() },
        &CaptureParams::default(),
    )
    .unwrap();
    let id = captured.manifest.ci_source_id.clone();
    crate::common::publish_as_received(&store, &id);
    let mut p = payload("true");
    p.run_id = run;
    p.source_id = captured.manifest.source_id.clone();
    let digest = &captured.manifest.manifest_digest;
    p.manifest_digest = Digest::parse(digest)
        .or_else(|_| Digest::parse(&format!("sha256:{digest}")))
        .unwrap();
    (store, env, id, p)
}

/// Spec 25.8 5b (b), (g)1, 6, 32, 40: a new attempt whose source the store
/// does not hold (its `receive:` row is gone, whatever files are left) is
/// refused with `INPUT_MISSING` naming the source, and nothing of it is
/// stored. A parent that did not agree `input_missing_v1` gets today's
/// answer: the attempt is accepted. While the legacy registration is
/// pending, a manifest file with no `m:` row still counts as there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn acceptance_refuses_a_source_not_in_the_store_with_input_missing() {
    let f = fx();
    let state = f.state();
    let (_store, env, id, p) = received_source(&f);
    let index = rusqlite::Connection::open(state.join("sources/retention.db")).unwrap();
    // Detached by a deleting pass: no `receive:` row; the manifest file may
    // stay behind. The legacy registration is done.
    index
        .execute_batch(&format!(
            "DELETE FROM root WHERE id='receive:{id}';
             UPDATE meta SET value='done' WHERE key='legacy_registration';"
        ))
        .unwrap();
    let machine = belt::worker::machine::Machine::open(
        &state,
        env,
        state.join("cluster.key"),
        crate::common::belt_tool_bin().to_path_buf(),
    )
    .unwrap();
    let agent = Agent::start(f.cfg("boot-a"), Arc::new(RealButCore(machine))).unwrap();
    f.agents.lock().unwrap().push(agent.clone());
    let c = f.connect(&agent).await;

    let a = AttemptId::generate();
    let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::InputMissing, "{e:?}");
    let named = e.input_missing.as_ref().expect("the source is named");
    assert_eq!(named.source_id, p.source_id.to_string());
    assert!(named.missing.is_empty());
    assert!(f.store().get(&a).unwrap().is_none());
    assert!(f.store().tombstone(&a).unwrap().is_none());

    // A parent that does not know the code: accepted, as before.
    let old = f.connect_old(&agent).await;
    let b = AttemptId::generate();
    submit(&old, &b, &p).await;
    assert!(f.store().get(&b).unwrap().is_some());

    // Before the legacy registration is done, a manifest file with no `m:`
    // row is there: accepted.
    index
        .execute_batch(&format!(
            "DELETE FROM object WHERE id='m:{id}';
             UPDATE meta SET value='pending' WHERE key='legacy_registration';"
        ))
        .unwrap();
    let mut other = p.clone();
    other.task_id = TaskId::generate();
    submit(&c, &a, &other).await;
    assert!(f.store().get(&a).unwrap().is_some());
}

/// Spec 25.8 5b (c): an attempt that ends gives its source's `received`
/// root the time it ended, not only the time it was accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_terminal_attempt_records_the_use_of_its_source() {
    let f = fx();
    let state = f.state();
    let (_store, env, id, mut p) = received_source(&f);
    p.commands[0].argv = vec!["/bin/sh".into(), "-c".into(), "sleep 1".into()];
    let index = rusqlite::Connection::open(state.join("sources/retention.db")).unwrap();
    let used = |c: &rusqlite::Connection| -> Option<i64> {
        c.query_row(
            "SELECT used_ms FROM root WHERE id='receive:'||?1",
            [&id],
            |r| r.get(0),
        )
        .unwrap()
    };
    let machine = belt::worker::machine::Machine::open(
        &state,
        env,
        state.join("cluster.key"),
        crate::common::belt_tool_bin().to_path_buf(),
    )
    .unwrap();
    let agent = Agent::start(f.cfg("boot-a"), Arc::new(RealButCore(machine))).unwrap();
    f.agents.lock().unwrap().push(agent.clone());
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    // (the time of the acceptance is put back: only the end may write it)
    index
        .execute("UPDATE root SET used_ms=1 WHERE id='receive:'||?1", [&id])
        .unwrap();
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while used(&index) == Some(1) && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(used(&index).unwrap() > 1, "the end recorded no use");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_real_host_runs_the_command_in_the_snapshot_of_the_run_and_removes_it() {
    use belt::source::{capture_for_run, CaptureParams, SourceRequest, SourceStore};
    let f = fx();
    let state = f.state();
    let env: BTreeMap<String, String> = [
        ("PATH", "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin"),
        ("HOME", f.path("home").to_str().unwrap()),
        ("GIT_CONFIG_GLOBAL", "/dev/null"),
        ("GIT_CONFIG_NOSYSTEM", "1"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    std::fs::create_dir_all(f.path("home")).unwrap();
    let plain = f.path("plain");
    std::fs::create_dir_all(plain.join("sub")).unwrap();
    std::fs::write(plain.join("sub/x.txt"), "from the snapshot\n").unwrap();

    // The source of the run is in the worker's store.
    let run = RunId::generate();
    let store = SourceStore::open(&state).unwrap();
    let captured = capture_for_run(
        &env,
        &store,
        &run,
        &SourceRequest::Directory { dir: plain.clone() },
        &CaptureParams::default(),
    )
    .unwrap();
    crate::common::publish_as_received(&store, &captured.manifest.ci_source_id);
    // An orphan of an attempt nobody knows: the startup sweep takes it.
    let orphan = state
        .join("workspaces")
        .join(AttemptId::generate().as_str());
    std::fs::create_dir_all(&orphan).unwrap();

    let machine = belt::worker::machine::Machine::open(
        &state,
        env,
        state.join("cluster.key"),
        crate::common::belt_tool_bin().to_path_buf(),
    )
    .unwrap();
    let agent = Agent::start(f.cfg("boot-a"), Arc::new(RealButCore(machine))).unwrap();
    f.agents.lock().unwrap().push(agent.clone());
    assert!(!orphan.exists());

    let c = f.connect(&agent).await;
    let out = f.path("out");
    let mut p = payload(&format!("pwd > {0}; cat x.txt >> {0}", out.display()));
    p.run_id = run;
    p.source_id = captured.manifest.source_id.clone();
    let digest = &captured.manifest.manifest_digest;
    p.manifest_digest = Digest::parse(digest)
        .or_else(|_| Digest::parse(&format!("sha256:{digest}")))
        .unwrap();
    p.commands[0].cwd = "sub".into();
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    let text = std::fs::read_to_string(&out).unwrap();
    let mut it = text.lines();
    let cwd = PathBuf::from(it.next().unwrap());
    assert!(cwd.ends_with(format!("workspaces/{a}/sub")), "{cwd:?}");
    assert_eq!(it.next(), Some("from the snapshot"));
    // The original is untouched and the workspace goes at the end.
    wait_for("the workspace to go", || !cwd.exists());
    assert!(plain.join("sub/x.txt").exists());

    // A source that never arrived (sent by a parent that does not know
    // `INPUT_MISSING`: an agreeing one is refused at acceptance), and a
    // source whose manifest is not the one the attempt names, fail as such;
    // nothing is started.
    let c = f.connect_old(&agent).await;
    let absent = payload("true");
    let mut other_manifest = p.clone();
    other_manifest.task_id = TaskId::generate();
    other_manifest.manifest_digest = Digest::of_bytes(b"another manifest");
    for q in [absent, other_manifest] {
        let b = AttemptId::generate();
        submit(&c, &b, &q).await;
        assert_eq!(f.wait_terminal(&b), Outcome::Failed);
        assert!(f.store().launches(&b).unwrap().is_empty());
        assert!(!state.join("workspaces").join(b.as_str()).exists());
    }

    // A run whose source has a secret file: the worker knows its path from
    // the manifest in its store, and refuses to keep it as an artifact.
    use belt::secrets::capture::{capture_run, SecretInputs};
    use local_ci::source::SecretSpec;
    std::fs::write(plain.join("sub/.env"), "TOKEN=0123456789abcdef\n").unwrap();
    let run = RunId::generate();
    let key = belt::secrets::key::ClusterKey::from_bytes(vec![5; 32]).unwrap();
    let with_secret = capture_run(
        &BTreeMap::new(),
        &store,
        &belt::secrets::vault::Vault::open(&state).unwrap(),
        &SecretInputs {
            key: &key,
            declared: &[SecretSpec {
                glob: "sub/.env".into(),
                required: true,
            }],
        },
        &run,
        &SourceRequest::Directory { dir: plain.clone() },
        &CaptureParams::default(),
    )
    .unwrap();
    assert_eq!(with_secret.manifest.secret_files.len(), 1);
    let mut q = payload("true");
    q.run_id = run;
    q.source_id = with_secret.manifest.source_id.clone();
    let digest = &with_secret.manifest.manifest_digest;
    q.manifest_digest = Digest::parse(digest)
        .or_else(|_| Digest::parse(&format!("sha256:{digest}")))
        .unwrap();
    q.artifacts = vec![decl("env", "Sub/.env", MissingPolicy::Optional)];
    let b = AttemptId::generate();
    let e = call(&c, submit_req(&b, &q)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput, "{e:?}");
    assert!(f.store().get(&b).unwrap().is_none());
    // Another file of the same source is no secret: the declaration passes.
    q.artifacts = vec![decl("x", "sub/x.txt", MissingPolicy::Optional)];
    assert!(call(&c, submit_req(&b, &q)).await.is_ok());
    call(&c, cancel_req(&b)).await.unwrap();
    f.wait_terminal(&b);
}

/// The `forecast` operation is answered by the agent, with its own epoch and
/// boot id, and it writes nothing to the worker's store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_agent_answers_a_forecast_and_writes_nothing() {
    let f = fx();
    let agent = f.start("boot-f");
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    let n = NodeId::parse("main").unwrap();
    let before = (
        f.store().list_attempts(None, true, 100).unwrap().len(),
        f.store().events_after(0, 1000).unwrap().len(),
    );
    let req = |epoch: u64| {
        Request::Forecast(ForecastRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            coordinator_epoch: CoordinatorEpoch(epoch),
            workload: WorkloadPlan {
                attempt_id: a.clone(),
                plan_digest: Digest::of_bytes(b"plan"),
                expansion_seq: 0,
                nodes: vec![WorkloadNode {
                    ci_history_key: None,
                    node_id: n.clone(),
                    depends_on: vec![],
                    priority: 0,
                    weight: Some(1),
                    predicted_rss_bytes: Some(1),
                    predicted_runtime_ms: Some(5_000),
                    external_delay_ms: None,
                    ready_in_ms: Some(0),
                    concurrency: ConcurrencyLimits::default(),
                    correlation: Correlation {
                        attempt_id: a.clone(),
                        node_id: n.clone(),
                        ledger_entry: None,
                    },
                    shared_builder: None,
                }],
            },
            pending: vec![],
        })
    };
    let Response::Forecast(r) = call(&c, req(0)).await.unwrap() else {
        panic!("a forecast answer")
    };
    assert_eq!(r.agent_epoch, agent.agent_epoch());
    assert_eq!(r.worker_boot_id.as_str(), "boot-f");
    assert_eq!(r.ttl_ms, 2000);
    assert_eq!(r.target.runtime_source, RuntimeSource::Measured);
    assert!(r.coverage.iter().any(|c| c.node_ids.contains(&n)));
    let after = (
        f.store().list_attempts(None, true, 100).unwrap().len(),
        f.store().events_after(0, 1000).unwrap().len(),
    );
    assert_eq!(before, after);
}

fn real_env(f: &Fx) -> BTreeMap<String, String> {
    std::fs::create_dir_all(f.path("home")).unwrap();
    [
        ("PATH", "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin"),
        ("HOME", f.path("home").to_str().unwrap()),
        ("GIT_CONFIG_GLOBAL", "/dev/null"),
        ("GIT_CONFIG_NOSYSTEM", "1"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect()
}

fn digest_of(manifest_digest: &str) -> Digest {
    Digest::parse(manifest_digest)
        .or_else(|_| Digest::parse(&format!("sha256:{manifest_digest}")))
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_real_host_knows_a_worktreeinclude_file_and_a_placed_secret_under_any_name() {
    use belt::secrets::capture::{capture_run, SecretInputs};
    use belt::secrets::send::batch_requests;
    use belt::secrets::vault::Vault;
    use belt::source::{CaptureParams, SourceRequest, SourceStore};
    const SECRET: &str = "s3cr3t-Value-0123456789";
    let f = fx();
    let state = f.state();
    let env = real_env(&f);
    // The key the agent of this fixture proves the group with is the key
    // the secrets are sealed with.
    crate::proto_common::place_group_key(&state.join("cluster.key"));
    let key = belt::secrets::key::init(&state.join("cluster.key")).unwrap();
    let store = SourceStore::open(&state).unwrap();
    let vault = Vault::open(&state).unwrap();

    // 1. A repository whose `.worktreeinclude` names an ignored file. Nobody
    // declared it: it is a secret file of the manifest because the pattern
    // matched.
    let repo = f.path("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(["-c", "user.email=t@example.com", "-c", "user.name=t"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(&env)
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}: {out:?}");
    };
    git(&["init", "-q", "-b", "main"]);
    std::fs::write(repo.join(".gitignore"), "local.env\n").unwrap();
    std::fs::write(repo.join(".worktreeinclude"), "local.env\n").unwrap();
    std::fs::write(repo.join("tracked.txt"), "t\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "base"]);
    std::fs::write(repo.join("local.env"), format!("TOKEN={SECRET}\n")).unwrap();
    let run = RunId::generate();
    let included = capture_run(
        &env,
        &store,
        &vault,
        &SecretInputs {
            key: &key,
            declared: &[],
        },
        &run,
        &SourceRequest::Worktree { dir: repo.clone() },
        &CaptureParams::default(),
    )
    .unwrap();
    crate::common::publish_as_received(&store, &included.manifest.ci_source_id);
    let secret_files: Vec<String> = included
        .manifest
        .secret_files
        .iter()
        .map(|s| s.path.display())
        .collect();
    assert_eq!(secret_files, ["local.env"]);

    let machine = belt::worker::machine::Machine::open(
        &state,
        env.clone(),
        state.join("cluster.key"),
        crate::common::belt_tool_bin().to_path_buf(),
    )
    .unwrap();
    let agent = Agent::start(f.cfg("boot-a"), Arc::new(RealButCore(machine))).unwrap();
    f.agents.lock().unwrap().push(agent.clone());
    let c = f.connect(&agent).await;

    // Declaring it is refused at the acceptance, as what it is.
    let mut q = payload("true");
    q.run_id = run;
    q.source_id = included.manifest.source_id.clone();
    q.manifest_digest = digest_of(&included.manifest.manifest_digest);
    q.artifacts = vec![decl("env", "local.env", MissingPolicy::Optional)];
    let a = AttemptId::generate();
    let e = call(&c, submit_req(&a, &q)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput, "{e:?}");
    assert!(e.message.contains("secret files"), "{e:?}");
    assert!(f.store().get(&a).unwrap().is_none());
    // The same source with another manifest than the worker holds: the
    // declarations cannot be compared, and that is the answer.
    q.manifest_digest = Digest::of_bytes(b"another manifest");
    let e = call(&c, submit_req(&a, &q)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::Conflict, "{e:?}");
    assert!(f.store().get(&a).unwrap().is_none());

    // 2. A secret file placed by the real host: a hard link to it and a copy
    // of it, under names no declaration check knows, are not kept.
    let plain = f.path("plain");
    std::fs::create_dir_all(&plain).unwrap();
    std::fs::write(plain.join("x.txt"), "x\n").unwrap();
    std::fs::write(plain.join(".env"), format!("TOKEN={SECRET}\n")).unwrap();
    let run = RunId::generate();
    let declared = [local_ci::source::SecretSpec {
        glob: ".env".into(),
        required: true,
    }];
    let captured = capture_run(
        &BTreeMap::new(),
        &store,
        &vault,
        &SecretInputs {
            key: &key,
            declared: &declared,
        },
        &run,
        &SourceRequest::Directory { dir: plain.clone() },
        &CaptureParams::default(),
    )
    .unwrap();
    crate::common::publish_as_received(&store, &captured.manifest.ci_source_id);
    let bundle = vault
        .load(&run, &captured.manifest.secret_files, &key)
        .unwrap();
    let mut p = payload("ln .env leak.txt && cp .env copy.txt && cp x.txt fine.txt");
    p.run_id = run;
    p.source_id = captured.manifest.source_id.clone();
    p.manifest_digest = digest_of(&captured.manifest.manifest_digest);
    p.has_secret_bundle = true;
    p.artifacts = vec![
        decl("leak", "leak.txt", MissingPolicy::Required),
        decl("copy", "copy.txt", MissingPolicy::Required),
        decl("fine", "fine.txt", MissingPolicy::Required),
    ];
    let b = AttemptId::generate();
    submit(&c, &b, &p).await;
    wait_for("the workspace record", || workspace_record(&f, &b).exists());
    for r in batch_requests(&bundle, CoordinatorEpoch(1), &b, Generation(1)) {
        call(&c, r).await.unwrap();
    }
    assert_eq!(f.wait_terminal(&b), Outcome::Succeeded);
    let result = result_of(&c, &b).await;
    let names: Vec<&str> = result.artifacts.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(names, ["fine"]);
    assert_eq!(
        not_stored(&result),
        [
            ("copy".to_string(), NotStoredReason::Refused),
            ("leak".to_string(), NotStoredReason::Refused),
        ]
    );
    refused_as_link_and_copy(&f, &b);
}

// ---------------------------------------------------------------- setup

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_commands_of_a_prepared_setup_are_left_out_and_the_others_run() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.setup_pending.store(true, Ordering::SeqCst);
    *f.host.setup_skip.lock().unwrap() = ["s1".to_string()].into();
    let order = f.path("order");
    let say = |name: &str| format!("echo {name} >> {}", order.display());
    let step = |c: CommandSpec, id: &str| CommandSpec {
        setup_step: Some(id.into()),
        ..c
    };
    let mut p = payload("true");
    p.commands = vec![
        step(command("install", &say("install"), &[]), "s1"),
        // a step the template does not hold stays
        step(command("tools", &say("tools"), &["install"]), "s2"),
        command("test", &say("test"), &["install", "tools"]),
    ];
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    // while the builder works the attempt waits and nothing starts
    wait_for("the setup to be asked about", || {
        f.host.count(&format!("setup_poll {a}")) >= 3
    });
    assert_eq!(f.rec(&a).state, AttemptState::Preparing);
    assert!(!order.exists());
    f.host.setup_pending.store(false, Ordering::SeqCst);
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    // `install` is in the workspace already: it does not run, and nothing
    // waits for it
    assert_eq!(std::fs::read_to_string(&order).unwrap(), "tools\ntest\n");
    let launched: Vec<String> = f
        .store()
        .launches(&a)
        .unwrap()
        .into_iter()
        .map(|l| l.0.to_string())
        .collect();
    assert_eq!(launched, ["tools", "test"]);
    // what the host said about a template it could not have is in the journal
    let events = f.store().events_of(&a, "agent_setup_unavailable").unwrap();
    assert_eq!(events.len(), 1);
    assert!(events[0].payload.to_string().contains("a note"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_submit_with_a_setup_that_is_not_valid_is_refused_before_it_is_stored() {
    use belt::wire::{ReuseScope, SetupSpec, SetupStep};
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let step = |id: &str, dir: &str| SetupStep {
        id: id.into(),
        dir: dir.into(),
        run: "true".into(),
        shell: None,
        env: BTreeMap::new(),
        unresolved_env: vec![],
    };
    let setup = |steps: Vec<SetupStep>| SetupSpec {
        steps,
        toolchain: vec![],
        scope: ReuseScope::Persistent,
        freshness_secs: None,
        secrets: vec![],
        no_cache: false,
        step_timeout_ms: None,
    };
    let a = AttemptId::generate();
    for (what, steps) in [
        ("the same id twice", vec![step("s", ""), step("s", "")]),
        ("a dir out of the workspace", vec![step("s", "../x")]),
    ] {
        let mut p = payload("true");
        p.setup = Some(setup(steps));
        let e = call(&c, submit_req(&a, &p)).await.expect_err(what);
        assert_eq!(e.code, ErrorCode::InvalidInput, "{what}: {e:?}");
    }
    assert!(f.store().get(&a).unwrap().is_none());
    assert_eq!(f.host.count(&format!("prepare {a}")), 0);
    // a valid one is accepted
    let mut p = payload("true");
    p.setup = Some(setup(vec![step("s", "web")]));
    assert!(!submit(&c, &a, &p).await.duplicate);
    f.wait_terminal(&a);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attempt_whose_commands_are_all_prepared_succeeds_without_starting_one() {
    // An install-only task whose template is there: every command is left
    // out. It is a success with no exit status and no log, its declared
    // artifact is taken from the workspace, and the journal says why
    // nothing ran.
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.setup_pending.store(true, Ordering::SeqCst);
    *f.host.setup_skip.lock().unwrap() = ["s1".to_string(), "s2".to_string()].into();
    *f.host.secret_paths.lock().unwrap() = Some(Vec::new());
    let ran = f.path("ran");
    let say = format!("echo x >> {}", ran.display());
    let step = |c: CommandSpec, id: &str| CommandSpec {
        setup_step: Some(id.into()),
        ..c
    };
    let mut p = payload("true");
    p.commands = vec![
        step(command("install", &say, &[]), "s1"),
        step(command("tools", &say, &["install"]), "s2"),
    ];
    p.artifacts = vec![decl("lock", "made/lock.txt", MissingPolicy::Required)];
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    wait_for("the setup to be asked about", || {
        f.host.count(&format!("setup_poll {a}")) >= 1
    });
    // what the template puts into the workspace
    let made = f.host.ws_dir(&a).join("made");
    std::fs::create_dir_all(&made).unwrap();
    std::fs::write(made.join("lock.txt"), "locked\n").unwrap();
    f.host.setup_pending.store(false, Ordering::SeqCst);
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    assert!(!ran.exists(), "a prepared step was run");
    assert!(f.store().launches(&a).unwrap().is_empty());
    let result = result_of(&c, &a).await;
    assert_eq!(result.termination.outcome(), Outcome::Succeeded);
    assert_eq!(result.termination.exit(), None);
    assert!(result.nodes.is_empty());
    let names: Vec<&str> = result.artifacts.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(names, ["lock"]);
    assert!(result.artifacts_not_stored.is_empty());
    let said = f.store().events_of(&a, "agent_setup_satisfied").unwrap();
    assert_eq!(said.len(), 1);
    assert_eq!(said[0].payload["steps"], serde_json::json!(["s1", "s2"]));
    assert_eq!(f.store().events_of(&a, "prepared_only").unwrap().len(), 1);
    // The parent collects it like any result: it reads the log of the first
    // declared command to its end, and that log is empty and complete.
    for stream in [LogStream::Stdout, LogStream::Stderr] {
        let Response::ReadLog(log) = call(
            &c,
            Request::ReadLog(ReadLogRequest {
                schema_version: SchemaVersion::CURRENT,
                request_id: RequestId::generate(),
                attempt_id: a.clone(),
                node_id: NodeId::parse("install").unwrap(),
                stream,
                offset: 0,
                max_bytes: 1024,
            }),
        )
        .await
        .unwrap() else {
            panic!()
        };
        assert!(log.eof && log.data.0.is_empty());
    }
    assert!(result.result_digest.to_string().starts_with("sha256:"));
    assert!(f
        .store()
        .events_of(&a, "agent_prepare_failed")
        .unwrap()
        .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attempt_cancelled_while_it_waits_for_its_setup_lets_go_of_the_builder() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.setup_pending.store(true, Ordering::SeqCst);
    let marker = f.path("starts");
    let p = payload(&format!("echo start >> {}", marker.display()));
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    wait_for("the setup to be asked about", || {
        f.host.count(&format!("setup_poll {a}")) >= 2
    });
    let Response::CancelAttempt(_) = call(&c, cancel_req(&a)).await.unwrap() else {
        panic!()
    };
    assert_eq!(f.wait_terminal(&a), Outcome::Cancelled);
    assert!(f.host.count(&format!("setup_release {a}")) >= 1);
    assert_eq!(lines(&marker), 0);
    assert!(f.store().launches(&a).unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attempt_that_waited_too_long_for_its_setup_runs_every_command_itself() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    cfg.prepare_timeout_ms = 300;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    f.host.setup_pending.store(true, Ordering::SeqCst);
    *f.host.setup_skip.lock().unwrap() = ["s1".to_string()].into();
    let marker = f.path("starts");
    let mut p = payload("true");
    let mut only = command(
        "install",
        &format!("echo start >> {}", marker.display()),
        &[],
    );
    only.setup_step = Some("s1".into());
    p.commands = vec![only];
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    assert_eq!(lines(&marker), 1);
    assert!(f.host.count(&format!("setup_release {a}")) >= 1);
    let events = f.store().events_of(&a, "agent_setup_unavailable").unwrap();
    assert!(events[0]
        .payload
        .to_string()
        .contains("not ready within 300"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_real_host_prepares_a_setup_once_and_two_attempts_use_it() {
    use belt::setup::builder::SetupConfig;
    use belt::source::{capture_for_run, CaptureParams, SourceRequest, SourceStore};
    let f = fx();
    let state = f.state();
    let env: BTreeMap<String, String> = [
        ("PATH", "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin"),
        ("HOME", f.path("home").to_str().unwrap()),
        ("GIT_CONFIG_GLOBAL", "/dev/null"),
        ("GIT_CONFIG_NOSYSTEM", "1"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    std::fs::create_dir_all(f.path("home")).unwrap();
    let plain = f.path("plain");
    std::fs::create_dir_all(&plain).unwrap();
    std::fs::write(plain.join("package.json"), "{}\n").unwrap();
    let run = RunId::generate();
    let store = SourceStore::open(&state).unwrap();
    let captured = capture_for_run(
        &env,
        &store,
        &run,
        &SourceRequest::Directory { dir: plain.clone() },
        &CaptureParams::default(),
    )
    .unwrap();
    crate::common::publish_as_received(&store, &captured.manifest.ci_source_id);
    let machine = belt::worker::machine::Machine::open(
        &state,
        env.clone(),
        state.join("cluster.key"),
        crate::common::belt_tool_bin().to_path_buf(),
    )
    .unwrap();
    let mut setup = SetupConfig::new(
        state.clone(),
        WorkerId::parse("w-test").unwrap(),
        PathBuf::from(env!("CARGO_BIN_EXE_belt")),
    );
    setup.poll_ms = 25;
    setup.lease_ms = 3_000;
    setup.term_grace_ms = 1_000;
    setup.kill_wait_ms = 2_000;
    setup.env = env;
    let machine = machine.with_setup(setup).unwrap();
    let setups = machine.setups().unwrap().clone();
    let agent = Agent::start(f.cfg("boot-a"), Arc::new(RealButCore(machine))).unwrap();
    f.agents.lock().unwrap().push(agent.clone());
    let c = f.connect(&agent).await;

    let (count, installed) = (f.path("count"), f.path("installed"));
    let setup_spec = SetupSpec {
        steps: vec![SetupStep {
            id: "i1".into(),
            dir: String::new(),
            run: format!(
                "echo x >> {}; mkdir -p node_modules; echo dep > node_modules/f; sleep 1",
                count.display()
            ),
            shell: None,
            env: BTreeMap::new(),
            unresolved_env: vec![],
        }],
        toolchain: vec![],
        scope: ReuseScope::Persistent,
        freshness_secs: None,
        secrets: vec![],
        no_cache: false,
        step_timeout_ms: None,
    };
    let make = |out: &Path| {
        let mut p = payload("true");
        p.run_id = run.clone();
        p.source_id = captured.manifest.source_id.clone();
        let digest = &captured.manifest.manifest_digest;
        p.manifest_digest = Digest::parse(digest)
            .or_else(|_| Digest::parse(&format!("sha256:{digest}")))
            .unwrap();
        let mut install = command(
            "install",
            &format!("echo ran >> {}", installed.display()),
            &[],
        );
        install.setup_step = Some("i1".into());
        let test = command(
            "test",
            &format!("cat node_modules/f > {}", out.display()),
            &["install"],
        );
        p.commands = vec![install, test];
        p.setup = Some(setup_spec.clone());
        p
    };
    let (out_a, out_b) = (f.path("out_a"), f.path("out_b"));
    let (a, b) = (AttemptId::generate(), AttemptId::generate());
    submit(&c, &a, &make(&out_a)).await;
    let mut pb = make(&out_b);
    pb.task_id = TaskId::generate();
    submit(&c, &b, &pb).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    assert_eq!(f.wait_terminal(&b), Outcome::Succeeded);
    // built once, copied into both workspaces; the install command did not run
    assert_eq!(setups.builds_started(), 1);
    assert_eq!(lines(&count), 1);
    assert_eq!(lines(&installed), 0);
    assert_eq!(std::fs::read_to_string(&out_a).unwrap(), "dep\n");
    assert_eq!(std::fs::read_to_string(&out_b).unwrap(), "dep\n");
    for x in [&a, &b] {
        let launched: Vec<String> = f
            .store()
            .launches(x)
            .unwrap()
            .into_iter()
            .map(|l| l.0.to_string())
            .collect();
        assert_eq!(launched, ["test"]);
    }
    // nothing of the builder is left: its workspace and directory are gone
    wait_for("the builder to be removed", || {
        std::fs::read_dir(state.join("setup/builders")).map_or(true, |rd| rd.count() == 0)
    });
    wait_for("the workspaces to go", || {
        std::fs::read_dir(state.join("workspaces")).map_or(true, |rd| {
            rd.flatten()
                .all(|e| e.file_name() == belt::workspace::SPOTLIGHT_MARKER)
        })
    });
    assert!(f.supervisors_under(&state.join("setup")).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bounded_terminal_cleanup_progresses_and_retries_without_touching_running_work() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    f.host.fail_cleanup.store(true, Ordering::SeqCst);
    let ended = AttemptId::generate();
    submit(&c, &ended, &payload("true")).await;
    assert_eq!(f.wait_terminal(&ended), Outcome::Succeeded);
    wait_for("failed cleanup", || {
        events(&f, &ended, "agent_cleanup_failed") == 1
    });
    f.host.secrets_ready.store(false, Ordering::SeqCst);
    let running = AttemptId::generate();
    submit(&c, &running, &payload("true")).await;
    wait_for("running workspace", || {
        workspace_record(&f, &running).exists()
    });
    let root = f.state().join("attempts");
    for i in 0..40 {
        std::fs::create_dir(root.join(format!("invalid-{i}"))).unwrap();
    }
    let before = f.host.count(&format!("cleanup {ended}"));
    assert_eq!(agent.cleanup_terminal(0), 0);
    assert_eq!(f.host.count(&format!("cleanup {ended}")), before);
    let mut retried = false;
    for _ in 0..100 {
        assert!(agent.cleanup_terminal(1) <= 1);
        retried |= f.host.count(&format!("cleanup {ended}")) > before;
    }
    assert!(
        retried,
        "a failed entry is visited again after the scan wraps"
    );
    f.host.fail_cleanup.store(false, Ordering::SeqCst);
    for _ in 0..100 {
        assert!(agent.cleanup_terminal(1) <= 1);
        if !workspace_record(&f, &ended).exists() {
            break;
        }
    }
    assert!(!workspace_record(&f, &ended).exists());
    assert!(!f.host.ws_dir(&ended).exists());
    assert!(workspace_record(&f, &running).exists());
    assert!(f.host.ws_dir(&running).exists());
    assert_eq!(f.host.count(&format!("cleanup {running}")), 0);
    // A cut-short spec write can remain without a workspace record. Removing
    // the spec must not lose a failed host cleanup from subsequent passes.
    let spec = root.join(ended.as_str()).join("supervise.json");
    std::fs::write(&spec, b"leftover masking values").unwrap();
    f.host.fail_cleanup.store(true, Ordering::SeqCst);
    let before = f.host.count(&format!("cleanup {ended}"));
    for _ in 0..100 {
        assert!(agent.cleanup_terminal(1) <= 1);
    }
    assert!(!spec.exists());
    assert!(f.host.count(&format!("cleanup {ended}")) > before + 1);
    let pending = root.join(ended.as_str()).join("cleanup-pending");
    assert!(pending.exists());
    agent.shutdown();
    let agent = f.start("boot-a");
    let before_restart_retry = f.host.count(&format!("cleanup {ended}"));
    for _ in 0..100 {
        agent.cleanup_terminal(1);
    }
    assert!(f.host.count(&format!("cleanup {ended}")) > before_restart_retry);
    f.host.fail_cleanup.store(false, Ordering::SeqCst);
    for _ in 0..100 {
        agent.cleanup_terminal(1);
    }
    assert!(!pending.exists());
    let cleaned = f.host.count(&format!("cleanup {ended}"));
    for _ in 0..100 {
        agent.cleanup_terminal(1);
    }
    assert_eq!(f.host.count(&format!("cleanup {ended}")), cleaned);
    assert!(f.rec(&ended).acked_at_ms.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_place_is_refused_by_default_worker_admission_before_acceptance() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    let mut p = payload("true");
    p.in_place = true;
    let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidInput);
    assert!(f.store().get(&a).unwrap().is_none());
}

#[tokio::test]
async fn capabilities_reject_bypassed_placement_before_acceptance_or_workspace() {
    use belt::toolchain::capability::ExecutionRequirements;
    let f = fx();
    let agent = f.start("boot-1");
    let client = f.connect(&agent).await;
    let mut p = payload("true");
    p.requirements = ExecutionRequirements::parse(None, &["node".into()]).unwrap();
    let a = AttemptId::generate();
    let error = call(&client, submit_req(&a, &p)).await.unwrap_err();
    assert_eq!(
        error.blocked_reason,
        Some(belt::error::BlockedReason::EnvironmentMismatch)
    );
    assert!(f.store().get(&a).unwrap().is_none());
    assert_eq!(f.host.count("prepare"), 0);
}

#[tokio::test]
async fn capabilities_detect_tool_drift_but_keep_accepted_replays_idempotent() {
    use belt::toolchain::{capability::ExecutionRequirements, profile::Profile};
    let f = fx();
    let bin = f.path("bin");
    std::fs::create_dir(&bin).unwrap();
    let node = bin.join("node");
    std::fs::write(&node, "#!/bin/sh\necho v22.0.0\n").unwrap();
    std::fs::set_permissions(&node, std::fs::Permissions::from_mode(0o700)).unwrap();
    let profile = Profile::load(
        &f.state(),
        &[
            ("PATH".into(), bin.to_str().unwrap().into()),
            ("HOME".into(), f.dir.path().to_str().unwrap().into()),
        ]
        .into(),
    )
    .unwrap();
    let mut cfg = f.cfg("boot-1");
    cfg.profile = profile.name().into();
    cfg.profile_fingerprint = profile.startup_report().profile_fingerprint;
    cfg.capability_profile = Some(Arc::new(profile));
    let agent = f.start_with(cfg);
    let client = f.connect(&agent).await;
    let mut p = payload("exit 0");
    p.commands[0].env.clear();
    p.requirements =
        ExecutionRequirements::parse(Some("default".into()), &["node".into()]).unwrap();
    let a = AttemptId::generate();
    assert!(!submit(&client, &a, &p).await.duplicate);
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    let original = f.rec(&a).spec["_worker_profile_fingerprint"].clone();
    assert!(!original.is_null());
    std::fs::write(&node, "#!/bin/sh\necho v20.0.0\n").unwrap();
    assert!(submit(&client, &a, &p).await.duplicate);
    assert_eq!(f.rec(&a).spec["_worker_profile_fingerprint"], original);
    let b = AttemptId::generate();
    let error = call(&client, submit_req(&b, &p)).await.unwrap_err();
    assert_eq!(
        error.blocked_reason,
        Some(belt::error::BlockedReason::EnvironmentMismatch)
    );
    assert!(f.store().get(&b).unwrap().is_none());
}

/// The capability measurement of a preparation can take seconds (each tool
/// probe has its own deadline). A stopping agent does not wait for it, and
/// what it left unfinished does not end the attempt: the next agent looks
/// again.
#[tokio::test]
async fn a_stop_does_not_wait_for_the_capability_measurement_of_a_preparation() {
    use belt::toolchain::{capability::ExecutionRequirements, profile::Profile};
    let f = fx();
    let bin = f.path("bin");
    std::fs::create_dir(&bin).unwrap();
    let (hang, probing) = (f.path("hang"), f.path("probing"));
    let rustup = f.path("rustup");
    std::fs::create_dir_all(rustup.join("toolchains")).unwrap();
    let node = bin.join("node");
    std::fs::write(
        &node,
        format!(
            "#!/bin/sh\nif [ -f {hang:?} ]; then : > {probing:?}; exec /bin/sleep 30; fi\necho v22.0.0\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&node, std::fs::Permissions::from_mode(0o700)).unwrap();
    let profile = Profile::load(
        &f.state(),
        &[
            ("PATH".into(), bin.to_str().unwrap().into()),
            ("HOME".into(), f.dir.path().to_str().unwrap().into()),
            ("RUSTUP_HOME".into(), rustup.to_str().unwrap().into()),
        ]
        .into(),
    )
    .unwrap();
    let mut cfg = f.cfg("boot-1");
    cfg.profile = profile.name().into();
    cfg.profile_fingerprint = profile.startup_report().profile_fingerprint;
    cfg.capability_profile = Some(Arc::new(profile));
    let agent = f.start_with(cfg);
    let client = f.connect(&agent).await;
    let mut p = payload("exit 0");
    p.commands[0].env.clear();
    p.requirements =
        ExecutionRequirements::parse(Some("default".into()), &["node".into()]).unwrap();
    let a = AttemptId::generate();
    // Accepted and checked with the tool answering; the workspace is held
    // until the tool hangs and the rustup toolchains change (a drift
    // signal), so the next measurement (the supervisor spec's) probes and
    // is the one the stop meets.
    f.host.block_prepare.store(true, Ordering::SeqCst);
    submit(&client, &a, &p).await;
    let end = Instant::now() + T;
    while f.host.preparing_now.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < end, "the workspace was never prepared");
        std::thread::sleep(Duration::from_millis(5));
    }
    std::fs::write(&hang, b"").unwrap();
    drift(&rustup);
    f.host.block_prepare.store(false, Ordering::SeqCst);
    while !probing.exists() && f.rec(&a).state != AttemptState::Terminal {
        assert!(Instant::now() < end, "the preparation never measured");
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(probing.exists(), "the attempt ended before it was measured");
    let at = Instant::now();
    tokio::task::spawn_blocking(move || agent.shutdown())
        .await
        .unwrap();
    // The probe's own deadline is 2 s, the measurement's 5 s.
    let took = at.elapsed();
    assert!(
        took < Duration::from_millis(1_000),
        "the stop took {took:?}"
    );
    assert_ne!(f.rec(&a).state, AttemptState::Terminal);
    assert_eq!(events(&f, &a, "agent_prepare_failed"), 0);
}

/// A new attempt whose acceptance measures the profile again (it drifted)
/// does so outside the acceptance lock: a resend of an accepted attempt is
/// answered while the probe hangs, and the new one is still decided by the
/// check under the lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resend_does_not_wait_for_the_measurement_of_another_submit() {
    use belt::toolchain::{capability::ExecutionRequirements, profile::Profile};
    let f = fx();
    let bin = f.path("bin");
    std::fs::create_dir(&bin).unwrap();
    let (hang, probing) = (f.path("hang"), f.path("probing"));
    let rustup = f.path("rustup");
    std::fs::create_dir_all(rustup.join("toolchains")).unwrap();
    let node = bin.join("node");
    std::fs::write(
        &node,
        format!(
            "#!/bin/sh\nif [ -f {hang:?} ]; then : > {probing:?}; exec /bin/sleep 30; fi\necho v22.0.0\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&node, std::fs::Permissions::from_mode(0o700)).unwrap();
    let profile = Profile::load(
        &f.state(),
        &[
            ("PATH".into(), bin.to_str().unwrap().into()),
            ("HOME".into(), f.dir.path().to_str().unwrap().into()),
            ("RUSTUP_HOME".into(), rustup.to_str().unwrap().into()),
        ]
        .into(),
    )
    .unwrap();
    let mut cfg = f.cfg("boot-1");
    cfg.profile = profile.name().into();
    cfg.profile_fingerprint = profile.startup_report().profile_fingerprint;
    cfg.capability_profile = Some(Arc::new(profile));
    let agent = f.start_with(cfg);
    let client = f.connect(&agent).await;
    let mut p = payload("exit 0");
    p.commands[0].env.clear();
    p.requirements =
        ExecutionRequirements::parse(Some("default".into()), &["node".into()]).unwrap();
    let a = AttemptId::generate();
    assert!(!submit(&client, &a, &p).await.duplicate);
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    // The tool hangs and the rustup toolchains change: the next new
    // attempt measures again, for seconds.
    std::fs::write(&hang, b"").unwrap();
    drift(&rustup);
    let other = f.connect(&agent).await;
    let b = AttemptId::generate();
    let (pb, bb) = (p.clone(), b.clone());
    let fresh = tokio::spawn(async move { call(&other, submit_req(&bb, &pb)).await });
    let end = Instant::now() + T;
    while !probing.exists() {
        assert!(Instant::now() < end, "the new attempt never measured");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let at = Instant::now();
    assert!(submit(&client, &a, &p).await.duplicate);
    let took = at.elapsed();
    assert!(
        took < Duration::from_millis(1_000),
        "the resend took {took:?}"
    );
    assert!(
        !fresh.is_finished(),
        "the measurement ended before the resend"
    );
    // A tool that timed out keeps the version measured before: the new
    // attempt is accepted by the check under the lock, once.
    fresh.await.unwrap().unwrap();
    assert!(f.store().get(&b).unwrap().is_some());
    assert!(submit(&client, &b, &p).await.duplicate);
}

/// The coordinator asks a worker `Inspect` first on every tick, and then
/// `GetAttempt` and `RenewLease` for each of its attempts, all within one
/// budget (a quarter of the lease). While seven attempts prepare (held here
/// at the workspace) none of these answers may wait for a tool probe: a
/// probe of every tool on a machine busy preparing took that whole budget,
/// the renewals were never sent, and every attempt lost its lease. The
/// tool hangs from the moment the attempts are held; a request that probed
/// it would leave `probing` behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inspect_and_renewals_answer_without_a_probe_while_seven_attempts_prepare() {
    use belt::toolchain::{capability::ExecutionRequirements, profile::Profile};
    const N: usize = 7;
    let f = fx();
    let bin = f.path("bin");
    std::fs::create_dir(&bin).unwrap();
    let (hang, probing) = (f.path("hang"), f.path("probing"));
    let node = bin.join("node");
    std::fs::write(
        &node,
        format!(
            "#!/bin/sh\nif [ -f {hang:?} ]; then : > {probing:?}; exec /bin/sleep 30; fi\necho v22.0.0\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&node, std::fs::Permissions::from_mode(0o700)).unwrap();
    let profile = Profile::load(
        &f.state(),
        &[
            ("PATH".into(), bin.to_str().unwrap().into()),
            ("HOME".into(), f.dir.path().to_str().unwrap().into()),
        ]
        .into(),
    )
    .unwrap();
    let mut cfg = f.cfg("boot-1");
    cfg.profile = profile.name().into();
    cfg.profile_fingerprint = profile.startup_report().profile_fingerprint;
    cfg.capability_profile = Some(Arc::new(profile));
    cfg.max_active_task = N as u32;
    cfg.prefetch_per_worker = 0;
    cfg.max_concurrent_prepares = N as u32;
    let agent = f.start_with(cfg);
    let client = f.connect(&agent).await;
    let mut p = payload("exit 0");
    p.commands[0].env.clear();
    p.requirements =
        ExecutionRequirements::parse(Some("default".into()), &["node".into()]).unwrap();
    f.host.block_prepare.store(true, Ordering::SeqCst);
    let attempts: Vec<AttemptId> = (0..N).map(|_| AttemptId::generate()).collect();
    for a in &attempts {
        let mut p = p.clone();
        p.task_id = TaskId::generate();
        submit(&client, a, &p).await;
    }
    let end = Instant::now() + T;
    while f.host.preparing_now.load(Ordering::SeqCst) < N {
        assert!(
            Instant::now() < end,
            "the attempts were never all preparing"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    std::fs::write(&hang, b"").unwrap();
    // What the coordinator's tick asks, within its budget.
    let budget = Duration::from_millis(p.lease_ms / 4);
    let inspect = client
        .call(
            Request::Inspect(InspectRequest {
                preparation_observations: None,
                schema_version: SchemaVersion::CURRENT,
                request_id: RequestId::generate(),
            }),
            budget,
        )
        .await
        .expect("inspect answered within the budget");
    let Response::Inspect(inspect) = inspect else {
        panic!("{inspect:?}")
    };
    let report = inspect.capabilities.expect("the measured profile is sent");
    assert!(matches!(
        &report.tools["node"],
        belt::toolchain::capability::ToolObservation::Available { version, .. } if version == "v22.0.0"
    ));
    for a in &attempts {
        let status = client
            .call(
                Request::GetAttempt(GetAttemptRequest {
                    schema_version: SchemaVersion::CURRENT,
                    request_id: RequestId::generate(),
                    attempt_id: a.clone(),
                }),
                budget,
            )
            .await
            .expect("the status answered within the budget");
        let Response::GetAttempt(status) = status else {
            panic!("{status:?}")
        };
        assert_eq!(status.state, AttemptState::Preparing);
        let renewed = client
            .call(renew_req(a, 1, p.lease_ms), budget)
            .await
            .expect("the renewal answered within the budget");
        let Response::RenewLease(renewed) = renewed else {
            panic!("{renewed:?}")
        };
        assert!(renewed.extended, "the lease of {a} was not extended");
    }
    assert!(
        !probing.exists(),
        "a request probed a tool while the attempts prepared"
    );
    std::fs::remove_file(&hang).unwrap();
    f.host.block_prepare.store(false, Ordering::SeqCst);
    for a in &attempts {
        assert_eq!(f.wait_terminal(a), Outcome::Succeeded);
    }
}

/// Change the rustup toolchains directory (a drift signal) without
/// changing what is in it.
fn drift(rustup: &std::path::Path) {
    let entry = rustup.join("toolchains").join("drift");
    std::fs::create_dir(&entry).unwrap();
    std::fs::remove_dir(&entry).unwrap();
}

#[tokio::test]
async fn capabilities_keep_optional_probe_unknown_but_required_tools_fail_closed() {
    use belt::toolchain::{capability::ExecutionRequirements, profile::Profile};
    for required_profile_tool in [false, true] {
        let f = fx();
        let bin = f.path("bin");
        std::fs::create_dir(&bin).unwrap();
        let marker = f.path("probe-fails");
        // HOME, which a profile from profiles.toml keeps too, places the
        // rustup toolchains.
        let home = f.path("home");
        let rustup = home.join(".rustup");
        std::fs::create_dir_all(rustup.join("toolchains")).unwrap();
        let node = bin.join("node");
        std::fs::write(
            &node,
            format!("#!/bin/sh\nif [ -f {marker:?} ]; then exit 1; fi\necho v22.0.0\n"),
        )
        .unwrap();
        std::fs::set_permissions(&node, std::fs::Permissions::from_mode(0o700)).unwrap();
        if required_profile_tool {
            let path = f.state().join("profiles.toml");
            std::fs::create_dir_all(f.state()).unwrap();
            std::fs::write(&path, format!("schema_version=1\nactive='test'\n[profiles.test]\npath=[{bin:?}]\nshell='/bin/sh'\ncache_namespace='test'\nrequired_tools=['node']\n")).unwrap();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let profile = Profile::load(
            &f.state(),
            &[
                ("PATH".into(), bin.to_str().unwrap().into()),
                ("HOME".into(), home.to_str().unwrap().into()),
            ]
            .into(),
        )
        .unwrap();
        let mut cfg = f.cfg("boot-1");
        cfg.profile = profile.name().into();
        cfg.profile_fingerprint = profile.startup_report().profile_fingerprint;
        cfg.capability_profile = Some(Arc::new(profile));
        let agent = f.start_with(cfg);
        let client = f.connect(&agent).await;
        std::fs::write(&marker, "fail").unwrap();
        // Acceptance answers from the measured profile; a drift signal
        // makes it measure again and see the failing tool.
        drift(&rustup);
        let mut p = payload("exit 0");
        p.commands[0].env.clear();
        let a = AttemptId::generate();
        if required_profile_tool {
            let error = call(&client, submit_req(&a, &p)).await.unwrap_err();
            assert_eq!(
                error.blocked_reason,
                Some(belt::error::BlockedReason::EnvironmentMismatch)
            );
            assert!(f.store().get(&a).unwrap().is_none());
        } else {
            submit(&client, &a, &p).await;
            assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
            p.requirements = ExecutionRequirements::parse(None, &["node".into()]).unwrap();
            let b = AttemptId::generate();
            let error = call(&client, submit_req(&b, &p)).await.unwrap_err();
            assert_eq!(
                error.blocked_reason,
                Some(belt::error::BlockedReason::EnvironmentMismatch)
            );
            assert!(f.store().get(&b).unwrap().is_none());
        }
    }
}

#[tokio::test]
async fn capability_negotiation_is_required_even_if_worker_has_the_profile() {
    use belt::toolchain::{
        capability::{ExecutionRequirements, FEATURE},
        profile::Profile,
    };
    let f = fx();
    let profile = Profile::load(
        &f.state(),
        &[("PATH".into(), f.dir.path().to_str().unwrap().into())].into(),
    )
    .unwrap();
    let mut cfg = f.cfg("boot-1");
    cfg.profile_fingerprint = profile.startup_report().profile_fingerprint;
    cfg.capability_profile = Some(Arc::new(profile));
    let agent = f.start_with(cfg);
    let (a, b) = duplex_pair(64 * 1024);
    tokio::spawn(serve_connection(
        agent,
        b,
        f.cluster.clone(),
        Arc::new(Semaphore::new(4)),
    ));
    let mut config = client_cfg(&f.cluster);
    config.features.retain(|v| v != FEATURE);
    let connection = connect(a, config).await.unwrap();
    assert!(connection.worker.capabilities.is_none());
    let inspect = connection
        .client
        .call(
            Request::Inspect(InspectRequest {
                preparation_observations: None,
                schema_version: SchemaVersion::CURRENT,
                request_id: RequestId::generate(),
            }),
            T,
        )
        .await
        .unwrap();
    let Response::Inspect(inspect) = inspect else {
        panic!()
    };
    assert!(inspect.capabilities.is_none());
    let mut p = payload("exit 0");
    p.commands[0].env.clear();
    p.requirements = ExecutionRequirements::parse(Some("default".into()), &[]).unwrap();
    let attempt = AttemptId::generate();
    let error = call(&connection.client, submit_req(&attempt, &p))
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::ProtocolIncompatible);
    assert!(f.store().get(&attempt).unwrap().is_none());
}

#[tokio::test]
async fn frozen_toolchain_submit_and_readonly_proposal_require_negotiated_feature() {
    use belt::toolchain::{
        contract::{FrozenBundle, FEATURE},
        versions::*,
    };
    let f = fx();
    let agent = f.start("boot-1");
    let (a, b) = duplex_pair(64 * 1024);
    let server = tokio::spawn(serve_connection(
        agent.clone(),
        b,
        f.cluster.clone(),
        Arc::new(Semaphore::new(4)),
    ));
    let mut config = client_cfg(&f.cluster);
    config.features.retain(|feature| feature != FEATURE);
    let client = connect(a, config).await.unwrap().client;
    let mut p = payload("exit 0");
    let scope = Scope::project("");
    let bundle = FrozenBundle::seal_exact(
        FrozenToolchains::freeze(
            p.manifest_digest.clone(),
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
    .unwrap();
    p.toolchains = Some(Box::new(bundle.clone()));
    let attempt = AttemptId::generate();
    let rejected = call(&client, submit_req(&attempt, &p)).await.unwrap_err();
    assert_eq!(rejected.code, ErrorCode::ProtocolIncompatible);
    assert!(f.store().get(&attempt).unwrap().is_none());
    let rejected = call(
        &client,
        Request::ResolveToolchains(ResolveToolchainsRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            bundle,
            requirements: Default::default(),
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(rejected.code, ErrorCode::ProtocolIncompatible);
    assert!(f.store().list_nonterminal().unwrap().is_empty());
    server.abort();
    let _ = server.await;
    agent.shutdown();
}

#[tokio::test]
async fn preparation_observations_are_optional_negotiated_and_never_break_inspect() {
    use belt::setup::observation_transport::*;
    let f = fx();
    let agent = f.start("boot-1");
    for negotiated in [false, true] {
        let (a, b) = duplex_pair(64 * 1024);
        tokio::spawn(serve_connection(
            agent.clone(),
            b,
            f.cluster.clone(),
            Arc::new(Semaphore::new(4)),
        ));
        let mut config = client_cfg(&f.cluster);
        if !negotiated {
            config.features.retain(|v| v != FEATURE);
        }
        let connection = connect(a, config).await.unwrap();
        assert_eq!(
            connection.negotiated.features.iter().any(|v| v == FEATURE),
            negotiated
        );
        for requested in [false, true] {
            let before = f.host.count("observation_page");
            let Response::Inspect(inspect) = connection
                .client
                .call(
                    Request::Inspect(InspectRequest {
                        schema_version: SchemaVersion::CURRENT,
                        request_id: RequestId::generate(),
                        preparation_observations: requested.then(ObservationPageRequest::default),
                    }),
                    T,
                )
                .await
                .unwrap()
            else {
                panic!()
            };
            assert_eq!(inspect.worker_id, f.cfg("boot-1").worker_id);
            if negotiated && requested {
                assert_eq!(
                    inspect.preparation_observations,
                    Some(ObservationPage::Unavailable {
                        reason: UnavailableReason::OwnerChanged
                    })
                );
                assert_eq!(f.host.count("observation_page"), before + 1);
            } else {
                assert!(inspect.preparation_observations.is_none());
                assert_eq!(f.host.count("observation_page"), before);
                assert!(serde_json::to_value(inspect)
                    .unwrap()
                    .get("preparation_observations")
                    .is_none());
            }
        }
    }
}

#[tokio::test]
async fn preparation_probe_is_negotiated_readonly_and_profile_bound() {
    use belt::setup::preparation_probe::{PreparationProbe, ProbeUnknown};
    let f = fx();
    let cfg = f.cfg("boot-probe");
    let fingerprint = cfg.profile_fingerprint.clone();
    let agent = f.start_with(cfg);
    for negotiated in [false, true] {
        let (a, b) = duplex_pair(64 * 1024);
        let server = tokio::spawn(serve_connection(
            agent.clone(),
            b,
            f.cluster.clone(),
            Arc::new(Semaphore::new(4)),
        ));
        let mut config = client_cfg(&f.cluster);
        if !negotiated {
            config.features.retain(|v| v != PREPARATION_PROBE_FEATURE);
        }
        let connection = connect(a, config).await.unwrap();
        let calls = f.host.calls();
        let ledger_epoch = f.store().max_coordinator_epoch().unwrap();
        let launches = f.store().count_launches().unwrap();
        let epoch = agent.agent_epoch();
        for (stale, oversized) in [(false, false), (true, false), (false, true)] {
            let setup = oversized.then(|| SetupSpec {
                steps: vec![
                    SetupStep {
                        id: "private-id".into(),
                        dir: String::new(),
                        run: "private command must never run".into(),
                        shell: None,
                        env: BTreeMap::new(),
                        unresolved_env: vec![]
                    };
                    65
                ],
                toolchain: vec![],
                scope: ReuseScope::Persistent,
                freshness_secs: None,
                secrets: vec![],
                no_cache: false,
                step_timeout_ms: None,
            });
            let request = Request::PreparationProbe(PreparationProbeRequest {
                schema_version: SchemaVersion::CURRENT,
                request_id: RequestId::generate(),
                expected_profile_fingerprint: if stale {
                    Digest::of_bytes(b"stale")
                } else {
                    fingerprint.clone()
                },
                manifest_digest: Digest::of_bytes(b"manifest"),
                source_id: SourceId::generate(),
                run_id: RunId::generate(),
                setup,
                frozen: None,
                in_place: true,
            });
            let answer = call(&connection.client, request).await;
            if !negotiated {
                assert_eq!(answer.unwrap_err().code, ErrorCode::ProtocolIncompatible);
            } else {
                let Response::PreparationProbe(answer) = answer.unwrap() else {
                    panic!()
                };
                assert_eq!(answer.worker_id, f.cfg("boot-probe").worker_id);
                assert_eq!(answer.worker_boot_id, f.cfg("boot-probe").boot_id);
                assert_eq!(answer.agent_epoch, epoch);
                assert_eq!(
                    answer.probe,
                    PreparationProbe::Unknown(if stale {
                        ProbeUnknown::InvalidBinding
                    } else if oversized {
                        ProbeUnknown::BudgetExceeded
                    } else {
                        ProbeUnknown::MissingContext
                    })
                );
            }
            assert!(f.store().list_nonterminal().unwrap().is_empty());
            assert_eq!(f.store().max_coordinator_epoch().unwrap(), ledger_epoch);
            assert_eq!(f.store().count_launches().unwrap(), launches);
            assert_eq!(f.host.calls(), calls);
        }
        server.abort();
        let _ = server.await;
    }
    agent.shutdown();
}

async fn inspect_draining(c: &Client) -> bool {
    let Response::Inspect(i) = call(
        c,
        Request::Inspect(InspectRequest {
            preparation_observations: None,
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
        }),
    )
    .await
    .unwrap() else {
        panic!()
    };
    i.draining
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operator_drain_is_reported_and_a_cancel_request_stops_the_live_attempt() {
    use belt::worker::control::{self, Control};
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    assert!(!inspect_draining(&c).await);

    // Drain reports at once and leaves accepted work alone.
    let (script, _marker, pidfile) = stay(&f);
    let a = AttemptId::generate();
    submit(&c, &a, &payload(&script)).await;
    wait_for("the command", || read_pid(&pidfile).is_some());
    // The pid file appears before the attempt leaves Starting.
    wait_for("the running state", || {
        f.rec(&a).state == AttemptState::Active
    });
    control::write(&f.state(), Control::draining()).unwrap();
    assert!(inspect_draining(&c).await);
    agent.tick();
    assert_eq!(f.rec(&a).state, AttemptState::Active);
    control::write(&f.state(), Control::default()).unwrap();
    assert!(!inspect_draining(&c).await);

    // An unreadable marker drains but never cancels.
    std::fs::write(control::path(&f.state()), b"{").unwrap();
    std::fs::set_permissions(
        control::path(&f.state()),
        std::fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    assert!(inspect_draining(&c).await);
    agent.tick();
    assert_eq!(f.rec(&a).state, AttemptState::Active);

    // An explicit cancel request cancels what is live, through the supervisor.
    control::write(&f.state(), Control::cancelling()).unwrap();
    agent.tick();
    assert_eq!(f.wait_terminal(&a), Outcome::Cancelled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_draining_worker_refuses_a_new_attempt_but_answers_a_resend() {
    use belt::worker::control::{self, Control};
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    let (script, _marker, pidfile) = stay(&f);
    let first = AttemptId::generate();
    let first_payload = payload(&script);
    submit(&c, &first, &first_payload).await;
    wait_for("the command", || read_pid(&pidfile).is_some());

    control::write(&f.state(), Control::draining()).unwrap();
    // A new attempt is refused as overload (the coordinator places it again
    // elsewhere) and nothing is stored for it.
    let late = AttemptId::generate();
    let refused = call(&c, submit_req(&late, &payload("exit 0")))
        .await
        .unwrap_err();
    assert_eq!(refused.code, ErrorCode::Overloaded);
    assert!(refused.message.contains("draining"));
    // A resend of the accepted attempt is still answered with what is there.
    submit(&c, &first, &first_payload).await;

    // After resume the same request is accepted.
    control::write(&f.state(), Control::default()).unwrap();
    submit(&c, &late, &payload("exit 0")).await;
    agent.shutdown();
}

fn ci_payload() -> AttemptPayload {
    let mut p = payload("true");
    p.commands.clear();
    p.ci_task = Some(belt::wire::CiTask {
        verify_shard_version: false,
        artifact_workflow: None,
        dispatch: None,
        plan_digest: Digest::of_bytes(b"a plan this worker was never sent"),
        task_id: "ci.yml/build".into(),
        inputs: serde_json::json!({ "needs": {} }),
    });
    p
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ci_task_without_its_plan_fails_and_is_never_settled_as_a_prepared_setup() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect_ci(&agent).await;
    let a = AttemptId::generate();
    // No command: without the CI task this would be refused, and with every
    // command pruned it would be a success without a command.
    submit(&c, &a, &ci_payload()).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Failed);
    assert_eq!(events(&f, &a, "agent_prepare_failed"), 1);
    assert_eq!(events(&f, &a, "prepared_only"), 0);
    assert_eq!(events(&f, &a, "agent_setup_satisfied"), 0);
    assert!(f.store().launches(&a).unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ci_task_that_cannot_be_run_yet_is_refused_before_it_is_stored() {
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect_ci(&agent).await;
    let a = AttemptId::generate();
    let refused = |change: fn(&mut AttemptPayload)| {
        let mut p = ci_payload();
        change(&mut p);
        p
    };
    for p in [
        // commands beside the plan
        refused(|p| p.commands = payload("true").commands),
        // secret files would be placed into the workspace the core verifies
        refused(|p| p.has_secret_bundle = true),
        refused(|p| p.in_place = true),
        refused(|p| p.ci_task.as_mut().unwrap().task_id.clear()),
        refused(|p| p.ci_task.as_mut().unwrap().inputs = serde_json::json!([])),
        // the name the result of the task is kept under
        refused(|p| {
            p.artifacts = vec![decl(
                "belt-ci-task-result.json",
                "out.txt",
                MissingPolicy::Optional,
            )]
        }),
        refused(|p| {
            p.artifacts = vec![decl(
                "belt-ci-task-result.json/part",
                "out.txt",
                MissingPolicy::Optional,
            )]
        }),
    ] {
        let e = call(&c, submit_req(&a, &p)).await.unwrap_err();
        assert_eq!(e.code, ErrorCode::InvalidInput, "{}", e.message);
    }
    assert!(f.store().get(&a).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ci_task_that_was_not_negotiated_is_refused_and_this_build_offers_it() {
    let f = fx();
    let agent = f.start("boot-a");
    // A coordinator of a build before the feature: it does not offer it.
    let (near, far) = duplex_pair(64 * 1024);
    let permits = Arc::new(Semaphore::new(64));
    tokio::spawn(serve_connection(
        agent.clone(),
        far,
        f.cluster.clone(),
        permits,
    ));
    let mut cfg = client_cfg(&f.cluster);
    cfg.features.retain(|v| v != CI_TASK_FEATURE);
    let c = connect(near, cfg).await.unwrap().client;
    let a = AttemptId::generate();
    let e = call(&c, submit_req(&a, &ci_payload())).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::ProtocolIncompatible, "{}", e.message);
    assert!(e.message.contains("not negotiated"), "{}", e.message);
    assert!(f.store().get(&a).unwrap().is_none());
    assert!(belt::protocol::hello::SUPPORTED_FEATURES.contains(&CI_TASK_FEATURE));
    // An attempt of commands is taken on the same connection.
    submit(&c, &a, &payload("exit 0")).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
}

/// The frozen plan reaches the worker as a blob of its own kind, 64 KiB (here
/// fewer) at a time, on the connection a coordinator of this build makes:
/// the task runs from the bytes that arrived, and bytes that do not hash to
/// the digest are not kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_frozen_plan_is_delivered_as_a_blob_and_the_task_runs_from_it() {
    use belt::protocol::transfer::put_blob_reader_as;
    use belt::worker::ci_task::{plan_path, plans_dir};
    let ci = ci_fx(CI_WORKFLOW);
    let state = ci.f.state();
    let task = ci.base.ci_task.clone().unwrap();
    let held = plan_path(&state, &task.plan_digest);
    let bytes = std::fs::read(&held).unwrap();
    // The fixture put it there; this test delivers it.
    std::fs::remove_file(&held).unwrap();
    // No extra offer: what both sides of this build negotiate.
    let c = ci.f.connect(&ci.agent).await;
    let epoch = CoordinatorEpoch(1);
    let put = |bytes: Vec<u8>, digest: Digest| {
        let (c, source) = (c.clone(), ci.base.source_id.clone());
        async move {
            let size = bytes.len() as u64;
            put_blob_reader_as(
                &c,
                epoch,
                &source,
                SourceBlobKind::Plan,
                std::io::Cursor::new(bytes),
                digest,
                size,
                0,
                97,
                Duration::from_secs(10),
            )
            .await
        }
    };
    let wrong = Digest::of_bytes(b"not these bytes");
    assert!(put(bytes.clone(), wrong.clone()).await.is_err());
    assert!(!plan_path(&state, &wrong).exists());
    assert!(!held.exists());

    let answer = put(bytes.clone(), task.plan_digest.clone()).await.unwrap();
    assert!(answer.complete);
    assert_eq!(std::fs::read(&held).unwrap(), bytes);
    let staged = std::fs::read_dir(plans_dir(&state)).unwrap().count();
    assert_eq!(staged, 1, "only the plan itself stays");

    let build = AttemptId::generate();
    submit(&c, &build, &ci.payload("build")).await;
    assert_eq!(ci.f.wait_terminal(&build), Outcome::Succeeded);
    assert_eq!(ci.steps(&build), ["step-0"]);
}

/// A blob of several 256 KiB chunks reaches a real worker over the window the
/// two sides of this build agree on: it is kept whole under its digest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_blob_is_delivered_over_the_window_to_a_real_worker() {
    use belt::protocol::transfer::put_blob_reader_as;
    use belt::worker::ci_task::plan_path;
    let ci = ci_fx(CI_WORKFLOW);
    let state = ci.f.state();
    let c = ci.f.connect(&ci.agent).await;
    assert!(c.blob_window(), "this build offers blob_window_v1");
    let bytes: Vec<u8> = (0..(9 * 256 * 1024 + 123) as u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
        .collect();
    let digest = Digest::of_bytes(&bytes);
    let answer = put_blob_reader_as(
        &c,
        CoordinatorEpoch(1),
        &ci.base.source_id,
        SourceBlobKind::Plan,
        std::io::Cursor::new(bytes.clone()),
        digest.clone(),
        bytes.len() as u64,
        0,
        belt::protocol::chunk::MAX_CHUNK_BYTES,
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    assert!(answer.complete);
    assert_eq!(std::fs::read(plan_path(&state, &digest)).unwrap(), bytes);
}

/// A real agent with the real host, the source of a run captured into its
/// store, and the frozen plan of that source kept where a delivery puts it.
struct CiFx {
    f: Fx,
    agent: Arc<Agent>,
    base: AttemptPayload,
    plan: local_ci::FrozenPlan,
}

impl CiFx {
    fn payload(&self, job: &str) -> AttemptPayload {
        let task = self
            .plan
            .tasks
            .iter()
            .find(|t| t.jobs.iter().any(|j| j == job))
            .expect("a task of the job");
        let mut p = self.base.clone();
        p.task_id = TaskId::generate();
        p.ci_task.as_mut().unwrap().task_id = task.id.clone();
        p
    }
    /// The result the attempt kept for its coordinator, when it kept one.
    fn result(&self, a: &AttemptId) -> Option<local_ci::WireTaskResult> {
        let kept = self
            .f
            .state()
            .join("attempts")
            .join(a.as_str())
            .join("artifacts")
            .join(belt::supervisor::ci_task::RESULT_ARTIFACT);
        let text = std::fs::read_to_string(kept).ok()?;
        Some(local_ci::WireTaskResult::from_json(&text).unwrap())
    }
    fn steps(&self, a: &AttemptId) -> Vec<String> {
        let launches = self.f.store().launches(a).unwrap();
        launches
            .into_iter()
            .map(|(n, _, _)| n.to_string())
            .collect()
    }
}

fn ci_fx(workflow: &str) -> CiFx {
    ci_fx_with(workflow, fx(), "/usr/bin:/bin")
}

/// [`ci_fx`] for the fixture `f`, whose measured profile has `profile_path`.
fn ci_fx_with(workflow: &str, f: Fx, profile_path: &str) -> CiFx {
    let env = real_env(&f);
    let project = f.path("project");
    std::fs::create_dir_all(project.join(".github/workflows")).unwrap();
    std::fs::write(project.join(".github/workflows/ci.yml"), workflow).unwrap();
    ci_fx_of(
        f,
        env,
        profile_path,
        belt::source::SourceRequest::Directory { dir: project },
    )
}

/// [`ci_fx_with`] for the source `request` captures, with the worker's
/// environment `env` (in which its workspaces are prepared).
fn ci_fx_of(
    f: Fx,
    env: BTreeMap<String, String>,
    profile_path: &str,
    request: belt::source::SourceRequest,
) -> CiFx {
    use belt::source::{capture_for_run, CaptureParams, SourceStore};
    use local_ci::frozen::Filters;
    let state = f.state();
    std::fs::create_dir_all(f.path("home")).unwrap();

    let run = RunId::generate();
    let store = SourceStore::open(&state).unwrap();
    let captured =
        capture_for_run(&env, &store, &run, &request, &CaptureParams::default()).unwrap();
    crate::common::publish_as_received(&store, &captured.manifest.ci_source_id);
    let manifest = store
        .manifest(&captured.manifest.ci_source_id)
        .unwrap()
        .unwrap();
    let options = local_ci::PinnedPlanOptions {
        workflow_dirs_override: None,
        filters: Filters {
            all: true,
            include_disabled: false,
            workflows_dirs: vec![],
            workflows: vec![],
            jobs: vec![],
        },
        disabled: vec![],
        base_branch: None,
        changed_files: None,
    };
    let plan = belt::ci::execute::freeze_plan(&store, &manifest, &options).unwrap();
    // Where the delivery of the plan (the next step of S16) will put it.
    let bytes = serde_json::to_vec(&plan).unwrap();
    let plan_digest = belt::worker::ci_task::store_plan(&state, &bytes).unwrap();

    let machine = belt::worker::machine::Machine::open(
        &state,
        env,
        state.join("cluster.key"),
        crate::common::belt_tool_bin().to_path_buf(),
    )
    .unwrap();
    // A measured environment of the fixture's own: the core and the steps
    // get its HOME, never the HOME of whoever runs the tests.
    let profile = belt::toolchain::profile::Profile::load(
        &state,
        &[
            ("PATH".into(), profile_path.into()),
            ("HOME".into(), f.path("home").to_str().unwrap().into()),
        ]
        .into(),
    )
    .unwrap();
    let mut cfg = f.cfg("boot-a");
    cfg.profile = profile.name().into();
    cfg.profile_fingerprint = profile.startup_report().profile_fingerprint;
    cfg.capability_profile = Some(Arc::new(profile));
    let agent = Agent::start(cfg, Arc::new(RealButCore(machine))).unwrap();
    f.agents.lock().unwrap().push(agent.clone());

    let mut base = payload("true");
    base.commands.clear();
    base.run_id = run;
    base.source_id = captured.manifest.source_id.clone();
    let digest = &captured.manifest.manifest_digest;
    base.manifest_digest = Digest::parse(digest)
        .or_else(|_| Digest::parse(&format!("sha256:{digest}")))
        .unwrap();
    base.ci_task = Some(CiTask {
        verify_shard_version: false,
        artifact_workflow: None,
        dispatch: None,
        plan_digest,
        task_id: String::new(),
        inputs: serde_json::to_value(local_ci::TaskInputs::default()).unwrap(),
    });
    CiFx {
        f,
        agent,
        base,
        plan,
    }
}

const CI_WORKFLOW: &str = "on: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    outputs:\n      version: ${{ steps.v.outputs.version }}\n    steps:\n      - id: v\n        run: echo \"version=1.2.3\" >> \"$GITHUB_OUTPUT\"\n  test:\n    needs: build\n    runs-on: ubuntu-latest\n    steps:\n      - run: test \"${{ needs.build.outputs.version }}\" = 1.2.3 && echo checked\n";

/// From the acceptance by a real agent to the supervisor binary and back:
/// a task of a frozen plan runs in the workspace the host makes of the
/// captured source, and the task that needs it runs from its result.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ci_task_runs_under_the_agent_and_its_supervisor_and_hands_its_result_to_the_next() {
    use local_ci::JobStatus;
    let ci = ci_fx(CI_WORKFLOW);
    let c = ci.f.connect_ci(&ci.agent).await;

    let build = AttemptId::generate();
    submit(&c, &build, &ci.payload("build")).await;
    assert_eq!(ci.f.wait_terminal(&build), Outcome::Succeeded);
    assert_eq!(ci.steps(&build), ["step-0"], "one node per step that ran");
    assert_eq!(events(&ci.f, &build, "prepared_only"), 0);
    let built = ci
        .result(&build)
        .expect("the result is kept as an artifact");
    assert_eq!(built.outcomes.len(), 1);
    assert_eq!(built.outcomes[0].job, "build");
    assert_eq!(built.outcomes[0].status, JobStatus::Success);
    assert_eq!(built.outcomes[0].outputs["version"], "1.2.3");

    // The next task, as its coordinator will send it: the outcomes of the
    // jobs it needs are its inputs.
    let mut next = ci.payload("test");
    let inputs = local_ci::TaskInputs::new(&built.outcomes, &built.outcomes, false);
    next.ci_task.as_mut().unwrap().inputs = serde_json::to_value(inputs).unwrap();
    let test = AttemptId::generate();
    submit(&c, &test, &next).await;
    assert_eq!(ci.f.wait_terminal(&test), Outcome::Succeeded);
    assert_eq!(ci.steps(&test), ["step-0"]);
    assert_eq!(
        ci.result(&test).unwrap().outcomes[0].status,
        JobStatus::Success
    );

    // Without the output of the job it needs, the same task fails: the
    // result above was what made it pass.
    let alone = AttemptId::generate();
    submit(&c, &alone, &ci.payload("test")).await;
    assert_eq!(ci.f.wait_terminal(&alone), Outcome::Failed);
}

/// A job that runs `npm ci` itself, between a step before it and a step
/// that reads what it installed.
const NPM_CI_WORKFLOW: &str = "on: push\njobs:\n  test:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo start\n      - run: npm ci\n      - run: test -f node_modules/fx/args\n";

/// The usual shape: the install is the job's first step (after checkout),
/// which the run's setup runs.
const NPM_CI_FIRST_WORKFLOW: &str = "on: push\njobs:\n  test:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/checkout@v4\n      - run: npm ci\n      - run: test -f node_modules/fx/args\n";

/// A CI task of a Git source with an npm project, whose job runs `npm ci`
/// itself: the workspace preparation leaves the npm preset out (with or
/// without a `.fast-worktree.toml` naming it), so no `node_modules` is there
/// before the step, and the `node_modules` cache of local-ci saves what the
/// first attempt installs and gives it to the second without running
/// `npm ci` (spec 22.1), whether the install is a step of the job or the
/// first one, which the setup runs. Before, the preset installed
/// `node_modules`, the cache stood aside, and every attempt ran `npm ci`
/// again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ci_task_that_runs_npm_ci_gets_node_modules_from_the_cache_not_the_preset() {
    let clone = "[[clone]]\npreset = \"npm\"\ndir = \".\"\n";
    for (workflow, config) in [
        (NPM_CI_WORKFLOW, Some(clone)),
        (NPM_CI_WORKFLOW, None),
        (NPM_CI_FIRST_WORKFLOW, None),
    ] {
        npm_ci_runs_once_through_the_cache(workflow, config).await;
    }
}

/// A source whose `.fast-worktree.toml` has a `[[post_add]]` hook keeps the
/// npm preset (the hook may use what it installs), so the `node_modules` the
/// preparation installed is there when the job's `npm ci` runs. The first
/// attempt installs over it and the cache saves what it made; the second
/// puts the entry in place of the prepared one, and `npm ci` does not run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ci_task_with_a_post_add_hook_gets_node_modules_from_the_cache_over_the_preset() {
    let hook = "[[post_add]]\nrun = \"true\"\n";
    let clone_and_hook =
        "[[clone]]\npreset = \"npm\"\ndir = \".\"\n\n[[post_add]]\nrun = \"true\"\n";
    for (workflow, config) in [
        (NPM_CI_WORKFLOW, hook),
        (NPM_CI_FIRST_WORKFLOW, hook),
        (NPM_CI_WORKFLOW, clone_and_hook),
    ] {
        npm_ci_runs_once_through_the_cache(workflow, Some(config)).await;
    }
}

async fn npm_ci_runs_once_through_the_cache(workflow: &str, config: Option<&str>) {
    let f = fx();
    // A node and an npm that the preparation and the steps both find: `npm
    // ci` records whether node_modules was there before it, and whether a
    // step (`LOCAL_CI`) or the preparation ran it, then installs.
    let bin = f.path("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let installs = f.path("installs.log");
    crate::common::write_executable(
        &bin.join("node"),
        "#!/bin/sh\ncase \"$1\" in\n  -p|-v|--version) echo v22.1.0 ;;\nesac\nexit 0\n",
    );
    crate::common::write_executable(
        &bin.join("npm"),
        &format!(
            "#!/bin/sh\ncase \"$1\" in\n  -v|--version) echo 10.8.0 ;;\n  ci) if [ -e node_modules ]; then pre=yes; else pre=no; fi; echo \"ci node_modules=$pre step=${{LOCAL_CI:-0}}\" >> '{}'; rm -rf node_modules; mkdir -p node_modules/fx && echo \"$*\" > node_modules/fx/args ;;\n  install) mkdir -p node_modules ;;\nesac\nexit 0\n",
            installs.display()
        ),
    );
    let path = format!("{}:/usr/bin:/bin", bin.display());
    let mut env = real_env(&f);
    env.insert("PATH".into(), path.clone());

    let repo = f.path("repo");
    std::fs::create_dir_all(repo.join(".github/workflows")).unwrap();
    std::fs::write(repo.join(".github/workflows/ci.yml"), workflow).unwrap();
    std::fs::write(repo.join(".gitignore"), "node_modules\n").unwrap();
    std::fs::write(
        repo.join("package.json"),
        "{\"name\": \"fx\", \"version\": \"1.0.0\"}\n",
    )
    .unwrap();
    // A lock file with a package: fast-worktree installs nothing for one
    // without any, and the preset would then hide what this test is for.
    std::fs::write(
        repo.join("package-lock.json"),
        "{\"name\": \"fx\", \"version\": \"1.0.0\", \"lockfileVersion\": 3, \"requires\": true, \"packages\": {\"\": {\"name\": \"fx\", \"version\": \"1.0.0\"}, \"node_modules/fx\": {\"version\": \"1.0.0\"}}}\n",
    )
    .unwrap();
    if let Some(config) = config {
        std::fs::write(repo.join(".fast-worktree.toml"), config).unwrap();
    }
    let git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(["-c", "user.email=t@example.com", "-c", "user.name=t"])
            .args(["-c", "commit.gpgsign=false"])
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(&env)
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}: {out:?}");
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["add", "."]);
    git(&["commit", "-qm", "base"]);

    let ci = ci_fx_of(
        f,
        env.clone(),
        &path,
        belt::source::SourceRequest::Worktree { dir: repo.clone() },
    );
    // The task's requirements as the parent makes them: from what the
    // captured source prepares and what the task's own job runs.
    let state = ci.f.state();
    let store = belt::source::SourceStore::open(&state).unwrap();
    let source = belt::source::classify::ci_id_of(&ci.base.source_id).unwrap();
    let manifest = store.manifest(&source).unwrap().unwrap();
    let prepare =
        belt::toolchain::snapshot::read_captured_prepare_tools(&store, &manifest).unwrap();
    // The commit in the worker's clone of the repository, as the transfer
    // of the source puts it there.
    let workspaces = belt::workspace::Workspaces::new(
        state.clone(),
        env.clone(),
        Arc::new(belt::workspace::CliFastWorktree::new(
            env.clone(),
            crate::common::belt_tool_bin(),
        )),
    );
    let clone = workspaces
        .ensure_clone(manifest.repository_id.as_deref().unwrap(), None)
        .unwrap();
    let bundle = store
        .export_bundle(&local_ci::ExecContext::new(env.clone()), &manifest, &[])
        .unwrap();
    clone
        .receive_bundle(&bundle, &manifest, &store.dirty_below(&manifest).unwrap())
        .unwrap();
    let task = ci.plan.tasks.iter().find(|t| t.jobs == ["test"]).unwrap();
    let prepared =
        belt::ci::setup_tools::task_preparation(&prepare, &ci.plan, task, &Default::default());
    // a hook keeps the preset, and the job's install finds its node_modules
    let hook = config.is_some_and(|c| c.contains("[[post_add]]"));
    let skip: &[&str] = if hook { &[] } else { &["npm"] };
    assert_eq!(prepared.skip, skip, "{workflow:?} {config:?}: {prepared:?}");
    let ran = if hook {
        "ci node_modules=yes\n"
    } else {
        "ci node_modules=no\n"
    };
    let payload = || {
        let mut p = ci.payload("test");
        p.requirements.requires.extend(
            prepared
                .skip
                .iter()
                .cloned()
                .map(belt::toolchain::capability::Requirement::SkipPreset),
        );
        p
    };
    let c = ci.f.connect_ci(&ci.agent).await;
    // the installs the steps ran (not the preparation's)
    let log = || {
        std::fs::read_to_string(&installs)
            .unwrap_or_default()
            .lines()
            .filter_map(|l| l.strip_suffix(" step=1"))
            .map(|l| format!("{l}\n"))
            .collect::<String>()
    };
    // What an attempt that did not succeed left: its record and the small
    // files of its directory.
    let why = |a: &AttemptId| {
        let dir = state.join("attempts").join(a.as_str());
        let mut out = format!("{:?}\n", ci.f.rec(a));
        for e in walk(&dir) {
            if let Ok(text) = std::fs::read_to_string(&e) {
                if text.len() < 8192 {
                    out.push_str(&format!("--- {}\n{text}\n", e.display()));
                }
            }
        }
        out
    };

    let first = AttemptId::generate();
    submit(&c, &first, &payload()).await;
    assert_eq!(
        ci.f.wait_terminal(&first),
        Outcome::Succeeded,
        "{workflow:?} {config:?}: {}",
        why(&first)
    );
    assert_eq!(
        log(),
        ran,
        "{workflow:?} {config:?}: the step installs (over the preparation's node_modules with a hook)"
    );

    let second = AttemptId::generate();
    submit(&c, &second, &payload()).await;
    assert_eq!(
        ci.f.wait_terminal(&second),
        Outcome::Succeeded,
        "{workflow:?} {config:?}"
    );
    assert_eq!(
        log(),
        ran,
        "{workflow:?} {config:?}: the cache gave the second attempt its node_modules"
    );
    assert_eq!(
        ci.result(&second).unwrap().outcomes[0].status,
        local_ci::JobStatus::Success
    );
}

const SETUP_WORKFLOW: &str ="on: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/setup-node@v4\n        with:\n          node-version: 20.0.0\n      - run: echo built\n  plain:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo plain\n";

/// The worker reads again what the task's own job declares (the workflow and
/// the job come from the delivered plan) and refuses a bundle the parent
/// froze from anything else: another scope, another version, or the
/// requirement of a job the task does not run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ci_task_whose_bundle_is_not_what_its_own_job_declares_is_refused() {
    use belt::toolchain::{contract::FrozenBundle, versions::*};
    let ci = ci_fx(SETUP_WORKFLOW);
    let file = ".github/workflows/ci.yml";
    let job = |id: &str| Scope {
        project: "".into(),
        workflow: Some(file.into()),
        job: Some(id.into()),
        step: None,
    };
    let bundle = |scope: &Scope, version: &str, path: &str, line: usize| {
        let frozen = FrozenToolchains::freeze(
            ci.base.manifest_digest.clone(),
            Digest::of_bytes(b"parent"),
            scope.clone(),
            &[Declaration {
                tool: ToolId::parse("node").unwrap(),
                constraint: Constraint::parse(version).unwrap(),
                scope: scope.clone(),
                location: Location {
                    path: path.into(),
                    first_line: line,
                    last_line: line,
                },
            }],
            &[],
            &BTreeMap::new(),
            MatchPolicy::Exact,
        )
        .unwrap();
        FrozenBundle::seal_exact(frozen).unwrap()
    };
    // The check the host makes before it builds the workspace of the attempt.
    let state = ci.f.state();
    let store = belt::source::SourceStore::open(&state).unwrap();
    let source = belt::source::classify::ci_id_of(&ci.base.source_id).unwrap();
    let manifest = store.manifest(&source).unwrap().unwrap();
    let why = |task: &str, bundle: FrozenBundle| {
        let mut p = ci.payload(task);
        p.toolchains = Some(Box::new(bundle));
        let checked = belt::worker::machine::check_toolchain_source(&store, &state, &manifest, &p);
        async move { checked.map_or_else(|e| e.message, |()| "accepted".to_string()) }
    };
    // Frozen as a plain command would be, although the job has a setup step.
    let text = why(
        "build",
        bundle(&Scope::project(""), "20.0.0", ".node-version", 1),
    )
    .await;
    assert!(text.contains("toolchain source scope mismatch"), "{text}");
    // The job's scope, another version than the step names.
    let text = why("build", bundle(&job("build"), "18.0.0", file, 8)).await;
    assert!(
        text.contains("toolchain source declarations mismatch"),
        "{text}"
    );
    // The requirement of `build` on a task that runs `plain`.
    let text = why("plain", bundle(&job("build"), "20.0.0", file, 8)).await;
    assert!(text.contains("toolchain source scope mismatch"), "{text}");
    // What the job declares, and what a job without a setup step declares.
    let text = why("build", bundle(&job("build"), "20.0.0", file, 8)).await;
    assert_eq!(text, "accepted");
    let mut none = bundle(&Scope::project(""), "20.0.0", ".node-version", 1);
    none.frozen.requirements.clear();
    none.frozen.selections.clear();
    none.evidence.clear();
    assert_eq!(why("plain", none.clone()).await, "accepted");
    assert!(why("build", none).await.contains("scope mismatch"));
    // Without the plan the worker cannot tell which job the task runs.
    let mut p = ci.payload("build");
    p.toolchains = Some(Box::new(bundle(&job("build"), "20.0.0", file, 8)));
    p.ci_task.as_mut().unwrap().plan_digest = Digest::of_bytes(b"never delivered");
    let refused =
        belt::worker::machine::check_toolchain_source(&store, &state, &manifest, &p).unwrap_err();
    assert_eq!(refused.code, ErrorCode::NotFound);
}

/// The supervisor of a CI task is killed while a step runs: the next one
/// recovers the attempt, stops the step, and starts nothing more of the plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ci_task_whose_supervisor_is_lost_during_a_step_is_recovered_as_interrupted() {
    let ci = ci_fx(
        &crate::fixture_process::script("on: push\njobs:\n  job:\n    runs-on: ubuntu-latest\n    steps:\n      - run: sleep 300\n      - if: always()\n        run: echo always > always.txt\n"),
    );
    let f = &ci.f;
    let c = f.connect_ci(&ci.agent).await;
    let a = AttemptId::generate();
    submit(&c, &a, &ci.payload("job")).await;
    wait_for("the step", || ci.steps(&a) == ["step-0"]);
    wait_for("the running state", || {
        f.rec(&a).state == AttemptState::Active
    });
    ci.agent.shutdown();
    f.kill_supervisors(&a);
    wait_for("the supervisor to die", || f.supervisors(&a).is_empty());
    assert_eq!(f.rec(&a).state, AttemptState::Active);

    let _agent = f.start("boot-a");
    // Recovery keeps the attempt unresolved while a process of this user
    // that leads its own session and started after the step is alive: it
    // cannot tell it from a step that escaped. Tests that run alongside leave
    // such processes (the step of a test that killed its supervisor too), and
    // each is gone once its own test has recovered or ended. So the wait is
    // bounded by the longest such test, not by one recovery, and the retries
    // of the agent back off to several seconds.
    assert_eq!(
        f.wait_terminal_within(&a, Duration::from_secs(120)),
        Outcome::Interrupted
    );
    assert_eq!(ci.steps(&a), ["step-0"], "no step is started by recovery");
    // The pipe of the step went with the recovery.
    let logs = f.state().join("attempts").join(a.as_str());
    let pipes: Vec<_> = walk(&logs)
        .into_iter()
        .filter(|p| p.extension().is_some_and(|e| e == "pipe"))
        .collect();
    assert!(pipes.is_empty(), "{pipes:?}");
}

fn walk(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        for entry in std::fs::read_dir(&d).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                todo.push(path);
            } else {
                found.push(path);
            }
        }
    }
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_gc_of_the_agent_removes_the_plans_no_unfinished_attempt_names() {
    use belt::worker::ci_task::{plan_path, store_plan};
    let f = fx();
    let state = f.state();
    let mut cfg = f.cfg("boot-a");
    // (No time to keep what nobody names: the pass below decides at once.)
    cfg.retention_ms = 0;
    let agent = f.start_with(cfg);
    let digest = store_plan(&state, b"{\"a plan\":1}").unwrap();
    assert!(plan_path(&state, &digest).exists());
    agent.gc().unwrap();
    assert!(!plan_path(&state, &digest).exists());
}

// ---------------------------------------------------------------------------
// env_sync: the warm-up of `workers sync`
// ---------------------------------------------------------------------------

/// A fixture whose worker has a registry: node 20.0.0 and 22.0.0 may be
/// installed. The managers are never run here (the host's poll is scripted).
fn warm_fx(configure: impl FnOnce(&mut AgentConfig)) -> (Fx, Arc<Agent>) {
    use belt::toolchain::profile::Profile;
    let f = fx();
    let state = f.state();
    let private = |path: &Path, mode| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    std::fs::create_dir_all(state.join("toolchains")).unwrap();
    private(&state, 0o700);
    private(&state.join("toolchains"), 0o700);
    let host = std::fs::canonicalize(f.dir.path())
        .unwrap()
        .join("managers");
    std::fs::create_dir(&host).unwrap();
    for name in ["manager", "node-build", "node"] {
        crate::common::write_executable(&host.join(name), "#!/bin/sh\nexit 91\n");
    }
    let profiles = format!(
        "schema_version=1\nactive='warm'\n[profiles.warm]\npath=[{:?}]\nshell='/bin/sh'\ncache_namespace='warm'\n",
        host.to_str().unwrap()
    );
    std::fs::write(state.join("profiles.toml"), profiles).unwrap();
    private(&state.join("profiles.toml"), 0o600);
    let profile = Profile::load(&state, &BTreeMap::new()).unwrap();
    let registry = format!(
        "schema_version=1\nactive_profile='warm'\nprofile_definition={:?}\n[[recipes]]\ntool='node'\nkind='Nodenv'\nmanager={:?}\ndependencies=[{:?}]\nsearch_path=[{:?}{}]\ninventory=['20.0.0','22.0.0']\n",
        profile.definition_digest().as_str(),
        host.join("manager").to_str().unwrap(),
        host.join("node-build").to_str().unwrap(),
        host.to_str().unwrap(),
        crate::common::system_search_path_toml()
    );
    std::fs::write(state.join("toolchains.toml"), registry).unwrap();
    private(&state.join("toolchains.toml"), 0o600);
    let mut cfg = f.cfg("boot-1");
    cfg.profile_fingerprint = profile.startup_report().profile_fingerprint;
    cfg.capability_profile = Some(Arc::new(profile));
    configure(&mut cfg);
    let agent = f.start_with(cfg);
    (f, agent)
}

fn tool(name: &str, version: &str) -> ToolRequirement {
    ToolRequirement {
        name: name.into(),
        version: version.into(),
    }
}

fn env_sync_req(sync: &RequestId, tools: Vec<ToolRequirement>, dry_run: bool) -> Request {
    Request::EnvSync(EnvSyncRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        sync_id: sync.clone(),
        coordinator_epoch: CoordinatorEpoch(1),
        tools,
        dry_run,
    })
}

fn env_sync(
    agent: &Arc<Agent>,
    sync: &RequestId,
    tools: Vec<ToolRequirement>,
) -> Result<Vec<ToolSyncResult>, ApiError> {
    let session = Session {
        coordinator_id: CoordinatorId::nil(),
        coordinator_epoch: CoordinatorEpoch(1),
    };
    match agent.handle(session.clone(), env_sync_req(sync, tools, false))? {
        Response::EnvSync(r) => Ok(r.results),
        other => panic!("{other:?}"),
    }
}

impl DirHost {
    /// The consumers `toolchain_poll` was asked for, in order.
    fn tool_polls(&self) -> Vec<String> {
        self.calls()
            .iter()
            .filter_map(|c| c.strip_prefix("tool_poll "))
            .map(|c| c.split(' ').next().unwrap().to_string())
            .collect()
    }
    /// The tools whose remembered install failure a warm-up lifted, with
    /// what was asked next, in order.
    fn tool_retries(&self) -> Vec<String> {
        self.calls()
            .iter()
            .filter_map(|c| c.strip_prefix("tool_retry "))
            .map(Into::into)
            .collect()
    }
    fn releases(&self) -> Vec<String> {
        self.calls()
            .iter()
            .filter_map(|c| c.strip_prefix("setup_release "))
            .map(Into::into)
            .collect()
    }
}

#[tokio::test]
async fn env_sync_is_refused_on_a_connection_that_did_not_negotiate_it() {
    let (f, agent) = warm_fx(|_| {});
    *f.host.tool_poll.lock().unwrap() = Some(None);
    let sync = RequestId::generate();
    for negotiated in [false, true] {
        let (a, b) = duplex_pair(64 * 1024);
        tokio::spawn(serve_connection(
            agent.clone(),
            b,
            f.cluster.clone(),
            Arc::new(Semaphore::new(4)),
        ));
        let mut config = client_cfg(&f.cluster);
        if !negotiated {
            config.features.retain(|v| v != ENV_SYNC_FEATURE);
        }
        let connection = connect(a, config).await.unwrap();
        assert_eq!(
            connection
                .negotiated
                .features
                .iter()
                .any(|v| v == ENV_SYNC_FEATURE),
            negotiated
        );
        let answer = call(
            &connection.client,
            env_sync_req(&sync, vec![tool("node", "20.0.0")], false),
        )
        .await;
        if negotiated {
            let Response::EnvSync(r) = answer.unwrap() else {
                panic!()
            };
            assert_eq!(r.results[0].outcome, SyncOutcome::Pending);
            assert_eq!(f.host.tool_polls().len(), 1);
        } else {
            assert_eq!(answer.unwrap_err().code, ErrorCode::ProtocolIncompatible);
            // Refused before the agent: nothing was started.
            assert!(f.host.tool_polls().is_empty());
        }
    }
}

#[test]
fn env_sync_installs_only_what_the_workers_own_registry_names() {
    let (f, agent) = warm_fx(|_| {});
    *f.host.tool_poll.lock().unwrap() = Some(None);
    // Over the limit and a tool named twice: refused whole.
    let many: Vec<_> = (0..=MAX_ENV_SYNC_TOOLS)
        .map(|i| tool(&format!("tool{i}"), "1.0.0"))
        .collect();
    let error = env_sync(&agent, &RequestId::generate(), many).unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidInput);
    let at_the_limit: Vec<_> = (0..MAX_ENV_SYNC_TOOLS)
        .map(|i| tool(&format!("tool{i}"), "1.0.0"))
        .collect();
    assert_eq!(
        env_sync(&agent, &RequestId::generate(), at_the_limit)
            .unwrap()
            .len(),
        MAX_ENV_SYNC_TOOLS
    );
    let error = env_sync(
        &agent,
        &RequestId::generate(),
        vec![tool("node", "20.0.0"), tool("node", "22.0.0")],
    )
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidInput);
    assert!(f.host.tool_polls().is_empty());
    // What the registry does not name is failed with the reason, one by one;
    // what it names goes on.
    let results = env_sync(
        &agent,
        &RequestId::generate(),
        vec![
            tool("node", "21.0.0"),
            tool("node2", "20.0.0"),
            tool("python", "20"),
            tool("Not A Tool", "1.0.0"),
            tool("rust", "1.80.0"),
        ],
    )
    .unwrap();
    let said = |i: usize| results[i].message.clone().unwrap_or_default();
    assert!(results.iter().all(|r| r.outcome == SyncOutcome::Failed));
    assert!(
        said(0).contains("node 21.0.0 is not in the inventory"),
        "{}",
        said(0)
    );
    assert!(said(1).contains("no recipe for node2"), "{}", said(1));
    assert!(
        // A range is chosen by the worker's mise, which this one lacks.
        said(2).contains("python 20 is a range, and this worker has no mise"),
        "{}",
        said(2)
    );
    assert!(said(3).contains("not a tool name"), "{}", said(3));
    assert!(said(4).contains("no recipe for rust"), "{}", said(4));
    assert!(f.host.tool_polls().is_empty());
    // A dry run looks and never starts anything.
    let Response::EnvSync(dry) = agent
        .handle(
            Session {
                coordinator_id: CoordinatorId::nil(),
                coordinator_epoch: CoordinatorEpoch(1),
            },
            env_sync_req(
                &RequestId::generate(),
                vec![tool("node", "20.0.0"), tool("node9", "1.0.0")],
                true,
            ),
        )
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(dry.results[0].outcome, SyncOutcome::WouldInstall);
    assert_eq!(dry.results[1].outcome, SyncOutcome::Failed);
    assert!(f.host.tool_polls().is_empty());
    assert!(f.host.tool_retries().is_empty(), "a dry run lifts nothing");
    // A coordinator older than one this worker has heard from is refused.
    let session = Session {
        coordinator_id: CoordinatorId::nil(),
        coordinator_epoch: CoordinatorEpoch(5),
    };
    let mut newer = payload("exit 0");
    newer.commands[0].env.clear();
    agent
        .handle(
            session.clone(),
            Request::SubmitAttempt(
                SubmitAttemptRequest::new(
                    RequestId::generate(),
                    CoordinatorEpoch(5),
                    AttemptId::generate(),
                    newer,
                )
                .unwrap(),
            ),
        )
        .unwrap();
    let at = |epoch| {
        Request::EnvSync(EnvSyncRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            sync_id: RequestId::generate(),
            coordinator_epoch: CoordinatorEpoch(epoch),
            tools: vec![tool("node", "20.0.0")],
            dry_run: false,
        })
    };
    assert_eq!(
        agent.handle(session.clone(), at(4)).unwrap_err().code,
        ErrorCode::StaleEpoch
    );
    assert!(f.host.tool_polls().is_empty());
    agent.handle(session.clone(), at(5)).unwrap();
    assert_eq!(f.host.tool_polls().len(), 1);
}

#[test]
fn env_sync_without_a_registry_installs_nothing_and_says_what_is_missing() {
    let f = fx();
    let agent = f.start("boot-1");
    *f.host.tool_poll.lock().unwrap() = Some(None);
    let results = env_sync(&agent, &RequestId::generate(), vec![tool("node", "20.0.0")]).unwrap();
    assert_eq!(results[0].outcome, SyncOutcome::Failed);
    assert!(results[0]
        .message
        .as_deref()
        .unwrap()
        .contains("no version manager is configured"));
    assert!(f.host.tool_polls().is_empty());
}

#[test]
fn a_warm_up_keeps_one_consumer_until_it_is_decided_and_then_repeats_its_answer() {
    let (f, agent) = warm_fx(|_| {});
    *f.host.tool_poll.lock().unwrap() = Some(None);
    let sync = RequestId::generate();
    let tools = || vec![tool("node", "20.0.0"), tool("python", "3.12.0")];
    for _ in 0..2 {
        let results = env_sync(&agent, &sync, tools()).unwrap();
        assert_eq!(results[0].name, "node");
        assert_eq!(results[0].outcome, SyncOutcome::Pending);
        // The tool nobody authorized is decided at once, in its place.
        assert_eq!(results[1].outcome, SyncOutcome::Failed);
    }
    let polls = f.host.tool_polls();
    assert_eq!(polls.len(), 2);
    assert_eq!(polls[0], polls[1], "one warm-up is one consumer");
    // A sync asks for the install explicitly: a failure remembered from an
    // earlier install is lifted, once, before the first look and not again.
    assert_eq!(f.host.tool_retries(), ["node"]);
    let calls = f.host.calls();
    let at = |what: &str| calls.iter().position(|c| c.starts_with(what)).unwrap();
    assert!(at("tool_retry ") < at("tool_poll "));
    assert!(f.host.releases().is_empty(), "still waited for");
    // A tick while it is asked about takes nothing away.
    agent.tick();
    assert!(f.host.releases().is_empty());
    // The same id never changes its question.
    let error = env_sync(&agent, &sync, vec![tool("node", "22.0.0")]).unwrap_err();
    assert_eq!(error.code, ErrorCode::Conflict);
    // Another sync is another consumer (the setup owner joins their flights).
    let other = RequestId::generate();
    env_sync(&agent, &other, vec![tool("node", "20.0.0")]).unwrap();
    assert_ne!(f.host.tool_polls()[2], polls[0]);
    assert_eq!(f.host.tool_retries(), ["node", "node"]);
    // The install fails: said with its reason, and the reference goes once.
    *f.host.tool_poll.lock().unwrap() = Some(Some("the manager exited 19".into()));
    let results = env_sync(&agent, &sync, tools()).unwrap();
    assert_eq!(results[0].outcome, SyncOutcome::Failed);
    assert_eq!(results[0].message.as_deref(), Some("the manager exited 19"));
    assert_eq!(f.host.releases(), vec![polls[0].clone()]);
    // A late look (a lost answer) gets the same outcome and starts nothing.
    *f.host.tool_poll.lock().unwrap() = Some(None);
    let asked = f.host.tool_polls().len();
    let again = env_sync(&agent, &sync, tools()).unwrap();
    assert_eq!(again, results);
    assert_eq!(f.host.tool_polls().len(), asked);
    assert_eq!(f.host.releases().len(), 1);
}

#[test]
fn a_warm_up_that_takes_too_long_fails_and_gives_up_its_reference() {
    let (f, agent) = warm_fx(|cfg| cfg.prepare_timeout_ms = 3_000);
    *f.host.tool_poll.lock().unwrap() = Some(None);
    let sync = RequestId::generate();
    let first = env_sync(&agent, &sync, vec![tool("node", "20.0.0")]).unwrap();
    assert_eq!(first[0].outcome, SyncOutcome::Pending);
    assert!(f.host.releases().is_empty());
    std::thread::sleep(Duration::from_millis(3_200));
    let late = env_sync(&agent, &sync, vec![tool("node", "20.0.0")]).unwrap();
    assert_eq!(late[0].outcome, SyncOutcome::Failed);
    assert!(late[0].message.as_deref().unwrap().contains("in time"));
    assert_eq!(f.host.releases(), vec![f.host.tool_polls()[0].clone()]);
}

#[test]
fn a_warm_up_nobody_asks_about_is_released_by_the_tick() {
    // Seconds, not milliseconds: a loaded machine must not turn "asked a
    // moment ago" into "forgotten".
    let (f, agent) = warm_fx(|cfg| cfg.warmup_idle_ms = 3_000);
    *f.host.tool_poll.lock().unwrap() = Some(None);
    let sync = RequestId::generate();
    env_sync(&agent, &sync, vec![tool("node", "20.0.0")]).unwrap();
    agent.tick();
    assert!(f.host.releases().is_empty(), "asked about a moment ago");
    std::thread::sleep(Duration::from_millis(3_200));
    agent.tick();
    let first = f.host.tool_polls()[0].clone();
    assert_eq!(f.host.releases(), vec![first.clone()]);
    // Released once.
    agent.tick();
    assert_eq!(f.host.releases().len(), 1);
    // The parent was only cut off (a link that was down for longer than the
    // idle time) and still asks with the same id: not an error, but a new
    // warm-up of the same question with its own consumer, pending again.
    let back = env_sync(&agent, &sync, vec![tool("node", "20.0.0")]).unwrap();
    assert_eq!(back[0].outcome, SyncOutcome::Pending);
    let second = f.host.tool_polls()[1].clone();
    assert_ne!(second, first);
    assert_eq!(f.host.releases().len(), 1, "the new one is waited for");
    *f.host.tool_poll.lock().unwrap() = Some(Some("no".into()));
    let decided = env_sync(&agent, &sync, vec![tool("node", "20.0.0")]).unwrap();
    assert_eq!(decided[0].outcome, SyncOutcome::Failed);
    assert_eq!(f.host.tool_polls()[2], second);
    // It was decided (failed), so its reference went then; forgetting it
    // later does not release it a second time.
    assert_eq!(f.host.releases(), vec![first.clone(), second.clone()]);
    std::thread::sleep(Duration::from_millis(3_200));
    agent.tick();
    assert_eq!(f.host.releases(), vec![first, second]);
}

#[test]
fn a_stopping_or_crowded_worker_starts_no_new_warm_up() {
    let (f, agent) = warm_fx(|_| {});
    *f.host.tool_poll.lock().unwrap() = Some(None);
    let known = RequestId::generate();
    env_sync(&agent, &known, vec![tool("node", "20.0.0")]).unwrap();
    for _ in 1..16 {
        env_sync(&agent, &RequestId::generate(), vec![tool("node", "20.0.0")]).unwrap();
    }
    let error = env_sync(&agent, &RequestId::generate(), vec![tool("node", "20.0.0")]).unwrap_err();
    assert_eq!(error.code, ErrorCode::Overloaded);
    assert!(error.message.contains("too many"), "{}", error.message);
    assert_eq!(f.host.tool_polls().len(), 16);
    // One it already knows is still answered.
    env_sync(&agent, &known, vec![tool("node", "20.0.0")]).unwrap();

    let (g, stopping) = warm_fx(|_| {});
    *g.host.tool_poll.lock().unwrap() = Some(None);
    let running = RequestId::generate();
    env_sync(&stopping, &running, vec![tool("node", "20.0.0")]).unwrap();
    stopping.shutdown();
    let error = env_sync(
        &stopping,
        &RequestId::generate(),
        vec![tool("node", "20.0.0")],
    )
    .unwrap_err();
    // Not the code of "busy, ask again": the parent must stop and say so.
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(error.message.contains("stopping"), "{}", error.message);
    assert_eq!(g.host.tool_polls().len(), 1);
    // The one that was running is still answered.
    let known = env_sync(&stopping, &running, vec![tool("node", "20.0.0")]).unwrap();
    assert_eq!(known[0].outcome, SyncOutcome::Pending);
}

#[test]
fn the_idle_time_of_a_warm_up_starts_when_its_look_ends() {
    // The parent asks again only once it has the answer: a look that took
    // longer than the idle time must not leave the warm-up already idle, or
    // a loaded host lets go of (and stops) every install before it is asked
    // about again.
    let (f, agent) = warm_fx(|cfg| cfg.warmup_idle_ms = 3_000);
    *f.host.tool_poll.lock().unwrap() = Some(None);
    f.host.tool_poll_hold.store(true, Ordering::SeqCst);
    let sync = RequestId::generate();
    env_sync(&agent, &sync, vec![tool("node", "20.0.0")]).unwrap();
    std::thread::sleep(Duration::from_millis(3_200));
    f.host.tool_poll_hold.store(false, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(300));
    agent.tick();
    let consumer = f.host.tool_polls()[0].clone();
    assert!(
        !f.host.releases().contains(&consumer),
        "released at the end of its look"
    );
    // Nobody asks after the answer: released once the idle time is over.
    wait_for("the idle release", || {
        agent.tick();
        f.host.releases().contains(&consumer)
    });
    assert_eq!(f.host.releases(), vec![consumer]);
}

#[test]
fn a_slow_look_is_answered_pending_and_asking_meanwhile_starts_no_second_look() {
    let (f, agent) = warm_fx(|cfg| cfg.warmup_idle_ms = 3_000);
    *f.host.tool_poll.lock().unwrap() = Some(Some("the manager exited 19".into()));
    f.host.tool_poll_hold.store(true, Ordering::SeqCst);
    let sync = RequestId::generate();
    let tools = || vec![tool("node", "20.0.0"), tool("python", "3.12.0")];
    // The look does not come back: the request still does, with `pending`
    // for everything that is not decided.
    let first = env_sync(&agent, &sync, tools()).unwrap();
    assert_eq!(first.len(), 2);
    assert_eq!(first[0].name, "node");
    assert!(first.iter().all(|r| r.outcome == SyncOutcome::Pending));
    assert_eq!(f.host.tool_polls().len(), 1);
    // Asked again while it hangs (the parent gave up on a slow answer and
    // repeats): answered from what is known, and no second look is queued.
    for _ in 0..5 {
        let again = env_sync(&agent, &sync, tools()).unwrap();
        assert!(again.iter().all(|r| r.outcome == SyncOutcome::Pending));
    }
    assert_eq!(f.host.tool_polls().len(), 1);
    // Another warm-up is not held up by it: its own look starts.
    let other = RequestId::generate();
    env_sync(&agent, &other, vec![tool("node", "22.0.0")]).unwrap();
    assert_eq!(f.host.tool_polls().len(), 2);
    assert_ne!(f.host.tool_polls()[1], f.host.tool_polls()[0]);
    // Nobody asks for longer than the idle time: a warm-up that is being
    // looked at is not forgotten under the look (its consumer would be
    // created again by the look, and never released).
    std::thread::sleep(Duration::from_millis(3_200));
    agent.tick();
    let consumer = f.host.tool_polls()[0].clone();
    assert!(!f.host.releases().contains(&consumer));
    assert!(env_sync(&agent, &sync, tools())
        .unwrap()
        .iter()
        .all(|r| r.outcome == SyncOutcome::Pending));
    assert_eq!(
        f.host
            .tool_polls()
            .iter()
            .filter(|c| **c == consumer)
            .count(),
        1
    );
    // The look comes back: what it found is kept and answered, without
    // looking again.
    f.host.tool_poll_hold.store(false, Ordering::SeqCst);
    let last = std::cell::RefCell::new(Vec::new());
    wait_for("the slow look", || {
        let seen = env_sync(&agent, &sync, tools()).unwrap();
        let all = seen.iter().all(|r| r.outcome != SyncOutcome::Pending);
        *last.borrow_mut() = seen;
        all
    });
    let decided = last.into_inner();
    assert_eq!(decided[0].outcome, SyncOutcome::Failed);
    assert_eq!(decided[0].message.as_deref(), Some("the manager exited 19"));
    assert_eq!(decided[1].outcome, SyncOutcome::Failed);
    assert_eq!(
        f.host
            .tool_polls()
            .iter()
            .filter(|c| **c == consumer)
            .count(),
        1,
        "the slow look's own answer must be the one that is kept"
    );
    assert_eq!(
        f.host.releases().iter().filter(|c| **c == consumer).count(),
        1
    );
}

/// A spec stored before the worker changed its task-traffic-controller scope
/// (an upgrade from the worker-private `<state>/traffic`, or an
/// `XDG_STATE_HOME` that moved) names the old one. An attempt that was
/// accepted and not started must not start its command there, under a second
/// budget: at the start the stored spec is moved to the worker's scope, the
/// ledger and what the command's own task-traffic-controller would resolve.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_attempt_stored_for_another_scope_starts_in_the_scope_of_the_worker() {
    use belt::toolchain::profile::Profile;
    let f = fx();
    let home = f.path("home");
    std::fs::create_dir(&home).unwrap();
    let state_home = f.path("xdg-state");
    let env: BTreeMap<String, String> = [
        ("PATH".into(), "/usr/bin:/bin".into()),
        ("HOME".into(), home.display().to_string()),
        ("XDG_STATE_HOME".into(), state_home.display().to_string()),
    ]
    .into();
    crate::common::fixture_worker_traffic_config(&env);
    let scope = belt::config::traffic::resolve(&env).unwrap();
    let profile = Profile::load(&f.state(), &env).unwrap();
    let mut cfg = f.cfg("boot-1");
    cfg.profile = profile.name().into();
    cfg.profile_fingerprint = profile.startup_report().profile_fingerprint;
    cfg.capability_profile = Some(Arc::new(profile));
    cfg.traffic_state_dir = scope.state_dir.clone();
    cfg.traffic_config = Some(scope.config_file.clone());
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;

    // Right before the start, the stored spec is made what an earlier worker
    // would have left: its private scope, no scope variable of today, and
    // one of a configuration home the worker does not have.
    let legacy = f.state().join("traffic");
    let attempts = f.state().join("attempts");
    let stored_scope = Arc::new(Mutex::new(Vec::<String>::new()));
    {
        let (legacy, seen) = (legacy.clone(), stored_scope.clone());
        agent.set_probe(Arc::new(move |point, a| {
            if !matches!(point, ProbePoint::LeaseMeasure) {
                return;
            }
            let file = attempts.join(a.as_str()).join("supervise.json");
            let mut spec: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
            seen.lock()
                .unwrap()
                .push(spec["traffic_state_dir"].as_str().unwrap().to_string());
            spec["traffic_state_dir"] = serde_json::json!(legacy);
            spec["traffic_config"] = serde_json::Value::Null;
            for node in spec["nodes"].as_array_mut().unwrap() {
                let env = node["env"].as_object_mut().unwrap();
                assert!(env.remove("XDG_STATE_HOME").is_some());
                assert!(env.remove("TASK_TRAFFIC_CONTROLLER_NESTED").is_some());
                env.insert("XDG_CONFIG_HOME".into(), "/old-config".into());
            }
            std::fs::write(&file, serde_json::to_vec(&spec).unwrap()).unwrap();
        }));
    }
    let out = f.path("env.out");
    let p = payload(&format!("env > {}", out.display()));
    let a = AttemptId::generate();
    submit(&c, &a, &p).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    // The spec was prepared for the worker's scope, and rewritten by the probe.
    assert_eq!(
        *stored_scope.lock().unwrap(),
        [scope.state_dir.display().to_string()]
    );
    // The command was admitted in the worker's scope, not in the stored one.
    assert!(scope.state_dir.join("ledger.json").exists());
    assert!(!legacy.exists(), "nothing was started in the stored scope");
    // And its own task-traffic-controller would find that scope and nest.
    let seen = std::fs::read_to_string(&out).unwrap();
    let has = |line: &str| seen.lines().any(|l| l == line);
    assert!(
        has(&format!("XDG_STATE_HOME={}", state_home.display())),
        "{seen}"
    );
    assert!(has("TASK_TRAFFIC_CONTROLLER_NESTED=inherit"), "{seen}");
    assert!(!seen.contains("XDG_CONFIG_HOME="), "{seen}");
    agent.shutdown();
}

#[test]
fn asking_about_no_tool_lets_go_of_the_warm_up_at_once() {
    let (f, agent) = warm_fx(|_| {});
    *f.host.tool_poll.lock().unwrap() = Some(None);
    let sync = RequestId::generate();
    env_sync(&agent, &sync, vec![tool("node", "20.0.0")]).unwrap();
    assert!(f.host.releases().is_empty());
    let ended = env_sync(&agent, &sync, vec![]).unwrap();
    assert!(ended.is_empty());
    let first = f.host.tool_polls()[0].clone();
    assert_eq!(f.host.releases(), vec![first]);
    // Once: asking again, and the idle tick, let go of nothing more.
    assert!(env_sync(&agent, &sync, vec![]).unwrap().is_empty());
    agent.tick();
    assert_eq!(f.host.releases().len(), 1);
    // An id nobody knows starts nothing and is not remembered.
    assert!(env_sync(&agent, &RequestId::generate(), vec![])
        .unwrap()
        .is_empty());
    assert_eq!(f.host.tool_polls().len(), 1);
    // The same id asked about its tool again is a new warm-up.
    let again = env_sync(&agent, &sync, vec![tool("node", "20.0.0")]).unwrap();
    assert_eq!(again[0].outcome, SyncOutcome::Pending);
    assert_eq!(f.host.tool_polls().len(), 2);
    assert_ne!(f.host.tool_polls()[1], f.host.tool_polls()[0]);
    // A warm-up that was decided already let go of its install; ending it
    // lets go of nothing a second time.
    let decided = RequestId::generate();
    *f.host.tool_poll.lock().unwrap() = Some(Some("no".into()));
    let failed = env_sync(&agent, &decided, vec![tool("python", "3.12.0")]).unwrap();
    assert_eq!(failed[0].outcome, SyncOutcome::Failed);
    let released = f.host.releases().len();
    env_sync(&agent, &decided, vec![]).unwrap();
    assert_eq!(f.host.releases().len(), released);
}

#[test]
fn ending_a_warm_up_during_a_look_lets_go_when_the_look_comes_back() {
    let (f, agent) = warm_fx(|_| {});
    *f.host.tool_poll.lock().unwrap() = Some(None);
    f.host.tool_poll_hold.store(true, Ordering::SeqCst);
    let sync = RequestId::generate();
    let first = env_sync(&agent, &sync, vec![tool("node", "20.0.0")]).unwrap();
    assert_eq!(first[0].outcome, SyncOutcome::Pending);
    // The look hangs: ending the warm-up now cannot release its consumer
    // (the look would create the reference again), so it waits for the look.
    env_sync(&agent, &sync, vec![]).unwrap();
    let consumer = f.host.tool_polls()[0].clone();
    assert!(!f.host.releases().contains(&consumer));
    f.host.tool_poll_hold.store(false, Ordering::SeqCst);
    wait_for("the release after the look", || {
        f.host.releases().contains(&consumer)
    });
    assert_eq!(f.host.releases(), vec![consumer.clone()]);
    // Forgotten: the same id starts a fresh warm-up.
    let again = env_sync(&agent, &sync, vec![tool("node", "20.0.0")]).unwrap();
    assert_eq!(again[0].outcome, SyncOutcome::Pending);
    assert_ne!(f.host.tool_polls().last().unwrap(), &consumer);
}

/// A forecast counts the installs an accepted attempt still waits for: they
/// are demand ahead from acceptance on, and the answer says so. An attempt
/// that needs no tool adds none.
#[test]
fn a_forecast_counts_the_toolchain_installs_an_accepted_attempt_waits_for() {
    use belt::toolchain::{contract::FrozenBundle, versions::*};
    let (f, agent) = warm_fx(|_| {});
    *f.host.tool_poll.lock().unwrap() = Some(None);
    let session = Session {
        coordinator_id: CoordinatorId::nil(),
        coordinator_epoch: CoordinatorEpoch(1),
    };
    let ask = || {
        let a = AttemptId::generate();
        let n = NodeId::parse("main").unwrap();
        let Response::Forecast(r) = agent
            .handle(
                session.clone(),
                Request::Forecast(ForecastRequest {
                    schema_version: SchemaVersion::CURRENT,
                    request_id: RequestId::generate(),
                    coordinator_epoch: CoordinatorEpoch(1),
                    workload: WorkloadPlan {
                        attempt_id: a.clone(),
                        plan_digest: Digest::of_bytes(b"plan"),
                        expansion_seq: 0,
                        nodes: vec![WorkloadNode {
                            node_id: n.clone(),
                            depends_on: vec![],
                            priority: 0,
                            weight: Some(1),
                            predicted_rss_bytes: Some(1),
                            predicted_runtime_ms: Some(5_000),
                            ci_history_key: None,
                            external_delay_ms: None,
                            ready_in_ms: Some(0),
                            concurrency: ConcurrencyLimits::default(),
                            correlation: Correlation {
                                attempt_id: a.clone(),
                                node_id: n,
                                ledger_entry: None,
                            },
                            shared_builder: None,
                        }],
                    },
                    pending: vec![],
                }),
            )
            .unwrap()
        else {
            panic!("a forecast answer")
        };
        r
    };
    let said = |r: &ForecastResponse| r.target.assumptions.join("\n");
    assert!(!said(&ask()).contains("toolchain installs"));
    // An attempt without a frozen toolchain adds no install.
    let mut plain = payload("exit 0");
    plain.commands[0].env.clear();
    agent
        .handle(session.clone(), submit_req(&AttemptId::generate(), &plain))
        .unwrap();
    assert!(!said(&ask()).contains("toolchain installs"));
    // One that waits for node 20.0.0 (not installed: the manager is never run).
    let mut p = payload("exit 0");
    p.commands[0].env.clear();
    let scope = Scope::project("");
    p.toolchains = Some(Box::new(
        FrozenBundle::seal_exact(
            FrozenToolchains::freeze(
                p.manifest_digest.clone(),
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
    ));
    agent
        .handle(session.clone(), submit_req(&AttemptId::generate(), &p))
        .unwrap();
    let r = ask();
    assert!(said(&r).contains("toolchain installs"), "{}", said(&r));
    assert!(r.target.conditional);
}

/// The start of the agent removes the directories of the attempts the
/// rebuild of the worker database dropped (migration step 4), and only
/// those: a directory that is not listed stays, and a link in the place of
/// a listed one is unlinked, not followed.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_removes_the_directories_of_attempts_the_database_rebuild_dropped() {
    let f = fx();
    f.start("boot-a").shutdown();
    let attempts = f.state().join("attempts");
    let (dropped, linked, kept) = (
        AttemptId::generate(),
        AttemptId::generate(),
        AttemptId::generate(),
    );
    let outside = f.path("outside");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("keep"), b"x").unwrap();
    for a in [&dropped, &kept] {
        let dir = attempts.join(a.as_str());
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("supervise.json"), b"{}").unwrap();
        std::fs::write(dir.join("workspace.json"), b"{}").unwrap();
    }
    std::os::unix::fs::symlink(&outside, attempts.join(linked.as_str())).unwrap();
    {
        let db = rusqlite::Connection::open(f.state().join("worker.db")).unwrap();
        for a in [&dropped, &linked] {
            db.execute(
                "INSERT INTO dropped_attempt (attempt_id) VALUES (?1)",
                [a.as_str()],
            )
            .unwrap();
        }
    }
    assert_eq!(f.store().dropped_attempts(10).unwrap().len(), 2);
    let agent = f.start("boot-a");
    assert!(!attempts.join(dropped.as_str()).exists());
    assert!(std::fs::symlink_metadata(attempts.join(linked.as_str())).is_err());
    assert!(outside.join("keep").exists());
    assert!(attempts.join(kept.as_str()).join("supervise.json").exists());
    assert!(f.store().dropped_attempts(10).unwrap().is_empty());
    agent.shutdown();
}

#[tokio::test(flavor = "multi_thread")]
async fn workers_inspect_own_runs_reads_live_coordinator_store_without_self_session() {
    async fn own(client: &Client) -> Option<bool> {
        match call(
            client,
            Request::Inspect(InspectRequest {
                preparation_observations: None,
                schema_version: SchemaVersion::CURRENT,
                request_id: RequestId::generate(),
            }),
        )
        .await
        .unwrap()
        {
            Response::Inspect(report) => report.own_runs_active,
            other => panic!("{other:?}"),
        }
    }
    let f = fx();
    let agent = f.start("boot-1");
    let client = f.connect(&agent).await;
    assert_eq!(own(&client).await, Some(false));
    agent.shutdown();
    drop(client);
    drop(agent);

    let f = fx();
    let coordinator_state = f.path("coordinator");
    let store = belt::storage::CoordinatorStore::open(&coordinator_state, 1).unwrap();
    let epoch = store.epoch();
    let mut cfg = f.cfg("boot-1");
    cfg.coordinator_state = Some(coordinator_state.clone());
    let agent = f.start_with(cfg);
    let client = f.connect(&agent).await;
    assert_eq!(own(&client).await, Some(false));
    let run = RunId::generate();
    store
        .create_run(&run, None, None, &serde_json::json!({}), 1)
        .unwrap();
    assert_eq!(own(&client).await, Some(false), "empty run is idle");
    let task = TaskId::generate();
    store
        .create_task(&task, &run, &serde_json::json!({}), 2)
        .unwrap();
    assert_eq!(
        own(&client).await,
        Some(true),
        "queued without any attempt is active"
    );
    store.cancel_task(&task, 3).unwrap();
    assert_eq!(
        own(&client).await,
        Some(false),
        "settled run need not have a close timestamp"
    );
    assert_eq!(
        store.epoch(),
        epoch,
        "inspect neither claims ownership nor advances epoch"
    );
    let db = rusqlite::Connection::open(coordinator_state.join("coordinator.db")).unwrap();
    db.execute("ALTER TABLE task RENAME TO unavailable_task", [])
        .unwrap();
    assert_eq!(own(&client).await, None, "query errors do not fail inspect");
}

#[tokio::test]
async fn workers_inspect_coordinator_db_error_is_unknown() {
    let f = fx();
    let mut cfg = f.cfg("boot-1");
    cfg.coordinator_state = Some(f.path("missing-coordinator"));
    let agent = f.start_with(cfg);
    let client = f.connect(&agent).await;
    let response = call(
        &client,
        Request::Inspect(InspectRequest {
            preparation_observations: None,
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
        }),
    )
    .await
    .unwrap();
    match response {
        Response::Inspect(report) => assert_eq!(report.own_runs_active, None),
        other => panic!("{other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a57_a_worker_on_trial_refuses_every_change_saves_nothing_and_answers_reads() {
    use belt::worker::control;
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    control::begin_trial(&f.state()).unwrap();
    let a = AttemptId::generate();
    for request in [submit_req(&a, &payload("exit 0")), retire_req(&a)] {
        let refused = call(&c, request).await.unwrap_err();
        // Send again later: no reason, so nothing is closed or replaced.
        assert_eq!(refused.code, ErrorCode::Overloaded);
        assert!(refused.overloaded_reason.is_none());
    }
    // Neither the attempt nor a tombstone for it was saved.
    assert!(f.store().get(&a).unwrap().is_none());
    assert!(f.store().tombstone(&a).unwrap().is_none());
    // Reads are answered.
    assert!(!inspect_draining(&c).await);
    // After the commit or the rollback the same request is taken.
    control::end_trial(&f.state()).unwrap();
    submit(&c, &a, &payload("exit 0")).await;
    agent.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a57_the_upgrade_hold_refuses_new_attempts_and_resume_does_not_lift_it() {
    use belt::worker::control::{self, Control};
    let f = fx();
    let agent = f.start("boot-a");
    let c = f.connect(&agent).await;
    control::hold(&f.state()).unwrap();
    assert!(inspect_draining(&c).await);
    let a = AttemptId::generate();
    let refused = call(&c, submit_req(&a, &payload("exit 0")))
        .await
        .unwrap_err();
    assert_eq!(refused.code, ErrorCode::Overloaded);
    // What `workers resume` writes leaves the hold in place.
    control::write(&f.state(), Control::default()).unwrap();
    assert!(inspect_draining(&c).await);
    let refused = call(&c, submit_req(&a, &payload("exit 0")))
        .await
        .unwrap_err();
    assert_eq!(refused.code, ErrorCode::Overloaded);
    assert!(f.store().get(&a).unwrap().is_none());
    // Only the upgrade lifts it.
    control::lift_hold(&f.state()).unwrap();
    assert!(!inspect_draining(&c).await);
    submit(&c, &a, &payload("exit 0")).await;
    agent.shutdown();
}

/// Spec 25.8 5b (d), (h)6, (g)22: the deleting passes of the received
/// sources leave a store that holds a parent's roots alone and say so once
/// a process; none runs while a version is on trial.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn received_passes_leave_a_parent_store_alone_and_wait_out_a_trial() {
    use belt::source::{capture_for_run, CaptureParams, SourceRequest, SourceStore};
    use belt::worker::control;
    let f = fx();
    let state = f.state();
    let env: BTreeMap<String, String> = [
        ("PATH", "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin"),
        ("HOME", f.path("home").to_str().unwrap()),
        ("GIT_CONFIG_GLOBAL", "/dev/null"),
        ("GIT_CONFIG_NOSYSTEM", "1"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    std::fs::create_dir_all(f.path("home")).unwrap();
    let plain = f.path("plain");
    std::fs::create_dir_all(&plain).unwrap();
    std::fs::write(plain.join("x.txt"), "x\n").unwrap();
    // (a capture for a run: the store holds a parent's `run` root)
    let store = SourceStore::open(&state).unwrap();
    let captured = capture_for_run(
        &env,
        &store,
        &RunId::generate(),
        &SourceRequest::Directory { dir: plain.clone() },
        &CaptureParams::default(),
    )
    .unwrap();
    let id = captured.manifest.ci_source_id.clone();
    let machine = belt::worker::machine::Machine::open(
        &state,
        env,
        state.join("cluster.key"),
        crate::common::belt_tool_bin().to_path_buf(),
    )
    .unwrap();
    let agent = Agent::start(f.cfg("boot-a"), Arc::new(RealButCore(machine))).unwrap();
    f.agents.lock().unwrap().push(agent.clone());

    assert_eq!(agent.received_passes(), 1);
    assert_eq!(agent.received_passes(), 1);
    let shared: i64 = rusqlite::Connection::open(state.join("worker.db"))
        .unwrap()
        .query_row(
            "SELECT count(*) FROM event WHERE kind='source_store_shared'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(shared, 1);
    assert!(store.manifest(&id).unwrap().is_some());

    control::begin_trial(&state).unwrap();
    assert_eq!(agent.received_passes(), 0);
    control::end_trial(&state).unwrap();
}

/// #171: the agent writes a `clone_gc_failed` event for a failed gc, once
/// while the same failure repeats, and again after a gc of that clone ran.
#[test]
fn a_clone_gc_failure_after_a_success_is_news_again() {
    use belt::source::retention::{GcFailure, ReceivedPassReport};
    let f = fx();
    *f.host.pass_hook.lock().unwrap() = Some(Arc::new(|_stop| {}));
    let agent = f.start("boot-a");
    let failed = || ReceivedPassReport {
        gc_failed: Some(GcFailure {
            clone: "c1".into(),
            message: "boom".into(),
            failures: 1,
        }),
        ..Default::default()
    };
    let events = || -> i64 {
        rusqlite::Connection::open(f.state().join("worker.db"))
            .unwrap()
            .query_row(
                "SELECT count(*) FROM event WHERE kind='clone_gc_failed'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    let pass = |report: ReceivedPassReport| {
        f.host.pass_reports.lock().unwrap().push_back(report);
        assert_eq!(agent.received_passes(), 1);
    };
    pass(failed());
    assert_eq!(events(), 1);
    pass(failed());
    assert_eq!(events(), 1, "the same failure is written once");
    pass(ReceivedPassReport {
        gc_ran: Some("c1".into()),
        ..Default::default()
    });
    pass(failed());
    assert_eq!(events(), 2, "a failure after a success is news again");
}

/// A pass hook that says it came in, waits for its `stop` to turn true,
/// holds on a little, then says it went out. Returns the three flags.
fn stoppable_pass(f: &Fx) -> (Arc<AtomicUsize>, Arc<AtomicBool>, Arc<AtomicBool>) {
    let (calls, entered, left) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (c, e, l) = (calls.clone(), entered.clone(), left.clone());
    *f.host.pass_hook.lock().unwrap() = Some(Arc::new(move |stop| {
        c.fetch_add(1, Ordering::SeqCst);
        e.store(true, Ordering::SeqCst);
        let end = Instant::now() + T;
        while !stop() {
            assert!(Instant::now() < end, "stop never turned true");
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(300));
        l.store(true, Ordering::SeqCst);
    }));
    (calls, entered, left)
}

/// Review round 1 (M1): `shutdown` joins a round of the received-source
/// passes that is running (its `stop` turns true) before it lets the agent
/// lock go, and no pass starts afterwards.
#[test]
fn shutdown_joins_a_running_received_pass() {
    let f = fx();
    let (calls, entered, left) = stoppable_pass(&f);
    let agent = f.start("boot-a");
    agent.tick();
    wait_for("the pass to start", || entered.load(Ordering::SeqCst));
    assert!(!left.load(Ordering::SeqCst));
    agent.shutdown();
    assert!(
        left.load(Ordering::SeqCst),
        "shutdown did not wait for the pass"
    );
    assert_eq!(
        agent.received_passes(),
        0,
        "the flag is free again, but stopped"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// Review round 1 (L1): a version put on trial while a pass runs stops it
/// at its next section.
#[test]
fn a_trial_stops_a_running_received_pass() {
    let f = fx();
    let (_, entered, left) = stoppable_pass(&f);
    let agent = f.start("boot-a");
    agent.tick();
    wait_for("the pass to start", || entered.load(Ordering::SeqCst));
    belt::worker::control::begin_trial(&f.state()).unwrap();
    wait_for("the pass to see the trial", || left.load(Ordering::SeqCst));
    belt::worker::control::end_trial(&f.state()).unwrap();
    agent.shutdown();
}

/// A worker with no toolchain registry whose user's rustup (a fake one under
/// the test directory) has `versions`, served over a connection. An entry
/// `<channel>=<version>` is the toolchain `<channel>-<host>` reporting
/// `<version>`.
async fn rustup_worker(f: &Fx, versions: &[&str]) -> Client {
    let host = belt::toolchain::profile::rustup_host().unwrap();
    let home = f.dir.path().join("rustup");
    std::fs::create_dir_all(home.join("toolchains")).unwrap();
    for entry in versions {
        let (name, version) = entry.split_once('=').unwrap_or((entry, entry));
        let bin = home.join(format!("toolchains/{name}-{host}/bin"));
        std::fs::create_dir_all(&bin).unwrap();
        for tool in ["rustc", "cargo"] {
            let path = bin.join(tool);
            std::fs::write(
                &path,
                format!("#!/bin/sh\necho '{tool} {version} (fake)'\n"),
            )
            .unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    serve_rustup_worker(f, &home).await
}

async fn serve_rustup_worker(f: &Fx, home: &std::path::Path) -> Client {
    serve_rustup_agent(f, home).await.0
}

async fn serve_rustup_agent(f: &Fx, home: &std::path::Path) -> (Client, Arc<Agent>) {
    use belt::toolchain::profile::Profile;
    let profile = Profile::load(
        &f.state(),
        &[
            ("PATH".into(), f.dir.path().to_str().unwrap().into()),
            ("HOME".into(), f.dir.path().to_str().unwrap().into()),
            ("RUSTUP_HOME".into(), home.to_str().unwrap().into()),
        ]
        .into(),
    )
    .unwrap();
    let mut cfg = f.cfg("boot-1");
    cfg.profile_fingerprint = profile.startup_report().profile_fingerprint;
    cfg.capability_profile = Some(Arc::new(profile));
    let agent = f.start_with(cfg);
    let (a, b) = duplex_pair(64 * 1024);
    tokio::spawn(serve_connection(
        agent.clone(),
        b,
        f.cluster.clone(),
        Arc::new(Semaphore::new(4)),
    ));
    (
        connect(a, client_cfg(&f.cluster)).await.unwrap().client,
        agent,
    )
}

/// A request to resolve the Rust `constraint` of `p`'s source.
fn ask_rust(p: &AttemptPayload, constraint: &str) -> Request {
    ask_tool(p, "rust", "rust-toolchain", constraint)
}

/// A request to resolve the `tool` `constraint` that `path` of `p`'s source
/// declares.
fn ask_tool(p: &AttemptPayload, tool: &str, path: &str, constraint: &str) -> Request {
    use belt::toolchain::{contract::FrozenBundle, versions::*};
    let scope = Scope::project("");
    let bundle = FrozenBundle::seal_exact(
        FrozenToolchains::freeze(
            p.manifest_digest.clone(),
            Digest::of_bytes(b"parent"),
            scope.clone(),
            &[Declaration {
                tool: ToolId::parse(tool).unwrap(),
                constraint: Constraint::parse(constraint).unwrap(),
                scope: scope.clone(),
                location: Location {
                    path: path.into(),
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
    .unwrap();
    Request::ResolveToolchains(ResolveToolchainsRequest {
        schema_version: SchemaVersion::CURRENT,
        request_id: RequestId::generate(),
        bundle,
        requirements: Default::default(),
    })
}

/// A task with services requires `docker_engine_v1`. The worker resolves its
/// toolchains against the same features placement checked it against: with
/// the engine answering it is eligible, and without one it refuses with the
/// mismatch. It used to check a report without the engine and refused every
/// such task, so the task was never placed.
#[tokio::test]
async fn a_worker_whose_docker_engine_answers_resolves_a_task_with_services() {
    use belt::toolchain::capability::{ExecutionRequirements, Requirement, DOCKER_ENGINE_FEATURE};
    let f = fx();
    let host = belt::toolchain::profile::rustup_host().unwrap();
    let home = f.dir.path().join("rustup");
    let bin = home.join(format!("toolchains/1.89.0-{host}/bin"));
    std::fs::create_dir_all(&bin).unwrap();
    for tool in ["rustc", "cargo"] {
        let path = bin.join(tool);
        std::fs::write(&path, format!("#!/bin/sh\necho '{tool} 1.89.0 (fake)'\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    // The fixture's PATH has no `docker`: the probe at start answered no
    // engine at once, and nothing probes again while the test runs.
    assert!(!f.dir.path().join("docker").exists());
    let (client, agent) = serve_rustup_agent(&f, &home).await;
    let p = payload("exit 0");
    let with_services = || {
        let Request::ResolveToolchains(mut asked) = ask_rust(&p, "1.89") else {
            unreachable!()
        };
        asked.requirements = ExecutionRequirements {
            profile: None,
            requires: vec![Requirement::Feature(DOCKER_ENGINE_FEATURE.into())],
        };
        Request::ResolveToolchains(asked)
    };
    agent.set_docker_engine(true);
    let Response::ResolveToolchains(resolved) = call(&client, with_services())
        .await
        .unwrap_or_else(|e| panic!("refused with the engine answering: {e:?}"))
    else {
        panic!()
    };
    assert_eq!(resolved.bundle.evidence[0].concrete.to_string(), "1.89.0");
    agent.set_docker_engine(false);
    let refused = call(&client, with_services()).await.unwrap_err();
    assert!(
        refused
            .message
            .contains("proposal worker requirements mismatch"),
        "{refused:?}"
    );
}

/// A worker whose profile no longer matches the fingerprint it was started
/// with sends no capability report. Placement only reads that the report is
/// unavailable, so the worker's journal says why.
#[tokio::test]
async fn a_report_the_worker_cannot_vouch_for_is_withheld_and_journaled() {
    use belt::toolchain::profile::Profile;
    let f = fx();
    let profile = Profile::load(
        &f.state(),
        &[
            ("PATH".into(), f.dir.path().to_str().unwrap().into()),
            ("HOME".into(), f.dir.path().to_str().unwrap().into()),
        ]
        .into(),
    )
    .unwrap();
    let mut cfg = f.cfg("boot-1");
    cfg.profile_fingerprint = Digest::of_bytes(b"another profile");
    cfg.capability_profile = Some(Arc::new(profile));
    let agent = f.start_with(cfg);
    let (a, b) = duplex_pair(64 * 1024);
    tokio::spawn(serve_connection(
        agent.clone(),
        b,
        f.cluster.clone(),
        Arc::new(Semaphore::new(4)),
    ));
    let connected = connect(a, client_cfg(&f.cluster)).await.unwrap();
    assert!(connected.worker.capabilities.is_none());
    let noted: Vec<_> = agent
        .store()
        .events_after(0, 10_000)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == "agent_capabilities_unavailable")
        .collect();
    assert_eq!(noted.len(), 1, "{noted:?}");
    assert_eq!(
        noted[0].payload["reason"],
        "worker configured profile fingerprint mismatch"
    );
}

/// A worker with no toolchain registry resolves a Rust range from a
/// toolchain its user's rustup already has (spec 22.1), read only. The
/// rustup home is a fake one under the test directory.
#[tokio::test]
async fn a_worker_without_recipes_resolves_rust_from_its_installed_rustup_toolchain() {
    let f = fx();
    let client = rustup_worker(&f, &["1.89.0", "1.92.0"]).await;
    let p = payload("exit 0");
    let Response::ResolveToolchains(resolved) = call(&client, ask_rust(&p, "1.89")).await.unwrap()
    else {
        panic!()
    };
    resolved.bundle.validate(&p.manifest_digest).unwrap();
    assert_eq!(resolved.bundle.evidence[0].concrete.to_string(), "1.89.0");
    // Nothing installed satisfies 1.90: still refused, as a worker without
    // a registry refused before.
    assert!(call(&client, ask_rust(&p, "1.90")).await.is_err());
}

/// Placement names no machine: every worker whose own rustup has 1.89.0 is
/// a candidate for a ci task that needs `>=1.89 <1.90`. The coordinator asks
/// each worker to resolve the bundle one of them proposed, and a worker is
/// eligible when it answers with that same bundle (spec 22.1). A worker
/// without 1.89 is not.
#[tokio::test]
async fn every_worker_with_the_installed_rustup_toolchain_is_a_candidate() {
    let (f1, f2, f3) = (fx(), fx(), fx());
    let one = rustup_worker(&f1, &["1.89.0", "1.92.0"]).await;
    let two = rustup_worker(&f2, &["1.89.0", "1.100.0"]).await;
    let none = rustup_worker(&f3, &["1.92.0"]).await;
    let p = payload("exit 0");
    let Response::ResolveToolchains(proposed) =
        call(&one, ask_rust(&p, ">=1.89 <1.90")).await.unwrap()
    else {
        panic!()
    };
    let bundle = proposed.bundle;
    let again = |bundle: belt::toolchain::contract::FrozenBundle| {
        Request::ResolveToolchains(ResolveToolchainsRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            bundle,
            requirements: Default::default(),
        })
    };
    for (name, worker) in [("one", &one), ("two", &two)] {
        let Response::ResolveToolchains(answer) = call(worker, again(bundle.clone()))
            .await
            .unwrap_or_else(|e| panic!("worker {name} refused: {e:?}"))
        else {
            panic!()
        };
        assert_eq!(answer.bundle, bundle, "worker {name} is no candidate");
    }
    assert!(
        call(&none, again(bundle.clone())).await.is_err(),
        "a worker without 1.89 was a candidate"
    );
}

/// `stable` (`dtolnay/rust-toolchain@stable`, `toolchain: stable`) means the
/// worker's installed `stable-<host>` toolchain, as on GitHub it means the
/// latest stable release: never the user's `rustup default` nor the `rustc`
/// on PATH (spec 22.1). Here the default and PATH say 1.92.0, the stable
/// toolchain says 1.100.0, and the task activates 1.100.0. The fake rustup
/// home is under the test directory; rustup itself never runs.
#[tokio::test]
async fn a_stable_task_activates_the_stable_toolchain_not_the_rustup_default() {
    use belt::toolchain::contract::{native_tool, FrozenBundle};
    let f = fx();
    let host = belt::toolchain::profile::rustup_host().unwrap();
    let home = f.dir.path().join("rustup");
    std::fs::create_dir_all(&home).unwrap();
    std::fs::write(
        home.join("settings.toml"),
        format!("default_toolchain = \"1.92.0-{host}\"\n"),
    )
    .unwrap();
    // The PATH's rustc and cargo are the default's.
    let write = |dir: std::path::PathBuf, version: &str| {
        std::fs::create_dir_all(&dir).unwrap();
        for tool in ["rustc", "cargo"] {
            let path = dir.join(tool);
            std::fs::write(
                &path,
                format!("#!/bin/sh\necho '{tool} {version} (fake)'\n"),
            )
            .unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    };
    write(home.join(format!("toolchains/1.92.0-{host}/bin")), "1.92.0");
    write(
        home.join(format!("toolchains/stable-{host}/bin")),
        "1.100.0",
    );
    write(f.dir.path().to_path_buf(), "1.92.0");
    let client = serve_rustup_worker(&f, &home).await;
    let p = payload("exit 0");
    let Response::ResolveToolchains(resolved) =
        call(&client, ask_rust(&p, "stable")).await.unwrap()
    else {
        panic!()
    };
    let bundle: FrozenBundle = resolved.bundle;
    bundle.validate(&p.manifest_digest).unwrap();
    assert_eq!(bundle.evidence[0].concrete.to_string(), "1.100.0");
    // Activation: the stable toolchain's bin, by name, not the default.
    let profile = belt::toolchain::profile::Profile::load(
        &f.state(),
        &[
            ("PATH".into(), f.dir.path().to_str().unwrap().into()),
            ("HOME".into(), f.dir.path().to_str().unwrap().into()),
            ("RUSTUP_HOME".into(), home.to_str().unwrap().into()),
        ]
        .into(),
    )
    .unwrap();
    let report = profile.startup_report();
    let rust = belt::toolchain::versions::ToolId::parse("rust").unwrap();
    let native = native_tool(&bundle.frozen, &rust, &report).unwrap();
    assert_eq!(native.version.to_string(), "1.100.0");
    let (bin, name) = native.rustup.unwrap();
    assert_eq!(name, format!("stable-{host}"));
    assert_eq!(bin, home.join(format!("toolchains/stable-{host}/bin")));
}

/// A worker with no toolchain registry whose user has node `versions` in a
/// fake nodenv under the test directory, served over a connection. Homebrew
/// and mise point at empty test directories too.
async fn nodenv_worker(f: &Fx, versions: &[&str]) -> Client {
    use belt::toolchain::profile::Profile;
    let root = f.dir.path().join("nodenv");
    std::fs::create_dir_all(root.join("versions")).unwrap();
    for version in versions {
        let bin = root.join(format!("versions/{version}/bin"));
        std::fs::create_dir_all(&bin).unwrap();
        let path = bin.join("node");
        std::fs::write(&path, format!("#!/bin/sh\necho 'v{version}'\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let dir = |name: &str| f.dir.path().join(name).to_str().unwrap().to_string();
    let profile = Profile::load(
        &f.state(),
        &[
            ("PATH".into(), f.dir.path().to_str().unwrap().into()),
            ("HOME".into(), f.dir.path().to_str().unwrap().into()),
            ("NODENV_ROOT".into(), root.to_str().unwrap().into()),
            ("HOMEBREW_PREFIX".into(), dir("brew")),
            ("MISE_DATA_DIR".into(), dir("mise")),
        ]
        .into(),
    )
    .unwrap();
    let mut cfg = f.cfg("boot-1");
    cfg.profile_fingerprint = profile.startup_report().profile_fingerprint;
    cfg.capability_profile = Some(Arc::new(profile));
    let agent = f.start_with(cfg);
    let (a, b) = duplex_pair(64 * 1024);
    tokio::spawn(serve_connection(
        agent,
        b,
        f.cluster.clone(),
        Arc::new(Semaphore::new(4)),
    ));
    connect(a, client_cfg(&f.cluster)).await.unwrap().client
}

/// The run4 evidence: a Mac whose node 20 lives only in nodenv was not a
/// candidate for node 20. A worker without recipes resolves a node range
/// from a version its user's version manager already has (spec 22.1).
#[tokio::test]
async fn a_worker_without_recipes_resolves_node_from_its_nodenv_versions() {
    let f = fx();
    let client = nodenv_worker(&f, &["18.19.0", "20.11.1"]).await;
    let p = payload("exit 0");
    let Response::ResolveToolchains(resolved) =
        call(&client, ask_tool(&p, "node", ".node-version", "20"))
            .await
            .unwrap()
    else {
        panic!()
    };
    resolved.bundle.validate(&p.manifest_digest).unwrap();
    assert_eq!(resolved.bundle.evidence[0].concrete.to_string(), "20.11.1");
    assert!(call(&client, ask_tool(&p, "node", ".node-version", "22"))
        .await
        .is_err());
}

/// A worker with no recipes: its profile PATH has a fake `mise` that only
/// records that it ran (when `mise`; a listing it answers with nothing and
/// does not record), and its fake nodenv has `versions`. Everything is under
/// the test directory; no real manager is reachable.
fn mise_agent(f: &Fx, versions: &[&str], mise: bool) -> Arc<Agent> {
    mise_agent_listing(f, versions, mise.then_some(""))
}

/// [`mise_agent`] whose fake `mise` lists `listing` for `ls-remote`
/// (`Some`), recording each listing in `mise-listed`.
fn mise_agent_listing(f: &Fx, versions: &[&str], listing: Option<&str>) -> Arc<Agent> {
    use belt::toolchain::profile::Profile;
    let state = f.state();
    std::fs::create_dir_all(state.join("toolchains")).unwrap();
    for dir in [state.clone(), state.join("toolchains")] {
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let base = std::fs::canonicalize(f.dir.path()).unwrap();
    let bin = base.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    if let Some(listing) = listing {
        let listed = if listing.is_empty() {
            "exit 91".to_string()
        } else {
            format!(
                "echo \"$2\" >> {:?}; printf '{listing}'; exit 0",
                base.join("mise-listed").to_str().unwrap()
            )
        };
        crate::common::write_executable(
            &bin.join("mise"),
            &format!(
                "#!/bin/sh\nif [ \"$1\" = ls-remote ]; then {listed}; fi\necho ran >> {:?}\nexit 91\n",
                base.join("mise-ran").to_str().unwrap()
            ),
        );
    }
    let root = base.join("nodenv");
    std::fs::create_dir_all(root.join("versions")).unwrap();
    for version in versions {
        let dir = root.join(format!("versions/{version}/bin"));
        std::fs::create_dir_all(&dir).unwrap();
        crate::common::write_executable(
            &dir.join("node"),
            &format!("#!/bin/sh\necho 'v{version}'\n"),
        );
    }
    let path = |name: &str| base.join(name).to_str().unwrap().to_string();
    let profile = Profile::load(
        &state,
        &[
            ("PATH".into(), path("bin")),
            ("HOME".into(), path("")),
            ("NODENV_ROOT".into(), path("nodenv")),
            ("HOMEBREW_PREFIX".into(), path("brew")),
            ("MISE_DATA_DIR".into(), path("user-mise")),
        ]
        .into(),
    )
    .unwrap();
    let mut cfg = f.cfg("boot-1");
    cfg.profile_fingerprint = profile.startup_report().profile_fingerprint;
    cfg.capability_profile = Some(Arc::new(profile));
    f.start_with(cfg)
}

fn mise_session() -> Session {
    Session {
        coordinator_id: CoordinatorId::nil(),
        coordinator_epoch: CoordinatorEpoch(1),
    }
}

/// A worker whose user has mise counts as able to serve a node version it
/// does not have: it answers with the same bundle, so placement takes it
/// (spec 22.1). A worker without mise is no candidate, and says how to get
/// mise. Resolving never runs mise.
#[test]
fn a_worker_with_the_users_mise_is_a_candidate_for_a_version_it_lacks() {
    let p = payload("exit 0");
    let ask = || ask_tool(&p, "node", ".node-version", "22.1.0");
    let Request::ResolveToolchains(asked) = ask() else {
        panic!()
    };
    let f = fx();
    let with = mise_agent(&f, &[], true);
    let Response::ResolveToolchains(answer) = with
        .handle(mise_session(), ask())
        .unwrap_or_else(|e| panic!("a worker with mise refused: {e:?}"))
    else {
        panic!()
    };
    assert_eq!(answer.bundle, asked.bundle);
    assert!(!f.dir.path().join("mise-ran").exists());
    let g = fx();
    let without = mise_agent(&g, &[], false);
    let refused = without
        .handle(mise_session(), ask())
        .expect_err("a worker without mise was a candidate");
    let said = format!("{refused:?}");
    assert!(said.contains("no mise"), "{said}");
    assert!(said.contains("brew install mise"), "{said}");
}

/// A range no install of the worker meets is resolved from what the user's
/// mise lists, to the highest stable version in it, as setup-* actions do
/// (spec 22.1); a second worker with mise serves that exact pick. Once belt
/// has installed a version in range, the same resident resolves the range to
/// it with no restart, though a newer one is listed. Nothing is installed by
/// resolving.
#[test]
fn a_range_is_resolved_from_the_users_mise_listing() {
    use belt::toolchain::{adapters, registry::Registry};
    let p = payload("exit 0");
    let f = fx();
    let agent = mise_agent_listing(
        &f,
        &["20.11.1"],
        Some("21.9.0\\n22.1.0\\n22.3.0\\n22.4.0-rc.1\\n22-dev\\n23.0.0\\n"),
    );
    let resolve = |agent: &Arc<Agent>, constraint: &str| match agent.handle(
        mise_session(),
        ask_tool(&p, "node", ".node-version", constraint),
    ) {
        Ok(Response::ResolveToolchains(r)) => Ok(r.bundle),
        Ok(other) => panic!("{other:?}"),
        Err(e) => Err(e),
    };
    let bundle = resolve(&agent, "22").unwrap_or_else(|e| panic!("{e:?}"));
    bundle.validate(&p.manifest_digest).unwrap();
    assert_eq!(bundle.evidence[0].concrete.to_string(), "22.3.0");
    // Nothing in range is listed: said, with what mise lists.
    let refused = resolve(&agent, "24").unwrap_err();
    assert!(
        refused
            .message
            .contains("mise lists no node version in >=24.0.0 <25.0.0-0"),
        "{}",
        refused.message
    );
    // Another worker with mise serves the exact version the first chose.
    let g = fx();
    let other = mise_agent(&g, &[], true);
    let Request::ResolveToolchains(mut asked) = ask_tool(&p, "node", ".node-version", "22") else {
        panic!()
    };
    asked.bundle = bundle.clone();
    let Response::ResolveToolchains(served) = other
        .handle(mise_session(), Request::ResolveToolchains(asked))
        .unwrap_or_else(|e| panic!("{e:?}"))
    else {
        panic!()
    };
    assert_eq!(served.bundle, bundle);
    // Belt installs 22.1.0 for something else: the range now resolves to it.
    let base = std::fs::canonicalize(f.dir.path()).unwrap();
    let profile = belt::toolchain::profile::Profile::load(
        &f.state(),
        &[
            ("PATH".into(), base.join("bin").to_str().unwrap().into()),
            ("HOME".into(), base.to_str().unwrap().into()),
        ]
        .into(),
    )
    .unwrap();
    let registry = Registry::load(&f.state(), &profile, Digest::of_bytes(b"any")).unwrap();
    let node = belt::toolchain::versions::ToolId::parse("node").unwrap();
    let request = registry
        .installer_request(&node, &"22.1.0".parse().unwrap())
        .unwrap();
    let toolchains = f.state().join("toolchains");
    let plan = adapters::plan(
        request.kind,
        &request.frozen,
        &request.tool,
        &request.evidence,
        &toolchains,
        &request.host,
    )
    .unwrap();
    struct Populate(adapters::InstallPlan);
    impl adapters::AdmittedExecutor for Populate {
        fn execute(
            &mut self,
            _: &adapters::CommandSpec,
        ) -> Result<adapters::CommandOutput, &'static str> {
            for (_, probe) in self.0.probes() {
                std::fs::create_dir_all(probe.program.parent().unwrap()).unwrap();
                crate::common::write_executable(&probe.program, "#!/bin/sh\necho v22.1.0\n");
            }
            Ok(adapters::CommandOutput {
                success: true,
                stdout: b"v22.1.0".to_vec(),
            })
        }
    }
    adapters::install_admitted(&plan, &toolchains, &mut Populate(plan.clone())).unwrap();
    let again = resolve(&agent, "22").unwrap_or_else(|e| panic!("{e:?}"));
    assert_eq!(again.evidence[0].concrete.to_string(), "22.1.0");
    assert!(!f.dir.path().join("mise-ran").exists());
    let listed = std::fs::read_to_string(f.dir.path().join("mise-listed")).unwrap();
    assert!(
        listed
            .lines()
            .all(|l| ["node", "python", "go", "ruby"].contains(&l)),
        "{listed}"
    );
}

/// Placement prefers a worker that already has the version: only where the
/// user's mise must install it does the forecast count an install (spec
/// 22.1). Neither forecast runs mise.
#[test]
fn a_forecast_counts_a_mise_install_only_where_the_version_is_missing() {
    use belt::toolchain::{contract::FrozenBundle, versions::*};
    let forecast = |agent: &Arc<Agent>| {
        let a = AttemptId::generate();
        let n = NodeId::parse("main").unwrap();
        let Response::Forecast(r) = agent
            .handle(
                mise_session(),
                Request::Forecast(ForecastRequest {
                    schema_version: SchemaVersion::CURRENT,
                    request_id: RequestId::generate(),
                    coordinator_epoch: CoordinatorEpoch(1),
                    workload: WorkloadPlan {
                        attempt_id: a.clone(),
                        plan_digest: Digest::of_bytes(b"plan"),
                        expansion_seq: 0,
                        nodes: vec![WorkloadNode {
                            node_id: n.clone(),
                            depends_on: vec![],
                            priority: 0,
                            weight: Some(1),
                            predicted_rss_bytes: Some(1),
                            predicted_runtime_ms: Some(5_000),
                            ci_history_key: None,
                            external_delay_ms: None,
                            ready_in_ms: Some(0),
                            concurrency: ConcurrencyLimits::default(),
                            correlation: Correlation {
                                attempt_id: a.clone(),
                                node_id: n,
                                ledger_entry: None,
                            },
                            shared_builder: None,
                        }],
                    },
                    pending: vec![],
                }),
            )
            .unwrap()
        else {
            panic!("a forecast answer")
        };
        r.target.assumptions.join("\n")
    };
    let mut p = payload("exit 0");
    p.commands[0].env.clear();
    let scope = Scope::project("");
    p.toolchains = Some(Box::new(
        FrozenBundle::seal_exact(
            FrozenToolchains::freeze(
                p.manifest_digest.clone(),
                Digest::of_bytes(b"parent"),
                scope.clone(),
                &[Declaration {
                    tool: ToolId::parse("node").unwrap(),
                    constraint: Constraint::parse("22.1.0").unwrap(),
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
    ));
    for (versions, installs) in [(&["22.1.0"][..], false), (&[][..], true)] {
        let f = fx();
        *f.host.tool_poll.lock().unwrap() = Some(None);
        let agent = mise_agent(&f, versions, true);
        agent
            .handle(mise_session(), submit_req(&AttemptId::generate(), &p))
            .unwrap();
        let said = forecast(&agent);
        assert_eq!(
            said.contains("toolchain installs"),
            installs,
            "node {versions:?}: {said}"
        );
        assert!(!f.dir.path().join("mise-ran").exists());
    }
}

/// The workspace's preparation runs with the task's activated toolchain
/// (spec 22.1): a worker whose node 22.1.0 is only in its version manager,
/// not on its bare PATH, prepares with that node first on the PATH, and the
/// identity of the activated node goes with it. Two tasks with the same
/// node share it; nothing is prepared before the toolchain is ready.
#[test]
fn the_workspace_is_prepared_with_the_activated_toolchain() {
    use belt::toolchain::{contract::FrozenBundle, versions::*};
    let node = |version: &str| {
        let p = payload("exit 0");
        let scope = Scope::project("");
        let mut p = p;
        p.commands[0].env.clear();
        p.toolchains = Some(Box::new(
            FrozenBundle::seal_exact(
                FrozenToolchains::freeze(
                    p.manifest_digest.clone(),
                    Digest::of_bytes(b"parent"),
                    scope.clone(),
                    &[Declaration {
                        tool: ToolId::parse("node").unwrap(),
                        constraint: Constraint::parse(version).unwrap(),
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
        ));
        p
    };
    let f = fx();
    let agent = mise_agent(&f, &["22.1.0"], false);
    let base = std::fs::canonicalize(f.dir.path()).unwrap();
    let managed = base.join("nodenv/versions/22.1.0/bin");
    for _ in 0..2 {
        let p = node("22.1.0");
        agent
            .handle(mise_session(), submit_req(&AttemptId::generate(), &p))
            .unwrap();
    }
    wait_for("both preparations", || {
        f.host.prepared_with.lock().unwrap().len() == 2
    });
    let seen = f.host.prepared_with.lock().unwrap().clone();
    let first = seen[0]
        .clone()
        .expect("prepared with the activated toolchain");
    let path = &first.env["PATH"];
    assert!(std::env::split_paths(path).any(|d| d == managed), "{path}");
    assert!(!first.identity.is_empty());
    assert_eq!(
        seen[1].as_ref(),
        Some(&first),
        "the same node, the same key"
    );
    // A toolchain that is not ready yet: the workspace is not prepared.
    let g = fx();
    *g.host.tool_poll.lock().unwrap() = Some(Some("no recipe".into()));
    let agent = mise_agent(&g, &[], true);
    let c = AttemptId::generate();
    agent
        .handle(mise_session(), submit_req(&c, &node("22.1.0")))
        .unwrap();
    wait_for("the toolchain to be asked for", || {
        g.host.calls().iter().any(|c| c.starts_with("tool_poll"))
    });
    g.wait_terminal(&c);
    assert!(
        !g.host.calls().iter().any(|c| c.starts_with("prepare")),
        "{:?}",
        g.host.calls()
    );
    // The reason is said as it is, not as the type that carries it.
    let failed = g.store().events_of(&c, "agent_prepare_failed").unwrap();
    assert_eq!(
        failed[0].payload["message"],
        "toolchain preparation failed: no recipe"
    );
}

/// run5: a loaded host answers `node -v` after the live 300ms probe deadline.
/// The worker measured node at startup, so resolving a task whose baseline is
/// that node is answered from the measured profile, with no probe per
/// question. Before, every question probed every tool, the late node became
/// unknown, and the worker refused with `proposal baseline mismatch`, which
/// the parent shows as `toolchain rust=stable unavailable`. A real version
/// change is still drift: the changed file is measured again and refused.
#[tokio::test]
async fn a_slow_tool_probe_does_not_make_resolution_refuse_the_worker() {
    use belt::toolchain::{contract::FrozenBundle, versions::*};
    let f = fx();
    let node = f.dir.path().join("node");
    let count = f.dir.path().join("node-calls");
    let write_node = |version: &str| {
        std::fs::write(
            &node,
            format!(
                "#!/bin/sh\necho call >> '{}'\n/bin/sleep 0.6\necho {version}\n",
                count.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&node, std::fs::Permissions::from_mode(0o755)).unwrap();
    };
    write_node("v22.23.5");
    let calls = || {
        std::fs::read_to_string(&count)
            .map(|s| s.lines().count())
            .unwrap_or(0)
    };
    let client = rustup_worker(&f, &["stable=1.100.0"]).await;
    let p = payload("exit 0");
    let scope = Scope::project("");
    let location = Location {
        path: "rust-toolchain".into(),
        first_line: 1,
        last_line: 1,
    };
    let node_id = ToolId::parse("node").unwrap();
    let bundle = FrozenBundle::seal_exact(
        FrozenToolchains::freeze(
            p.manifest_digest.clone(),
            Digest::of_bytes(b"parent"),
            scope.clone(),
            &[Declaration {
                tool: ToolId::parse("rust").unwrap(),
                constraint: Constraint::parse("stable").unwrap(),
                scope: scope.clone(),
                location: location.clone(),
            }],
            &[(node_id.clone(), location)],
            &[(
                node_id.clone(),
                VersionObservation::parse_for(&node_id, "v22.23.5"),
            )]
            .into(),
            MatchPolicy::Exact,
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(bundle.frozen.baseline.len(), 1);
    let ask = || {
        Request::ResolveToolchains(ResolveToolchainsRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: RequestId::generate(),
            bundle: bundle.clone(),
            requirements: Default::default(),
        })
    };
    let measured = calls();
    assert!(measured > 0, "startup measured node");
    for _ in 0..2 {
        let Response::ResolveToolchains(resolved) = call(&client, ask())
            .await
            .unwrap_or_else(|e| panic!("refused: {e:?}"))
        else {
            panic!()
        };
        assert_eq!(resolved.bundle.evidence[0].concrete.to_string(), "1.100.0");
    }
    assert_eq!(calls(), measured, "a question probed node");
    write_node("v23.0.0");
    assert!(
        call(&client, ask()).await.is_err(),
        "a changed node version was not refused"
    );
}

/// run5 (`activation_baseline_mismatch` under load): a task whose baseline
/// is the worker's npm runs although `npm --version` answers after the live
/// 300ms probe deadline. Admission and activation check the measured
/// profile, so a late probe is never a mismatch. A real version change is
/// still refused.
#[test]
fn a_slow_tool_probe_is_no_baseline_mismatch_at_activation() {
    use belt::toolchain::{contract::FrozenBundle, versions::*};
    let task = |npm: &str| {
        let mut p = payload("exit 0");
        p.commands[0].env.clear();
        let scope = Scope::project("");
        let location = Location {
            path: ".node-version".into(),
            first_line: 1,
            last_line: 1,
        };
        let npm_id = ToolId::parse("npm").unwrap();
        p.toolchains = Some(Box::new(
            FrozenBundle::seal_exact(
                FrozenToolchains::freeze(
                    p.manifest_digest.clone(),
                    Digest::of_bytes(b"parent"),
                    scope.clone(),
                    &[Declaration {
                        tool: ToolId::parse("node").unwrap(),
                        constraint: Constraint::parse("22.1.0").unwrap(),
                        scope,
                        location: location.clone(),
                    }],
                    &[(npm_id.clone(), location)],
                    &[(npm_id.clone(), VersionObservation::parse_for(&npm_id, npm))].into(),
                    MatchPolicy::Exact,
                )
                .unwrap(),
            )
            .unwrap(),
        ));
        p
    };
    let f = fx();
    let base = std::fs::canonicalize(f.dir.path()).unwrap();
    std::fs::create_dir_all(base.join("bin")).unwrap();
    crate::common::write_executable(
        &base.join("bin/npm"),
        "#!/bin/sh\n/bin/sleep 0.6\necho 10.9.9\n",
    );
    let agent = mise_agent(&f, &["22.1.0"], false);
    let p = task("10.9.9");
    assert_eq!(p.toolchains.as_ref().unwrap().frozen.baseline.len(), 1);
    let a = AttemptId::generate();
    agent
        .handle(mise_session(), submit_req(&a, &p))
        .unwrap_or_else(|e| panic!("refused at admission: {e:?}"));
    wait_for("the preparation", || {
        f.host.prepared_with.lock().unwrap().len() == 1
            || f.host.calls().iter().any(|c| c.starts_with("prepare"))
    });
    assert!(
        f.host.prepared_with.lock().unwrap()[0].is_some(),
        "prepared without the activated toolchain"
    );
    // npm now says another version: that is a mismatch.
    let g = fx();
    let base = std::fs::canonicalize(g.dir.path()).unwrap();
    std::fs::create_dir_all(base.join("bin")).unwrap();
    crate::common::write_executable(&base.join("bin/npm"), "#!/bin/sh\necho 10.9.9\n");
    let agent = mise_agent(&g, &["22.1.0"], false);
    crate::common::write_executable(&base.join("bin/npm"), "#!/bin/sh\necho 11.0.0\n");
    assert!(agent
        .handle(
            mise_session(),
            submit_req(&AttemptId::generate(), &task("10.9.9"))
        )
        .is_err());
}

// ------------------------------------------------- service containers

/// The directory of a `docker` whose engine answers, or `None`. With
/// `BELT_REQUIRE_DOCKER=1` (the Linux CI) a missing engine is a failure.
fn docker_dir() -> Option<&'static str> {
    let found = ["/usr/bin", "/usr/local/bin", "/opt/homebrew/bin"]
        .into_iter()
        .find(|dir| {
            let docker = Path::new(dir).join("docker");
            docker.is_file() && docker_ok(&docker, &["info", "--format", "{{.ID}}"])
        });
    if found.is_none() {
        assert_ne!(
            std::env::var("BELT_REQUIRE_DOCKER").as_deref(),
            Ok("1"),
            "BELT_REQUIRE_DOCKER=1 and no Docker engine answers"
        );
        eprintln!("no Docker engine answers; the service container test is not verified");
    }
    found
}

/// Run docker with a deadline; whether it succeeded.
fn docker_ok(docker: &Path, args: &[&str]) -> bool {
    docker_out(docker, args).is_some()
}

fn docker_out(docker: &Path, args: &[&str]) -> Option<String> {
    let mut child = std::process::Command::new(docker)
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .ok()?;
    let end = Instant::now() + Duration::from_secs(300);
    loop {
        match child.try_wait() {
            Ok(Some(status)) if status.success() => break,
            Ok(Some(_)) => return None,
            Ok(None) if Instant::now() < end => std::thread::sleep(Duration::from_millis(20)),
            _ => {
                // The child this function spawned, never an inferred pid.
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
    let mut out = String::new();
    std::io::Read::read_to_string(&mut child.stdout.take()?, &mut out).ok()?;
    Some(out)
}

/// The containers labelled with this test's worker; on drop, whatever of
/// them is left is removed (only those: the label is the test's own).
struct Labelled {
    docker: PathBuf,
    worker: String,
}

impl Labelled {
    fn ids(&self) -> Vec<String> {
        let filter = format!("label=belt.worker={}", self.worker);
        docker_out(
            &self.docker,
            &["ps", "-aq", "--no-trunc", "--filter", &filter],
        )
        .expect("docker ps answers")
        .lines()
        .map(str::to_string)
        .collect()
    }
}

impl Drop for Labelled {
    fn drop(&mut self) {
        let filter = format!("label=belt.worker={}", self.worker);
        let Some(out) = docker_out(
            &self.docker,
            &["ps", "-aq", "--no-trunc", "--filter", &filter],
        ) else {
            return;
        };
        for id in out.lines().filter(|l| l.len() == 64) {
            let _ = docker_ok(&self.docker, &["rm", "-f", "--", id]);
        }
    }
}

const SERVICE_IMAGE: &str = "redis:7-alpine";

fn service_workflow(step: &str) -> String {
    format!(
        "on: push\njobs:\n  db:\n    runs-on: ubuntu-latest\n    services:\n      cache:\n        image: {SERVICE_IMAGE}\n    steps:\n      - run: {step}\n"
    )
}

/// A task with a service container: its container carries the worker's
/// labels; a supervisor killed while the step runs leaves it, and the worker
/// removes it once the attempt is settled. A task that ends normally leaves
/// none, and no pending record either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_service_container_of_a_killed_supervisor_is_removed_by_the_worker() {
    let Some(dir) = docker_dir() else {
        return;
    };
    let docker = Path::new(dir).join("docker");
    // Pulled first: the waits below are for belt, not for the registry.
    assert!(
        docker_ok(&docker, &["image", "inspect", SERVICE_IMAGE])
            || docker_ok(&docker, &["pull", "--quiet", SERVICE_IMAGE]),
        "pull {SERVICE_IMAGE}"
    );
    let id = AttemptId::generate();
    let worker = format!(
        "w-svc-{}",
        id.as_str()[id.as_str().len() - 10..].to_lowercase()
    );
    let labelled = Labelled {
        docker: docker.clone(),
        worker: worker.clone(),
    };
    let path = format!("/usr/bin:/bin:{dir}");
    let ci = ci_fx_with(&service_workflow("sleep 60"), fx_named(&worker), &path);
    let c = ci.f.connect_ci(&ci.agent).await;
    let state = ci.f.state();

    let a = AttemptId::generate();
    submit(&c, &a, &ci.payload("db")).await;
    // Waited for until the step's process is recorded, not only its launch
    // intent. A supervisor killed in between leaves a child nobody recorded
    // (`/bin/sh`, whose environment macOS hides), so recovery keeps the
    // attempt while any hidden orphan that started after the intent runs
    // (task-traffic-controller's `lineage`): on a busy machine new ones keep
    // appearing, and that is not what this test is about.
    let end = Instant::now() + Duration::from_secs(180);
    while !ci
        .f
        .store()
        .launches(&a)
        .unwrap()
        .iter()
        .any(|(n, _, identity)| n.to_string() == "step-0" && identity.is_some())
    {
        assert!(Instant::now() < end, "the step did not start");
        std::thread::sleep(Duration::from_millis(50));
    }
    let ids = labelled.ids();
    assert_eq!(ids.len(), 1, "one service container: {ids:?}");
    let attempt = docker_out(
        &docker,
        &[
            "inspect",
            "-f",
            "{{index .Config.Labels \"belt.attempt\"}}",
            &ids[0],
        ],
    )
    .unwrap();
    assert_eq!(attempt.trim(), a.as_str());
    assert!(belt::worker::service_containers::is_marked(
        &state,
        a.as_str()
    ));

    // The supervisor, and only it, is killed: nothing takes the container
    // down. The agent that starts again settles the attempt and sweeps.
    ci.agent.shutdown();
    ci.f.kill_supervisors(&a);
    wait_for("the supervisor to die", || ci.f.supervisors(&a).is_empty());
    assert_eq!(labelled.ids(), ids, "the container outlives its supervisor");
    let agent = ci.f.start("boot-a");
    assert_eq!(ci.f.wait_terminal(&a), Outcome::Interrupted);
    // The sweep runs off the tick, on the thread a tick hands it to.
    wait_for("the container to be removed", || {
        agent.tick();
        labelled.ids().is_empty()
    });
    // The record stays for one more sweep a minute later (a `docker run`
    // still in flight may create a container after the first), with the
    // first success written into it (`service_containers::settle`).
    let record = belt::worker::service_containers::pending_dir(&state).join(a.as_str());
    wait_for("the first success to be recorded", || {
        agent.tick();
        std::fs::read_to_string(&record).is_ok_and(|t| t.split_whitespace().count() == 2)
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_service_task_that_ends_normally_leaves_no_container() {
    let Some(dir) = docker_dir() else {
        return;
    };
    let docker = Path::new(dir).join("docker");
    assert!(
        docker_ok(&docker, &["image", "inspect", SERVICE_IMAGE])
            || docker_ok(&docker, &["pull", "--quiet", SERVICE_IMAGE]),
        "pull {SERVICE_IMAGE}"
    );
    let id = AttemptId::generate();
    let worker = format!(
        "w-svc-{}",
        id.as_str()[id.as_str().len() - 10..].to_lowercase()
    );
    let labelled = Labelled {
        docker,
        worker: worker.clone(),
    };
    let path = format!("/usr/bin:/bin:{dir}");
    let ci = ci_fx_with(&service_workflow("echo ok"), fx_named(&worker), &path);
    let c = ci.f.connect_ci(&ci.agent).await;
    let a = AttemptId::generate();
    submit(&c, &a, &ci.payload("db")).await;
    let end = Instant::now() + Duration::from_secs(180);
    while ci.f.rec(&a).termination.is_none() {
        assert!(Instant::now() < end, "the attempt did not end");
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(ci.f.wait_terminal(&a), Outcome::Succeeded);
    assert!(labelled.ids().is_empty(), "{:?}", labelled.ids());
    // The record is swept once with nothing to remove and kept for the
    // second pass a minute later (`service_containers::settle`).
    let record = belt::worker::service_containers::pending_dir(&ci.f.state()).join(a.as_str());
    wait_for("the first sweep to succeed", || {
        ci.agent.tick();
        std::fs::read_to_string(&record).is_ok_and(|t| t.split_whitespace().count() == 2)
    });
}

/// The tick sweeps ended attempts on its first pass and on the pass after
/// an attempt ended, and otherwise once an interval: an idle worker does
/// not sweep (and collect, and write its database) every few seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tick_sweeps_ended_attempts_first_after_an_end_and_then_once_an_interval() {
    let f = fx();
    let mut cfg = f.cfg("boot-a");
    cfg.housekeeping_every_ms = 1_500;
    let agent = f.start_with(cfg);
    let c = f.connect(&agent).await;
    let a = AttemptId::generate();
    submit(&c, &a, &payload("echo x")).await;
    assert_eq!(f.wait_terminal(&a), Outcome::Succeeded);
    wait_for("the supervisor exits", || f.supervisors(&a).is_empty());
    let pending = f
        .state()
        .join("attempts")
        .join(a.as_str())
        .join("cleanup-pending");
    // The watcher of the attempt cleaned it after its end (the spec is gone
    // and its mark with it), so no cleanup of it comes after the ticks below.
    let spec = pending.with_file_name("supervise.json");
    wait_for("the watcher's cleanup", || {
        !spec.exists() && !pending.exists()
    });
    // The attempt just ended: this tick sweeps.
    std::fs::create_dir_all(pending.parent().unwrap()).unwrap();
    std::fs::write(&pending, b"").unwrap();
    agent.tick();
    assert!(!pending.exists(), "the tick after an end sweeps");
    // Within the interval and nothing ended: no sweep.
    std::fs::write(&pending, b"").unwrap();
    let swept = Instant::now();
    agent.tick();
    agent.tick();
    if swept.elapsed() < Duration::from_millis(1_500) {
        assert!(pending.exists(), "no sweep within the interval");
    }
    // Once the interval passed, the next tick sweeps.
    std::thread::sleep(Duration::from_millis(1_600));
    agent.tick();
    assert!(!pending.exists(), "the interval passed");
    // A new agent sweeps on its first tick.
    std::fs::write(&pending, b"").unwrap();
    drop(c);
    agent.shutdown();
    drop(agent);
    let mut cfg = f.cfg("boot-a");
    cfg.housekeeping_every_ms = 3_600_000;
    let again = f.start_with(cfg);
    again.tick();
    assert!(!pending.exists(), "the first tick sweeps");
}
