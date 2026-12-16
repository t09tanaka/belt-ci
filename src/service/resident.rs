//! Single-owner runtime with durable acceptance and independent local/remote delivery.
use crate::config::allowed_repos::{AllowedRepos, Denied};
use crate::config::runtime::{WorkerInputs, WorkerTarget};
use crate::config::ResolvedConfig;
use crate::coordinator::{Coordinator, TaskSpec};
use crate::ids::*;
use crate::platform::wall_ms;
use crate::protocol::{connect, ClientConfig, Io};
use crate::results::{CollectConfig, ResultStore};
use crate::scheduler::measured::MeasuredCosts;
use crate::state::{AttemptState, Observation, Receipts, Termination};
use crate::storage::CoordinatorStore;
use crate::worker::{agent::Agent, serve::serve_local_connection};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot, watch, Mutex, Semaphore};
use tokio::task::JoinSet;

mod artifact_pace;
mod ci_runs;
mod delivery;
mod early_wake;
pub(crate) use delivery::DELIVERY_FAILED_EVENT;
mod input_retention;
mod remote;
mod result_retention;
mod retry_flights;
mod run_pruning;

pub const MAX_REQUEST_BYTES: usize = 262_144;
const IO_TIMEOUT: Duration = Duration::from_secs(5);
/// The longest wait between two passes of result collection while there is
/// nothing to collect and no live log to follow (a change of a run, a task or
/// an attempt ends it at once).
const COLLECT_IDLE_WAIT: Duration = Duration::from_secs(1);
/// The least time between the beginnings of a tick and a tick woken early
/// by new work to place. A tick asks every attached worker what it holds,
/// so this caps those questions at four a second even when tasks are let
/// in all the time (twenty per worker per heartbeat of 5 s instead of
/// one), while a task waits a quarter of a second at most to be placed.
const DISPATCH_GAP: Duration = Duration::from_millis(250);

/// All paths and worker identity/environment come from the bootstrap caller.
pub struct Inputs {
    pub state_dir: PathBuf,
    pub worker: WorkerInputs,
    pub collection_interval: Duration,
    pub collection: CollectConfig,
}

/// Private, versioned IPC. Clients capture into the configured private parent stores.
/// SubmitCaptured durably queues that immutable input; legacy Submit accepts prepositioned
/// local sources only and explicitly refuses secret-bearing tasks.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub schema_version: u32,
    pub cluster_id: ClusterId,
    pub owner_token: String,
    pub operation: Operation,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    EnvReport {
        worker: WorkerId,
    },
    ResolveToolchains {
        bundle: crate::toolchain::contract::FrozenBundle,
        requirements: crate::toolchain::capability::ExecutionRequirements,
    },
    /// Whether some worker can run the workspace's preparation (spec 22.1).
    CheckPreparation {
        requirements: crate::toolchain::capability::ExecutionRequirements,
    },
    /// One look at a warm-up on one worker (`workers sync`); the first look
    /// starts it. Asked again with the same `sync_id` until nothing is pending.
    EnvSync {
        worker: WorkerId,
        sync_id: crate::ids::RequestId,
        tools: Vec<crate::wire::ToolRequirement>,
    },
    Estimate {
        query: super::estimate::Query,
    },
    EstimateTask {
        task_id: TaskId,
    },
    /// `ci plan --placement`: which attached members a placement would give
    /// each of these tasks (not submitted) to, and why not. Read-only. A
    /// resident older than this operation cannot read the request and
    /// closes the connection.
    PlacementPreview {
        tasks: Vec<(String, crate::coordinator::TaskSpec)>,
    },
    Cancel {
        target: super::completion::Target,
        expected_control_revision: u64,
        request_id: String,
    },
    Retry {
        target: super::completion::Target,
        expected_control_revision: u64,
        request_id: String,
    },
    Ping,
    Health,
    /// Re-read private registrations. An unchanged worker keeps its connection.
    ReloadWorkers,
    ListWorkers {
        names: Vec<WorkerId>,
    },
    /// `workers forget`: the user declared an ephemeral worker gone. Refused
    /// for a persistent worker and for one that is connected. A resident
    /// older than this operation cannot read the request and closes the
    /// connection.
    ForgetWorker {
        worker: WorkerId,
    },
    /// Which binary this resident runs and what it offers and requires of a
    /// worker in `hello`. A resident older than this operation cannot read
    /// the request and closes the connection.
    Build,
    Submit {
        run_id: RunId,
        source_id: SourceId,
        tasks: Vec<(TaskId, TaskSpec)>,
        /// Where the run was thrown from; a request without it is a run
        /// with no recorded origin.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin: Option<super::run_origin::RunOrigin>,
    },
    SubmitCaptured {
        run_id: RunId,
        source_id: SourceId,
        tasks: Vec<(TaskId, TaskSpec)>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin: Option<super::run_origin::RunOrigin>,
    },
    Task {
        task_id: TaskId,
    },
    Query {
        query: super::query::Query,
    },
    /// Keep what became of the GitHub status of a run (posted by the caller,
    /// on the parent). The record holds no credential.
    RecordStatus {
        run_id: RunId,
        record: crate::ci::status::Record,
    },
    Shutdown,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Attempt {
    pub attempt_id: AttemptId,
    pub state: AttemptState,
    pub observation: Observation,
    pub termination: Option<Termination>,
    pub receipts: Receipts,
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Reply {
    EnvReport {
        environment: crate::toolchain::envdiff::EnvReport,
    },
    ResolvedToolchains {
        bundle: crate::toolchain::contract::FrozenBundle,
    },
    PreparationChecked,
    EnvSync {
        results: Vec<crate::wire::ToolSyncResult>,
    },
    Estimate {
        estimate: super::estimate::Estimate,
    },
    Placement {
        placement: crate::ci::placement::Placement,
    },
    RetryAccepted {
        receipt: super::completion::RetryReceipt,
    },
    Cancelled {
        snapshot: super::completion::Snapshot,
    },
    ControlError {
        error: crate::error::ApiError,
    },
    Ready {
        epoch: CoordinatorEpoch,
    },
    WorkersListed {
        observations: BTreeMap<WorkerId, (bool, Option<String>)>,
        #[serde(default)]
        resources: BTreeMap<WorkerId, crate::coordinator::WorkerResources>,
    },
    WorkersReloaded {
        /// The workers this request started dialing.
        connecting: Vec<String>,
    },
    WorkerForgotten {
        /// Whether an identity was recorded for the worker and is retired now.
        identity_retired: bool,
        /// The attempts that were ended, oldest first.
        ended: Vec<AttemptId>,
    },
    Build {
        /// SHA-256 of the executable, read when the resident started.
        binary_sha256: String,
        features: Vec<String>,
        required_features: Vec<String>,
    },
    Health {
        cluster_id: ClusterId,
        coordinator_id: CoordinatorId,
        worker_id: WorkerId,
        epoch: CoordinatorEpoch,
        ready: bool,
        process: super::macos::RunningIdentity,
    },
    Accepted {
        run_id: RunId,
    },
    Task {
        attempts: Vec<Attempt>,
    },
    Query {
        response: super::query::Response,
    },
    QueryError {
        code: crate::error::ErrorCode,
        message: String,
    },
    Stopping,
    Error {
        message: String,
    },
}

/// The CI-run loop of a resident on its own: one pass per `cadence`, and
/// one soon after a commit changed work. For the integration tests, which
/// open a coordinator without a whole resident.
#[doc(hidden)]
pub async fn ci_run_passes(
    coordinator: Arc<Coordinator>,
    state: PathBuf,
    cadence: Duration,
    stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    ci_runs::run(coordinator, state, cadence, 1, stop).await
}

/// The digest of this process's executable, read once. The resident begins
/// reading it when it starts (on a thread of its own: startup does not wait
/// for it), so a binary replaced on disk later does not change it.
pub(crate) fn own_build() -> Option<&'static str> {
    static BUILD: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    BUILD
        .get_or_init(|| {
            let executable = std::env::current_exe().ok()?;
            super::worker_service::sha256_file(&executable).ok()
        })
        .as_deref()
}

fn build_reply(build: Option<&str>) -> Reply {
    match build {
        Some(digest) => Reply::Build {
            binary_sha256: digest.to_string(),
            features: crate::protocol::session::offered_features(),
            required_features: crate::protocol::session::required_features(),
        },
        None => Reply::Error {
            message: "the resident could not read its own executable".into(),
        },
    }
}

/// No store is exposed: callers only receive socket credentials.
#[derive(Clone)]
pub struct Client {
    socket: PathBuf,
    cluster_id: ClusterId,
    owner_token: String,
}
/// Tell the coordinator which workers it may place on, connected or not
/// ([`known_workers`]): read at start and on every reload.
fn configure_workers(
    coordinator: &crate::coordinator::Coordinator,
    local: &WorkerId,
    config: &crate::config::resolve::ResolvedConfig,
    worker: &crate::storage::WorkerStore,
) {
    let registered: Vec<&str> = config.workers.iter().map(|w| w.id.as_str()).collect();
    if let Some(workers) = configured_set(local, &registered, worker.members()) {
        coordinator.set_configured_workers(workers);
    }
}

/// The set to hand the coordinator, or `None` to keep the one it has: a group
/// list that cannot be read would shrink the set and fail the tasks only a
/// member could run as unplaceable, so it is said and the old set stays.
fn configured_set<E: std::fmt::Display>(
    local: &WorkerId,
    registered: &[&str],
    members: Result<Vec<(String, String)>, E>,
) -> Option<std::collections::BTreeSet<WorkerId>> {
    match members {
        Ok(members) => Some(known_workers(local, registered, &members)),
        Err(e) => {
            eprintln!("the group member list cannot be read; the known workers are unchanged: {e}");
            None
        }
    }
}

/// The workers a CI task must have been looked at on before it fails as
/// unplaceable: the local one, every registered remote one (`registered`),
/// and every member of the group this worker recorded (`members`, name and
/// coordinator id), so that a member that is down keeps the task waiting.
pub(crate) fn known_workers(
    local: &WorkerId,
    registered: &[&str],
    members: &[(String, String)],
) -> std::collections::BTreeSet<WorkerId> {
    let mut workers: std::collections::BTreeSet<WorkerId> = registered
        .iter()
        .copied()
        .chain(members.iter().map(|(name, _)| name.as_str()))
        .filter_map(|id| WorkerId::parse(id).ok())
        .collect();
    workers.insert(local.clone());
    workers
}

fn submit_count_is_valid(tasks: &[(TaskId, TaskSpec)]) -> bool {
    let discovery = tasks
        .iter()
        .filter(|(_, spec)| {
            spec.ci
                .as_ref()
                .is_some_and(|ci| crate::wire::is_discovery_task(&ci.task))
        })
        .count();
    let jobs = tasks.len() - discovery;
    (1..=64).contains(&jobs) && discovery <= jobs
}

impl Operation {
    fn requires_toolchains(&self) -> bool {
        match self {
            Self::ResolveToolchains { .. } | Self::CheckPreparation { .. } => true,
            Self::Submit { tasks, .. } | Self::SubmitCaptured { tasks, .. } => {
                tasks.iter().any(|(_, spec)| spec.toolchains.is_some())
            }
            _ => false,
        }
    }
    /// A run of CI tasks: a resident that does not know them must refuse the
    /// request, not read the tasks as tasks without commands.
    fn requires_discovery(&self) -> bool {
        match self {
            Self::Submit { tasks, .. } | Self::SubmitCaptured { tasks, .. } => {
                tasks.iter().any(|(_, spec)| {
                    spec.ci
                        .as_ref()
                        .is_some_and(|ci| crate::wire::requires_discovery_feature(&ci.task))
                })
            }
            _ => false,
        }
    }
    fn requires_ci(&self) -> bool {
        match self {
            Self::Submit { tasks, .. } | Self::SubmitCaptured { tasks, .. } => {
                tasks.iter().any(|(_, spec)| spec.ci.is_some())
            }
            _ => false,
        }
    }
    fn requires_capabilities(&self) -> bool {
        match self {
            Self::Submit { tasks, .. } | Self::SubmitCaptured { tasks, .. } => {
                tasks.iter().any(|(_, spec)| !spec.requirements.is_empty())
            }
            _ => false,
        }
    }
}
impl Client {
    /// Load credentials without taking writable coordinator ownership.
    /// The expected cluster is supplied by the caller, never inferred from a token.
    pub fn load(state: &Path, cluster_id: ClusterId) -> anyhow::Result<Self> {
        check_private_dir(state)?;
        let ipc = state.join("parent");
        check_private_dir(&ipc)?;
        let mut file = secure_file(&ipc.join("owner.token"), false)?;
        let mut token = String::new();
        Read::by_ref(&mut file)
            .take(65)
            .read_to_string(&mut token)?;
        anyhow::ensure!(
            token.len() == 64
                && token
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
            "invalid owner token"
        );
        let socket = ipc.join("request.sock");
        let meta = std::fs::symlink_metadata(&socket)?;
        use std::os::unix::fs::FileTypeExt;
        anyhow::ensure!(
            meta.file_type().is_socket() && meta.uid() == uid() && meta.mode() & 0o077 == 0,
            "unsafe owner socket"
        );
        Ok(Self {
            socket,
            cluster_id,
            owner_token: token,
        })
    }

    pub async fn query(
        &self,
        query: super::query::Query,
    ) -> Result<super::query::Response, super::query::Error> {
        use super::query::Error;
        use crate::error::ErrorCode;
        match self
            .request(Operation::Query { query })
            .await
            .map_err(|e| Error::new(ErrorCode::CommunicationUnknown, e))?
        {
            Reply::Query { response } => Ok(response),
            Reply::QueryError { code, message } => Err(Error::new(code, message)),
            Reply::Error { message } => Err(Error::new(ErrorCode::CommunicationUnknown, message)),
            _ => Err(Error::new(ErrorCode::Internal, "unexpected query response")),
        }
    }
    pub fn socket_path(&self) -> &Path {
        &self.socket
    }
    pub fn cluster_id(&self) -> &ClusterId {
        &self.cluster_id
    }
    pub async fn request(&self, operation: Operation) -> anyhow::Result<Reply> {
        let mut stream = tokio::time::timeout(IO_TIMEOUT, UnixStream::connect(&self.socket))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "parent connect timeout"))??;
        let response_timeout = if matches!(&operation, Operation::SubmitCaptured { .. }) {
            Duration::from_secs(300)
        } else if matches!(
            &operation,
            Operation::EnvReport { .. } | Operation::PlacementPreview { .. }
        ) {
            Duration::from_secs(65)
        } else {
            IO_TIMEOUT
        };
        let request = Request {
            schema_version: if operation.requires_discovery() {
                6
            } else if operation.requires_ci() {
                5
            } else if operation.requires_toolchains() {
                4
            } else if operation.requires_capabilities() {
                3
            } else {
                2
            },
            cluster_id: self.cluster_id.clone(),
            owner_token: self.owner_token.clone(),
            operation,
        };
        write_message(&mut stream, &request).await?;
        Ok(read_message_with_timeout(&mut stream, response_timeout).await?)
    }
}

struct CapturedInputs {
    #[cfg(test)]
    retention_test: input_retention::TestControl,
    /// The resident's hold on its transfers: deliveries hold it shared (the
    /// deliveries to several workers run at once), a retry alone (behind
    /// the deliveries in front of it). See `forward::Local`.
    transfer: Arc<tokio::sync::RwLock<()>>,
    /// The export slot: one bundle is made at a time, so two deliveries
    /// that need the same one make it once (`forward::with_bundles`).
    exports: Arc<super::forward::BundleExports>,
    retries: Arc<retry_flights::RetryFlights>,
    sources: crate::source::SourceStore,
    vault: crate::secrets::vault::Vault,
    key_path: std::path::PathBuf,
    env: std::collections::BTreeMap<String, String>,
    parent_state: std::path::PathBuf,
    local_worker: WorkerId,
}

impl CapturedInputs {
    // Keep only the path: a switch discards the previous group key.
    fn current_key(&self) -> crate::secrets::Result<crate::secrets::key::ClusterKey> {
        crate::secrets::key::load(&self.key_path)
    }

    /// Validate the original run binding and retained bundle without capture.
    fn validate_retry(
        &self,
        prepared: &crate::storage::PreparedRetry,
    ) -> crate::storage::Result<bool> {
        use crate::storage::StorageError;
        let run = &prepared.run_id;
        let id = crate::source::classify::ci_id_of(&prepared.source_id)
            .ok_or_else(|| StorageError::Invalid("invalid retained source".into()))?;
        let unavailable =
            || StorageError::Immutable("retained source unavailable; submit a new run".into());
        // A read that failed keeps its cause after the same top line, so a
        // disk or schema fault is not mistaken for a retention deletion.
        let because = |cause: &dyn std::fmt::Display| retained_source_unavailable(cause);
        if self
            .sources
            .source_of_run(run)
            .map_err(|e| because(&format!("{e:#}")))?
            .as_deref()
            != Some(&id)
        {
            return Err(unavailable());
        }
        let manifest = self
            .sources
            .manifest(&id)
            .map_err(|e| because(&format!("{e:#}")))?
            .ok_or_else(unavailable)?;
        for retained in self
            .sources
            .closure(&manifest)
            .map_err(|e| because(&format!("{e:#}")))?
        {
            crate::source::store::verify_manifest(&retained)
                .map_err(|e| because(&format!("{e:#}")))?;
            // (one look at the store for the whole manifest: one lock and
            // one connection to its index, not two of each per file; a file
            // the store holds with that size is a file it has)
            let entries = &retained.object_manifest.entries;
            let sizes = self
                .sources
                .blob_sizes(entries.iter().map(|e| e.hash.as_str()));
            if entries
                .iter()
                .zip(sizes)
                .any(|(entry, size)| size != Some(entry.size))
            {
                return Err(unavailable());
            }
        }
        let digest = Digest::parse(&manifest.manifest_digest)
            .or_else(|_| Digest::parse(&format!("sha256:{}", manifest.manifest_digest)))
            .map_err(|e| because(&format!("manifest digest: {e}")))?;
        if prepared.manifest_digest != digest {
            return Err(unavailable());
        }
        if prepared.in_place {
            let b = crate::workspace::in_place::load(
                &self.parent_state,
                run,
                &prepared.source_id,
                &digest,
                &self.local_worker,
            )
            .map_err(|e| because(&format!("in-place binding: {}", e.message)))?;
            let paths = manifest
                .secret_files
                .iter()
                .map(|s| s.path.display())
                .collect::<Vec<_>>();
            crate::workspace::in_place::read_secrets(&b, &self.env, &paths).map_err(|e| {
                eprintln!("retry: the in-place secrets cannot be read: {}", e.message);
                StorageError::SecretUnavailable
            })?;
            return Ok(false);
        }
        self.vault
            .load(
                run,
                &manifest.secret_files,
                &self.current_key().map_err(|e| {
                    eprintln!("retry: the group key cannot be read: {e}");
                    StorageError::SecretUnavailable
                })?,
            )
            .map_err(|e| {
                eprintln!("retry: the retained secret bundle cannot be read: {e}");
                StorageError::SecretUnavailable
            })?;
        Ok(!manifest.secret_files.is_empty())
    }
}

/// The commit and the secret file names (never their values) of a run, from
/// its source manifest, for the audit log.
fn audit_run_source(sources: crate::source::SourceStore) -> crate::audit::follow::RunSource {
    Arc::new(move |run: &str| {
        let manifest = RunId::parse(run)
            .ok()
            .and_then(|run| sources.source_of_run(&run).ok().flatten())
            .and_then(|id| sources.manifest(&id).ok().flatten());
        match manifest {
            Some(m) => (
                m.execution_commit.clone(),
                m.secret_files.iter().map(|s| s.path.display()).collect(),
            ),
            None => (None, Vec::new()),
        }
    })
}

pub struct Resident {
    remote_config: Arc<ResolvedConfig>,
    /// Where the private registration is re-read from on a reload.
    remote_env: BTreeMap<String, String>,
    dial: remote::Dial,
    coordinator: Arc<Coordinator>,
    files: Arc<ResultStore>,
    agent: Arc<Agent>,
    sources: crate::source::SourceStore,
    captured: Arc<CapturedInputs>,
    worker_client: crate::protocol::Client,
    worker_timeout: Duration,
    worker_link: Arc<dyn crate::coordinator::WorkerLink>,
    input_gate: Arc<crate::coordinator::InputGate>,
    worker_id: WorkerId,
    listener: UnixListener,
    worker_connection: tokio::task::JoinHandle<
        Result<crate::worker::serve::ConnectionEnd, crate::worker::serve::ServeError>,
    >,
    agent_listener: super::worker::AgentListener,
    agent_permits: Arc<Semaphore>,
    client: Client,
    heartbeat: Duration,
    collection_interval: Duration,
    collection: CollectConfig,
    retention_days: u32,
    state_root: Arc<StateRoot>,
    _token_file: File,
}

/// The state directory this owner opened at startup. The open handle keeps
/// its inode from being reused, so device and inode identify it for as long
/// as the owner runs.
struct StateRoot {
    path: PathBuf,
    dir: File,
}
impl StateRoot {
    fn open(path: &Path) -> io::Result<Self> {
        let dir = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(path)?;
        Ok(Self {
            path: path.to_path_buf(),
            dir,
        })
    }
    /// False once the path no longer names the directory opened at startup:
    /// it was removed, or something else took its name. An owner without its
    /// directory can reach neither its clients nor its durable work. A read
    /// that fails for another reason proves nothing and keeps the owner.
    fn present(&self) -> bool {
        let Ok(held) = self.dir.metadata() else {
            return true;
        };
        match std::fs::symlink_metadata(&self.path) {
            Ok(now) => now.dev() == held.dev() && now.ino() == held.ino(),
            Err(e) => !matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
            ),
        }
    }
}

struct StartupParts {
    coordinator: Arc<Coordinator>,
    files: Arc<ResultStore>,
    sources: crate::source::SourceStore,
    captured: Arc<CapturedInputs>,
    agent: Arc<Agent>,
    token_file: File,
    state_root: StateRoot,
    socket: PathBuf,
    token: String,
    worker_id: WorkerId,
    cluster: ClusterId,
    heartbeat: Duration,
    worker_timeout: Duration,
    collection_interval: Duration,
    collection: CollectConfig,
    retention_days: u32,
}
impl StartupParts {
    fn prepare(
        config: ResolvedConfig,
        inputs: Inputs,
        binding: Option<(ClusterId, CoordinatorId)>,
    ) -> anyhow::Result<Self> {
        // The combined resident runs a worker on `worker.state_dir`. Before
        // anything is created: an ephemeral worker's state is never taken
        // over, and nothing is written into it.
        super::worker::ephemeral::refuse_marked(&inputs.worker.state_dir)?;
        private_dir(&inputs.state_dir)?;
        // Refuse symlinked existing state entries before storage follows them.
        reject_symlinks(&inputs.state_dir)?;
        let state_root = StateRoot::open(&inputs.state_dir)?;
        let settings = config.runtime_settings()?;
        let store = CoordinatorStore::open_bound(&inputs.state_dir, wall_ms(), binding)?;
        private_dir(&inputs.state_dir.join("parent"))?;
        let costs: Arc<dyn crate::scheduler::CostModel> =
            MeasuredCosts::open(&inputs.state_dir.join("parent/stats"), inputs.collection)
                .map(|costs| Arc::new(costs) as Arc<dyn crate::scheduler::CostModel>)
                .unwrap_or_else(|_| Arc::new(crate::scheduler::UnknownCosts));
        let coordinator = Arc::new(settings.start_coordinator(store, costs)?);
        // A download is answered chunk after chunk by a task of its own, not
        // one pass per tick (spec 25.10).
        coordinator.enable_download_streams();
        let files = Arc::new(ResultStore::open(&inputs.state_dir.join("results"))?);
        let ipc = inputs.state_dir.join("parent");
        private_dir(&ipc)?;
        let token_path = ipc.join("owner.token");
        let mut token_file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(token_path)?;
        anyhow::ensure!(
            token_file.metadata()?.is_file()
                && token_file.metadata()?.nlink() == 1
                && token_file.metadata()?.uid() == uid()
                && token_file.metadata()?.permissions().mode() & 0o077 == 0,
            "unsafe owner token"
        );
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("owner token: {e}"))?;
        let token: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        token_file.set_len(0)?;
        token_file.write_all(token.as_bytes())?;
        token_file.sync_all()?;
        let socket = ipc.join("request.sock");
        let worker_id = inputs.worker.worker_id.clone();
        private_dir(&inputs.worker.state_dir)?;
        reject_symlinks(&inputs.worker.state_dir)?;
        let sources = crate::source::SourceStore::open(&inputs.worker.state_dir)?;
        let captured = Arc::new(CapturedInputs {
            #[cfg(test)]
            retention_test: input_retention::TestControl::default(),
            transfer: Arc::new(tokio::sync::RwLock::new(())),
            exports: Arc::new(super::forward::BundleExports::new()),
            retries: retry_flights::RetryFlights::new(),
            sources: crate::source::SourceStore::open(&inputs.state_dir)?,
            vault: crate::secrets::vault::Vault::open(&inputs.state_dir)?,
            key_path: inputs.worker.cluster_key_path.clone(),
            env: inputs.worker.env.clone(),
            parent_state: inputs.state_dir.clone(),
            local_worker: worker_id.clone(),
        });
        coordinator.set_parent_local(worker_id.clone());
        let runtime = config
            .worker_runtime(inputs.worker)?
            .with_coordinator(inputs.state_dir.clone());
        let host = runtime
            .open_host_in_place(inputs.state_dir.clone())
            .map_err(|e| anyhow::anyhow!(e.message))?;
        let agent = runtime
            .start_with_host(host)
            .map_err(|e| anyhow::anyhow!(e.message))?;
        agent.set_coordinator(&coordinator);
        let cluster = coordinator.store().cluster_id().clone();
        Ok(StartupParts {
            cluster,
            coordinator,
            files,
            sources,
            captured,
            agent,
            token_file,
            state_root,
            socket,
            token,
            worker_id,
            heartbeat: Duration::from_millis(settings.heartbeat_ms),
            worker_timeout: Duration::from_millis(settings.coordinator.worker_budget_ms),
            collection_interval: inputs.collection_interval,
            collection: inputs.collection,
            retention_days: config.retention_days.value,
        })
    }
}
struct Startup {
    parts: Option<StartupParts>,
}
impl Startup {
    fn cleanup(mut self) {
        if let Some(parts) = self.parts.take() {
            parts.agent.shutdown();
        }
    }
}
impl Drop for Startup {
    fn drop(&mut self) {
        if let Some(parts) = self.parts.take() {
            // Cancellation must also retain ownership until agent watchers stop.
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn_blocking(move || {
                    parts.agent.shutdown();
                    drop(parts);
                });
            } else {
                parts.agent.shutdown();
            }
        }
    }
}
async fn connect_local(
    startup: &Startup,
    config: &ResolvedConfig,
    permits: Arc<Semaphore>,
) -> anyhow::Result<(
    super::worker::AgentListener,
    UnixListener,
    tokio::task::JoinHandle<
        Result<crate::worker::serve::ConnectionEnd, crate::worker::serve::ServeError>,
    >,
    crate::protocol::Client,
    Arc<crate::coordinator::InputGate>,
    Arc<dyn crate::coordinator::WorkerLink>,
)> {
    let parts = startup.parts.as_ref().expect("prepared startup");
    let agent_listener = super::worker::AgentListener::bind(
        &parts.agent.config().state_dir,
        &parts.cluster,
        &parts.worker_id,
    )?;
    let listener = crate::protocol::transport::listen_unix(&parts.socket)?;
    let (worker_connection, worker_client, input_gate, worker_link) = connect_local_worker(
        &parts.agent,
        &parts.coordinator,
        &parts.cluster,
        &parts.worker_id,
        parts.worker_timeout,
        config,
        permits,
    )
    .await?;
    // Spec 25.11, the scan at start: the pin of a run without a row is what
    // a stop between the last two steps of a pruning left. No request is
    // served yet, so no pin is being made. Not while a version is on trial.
    if !parts.coordinator.in_trial() {
        let owner = parts.coordinator.clone();
        tokio::task::spawn_blocking(move || owner.store().sweep_orphan_pins()).await?;
    }
    Ok((
        agent_listener,
        listener,
        worker_connection,
        worker_client,
        input_gate,
        worker_link,
    ))
}

async fn connect_local_worker(
    agent: &Arc<Agent>,
    coordinator: &Arc<Coordinator>,
    cluster: &ClusterId,
    worker_id: &WorkerId,
    worker_timeout: Duration,
    config: &ResolvedConfig,
    permits: Arc<Semaphore>,
) -> anyhow::Result<(
    tokio::task::JoinHandle<
        Result<crate::worker::serve::ConnectionEnd, crate::worker::serve::ServeError>,
    >,
    crate::protocol::Client,
    Arc<crate::coordinator::InputGate>,
    Arc<dyn crate::coordinator::WorkerLink>,
)> {
    let (parent, worker) = UnixStream::pair()?;
    let worker_agent = agent.clone();
    let cluster = cluster.clone();
    let server_cluster = cluster.clone();
    let worker_connection = tokio::spawn(async move {
        serve_local_connection(
            worker_agent,
            Io::from_stream(worker),
            server_cluster,
            permits,
        )
        .await
    });
    // This member's coordinator proves to its own worker like to any other.
    let agent_config = agent.config();
    coordinator.set_group_identity(
        agent_config.worker_id.clone(),
        agent_config.group_key_path.clone(),
    );
    coordinator.set_trial_marker(crate::worker::control::trial_path(&agent_config.state_dir));
    let membership = coordinator
        .membership()
        .map_err(|e| anyhow::anyhow!(e.message))?;
    let connected = match tokio::time::timeout(
        Duration::from_secs(5),
        connect(
            Io::from_stream(parent),
            ClientConfig::new(
                cluster.clone(),
                coordinator.store().coordinator_id().clone(),
                coordinator.epoch(),
                membership,
            ),
        ),
    )
    .await
    {
        Ok(Ok(c)) => c,
        Ok(Err(e)) => {
            worker_connection.abort();
            return Err(e.into());
        }
        Err(_) => {
            worker_connection.abort();
            anyhow::bail!("local worker handshake timed out");
        }
    };
    let worker_client = connected.client.clone();
    let provenance = Digest::of_bytes(&serde_json::to_vec(
        &serde_json::json!({"transport":"local-private-rpc-v1","protocol":connected.negotiated.version,"features":connected.negotiated.features,"schema":connected.worker.schema_version,"profile":connected.worker.profile_fingerprint,"timeout_ms":worker_timeout.as_millis()}),
    )?);
    let input_gate = Arc::new(crate::coordinator::InputGate::with_transport_policy(
        provenance.to_string(),
    ));
    input_gate
        .observe(
            connected.worker.worker_boot_id.clone(),
            connected.worker.agent_epoch,
        )
        .await;
    let worker_link = match config
        .attach_gated_worker(
            coordinator,
            WorkerTarget::Local(worker_id),
            connected,
            input_gate.clone(),
        )
        .await
    {
        Ok(link) => link,
        Err(e) => {
            worker_connection.abort();
            anyhow::bail!(e.message);
        }
    };
    Ok((worker_connection, worker_client, input_gate, worker_link))
}

impl Resident {
    /// Take the process lock before starting a new epoch, then construct exactly
    /// one coordinator and one ResultStore. A second owner fails before mutation.
    pub async fn start(config: &ResolvedConfig, inputs: Inputs) -> anyhow::Result<Self> {
        Self::start_bound(config, inputs, None).await
    }
    pub(crate) async fn start_bound(
        config: &ResolvedConfig,
        inputs: Inputs,
        binding: Option<(ClusterId, CoordinatorId)>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !inputs.collection_interval.is_zero(),
            "zero collection interval"
        );
        std::thread::spawn(own_build);
        anyhow::ensure!(
            config.local_worker.value,
            "local resident requires local worker"
        );
        let inputs_env = inputs.worker.env.clone();
        let remote_config = Arc::new(remote::snapshot(
            config,
            &inputs.worker.env,
            &inputs.worker.worker_id,
        )?);
        // The local worker's commands that still run in another scope: wait
        // for them instead of failing into a restart loop.
        anyhow::ensure!(
            super::traffic_hold::wait_until_clear(&inputs.worker.state_dir, &inputs.worker.env)
                .await?,
            "stopped while waiting for another task-traffic-controller scope to drain"
        );
        // Spec 25.4 (a): what a killed process left beside the state files.
        crate::platform::owned_temp::sweep_files(&inputs.worker.state_dir);
        // Spec 25.7 (a): the versions a commit could not remove.
        super::old_binaries::sweep_at_start(&inputs.worker.env);
        let config_owned = config.clone();
        let mut startup = tokio::task::spawn_blocking(move || {
            StartupParts::prepare(config_owned, inputs, binding)
                .map(|parts| Startup { parts: Some(parts) })
        })
        .await??;
        let agent_permits = Arc::new(Semaphore::new(
            crate::worker::serve::MAX_CONCURRENT_REQUESTS,
        ));
        let connected = connect_local(&startup, config, agent_permits.clone()).await;
        let (agent_listener, listener, worker_connection, worker_client, input_gate, worker_link) =
            match connected {
                Ok(value) => value,
                Err(e) => {
                    tokio::task::spawn_blocking(move || startup.cleanup()).await?;
                    return Err(e);
                }
            };
        let parts = startup.parts.take().expect("prepared startup");

        Ok(Self {
            remote_config,
            remote_env: inputs_env,
            dial: remote::dial(),
            coordinator: parts.coordinator,
            files: parts.files,
            agent: parts.agent,
            sources: parts.sources,
            captured: parts.captured,
            worker_client,
            worker_timeout: parts.worker_timeout,
            worker_link,
            input_gate,
            worker_id: parts.worker_id,
            listener,
            worker_connection,
            agent_listener,
            agent_permits,
            client: Client {
                socket: parts.socket,
                cluster_id: parts.cluster,
                owner_token: parts.token,
            },
            heartbeat: parts.heartbeat,
            collection_interval: parts.collection_interval,
            collection: parts.collection,
            retention_days: parts.retention_days,
            state_root: Arc::new(parts.state_root),
            _token_file: parts.token_file,
        })
    }
    fn start_deliveries(
        &self,
        deliveries: &mut JoinSet<anyhow::Result<()>>,
        rx: watch::Receiver<bool>,
    ) {
        deliveries.spawn(delivery::sources(
            self.coordinator.clone(),
            self.captured.clone(),
            self.worker_client.clone(),
            self.worker_id.clone(),
            self.input_gate.clone(),
            rx.clone(),
        ));
        deliveries.spawn(delivery::secrets(
            self.coordinator.clone(),
            self.captured.clone(),
            self.worker_client.clone(),
            self.worker_id.clone(),
            self.input_gate.clone(),
            rx.clone(),
        ));
    }
    pub fn client(&self) -> Client {
        self.client.clone()
    }

    /// Run until owner-authenticated shutdown, fencing, or the loss of the
    /// state directory (checked on the heartbeat tick; a clean exit).
    /// Disconnecting a request never cancels accepted work. All work loops
    /// have separate clocks.
    pub async fn run(mut self) -> anyhow::Result<()> {
        let (stop, rx) = watch::channel(false);
        let mut loops = JoinSet::new();
        // Connection failures stay inside each owner and never terminate the resident.
        let mut remotes = JoinSet::new();
        let mut agent_connections = JoinSet::new();
        let mut dialed = BTreeMap::new();
        let dial = self.dial.clone();
        let remote_coordinator = self.coordinator.clone();
        let captured = self.captured.clone();
        let mut connect = |config: Arc<ResolvedConfig>,
                           worker: crate::config::resolve::WorkerSpec| {
            if dialed.get(&worker.id).is_some_and(
                |(old, _, _): &(crate::config::resolve::WorkerSpec, _, _)| old.dials_as(&worker),
            ) {
                return false;
            }
            let (stop_worker, stopped) = watch::channel(false);
            let (finished, done) = oneshot::channel();
            let previous = dialed.insert(worker.id.clone(), (worker.clone(), stop_worker, done));
            let ready = previous.map(|(_, stop, done)| {
                let _ = stop.send(true);
                done
            });
            let connect = dial.clone();
            let coordinator = remote_coordinator.clone();
            let captured = captured.clone();
            remotes.spawn(async move {
                // Let the prior session detach before publishing a new link for this ID.
                if let Some(ready) = ready {
                    let _ = ready.await;
                }
                if !*stopped.borrow() {
                    connect(config, worker, coordinator, captured, stopped).await;
                }
                let _ = finished.send(());
            });
            true
        };
        configure_workers(
            &self.coordinator,
            &self.worker_id,
            &self.remote_config,
            self.agent.store(),
        );
        for worker in self.remote_config.workers.clone() {
            connect(self.remote_config.clone(), worker);
        }
        let (reload_tx, mut reload_rx) = mpsc::channel::<Control>(4);
        let (base, env, local) = (
            self.remote_config.clone(),
            self.remote_env.clone(),
            self.worker_id.clone(),
        );
        let coordinator = self.coordinator.clone();
        let stop_tick = stop.clone();
        let mut tick_stop = rx.clone();
        let heartbeat = self.heartbeat;
        let state_root = self.state_root.clone();
        let tick_root = state_root.clone();
        loops.spawn(async move {
            // However this loop ends, the download streams it started end
            // with it (at their next chunk).
            struct StopStreams(Arc<Coordinator>);
            impl Drop for StopStreams {
                fn drop(&mut self) {
                    self.0.stop_download_streams();
                }
            }
            let _streams = StopStreams(coordinator.clone());
            let mut timer = tokio::time::interval(heartbeat);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut pace = artifact_pace::ArtifactPace::default();
            // The coordinator learns what a worker did only by following
            // it, so ticks come sooner while attempts are on their way to
            // running (and a bit slower while they run); the heartbeat
            // otherwise. A tick never stacks on another (`ticking`), and
            // the next wait starts when a tick ends.
            let mut follow = crate::coordinator::pace::FollowPace::default();
            let mut next_tick = None;
            // A task let into the queue (a submission, a CI pass) is placed
            // by a tick soon after, not at the next heartbeat. The early
            // tick is a whole tick: placing needs what the workers answered
            // just now (their free slots, what they hold), and a placement
            // on an older look could give a worker more than it has room
            // for. As a tick asks every worker, early ticks are at least
            // `DISPATCH_GAP` apart, and the wakes meanwhile are one tick.
            let mut dispatch = coordinator.subscribe_dispatch();
            let mut wake = early_wake::EarlyWake::new(DISPATCH_GAP);
            loop {
                // After accepting data the consumer polls its reply file, then
                // requests the next chunk; an upload has more chunks to take.
                // Give it a turn before the heartbeat.
                let woke = wake.next(&mut timer, next_tick, &mut dispatch, &mut tick_stop);
                if woke.await.is_none() {
                    return Ok::<(), anyhow::Error>(());
                }
                if !tick_root.present() {
                    let _ = stop_tick.send(true);
                    return Ok(());
                }
                // A stop during the tick lets it finish its step, and no
                // submit starts after it.
                let tick = coordinator.tick();
                tokio::pin!(tick);
                let (ticked, stopped) = tokio::select! {
                    ticked = &mut tick => (ticked, false),
                    _ = tick_stop.changed() => { coordinator.stop_submitting(); (tick.await, true) }
                };
                match ticked {
                    Ok(_) => {
                        let hints = coordinator.take_pace_hints().await.unwrap_or_default();
                        next_tick = crate::coordinator::pace::sooner(
                            pace.after(coordinator.take_artifact_progress()),
                            follow.after(hints),
                        );
                    }
                    Err(e) => {
                        let _ = stop_tick.send(true);
                        return Err(e.into());
                    }
                }
                if stopped {
                    return Ok(());
                }
            }
        });
        let coordinator = self.coordinator.clone();
        let files = self.files.clone();
        let collection = self.collection;
        let cadence = self.collection_interval;
        let mut collect_stop = rx.clone();
        let stop_collect = stop.clone();
        loops.spawn(async move {
            // A pass every `cadence` while there is something to collect or a
            // live log to follow. After a pass that found nothing, the wait
            // doubles up to `COLLECT_IDLE_WAIT`, and a commit that changed a
            // run, a task or an attempt (an attempt that ended, or that a
            // worker accepted) starts the next pass at once. A change wakes
            // only an idle loop, and never sooner than `cadence` after the
            // last pass began: the passes' own writes cannot spin it.
            let mut changes = coordinator.store().subscribe_work_changes();
            let mut wait = cadence;
            let mut last: Option<tokio::time::Instant> = None;
            loop {
                if let Some(last) = last {
                    if wait > cadence {
                        tokio::select! {
                            _ = collect_stop.changed() => return Ok(()),
                            _ = changes.changed() => {},
                            _ = tokio::time::sleep_until(last + wait) => {},
                        }
                    }
                    tokio::select! {
                        _ = collect_stop.changed() => return Ok(()),
                        _ = tokio::time::sleep_until(last + cadence) => {},
                    }
                }
                // Seen before the pass reads anything: a change made during
                // the pass wakes the next idle wait.
                changes.borrow_and_update();
                last = Some(tokio::time::Instant::now());
                if let Err(e) = coordinator
                    .collect_stopping(&files, collection, Some(collect_stop.clone()))
                    .await
                {
                    let _ = stop_collect.send(true);
                    return Err(e.into());
                }
                wait = if coordinator.collect_was_idle() {
                    (wait * 2).min(COLLECT_IDLE_WAIT.max(cadence))
                } else {
                    cadence
                };
            }
        });
        loops.spawn(ci_runs::run(
            self.coordinator.clone(),
            self.captured.parent_state.clone(),
            heartbeat,
            self.retention_days,
            rx.clone(),
        ));
        #[cfg(not(test))]
        let gc_cadence = Duration::from_secs(60);
        #[cfg(test)]
        let gc_cadence = self.captured.retention_test.cadence();
        loops.spawn(result_retention::run(
            self.coordinator.clone(),
            self.files.clone(),
            Some(self.captured.clone()),
            self.retention_days,
            gc_cadence,
            rx.clone(),
        ));
        loops.spawn(input_retention::run(
            self.coordinator.clone(),
            self.captured.clone(),
            self.retention_days,
            rx.clone(),
        ));
        loops.spawn(crate::audit::follow::run(
            self.coordinator.clone(),
            self.captured.parent_state.clone(),
            self.remote_env.clone(),
            audit_run_source(self.sources.clone()),
            heartbeat,
            rx.clone(),
        ));
        let agent = self.agent.clone();
        let stop_maintain = stop.clone();
        let mut maintain_stop = rx.clone();
        loops.spawn(async move {
            let mut timer = tokio::time::interval(heartbeat);
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            // The agent's retention GC, which a worker-only host runs in its
            // `tick`, runs here at the cadence of the result GC, in the same
            // blocking pass so it never overlaps `supervise`.
            let mut last_gc: Option<std::time::Instant> = None;
            loop {
                tokio::select! { _ = maintain_stop.changed() => return Ok(()), _ = timer.tick() => {} }
                let pass = agent.clone();
                let gc = last_gc.is_none_or(|at| at.elapsed() >= gc_cadence);
                if gc {
                    last_gc = Some(std::time::Instant::now());
                }
                tokio::task::spawn_blocking(move || {
                    pass.supervise();
                    if gc {
                        pass.collect_garbage();
                    }
                })
                .await?;
                // The profile drifted and nothing runs: end the process for
                // the service manager to start it again.
                if agent.restart_requested() {
                    eprintln!("the worker profile changed and nothing runs on this worker: ending so that the service restarts it");
                    let _ = stop_maintain.send(true);
                    return Ok(());
                }
            }
        });
        let mut deliveries = JoinSet::new();
        let (mut delivery_stop, delivery_rx) = watch::channel(false);
        self.start_deliveries(&mut deliveries, delivery_rx);
        let permits = Arc::new(Semaphore::new(32));
        // Serializes acceptance with shutdown, not with placement/collection.
        let admission = Arc::new(Mutex::new(false));
        let mut requests = JoinSet::new();
        let mut stopped = rx;
        let mut failure = None;
        loop {
            tokio::select! {
                _ = stopped.changed() => break,
                result = &mut self.worker_connection => {
                    if *stopped.borrow() {
                        break;
                    }
                    if matches!(result, Ok(Ok(crate::worker::serve::ConnectionEnd::IdentityChanged))) && !self.agent.stopping() {
                        // Delivery state belongs to the old proven session and gate.
                        // Never redirect an in-flight old-identity request to the new client.
                        let _ = delivery_stop.send(true);
                        self.input_gate.invalidate().await;
                        if let Err(error) = self.coordinator.detach_link(&self.worker_id, &self.worker_link).await {
                            failure = Some(error.into());
                            break;
                        }
                        while deliveries.join_next().await.is_some() {}
                        let reconnected = connect_local_worker(
                            &self.agent, &self.coordinator, &self.client.cluster_id,
                            &self.worker_id,
                            self.worker_timeout,
                            &self.remote_config, self.agent_permits.clone(),
                        ).await;
                        match reconnected {
                            Ok((connection, client, gate, link)) => {
                                self.worker_connection = connection;
                                self.worker_client = client;
                                self.input_gate = gate;
                                self.worker_link = link;
                                let (cancel, cancelled) = watch::channel(false);
                                delivery_stop = cancel;
                                self.start_deliveries(&mut deliveries, cancelled);
                            }
                            Err(error) => {
                                failure = Some(error);
                                break;
                            }
                        }
                    } else {
                        failure = Some(anyhow::anyhow!("local worker connection ended: {result:?}"));
                        break;
                    }
                },
                result = deliveries.join_next(), if !deliveries.is_empty() => {
                    match result { Some(Ok(Err(e))) => failure = Some(e), Some(Err(e)) => failure = Some(e.into()), _ => {} }
                    break;
                },
                result = loops.join_next(), if !loops.is_empty() => {
                    match result { Some(Ok(Err(e))) => failure = Some(e), Some(Err(e)) => failure = Some(e.into()), _ => {} }
                    break;
                },
                Some(control) = reload_rx.recv() => {
                    let (base, env, local) = (base.clone(), env.clone(), local.clone());
                    let answer = match control {
                        Control::Reload(answer) => answer,
                        Control::Forget(worker, answer) => {
                            // Off this loop: it waits for the coordinator's actor.
                            let coordinator = self.coordinator.clone();
                            requests.spawn(async move {
                                let _ = answer.send(remote::forget(&coordinator, &base, &env, &local, &worker).await);
                            });
                            continue;
                        }
                    };
                    let fresh = tokio::task::spawn_blocking(move || remote::reload(&base, &env, &local)).await;
                    let reply = match fresh {
                        Ok(Ok(fresh)) => {
                            let fresh = Arc::new(fresh);
                            configure_workers(
                                &self.coordinator,
                                &self.worker_id,
                                &fresh,
                                self.agent.store(),
                            );
                            let mut connecting = Vec::new();
                            for worker in fresh.workers.clone() {
                                if connect(fresh.clone(), worker.clone()) {
                                    connecting.push(worker.id.clone());
                                }
                            }
                            Reply::WorkersReloaded { connecting }
                        }
                        Ok(Err(e)) => Reply::ControlError { error: crate::error::ApiError::new(crate::error::ErrorCode::InvalidInput, format!("worker registration unusable: {e}")) },
                        Err(e) => Reply::ControlError { error: crate::error::ApiError::new(crate::error::ErrorCode::Internal, e.to_string()) },
                    };
                    let _ = answer.send(reply);
                },
                _ = self.captured.retries.panicked() => {
                    failure = Some(anyhow::anyhow!("a retry flight panicked"));
                    break;
                },
                ended = requests.join_next(), if !requests.is_empty() => { if let Some(Err(e)) = ended { failure = Some(anyhow::Error::from(e)); break; } },
                Some(_) = agent_connections.join_next(), if !agent_connections.is_empty() => {},
                incoming = self.agent_listener.accept(self.agent.clone(), self.client.cluster_id.clone(), self.agent_permits.clone()) => {
                    match incoming { Ok(connection) => { agent_connections.spawn(connection); }, Err(e) => { failure = Some(e.into()); break; } }
                },
                conn = self.listener.accept() => {
                    let (stream, _) = match conn { Ok(c) => c, Err(e) => { failure = Some(e.into()); break; } };
                    if stream.peer_cred().map(|peer| peer.uid()).ok() != Some(uid()) { continue; }
                    let Ok(permit) = permits.clone().try_acquire_owned() else { continue; };
                    let coordinator = self.coordinator.clone();
                    let sources = self.sources.clone();
                    let captured = self.captured.clone();
                    let worker_client = self.worker_client.clone();
                    let client = self.client.clone();
                    let worker_id = self.worker_id.clone();
                    let stop = stop.clone();
                    let admission = admission.clone();
                    let reload = reload_tx.clone();
                    let allowed = self.remote_config.allowed_repos.value.clone();
                    requests.spawn(async move {
                        let _permit = permit;
                        if let Err(e) = handle(stream, coordinator, sources, captured, worker_client, worker_id, client, admission, stop, reload, allowed).await {
                            eprintln!("a client request to the resident failed: {e:#}");
                        }
                    });
                }
            }
        }
        agent_connections.abort_all();
        while agent_connections.join_next().await.is_some() {}
        *admission.lock().await = true;
        let _ = stop.send(true);
        let _ = delivery_stop.send(true);
        for (_, stop_worker, _) in dialed.values() {
            let _ = stop_worker.send(true);
        }
        while let Some(result) = requests.join_next().await {
            if let Err(e) = result {
                failure.get_or_insert(e.into());
            }
        }
        self.captured.retries.drain().await;
        while let Some(result) = deliveries.join_next().await {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    failure.get_or_insert(e);
                }
                Err(e) => {
                    failure.get_or_insert(e.into());
                }
            }
        }
        while let Some(result) = loops.join_next().await {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    failure.get_or_insert(e);
                }
                Err(e) => {
                    failure.get_or_insert(e.into());
                }
            }
        }
        while let Some(result) = remotes.join_next().await {
            if let Err(e) = result {
                failure.get_or_insert(e.into());
            }
        }
        let costs = self.coordinator.scheduler().model();
        // All telemetry producers are drained, outside actor and admission locks.
        let _ = tokio::task::spawn_blocking(move || costs.drain()).await;
        // No cancellation or terminal write: supervisors keep running, and a
        // restarted owner adopts the same durable attempts.
        self.worker_connection.abort();
        // Both transports use the same request permits. Blocking requests must
        // finish before the shared agent releases its ownership lock.
        let _drained = self
            .agent_permits
            .acquire_many(crate::worker::serve::MAX_CONCURRENT_REQUESTS as u32)
            .await?;
        let agent = self.agent.clone();
        tokio::task::spawn_blocking(move || agent.shutdown()).await?;
        match failure {
            // Another loop may meet the missing files before the heartbeat
            // does; without the directory that is the same clean exit.
            Some(e) if state_root.present() => Err(e),
            _ => Ok(()),
        }
    }
}
impl Drop for Resident {
    fn drop(&mut self) {
        self.worker_connection.abort();
        self.agent.shutdown();
        // Only this lock-holding owner's private socket is removed: when the
        // directory was replaced, the name belongs to someone else.
        if self.state_root.present() {
            let _ = std::fs::remove_file(&self.client.socket);
        }
    }
}

/// Admission stays open while input IO runs. A prepared token is rechecked at commit.
struct RetryCommand {
    target: super::completion::Target,
    expected: u64,
    request_id: String,
}
/// The parent requests a member on trial refuses: everything that would
/// write the parent database. Reads, health and shutdown are answered.
fn changes_parent_state(operation: &Operation) -> bool {
    matches!(
        operation,
        Operation::Submit { .. }
            | Operation::SubmitCaptured { .. }
            | Operation::Cancel { .. }
            | Operation::Retry { .. }
            | Operation::RecordStatus { .. }
    )
}

/// The shared transfer lease a retry reads its inputs under. It waits as long
/// as the delivery in front of it, keeping its place in the transfer queue;
/// only a stop (or the flight being dropped) ends the wait. The slot is kept
/// while the source lock is waited for, so a busy source does not cost the
/// place in line.
async fn retry_input_lease(
    captured: &CapturedInputs,
    stopping: &mut watch::Receiver<bool>,
) -> anyhow::Result<Arc<super::forward::Lease>> {
    let queued = captured.transfer.clone().write_owned();
    #[cfg(test)]
    let queued = captured.retention_test.queueing(queued);
    let ownership = tokio::select! {
        biased;
        _=stopping.wait_for(|stopped| *stopped)=>anyhow::bail!("resident is stopping"),
        ownership=queued=>super::forward::Local::Exclusive(ownership),
    };
    super::forward::foreground_lease(&captured.sources, stopping, ownership).await
}

/// The whole of one retry, from the inputs to the answer. It runs as a flight
/// ([`retry_flights`]), so no wait of the request's own ends it.
async fn retry_flight(
    coordinator: Arc<Coordinator>,
    admission: Arc<Mutex<bool>>,
    captured: Arc<CapturedInputs>,
    command: RetryCommand,
    mut stopping: watch::Receiver<bool>,
    progress: Arc<retry_flights::Progress>,
) -> Reply {
    let unknown = |message: String| Reply::ControlError {
        error: crate::error::ApiError::new(crate::error::ErrorCode::CommunicationUnknown, message),
    };
    let lease = match retry_input_lease(&captured, &mut stopping).await {
        Ok(lease) => lease,
        Err(error) => return unknown(error.to_string()),
    };
    progress.leased();
    let validating = captured.clone();
    match retry_control(
        coordinator,
        admission,
        command,
        lease,
        stopping,
        move |prepared| validating.validate_retry(prepared),
    )
    .await
    {
        Ok(reply) => reply,
        Err(error) => unknown(format!("{error:#}")),
    }
}

async fn retry_control<F, L>(
    coordinator: Arc<Coordinator>,
    admission: Arc<Mutex<bool>>,
    command: RetryCommand,
    lease: Arc<L>,
    mut stop: watch::Receiver<bool>,
    validate: F,
) -> anyhow::Result<Reply>
where
    F: FnOnce(&crate::storage::PreparedRetry) -> crate::storage::Result<bool> + Send + 'static,
    L: Send + Sync + 'static,
{
    let error_reply = |error: crate::storage::StorageError| Reply::ControlError {
        error: if matches!(error, crate::storage::StorageError::SecretUnavailable) {
            crate::error::ApiError::blocked(
                crate::error::BlockedReason::SecretUnavailable,
                error.to_string(),
            )
        } else {
            crate::error::ApiError::new(error.code(), error.to_string())
        },
    };
    let stopping_reply = || Reply::ControlError {
        error: crate::error::ApiError::new(
            crate::error::ErrorCode::CommunicationUnknown,
            "resident is stopping",
        ),
    };
    if *stop.borrow() {
        return Ok(stopping_reply());
    }
    let owner = coordinator.clone();
    let prepared = tokio::task::spawn_blocking(move || {
        owner
            .store()
            .prepare_retry(command.target, command.expected, command.request_id)
    })
    .await?;
    let prepared = match prepared {
        Ok(crate::storage::RetryPreparation::Replay(receipt)) => {
            return Ok(Reply::RetryAccepted { receipt })
        }
        Ok(crate::storage::RetryPreparation::Prepared(prepared)) => prepared,
        Err(error) => return Ok(error_reply(error)),
    };
    let input_lease = lease.clone();
    // This detached work owns only metadata, captured inputs and the input lease.
    let inputs = coordinator.clone();
    let preflight = tokio::task::spawn_blocking(move || {
        let source = inputs.store().source_mutation_guard_foreground();
        drop(inputs); // Detached input IO retains only its source guard, never owner metadata.
        let validated =
            source.and_then(|source| validate(&prepared).map(|secret| (secret, source)));
        // The lease leaves with the source guard and behind it. When a stopped
        // caller has dropped the handle, the runtime drops this output in field
        // order, so the source lock is released before the lease's ownership.
        (prepared, validated, input_lease)
    });
    let (prepared, validated, _input_lease) = tokio::select! {
        biased;
        _=stop.wait_for(|stopped| *stopped)=>return Ok(stopping_reply()),
        result=preflight=>result?,
    };
    let (verified_secret, source) = match validated {
        Ok(secret) => secret,
        Err(error) => return Ok(error_reply(error)),
    };
    let gate = tokio::select! {
        biased;
        _=stop.wait_for(|stopped| *stopped)=>return Ok(stopping_reply()),
        gate=admission.lock()=>gate,
    };
    if *gate || coordinator.is_fenced() {
        return Ok(Reply::ControlError {
            error: crate::error::ApiError::new(
                if coordinator.is_fenced() {
                    crate::error::ErrorCode::StaleEpoch
                } else {
                    crate::error::ErrorCode::CommunicationUnknown
                },
                "resident is stopping",
            ),
        });
    }
    let result = tokio::task::spawn_blocking(move || {
        let _lease = lease;
        coordinator
            .store()
            .commit_retry_guarded(prepared, verified_secret, wall_ms(), source)
    })
    .await?;
    drop(gate);
    Ok(match result {
        Ok(receipt) => Reply::RetryAccepted { receipt },
        Err(error) => error_reply(error),
    })
}
/// What a request asks of the resident's own loop, which holds the worker
/// registration.
enum Control {
    Reload(oneshot::Sender<Reply>),
    Forget(WorkerId, oneshot::Sender<Reply>),
}
/// Why the enqueue of a run whose capture has no live claim is refused (spec
/// 25.4 (b)): its `capture_owner` row is not `capturing` (the owner gave up,
/// or the capture was abandoned and deleted, or no row was ever written), or
/// its run record is missing. Nothing is created for such a run.
pub(crate) const CAPTURE_ABANDONED: &str = "capture_abandoned";
#[derive(Debug, thiserror::Error)]
#[error("run {0} not found ({CAPTURE_ABANDONED})")]
struct CaptureAbandoned(RunId);
/// The answer to an enqueue that could not take the source lock in time. The
/// refusal ends the capture of a run that has no row (it is deleted), so the
/// request is not one to send again: the command is.
pub(crate) const SUBMIT_BUSY: &str =
    "captured inputs are temporarily busy; this submission was not accepted: run the command again";

/// Run the abandonment of the capture of `run` now, in the request that
/// refused it (spec 25.4 (b), "消す時点" (1) and (2)). `refused`: this
/// resident refused the enqueue of the run, which ends the capture whatever
/// its owner's state; otherwise the capture is judged by its row. Nothing is
/// deleted while a new version is on trial. A busy source lock or a failure
/// leaves the work to the retention driver's next pass.
async fn abandon_capture(
    coordinator: Arc<Coordinator>,
    captured: Arc<CapturedInputs>,
    run: RunId,
    refused: bool,
) {
    let done = crate::results::retention::owned_blocking(coordinator, move |owner| {
        if owner.is_fenced() || owner.in_trial() {
            return anyhow::Ok(0);
        }
        let scope = if refused {
            crate::source::retention::AbandonScope::Refused(&run)
        } else {
            crate::source::retention::AbandonScope::Run(&run)
        };
        captured
            .sources
            .abandon_captures(
                owner.store(),
                &captured.vault,
                scope,
                &mut crate::source::retention::AbandonCursor::default(),
            )
            .map(|report| report.unknown)
    })
    .await;
    if !matches!(done, Ok(Ok(0))) {
        // Counts only: an error can hold a private path.
        eprintln!("abandoned capture retained for the next retention pass");
    }
}

/// What a cancel of a run without a row found under the source guard.
enum UnsubmittedCancel {
    /// The capture of the run is in progress: the guard under which that was
    /// read is held until the cancel is written.
    Capturing(crate::source::retention::Guard),
    /// The row is `capturing` and its owner is proven gone. The enqueue the
    /// owner sent before it ended may be on its way (an enqueue asks only
    /// whether the row was given up), so the cancel is recorded as for a
    /// capture in progress, under the same guard, and the capture is
    /// abandoned after the answer: an enqueue that holds the source lock
    /// commits a run that inherits the cancel, and without one the
    /// abandonment deletes the rows of the cancel with the capture.
    OwnerGone(crate::source::retention::Guard),
    /// The owner gave the capture up: no enqueue of it is accepted.
    Abandoned,
    /// No row, or an owner that cannot be judged from here.
    Unknown,
}

#[allow(clippy::too_many_arguments)]
async fn handle(
    mut stream: UnixStream,
    coordinator: Arc<Coordinator>,
    sources: crate::source::SourceStore,
    captured: Arc<CapturedInputs>,
    worker_client: crate::protocol::Client,
    worker_id: WorkerId,
    client: Client,
    admission: Arc<Mutex<bool>>,
    stop: watch::Sender<bool>,
    reload: mpsc::Sender<Control>,
    // `[policy] allowed_repos` as this resident started with it.
    allowed: AllowedRepos,
) -> anyhow::Result<()> {
    // Only a peer that proved the cluster and owner token is told why its
    // request was refused; any other gets a closed socket and no detail.
    let bytes = read_frame(&mut stream, IO_TIMEOUT).await?;
    let proven = serde_json::from_slice::<Credentials>(&bytes)
        .is_ok_and(|c| credentials_match(c.cluster_id, c.owner_token, &client));
    let request: Request = match serde_json::from_slice(&bytes) {
        Ok(request) => request,
        Err(e) if proven => {
            // (an operation or field this resident does not know)
            let message = format!(
                "the resident cannot read the request: {}",
                truncated(&e.to_string())
            );
            let _ = write_message(
                &mut stream,
                &Reply::Error {
                    message: message.clone(),
                },
            )
            .await;
            anyhow::bail!("{message}");
        }
        // (nothing the peer wrote is echoed: it has proved nothing)
        Err(_) => anyhow::bail!("refused an unproven request"),
    };
    if !request_admissible(&request, &client) {
        if proven {
            let message = format!(
                "the resident does not serve this request at schema version {}",
                request.schema_version
            );
            let _ = write_message(
                &mut stream,
                &Reply::Error {
                    message: message.clone(),
                },
            )
            .await;
            anyhow::bail!("{message}");
        }
        anyhow::bail!("refused an unproven request");
    }
    // Metadata reads use read-only SQLite handles kept for them, never the
    // owner's admission lock or update connection. Dropping the response
    // cannot write state.
    if let Operation::Query { query } = request.operation {
        let answering = coordinator.clone();
        let reply = tokio::task::spawn_blocking(move || match answering.answer_query(query) {
            Ok(response) => Reply::Query { response },
            Err(e) => Reply::QueryError {
                code: e.code(),
                message: e.to_string(),
            },
        })
        .await?;
        return write_message(&mut stream, &reply).await.map_err(Into::into);
    }
    if let Operation::ListWorkers { names } = &request.operation {
        let reply = match coordinator.worker_observations(names.clone()).await {
            Ok(observations) => Reply::WorkersListed {
                observations,
                resources: coordinator.worker_resources(),
            },
            Err(error) => Reply::ControlError {
                error: crate::error::ApiError::new(
                    crate::error::ErrorCode::Internal,
                    error.to_string(),
                ),
            },
        };
        return write_message(&mut stream, &reply).await.map_err(Into::into);
    }
    if matches!(request.operation, Operation::Build) {
        // The digest may still be being read; the runtime does not wait for it.
        let build = tokio::task::spawn_blocking(own_build).await?;
        return write_message(&mut stream, &build_reply(build))
            .await
            .map_err(Into::into);
    }
    if matches!(request.operation, Operation::ReloadWorkers) && coordinator.in_trial() {
        // A worker dialed now would be recorded in the parent database, and a
        // rollback would lose the record (§24.8). Nothing is dialed.
        let reply = Reply::ControlError {
            error: crate::error::ApiError::new(
                crate::error::ErrorCode::Overloaded,
                "this member is trying a new version; send again after the upgrade",
            ),
        };
        return write_message(&mut stream, &reply).await.map_err(Into::into);
    }
    let control = match &request.operation {
        Operation::ReloadWorkers => Some((None, "the resident did not finish the reload in time")),
        Operation::ForgetWorker { worker } => Some((
            Some(worker.clone()),
            "the resident did not answer in time; whether the worker was forgotten is not known, run workers forget again",
        )),
        _ => None,
    };
    if let Some((forget, late)) = control {
        let (answer, wait) = oneshot::channel();
        let control = match forget {
            Some(worker) => Control::Forget(worker, answer),
            None => Control::Reload(answer),
        };
        let reply = if reload.send(control).await.is_err() {
            Reply::Stopping
        } else {
            match tokio::time::timeout(Duration::from_secs(4), wait).await {
                Ok(Ok(reply)) => reply,
                _ => Reply::ControlError {
                    error: crate::error::ApiError::new(
                        crate::error::ErrorCode::CommunicationUnknown,
                        late,
                    ),
                },
            }
        };
        return write_message(&mut stream, &reply).await.map_err(Into::into);
    }
    if let Operation::EstimateTask { task_id } = request.operation {
        let reply = match coordinator.estimate_task(task_id).await {
            Ok(estimate) => Reply::Estimate { estimate },
            Err(error) => Reply::ControlError { error },
        };
        return write_message(&mut stream, &reply).await.map_err(Into::into);
    }
    if let Operation::PlacementPreview { tasks } = request.operation {
        let reply = match coordinator.placement_preview(tasks).await {
            Ok(placement) => Reply::Placement { placement },
            Err(error) => Reply::ControlError { error },
        };
        return write_message(&mut stream, &reply).await.map_err(Into::into);
    }
    if let Operation::Estimate { query } = request.operation {
        let reply = match coordinator.estimate(query).await {
            Ok(estimate) => Reply::Estimate { estimate },
            Err(error) => Reply::ControlError { error },
        };
        return write_message(&mut stream, &reply).await.map_err(Into::into);
    }
    if let Operation::EnvReport { worker } = request.operation {
        let mut stopping = stop.subscribe();
        let reply = tokio::select! {
            _ = stopping.changed() => Reply::Stopping,
            result = coordinator.env_report(&worker) => match result {
                Ok(environment) => Reply::EnvReport { environment },
                Err(error) => Reply::ControlError { error },
            }
        };
        return write_message(&mut stream, &reply).await.map_err(Into::into);
    }
    if let Operation::EnvSync {
        worker,
        sync_id,
        tools,
    } = request.operation
    {
        // Like the resolution below: one bounded call to the worker, no
        // admission lock and no writable SQLite scope.
        let mut stopping = stop.subscribe();
        let reply = tokio::select! {
            _ = stopping.changed() => Reply::Stopping,
            result = coordinator.env_sync(&worker, sync_id, tools) => match result {
                Ok(results) => Reply::EnvSync { results },
                Err(error) => Reply::ControlError { error },
            }
        };
        return write_message(&mut stream, &reply).await.map_err(Into::into);
    }
    if let Operation::CheckPreparation { requirements } = request.operation {
        let mut stopping = stop.subscribe();
        let reply = tokio::select! {
            _ = stopping.changed() => Reply::Stopping,
            result = coordinator.check_preparation(requirements) => match result {
                Ok(()) if !*stop.borrow() && !coordinator.is_fenced() => Reply::PreparationChecked,
                Ok(()) => Reply::Stopping,
                Err(error) => Reply::ControlError { error },
            }
        };
        return write_message(&mut stream, &reply).await.map_err(Into::into);
    }
    if let Operation::ResolveToolchains {
        bundle,
        requirements,
    } = request.operation
    {
        // No admission lock or writable SQLite scope is held during remote IO.
        let mut stopping = stop.subscribe();
        let reply = tokio::select! {
            _ = stopping.changed() => Reply::Stopping,
            result = coordinator.resolve_toolchains(bundle, requirements) => match result {
                Ok(bundle) if !*stop.borrow() && !coordinator.is_fenced() => Reply::ResolvedToolchains { bundle },
                Ok(_) => Reply::Stopping,
                Err(error) => Reply::ControlError { error },
            }
        };
        return write_message(&mut stream, &reply).await.map_err(Into::into);
    }
    let mut gate = admission.lock().await;
    let reply = if *gate || coordinator.is_fenced() {
        if matches!(
            &request.operation,
            Operation::Cancel { .. } | Operation::Retry { .. }
        ) {
            Reply::ControlError {
                error: crate::error::ApiError::new(
                    if coordinator.is_fenced() {
                        crate::error::ErrorCode::StaleEpoch
                    } else {
                        crate::error::ErrorCode::CommunicationUnknown
                    },
                    "resident is stopping",
                ),
            }
        } else {
            Reply::Error {
                message: "resident is stopping".into(),
            }
        }
    } else if coordinator.in_trial() && changes_parent_state(&request.operation) {
        // Nothing is saved while a new version is on trial: a rollback would
        // lose it. The asker sends again after the upgrade.
        let message = if matches!(
            &request.operation,
            Operation::Submit { .. } | Operation::SubmitCaptured { .. }
        ) {
            "this member is trying a new version; submit again after the upgrade"
        } else {
            "this member is trying a new version; send again after the upgrade"
        };
        if matches!(
            &request.operation,
            Operation::Cancel { .. } | Operation::Retry { .. }
        ) {
            Reply::ControlError {
                error: crate::error::ApiError::new(crate::error::ErrorCode::Overloaded, message),
            }
        } else {
            Reply::Error {
                message: message.into(),
            }
        }
    } else {
        match request.operation {
            Operation::Retry {
                target,
                expected_control_revision,
                request_id,
            } => {
                drop(gate);
                // The same request joins the retry that is running; the
                // retry is not an answer to this connection alone.
                let key = format!("{request_id}\n{expected_control_revision}\n{target:?}");
                let stopping = stop.subscribe();
                let flights = captured.retries.clone();
                let answer = flights
                    .answer(key, move |progress| {
                        retry_flight(
                            coordinator,
                            admission,
                            captured,
                            RetryCommand {
                                target,
                                expected: expected_control_revision,
                                request_id,
                            },
                            stopping,
                            progress,
                        )
                    })
                    .await;
                return write_message(&mut stream, &*answer)
                    .await
                    .map_err(Into::into);
            }
            Operation::Cancel {
                target,
                expected_control_revision,
                request_id,
            } => {
                let clear_target = target.clone();
                let owner = coordinator.clone();
                let (first_target, first_id) = (target.clone(), request_id.clone());
                let first = tokio::task::spawn_blocking(move || {
                    owner.store().cancel_control(
                        first_target,
                        expected_control_revision,
                        first_id,
                        wall_ms(),
                    )
                })
                .await?;
                let unsubmitted = match (&first, &target) {
                    (Err(error), super::completion::Target::Run(run))
                        if error.code() == crate::error::ErrorCode::NotFound =>
                    {
                        Some(run.clone())
                    }
                    _ => None,
                };
                let Some(run) = unsubmitted else {
                    return write_message(
                        &mut stream,
                        &match first {
                            Ok(snapshot) => {
                                coordinator.clear_prefetch(&clear_target);
                                Reply::Cancelled { snapshot }
                            }
                            Err(error) => Reply::ControlError {
                                error: crate::error::ApiError::new(error.code(), error.to_string()),
                            },
                        },
                    )
                    .await
                    .map_err(Into::into);
                };
                // The run has no row (spec 25.4 (b)). Its cancel is recorded
                // only for a capture an enqueue may still follow (in
                // progress, or its owner ended without giving up), read
                // under the source guard an enqueue holds too; the guard is
                // never awaited under the admission lock.
                drop(gate);
                let refused = |error: crate::storage::StorageError| Reply::ControlError {
                    error: crate::error::ApiError::new(error.code(), error.to_string()),
                };
                #[cfg(test)]
                captured.retention_test.reached("cancel_before_owner").await;
                let (inputs, owned) = (captured.clone(), run.clone());
                let found = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
                    let guard = inputs.sources.foreground_guard()?;
                    // A resident that cannot read its own place judges no
                    // owner: a capture that was not given up counts as in
                    // progress, and nothing is abandoned by liveness.
                    #[cfg(test)]
                    let unknown = inputs.retention_test.is_place_unknown()
                        || crate::platform::owned_temp::own_place_is_unknown();
                    #[cfg(not(test))]
                    let unknown = crate::platform::owned_temp::own_place_is_unknown();
                    Ok(match inputs.sources.capture_owner(&owned)? {
                        None => UnsubmittedCancel::Unknown,
                        Some(row) if unknown && !row.given_up => {
                            UnsubmittedCancel::Capturing(guard)
                        }
                        Some(row) => match row.verdict() {
                            crate::source::retention::CaptureVerdict::InProgress => {
                                UnsubmittedCancel::Capturing(guard)
                            }
                            crate::source::retention::CaptureVerdict::Abandoned if row.given_up => {
                                UnsubmittedCancel::Abandoned
                            }
                            crate::source::retention::CaptureVerdict::Abandoned => {
                                UnsubmittedCancel::OwnerGone(guard)
                            }
                            crate::source::retention::CaptureVerdict::Elsewhere => {
                                UnsubmittedCancel::Unknown
                            }
                        },
                    })
                })
                .await?;
                #[cfg(test)]
                captured
                    .retention_test
                    .reached("cancel_before_answer")
                    .await;
                let stopping = || Reply::ControlError {
                    error: crate::error::ApiError::new(
                        crate::error::ErrorCode::CommunicationUnknown,
                        "resident is stopping",
                    ),
                };
                let mut abandoned = false;
                let owner_gone = matches!(found, Ok(UnsubmittedCancel::OwnerGone(_)));
                let answer = match found {
                    Ok(
                        UnsubmittedCancel::Capturing(guard) | UnsubmittedCancel::OwnerGone(guard),
                    ) => {
                        let gate = admission.lock().await;
                        if *gate || coordinator.is_fenced() {
                            stopping()
                        } else {
                            abandoned = owner_gone;
                            let owner = coordinator.clone();
                            let accepted = tokio::task::spawn_blocking(move || {
                                let accepted = owner.store().cancel_control_of_capture(
                                    target,
                                    expected_control_revision,
                                    request_id,
                                    wall_ms(),
                                );
                                // Held until the cancel is committed.
                                drop(guard);
                                accepted
                            })
                            .await?;
                            match accepted {
                                Ok(snapshot) => {
                                    coordinator.clear_prefetch(&clear_target);
                                    Reply::Cancelled { snapshot }
                                }
                                Err(error) => refused(error),
                            }
                        }
                    }
                    // No capture in progress was read. Since the first look
                    // an enqueue may have committed the run and released its
                    // owner row (the admission lock was not held meanwhile),
                    // so "no row" is not yet "no run": the run is looked for
                    // once more, under the admission lock. A run that has a
                    // row now is cancelled as any other; only a second "not
                    // found" is answered as one, and writes nothing.
                    other => {
                        let gate = admission.lock().await;
                        if *gate || coordinator.is_fenced() {
                            stopping()
                        } else {
                            let owner = coordinator.clone();
                            let again = tokio::task::spawn_blocking(move || {
                                owner.store().cancel_control(
                                    target,
                                    expected_control_revision,
                                    request_id,
                                    wall_ms(),
                                )
                            })
                            .await?;
                            match (again, other) {
                                (Ok(snapshot), _) => {
                                    coordinator.clear_prefetch(&clear_target);
                                    Reply::Cancelled { snapshot }
                                }
                                (Err(error), _)
                                    if error.code() != crate::error::ErrorCode::NotFound =>
                                {
                                    refused(error)
                                }
                                // The owner row could not be read: not an
                                // answer about the run.
                                (Err(_), Err(busy))
                                    if busy.is::<crate::source::retention::ForegroundBusy>() =>
                                {
                                    Reply::ControlError {
                                        error: crate::source::classify::api_error_of(&busy),
                                    }
                                }
                                // Nor is any other failure to read it (the
                                // store or the index cannot be opened or
                                // read): an enqueue that passed its check
                                // may be about to commit the run, and "not
                                // found" would end the command's cancel.
                                // The answer asks for the cancel again.
                                (Err(_), Err(_)) => Reply::ControlError {
                                    error: crate::error::ApiError::new(
                                        crate::error::ErrorCode::CommunicationUnknown,
                                        "the owner of the capture of this run could not be read; send the cancel again",
                                    ),
                                },
                                (Err(error), Ok(found)) => {
                                    abandoned = matches!(found, UnsubmittedCancel::Abandoned);
                                    refused(error)
                                }
                            }
                        }
                    }
                };
                // The answer first: what an abandoned capture left is deleted
                // in this request (spec 25.4 (b), "消す時点" (2)), but the
                // deletion waits for locks and syncs every unlink, and the
                // client waits for the answer only so long.
                let written = write_message(&mut stream, &answer).await;
                if abandoned {
                    abandon_capture(coordinator.clone(), captured.clone(), run, false).await;
                }
                return written.map_err(Into::into);
            }
            Operation::Health => match super::macos::RunningIdentity::observe(std::process::id()) {
                Ok(process) => Reply::Health {
                    cluster_id: coordinator.store().cluster_id().clone(),
                    coordinator_id: coordinator.store().coordinator_id().clone(),
                    worker_id,
                    epoch: coordinator.epoch(),
                    ready: worker_client.ping(Duration::from_secs(1)).await.is_ok(),
                    process,
                },
                Err(_) => Reply::Error {
                    message: "resident process identity unknown".into(),
                },
            },
            // Answered before admission; never reaches this match.
            Operation::ListWorkers { .. }
            | Operation::ReloadWorkers
            | Operation::ForgetWorker { .. }
            | Operation::Build => Reply::Error {
                message: "handled outside admission".into(),
            },
            Operation::Ping => Reply::Ready {
                epoch: coordinator.store().epoch(),
            },
            Operation::Submit {
                run_id,
                source_id,
                tasks,
                origin,
            } => {
                drop(gate);
                let answer = if !submit_count_is_valid(&tasks) {
                    Reply::Error {
                        message: "submit requires 1..64 tasks".into(),
                    }
                } else {
                    let source = source_id.clone();
                    let expected = tasks[0].1.manifest_digest.clone();
                    if tasks
                        .iter()
                        .any(|(_, task)| task.manifest_digest != expected || task.has_secret_bundle)
                    {
                        return write_message(
                            &mut stream,
                            &Reply::Error {
                                message:
                                    "source digests must match; secret forwarding is unavailable"
                                        .into(),
                            },
                        )
                        .await
                        .map_err(Into::into);
                    }
                    let owner = coordinator.clone();
                    let checked = tokio::task::spawn_blocking(
                        move || -> anyhow::Result<crate::source::retention::Guard> {
                            let mutation = owner.store().source_mutation_guard_foreground()?;
                            let ci =
                                crate::source::classify::ci_id_of(&source).ok_or_else(|| {
                                    anyhow::anyhow!("source is not a captured source")
                                })?;
                            let manifest = sources.manifest(&ci)?.ok_or_else(|| {
                                anyhow::anyhow!("source has not reached the local worker")
                            })?;
                            crate::source::store::verify_manifest(&manifest)?;
                            allowed.check(manifest.repository_id.as_deref())?;
                            let digest =
                                Digest::parse(&manifest.manifest_digest).or_else(|_| {
                                    Digest::parse(&format!("sha256:{}", manifest.manifest_digest))
                                })?;
                            anyhow::ensure!(digest == expected, "source manifest digest mismatch");
                            owner
                                .store()
                                .put_source_ref(&source, &expected, wall_ms())?;
                            Ok(mutation)
                        },
                    )
                    .await?;
                    let source_guard = match checked {
                        Ok(guard) => guard,
                        Err(e)
                            if e.downcast_ref::<crate::storage::StorageError>()
                                .is_some_and(|e| {
                                    matches!(e, crate::storage::StorageError::SourceBusy)
                                }) =>
                        {
                            return write_message(
                                &mut stream,
                                &Reply::ControlError {
                                    error: crate::error::ApiError::new(
                                        crate::error::ErrorCode::SourceBusy,
                                        "captured inputs are temporarily busy",
                                    ),
                                },
                            )
                            .await
                            .map_err(Into::into);
                        }
                        Err(e) if e.is::<Denied>() => {
                            return write_message(
                                &mut stream,
                                &Reply::ControlError {
                                    error: crate::error::ApiError::new(
                                        crate::error::ErrorCode::InvalidInput,
                                        e.to_string(),
                                    ),
                                },
                            )
                            .await
                            .map_err(Into::into);
                        }
                        Err(e) => {
                            return write_message(
                                &mut stream,
                                &Reply::Error {
                                    message: e.to_string(),
                                },
                            )
                            .await
                            .map_err(Into::into);
                        }
                    };
                    let gate = admission.lock().await;
                    anyhow::ensure!(!*gate && !coordinator.is_fenced(), "resident is stopping");
                    match coordinator
                        .enqueue_guarded(run_id.clone(), source_id, tasks, source_guard, origin)
                        .await
                    {
                        Ok(()) => Reply::Accepted { run_id },
                        Err(e) => Reply::Error {
                            message: e.to_string(),
                        },
                    }
                };
                return write_message(&mut stream, &answer)
                    .await
                    .map_err(Into::into);
            }
            Operation::SubmitCaptured {
                run_id,
                source_id,
                tasks,
                origin,
            } => {
                // Capture validation runs outside admission; delivery is a background job.
                drop(gate);
                let source = source_id.clone();
                let run = run_id.clone();
                let capture = captured.clone();
                let mut stopping = stop.subscribe();
                let halted = stop.subscribe();
                let owner = coordinator.clone();
                let checked = tokio::task::spawn_blocking(
                    move || -> anyhow::Result<(Digest, bool, crate::source::retention::Guard)> {
                        // The command awaits this answer for 300 s, so the
                        // lock is waited for as long as its own capture
                        // waits, not the 2 s of a control request; a stop
                        // ends the wait at once.
                        let mutation = capture.sources.capture_guard(|| *halted.borrow())?;
                        // Spec 25.4 (b): under the guard this enqueue holds
                        // until its commit, the capture of a run that has no
                        // row yet must still be claimed by its owner and
                        // bound. The abandonment takes the same lock
                        // exclusively, so it either ran before this (and the
                        // row is gone) or runs after the commit (and finds
                        // the run).
                        if !owner.store().has_run(&run)? {
                            let capturing = capture
                                .sources
                                .capture_owner(&run)?
                                .is_some_and(|row| !row.given_up);
                            if !capturing || capture.sources.run_record(&run)?.is_none() {
                                return Err(CaptureAbandoned(run).into());
                            }
                        }
                        drop(owner);
                        let id = crate::source::classify::ci_id_of(&source)
                            .ok_or_else(|| anyhow::anyhow!("invalid source"))?;
                        anyhow::ensure!(
                            capture.sources.source_of_run(&run)?.as_deref() == Some(&id),
                            "run source binding mismatch"
                        );
                        let manifest = capture
                            .sources
                            .manifest(&id)?
                            .ok_or_else(|| anyhow::anyhow!("source unavailable"))?;
                        crate::source::store::verify_manifest(&manifest)?;
                        allowed.check(manifest.repository_id.as_deref())?;
                        capture.vault.load(
                            &run,
                            &manifest.secret_files,
                            &capture.current_key()?,
                        )?;
                        Ok((
                            Digest::parse(&manifest.manifest_digest).or_else(|_| {
                                Digest::parse(&format!("sha256:{}", manifest.manifest_digest))
                            })?,
                            !manifest.secret_files.is_empty(),
                            mutation,
                        ))
                    },
                );
                let result = async {
                    let (digest, has_secrets, source_guard) = tokio::select! {
                        biased;
                        _=stopping.wait_for(|stopped| *stopped)=>anyhow::bail!("resident is stopping"),
                        checked=checked=>checked??,
                    };
                    anyhow::ensure!(
                        submit_count_is_valid(&tasks),
                        "submit requires 1..64 tasks"
                    );
                    anyhow::ensure!(
                        tasks.iter().all(|(_, task)| task.manifest_digest == digest
                            && task.has_secret_bundle == (has_secrets && !task.in_place)),
                        "source digest mismatch"
                    );
                    #[cfg(test)]
                    captured
                        .retention_test
                        .reached("enqueue_before_commit")
                        .await;
                    let guard = admission.lock().await;
                    anyhow::ensure!(!*guard && !coordinator.is_fenced(), "resident is stopping");
                    let owner = coordinator.clone();
                    let source = source_id.clone();
                    tokio::task::spawn_blocking(move || {
                        owner.store().put_source_ref(&source, &digest, wall_ms())
                    })
                    .await??;
                    coordinator
                        .enqueue_guarded(run_id.clone(), source_id, tasks, source_guard, origin)
                        .await?;
                    Ok::<_, anyhow::Error>(())
                }
                .await;
                // The hand-over (spec 25.4 (b)): the run row is committed, so
                // the capture is the run's and its owner row goes. A refusal
                // ends the capture instead: what it left is deleted in this
                // request, unless the resident is stopping (then the next
                // start's first pass does it).
                let refused = match &result {
                    Ok(()) => {
                        let (inputs, run) = (captured.clone(), run_id.clone());
                        let _ = tokio::task::spawn_blocking(move || {
                            inputs.sources.release_capture(&run)
                        })
                        .await;
                        None
                    }
                    Err(_) if *stop.borrow() || coordinator.is_fenced() => None,
                    Err(_) => Some(run_id.clone()),
                };
                let answer = match result {
                    Ok(()) => Reply::Accepted { run_id },
                    // Still `SOURCE_BUSY` (nothing was started; the command
                    // may be run again), but this request is over: its
                    // capture is given up below, so the same enqueue sent
                    // again would be refused.
                    Err(e) if e.is::<crate::source::retention::ForegroundBusy>() => {
                        Reply::ControlError {
                            error: crate::error::ApiError::new(
                                crate::error::ErrorCode::SourceBusy,
                                SUBMIT_BUSY,
                            ),
                        }
                    }
                    Err(e) if e.is::<CaptureAbandoned>() => Reply::ControlError {
                        error: crate::error::ApiError::new(
                            crate::error::ErrorCode::NotFound,
                            e.to_string(),
                        ),
                    },
                    Err(e) if e.is::<Denied>() => Reply::ControlError {
                        error: crate::error::ApiError::new(
                            crate::error::ErrorCode::InvalidInput,
                            e.to_string(),
                        ),
                    },
                    Err(e) => Reply::Error {
                        message: e.to_string(),
                    },
                };
                // The answer first, then the deletion (as for a cancel).
                let written = write_message(&mut stream, &answer).await;
                if let Some(run) = refused {
                    abandon_capture(coordinator.clone(), captured.clone(), run, true).await;
                }
                return written.map_err(Into::into);
            }
            Operation::Task { task_id } => {
                let coordinator = coordinator.clone();
                match tokio::task::spawn_blocking(move || {
                    coordinator.store().latest_attempt_of_task(&task_id)
                })
                .await?
                {
                    Ok(records) => Reply::Task {
                        attempts: records
                            .into_iter()
                            .map(|a| Attempt {
                                attempt_id: a.attempt_id,
                                state: a.state,
                                observation: a.observation,
                                termination: a.termination,
                                receipts: a.receipts,
                            })
                            .collect(),
                    },
                    Err(e) => Reply::Error {
                        message: e.to_string(),
                    },
                }
            }
            Operation::RecordStatus { run_id, record } => {
                let (coordinator, run) = (coordinator.clone(), run_id.clone());
                let kept = tokio::task::spawn_blocking(move || {
                    let record = serde_json::to_value(&record)
                        .map_err(|e| crate::storage::StorageError::Invalid(e.to_string()))?;
                    coordinator.store().record_github_status(
                        &run,
                        &record,
                        crate::platform::clock::wall_ms(),
                    )
                })
                .await?;
                match kept {
                    Ok(()) => Reply::Accepted { run_id },
                    Err(e) => Reply::Error {
                        message: e.to_string(),
                    },
                }
            }
            Operation::Query { .. }
            | Operation::Estimate { .. }
            | Operation::EstimateTask { .. }
            | Operation::PlacementPreview { .. }
            | Operation::EnvReport { .. }
            | Operation::EnvSync { .. }
            | Operation::ResolveToolchains { .. }
            | Operation::CheckPreparation { .. } => {
                unreachable!("read handled before admission")
            }
            Operation::Shutdown => {
                *gate = true;
                let _ = stop.send(true);
                Reply::Stopping
            }
        }
    };
    drop(gate);
    write_message(&mut stream, &reply).await?;
    Ok(())
}
/// `retry` found the retained source unreadable: the same top line as when
/// it is gone, then why.
fn retained_source_unavailable(cause: &dyn std::fmt::Display) -> crate::storage::StorageError {
    crate::storage::StorageError::Immutable(format!(
        "retained source unavailable; submit a new run ({cause})"
    ))
}
fn request_admissible(request: &Request, client: &Client) -> bool {
    matches!(request.schema_version, 2..=6)
        && (request.schema_version >= 6 || !request.operation.requires_discovery())
        && (request.schema_version >= 5 || !request.operation.requires_ci())
        && (request.schema_version >= 3 || !request.operation.requires_capabilities())
        && (request.schema_version >= 4 || !request.operation.requires_toolchains())
        && credentials_match(request.cluster_id.as_str(), &request.owner_token, client)
}

/// The two fields of a request that prove the peer, read without decoding
/// the rest (unknown fields are ignored).
#[derive(Deserialize)]
struct Credentials<'a> {
    #[serde(borrow)]
    cluster_id: &'a str,
    #[serde(borrow)]
    owner_token: &'a str,
}
/// Whether the credentials are the resident's own. Both are compared in full,
/// in time that does not depend on where they first differ.
fn credentials_match(cluster_id: &str, owner_token: &str, client: &Client) -> bool {
    let cluster = constant_time_eq(cluster_id.as_bytes(), client.cluster_id.as_str().as_bytes());
    let owner = constant_time_eq(owner_token.as_bytes(), client.owner_token.as_bytes());
    cluster & owner
}
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = u8::from(a.len() != b.len());
    for (i, x) in b.iter().enumerate() {
        diff |= a.get(i).copied().unwrap_or(0) ^ x;
    }
    diff == 0
}
/// At most 200 characters of a message built from what a peer sent.
fn truncated(text: &str) -> String {
    text.chars().take(200).collect()
}
#[cfg(test)]
async fn read_message<T: DeserializeOwned>(stream: &mut UnixStream) -> io::Result<T> {
    read_message_with_timeout(stream, IO_TIMEOUT).await
}
async fn read_message_with_timeout<T: DeserializeOwned>(
    stream: &mut UnixStream,
    timeout: Duration,
) -> io::Result<T> {
    let bytes = read_frame(stream, timeout).await?;
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}
/// One length-prefixed frame, undecoded.
async fn read_frame(stream: &mut UnixStream, timeout: Duration) -> io::Result<Vec<u8>> {
    tokio::time::timeout(timeout, async {
        let length = stream.read_u32().await? as usize;
        if length == 0 || length > MAX_REQUEST_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "parent frame size",
            ));
        }
        let mut bytes = vec![0; length];
        stream.read_exact(&mut bytes).await?;
        Ok(bytes)
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "parent request timeout"))?
}
async fn write_message<T: Serialize>(stream: &mut UnixStream, message: &T) -> io::Result<()> {
    let bytes = serde_json::to_vec(message).map_err(io::Error::other)?;
    if bytes.len() > MAX_REQUEST_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "parent frame size",
        ));
    }
    tokio::time::timeout(IO_TIMEOUT, async {
        stream.write_u32(bytes.len() as u32).await?;
        stream.write_all(&bytes).await
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "parent response timeout"))?
}
fn uid() -> u32 {
    unsafe { libc::geteuid() }
}
pub(crate) fn private_dir(path: &Path) -> io::Result<()> {
    validate_components(path)?;
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() && m.uid() == uid() && m.permissions().mode() & 0o077 == 0 => Ok(()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "unsafe resident directory",
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            std::fs::DirBuilder::new().mode(0o700).create(path)
        }
        Err(e) => Err(e),
    }
}
pub(crate) fn validate_components(path: &Path) -> io::Result<()> {
    if !path.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "resident path must be absolute",
        ));
    }
    let mut current = PathBuf::new();
    for c in path.components() {
        match c {
            Component::RootDir | Component::Normal(_) => current.push(c),
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "resident path component",
                ))
            }
        }
        match std::fs::symlink_metadata(&current) {
            Ok(m) if m.file_type().is_symlink() => {
                // Name the refused component and the way out: nothing here is
                // resolved for the caller, so the real path has to be given.
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "symlinked resident path: {} is a symbolic link; give the real path instead (for the state directory, set HOME or XDG_STATE_HOME to the real path)",
                        current.display()
                    ),
                ));
            }
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
pub(super) fn reject_symlinks(path: &Path) -> io::Result<()> {
    for e in std::fs::read_dir(path)? {
        let e = e?;
        if e.file_type()?.is_symlink() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "symlinked resident state",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod bundle_fallback_tests;
#[cfg(test)]
mod capture_tests;
#[cfg(test)]
mod tests;

/// Open private regular files without following a link or blocking on a FIFO.
pub(crate) fn secure_file(path: &Path, writable: bool) -> io::Result<File> {
    validate_components(path)?;
    let file = OpenOptions::new()
        .read(true)
        .write(writable)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.nlink() != 1 || meta.uid() != uid() || meta.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "unsafe resident file",
        ));
    }
    Ok(file)
}
pub(crate) fn check_private_dir(path: &Path) -> io::Result<()> {
    validate_components(path)?;
    let meta = std::fs::symlink_metadata(path)?;
    if !meta.is_dir() || meta.uid() != uid() || meta.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "unsafe resident directory",
        ));
    }
    Ok(())
}
