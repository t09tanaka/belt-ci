//! Wire contract between coordinator and worker (spec chapter 11): request and
//! response DTOs for every operation, canonical JSON, and `payload_hash`.
//!
//! This module only defines types. Framing and transport belong to the protocol
//! layer; persistence belongs to storage.
//!
//! Request identity:
//! * every request carries a `request_id`;
//! * `submit_attempt` is idempotent on `attempt_id + payload_hash` (same pair
//!   returns the existing state, same attempt with another hash is `CONFLICT`);
//! * state-changing requests other than submit are idempotent on `request_id`
//!   (and `renew_lease` also on `lease_seq`);
//! * read-only requests are repeatable.
//!
//! `payload_hash` is `sha256` over the canonical JSON of the submitted
//! [`AttemptPayload`]; [`content_hash`] gives every other request a comparable
//! hash that ignores `request_id`, so a replay with the same id but different
//! content is detectable. Bulk and secret bytes are never hashed: see
//! [`content_hash`].
//!
//! Retire, cancel and late requests (the contract every worker implements):
//! * `retire_attempt` writes a tombstone; it is kept for the cluster's
//!   lifetime;
//! * `get_attempt` on a retired attempt is never `NOT_FOUND`: it answers the
//!   status with `retired: true` (or the `RETIRED` error when only a tombstone
//!   exists, see [`CancelAttemptRequest`]);
//! * a `submit_attempt` that arrives after the tombstone is refused with
//!   `RETIRED`, and so is any other mutation of that attempt;
//! * a `cancel_attempt` for an attempt that has not arrived yet also writes a
//!   tombstone, and the submit that arrives later is refused with `RETIRED`, so
//!   a cancelled attempt never spawns late.

use std::collections::BTreeMap;
use std::fmt;

use base64::Engine as _;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{json, Value};
use thiserror::Error;

use crate::error::ApiError;
use crate::ids::*;
use crate::state::{
    check_termination, AttemptState, Exit, Observation, Receipt, Receipts, StepState, Termination,
    TerminationStateError,
};

// ---------------------------------------------------------------------------
// schema version, canonical JSON, hashing
// ---------------------------------------------------------------------------

/// Version of every wire DTO's shape.
pub const WIRE_SCHEMA_VERSION: u32 = 1;

/// The `schema_version` field. It serializes as a number and deserializes any
/// number: a peer that speaks another version must still be able to read
/// `hello` and error replies to learn that. Whether the version is the one this
/// build speaks is a separate decision for the protocol layer, taken after
/// `hello`: call [`SchemaVersion::ensure_current`] (or
/// [`Request::ensure_current_schema`] and friends) on every other message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SchemaVersion(pub u32);

/// A schema version this build does not speak.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("unsupported schema_version {got}, expected {expected}")]
pub struct UnsupportedSchemaVersion {
    pub got: u32,
    pub expected: u32,
}

impl SchemaVersion {
    pub const CURRENT: SchemaVersion = SchemaVersion(WIRE_SCHEMA_VERSION);

    /// The post-`hello` check: only [`WIRE_SCHEMA_VERSION`] is accepted.
    pub fn ensure_current(self) -> Result<(), UnsupportedSchemaVersion> {
        if self == Self::CURRENT {
            Ok(())
        } else {
            Err(UnsupportedSchemaVersion {
                got: self.0,
                expected: WIRE_SCHEMA_VERSION,
            })
        }
    }
}

impl Default for SchemaVersion {
    fn default() -> Self {
        Self::CURRENT
    }
}

impl Serialize for SchemaVersion {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u32(self.0)
    }
}

impl<'de> Deserialize<'de> for SchemaVersion {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        u32::deserialize(d).map(SchemaVersion)
    }
}

/// Canonical JSON could not be produced.
#[derive(Debug, Error)]
pub enum CanonicalError {
    #[error("value does not serialize: {0}")]
    Serialize(#[from] serde_json::Error),
    #[error("non-integer number `{0}` is not allowed in canonical JSON")]
    Float(String),
}

/// Canonical JSON text: object keys sorted bytewise, no insignificant
/// whitespace, integers only. Independent of struct field order and of any
/// `preserve_order` feature of `serde_json`.
pub fn canonical_json(value: &Value) -> Result<String, CanonicalError> {
    let mut out = String::new();
    write_canonical(value, &mut out)?;
    Ok(out)
}

fn write_canonical(value: &Value, out: &mut String) -> Result<(), CanonicalError> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            if n.is_f64() {
                return Err(CanonicalError::Float(n.to_string()));
            }
            out.push_str(&n.to_string());
        }
        Value::String(s) => out.push_str(&serde_json::to_string(s)?),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(item, out)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (i, key) in keys.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(key)?);
                out.push(':');
                write_canonical(&map[*key], out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

/// `sha256` of the canonical JSON of `value`.
pub fn payload_hash<T: Serialize>(value: &T) -> Result<PayloadHash, CanonicalError> {
    let v = serde_json::to_value(value)?;
    Ok(Digest::of_bytes(canonical_json(&v)?.as_bytes()))
}

/// The text [`content_hash`] digests: the request's canonical JSON without
/// `request_id`, with bulk and secret bytes replaced by what identifies them.
///
/// * `secret_bundle_put`: the plaintext `content` is dropped; each file
///   contributes its `path` and its HMAC digest. No plain hash of secret
///   content is made anywhere.
/// * `blob_put`: `data` is dropped; `digest`, `offset` and `total_size` stay.
///   Chunk bytes are verified against the blob digest, not by this hash.
fn content_hash_input(request: &Request) -> Result<String, CanonicalError> {
    // every request serializes to a JSON object (tagged by `op`)
    let mut map: serde_json::Map<String, Value> =
        serde_json::from_value(serde_json::to_value(request)?)?;
    map.remove("request_id");
    match request {
        Request::BlobPut(_) => {
            map.remove("data");
        }
        Request::BlobPutBatch(r) => {
            let objects = r
                .objects
                .iter()
                .map(|o| json!({"digest": o.digest, "size": o.data.0.len()}))
                .collect();
            map.insert("objects".to_string(), Value::Array(objects));
        }
        Request::SecretBundlePut(r) => {
            let files = r
                .files
                .iter()
                .map(|f| json!({"path": f.path, "hmac_digest": f.hmac_digest}))
                .collect();
            map.insert("files".to_string(), Value::Array(files));
        }
        _ => {}
    }
    canonical_json(&Value::Object(map))
}

/// Hash of a request's content with the top-level `request_id` removed, so a
/// replay with the same id but different content is detectable. Plaintext
/// secrets and blob chunk bytes are not hashed; see the input rules above.
pub fn content_hash(request: &Request) -> Result<PayloadHash, CanonicalError> {
    Ok(Digest::of_bytes(content_hash_input(request)?.as_bytes()))
}

// ---------------------------------------------------------------------------
// operations and identity
// ---------------------------------------------------------------------------

/// How a request is deduplicated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Idempotency {
    /// `attempt_id + payload_hash`.
    AttemptAndPayload,
    /// `request_id`.
    RequestId,
    /// No state change; may be repeated freely.
    ReadOnly,
}

/// Every protocol operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Hello,
    Inspect,
    Forecast,
    SubmitAttempt,
    GetAttempt,
    ListAttempts,
    RenewLease,
    CancelAttempt,
    RetireAttempt,
    WatchEvents,
    ReadLog,
    GetResult,
    AckCollected,
    BlobPut,
    BlobPutBatch,
    BlobGet,
    BlobVerify,
    SecretBundlePut,
    EnvReport,
    EnvSync,
    ForecastCommand,
    ResolveToolchains,
    PreparationProbe,
    WorkflowArtifact,
    /// The mutual proof of group membership that follows `hello`.
    GroupProof,
    /// The notice that a worker identity was retired.
    IdentityRetired,
    /// A member reads and submits no more of an attempt (spec 25.6).
    ReleaseAttempt,
    /// The terminal attempts of a member that were neither acknowledged nor
    /// released, one page (spec 25.6).
    ListUnreleased,
}

impl Operation {
    pub const ALL: [Operation; 28] = [
        Operation::Hello,
        Operation::Inspect,
        Operation::Forecast,
        Operation::SubmitAttempt,
        Operation::GetAttempt,
        Operation::ListAttempts,
        Operation::RenewLease,
        Operation::CancelAttempt,
        Operation::RetireAttempt,
        Operation::WatchEvents,
        Operation::ReadLog,
        Operation::GetResult,
        Operation::AckCollected,
        Operation::BlobPut,
        Operation::BlobPutBatch,
        Operation::BlobGet,
        Operation::BlobVerify,
        Operation::SecretBundlePut,
        Operation::EnvReport,
        Operation::EnvSync,
        Operation::ForecastCommand,
        Operation::ResolveToolchains,
        Operation::PreparationProbe,
        Operation::WorkflowArtifact,
        Operation::GroupProof,
        Operation::IdentityRetired,
        Operation::ReleaseAttempt,
        Operation::ListUnreleased,
    ];

    pub fn idempotency(self) -> Idempotency {
        match self {
            Operation::SubmitAttempt => Idempotency::AttemptAndPayload,
            Operation::WorkflowArtifact
            | Operation::RenewLease
            | Operation::CancelAttempt
            | Operation::RetireAttempt
            | Operation::AckCollected
            | Operation::BlobPut
            | Operation::BlobPutBatch
            | Operation::SecretBundlePut
            | Operation::IdentityRetired
            | Operation::ReleaseAttempt
            | Operation::EnvSync => Idempotency::RequestId,
            Operation::Hello
            | Operation::GroupProof
            | Operation::Inspect
            | Operation::Forecast
            | Operation::ForecastCommand
            | Operation::GetAttempt
            | Operation::ListAttempts
            | Operation::WatchEvents
            | Operation::ReadLog
            | Operation::GetResult
            | Operation::BlobGet
            | Operation::BlobVerify
            | Operation::EnvReport
            | Operation::ResolveToolchains
            | Operation::ListUnreleased
            | Operation::PreparationProbe => Idempotency::ReadOnly,
        }
    }
}

// ---------------------------------------------------------------------------
// shared building blocks
// ---------------------------------------------------------------------------

/// Bytes carried inside JSON as standard base64.
#[derive(Clone, PartialEq, Eq)]
pub struct Bytes(pub Vec<u8>);

impl Serialize for Bytes {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(&self.0))
    }
}

impl<'de> Deserialize<'de> for Bytes {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        base64::engine::general_purpose::STANDARD
            .decode(s.as_bytes())
            .map(Bytes)
            .map_err(D::Error::custom)
    }
}

impl fmt::Debug for Bytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Bytes({} bytes)", self.0.len())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogStream {
    Stdout,
    Stderr,
}

// ---------------------------------------------------------------------------
// hello
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelloRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub cluster_id: ClusterId,
    pub coordinator_id: CoordinatorId,
    pub coordinator_epoch: CoordinatorEpoch,
    /// Protocol versions the coordinator speaks.
    pub protocol_versions: Vec<u32>,
    pub features: Vec<String>,
}

/// The answer to `hello`: the protocol version and the features, and a nonce
/// for the group proof that follows. It says nothing about who answers: the
/// worker's identity, epoch, profile and capabilities are in
/// [`GroupProofResponse`], after the peer proved it is a member (spec 24.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HelloResponse {
    pub schema_version: SchemaVersion,
    /// The version chosen from the coordinator's list.
    pub protocol_version: u32,
    pub features: Vec<String>,
    /// Used once: the connecting member's proof answers it.
    pub nonce: String,
}

/// The connecting member's proof that it holds the group key, sent once,
/// right after `hello`. The group and the coordinator id are the ones the
/// `hello` of this connection carried.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupProofRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    /// The name of the connecting member.
    pub member: WorkerId,
    /// The fingerprint of the key the proof was made with.
    pub key_fingerprint: String,
    /// Used once: the receiving member's proof answers it.
    pub nonce: String,
    /// HMAC over the group, the coordinator id, `member` and the receiving
    /// side's nonce.
    pub proof: String,
}

/// The receiving member's proof and, only now, who it is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupProofResponse {
    pub schema_version: SchemaVersion,
    /// HMAC over the receiving member's name and the connecting side's nonce.
    pub proof: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<crate::toolchain::capability::WorkerCapabilities>,
    /// The receiving member's name.
    pub worker_id: WorkerId,
    pub worker_boot_id: WorkerBootId,
    pub agent_epoch: AgentEpoch,
    pub profile: String,
    pub profile_fingerprint: Digest,
    /// The highest epoch the worker has seen of the connecting member.
    pub coordinator_epoch: CoordinatorEpoch,
}

/// A member tells a worker that it retired the identity the worker still
/// answers with (spec 24.3). Sent once, before the connection is closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdentityRetiredRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub coordinator_id: CoordinatorId,
    pub worker_id: WorkerId,
    /// The identity that was retired.
    pub worker_boot_id: WorkerBootId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityRetiredResponse {
    pub schema_version: SchemaVersion,
    pub worker_id: WorkerId,
    pub worker_boot_id: WorkerBootId,
}

/// The feature under which a member sends `release_attempt` and
/// `list_unreleased`, and a worker deletes an attempt at its
/// acknowledgement (spec 25.6).
pub const ATTEMPT_RELEASE_FEATURE: &str = "attempt_release_v1";

/// The feature under which a coordinator sends `blob_put` chunks of up to
/// 256 KiB, several at a time, at contiguous offsets. A worker takes them in
/// the order they arrived on the connection and answers where it stands, as
/// for a single chunk, so the sender can start again from that offset.
pub const BLOB_WINDOW_FEATURE: &str = "blob_window_v1";

/// The feature under which a coordinator sends several whole small files of
/// a source in one `blob_put_batch` request.
pub const BLOB_BATCH_FEATURE: &str = "blob_batch_v1";

/// The feature under which the bulk bytes of a frame (a blob chunk, log
/// bytes, an artifact chunk) travel beside its JSON instead of inside it as
/// base64 (spec 11, [`crate::protocol::binary`]).
pub const BINARY_FRAME_FEATURE: &str = "binary_frame_v1";

/// The feature under which those bytes may be zstd-compressed, section by
/// section, when that pays. Only with [`BINARY_FRAME_FEATURE`].
pub const ZSTD_FRAME_FEATURE: &str = "zstd_frame_v1";

/// Most objects one `blob_put_batch` carries; a worker refuses more.
pub const BLOB_BATCH_MAX_OBJECTS: usize = 64;

/// Most bytes of file content one `blob_put_batch` carries (1 MiB, about
/// 1.4 MiB once base64 is applied: well inside a 2 MiB frame); a worker
/// refuses more.
pub const BLOB_BATCH_MAX_BYTES: usize = 1 << 20;

/// "This member reads nothing more of this attempt and submits it no
/// more" (spec 25.6 (a)). No generation or digest: a member that pruned the
/// run has neither. A `control` request, so it keeps its place behind the
/// submits written before it on the same connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseAttemptRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub attempt_id: AttemptId,
}

/// The release was accepted (now, or before: a resend gets the same
/// answer while the record stays; after that it is `NOT_FOUND`, which the
/// member also takes as done).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseAttemptResponse {
    pub schema_version: SchemaVersion,
    pub attempt_id: AttemptId,
}

/// One page of the terminal attempts of the asking member that got neither
/// `ack_collected` nor `release_attempt`, in attempt id order after
/// `after`; `limit` is at most 500.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListUnreleasedRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    #[serde(default)]
    pub after: Option<AttemptId>,
    pub limit: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListUnreleasedResponse {
    pub schema_version: SchemaVersion,
    pub attempts: Vec<AttemptId>,
    /// More follow after the last one.
    pub more: bool,
}

// ---------------------------------------------------------------------------
// inspect
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InspectRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preparation_observations:
        Option<crate::setup::observation_transport::ObservationPageRequest>,
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InspectResponse {
    /// Whether this host has non-terminal runs it submitted itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub own_runs_active: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preparation_observations: Option<crate::setup::observation_transport::ObservationPage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<crate::toolchain::capability::WorkerCapabilities>,
    pub schema_version: SchemaVersion,
    pub worker_id: WorkerId,
    pub worker_boot_id: WorkerBootId,
    pub agent_epoch: AgentEpoch,
    pub snapshot_digest: SnapshotDigest,
    pub policy_digest: PolicyDigest,
    pub active_task: u32,
    pub prefetch_pending: u32,
    pub max_active_task: u32,
    pub prefetch_per_worker: u32,
    pub disk_free_bytes: u64,
    pub draining: bool,
    /// The admission window of this worker (`shared_admission_v1`; a worker
    /// of this build always answers it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<AdmissionWindow>,
    /// How busy the worker's task-traffic-controller is (its ledger, read
    /// without writing). Absent from a worker that does not say it, or when
    /// the ledger could not be read in a moment: not "an empty queue".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traffic: Option<TrafficWindow>,
}

/// The queue of a worker's task-traffic-controller at one moment: its CPU
/// budget, the weight of the commands that run, and the commands that wait
/// for the budget (a count and their weights). Numbers only. Unknown keys
/// are ignored, so a later build may add more.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrafficWindow {
    pub budget: u32,
    pub running_weight: u32,
    pub queued: u32,
    pub queued_weight: u32,
}

/// The admission window of a worker (spec 24.4): one budget over the
/// attempts of every member, set by the worker's own configuration. Counts
/// only; nothing of another member's attempts is named.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionWindow {
    /// How many attempts that are not terminal the worker holds at most:
    /// its own `max_active_task` plus its own `prefetch_per_worker`.
    pub limit: u64,
    /// How many it holds now, of every member.
    pub used: u64,
    /// Of `used`, the attempts of the member that asked.
    pub own: u64,
    /// Of `used`, the attempts of the other members.
    pub foreign: u64,
}

impl AdmissionWindow {
    /// Whether one more attempt fits.
    pub fn has_room(&self) -> bool {
        self.used < self.limit
    }

    /// Whether other members have work in the window.
    pub fn shared(&self) -> bool {
        self.foreign > 0
    }
}

// ---------------------------------------------------------------------------
// forecast
// ---------------------------------------------------------------------------

/// Concurrency caps the real executor applies to a node's group, in the three
/// places a command can sit (spec chapter 9: 登録中・待機中・実行中). `None` is
/// no cap on that stage.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConcurrencyLimits {
    #[serde(default)]
    pub max_registered: Option<u32>,
    #[serde(default)]
    pub max_waiting: Option<u32>,
    #[serde(default)]
    pub max_running: Option<u32>,
}

/// Ties a plan node to the real thing: which attempt and node it is, and the
/// ledger entry once it is registered. A registered node replaces its
/// provisional demand, so this is what prevents double counting (spec chapter 9).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Correlation {
    pub attempt_id: AttemptId,
    pub node_id: NodeId,
    /// The real ledger entry, once the node has been registered.
    #[serde(default)]
    pub ledger_entry: Option<String>,
}

/// One node of a [`WorkloadPlan`] (spec chapter 9 "WorkloadPlan"). Every
/// number is `None` when unknown; an absent value is never read as zero.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkloadNode {
    /// Opaque SDK step identity for this source, matrix task and working directory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ci_history_key: Option<crate::ids::Digest>,
    pub node_id: NodeId,
    #[serde(default)]
    pub depends_on: Vec<NodeId>,
    pub priority: i32,
    /// CPU weight for admission.
    #[serde(default)]
    pub weight: Option<u32>,
    #[serde(default)]
    pub predicted_rss_bytes: Option<u64>,
    #[serde(default)]
    pub predicted_runtime_ms: Option<u64>,
    /// Preparation outside admission (transfer etc.).
    #[serde(default)]
    pub external_delay_ms: Option<u64>,
    /// Relative time until the node may register.
    #[serde(default)]
    pub ready_in_ms: Option<u64>,
    #[serde(default)]
    pub concurrency: ConcurrencyLimits,
    pub correlation: Correlation,
    /// A shared setup builder the node waits for.
    #[serde(default)]
    pub shared_builder: Option<BuilderId>,
}

/// A node whose correlation does not match its plan.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("node `{node_id}` correlation does not match its plan or node id")]
pub struct PlanError {
    pub node_id: NodeId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkloadPlan {
    pub attempt_id: AttemptId,
    pub plan_digest: PlanDigest,
    pub expansion_seq: u64,
    pub nodes: Vec<WorkloadNode>,
}

impl WorkloadPlan {
    /// Every node's correlation names this plan's attempt and its own node id.
    pub fn check(&self) -> Result<(), PlanError> {
        for n in &self.nodes {
            if n.correlation.attempt_id != self.attempt_id || n.correlation.node_id != n.node_id {
                return Err(PlanError {
                    node_id: n.node_id.clone(),
                });
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForecastRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub coordinator_epoch: CoordinatorEpoch,
    pub workload: WorkloadPlan,
    /// Accepted but unacknowledged work the coordinator is sending elsewhere
    /// to this worker (the overlay); counted once.
    #[serde(default)]
    pub pending: Vec<WorkloadPlan>,
}

/// Read-only command forecast, negotiated as `forecast_command_v1`.
/// A repository identity names an existing canonical clone, never a path to create.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForecastCommandRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub coordinator_epoch: CoordinatorEpoch,
    pub version: u32,
    pub repository_id: Option<String>,
    pub cwd_relative: String,
    pub argv: Vec<String>,
    pub forecast: ForecastRequest,
}

/// Which nodes of which plan the worker already accounts for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Coverage {
    pub attempt_id: AttemptId,
    pub plan_digest: PlanDigest,
    pub expansion_seq: u64,
    pub node_ids: Vec<NodeId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Confidence {
    Low,
    Medium,
    High,
}

/// Where the runtime estimate comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeSource {
    /// From recorded history.
    Measured,
    /// From the configured fallback; ranking only, never shown as ETA.
    Fallback,
    Unknown,
}

/// Why a forecast value is missing or weak (spec chapter 9 "不確実な予測").
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Uncertainty {
    NoHistory,
    UnknownRss,
    /// A running entry went past its history.
    Overrun,
    /// Depends on a runtime condition not yet known.
    Conditional,
    /// A dynamic matrix has not expanded yet.
    DynamicMatrix,
    /// The live memory guard blocks admission.
    MemoryBlocked,
    StaleSample,
    ToolchainChanged,
}

/// Which [`ForecastTarget`] value a reason is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForecastField {
    ReadyInMs,
    QueueWaitAfterReadyMs,
    ExecutionMs,
    FinishInMs,
}

/// Why the node would currently wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitReason {
    MemoryBlocked,
    ConcurrencyLimit,
    QueueAhead,
    ExternalDelay,
    SharedBuilder,
}

/// Numbers that rest on a fallback runtime (the target has no history, or
/// work ahead of it has none). They order candidate workers and are never
/// shown as a time (spec chapter 9 "不確実な予測").
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForecastRanking {
    pub start_in_ms: Option<u64>,
    pub finish_in_ms: Option<u64>,
}

/// The forecast for the requested workload on this worker.
///
/// A value that cannot be computed is `null`, and `null_reasons` maps the field
/// to the reason. An existing entry running past its history is
/// `overrun`, never rounded to zero.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForecastTarget {
    pub plan_digest: PlanDigest,
    pub ready_in_ms: Option<u64>,
    pub queue_wait_after_ready_ms: Option<u64>,
    pub execution_ms: Option<u64>,
    pub finish_in_ms: Option<u64>,
    pub confidence: Confidence,
    pub runtime_source: RuntimeSource,
    #[serde(default)]
    pub history_count: u32,
    pub conditional: bool,
    #[serde(default)]
    pub overrun: bool,
    /// Present while the node would currently wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_reason: Option<WaitReason>,
    #[serde(default)]
    pub assumptions: Vec<String>,
    #[serde(default)]
    pub null_reasons: BTreeMap<ForecastField, Uncertainty>,
    /// Present when the times above are missing only because a runtime is
    /// not measured: what the fallback gives, for ordering workers. Absent
    /// when the worker cannot tell even that (an answer without it and
    /// without `finish_in_ms` says nothing about how free the worker is).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ranking: Option<ForecastRanking>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForecastResponse {
    pub schema_version: SchemaVersion,
    pub worker_id: WorkerId,
    pub worker_boot_id: WorkerBootId,
    pub agent_epoch: AgentEpoch,
    pub snapshot_digest: SnapshotDigest,
    pub policy_digest: PolicyDigest,
    pub ttl_ms: u64,
    pub coverage: Vec<Coverage>,
    pub target: ForecastTarget,
    /// How many attempts of other members the answer counts as demand
    /// (`shared_admission_v1`, spec 24.5). `coverage` names the asking
    /// member's attempts only; of the others there is this number and
    /// nothing else.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub foreign_demand: u32,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

// ---------------------------------------------------------------------------
// attempts
// ---------------------------------------------------------------------------

/// One command node of an attempt. `argv` is structured data; it is never
/// joined into a shell string.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandSpec {
    pub node_id: NodeId,
    pub argv: Vec<String>,
    /// Relative to the attempt workspace.
    pub cwd: String,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub depends_on: Vec<NodeId>,
    /// Execution timeout of this command; overrides the payload's
    /// `command_timeout_ms`. Queue wait never counts toward it.
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// The id of the [`SetupStep`] this command is. The worker leaves the
    /// command out when the template it verified holds that step. Not
    /// written when absent, so a command that is no setup step keeps its
    /// canonical JSON, and the payload its hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_step: Option<String>,
}

/// One install of a [`SetupSpec`] (spec chapter 8): what runs, where, with
/// which shell and environment. Two steps with the same text but another
/// shell, directory or environment are not the same step.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetupStep {
    /// Names the step; a [`CommandSpec::setup_step`] refers to it.
    pub id: String,
    /// Relative to the workspace root; empty for the root itself.
    #[serde(default)]
    pub dir: String,
    /// The script.
    pub run: String,
    /// `None` is bash.
    #[serde(default)]
    pub shell: Option<String>,
    /// The workflow, job and step `env:` put together.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Names of `env:` entries whose value is only known when the step runs
    /// (`needs`, matrix, step outputs). Such a step stays where it is: it
    /// is not prepared in advance, nor any step after it.
    #[serde(default)]
    pub unresolved_env: Vec<String>,
}

/// Whether a prepared template may be used by another run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReuseScope {
    /// Only by the run that made it (the run id is part of the key).
    Run,
    /// By later runs too, while the key holds.
    Persistent,
}

/// A secret that decides what the setup makes, by name and a digest of its
/// version. Its value is never part of anything stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretVersion {
    pub name: String,
    pub digest: String,
}

/// What an attempt asks of the worker's setup builder: the ordered install
/// steps of its task (spec chapter 8). The worker derives the template key
/// from this and its own OS, architecture and profile; no key comes from
/// the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetupSpec {
    pub steps: Vec<SetupStep>,
    #[serde(default)]
    pub toolchain: Vec<ToolRequirement>,
    pub scope: ReuseScope,
    /// A template older than this is not used.
    #[serde(default)]
    pub freshness_secs: Option<u64>,
    #[serde(default)]
    pub secrets: Vec<SecretVersion>,
    /// `--no-cache` or `[ci] no_cache`: no template of another run is used.
    #[serde(default)]
    pub no_cache: bool,
    /// How long the builder may run each step.
    #[serde(default)]
    pub step_timeout_ms: Option<u64>,
}

/// A file or directory the setup made, by path relative to the workspace,
/// with the digest of its tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedArtifact {
    pub path: String,
    pub digest: String,
}

/// An entry the setup changed: a file or link that was there before, by the
/// digest it had then (`base`) and the one it has now. It is put into a
/// consumer's workspace only over an entry that still has the `base` digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedChange {
    pub path: String,
    pub base: String,
    pub digest: String,
}

/// An entry the setup removed: a file or link by the digest it had (`base`),
/// or a directory (`base` absent), which goes only when it is empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedRemoval {
    pub path: String,
    #[serde(default)]
    pub base: Option<String>,
}

/// What a finished template holds. A consumer trusts the template only after
/// its trees match these digests again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedTemplateReceipt {
    pub schema_version: SchemaVersion,
    pub template_key: String,
    pub source_digest: String,
    pub builder_id: BuilderId,
    /// The ids of the steps that were prepared and passed, in order.
    pub steps: Vec<String>,
    /// What the steps added: the topmost new entries, anywhere in the
    /// workspace.
    pub artifacts: Vec<PreparedArtifact>,
    /// What the steps changed of what was there.
    #[serde(default)]
    pub modified: Vec<PreparedChange>,
    /// What the steps removed of what was there.
    #[serde(default)]
    pub removed: Vec<PreparedRemoval>,
    pub created_at_ms: u64,
    /// `sha256:` of this receipt's canonical JSON with this field empty.
    pub digest: String,
}

/// What to make of a declared artifact the commands did not leave behind.
/// The worker only records it; whether a missing `required` artifact fails
/// the run is the coordinator's judgement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissingPolicy {
    #[default]
    Required,
    Optional,
}

/// One file the commands of an attempt leave in the workspace, to be kept
/// as an artifact (spec chapter 13).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactDecl {
    /// The artifact's name: a plain relative path, and where it is kept in
    /// the attempt's artifact store.
    pub name: String,
    /// Where the commands leave the file, relative to the workspace root.
    pub path: String,
    pub if_missing: MissingPolicy,
}

/// A logical output, stored as one uncompressed TarV1 blob.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputDecl {
    pub name: String,
    pub paths: Vec<String>,
    pub if_missing: MissingPolicy,
    pub when: OutputWhen,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputWhen {
    Always,
    Success,
    Failure,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactEncoding {
    #[default]
    Raw,
    TarV1,
}
impl ArtifactEncoding {
    pub fn is_raw(&self) -> bool {
        *self == Self::Raw
    }
}

/// What a worker persists on acceptance. Its canonical JSON is hashed into
/// `payload_hash`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptPayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub toolchains: Option<Box<crate::toolchain::contract::FrozenBundle>>,
    #[serde(
        default,
        skip_serializing_if = "crate::toolchain::capability::ExecutionRequirements::is_empty"
    )]
    pub requirements: crate::toolchain::capability::ExecutionRequirements,
    /// Mutable local workspace; source is a comparison baseline only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub in_place: bool,
    pub run_id: RunId,
    pub task_id: TaskId,
    pub generation: Generation,
    pub source_id: SourceId,
    pub plan_digest: PlanDigest,
    pub manifest_digest: ManifestDigest,
    #[serde(default)]
    pub permit_id: Option<PermitId>,
    pub commands: Vec<CommandSpec>,
    pub lease_ms: u64,
    /// Default execution timeout per command (`CommandSpec::timeout_ms`
    /// overrides it). Queue wait is not part of it.
    #[serde(default)]
    pub command_timeout_ms: Option<u64>,
    /// Deadline for the whole task across preparation, waiting, running and
    /// collection; the termination records which phase it fired in.
    #[serde(default)]
    pub deadline_ms: Option<u64>,
    /// How long the attempt may wait for resources before it times out.
    #[serde(default)]
    pub resource_wait_timeout_ms: Option<u64>,
    #[serde(default)]
    pub has_secret_bundle: bool,
    /// The files to keep as artifacts. Part of the hash like every other
    /// field: the same attempt with another list is another payload. An
    /// empty list is not written, so a payload that declares none has the
    /// canonical JSON, and the hash, it had before this field existed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<ArtifactDecl>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outputs: Vec<OutputDecl>,
    /// The setup of the task, to be prepared once by the worker's builder
    /// and shared. Not written when absent, like `artifacts`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup: Option<SetupSpec>,
    /// The attempt is one task of a frozen CI plan, not a list of commands
    /// (`commands` is then empty). Only sent to a worker that negotiated
    /// [`CI_TASK_FEATURE`]. Not written when absent, like `artifacts`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ci_task: Option<CiTask>,
}

/// The `hello` feature of [`CiTask`]: never required. A worker offers it
/// only once it can also be sent the frozen plan; until that ships it is in
/// no build's `SUPPORTED_FEATURES`, and a CI task that was not negotiated is
/// refused.
pub const CI_TASK_FEATURE: &str = "ci_task_v1";
pub const WORKFLOW_ARTIFACTS_FEATURE: &str = "ci_workflow_artifacts_v1";
/// The `hello` feature of [`WorkflowArtifactCommand::AnswerNext`]: the
/// parent answers a download action and is handed the step's next one in
/// the same call, so one pass moves many chunks. Never required: without it
/// a pass answers one action, as before.
pub const WORKFLOW_ARTIFACT_BATCH_FEATURE: &str = "ci_workflow_artifact_batch_v1";
pub const MATRIX_DISPATCH_FEATURE: &str = "ci_matrix_dispatch_v1";
/// The `hello` feature of the typed refusal `INPUT_MISSING` (spec 25.8 5b
/// (b)): a worker refuses a new attempt whose source is not in its store,
/// and answers a publication whose input went away, with that code only on
/// a connection that agreed this feature. Never required.
pub const INPUT_MISSING_FEATURE: &str = "input_missing_v1";
/// The worker can run dedicated listing attempts before the CI plan is partitioned.
pub const CI_DISCOVERY_FEATURE: &str = "ci_discovery_v1";

pub fn is_discovery_task(task: &CiTask) -> bool {
    task.task_id
        .strip_prefix("belt-discover-")
        .is_some_and(|id| Digest::parse(id).is_ok())
}

pub fn requires_discovery_feature(task: &CiTask) -> bool {
    is_discovery_task(task) || task.verify_shard_version
}

/// One task of a frozen CI plan (spec chapter 7). The plan itself is not
/// here: its bytes reach the worker as a content-addressed blob, and the
/// worker uses them only when they hash to `plan_digest`. The worker runs
/// the task as the plan says and never plans again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CiTask {
    /// An enumerated shard checks the discovered runner version after setup.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub verify_shard_version: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_workflow: Option<String>,
    /// Sealed SDK dispatch for one member derived from a dynamic matrix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dispatch: Option<serde_json::Value>,
    /// SHA-256 of the bytes of the frozen plan.
    pub plan_digest: Digest,
    /// The task of the plan to run.
    pub task_id: String,
    /// What the task is given about the jobs it needs (their results and
    /// outputs), as the core of the plan reads it. The parent fills it in
    /// when the jobs it names have ended; the worker hands it on unchanged.
    pub inputs: serde_json::Value,
}

/// Submit an attempt. If the attempt was retired, or cancelled before this
/// request arrived (a tombstone exists), the worker refuses it with `RETIRED`
/// and never spawns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitAttemptRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub coordinator_epoch: CoordinatorEpoch,
    pub attempt_id: AttemptId,
    /// Must equal `payload_hash(&payload)`.
    pub payload_hash: PayloadHash,
    pub payload: AttemptPayload,
}

impl SubmitAttemptRequest {
    /// Build a request with the correct `payload_hash`.
    pub fn new(
        request_id: RequestId,
        coordinator_epoch: CoordinatorEpoch,
        attempt_id: AttemptId,
        payload: AttemptPayload,
    ) -> Result<Self, CanonicalError> {
        Ok(SubmitAttemptRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id,
            coordinator_epoch,
            attempt_id,
            payload_hash: payload_hash(&payload)?,
            payload,
        })
    }

    /// True when `payload_hash` matches the payload.
    pub fn hash_matches(&self) -> Result<bool, CanonicalError> {
        Ok(self.payload_hash == payload_hash(&self.payload)?)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubmitAttemptResponse {
    pub schema_version: SchemaVersion,
    pub attempt_id: AttemptId,
    pub generation: Generation,
    pub state: AttemptState,
    pub receipts: Receipts,
    /// True when an existing attempt with the same hash was returned.
    pub duplicate: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepStatus {
    pub node_id: NodeId,
    pub state: StepState,
}

/// How one node of an attempt ended (or that it did not start).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NodeState {
    Succeeded,
    Failed,
    /// Not run on purpose; an explicit reason is required, so a missing result
    /// is never read as skipped.
    Skipped {
        reason: String,
    },
    Cancelled,
    TimedOut,
    Interrupted,
    /// The attempt ended before this node began.
    NotStarted,
}

/// The result of one node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeResult {
    pub node_id: NodeId,
    pub state: NodeState,
    #[serde(default)]
    pub exit: Option<Exit>,
}

/// The worker's view of one attempt.
///
/// `state` and `termination` always agree: `Terminal` has exactly one
/// termination and every other state has none. Deserialization enforces it;
/// [`AttemptStatus::check`] re-checks a value built by hand.
///
/// A retired attempt keeps answering `get_attempt` with this status and
/// `retired: true`; it is never `NOT_FOUND`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AttemptStatus {
    pub schema_version: SchemaVersion,
    pub attempt_id: AttemptId,
    pub run_id: RunId,
    pub task_id: TaskId,
    pub generation: Generation,
    /// The boot and agent incarnation that produced this status.
    pub worker_boot_id: WorkerBootId,
    pub agent_epoch: AgentEpoch,
    pub state: AttemptState,
    #[serde(default)]
    pub receipts: Receipts,
    /// When the user command was started (UTC ms, diagnostic). This, not a
    /// receipt, says whether the command was launched: `running` may never be
    /// observed for a very short command.
    #[serde(default)]
    pub spawned_at_ms: Option<u64>,
    pub observation: Observation,
    /// Present exactly when `state` is `Terminal`.
    #[serde(default)]
    pub termination: Option<Termination>,
    #[serde(default)]
    pub nodes: Vec<NodeResult>,
    #[serde(default)]
    pub steps: Vec<StepStatus>,
    /// A retire tombstone exists for this attempt.
    #[serde(default)]
    pub retired: bool,
    #[serde(default)]
    pub log_truncated: bool,
    #[serde(default)]
    pub log_dropped_bytes: u64,
    /// Why the attempt ended without its command starting (the worker's
    /// `agent_prepare_failed`: code and message, or the lease that ran out
    /// before the start), or in an error of a CI job of its own that no step
    /// log says (the supervisor's `ci_job_failed`), at most
    /// [`FAILURE_REASON_MAX`] characters. Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
    /// How long the running command has made no progress (no output, no
    /// CPU) as the worker answers, when it is stalled (spec 12, stalled commands). A
    /// duration, not a time, so that the coordinator places it on its own
    /// clock. An older worker never sends it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stalled_for_ms: Option<u64>,
    /// When the attempt first began a step of its own that starts no command
    /// (an artifact download or upload), on the worker's clock: it works and
    /// does not wait for its worker, so work-stealing leaves it there (spec
    /// chapter 9). An older worker never sends it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_process_step_at_ms: Option<u64>,
}

/// The bound of [`AttemptStatus::failure_reason`], in characters.
pub const FAILURE_REASON_MAX: usize = 400;

impl AttemptStatus {
    /// `state` is `Terminal` if and only if `termination` is present.
    pub fn check(&self) -> Result<(), TerminationStateError> {
        check_termination(self.state, self.termination.as_ref())
    }
}

#[derive(Deserialize)]
#[serde(remote = "AttemptStatus")]
struct AttemptStatusDe {
    schema_version: SchemaVersion,
    attempt_id: AttemptId,
    run_id: RunId,
    task_id: TaskId,
    generation: Generation,
    worker_boot_id: WorkerBootId,
    agent_epoch: AgentEpoch,
    state: AttemptState,
    #[serde(default)]
    receipts: Receipts,
    #[serde(default)]
    spawned_at_ms: Option<u64>,
    observation: Observation,
    #[serde(default)]
    termination: Option<Termination>,
    #[serde(default)]
    nodes: Vec<NodeResult>,
    #[serde(default)]
    steps: Vec<StepStatus>,
    #[serde(default)]
    retired: bool,
    #[serde(default)]
    log_truncated: bool,
    #[serde(default)]
    log_dropped_bytes: u64,
    #[serde(default)]
    failure_reason: Option<String>,
    #[serde(default)]
    stalled_for_ms: Option<u64>,
    #[serde(default)]
    in_process_step_at_ms: Option<u64>,
}

impl<'de> Deserialize<'de> for AttemptStatus {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let status = AttemptStatusDe::deserialize(d)?;
        status.check().map_err(D::Error::custom)?;
        Ok(status)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetAttemptRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub attempt_id: AttemptId,
}

pub type GetAttemptResponse = AttemptStatus;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListAttemptsRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    #[serde(default)]
    pub states: Option<Vec<AttemptState>>,
    #[serde(default)]
    pub include_terminal: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListAttemptsResponse {
    pub schema_version: SchemaVersion,
    pub attempts: Vec<AttemptStatus>,
}

/// The ordering key of a lease renewal: `(coordinator_epoch, lease_seq)`,
/// compared lexicographically (the derived order follows the field order, which
/// is therefore load-bearing). A new coordinator epoch restarts `lease_seq`, and
/// its renewals still win over every renewal of an older epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LeaseKey {
    pub coordinator_epoch: CoordinatorEpoch,
    pub lease_seq: u64,
}

impl LeaseKey {
    /// True when a renewal with this key may extend the lease, given the
    /// highest key already applied. Only a strictly greater key extends:
    /// a resend of the same key and any smaller key do not.
    pub fn extends(self, applied: Option<LeaseKey>) -> bool {
        applied.is_none_or(|current| self > current)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenewLeaseRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub coordinator_epoch: CoordinatorEpoch,
    pub attempt_id: AttemptId,
    pub generation: Generation,
    /// Together with `coordinator_epoch` the ordering key
    /// ([`RenewLeaseRequest::key`]). A replay never extends the lease again.
    pub lease_seq: u64,
    pub lease_ms: u64,
}

impl RenewLeaseRequest {
    pub fn key(&self) -> LeaseKey {
        LeaseKey {
            coordinator_epoch: self.coordinator_epoch,
            lease_seq: self.lease_seq,
        }
    }
}

/// A renewal that is not newer than one already applied is answered normally
/// with `extended: false`; the lease is left as it was. An attempt that can no
/// longer be renewed (expired, cancelling, finalizing, terminal or retired) is
/// answered with the `LEASE_NOT_RENEWABLE` error, never by reviving it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenewLeaseResponse {
    pub schema_version: SchemaVersion,
    pub attempt_id: AttemptId,
    pub lease_seq: u64,
    /// This request moved the lease deadline.
    pub extended: bool,
    pub lease_remaining_ms: u64,
    pub state: AttemptState,
}

/// Cancel an attempt. If the attempt has not arrived at the worker yet, the
/// worker still records the cancel by writing a tombstone, and the submit that
/// arrives later is refused with `RETIRED`: a cancelled attempt never spawns
/// late. The response then has `tombstone: true` and no `state`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelAttemptRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub coordinator_epoch: CoordinatorEpoch,
    pub attempt_id: AttemptId,
    pub generation: Generation,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Cancel acceptance and cancel completion are different answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CancelPhase {
    Accepted,
    Completed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CancelAttemptResponse {
    pub schema_version: SchemaVersion,
    pub attempt_id: AttemptId,
    pub phase: CancelPhase,
    /// `None` only when the attempt never arrived and just a tombstone was
    /// written; no state is invented for it.
    #[serde(default)]
    pub state: Option<AttemptState>,
    /// A tombstone was written for an attempt that had not arrived.
    #[serde(default)]
    pub tombstone: bool,
}

/// Retire an attempt: write the tombstone (kept for the cluster's lifetime) and
/// confirm it is not running. Afterwards `get_attempt` answers `retired: true`
/// and any late submit is refused with `RETIRED`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetireAttemptRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub coordinator_epoch: CoordinatorEpoch,
    pub attempt_id: AttemptId,
    pub generation: Generation,
}

/// What the worker could confirm when writing the retire tombstone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetireStatus {
    /// Never started; a late submit is refused.
    NotStarted,
    /// Was running and is confirmed stopped.
    Stopped,
    AlreadyTerminal,
    /// Not confirmed; the attempt stays unknown on the coordinator.
    Unconfirmed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetireAttemptResponse {
    pub schema_version: SchemaVersion,
    pub attempt_id: AttemptId,
    pub tombstone: bool,
    pub status: RetireStatus,
}

// ---------------------------------------------------------------------------
// events, logs, results
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchEventsRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    #[serde(default)]
    pub attempt_id: Option<AttemptId>,
    /// Return events with `seq > after_seq`.
    pub after_seq: u64,
    pub limit: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    StateChanged,
    ReceiptReached,
    StepChanged,
    LogTruncated,
    LeaseExpired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptEvent {
    pub seq: u64,
    pub attempt_id: AttemptId,
    pub kind: EventKind,
    #[serde(default)]
    pub state: Option<AttemptState>,
    #[serde(default)]
    pub receipt: Option<Receipt>,
    #[serde(default)]
    pub node_id: Option<NodeId>,
    #[serde(default)]
    pub step: Option<StepState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchEventsResponse {
    pub schema_version: SchemaVersion,
    pub events: Vec<AttemptEvent>,
    pub next_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadLogRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub attempt_id: AttemptId,
    pub node_id: NodeId,
    pub stream: LogStream,
    pub offset: u64,
    pub max_bytes: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadLogResponse {
    pub schema_version: SchemaVersion,
    pub offset: u64,
    pub data: Bytes,
    pub next_offset: u64,
    pub eof: bool,
    pub log_truncated: bool,
    pub dropped_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRecord {
    #[serde(default, skip_serializing_if = "ArtifactEncoding::is_raw")]
    pub encoding: ArtifactEncoding,
    pub name: String,
    /// Relative path.
    pub path: String,
    pub size: u64,
    pub digest: Digest,
    pub source_id: SourceId,
    pub plan_digest: PlanDigest,
    pub attempt_id: AttemptId,
    pub profile_fingerprint: Digest,
}

/// Why a declared artifact is not among the stored ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotStoredReason {
    /// The commands left no file at the declared path.
    Missing,
    /// Something is there but was not kept: not a regular file, reached
    /// through a symlink, too large, or clashing with a stored artifact.
    Refused,
}

/// A declared artifact the worker did not store, with the policy of its
/// declaration: a missing `required` one and a missing `optional` one are
/// told apart in the result itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactNotStored {
    pub name: String,
    /// The declared path, relative to the workspace root.
    pub path: String,
    pub if_missing: MissingPolicy,
    pub reason: NotStoredReason,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetResultRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub attempt_id: AttemptId,
    pub generation: Generation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetResultResponse {
    /// True only when the immutable collection journal was fixed, including zero eligible outputs.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub outputs_evaluated: bool,
    pub schema_version: SchemaVersion,
    pub attempt_id: AttemptId,
    pub generation: Generation,
    pub termination: Termination,
    #[serde(default)]
    pub nodes: Vec<NodeResult>,
    pub artifacts: Vec<ArtifactRecord>,
    /// Declared artifacts that were not stored; empty when all were, and
    /// when the attempt started no command (nothing was looked for).
    #[serde(default)]
    pub artifacts_not_stored: Vec<ArtifactNotStored>,
    /// Digest over the whole result; echoed back in `ack_collected`.
    pub result_digest: Digest,
}

/// Acknowledge a verified, durably saved result.
///
/// There is no `coordinator_epoch` here on purpose: after the coordinator
/// restarts and adopts an attempt, results produced under an older epoch must
/// still be collected (spec chapter 10), so the acknowledgement is keyed by
/// `attempt_id`, `generation` and `result_digest`, not by epoch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AckCollectedRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub attempt_id: AttemptId,
    pub generation: Generation,
    pub result_digest: Digest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AckCollectedResponse {
    pub schema_version: SchemaVersion,
    pub attempt_id: AttemptId,
    /// The worker released its collection GC protection.
    pub released: bool,
}

// ---------------------------------------------------------------------------
// blobs
// ---------------------------------------------------------------------------

/// What a `blob_put` or a `blob_verify` entry carries for a source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceBlobKind {
    /// A file of the source, named by the hash of its content.
    Content,
    /// The JSON of a manifest: the source's own, or one of a submodule
    /// capture it names. The source's own manifest is sent first.
    Manifest,
    /// The Git bundle of the source (one per source; it carries the commits
    /// of dirty submodules too). It is built on the commits the worker said
    /// it has ([`BlobVerifyResponse::have`]).
    Bundle,
    /// The JSON of the frozen CI plan the tasks of the source's run name by
    /// its digest ([`CiTask::plan_digest`]). It is not part of the source:
    /// it is taken whether or not the source is whole, and kept apart from
    /// it. Sent only on a connection that negotiated [`CI_TASK_FEATURE`].
    Plan,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobPutRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub coordinator_epoch: CoordinatorEpoch,
    pub source_id: SourceId,
    pub kind: SourceBlobKind,
    /// Digest of the complete blob.
    pub digest: Digest,
    pub total_size: u64,
    pub offset: u64,
    pub data: Bytes,
}

/// One whole file of a source in a [`BlobPutBatchRequest`]. Its size is the
/// length of `data`; the manifest of the source has to give the same size.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobBatchObject {
    pub digest: Digest,
    pub data: Bytes,
}

/// Several whole files (`kind` content) of one source in one request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobPutBatchRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub coordinator_epoch: CoordinatorEpoch,
    pub source_id: SourceId,
    pub objects: Vec<BlobBatchObject>,
}

/// What became of one object of a batch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobBatchResult {
    pub digest: Digest,
    /// The object is stored whole and its digest matches (or the worker
    /// held it already).
    pub accepted: bool,
    /// Why it was refused (its bytes were not its digest's, or no manifest
    /// of the source names it with that size). The others of the batch are
    /// not affected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobPutBatchResponse {
    pub schema_version: SchemaVersion,
    /// One per object of the request, in its order.
    pub results: Vec<BlobBatchResult>,
    /// The source is whole on the worker now.
    pub complete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobPutResponse {
    pub schema_version: SchemaVersion,
    pub digest: Digest,
    /// Bytes now stored contiguously from 0; the next chunk starts here.
    pub received: u64,
    /// The whole blob is stored and its digest matches.
    pub complete: bool,
}

/// Fetch a part of an artifact of `attempt_id`, named by its digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobGetRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub attempt_id: AttemptId,
    pub digest: Digest,
    pub offset: u64,
    pub max_bytes: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobGetResponse {
    pub schema_version: SchemaVersion,
    pub digest: Digest,
    pub offset: u64,
    pub total_size: u64,
    pub data: Bytes,
    pub eof: bool,
}

/// One blob a `blob_verify` asks about.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRef {
    pub kind: SourceBlobKind,
    pub digest: Digest,
    pub total_size: u64,
}

/// A blob the worker does not hold whole.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobProgress {
    pub digest: Digest,
    /// Bytes held contiguously from 0; a `blob_put` resumes here.
    pub received: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobVerifyRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub source_id: SourceId,
    pub blobs: Vec<BlobRef>,
}

/// Commits a worker's clone of one repository holds with their whole
/// history: what a bundle for that clone may be built on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepositoryHave {
    /// The repository, as the manifests name it.
    pub repository_id: String,
    /// At most 64 commit ids, the most useful first.
    pub commits: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobVerifyResponse {
    pub schema_version: SchemaVersion,
    /// The source is published in the worker's store: a `submit_attempt`
    /// that names it can be prepared.
    pub ready: bool,
    /// The source's manifest is staged and the worker's clone lacks the
    /// commits it names: a bundle has to be sent (built on `have`).
    pub bundle_needed: bool,
    /// Per repository the source's bundle is unpacked into (the source's
    /// own; one entry, or none while the worker does not know the
    /// repository: no manifest of the source yet, or not a Git source).
    pub have: Vec<RepositoryHave>,
    pub present: Vec<Digest>,
    pub missing: Vec<BlobProgress>,
    /// Held, but not as described (another size).
    pub corrupt: Vec<Digest>,
}

// ---------------------------------------------------------------------------
// secret bundle (chapter 22.3)
// ---------------------------------------------------------------------------

/// `hmac-sha256:<64 lowercase hex>`: the keyed digest of a secret file. A
/// different type from [`Digest`] on purpose: a `sha256:` hash of data can be
/// checked by anyone who guesses the data, an HMAC only by the key holders,
/// and the two must never be taken for one another.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct HmacDigest(String);

impl HmacDigest {
    pub const PREFIX: &'static str = "hmac-sha256:";

    pub fn parse(s: &str) -> Result<Self, IdError> {
        let ok = s.strip_prefix(Self::PREFIX).is_some_and(|hex| {
            hex.len() == 64 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        });
        if ok {
            Ok(Self(s.to_string()))
        } else {
            Err(IdError::BadDigest(s.to_string()))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for HmacDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for HmacDigest {
    type Error = IdError;
    fn try_from(s: String) -> Result<Self, IdError> {
        Self::parse(&s)
    }
}

impl From<HmacDigest> for String {
    fn from(d: HmacDigest) -> String {
        d.0
    }
}

/// One secret file. The worker always places it with mode `0600`. `Debug`
/// never prints the content.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretFile {
    pub path: String,
    /// HMAC digest keyed per cluster; never a plain hash of the content.
    pub hmac_digest: HmacDigest,
    pub content: Bytes,
}

impl fmt::Debug for SecretFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretFile")
            .field("path", &self.path)
            .field("hmac_digest", &self.hmac_digest)
            .field("content", &"<redacted>")
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretBundlePutRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub coordinator_epoch: CoordinatorEpoch,
    pub attempt_id: AttemptId,
    pub generation: Generation,
    pub files: Vec<SecretFile>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretBundlePutResponse {
    pub schema_version: SchemaVersion,
    pub attempt_id: AttemptId,
    /// Every file's HMAC digest matched.
    pub verified: bool,
    pub placed: u32,
}

// ---------------------------------------------------------------------------
// environment (chapter 22)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolRequirement {
    pub name: String,
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvReportRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub required: Vec<ToolRequirement>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolMatch {
    Match,
    Missing,
    VersionMismatch,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolStatus {
    pub name: String,
    pub required: String,
    #[serde(default)]
    pub installed: Option<String>,
    /// Version manager that would install it (nodenv, rustup, mise, ...).
    #[serde(default)]
    pub adapter: Option<String>,
    pub status: ToolMatch,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvReportResponse {
    pub schema_version: SchemaVersion,
    pub os: String,
    pub arch: String,
    pub profile_fingerprint: Digest,
    pub tools: Vec<ToolStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<crate::toolchain::envdiff::EnvReport>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvSyncRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    /// One warm-up, asked about again with the same id until every tool has
    /// an outcome other than `pending`. Each poll has its own `request_id`.
    pub sync_id: RequestId,
    pub coordinator_epoch: CoordinatorEpoch,
    pub tools: Vec<ToolRequirement>,
    pub dry_run: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncOutcome {
    Installed,
    Unchanged,
    Failed,
    /// Dry run: would be installed.
    WouldInstall,
    /// The install is running (or waits for its turn); ask again with the
    /// same `sync_id`.
    Pending,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolSyncResult {
    pub name: String,
    pub outcome: SyncOutcome,
    #[serde(default)]
    pub message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnvSyncResponse {
    pub schema_version: SchemaVersion,
    pub results: Vec<ToolSyncResult>,
}

// ---------------------------------------------------------------------------
// request / response unions and the frame payload
// ---------------------------------------------------------------------------

macro_rules! operations {
    ($($variant:ident($req:ident, $resp:ident)),* $(,)?) => {
        /// Any request, tagged by `op`.
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(tag = "op", rename_all = "snake_case")]
        // A submit carries the whole payload; the others are small. Requests
        // are made and consumed one at a time, never stored in bulk.
        #[allow(clippy::large_enum_variant)]
        pub enum Request { $($variant($req)),* }

        /// Any successful response, tagged by `op`.
        #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(tag = "op", rename_all = "snake_case")]
        // `inspect` is the largest answer; answers are made and consumed one
        // at a time, never stored in bulk.
        #[allow(clippy::large_enum_variant)]
        pub enum Response { $($variant($resp)),* }

        impl Request {
            pub fn operation(&self) -> Operation {
                match self { $(Request::$variant(_) => Operation::$variant),* }
            }
            pub fn request_id(&self) -> &RequestId {
                match self { $(Request::$variant(r) => &r.request_id),* }
            }
            pub fn schema_version(&self) -> SchemaVersion {
                match self { $(Request::$variant(r) => r.schema_version),* }
            }
            /// The post-`hello` schema check for this request.
            pub fn ensure_current_schema(&self) -> Result<(), UnsupportedSchemaVersion> {
                self.schema_version().ensure_current()
            }
        }

        impl Response {
            pub fn operation(&self) -> Operation {
                match self { $(Response::$variant(_) => Operation::$variant),* }
            }
            pub fn schema_version(&self) -> SchemaVersion {
                match self { $(Response::$variant(r) => r.schema_version),* }
            }
            /// The post-`hello` schema check for this response.
            pub fn ensure_current_schema(&self) -> Result<(), UnsupportedSchemaVersion> {
                self.schema_version().ensure_current()
            }
        }
    };
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveToolchainsRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub bundle: crate::toolchain::contract::FrozenBundle,
    pub requirements: crate::toolchain::capability::ExecutionRequirements,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveToolchainsResponse {
    pub schema_version: SchemaVersion,
    pub bundle: crate::toolchain::contract::FrozenBundle,
}

/// Negotiated, process-free preparation identity queries.
pub const PREPARATION_PROBE_FEATURE: &str = "preparation_probe_v1";
/// `env_sync` is answered (a warm-up install through the worker's own
/// registry). Offered, never required: a peer without it is only refused
/// `workers sync`.
pub const ENV_SYNC_FEATURE: &str = "env_sync_v1";
/// The most tools one `env_sync` names; more is refused whole.
pub const MAX_ENV_SYNC_TOOLS: usize = 32;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparationProbeRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub expected_profile_fingerprint: Digest,
    pub manifest_digest: Digest,
    pub source_id: SourceId,
    pub run_id: RunId,
    pub setup: Option<SetupSpec>,
    pub frozen: Option<Box<crate::toolchain::contract::FrozenBundle>>,
    pub in_place: bool,
}
impl std::fmt::Debug for PreparationProbeRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparationProbeRequest")
            .field("schema_version", &self.schema_version)
            .field("request_id", &self.request_id)
            .finish_non_exhaustive()
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreparationProbeResponse {
    pub schema_version: SchemaVersion,
    pub worker_id: WorkerId,
    pub worker_boot_id: WorkerBootId,
    pub agent_epoch: AgentEpoch,
    pub probe: crate::setup::preparation_probe::PreparationProbe,
}

/// Exchange for a live artifact action. Commands and replies are scoped to
/// the accepted generation. Only digest identifiers cross the filesystem boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowArtifactRequest {
    pub schema_version: SchemaVersion,
    pub request_id: RequestId,
    pub coordinator_epoch: CoordinatorEpoch,
    pub attempt_id: AttemptId,
    pub generation: Generation,
    pub command: WorkflowArtifactCommand,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkflowArtifactCommand {
    Poll,
    Read {
        key: Digest,
        digest: Digest,
        offset: u64,
    },
    Answer {
        key: Digest,
        answer: ArtifactAnswer,
    },
    /// [`Self::Answer`], then wait a moment for the step to ask its next
    /// action and reply with it ([`ArtifactExchangeResult::Pending`]); `None`
    /// when the step asked nothing new in that time. Only on a connection
    /// that agreed [`WORKFLOW_ARTIFACT_BATCH_FEATURE`].
    AnswerNext {
        key: Digest,
        answer: ArtifactAnswer,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactAction {
    pub key: Digest,
    pub intent: ArtifactIntent,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ArtifactIntent {
    Upload {
        /// The receipt itself, or `null` when it is sent as
        /// `receipt_object`.
        receipt: serde_json::Value,
        overwrite: bool,
        /// A receipt too large for one exchange message: the parent reads
        /// its bytes with `read` like a file's and checks them against the
        /// digest before it looks at them. Absent on a worker before it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        receipt_object: Option<ReceiptObject>,
    },
    Catalog {
        name: Option<String>,
        pattern: Option<String>,
        /// The worker takes a listed receipt as a [`CatalogReceiptObject`]
        /// that it fetches like a file. Absent on a worker before it.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        receipt_objects: bool,
    },
    Fetch {
        producer: AttemptId,
        name: String,
        version: u32,
        digest: Digest,
        offset: u64,
        /// Maximum decoded bytes in the reply; absent on a v1 worker.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_bytes: Option<u32>,
    },
}
/// The bytes of an artifact receipt, named by their SHA-256.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptObject {
    pub digest: Digest,
    pub size: u64,
}
/// A catalog entry whose receipt is fetched as an object: `fetch` with this
/// producer, name and version, and the receipt's digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogReceiptObject {
    pub producer: AttemptId,
    pub name: String,
    pub version: u32,
    pub receipt_object: ReceiptObject,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ArtifactAnswer {
    Uploaded { version: u32 },
    Catalog { artifacts: Vec<serde_json::Value> },
    Chunk { data: Bytes },
    Failed { reason: String },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowArtifactResponse {
    pub schema_version: SchemaVersion,
    pub result: ArtifactExchangeResult,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ArtifactExchangeResult {
    Pending { action: Option<ArtifactAction> },
    Chunk { data: Bytes },
    Accepted,
}

operations! {
    Hello(HelloRequest, HelloResponse),
    Inspect(InspectRequest, InspectResponse),
    Forecast(ForecastRequest, ForecastResponse),
    ForecastCommand(ForecastCommandRequest, ForecastResponse),
    SubmitAttempt(SubmitAttemptRequest, SubmitAttemptResponse),
    GetAttempt(GetAttemptRequest, GetAttemptResponse),
    ListAttempts(ListAttemptsRequest, ListAttemptsResponse),
    RenewLease(RenewLeaseRequest, RenewLeaseResponse),
    CancelAttempt(CancelAttemptRequest, CancelAttemptResponse),
    RetireAttempt(RetireAttemptRequest, RetireAttemptResponse),
    WatchEvents(WatchEventsRequest, WatchEventsResponse),
    ReadLog(ReadLogRequest, ReadLogResponse),
    GetResult(GetResultRequest, GetResultResponse),
    AckCollected(AckCollectedRequest, AckCollectedResponse),
    BlobPut(BlobPutRequest, BlobPutResponse),
    BlobPutBatch(BlobPutBatchRequest, BlobPutBatchResponse),
    BlobGet(BlobGetRequest, BlobGetResponse),
    BlobVerify(BlobVerifyRequest, BlobVerifyResponse),
    SecretBundlePut(SecretBundlePutRequest, SecretBundlePutResponse),
    EnvReport(EnvReportRequest, EnvReportResponse),
    EnvSync(EnvSyncRequest, EnvSyncResponse),
    ResolveToolchains(ResolveToolchainsRequest, ResolveToolchainsResponse),
    PreparationProbe(PreparationProbeRequest, PreparationProbeResponse),
    WorkflowArtifact(WorkflowArtifactRequest, WorkflowArtifactResponse),
    GroupProof(GroupProofRequest, GroupProofResponse),
    IdentityRetired(IdentityRetiredRequest, IdentityRetiredResponse),
    ReleaseAttempt(ReleaseAttemptRequest, ReleaseAttemptResponse),
    ListUnreleased(ListUnreleasedRequest, ListUnreleasedResponse),
}

/// An error reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorResponse {
    pub schema_version: SchemaVersion,
    /// Absent when the request could not be parsed far enough to know it.
    #[serde(default)]
    pub request_id: Option<RequestId>,
    pub error: ApiError,
}

/// The JSON value inside one protocol frame (the length prefix and transport
/// are the protocol layer's concern).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
// Keep the public frame constructors consistent with Request. Each frame is processed individually.
#[allow(clippy::large_enum_variant)]
pub enum Message {
    Request(Request),
    Response {
        request_id: RequestId,
        response: Response,
    },
    Error(ErrorResponse),
}

impl Message {
    /// The request id this message belongs to, if known.
    pub fn request_id(&self) -> Option<&RequestId> {
        match self {
            Message::Request(r) => Some(r.request_id()),
            Message::Response { request_id, .. } => Some(request_id),
            Message::Error(e) => e.request_id.as_ref(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorCode;
    use crate::state::{Outcome, TimeoutInfo, TimeoutKind, TimeoutPhase};

    /// An upload or catalog without receipt objects is the JSON a worker
    /// before them sends and a parent before them reads; one with them
    /// carries the new keys.
    #[test]
    fn artifact_actions_without_receipt_objects_keep_the_old_shape() {
        let key = Digest::of_bytes(b"key");
        let upload = ArtifactIntent::Upload {
            receipt: serde_json::json!({"name": "n"}),
            overwrite: true,
            receipt_object: None,
        };
        let old =
            serde_json::json!({"kind": "upload", "receipt": {"name": "n"}, "overwrite": true});
        assert_eq!(serde_json::to_value(&upload).unwrap(), old);
        assert_eq!(
            serde_json::from_value::<ArtifactIntent>(old).unwrap(),
            upload
        );
        let catalog = ArtifactIntent::Catalog {
            name: Some("n".into()),
            pattern: None,
            receipt_objects: false,
        };
        let old = serde_json::json!({"kind": "catalog", "name": "n", "pattern": null});
        assert_eq!(serde_json::to_value(&catalog).unwrap(), old);
        assert_eq!(
            serde_json::from_value::<ArtifactIntent>(old).unwrap(),
            catalog
        );

        let object = ReceiptObject {
            digest: key.clone(),
            size: 7,
        };
        let upload = ArtifactIntent::Upload {
            receipt: serde_json::Value::Null,
            overwrite: false,
            receipt_object: Some(object.clone()),
        };
        let new = serde_json::json!({"kind": "upload", "receipt": null, "overwrite": false,
            "receipt_object": {"digest": key.as_str(), "size": 7}});
        assert_eq!(serde_json::to_value(&upload).unwrap(), new);
        assert_eq!(
            serde_json::from_value::<ArtifactIntent>(new).unwrap(),
            upload
        );
        let catalog = ArtifactIntent::Catalog {
            name: None,
            pattern: Some("*".into()),
            receipt_objects: true,
        };
        let new = serde_json::json!({"kind": "catalog", "name": null, "pattern": "*", "receipt_objects": true});
        assert_eq!(serde_json::to_value(&catalog).unwrap(), new);
        assert_eq!(
            serde_json::from_value::<ArtifactIntent>(new).unwrap(),
            catalog
        );
        let listed = CatalogReceiptObject {
            producer: aid(),
            name: "n".into(),
            version: 2,
            receipt_object: object,
        };
        let value = serde_json::to_value(&listed).unwrap();
        assert_eq!(value["receipt_object"]["size"], 7);
        assert_eq!(
            serde_json::from_value::<CatalogReceiptObject>(value).unwrap(),
            listed
        );
    }

    const SV: SchemaVersion = SchemaVersion::CURRENT;

    fn rid() -> RequestId {
        RequestId::generate()
    }
    fn aid() -> AttemptId {
        AttemptId::generate()
    }
    fn node(s: &str) -> NodeId {
        NodeId::parse(s).unwrap()
    }
    fn dg(s: &str) -> Digest {
        Digest::of_bytes(s.as_bytes())
    }
    fn hdg(s: &str) -> HmacDigest {
        let d = Digest::of_bytes(s.as_bytes());
        HmacDigest::parse(&format!("hmac-sha256:{}", &d.as_str()["sha256:".len()..])).unwrap()
    }
    fn worker() -> WorkerId {
        WorkerId::parse("mini-a").unwrap()
    }
    fn boot() -> WorkerBootId {
        WorkerBootId::parse("boot-1").unwrap()
    }

    fn plan() -> WorkloadPlan {
        let attempt_id = aid();
        WorkloadPlan {
            attempt_id: attempt_id.clone(),
            plan_digest: dg("plan"),
            expansion_seq: 1,
            nodes: vec![WorkloadNode {
                ci_history_key: None,
                node_id: node("test"),
                depends_on: vec![node("setup")],
                priority: 0,
                weight: Some(2),
                predicted_rss_bytes: Some(1 << 20),
                predicted_runtime_ms: None,
                external_delay_ms: Some(10),
                ready_in_ms: None,
                concurrency: ConcurrencyLimits {
                    max_registered: Some(4),
                    max_waiting: None,
                    max_running: Some(2),
                },
                correlation: Correlation {
                    attempt_id,
                    node_id: node("test"),
                    ledger_entry: Some("entry-1".into()),
                },
                shared_builder: Some(BuilderId::generate()),
            }],
        }
    }

    fn payload() -> AttemptPayload {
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
            plan_digest: dg("plan"),
            manifest_digest: dg("manifest"),
            permit_id: Some(PermitId::generate()),
            commands: vec![CommandSpec {
                setup_step: None,
                node_id: node("test"),
                argv: vec!["cargo".into(), "test".into()],
                cwd: ".".into(),
                env: BTreeMap::from([("A".to_string(), "1".to_string())]),
                depends_on: vec![],
                timeout_ms: Some(1000),
            }],
            lease_ms: 60_000,
            command_timeout_ms: Some(900_000),
            deadline_ms: Some(3_600_000),
            resource_wait_timeout_ms: Some(120_000),
            has_secret_bundle: true,
            artifacts: vec![ArtifactDecl {
                name: "report".into(),
                path: "out/report.xml".into(),
                if_missing: MissingPolicy::Required,
            }],
        }
    }

    fn status() -> AttemptStatus {
        AttemptStatus {
            schema_version: SV,
            attempt_id: aid(),
            run_id: RunId::generate(),
            task_id: TaskId::generate(),
            generation: Generation(2),
            worker_boot_id: boot(),
            agent_epoch: AgentEpoch(2),
            state: AttemptState::Active,
            receipts: receipts(&[Receipt::WorkerAccepted, Receipt::Running]),
            spawned_at_ms: Some(1_700_000_000_000),
            observation: Observation::Known,
            termination: None,
            nodes: vec![NodeResult {
                node_id: node("setup"),
                state: NodeState::Succeeded,
                exit: Some(Exit::Code(0)),
            }],
            steps: vec![StepStatus {
                node_id: node("test"),
                state: StepState::WaitingResources,
            }],
            retired: false,
            log_truncated: true,
            log_dropped_bytes: 9,
            failure_reason: None,
            stalled_for_ms: None,
            in_process_step_at_ms: None,
        }
    }

    fn receipts(reached: &[Receipt]) -> Receipts {
        let mut r = Receipts::default();
        for (i, k) in reached.iter().enumerate() {
            r.mark(*k, 1000 + i as u64);
        }
        r
    }

    fn timed_out() -> Termination {
        Termination::new(
            Outcome::TimedOut,
            Some(Exit::Signal(9)),
            Some(TimeoutInfo {
                kind: TimeoutKind::Command,
                phase: TimeoutPhase::Running,
            }),
        )
        .unwrap()
    }

    fn terminal_status() -> AttemptStatus {
        AttemptStatus {
            state: AttemptState::Terminal,
            termination: Some(timed_out()),
            retired: true,
            nodes: vec![
                NodeResult {
                    node_id: node("test"),
                    state: NodeState::TimedOut,
                    exit: Some(Exit::Signal(9)),
                },
                NodeResult {
                    node_id: node("lint"),
                    state: NodeState::Skipped {
                        reason: "fail-fast".into(),
                    },
                    exit: None,
                },
                NodeResult {
                    node_id: node("deploy"),
                    state: NodeState::NotStarted,
                    exit: None,
                },
            ],
            ..status()
        }
    }

    fn artifact() -> ArtifactRecord {
        ArtifactRecord {
            encoding: crate::wire::ArtifactEncoding::Raw,
            name: "out".into(),
            path: "out/a.txt".into(),
            size: 3,
            digest: dg("a"),
            source_id: SourceId::generate(),
            plan_digest: dg("plan"),
            attempt_id: aid(),
            profile_fingerprint: dg("profile"),
        }
    }

    fn target() -> ForecastTarget {
        ForecastTarget {
            plan_digest: dg("plan"),
            ready_in_ms: Some(10_000),
            queue_wait_after_ready_ms: Some(20_000),
            execution_ms: None,
            finish_in_ms: None,
            confidence: Confidence::Medium,
            runtime_source: RuntimeSource::Measured,
            history_count: 4,
            conditional: true,
            overrun: false,
            wait_reason: Some(WaitReason::MemoryBlocked),
            assumptions: vec!["no new external load".into()],
            null_reasons: BTreeMap::from([
                (ForecastField::ExecutionMs, Uncertainty::NoHistory),
                (ForecastField::FinishInMs, Uncertainty::Overrun),
            ]),
            ranking: Some(ForecastRanking {
                start_in_ms: Some(30_000),
                finish_in_ms: None,
            }),
        }
    }

    fn frozen_bundle() -> crate::toolchain::contract::FrozenBundle {
        crate::toolchain::contract::FrozenBundle {
            schema_version: 1,
            frozen: crate::toolchain::versions::FrozenToolchains::freeze(
                dg("source"),
                dg("parent"),
                crate::toolchain::versions::Scope::project(""),
                &[],
                &[],
                &BTreeMap::new(),
                crate::toolchain::versions::MatchPolicy::Exact,
            )
            .unwrap(),
            evidence: vec![],
        }
    }

    fn requests() -> Vec<Request> {
        let aid = aid();
        let mut out = vec![
            Request::Hello(HelloRequest {
                schema_version: SV,
                request_id: rid(),
                cluster_id: ClusterId::generate(),
                coordinator_id: CoordinatorId::generate(),
                coordinator_epoch: CoordinatorEpoch(3),
                protocol_versions: vec![1],
                features: vec!["secret_bundle".into()],
            }),
            Request::Inspect(InspectRequest {
                preparation_observations: None,
                schema_version: SV,
                request_id: rid(),
            }),
            Request::Forecast(ForecastRequest {
                schema_version: SV,
                request_id: rid(),
                coordinator_epoch: CoordinatorEpoch(3),
                workload: plan(),
                pending: vec![plan()],
            }),
            Request::SubmitAttempt(
                SubmitAttemptRequest::new(rid(), CoordinatorEpoch(3), aid.clone(), payload())
                    .unwrap(),
            ),
            Request::GetAttempt(GetAttemptRequest {
                schema_version: SV,
                request_id: rid(),
                attempt_id: aid.clone(),
            }),
            Request::ListAttempts(ListAttemptsRequest {
                schema_version: SV,
                request_id: rid(),
                states: Some(vec![AttemptState::Active]),
                include_terminal: false,
            }),
            Request::RenewLease(RenewLeaseRequest {
                schema_version: SV,
                request_id: rid(),
                coordinator_epoch: CoordinatorEpoch(3),
                attempt_id: aid.clone(),
                generation: Generation(1),
                lease_seq: 7,
                lease_ms: 60_000,
            }),
            Request::CancelAttempt(CancelAttemptRequest {
                schema_version: SV,
                request_id: rid(),
                coordinator_epoch: CoordinatorEpoch(3),
                attempt_id: aid.clone(),
                generation: Generation(1),
                reason: Some("user".into()),
            }),
            Request::RetireAttempt(RetireAttemptRequest {
                schema_version: SV,
                request_id: rid(),
                coordinator_epoch: CoordinatorEpoch(3),
                attempt_id: aid.clone(),
                generation: Generation(1),
            }),
            Request::WatchEvents(WatchEventsRequest {
                schema_version: SV,
                request_id: rid(),
                attempt_id: Some(aid.clone()),
                after_seq: 5,
                limit: 100,
            }),
            Request::ReadLog(ReadLogRequest {
                schema_version: SV,
                request_id: rid(),
                attempt_id: aid.clone(),
                node_id: node("test"),
                stream: LogStream::Stderr,
                offset: 10,
                max_bytes: 4096,
            }),
            Request::GetResult(GetResultRequest {
                schema_version: SV,
                request_id: rid(),
                attempt_id: aid.clone(),
                generation: Generation(1),
            }),
            Request::AckCollected(AckCollectedRequest {
                schema_version: SV,
                request_id: rid(),
                attempt_id: aid.clone(),
                generation: Generation(1),
                result_digest: dg("result"),
            }),
            Request::BlobPut(BlobPutRequest {
                schema_version: SV,
                request_id: rid(),
                coordinator_epoch: CoordinatorEpoch(3),
                source_id: SourceId::generate(),
                kind: SourceBlobKind::Bundle,
                digest: dg("blob"),
                total_size: 4,
                offset: 0,
                data: Bytes(vec![0, 1, 255, 3]),
            }),
            Request::BlobPutBatch(BlobPutBatchRequest {
                schema_version: SV,
                request_id: rid(),
                coordinator_epoch: CoordinatorEpoch(3),
                source_id: SourceId::generate(),
                objects: vec![BlobBatchObject {
                    digest: dg("blob"),
                    data: Bytes(vec![0, 1, 255, 3]),
                }],
            }),
            Request::BlobGet(BlobGetRequest {
                schema_version: SV,
                request_id: rid(),
                attempt_id: aid.clone(),
                digest: dg("blob"),
                offset: 0,
                max_bytes: 10,
            }),
            Request::BlobVerify(BlobVerifyRequest {
                schema_version: SV,
                request_id: rid(),
                source_id: SourceId::generate(),
                blobs: vec![BlobRef {
                    kind: SourceBlobKind::Manifest,
                    digest: dg("a"),
                    total_size: 9,
                }],
            }),
            Request::SecretBundlePut(SecretBundlePutRequest {
                schema_version: SV,
                request_id: rid(),
                coordinator_epoch: CoordinatorEpoch(3),
                attempt_id: aid.clone(),
                generation: Generation(1),
                files: vec![SecretFile {
                    path: ".env".into(),
                    hmac_digest: hdg("hmac"),
                    content: Bytes(b"K=V".to_vec()),
                }],
            }),
            Request::EnvReport(EnvReportRequest {
                schema_version: SV,
                request_id: rid(),
                required: vec![ToolRequirement {
                    name: "node".into(),
                    version: "22".into(),
                }],
            }),
            Request::EnvSync(EnvSyncRequest {
                schema_version: SV,
                request_id: rid(),
                sync_id: rid(),
                coordinator_epoch: CoordinatorEpoch(3),
                tools: vec![ToolRequirement {
                    name: "node".into(),
                    version: "22".into(),
                }],
                dry_run: true,
            }),
        ];
        out.push(Request::ForecastCommand(ForecastCommandRequest {
            schema_version: SV,
            request_id: rid(),
            coordinator_epoch: CoordinatorEpoch(3),
            version: 1,
            repository_id: None,
            cwd_relative: String::new(),
            argv: vec!["echo".into()],
            forecast: ForecastRequest {
                schema_version: SV,
                request_id: rid(),
                coordinator_epoch: CoordinatorEpoch(3),
                workload: plan(),
                pending: vec![],
            },
        }));
        out.push(Request::ResolveToolchains(ResolveToolchainsRequest {
            schema_version: SV,
            request_id: rid(),
            bundle: frozen_bundle(),
            requirements: Default::default(),
        }));
        out.push(Request::PreparationProbe(preparation_probe_request()));
        out.push(Request::WorkflowArtifact(WorkflowArtifactRequest {
            schema_version: SV,
            request_id: rid(),
            coordinator_epoch: CoordinatorEpoch(3),
            attempt_id: AttemptId::generate(),
            generation: Generation(1),
            command: WorkflowArtifactCommand::Poll,
        }));
        out.push(Request::GroupProof(GroupProofRequest {
            schema_version: SV,
            request_id: rid(),
            member: worker(),
            key_fingerprint: "ab".repeat(16),
            nonce: "cd".repeat(32),
            proof: "ef".repeat(32),
        }));
        out.push(Request::IdentityRetired(IdentityRetiredRequest {
            schema_version: SV,
            request_id: rid(),
            coordinator_id: CoordinatorId::generate(),
            worker_id: worker(),
            worker_boot_id: boot(),
        }));
        out.push(Request::ReleaseAttempt(ReleaseAttemptRequest {
            schema_version: SV,
            request_id: rid(),
            attempt_id: AttemptId::generate(),
        }));
        out.push(Request::ListUnreleased(ListUnreleasedRequest {
            schema_version: SV,
            request_id: rid(),
            after: Some(AttemptId::generate()),
            limit: 500,
        }));
        out
    }

    fn preparation_probe_request() -> PreparationProbeRequest {
        PreparationProbeRequest {
            schema_version: SV,
            request_id: rid(),
            expected_profile_fingerprint: Digest::of_bytes(b"profile"),
            manifest_digest: Digest::of_bytes(b"manifest"),
            source_id: SourceId::generate(),
            run_id: RunId::generate(),
            setup: None,
            frozen: None,
            in_place: true,
        }
    }

    #[test]
    fn the_traffic_window_is_an_addition_to_the_inspect_answer() {
        let mut inspect = responses()
            .into_iter()
            .find_map(|r| match r {
                Response::Inspect(inspect) => Some(inspect),
                _ => None,
            })
            .expect("an inspect response");
        // An answer from a worker without the field: not said.
        let old = serde_json::to_value(&inspect).unwrap();
        assert!(old.get("traffic").is_none());
        assert_eq!(
            serde_json::from_value::<InspectResponse>(old.clone())
                .unwrap()
                .traffic,
            None
        );
        let window = TrafficWindow {
            budget: 12,
            running_weight: 8,
            queued: 3,
            queued_weight: 9,
        };
        inspect.traffic = Some(window);
        let mut v = serde_json::to_value(&inspect).unwrap();
        assert_eq!(
            v["traffic"],
            json!({"budget": 12, "running_weight": 8, "queued": 3, "queued_weight": 9})
        );
        assert_eq!(
            serde_json::from_value::<InspectResponse>(v.clone()).unwrap(),
            inspect
        );
        // A key a later build adds is ignored.
        v["traffic"]["lane"] = json!(1);
        assert_eq!(
            serde_json::from_value::<InspectResponse>(v)
                .unwrap()
                .traffic,
            Some(window)
        );
    }

    #[test]
    fn the_admission_window_and_the_foreign_demand_are_additions_to_the_wire() {
        let window = AdmissionWindow {
            limit: 3,
            used: 2,
            own: 1,
            foreign: 1,
        };
        assert!(window.has_room() && window.shared());
        let full = AdmissionWindow { used: 3, ..window };
        assert!(!full.has_room());
        assert!(!AdmissionWindow { used: 4, ..window }.has_room());
        assert!(!AdmissionWindow {
            foreign: 0,
            ..window
        }
        .shared());
        let mut inspect = responses()
            .into_iter()
            .find_map(|r| match r {
                Response::Inspect(inspect) => Some(inspect),
                _ => None,
            })
            .expect("an inspect response");
        // Not there: not written, and read as not said.
        let v = serde_json::to_value(&inspect).unwrap();
        assert!(v.get("admission").is_none());
        assert!(v.get("own_runs_active").is_none());
        assert_eq!(
            serde_json::from_value::<InspectResponse>(v.clone())
                .unwrap()
                .own_runs_active,
            None
        );
        for active in [false, true] {
            let mut report = inspect.clone();
            report.own_runs_active = Some(active);
            let encoded = serde_json::to_value(&report).unwrap();
            assert_eq!(encoded["own_runs_active"], active);
            assert_eq!(
                serde_json::from_value::<InspectResponse>(encoded).unwrap(),
                report
            );
        }
        assert_eq!(
            serde_json::from_value::<InspectResponse>(v).unwrap(),
            inspect
        );
        inspect.admission = Some(window);
        let v = serde_json::to_value(&inspect).unwrap();
        assert_eq!(
            v["admission"],
            json!({"limit": 3, "used": 2, "own": 1, "foreign": 1})
        );
        assert_eq!(
            serde_json::from_value::<InspectResponse>(v).unwrap(),
            inspect
        );
        let mut forecast = responses()
            .into_iter()
            .find_map(|r| match r {
                Response::Forecast(forecast) => Some(forecast),
                _ => None,
            })
            .expect("a forecast response");
        let v = serde_json::to_value(&forecast).unwrap();
        assert!(v.get("foreign_demand").is_none());
        assert_eq!(
            serde_json::from_value::<ForecastResponse>(v).unwrap(),
            forecast
        );
        forecast.foreign_demand = 2;
        let v = serde_json::to_value(&forecast).unwrap();
        assert_eq!(v["foreign_demand"], 2);
        assert_eq!(
            serde_json::from_value::<ForecastResponse>(v).unwrap(),
            forecast
        );
    }

    fn responses() -> Vec<Response> {
        let forecast = ForecastResponse {
            foreign_demand: 0,
            schema_version: SV,
            worker_id: worker(),
            worker_boot_id: boot(),
            agent_epoch: AgentEpoch(2),
            snapshot_digest: dg("s"),
            policy_digest: dg("p"),
            ttl_ms: 2000,
            coverage: vec![Coverage {
                attempt_id: aid(),
                plan_digest: dg("prev"),
                expansion_seq: 1,
                node_ids: vec![node("setup"), node("test")],
            }],
            target: target(),
        };
        let mut out = vec![
            Response::Hello(HelloResponse {
                schema_version: SV,
                protocol_version: 1,
                features: vec![],
                nonce: "cd".repeat(32),
            }),
            Response::Inspect(InspectResponse {
                own_runs_active: None,
                admission: None,
                traffic: None,
                preparation_observations: None,
                capabilities: None,
                schema_version: SV,
                worker_id: worker(),
                worker_boot_id: boot(),
                agent_epoch: AgentEpoch(2),
                snapshot_digest: dg("s"),
                policy_digest: dg("p"),
                active_task: 1,
                prefetch_pending: 0,
                max_active_task: 2,
                prefetch_per_worker: 1,
                disk_free_bytes: 1 << 30,
                draining: false,
            }),
            Response::Forecast(forecast.clone()),
            Response::SubmitAttempt(SubmitAttemptResponse {
                schema_version: SV,
                attempt_id: aid(),
                generation: Generation(1),
                state: AttemptState::Accepted,
                receipts: receipts(&[Receipt::CoordinatorAccepted, Receipt::WorkerAccepted]),
                duplicate: true,
            }),
            Response::GetAttempt(status()),
            Response::ListAttempts(ListAttemptsResponse {
                schema_version: SV,
                attempts: vec![status(), terminal_status()],
            }),
            Response::RenewLease(RenewLeaseResponse {
                schema_version: SV,
                attempt_id: aid(),
                lease_seq: 7,
                extended: true,
                lease_remaining_ms: 59_000,
                state: AttemptState::Active,
            }),
            Response::CancelAttempt(CancelAttemptResponse {
                schema_version: SV,
                attempt_id: aid(),
                phase: CancelPhase::Accepted,
                state: Some(AttemptState::Cancelling),
                tombstone: false,
            }),
            Response::RetireAttempt(RetireAttemptResponse {
                schema_version: SV,
                attempt_id: aid(),
                tombstone: true,
                status: RetireStatus::NotStarted,
            }),
            Response::WatchEvents(WatchEventsResponse {
                schema_version: SV,
                events: vec![AttemptEvent {
                    seq: 6,
                    attempt_id: aid(),
                    kind: EventKind::StepChanged,
                    state: Some(AttemptState::Active),
                    receipt: Some(Receipt::Running),
                    node_id: Some(node("test")),
                    step: Some(StepState::Running),
                }],
                next_seq: 6,
            }),
            Response::ReadLog(ReadLogResponse {
                schema_version: SV,
                offset: 10,
                data: Bytes(vec![0xff, 0xfe]),
                next_offset: 12,
                eof: false,
                log_truncated: false,
                dropped_bytes: 0,
            }),
            Response::GetResult(GetResultResponse {
                outputs_evaluated: false,
                schema_version: SV,
                attempt_id: aid(),
                generation: Generation(1),
                termination: timed_out(),
                nodes: terminal_status().nodes,
                artifacts: vec![artifact()],
                artifacts_not_stored: vec![ArtifactNotStored {
                    name: "coverage".into(),
                    path: "out/coverage.xml".into(),
                    if_missing: MissingPolicy::Required,
                    reason: NotStoredReason::Missing,
                }],
                result_digest: dg("r"),
            }),
            Response::AckCollected(AckCollectedResponse {
                schema_version: SV,
                attempt_id: aid(),
                released: true,
            }),
            Response::BlobPut(BlobPutResponse {
                schema_version: SV,
                digest: dg("blob"),
                received: 4,
                complete: true,
            }),
            Response::BlobPutBatch(BlobPutBatchResponse {
                schema_version: SV,
                results: vec![BlobBatchResult {
                    digest: dg("blob"),
                    accepted: false,
                    reason: Some("no".to_string()),
                }],
                complete: false,
            }),
            Response::BlobGet(BlobGetResponse {
                schema_version: SV,
                digest: dg("blob"),
                offset: 0,
                total_size: 4,
                data: Bytes(vec![1, 2, 3, 4]),
                eof: true,
            }),
            Response::BlobVerify(BlobVerifyResponse {
                schema_version: SV,
                ready: false,
                bundle_needed: true,
                have: vec![RepositoryHave {
                    repository_id: "github:example/repo".into(),
                    commits: vec!["0123456789abcdef0123456789abcdef01234567".into()],
                }],
                present: vec![dg("a")],
                missing: vec![BlobProgress {
                    digest: dg("b"),
                    received: 3,
                }],
                corrupt: vec![dg("c")],
            }),
            Response::SecretBundlePut(SecretBundlePutResponse {
                schema_version: SV,
                attempt_id: aid(),
                verified: true,
                placed: 1,
            }),
            Response::EnvReport(EnvReportResponse {
                schema_version: SV,
                os: "macos".into(),
                arch: "aarch64".into(),
                profile_fingerprint: dg("p"),
                environment: None,
                tools: vec![ToolStatus {
                    name: "node".into(),
                    required: "22".into(),
                    installed: Some("20".into()),
                    adapter: Some("mise".into()),
                    status: ToolMatch::VersionMismatch,
                }],
            }),
            Response::EnvSync(EnvSyncResponse {
                schema_version: SV,
                results: vec![ToolSyncResult {
                    name: "node".into(),
                    outcome: SyncOutcome::WouldInstall,
                    message: None,
                }],
            }),
        ];
        out.push(Response::ForecastCommand(forecast));
        out.push(Response::ResolveToolchains(ResolveToolchainsResponse {
            schema_version: SV,
            bundle: frozen_bundle(),
        }));
        out.push(Response::PreparationProbe(PreparationProbeResponse {
            schema_version: SV,
            worker_id: worker(),
            worker_boot_id: boot(),
            agent_epoch: AgentEpoch(1),
            probe: crate::setup::preparation_probe::PreparationProbe::NoManagedPreparation,
        }));
        out.push(Response::WorkflowArtifact(WorkflowArtifactResponse {
            schema_version: SV,
            result: ArtifactExchangeResult::Pending { action: None },
        }));
        out.push(Response::GroupProof(GroupProofResponse {
            capabilities: None,
            schema_version: SV,
            proof: "ef".repeat(32),
            worker_id: worker(),
            worker_boot_id: boot(),
            agent_epoch: AgentEpoch(2),
            profile: "default".into(),
            profile_fingerprint: dg("p"),
            coordinator_epoch: CoordinatorEpoch(3),
        }));
        out.push(Response::IdentityRetired(IdentityRetiredResponse {
            schema_version: SV,
            worker_id: worker(),
            worker_boot_id: boot(),
        }));
        out.push(Response::ReleaseAttempt(ReleaseAttemptResponse {
            schema_version: SV,
            attempt_id: AttemptId::generate(),
        }));
        out.push(Response::ListUnreleased(ListUnreleasedResponse {
            schema_version: SV,
            attempts: vec![AttemptId::generate()],
            more: true,
        }));
        out
    }

    #[test]
    fn preparation_probe_debug_redacts_and_states_roundtrip() {
        use crate::setup::preparation_probe::*;
        let mut query = preparation_probe_request();
        query.setup = Some(setup_spec());
        query.frozen = Some(Box::new(frozen_bundle()));
        let request = Request::PreparationProbe(query);
        assert_eq!(
            serde_json::from_value::<Request>(serde_json::to_value(&request).unwrap()).unwrap(),
            request
        );
        let debug = format!("{request:?}");
        assert!(debug.contains("PreparationProbeRequest"));
        assert!(!debug.contains("manifest_digest"));
        assert!(!debug.contains("setup"));
        assert!(!debug.contains("frozen"));
        let reasons = [
            ProbeUnknown::MissingContext,
            ProbeUnknown::InvalidBinding,
            ProbeUnknown::ActivationUnverified,
            ProbeUnknown::ProfileUnavailable,
            ProbeUnknown::UnsafePath,
            ProbeUnknown::IoUnavailable,
            ProbeUnknown::BudgetExceeded,
            ProbeUnknown::OwnershipChanged,
            ProbeUnknown::Barrier,
        ];
        for state in [
            PreparationProbeState::ConcretePlan,
            PreparationProbeState::VerifiedAvailable {
                proof: Digest::of_bytes(b"complete sampled tool proof"),
            },
            PreparationProbeState::Active {
                builder_id: BuilderId::generate(),
                builder_attempt_id: AttemptId::generate(),
            },
            PreparationProbeState::Unknown(ProbeUnknown::Barrier),
        ] {
            let entry = PreparationProbeEntry {
                kind: crate::setup::observation::PreparationKind::ToolInstall,
                key: Some(Digest::of_bytes(b"opaque actual key")),
                state,
            };
            let probe = PreparationProbe::Entries {
                provenance: ProbeProvenance {
                    profile: ProfileSample {
                        native_boot: "native".into(),
                        sequence: 1,
                        completed_monotonic_ms: 10,
                        ttl_ms: 5000,
                    },
                    observed_monotonic_ms: 11,
                    observation_ttl_ms: 5000,
                    verification_started_monotonic_ms: None,
                },
                owner_generation: BuilderId::generate(),
                entries: vec![entry.clone(); 16],
            };
            assert_eq!(
                serde_json::from_value::<PreparationProbe>(serde_json::to_value(&probe).unwrap())
                    .unwrap(),
                probe
            );
            let mut invalid = serde_json::to_value(&probe).unwrap();
            invalid["Entries"]["entries"] = serde_json::json!({});
            assert!(serde_json::from_value::<PreparationProbe>(invalid)
                .unwrap_err()
                .to_string()
                .contains("at most 16 preparation entries"));
            let mut value = serde_json::to_value(&probe).unwrap();
            value["Entries"]["entries"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::to_value(entry).unwrap());
            assert!(serde_json::from_value::<PreparationProbe>(value).is_err());
        }
        for reason in reasons {
            let probe = PreparationProbe::Unknown(reason);
            assert_eq!(
                serde_json::from_value::<PreparationProbe>(serde_json::to_value(&probe).unwrap())
                    .unwrap(),
                probe
            );
        }
    }

    #[test]
    fn every_operation_has_a_request_and_a_response() {
        let reqs = requests();
        let resps = responses();
        assert_eq!(reqs.len(), Operation::ALL.len());
        assert_eq!(resps.len(), Operation::ALL.len());
        for (i, op) in Operation::ALL.iter().enumerate() {
            assert_eq!(reqs[i].operation(), *op);
            assert_eq!(resps[i].operation(), *op);
        }
    }

    #[test]
    fn requests_roundtrip_with_op_tag_and_schema_version() {
        for req in requests() {
            let v = serde_json::to_value(&req).unwrap();
            assert_eq!(v["schema_version"], 1);
            assert_eq!(v["request_id"], req.request_id().as_str());
            assert_eq!(v["op"], serde_json::to_value(req.operation()).unwrap());
            assert_eq!(req.schema_version(), SV);
            let back: Request = serde_json::from_value(v).unwrap();
            assert_eq!(back, req);
        }
    }

    #[test]
    fn legacy_inspect_omits_observation_fields_and_decodes_them_as_unknown() {
        let response = responses().remove(1);
        let legacy = serde_json::to_value(&response).unwrap();
        assert!(legacy.get("preparation_observations").is_none());
        let decoded = serde_json::from_value::<Response>(legacy).unwrap();
        assert!(
            matches!(decoded, Response::Inspect(ref inspect) if inspect.preparation_observations.is_none())
        );
    }

    #[test]
    fn responses_roundtrip_with_op_tag_and_schema_version() {
        for resp in responses() {
            let v = serde_json::to_value(&resp).unwrap();
            assert_eq!(v["schema_version"], 1);
            assert_eq!(v["op"], serde_json::to_value(resp.operation()).unwrap());
            assert_eq!(resp.schema_version(), SV);
            let back: Response = serde_json::from_value(v).unwrap();
            assert_eq!(back, resp);
        }
    }

    #[test]
    fn messages_roundtrip_and_expose_request_id() {
        let req = requests().remove(0);
        let id = req.request_id().clone();
        let m = Message::Request(req);
        let v = serde_json::to_value(&m).unwrap();
        assert_eq!(v["type"], "request");
        assert_eq!(v["op"], "hello");
        assert_eq!(serde_json::from_value::<Message>(v).unwrap(), m);
        assert_eq!(m.request_id(), Some(&id));

        let m = Message::Response {
            request_id: id.clone(),
            response: responses().remove(0),
        };
        let v = serde_json::to_value(&m).unwrap();
        assert_eq!(v["type"], "response");
        assert_eq!(v["response"]["op"], "hello");
        assert_eq!(serde_json::from_value::<Message>(v).unwrap(), m);
        assert_eq!(m.request_id(), Some(&id));

        let m = Message::Error(ErrorResponse {
            schema_version: SV,
            request_id: Some(id.clone()),
            error: ApiError::new(ErrorCode::StaleEpoch, "old epoch"),
        });
        let v = serde_json::to_value(&m).unwrap();
        assert_eq!(v["type"], "error");
        assert_eq!(v["error"]["code"], "STALE_EPOCH");
        assert_eq!(serde_json::from_value::<Message>(v).unwrap(), m);
        assert_eq!(m.request_id(), Some(&id));

        let anonymous = Message::Error(ErrorResponse {
            schema_version: SV,
            request_id: None,
            error: ApiError::new(ErrorCode::InvalidInput, "bad frame"),
        });
        assert_eq!(anonymous.request_id(), None);
        let v = serde_json::to_value(&anonymous).unwrap();
        assert_eq!(serde_json::from_value::<Message>(v).unwrap(), anonymous);
    }

    #[test]
    fn schema_version_deserializes_any_number_and_is_checked_separately() {
        assert_eq!(SchemaVersion::default(), SchemaVersion::CURRENT);
        for n in [0u32, 1, 2, 99] {
            let v: SchemaVersion = serde_json::from_str(&n.to_string()).unwrap();
            assert_eq!(v, SchemaVersion(n));
            assert_eq!(serde_json::to_string(&v).unwrap(), n.to_string());
            assert_eq!(v.ensure_current().is_ok(), n == 1, "{n}");
        }
        let e = SchemaVersion(2).ensure_current().unwrap_err();
        assert_eq!(
            e,
            UnsupportedSchemaVersion {
                got: 2,
                expected: 1
            }
        );
        assert!(e.to_string().contains("unsupported schema_version 2"));
        assert!(serde_json::from_str::<SchemaVersion>("-1").is_err());
        let mut v = serde_json::to_value(requests().remove(1)).unwrap();
        v.as_object_mut().unwrap().remove("schema_version");
        assert!(serde_json::from_value::<Request>(v).is_err());
    }

    #[test]
    fn other_versions_still_parse_so_hello_and_errors_can_be_read() {
        let bump = |mut v: Value| {
            v["schema_version"] = json!(2);
            v
        };
        // hello request and response
        let hello_req = requests().remove(0);
        let back: Request =
            serde_json::from_value(bump(serde_json::to_value(&hello_req).unwrap())).unwrap();
        assert_eq!(back.schema_version(), SchemaVersion(2));
        assert_eq!(
            back.ensure_current_schema().unwrap_err(),
            UnsupportedSchemaVersion {
                got: 2,
                expected: 1
            }
        );
        assert!(hello_req.ensure_current_schema().is_ok());
        let hello_resp = responses().remove(0);
        let back: Response =
            serde_json::from_value(bump(serde_json::to_value(&hello_resp).unwrap())).unwrap();
        assert!(back.ensure_current_schema().is_err());
        assert!(hello_resp.ensure_current_schema().is_ok());
        // error replies, bare and framed
        let err = ErrorResponse {
            schema_version: SV,
            request_id: None,
            error: ApiError::new(ErrorCode::ProtocolIncompatible, "old"),
        };
        let back: ErrorResponse =
            serde_json::from_value(bump(serde_json::to_value(&err).unwrap())).unwrap();
        assert_eq!(back.schema_version, SchemaVersion(2));
        assert_eq!(back.error.code, ErrorCode::ProtocolIncompatible);
        let framed = bump(serde_json::to_value(Message::Error(err)).unwrap());
        assert!(matches!(
            serde_json::from_value::<Message>(framed).unwrap(),
            Message::Error(_)
        ));
    }

    #[test]
    fn idempotency_is_pinned_per_operation() {
        use Idempotency::*;
        use Operation::*;
        let expect = [
            (Hello, ReadOnly),
            (GroupProof, ReadOnly),
            (IdentityRetired, RequestId),
            (ReleaseAttempt, RequestId),
            (ListUnreleased, ReadOnly),
            (Inspect, ReadOnly),
            (Forecast, ReadOnly),
            (ForecastCommand, ReadOnly),
            (ResolveToolchains, ReadOnly),
            (PreparationProbe, ReadOnly),
            (SubmitAttempt, AttemptAndPayload),
            (GetAttempt, ReadOnly),
            (ListAttempts, ReadOnly),
            (WorkflowArtifact, RequestId),
            (RenewLease, RequestId),
            (CancelAttempt, RequestId),
            (RetireAttempt, RequestId),
            (WatchEvents, ReadOnly),
            (ReadLog, ReadOnly),
            (GetResult, ReadOnly),
            (AckCollected, RequestId),
            (BlobPut, RequestId),
            (BlobPutBatch, RequestId),
            (BlobGet, ReadOnly),
            (BlobVerify, ReadOnly),
            (SecretBundlePut, RequestId),
            (EnvReport, ReadOnly),
            (EnvSync, RequestId),
        ];
        assert_eq!(expect.len(), Operation::ALL.len());
        for (op, idem) in expect {
            assert_eq!(op.idempotency(), idem, "{op:?}");
        }
        assert_eq!(
            serde_json::to_string(&Idempotency::AttemptAndPayload).unwrap(),
            "\"attempt_and_payload\""
        );
        assert_eq!(
            serde_json::to_string(&Operation::SecretBundlePut).unwrap(),
            "\"secret_bundle_put\""
        );
    }

    #[test]
    fn canonical_json_sorts_keys_and_is_compact() {
        let v = json!({"b": [1, {"z": null, "a": true}], "a": "x\"y", "c": -3});
        assert_eq!(
            canonical_json(&v).unwrap(),
            r#"{"a":"x\"y","b":[1,{"a":true,"z":null}],"c":-3}"#
        );
        assert_eq!(canonical_json(&json!([])).unwrap(), "[]");
        assert_eq!(canonical_json(&json!({})).unwrap(), "{}");
        assert_eq!(canonical_json(&json!(false)).unwrap(), "false");
        assert_eq!(
            canonical_json(&json!(18446744073709551615u64)).unwrap(),
            "18446744073709551615"
        );
    }

    #[test]
    fn canonical_json_rejects_floats() {
        let e = canonical_json(&json!({"a": 1.5})).unwrap_err();
        assert!(matches!(e, CanonicalError::Float(_)));
        assert!(e.to_string().contains("1.5"));
    }

    #[test]
    fn canonical_json_ignores_key_insertion_order() {
        let a: Value = serde_json::from_str(r#"{"x":1,"y":{"q":1,"p":2}}"#).unwrap();
        let b: Value = serde_json::from_str(r#"{"y":{"p":2,"q":1},"x":1}"#).unwrap();
        assert_eq!(canonical_json(&a).unwrap(), canonical_json(&b).unwrap());
        assert_eq!(payload_hash(&a).unwrap(), payload_hash(&b).unwrap());
    }

    #[test]
    fn payload_hash_is_deterministic_and_content_sensitive() {
        let p = payload();
        let h = payload_hash(&p).unwrap();
        assert_eq!(h, payload_hash(&p.clone()).unwrap());
        let mut q = p.clone();
        q.lease_ms += 1;
        assert_ne!(h, payload_hash(&q).unwrap());
        // known vector pins the canonical form
        assert_eq!(
            payload_hash(&json!({"b": 1, "a": 2})).unwrap(),
            Digest::of_bytes(br#"{"a":2,"b":1}"#)
        );
    }

    #[test]
    fn submit_request_carries_a_matching_hash() {
        let req = SubmitAttemptRequest::new(rid(), CoordinatorEpoch(1), aid(), payload()).unwrap();
        assert_eq!(req.schema_version, SV);
        assert!(req.hash_matches().unwrap());
        assert_eq!(req.payload_hash, payload_hash(&req.payload).unwrap());
        let mut tampered = req.clone();
        tampered.payload.lease_ms += 1;
        assert!(!tampered.hash_matches().unwrap());
    }

    #[test]
    fn content_hash_ignores_request_id_only() {
        let a = Request::Inspect(InspectRequest {
            preparation_observations: None,
            schema_version: SV,
            request_id: rid(),
        });
        let b = Request::Inspect(InspectRequest {
            preparation_observations: None,
            schema_version: SV,
            request_id: rid(),
        });
        assert_ne!(a.request_id(), b.request_id());
        assert_eq!(content_hash(&a).unwrap(), content_hash(&b).unwrap());

        let hello = |epoch| {
            Request::Hello(HelloRequest {
                schema_version: SV,
                request_id: rid(),
                cluster_id: ClusterId::parse("cl_01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap(),
                coordinator_id: CoordinatorId::parse("co_01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap(),
                coordinator_epoch: CoordinatorEpoch(epoch),
                protocol_versions: vec![1],
                features: vec![],
            })
        };
        assert_eq!(
            content_hash(&hello(1)).unwrap(),
            content_hash(&hello(1)).unwrap()
        );
        assert_ne!(
            content_hash(&hello(1)).unwrap(),
            content_hash(&hello(99)).unwrap()
        );
    }

    fn secret_put(content: &[u8], path: &str, hmac: &str, epoch: u64) -> Request {
        Request::SecretBundlePut(SecretBundlePutRequest {
            schema_version: SV,
            request_id: rid(),
            coordinator_epoch: CoordinatorEpoch(epoch),
            attempt_id: AttemptId::parse("att_01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap(),
            generation: Generation(1),
            files: vec![SecretFile {
                path: path.into(),
                hmac_digest: hdg(hmac),
                content: Bytes(content.to_vec()),
            }],
        })
    }

    #[test]
    fn secret_bundle_hash_never_covers_the_plaintext() {
        let secret = b"TOPSECRET=hunter2";
        let req = secret_put(secret, ".env", "h1", 3);
        let input = content_hash_input(&req).unwrap();
        let b64 = base64::engine::general_purpose::STANDARD.encode(secret);
        assert!(!input.contains(&b64) && !input.contains("hunter2"));
        assert!(!input.contains("\"content\""));
        assert!(input.contains(".env") && input.contains(dg("h1").as_str()));
        // the plain SHA-256 of the content is not in the input either
        assert!(!input.contains(Digest::of_bytes(secret).as_str()));
        // changing only the plaintext leaves the hash alone...
        let base = content_hash(&req).unwrap();
        assert_eq!(
            base,
            content_hash(&secret_put(b"other", ".env", "h1", 3)).unwrap()
        );
        // ...while path, HMAC digest and epoch move it
        assert_ne!(
            base,
            content_hash(&secret_put(secret, ".env.test", "h1", 3)).unwrap()
        );
        assert_ne!(
            base,
            content_hash(&secret_put(secret, ".env", "h2", 3)).unwrap()
        );
        assert_ne!(
            base,
            content_hash(&secret_put(secret, ".env", "h1", 4)).unwrap()
        );
        // the request id is still ignored
        assert_eq!(
            base,
            content_hash(&secret_put(secret, ".env", "h1", 3)).unwrap()
        );
    }

    fn blob_put(data: &[u8], digest: &str, offset: u64, total: u64) -> Request {
        Request::BlobPut(BlobPutRequest {
            schema_version: SV,
            request_id: rid(),
            coordinator_epoch: CoordinatorEpoch(3),
            source_id: SourceId::parse("src_01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap(),
            kind: SourceBlobKind::Content,
            digest: dg(digest),
            total_size: total,
            offset,
            data: Bytes(data.to_vec()),
        })
    }

    #[test]
    fn blob_put_hash_covers_digest_offset_and_size_not_data() {
        let req = blob_put(b"PLAINCHUNK", "blob", 0, 10);
        let input = content_hash_input(&req).unwrap();
        let b64 = base64::engine::general_purpose::STANDARD.encode(b"PLAINCHUNK");
        assert!(!input.contains(&b64) && !input.contains("\"data\""));
        for key in ["digest", "offset", "total_size", "source_id"] {
            assert!(input.contains(&format!("\"{key}\"")), "{key}");
        }
        let base = content_hash(&req).unwrap();
        assert_eq!(
            base,
            content_hash(&blob_put(b"different!", "blob", 0, 10)).unwrap()
        );
        assert_ne!(
            base,
            content_hash(&blob_put(b"PLAINCHUNK", "blob2", 0, 10)).unwrap()
        );
        assert_ne!(
            base,
            content_hash(&blob_put(b"PLAINCHUNK", "blob", 5, 10)).unwrap()
        );
        assert_ne!(
            base,
            content_hash(&blob_put(b"PLAINCHUNK", "blob", 0, 11)).unwrap()
        );
    }

    fn batch(objects: &[(&str, &[u8])]) -> Request {
        Request::BlobPutBatch(BlobPutBatchRequest {
            schema_version: SV,
            request_id: rid(),
            coordinator_epoch: CoordinatorEpoch(3),
            source_id: SourceId::parse("src_01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap(),
            objects: objects
                .iter()
                .map(|(digest, data)| BlobBatchObject {
                    digest: dg(digest),
                    data: Bytes(data.to_vec()),
                })
                .collect(),
        })
    }

    #[test]
    fn blob_put_batch_hash_covers_each_digest_and_size_not_the_bytes() {
        let base = content_hash(&batch(&[("a", b"AAAA"), ("b", b"BB")])).unwrap();
        // the same request again (another request id) and other bytes of the
        // same lengths: the same hash, as for `blob_put`
        assert_eq!(
            base,
            content_hash(&batch(&[("a", b"AAAA"), ("b", b"BB")])).unwrap()
        );
        assert_eq!(
            base,
            content_hash(&batch(&[("a", b"xxxx"), ("b", b"yy")])).unwrap()
        );
        // another digest, another size, another order, one object fewer
        for other in [
            batch(&[("a", b"AAAA"), ("c", b"BB")]),
            batch(&[("a", b"AAAA"), ("b", b"BBB")]),
            batch(&[("b", b"BB"), ("a", b"AAAA")]),
            batch(&[("a", b"AAAA")]),
        ] {
            assert_ne!(base, content_hash(&other).unwrap());
        }
    }

    #[test]
    fn a_batch_is_at_most_64_objects_and_1_mib() {
        assert_eq!(BLOB_BATCH_MAX_OBJECTS, 64);
        assert_eq!(BLOB_BATCH_MAX_BYTES, 1_048_576);
    }

    #[test]
    fn other_requests_hash_their_whole_body() {
        // only secret and blob puts are special-cased
        let sync = |dry_run| {
            Request::EnvSync(EnvSyncRequest {
                schema_version: SV,
                request_id: rid(),
                sync_id: rid(),
                coordinator_epoch: CoordinatorEpoch(1),
                tools: vec![],
                dry_run,
            })
        };
        assert_ne!(
            content_hash(&sync(true)).unwrap(),
            content_hash(&sync(false)).unwrap()
        );
        let text = content_hash_input(&sync(true)).unwrap();
        assert!(text.contains("\"op\":\"env_sync\"") && !text.contains("request_id"));
    }

    #[test]
    fn every_request_has_a_hashable_content() {
        // canonical JSON refuses floats, so every request shape must be integers only
        for req in requests() {
            content_hash(&req).unwrap();
        }
    }

    #[test]
    fn forecast_response_matches_the_spec_example_shape() {
        let v = serde_json::to_value(&responses()[2]).unwrap();
        for key in [
            "schema_version",
            "worker_id",
            "snapshot_digest",
            "policy_digest",
            "ttl_ms",
            "coverage",
            "target",
        ] {
            assert!(v.get(key).is_some(), "{key}");
        }
        let t = &v["target"];
        for key in [
            "plan_digest",
            "ready_in_ms",
            "queue_wait_after_ready_ms",
            "execution_ms",
            "finish_in_ms",
            "confidence",
            "runtime_source",
            "conditional",
            "assumptions",
        ] {
            assert!(t.get(key).is_some(), "{key}");
        }
        assert!(t["execution_ms"].is_null());
        assert_eq!(t["null_reasons"]["execution_ms"], "no_history");
        assert_eq!(t["null_reasons"]["finish_in_ms"], "overrun");
        assert_eq!(t["wait_reason"], "memory_blocked");
        assert_eq!(t["confidence"], "medium");
        assert_eq!(t["runtime_source"], "measured");
        assert_eq!(v["coverage"][0]["expansion_seq"], 1);
    }

    #[test]
    fn forecast_enums_and_defaults() {
        for (s, j) in [
            (RuntimeSource::Measured, "measured"),
            (RuntimeSource::Fallback, "fallback"),
            (RuntimeSource::Unknown, "unknown"),
        ] {
            assert_eq!(serde_json::to_string(&s).unwrap(), format!("\"{j}\""));
            assert_eq!(
                serde_json::from_str::<RuntimeSource>(&format!("\"{j}\"")).unwrap(),
                s
            );
        }
        for (c, j) in [(Confidence::Low, "low"), (Confidence::High, "high")] {
            assert_eq!(serde_json::to_string(&c).unwrap(), format!("\"{j}\""));
            assert_eq!(
                serde_json::from_str::<Confidence>(&format!("\"{j}\"")).unwrap(),
                c
            );
        }
        for (u, j) in [
            (Uncertainty::NoHistory, "no_history"),
            (Uncertainty::UnknownRss, "unknown_rss"),
            (Uncertainty::Overrun, "overrun"),
            (Uncertainty::Conditional, "conditional"),
            (Uncertainty::DynamicMatrix, "dynamic_matrix"),
            (Uncertainty::MemoryBlocked, "memory_blocked"),
            (Uncertainty::StaleSample, "stale_sample"),
            (Uncertainty::ToolchainChanged, "toolchain_changed"),
        ] {
            assert_eq!(serde_json::to_string(&u).unwrap(), format!("\"{j}\""));
            assert_eq!(
                serde_json::from_str::<Uncertainty>(&format!("\"{j}\"")).unwrap(),
                u
            );
        }
        for (w, j) in [
            (WaitReason::MemoryBlocked, "memory_blocked"),
            (WaitReason::ConcurrencyLimit, "concurrency_limit"),
            (WaitReason::QueueAhead, "queue_ahead"),
            (WaitReason::ExternalDelay, "external_delay"),
            (WaitReason::SharedBuilder, "shared_builder"),
        ] {
            assert_eq!(serde_json::to_string(&w).unwrap(), format!("\"{j}\""));
            assert_eq!(
                serde_json::from_str::<WaitReason>(&format!("\"{j}\"")).unwrap(),
                w
            );
        }
        for (f, j) in [
            (ForecastField::ReadyInMs, "ready_in_ms"),
            (
                ForecastField::QueueWaitAfterReadyMs,
                "queue_wait_after_ready_ms",
            ),
            (ForecastField::ExecutionMs, "execution_ms"),
            (ForecastField::FinishInMs, "finish_in_ms"),
        ] {
            assert_eq!(serde_json::to_string(&f).unwrap(), format!("\"{j}\""));
        }
        // a reason keyed by an unknown field is refused, free text is refused
        assert!(
            serde_json::from_value::<BTreeMap<ForecastField, Uncertainty>>(
                json!({"ready": "no_history"})
            )
            .is_err()
        );
        assert!(serde_json::from_str::<WaitReason>("\"memory\"").is_err());
        // optional target fields default; wait_reason is omitted when None
        let mut t = target();
        assert_eq!(
            serde_json::to_value(&t).unwrap()["ranking"],
            json!({"start_in_ms": 30_000, "finish_in_ms": null})
        );
        t.wait_reason = None;
        t.ranking = None;
        let v = serde_json::to_value(&t).unwrap();
        assert!(v.get("wait_reason").is_none());
        // An answer without a ranking is what it was before the field existed.
        assert!(v.get("ranking").is_none());
        let minimal = json!({
            "plan_digest": dg("plan"), "ready_in_ms": null, "queue_wait_after_ready_ms": null,
            "execution_ms": null, "finish_in_ms": null, "confidence": "low",
            "runtime_source": "unknown", "conditional": false
        });
        let t: ForecastTarget = serde_json::from_value(minimal).unwrap();
        assert!(!t.overrun && t.history_count == 0 && t.assumptions.is_empty());
        assert!(t.null_reasons.is_empty() && t.wait_reason.is_none());
        assert_eq!(t.ranking, None);
    }

    #[test]
    fn small_enums_use_snake_case() {
        let cases: Vec<(Value, &str)> = vec![
            (serde_json::to_value(LogStream::Stdout).unwrap(), "stdout"),
            (serde_json::to_value(LogStream::Stderr).unwrap(), "stderr"),
            (
                serde_json::to_value(CancelPhase::Completed).unwrap(),
                "completed",
            ),
            (
                serde_json::to_value(CancelPhase::Accepted).unwrap(),
                "accepted",
            ),
            (
                serde_json::to_value(RetireStatus::AlreadyTerminal).unwrap(),
                "already_terminal",
            ),
            (
                serde_json::to_value(RetireStatus::Stopped).unwrap(),
                "stopped",
            ),
            (
                serde_json::to_value(RetireStatus::Unconfirmed).unwrap(),
                "unconfirmed",
            ),
            (
                serde_json::to_value(EventKind::LeaseExpired).unwrap(),
                "lease_expired",
            ),
            (
                serde_json::to_value(EventKind::StateChanged).unwrap(),
                "state_changed",
            ),
            (
                serde_json::to_value(EventKind::ReceiptReached).unwrap(),
                "receipt_reached",
            ),
            (
                serde_json::to_value(EventKind::LogTruncated).unwrap(),
                "log_truncated",
            ),
            (serde_json::to_value(ToolMatch::Match).unwrap(), "match"),
            (serde_json::to_value(ToolMatch::Missing).unwrap(), "missing"),
            (
                serde_json::to_value(SyncOutcome::Installed).unwrap(),
                "installed",
            ),
            (
                serde_json::to_value(SyncOutcome::Unchanged).unwrap(),
                "unchanged",
            ),
            (serde_json::to_value(SyncOutcome::Failed).unwrap(), "failed"),
        ];
        for (v, s) in cases {
            assert_eq!(v, json!(s));
        }
        for s in [RetireStatus::NotStarted, RetireStatus::Stopped] {
            assert_eq!(
                serde_json::from_value::<RetireStatus>(serde_json::to_value(s).unwrap()).unwrap(),
                s
            );
        }
    }

    #[test]
    fn bytes_are_base64_and_debug_hides_content() {
        let b = Bytes(vec![0, 255, 16]);
        let j = serde_json::to_string(&b).unwrap();
        assert_eq!(j, "\"AP8Q\"");
        assert_eq!(serde_json::from_str::<Bytes>(&j).unwrap(), b);
        assert!(serde_json::from_str::<Bytes>("\"!!\"").is_err());
        assert_eq!(format!("{b:?}"), "Bytes(3 bytes)");
    }

    #[test]
    fn hmac_digest_is_its_own_type_and_form() {
        let h = hdg("x");
        assert!(h.as_str().starts_with("hmac-sha256:"));
        assert_eq!(h.to_string(), h.as_str());
        let j = serde_json::to_string(&h).unwrap();
        assert_eq!(serde_json::from_str::<HmacDigest>(&j).unwrap(), h);
        // a plain blob digest is not an HMAC digest, and the other way round
        let plain = dg("x").to_string();
        assert!(HmacDigest::parse(&plain).is_err());
        assert!(serde_json::from_str::<HmacDigest>(&format!("\"{plain}\"")).is_err());
        assert!(Digest::parse(h.as_str()).is_err());
        assert!(HmacDigest::parse(&format!("hmac-sha256:{}", "A".repeat(64))).is_err());
        assert!(HmacDigest::parse("hmac-sha256:abc").is_err());
        // content_hash follows the HMAC, and the wire form carries the prefix
        let a = secret_put(b"v", ".env", "h1", 1);
        let b = secret_put(b"v", ".env", "h2", 1);
        assert_ne!(content_hash(&a).unwrap(), content_hash(&b).unwrap());
        let wire = serde_json::to_string(&a).unwrap();
        assert!(wire.contains("\"hmac-sha256:"));
        assert!(!wire.contains("\"sha256:"));
    }

    #[test]
    fn secret_file_debug_is_redacted() {
        let f = SecretFile {
            path: ".env".into(),
            hmac_digest: hdg("h"),
            content: Bytes(b"TOPSECRET".to_vec()),
        };
        let dbg = format!("{f:?}");
        assert!(dbg.contains("<redacted>") && dbg.contains(".env"));
        assert!(!dbg.contains("TOPSECRET") && !dbg.contains("VE9QU0VDUkVU"));
        let req = Request::SecretBundlePut(SecretBundlePutRequest {
            schema_version: SV,
            request_id: rid(),
            coordinator_epoch: CoordinatorEpoch(1),
            attempt_id: aid(),
            generation: Generation(1),
            files: vec![f],
        });
        assert!(!format!("{req:?}").contains("TOPSECRET"));
    }

    #[test]
    fn minimal_payload_defaults() {
        let mut v = serde_json::to_value(payload()).unwrap();
        let o = v.as_object_mut().unwrap();
        o.remove("permit_id");
        o.remove("deadline_ms");
        o.remove("command_timeout_ms");
        o.remove("resource_wait_timeout_ms");
        o.remove("has_secret_bundle");
        o.remove("artifacts");
        let p: AttemptPayload = serde_json::from_value(v).unwrap();
        assert!(p.permit_id.is_none() && p.deadline_ms.is_none() && !p.has_secret_bundle);
        assert!(p.artifacts.is_empty());
        assert!(p.command_timeout_ms.is_none() && p.resource_wait_timeout_ms.is_none());
    }

    #[test]
    fn a_payload_that_declares_no_artifact_hashes_as_it_did_before_the_field_existed() {
        // The canonical JSON of a payload as it was written before
        // `artifacts` existed, and its sha256 as `shasum -a 256` gives it for
        // this text: neither is made by the code under test.
        const BEFORE: &str = concat!(
            r#"{"command_timeout_ms":900000,"commands":[{"argv":["cargo","test"],"cwd":".","#,
            r#""depends_on":[],"env":{"A":"1"},"node_id":"test","timeout_ms":1000}],"#,
            r#""deadline_ms":3600000,"generation":1,"has_secret_bundle":true,"lease_ms":60000,"#,
            r#""manifest_digest":"sha256:05b3abf2579a5eb66403cd78be557fd860633a1fe2103c7642030defe32c657f","#,
            r#""permit_id":"prm_01M7504XASTK1991EQX42PKD7Z","#,
            r#""plan_digest":"sha256:64879f7d6b960a01909762d911a32d4582c20010c5641ee90278b644a9e3b525","#,
            r#""resource_wait_timeout_ms":120000,"run_id":"run_01M7504XAQM2RZM2XYFW5CMF0K","#,
            r#""source_id":"src_01M7504XARC37Y0Q3RZKMHWV1M","task_id":"task_01M7504XARCRQ0DSP7KFQH1VYM"}"#,
        );
        const HASH: &str =
            "sha256:9b76c5e57787b5f8d9c047613dd4986ccafc47d3bc9b65b50be0fd84c80be3b0";
        // Without the field, and with an empty list: the same payload.
        let absent: AttemptPayload = serde_json::from_str(BEFORE).unwrap();
        let mut with_empty: Value = serde_json::from_str(BEFORE).unwrap();
        with_empty["artifacts"] = json!([]);
        let empty: AttemptPayload = serde_json::from_value(with_empty).unwrap();
        assert!(absent.artifacts.is_empty());
        assert_eq!(absent, empty);
        for p in [&absent, &empty] {
            let v = serde_json::to_value(p).unwrap();
            assert!(v.get("artifacts").is_none());
            assert_eq!(canonical_json(&v).unwrap(), BEFORE);
            assert_eq!(payload_hash(p).unwrap().to_string(), HASH);
        }
        let mut mutable = absent.clone();
        mutable.in_place = true;
        assert_ne!(
            payload_hash(&mutable).unwrap(),
            payload_hash(&absent).unwrap()
        );
        assert_eq!(serde_json::to_value(&mutable).unwrap()["in_place"], true);
        // A declaration is written, and is another payload.
        let mut declared = absent.clone();
        declared.artifacts = payload().artifacts;
        let v = serde_json::to_value(&declared).unwrap();
        assert_eq!(v["artifacts"].as_array().unwrap().len(), 1);
        assert_ne!(payload_hash(&declared).unwrap().to_string(), HASH);
        assert_eq!(
            serde_json::from_value::<AttemptPayload>(v).unwrap(),
            declared
        );
    }

    #[test]
    fn discovery_task_ids_require_the_discovery_feature_without_a_version_check() {
        let digest = dg("shard discovery");
        let mut task = CiTask {
            task_id: format!("belt-discover-{digest}"),
            plan_digest: dg("plan"),
            inputs: json!({}),
            dispatch: None,
            artifact_workflow: None,
            verify_shard_version: false,
        };
        assert!(is_discovery_task(&task));
        assert!(requires_discovery_feature(&task));
        for id in ["ci.yml/test", "belt-discover-invalid"] {
            task.task_id = id.into();
            assert!(!is_discovery_task(&task));
            assert!(!requires_discovery_feature(&task));
        }
    }

    #[test]
    fn a_ci_task_is_part_of_the_payload_hash_and_not_written_when_absent() {
        let base = payload();
        assert!(serde_json::to_value(&base)
            .unwrap()
            .get("ci_task")
            .is_none());
        let task = |inputs: serde_json::Value| CiTask {
            verify_shard_version: false,
            artifact_workflow: None,
            dispatch: None,
            plan_digest: dg("frozen plan"),
            task_id: "ci.yml/build".into(),
            inputs,
        };
        let mut ci = base.clone();
        ci.ci_task = Some(task(json!({ "needs": {} })));
        assert_ne!(payload_hash(&ci).unwrap(), payload_hash(&base).unwrap());
        let wire = serde_json::to_value(&ci).unwrap();
        assert_eq!(wire["ci_task"]["task_id"], "ci.yml/build");
        assert_eq!(serde_json::from_value::<AttemptPayload>(wire).unwrap(), ci);
        // The results of the jobs a task needs are part of what it runs.
        let mut other = ci.clone();
        other.ci_task = Some(task(json!({ "needs": { "build": {} } })));
        assert_ne!(payload_hash(&other).unwrap(), payload_hash(&ci).unwrap());
        let mut plan = ci.clone();
        plan.ci_task.as_mut().unwrap().plan_digest = dg("another plan");
        assert_ne!(payload_hash(&plan).unwrap(), payload_hash(&ci).unwrap());
    }

    #[test]
    fn the_declared_artifacts_are_part_of_the_payload_hash() {
        let base = payload();
        let h = payload_hash(&base).unwrap();
        assert_eq!(h, payload_hash(&base.clone()).unwrap());
        let differs = |f: &dyn Fn(&mut AttemptPayload)| {
            let mut p = base.clone();
            f(&mut p);
            assert_ne!(h, payload_hash(&p).unwrap());
        };
        differs(&|p| p.artifacts.clear());
        differs(&|p| p.artifacts[0].name = "other".into());
        differs(&|p| p.artifacts[0].path = "out/other.xml".into());
        differs(&|p| p.artifacts[0].if_missing = MissingPolicy::Optional);
        differs(&|p| {
            let mut second = p.artifacts[0].clone();
            second.name = "second".into();
            p.artifacts.push(second);
        });
        // The order is the sender's: another order is another payload.
        let mut two = base.clone();
        two.artifacts.push(ArtifactDecl {
            name: "b".into(),
            path: "b".into(),
            if_missing: MissingPolicy::Optional,
        });
        let mut swapped = two.clone();
        swapped.artifacts.swap(0, 1);
        assert_ne!(payload_hash(&two).unwrap(), payload_hash(&swapped).unwrap());
        // A request built from the payload carries the hash that covers them.
        let mut req = SubmitAttemptRequest::new(
            RequestId::generate(),
            CoordinatorEpoch(1),
            AttemptId::generate(),
            base.clone(),
        )
        .unwrap();
        assert!(req.hash_matches().unwrap());
        req.payload.artifacts[0].if_missing = MissingPolicy::Optional;
        assert!(!req.hash_matches().unwrap());
    }

    fn setup_spec() -> SetupSpec {
        SetupSpec {
            steps: vec![SetupStep {
                id: "s1".into(),
                dir: "web".into(),
                run: "npm ci".into(),
                shell: Some("bash".into()),
                env: BTreeMap::from([("CI".to_string(), "1".to_string())]),
                unresolved_env: vec!["TOKEN".into()],
            }],
            toolchain: vec![ToolRequirement {
                name: "node".into(),
                version: "20".into(),
            }],
            scope: ReuseScope::Persistent,
            freshness_secs: Some(60),
            secrets: vec![SecretVersion {
                name: "NPM_TOKEN".into(),
                digest: "v3".into(),
            }],
            no_cache: true,
            step_timeout_ms: Some(1000),
        }
    }

    #[test]
    fn the_setup_of_a_payload_is_written_hashed_and_read_back() {
        let base = payload();
        let h = payload_hash(&base).unwrap();
        let mut with = base.clone();
        with.setup = Some(setup_spec());
        with.commands[0].setup_step = Some("s1".into());
        assert_ne!(h, payload_hash(&with).unwrap());
        let v = serde_json::to_value(&with).unwrap();
        assert_eq!(v["setup"]["scope"], "persistent");
        assert_eq!(v["setup"]["steps"][0]["id"], "s1");
        assert_eq!(v["commands"][0]["setup_step"], "s1");
        assert_eq!(
            serde_json::from_value::<AttemptPayload>(v.clone()).unwrap(),
            with
        );
        // Another step id, or another spec, is another payload.
        let mut other = with.clone();
        other.commands[0].setup_step = Some("s2".into());
        assert_ne!(payload_hash(&with).unwrap(), payload_hash(&other).unwrap());
        let mut other = with.clone();
        other.setup.as_mut().unwrap().steps[0].shell = None;
        assert_ne!(payload_hash(&with).unwrap(), payload_hash(&other).unwrap());
        // Most of the spec may be left out of the wire.
        let min: SetupSpec = serde_json::from_value(json!({
            "steps": [{"id": "a", "run": "make"}],
            "scope": "run"
        }))
        .unwrap();
        assert_eq!(min.scope, ReuseScope::Run);
        assert!(!min.no_cache && min.secrets.is_empty() && min.toolchain.is_empty());
        assert_eq!(min.steps[0].dir, "");
        assert!(min.steps[0].shell.is_none() && min.steps[0].unresolved_env.is_empty());
    }

    #[test]
    fn an_artifact_declaration_names_its_policy_in_snake_case() {
        let v = serde_json::to_value(&payload().artifacts[0]).unwrap();
        assert_eq!(
            v,
            serde_json::json!({"name": "report", "path": "out/report.xml", "if_missing": "required"})
        );
        assert_eq!(MissingPolicy::default(), MissingPolicy::Required);
        assert_eq!(
            serde_json::to_value(MissingPolicy::Optional).unwrap(),
            "optional"
        );
        // The policy is always said: a declaration without it is refused.
        assert!(serde_json::from_value::<ArtifactDecl>(
            serde_json::json!({"name": "a", "path": "a"})
        )
        .is_err());
        let n = ArtifactNotStored {
            name: "a".into(),
            path: "out/a".into(),
            if_missing: MissingPolicy::Optional,
            reason: NotStoredReason::Missing,
        };
        assert_eq!(
            serde_json::to_value(&n).unwrap(),
            serde_json::json!({"name": "a", "path": "out/a", "if_missing": "optional", "reason": "missing"})
        );
        assert_eq!(
            serde_json::to_value(NotStoredReason::Refused).unwrap(),
            "refused"
        );
    }

    #[test]
    fn the_three_timeouts_are_separate_payload_fields() {
        let v = serde_json::to_value(payload()).unwrap();
        assert_eq!(v["command_timeout_ms"], 900_000);
        assert_eq!(v["deadline_ms"], 3_600_000);
        assert_eq!(v["resource_wait_timeout_ms"], 120_000);
        let mut p = payload();
        let h = payload_hash(&p).unwrap();
        p.resource_wait_timeout_ms = None;
        assert_ne!(h, payload_hash(&p).unwrap());
    }

    #[test]
    fn terminal_status_must_carry_a_termination() {
        let ok = terminal_status();
        assert!(ok.check().is_ok());
        let v = serde_json::to_value(&ok).unwrap();
        assert_eq!(v["termination"]["outcome"], "timed_out");
        assert_eq!(v["termination"]["timeout"]["kind"], "command");
        assert_eq!(v["retired"], true);
        assert_eq!(
            serde_json::from_value::<AttemptStatus>(v.clone()).unwrap(),
            ok
        );

        // Terminal without a termination, and a live state with one, both fail
        let mut missing = v.clone();
        missing["termination"] = Value::Null;
        let e = serde_json::from_value::<AttemptStatus>(missing.clone()).unwrap_err();
        assert!(e.to_string().contains("requires a termination"), "{e}");
        let mut live = v.clone();
        live["state"] = json!("finalizing");
        let e = serde_json::from_value::<AttemptStatus>(live.clone()).unwrap_err();
        assert!(e.to_string().contains("must not carry"), "{e}");
        let mut absent = v.clone();
        absent.as_object_mut().unwrap().remove("termination");
        assert!(serde_json::from_value::<AttemptStatus>(absent).is_err());
        assert_eq!(
            AttemptStatus {
                termination: None,
                ..ok.clone()
            }
            .check(),
            Err(TerminationStateError::Missing(AttemptState::Terminal))
        );
        assert_eq!(
            AttemptStatus {
                termination: Some(timed_out()),
                ..status()
            }
            .check(),
            Err(TerminationStateError::Unexpected(AttemptState::Active))
        );

        // the same check fires when the status is nested in a response or frame
        let list = json!({"op": "list_attempts", "schema_version": 1, "attempts": [live.clone()]});
        assert!(serde_json::from_value::<Response>(list).is_err());
        let list = json!({"schema_version": 1, "attempts": [missing.clone()]});
        assert!(serde_json::from_value::<ListAttemptsResponse>(list).is_err());
        let mut get = missing.clone();
        get["op"] = json!("get_attempt");
        assert!(serde_json::from_value::<Response>(get.clone()).is_err());
        let framed = json!({"type": "response", "request_id": rid(), "response": get});
        assert!(serde_json::from_value::<Message>(framed).is_err());
        // a contradictory termination inside a status is refused too
        let mut bad = v;
        bad["termination"]["exit"] = json!({"code": 999});
        assert!(serde_json::from_value::<AttemptStatus>(bad).is_err());
    }

    #[test]
    fn get_result_carries_a_validated_termination() {
        let mut v = serde_json::to_value(&responses()[11]).unwrap();
        assert_eq!(v["op"], "get_result");
        assert_eq!(v["termination"]["outcome"], "timed_out");
        assert!(v.get("outcome").is_none() && v.get("exit_code").is_none());
        v["termination"] = json!({"outcome": "timed_out"});
        assert!(serde_json::from_value::<GetResultResponse>(v).is_err());
    }

    #[test]
    fn node_results_serialize_with_an_explicit_state() {
        let r = NodeResult {
            node_id: node("lint"),
            state: NodeState::Skipped {
                reason: "fail-fast".into(),
            },
            exit: None,
        };
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(
            v["state"],
            json!({"kind": "skipped", "reason": "fail-fast"})
        );
        assert_eq!(serde_json::from_value::<NodeResult>(v).unwrap(), r);
        for (state, kind) in [
            (NodeState::Succeeded, "succeeded"),
            (NodeState::Failed, "failed"),
            (NodeState::Cancelled, "cancelled"),
            (NodeState::TimedOut, "timed_out"),
            (NodeState::Interrupted, "interrupted"),
            (NodeState::NotStarted, "not_started"),
        ] {
            let v = serde_json::to_value(&state).unwrap();
            assert_eq!(v, json!({ "kind": kind }));
            assert_eq!(serde_json::from_value::<NodeState>(v).unwrap(), state);
        }
        // a skip without a reason is refused
        assert!(serde_json::from_value::<NodeState>(json!({"kind": "skipped"})).is_err());
        let r: NodeResult = serde_json::from_value(
            json!({"node_id": "t", "state": {"kind": "failed"}, "exit": {"code": 2}}),
        )
        .unwrap();
        assert_eq!(r.exit, Some(Exit::Code(2)));
    }

    #[test]
    fn lease_key_orders_by_epoch_then_sequence() {
        let k = |e, s| LeaseKey {
            coordinator_epoch: CoordinatorEpoch(e),
            lease_seq: s,
        };
        assert!(k(1, 9) < k(2, 0));
        assert!(k(2, 0) < k(2, 1));
        // nothing applied yet: any key extends
        assert!(k(0, 0).extends(None));
        let applied = Some(k(2, 5));
        assert!(!k(2, 5).extends(applied), "same key is a resend");
        assert!(!k(2, 4).extends(applied), "smaller sequence");
        assert!(
            !k(1, 99).extends(applied),
            "older epoch, however large the sequence"
        );
        assert!(k(2, 6).extends(applied));
        assert!(
            k(3, 0).extends(applied),
            "a new epoch restarts the sequence"
        );
        let v = serde_json::to_value(&requests()[6]).unwrap();
        let req: RenewLeaseRequest = serde_json::from_value(v).unwrap();
        assert_eq!(req.key(), k(3, 7));
        let v = serde_json::to_value(k(3, 7)).unwrap();
        assert_eq!(v, json!({"coordinator_epoch": 3, "lease_seq": 7}));
    }

    #[test]
    fn renew_response_says_whether_it_extended() {
        let v = serde_json::to_value(&responses()[6]).unwrap();
        assert_eq!(v["extended"], true);
        let mut v = v;
        v.as_object_mut().unwrap().remove("extended");
        assert!(serde_json::from_value::<Response>(v).is_err());
    }

    #[test]
    fn cancel_before_arrival_answers_with_a_tombstone_and_no_state() {
        let r = CancelAttemptResponse {
            schema_version: SV,
            attempt_id: aid(),
            phase: CancelPhase::Completed,
            state: None,
            tombstone: true,
        };
        let v = serde_json::to_value(&r).unwrap();
        assert!(v["state"].is_null());
        assert_eq!(
            serde_json::from_value::<CancelAttemptResponse>(v).unwrap(),
            r
        );
        let minimal = json!({
            "schema_version": 1, "attempt_id": r.attempt_id, "phase": "accepted"
        });
        let m: CancelAttemptResponse = serde_json::from_value(minimal).unwrap();
        assert!(m.state.is_none() && !m.tombstone);
    }

    #[test]
    fn plan_correlation_must_match_attempt_and_node() {
        let p = plan();
        assert_eq!(p.check(), Ok(()));
        let mut wrong_attempt = p.clone();
        wrong_attempt.nodes[0].correlation.attempt_id = aid();
        assert_eq!(wrong_attempt.check().unwrap_err().node_id, node("test"));
        assert!(wrong_attempt
            .check()
            .unwrap_err()
            .to_string()
            .contains("test"));
        let mut wrong_node = p;
        wrong_node.nodes[0].correlation.node_id = node("other");
        assert!(wrong_node.check().is_err());
        assert_eq!(
            WorkloadPlan {
                nodes: vec![],
                ..wrong_node
            }
            .check(),
            Ok(())
        );
    }

    #[test]
    fn unknown_forecast_numbers_stay_unknown() {
        let mut v = serde_json::to_value(plan()).unwrap();
        let n = v["nodes"][0].as_object_mut().unwrap();
        for k in ["external_delay_ms", "ready_in_ms", "weight", "concurrency"] {
            n.remove(k);
        }
        let p: WorkloadPlan = serde_json::from_value(v).unwrap();
        let n = &p.nodes[0];
        assert_eq!(
            (n.external_delay_ms, n.ready_in_ms, n.weight),
            (None, None, None)
        );
        assert_eq!(n.concurrency, ConcurrencyLimits::default());
        // null and absent are the same unknown, and zero is a real value
        let mut v = serde_json::to_value(plan()).unwrap();
        v["nodes"][0]["ready_in_ms"] = json!(0);
        let p: WorkloadPlan = serde_json::from_value(v).unwrap();
        assert_eq!(p.nodes[0].ready_in_ms, Some(0));
        assert_eq!(
            serde_json::to_value(plan()).unwrap()["nodes"][0]["ready_in_ms"],
            Value::Null
        );
    }

    #[test]
    fn hello_response_carries_a_nonce_and_names_nobody() {
        let v = serde_json::to_value(&responses()[0]).unwrap();
        assert_eq!(v["nonce"].as_str().unwrap().len(), 64);
        // Who answers (and in which group) is said after the proof only.
        for field in [
            "cluster_id",
            "worker_id",
            "worker_boot_id",
            "agent_epoch",
            "profile",
            "profile_fingerprint",
            "coordinator_epoch",
            "capabilities",
        ] {
            assert!(v.get(field).is_none(), "{field}");
        }
        let proven = serde_json::to_value(responses().last().map(|_| {
            responses()
                .into_iter()
                .find(|r| matches!(r, Response::GroupProof(_)))
                .unwrap()
        }))
        .unwrap();
        assert_eq!(proven["op"], "group_proof");
        assert_eq!(proven["worker_id"], "mini-a");
        assert_eq!(proven["coordinator_epoch"], 3);
        let s = serde_json::to_value(status()).unwrap();
        assert_eq!(s["worker_boot_id"], "boot-1");
        assert_eq!(s["agent_epoch"], 2);
        assert_eq!(s["spawned_at_ms"], 1_700_000_000_000u64);
    }

    #[test]
    fn a_stall_is_sent_only_when_there_is_one_and_an_older_status_reads_without_it() {
        let quiet = serde_json::to_value(status()).unwrap();
        assert!(quiet.get("stalled_for_ms").is_none());
        // What an older worker sends: no stall.
        let older: AttemptStatus = serde_json::from_value(quiet).unwrap();
        assert_eq!(older.stalled_for_ms, None);
        let stalled = AttemptStatus {
            stalled_for_ms: Some(600_000),
            ..status()
        };
        let sent = serde_json::to_value(&stalled).unwrap();
        assert_eq!(sent["stalled_for_ms"], 600_000);
        assert_eq!(
            serde_json::from_value::<AttemptStatus>(sent).unwrap(),
            stalled
        );
    }

    #[test]
    fn a_step_without_a_command_is_sent_only_once_begun_and_an_older_status_reads_without_it() {
        let quiet = serde_json::to_value(status()).unwrap();
        assert!(quiet.get("in_process_step_at_ms").is_none());
        let older: AttemptStatus = serde_json::from_value(quiet).unwrap();
        assert_eq!(older.in_process_step_at_ms, None);
        let working = AttemptStatus {
            in_process_step_at_ms: Some(1_700_000_000_500),
            ..status()
        };
        let sent = serde_json::to_value(&working).unwrap();
        assert_eq!(sent["in_process_step_at_ms"], 1_700_000_000_500u64);
        assert_eq!(
            serde_json::from_value::<AttemptStatus>(sent).unwrap(),
            working
        );
    }

    #[test]
    fn running_is_not_a_proxy_for_spawned() {
        // a quick command can be spawned and finish without `running` ever observed
        let st = AttemptStatus {
            receipts: receipts(&[Receipt::WorkerAccepted, Receipt::CommandRegistered]),
            spawned_at_ms: Some(5),
            ..status()
        };
        assert!(!st.receipts.reached(Receipt::Running));
        assert!(st.spawned_at_ms.is_some());
    }
    #[test]
    fn output_encoding_is_explicit_and_legacy_raw_bytes_are_unchanged() {
        let raw = artifact();
        let value = serde_json::to_value(&raw).unwrap();
        assert!(value.get("encoding").is_none());
        assert_eq!(
            serde_json::from_value::<ArtifactRecord>(value.clone())
                .unwrap()
                .encoding,
            ArtifactEncoding::Raw
        );
        let digest = payload_hash(&value).unwrap();
        let mut tar = raw;
        tar.encoding = ArtifactEncoding::TarV1;
        let encoded = serde_json::to_value(tar).unwrap();
        assert_eq!(encoded["encoding"], "tar_v1");
        assert_ne!(digest, payload_hash(&encoded).unwrap());
        let mut unknown = encoded;
        unknown["encoding"] = json!("zip");
        assert!(serde_json::from_value::<ArtifactRecord>(unknown).is_err());
        let mut p = payload();
        let before = payload_hash(&p).unwrap();
        p.outputs = vec![OutputDecl {
            name: "reports".into(),
            paths: vec!["reports/**".into()],
            if_missing: MissingPolicy::Required,
            when: OutputWhen::Always,
        }];
        assert_ne!(before, payload_hash(&p).unwrap());
        assert_eq!(
            serde_json::from_value::<AttemptPayload>(serde_json::to_value(&p).unwrap()).unwrap(),
            p
        );
    }
    #[test]
    fn requirements_bind_payload_hash_without_changing_legacy_json() {
        let old = payload();
        let legacy = serde_json::to_value(&old).unwrap();
        assert!(legacy.get("requirements").is_none());
        let decoded: AttemptPayload = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(payload_hash(&old).unwrap(), payload_hash(&decoded).unwrap());
        let mut constrained = decoded;
        constrained.requirements = crate::toolchain::capability::ExecutionRequirements::parse(
            Some("node22".into()),
            &["node".into()],
        )
        .unwrap();
        assert_ne!(
            payload_hash(&old).unwrap(),
            payload_hash(&constrained).unwrap()
        );
        assert_eq!(
            constrained,
            serde_json::from_value(serde_json::to_value(&constrained).unwrap()).unwrap()
        );
    }
}
