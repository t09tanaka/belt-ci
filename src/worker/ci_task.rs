//! The worker's side of a CI task (payload [`CiTask`], feature
//! `ci_task_v1`): where the frozen plans a coordinator delivered are kept,
//! and what the agent checks before it hands the task to a supervisor.
//!
//! A plan is kept under the SHA-256 of its bytes and is used only when the
//! bytes still hash to that name. The worker reads the task out of it and
//! never plans again.
//!
//! What cannot be run yet is refused before anything starts, with the
//! reason: the core of the plan takes a workspace only while it is the
//! captured source byte for byte, so an attempt with a prepared setup or an
//! in-place workspace has no CI task. A CI source never has secret files
//! (the coordinator leaves them out, as GitHub Actions has none of a
//! developer's ignored files); a payload that carries a bundle anyway is
//! refused. The service
//! containers of a task are started by the core inside the supervisor; they
//! carry this worker's labels ([`super::service_containers`]), so the worker
//! removes them when the attempt ends, also after its supervisor was lost.
//!
//! The plans are few and bounded ([`MAX_PLANS`], [`MAX_PLANS_BYTES`]). One
//! that no unfinished attempt names goes with the worker's GC once it has
//! been there for the retention time ([`sweep_plans`]), or earlier, the
//! longest unused first, when a delivery needs its room.

use crate::error::{ApiError, ErrorCode};
use crate::ids::Digest;
use crate::source::classify::ci_id_of;
pub use crate::supervisor::ci_task::MAX_INPUT_BYTES;
use crate::supervisor::ci_task::{CiTaskSpec, MAX_PLAN_BYTES, RESULT_ARTIFACT};
use crate::toolchain::contract::ExecutionBinding;
use crate::toolchain::profile::Profile;
use crate::wire::{AttemptPayload, BlobPutRequest, BlobPutResponse, CiTask, SchemaVersion};
use crate::workspace::{Workspace, WorkspaceKind};
use local_ci::{FrozenPlan, TaskInputs};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

/// A worker keeps at most this many plans, of at most this many bytes
/// together. A delivery of one more evicts the plans used longest ago that no
/// unfinished attempt names; it is refused when that does not make room.
pub const MAX_PLANS: usize = 256;
pub const MAX_PLANS_BYTES: u64 = 1 << 30;
/// A plan delivered or accepted less than this ago is not evicted: the
/// attempt that names it is sent only after its `blob_put` was answered, and
/// stored only after it was checked, and another delivery may come in between.
pub const EVICT_GRACE_MS: u64 = 60_000;
const MAX_TASK_ID_BYTES: usize = 1024;

fn invalid(m: impl Into<String>) -> ApiError {
    ApiError::new(ErrorCode::InvalidInput, m)
}

fn hex_of(digest: &Digest) -> String {
    let text = digest.to_string();
    text.strip_prefix("sha256:").unwrap_or(&text).to_string()
}

/// `<state_dir>/ci-plans`, private to the worker's user.
pub fn plans_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("ci-plans")
}

/// `<state_dir>/ci-locks`: the locks of the CI tasks that must hold across
/// every attempt of the worker, since each attempt has a directory of its own
/// (a fixed host port that a service publishes, the repository lock). One
/// file per host port and per repository, kept: at most 65535 and the number
/// of repositories the worker runs.
pub fn shared_locks_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("ci-locks")
}

/// Where the plan with this digest is kept, when it was delivered.
pub fn plan_path(state_dir: &Path, digest: &Digest) -> PathBuf {
    plans_dir(state_dir).join(format!("{}.json", hex_of(digest)))
}

/// What a worker holds of the plans coordinators delivered.
const WORKER_PLANS: PlanLimits = PlanLimits {
    one: MAX_PLAN_BYTES,
    count: MAX_PLANS,
    total: MAX_PLANS_BYTES,
    grace_ms: EVICT_GRACE_MS,
};

/// Keep the bytes of a frozen plan under their digest. The same bytes again
/// change nothing. Nothing is evicted for it: that takes the unfinished
/// attempts of the worker, which a delivery has ([`put_plan`]).
pub fn store_plan(state_dir: &Path, bytes: &[u8]) -> std::io::Result<Digest> {
    store_plan_within(state_dir, bytes, WORKER_PLANS, || None)
}

/// [`store_plan`] for the parent's own copy of the plans of its runs: one
/// per run that is retained, so their number is not bounded here (the
/// parent removes them with [`sweep_plans`]).
pub fn keep_plan(state_dir: &Path, bytes: &[u8]) -> std::io::Result<Digest> {
    let limits = PlanLimits {
        count: usize::MAX,
        total: u64::MAX,
        ..WORKER_PLANS
    };
    store_plan_within(state_dir, bytes, limits, || None)
}

#[derive(Debug, Clone, Copy)]
struct PlanLimits {
    one: u64,
    count: usize,
    total: u64,
    grace_ms: u64,
}

/// May a plan of `len` bytes be added to `held` plans of `held_bytes`?
fn room_for(len: u64, held: usize, held_bytes: u64, limits: PlanLimits) -> bool {
    held < limits.count && held_bytes.saturating_add(len) <= limits.total
}

/// A plan the worker holds, as eviction judges it.
#[derive(Debug)]
struct Held {
    path: PathBuf,
    len: u64,
    /// Since it was last delivered or accepted; `None` when not known.
    age_ms: Option<u64>,
    in_use: bool,
}

/// Which of `held` go so that one more plan of `len` bytes fits: of those
/// that may go, the longest unused first and no more than it takes. `None`
/// when that does not make room; then none is to go.
fn to_evict(len: u64, held: &[Held], limits: PlanLimits) -> Option<Vec<&Path>> {
    let mut count = held.len();
    let mut bytes: u64 = held.iter().map(|p| p.len).sum();
    let mut may_go: Vec<&Held> = held
        .iter()
        .filter(|p| plan_is_garbage(p.in_use, p.age_ms, limits.grace_ms))
        .collect();
    may_go.sort_by(|a, b| b.age_ms.cmp(&a.age_ms).then_with(|| a.path.cmp(&b.path)));
    let mut may_go = may_go.into_iter();
    let mut going = Vec::new();
    while !room_for(len, count, bytes, limits) {
        let plan = may_go.next()?;
        count -= 1;
        bytes -= plan.len;
        going.push(plan.path.as_path());
    }
    Some(going)
}

/// Make room in `dir` for one more plan of `len` bytes. `in_use` names the
/// plans of the unfinished attempts and is asked only when something has to
/// go; when it cannot tell, nothing does.
fn make_room(
    dir: &Path,
    len: u64,
    limits: PlanLimits,
    in_use: impl FnOnce() -> Option<BTreeSet<Digest>>,
) -> std::io::Result<()> {
    let full = || {
        std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "this worker holds too many frozen plans",
        )
    };
    let held = kept_plans(dir);
    let held_bytes = held.iter().map(|(_, m)| m.len()).sum();
    if room_for(len, held.len(), held_bytes, limits) {
        return Ok(());
    }
    let in_use = in_use().ok_or_else(full)?;
    // Listed again, after that question: what was used meanwhile counts so.
    let now = SystemTime::now();
    let held: Vec<Held> = kept_plans(dir)
        .into_iter()
        .map(|(path, meta)| Held {
            len: meta.len(),
            age_ms: age_ms(&meta, now),
            in_use: digest_of_name(&path).is_some_and(|d| in_use.contains(&d)),
            path,
        })
        .collect();
    for path in to_evict(len, &held, limits).ok_or_else(full)? {
        match std::fs::remove_file(path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(())
}

/// How long ago the file was written or marked as used ([`used_now`]).
fn age_ms(meta: &std::fs::Metadata, now: SystemTime) -> Option<u64> {
    let age = now.duration_since(meta.modified().ok()?).ok()?;
    Some(u64::try_from(age.as_millis()).unwrap_or(u64::MAX))
}

/// Mark the plan at `path` as used now: its time is what both the eviction and
/// the GC go by. Best effort, and nothing when it is not there.
fn used_now(path: &Path) {
    if let Ok(file) = std::fs::OpenOptions::new().append(true).open(path) {
        let _ = file.set_modified(SystemTime::now());
    }
}

/// The plans kept in `dir` (files named `<64 hex>.json`), with their sizes.
fn kept_plans(dir: &Path) -> Vec<(PathBuf, std::fs::Metadata)> {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let path = entry.path();
            let meta = std::fs::symlink_metadata(&path).ok()?;
            (meta.is_file() && digest_of_name(&path).is_some()).then_some((path, meta))
        })
        .collect()
}

/// The digest a file of the plans directory is named after.
fn digest_of_name(path: &Path) -> Option<Digest> {
    let hex = path.file_name()?.to_str()?.strip_suffix(".json")?;
    Digest::try_from(format!("sha256:{hex}")).ok()
}

/// The directory of the plans, made if it is not there, private either way.
fn private_plans_dir(state_dir: &Path) -> std::io::Result<PathBuf> {
    let dir = plans_dir(state_dir);
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)?;
    // A directory that was there keeps the mode it had: make it private.
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    Ok(dir)
}

fn store_plan_within(
    state_dir: &Path,
    bytes: &[u8],
    limits: PlanLimits,
    in_use: impl FnOnce() -> Option<BTreeSet<Digest>>,
) -> std::io::Result<Digest> {
    if bytes.len() as u64 > limits.one {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "the frozen plan is too large",
        ));
    }
    let digest = Digest::of_bytes(bytes);
    let dir = private_plans_dir(state_dir)?;
    let target = plan_path(state_dir, &digest);
    if !target.is_file() {
        make_room(&dir, bytes.len() as u64, limits, in_use)?;
    }
    let mut tmp = crate::platform::owned_temp::file_in(&dir)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(target).map_err(|e| e.error)?;
    Ok(digest)
}

/// A worker holds at most this many plans part-way.
const MAX_PLAN_PARTS: usize = 8;

/// Where the bytes of a plan wait until the last of them arrived. Not a
/// name of a plan ([`digest_of_name`]): it is never read as one, and
/// [`sweep_plans`] removes it when the delivery was cut.
fn part_path(dir: &Path, digest: &Digest, size: u64) -> PathBuf {
    dir.join(format!("incoming-{}-{size}.part", hex_of(digest)))
}

fn parts_in(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.path().extension().is_some_and(|x| x == "part"))
        .count()
}

/// May another plan start to arrive while `parts` are part-way?
fn may_start_part(parts: usize) -> bool {
    parts < MAX_PLAN_PARTS
}

fn put_fault(e: std::io::Error) -> ApiError {
    match e.kind() {
        std::io::ErrorKind::StorageFull => ApiError::new(ErrorCode::Overloaded, e.to_string()),
        std::io::ErrorKind::InvalidInput => invalid(e.to_string()),
        _ => ApiError::new(ErrorCode::Internal, format!("frozen plan: {e}")),
    }
}

/// `blob_put` of a frozen plan: one chunk of its bytes (the caller checked
/// the chunk against the announced size and the largest plan). The bytes are
/// kept under their digest only when all of them arrived and hash to it. A
/// plan that is held already is answered as complete, and counts as
/// delivered now (the GC keeps it for the retention time from here, and
/// eviction takes others first). `in_use` names the plans of the unfinished
/// attempts ([`live_plans`]): a new plan the worker is full for evicts only
/// others.
pub fn put_plan(
    state_dir: &Path,
    r: &BlobPutRequest,
    in_use: impl FnOnce() -> Option<BTreeSet<Digest>>,
) -> Result<BlobPutResponse, ApiError> {
    use crate::worker::blob_policy::{plan_chunk, ChunkStep};
    let answer = |received, complete| BlobPutResponse {
        schema_version: SchemaVersion::CURRENT,
        digest: r.digest.clone(),
        received,
        complete,
    };
    let target = plan_path(state_dir, &r.digest);
    if target.is_file() {
        used_now(&target);
        return Ok(answer(r.total_size, true));
    }
    let dir = private_plans_dir(state_dir).map_err(put_fault)?;
    let part = part_path(&dir, &r.digest, r.total_size);
    let held = match std::fs::symlink_metadata(&part) {
        Ok(meta) if meta.is_file() => Some(meta.len()),
        Ok(_) => return Err(invalid("the staged plan is not a file")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(put_fault(e)),
    };
    let data = &r.data.0;
    let at = held.unwrap_or(0);
    let (skip, complete) = match plan_chunk(at, r.total_size, r.offset, data.len()) {
        ChunkStep::Behind => return Ok(answer(at, false)),
        ChunkStep::Overlong => {
            let _ = std::fs::remove_file(&part);
            return Err(invalid(
                "the staged bytes are not this plan's; send it again from the start",
            ));
        }
        ChunkStep::Append { skip, complete } => (skip, complete),
    };
    let mut open = std::fs::OpenOptions::new();
    open.append(true).custom_flags(libc::O_NOFOLLOW);
    if held.is_none() {
        if !may_start_part(parts_in(&dir)) {
            return Err(ApiError::new(
                ErrorCode::Overloaded,
                "too many frozen plans are part-way",
            ));
        }
        open.create_new(true).mode(0o600);
    }
    let mut file = open.open(&part).map_err(put_fault)?;
    file.write_all(&data[skip..]).map_err(put_fault)?;
    if !complete {
        return Ok(answer(at.max(r.offset + data.len() as u64), false));
    }
    file.sync_all().map_err(put_fault)?;
    drop(file);
    let bytes = std::fs::read(&part).map_err(put_fault)?;
    let _ = std::fs::remove_file(&part);
    if Digest::of_bytes(&bytes) != r.digest {
        return Err(invalid(format!(
            "the bytes of {} do not have that digest; send it again from the start",
            r.digest
        )));
    }
    store_plan_within(state_dir, &bytes, WORKER_PLANS, in_use).map_err(put_fault)?;
    Ok(answer(r.total_size, true))
}

/// May the file of a plan go? Not while an unfinished attempt names it, and
/// not before it has been there for `keep_ms`: a plan is delivered before
/// the attempt that names it is.
fn plan_is_garbage(in_use: bool, age_ms: Option<u64>, keep_ms: u64) -> bool {
    !in_use && age_ms.is_some_and(|age| age >= keep_ms)
}

/// Remove the plans no attempt in `in_use` names and that were delivered at
/// least `keep_ms` ago, and what a delivery that was cut left behind (after
/// the same time). Returns how many files went. Best effort: a file that
/// cannot be removed stays for the next pass.
pub fn sweep_plans(state_dir: &Path, in_use: &BTreeSet<Digest>, keep_ms: u64) -> usize {
    let dir = plans_dir(state_dir);
    let now = SystemTime::now();
    let mut removed = 0;
    for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let used = digest_of_name(&path).is_some_and(|d| in_use.contains(&d));
        if plan_is_garbage(used, age_ms(&meta, now), keep_ms) && std::fs::remove_file(&path).is_ok()
        {
            removed += 1;
        }
    }
    removed
}

/// The plans the unfinished attempts of `attempts` name.
pub fn plans_in_use<'a>(
    specs: impl IntoIterator<Item = &'a serde_json::Value>,
) -> BTreeSet<Digest> {
    specs
        .into_iter()
        .filter_map(|spec| {
            let task = spec.get("ci_task")?;
            serde_json::from_value::<CiTask>(task.clone()).ok()
        })
        .map(|task| task.plan_digest)
        .collect()
}

/// The plans the unfinished attempts of `store` name, of every parent of the
/// worker; `None` when they cannot be listed.
pub fn live_plans(store: &crate::storage::WorkerStore) -> Option<BTreeSet<Digest>> {
    let live = store.list_nonterminal().ok()?;
    Some(plans_in_use(live.iter().map(|a| &a.spec)))
}

/// One GC pass over the plans, with the attempts of `store` that are not
/// finished. When they cannot be listed nothing is removed.
pub fn gc_plans(state_dir: &Path, store: &crate::storage::WorkerStore, keep_ms: u64) -> usize {
    live_plans(store).map_or(0, |in_use| sweep_plans(state_dir, &in_use, keep_ms))
}

/// Is `name` the name the result of a CI task is kept under, or below it?
fn is_reserved_name(name: &str) -> bool {
    name.strip_prefix(RESULT_ARTIFACT)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// Are the inputs small enough to be accepted?
fn inputs_fit(inputs: &serde_json::Value, max: usize) -> bool {
    serde_json::to_vec(inputs).is_ok_and(|json| json.len() <= max)
}

/// What a payload with a CI task may not have, from the payload alone.
/// Checked when the attempt is accepted, and again before it is prepared.
pub fn check_payload(p: &AttemptPayload) -> Result<(), &'static str> {
    let Some(task) = &p.ci_task else {
        return Ok(());
    };
    if !p.commands.is_empty() {
        return Err("a CI task carries no commands: its steps are in the plan");
    }
    if task.task_id.is_empty() || task.task_id.len() > MAX_TASK_ID_BYTES {
        return Err("the task id of a CI task is empty or too long");
    }
    if task.task_id.chars().any(char::is_control) {
        return Err("the task id of a CI task has a control character");
    }
    if !task.inputs.is_object() {
        return Err("the inputs of a CI task are not an object");
    }
    if !inputs_fit(&task.inputs, MAX_INPUT_BYTES) {
        return Err("the inputs of the CI task are too large");
    }
    let names = p.artifacts.iter().map(|a| &a.name);
    if names
        .chain(p.outputs.iter().map(|o| &o.name))
        .any(|name| is_reserved_name(name))
    {
        return Err(
            "an artifact or output of a CI task is named like its result \
             (belt-ci-task-result.json is reserved)",
        );
    }
    if p.in_place {
        return Err("a CI task never runs in place");
    }
    if p.has_secret_bundle {
        return Err(
            "a CI task never carries secret files: its workspace is the captured source \
             alone, as a GitHub Actions job's is",
        );
    }
    if p.setup.is_some() {
        return Err(
            "a CI task with a prepared setup cannot be run yet: its workspace must be the \
             captured source alone (waiting for local-ci's workspace binding to accept \
             prepared setup output)",
        );
    }
    Ok(())
}

/// The environment every step of a CI task starts from: what a command of
/// `exec` with no variables of its own gets. Without a profile the worker
/// has no measured environment, and the steps get the `PATH` and `HOME` of
/// the agent's own, with belt's `tool_bin` first on that `PATH` (a profile
/// has it first already).
pub fn base_env(
    profile: Option<&Profile>,
    binding: Option<&ExecutionBinding>,
    tool_bin: &Path,
) -> Result<BTreeMap<String, String>, String> {
    let none = BTreeMap::new();
    match (profile, binding) {
        (Some(profile), Some(binding)) => {
            crate::workspace::embedded::activated_or_bare(profile.embedded_bin(), binding, &none)
        }
        (Some(profile), None) => profile.execution_environment(&none),
        // The agent's own PATH and HOME, with belt's tool-bin first.
        (None, _) => {
            let mut env: BTreeMap<String, String> = ["PATH", "HOME"]
                .into_iter()
                .filter_map(|key| std::env::var(key).ok().map(|v| (key.to_string(), v)))
                .collect();
            let path = crate::workspace::embedded::prepend(
                tool_bin,
                env.get("PATH").map_or("", String::as_str),
            )?;
            env.insert("PATH".into(), path);
            Ok(env)
        }
    }
}

/// The portool of the worker's tool-bin directory, for a CI task.
pub(crate) fn embedded_portool(bin: &Path) -> PathBuf {
    bin.join("portool")
}

/// The plan `digest` names, when it was delivered and is what it says:
/// its bytes hash to the digest and are a sealed plan.
fn delivered_plan(state_dir: &Path, digest: &Digest) -> Result<FrozenPlan, ApiError> {
    let plan_path = plan_path(state_dir, digest);
    let bytes = match std::fs::metadata(&plan_path) {
        Ok(meta) if meta.len() <= MAX_PLAN_BYTES => std::fs::read(&plan_path).ok(),
        Ok(_) => return Err(invalid("the frozen plan is too large")),
        Err(_) => None,
    }
    .ok_or_else(|| {
        ApiError::new(
            ErrorCode::NotFound,
            format!("the frozen plan {digest} has not been delivered to this worker"),
        )
    })?;
    if Digest::of_bytes(&bytes) != *digest {
        return Err(invalid(
            "the frozen plan this worker holds does not hash to the digest of the attempt",
        ));
    }
    let plan: FrozenPlan = serde_json::from_slice(&bytes)
        .map_err(|_| invalid("the frozen plan is not a plan this worker can read"))?;
    plan.verify()
        .map_err(|_| invalid("the frozen plan is not sealed"))?;
    Ok(plan)
}

/// What a task of the plan may not have, from the plan.
pub fn check_task(plan: &FrozenPlan, task_id: &str) -> Result<(), &'static str> {
    if crate::ci::discovery::DiscoveryStep::from_task(plan, task_id).is_some() {
        return Ok(());
    }
    if plan.task(task_id).is_none() {
        return Err("the frozen plan has no such task");
    }
    Ok(())
}

/// Whether the task an attempt runs starts service containers, as the
/// delivered plan says (false when the plan is not here or has no such
/// task). Only such an attempt leaves containers for the worker to sweep.
pub fn has_services(state_dir: &Path, task: &CiTask) -> bool {
    plan_task(state_dir, task).is_ok_and(|(_, t)| !t.services.is_empty())
}

fn origin_task(task: &CiTask) -> Result<String, ApiError> {
    task.dispatch
        .as_ref()
        .map(|value| {
            crate::ci::execute::decode_dispatch(value, &task.task_id)
                .map(|dispatch| dispatch.origin().to_string())
                .map_err(invalid)
        })
        .unwrap_or_else(|| Ok(task.task_id.clone()))
}

/// The delivered plan of `task` and the task of it whose jobs the attempt
/// runs: the task itself, the task a dispatched matrix member comes from, or
/// the task a discovery attempt lists the tests of.
pub fn plan_task(
    state_dir: &Path,
    task: &CiTask,
) -> Result<(FrozenPlan, local_ci::dag::ExecutionTask), ApiError> {
    let plan = delivered_plan(state_dir, &task.plan_digest)?;
    let id = match task.inputs.pointer("/belt_discovery/original_task") {
        Some(original) => original
            .as_str()
            .ok_or_else(|| invalid("the discovery attempt names no task"))?
            .to_string(),
        None => origin_task(task)?,
    };
    let found = plan
        .task(&id)
        .cloned()
        .ok_or_else(|| invalid("the frozen plan has no such task"))?;
    Ok((plan, found))
}

/// What is checked of a CI task when its attempt is accepted, beyond the
/// payload: the task in the plan, when the plan is here already. A plan
/// that has not been delivered is no reason to refuse here (the attempt
/// then fails when it is prepared). A plan that is here counts as used now:
/// until the attempt is stored nothing else keeps a delivery from evicting it.
pub fn check_accepted(state_dir: &Path, payload: &AttemptPayload) -> Result<(), ApiError> {
    let Some(task) = &payload.ci_task else {
        return Ok(());
    };
    used_now(&plan_path(state_dir, &task.plan_digest));
    match delivered_plan(state_dir, &task.plan_digest) {
        Ok(plan) => check_task(&plan, &origin_task(task)?).map_err(invalid),
        Err(e) if e.code == ErrorCode::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// How many commands the task starts, as far as its plan tells: the steps
/// the supervisor will run as `step-0`, `step-1`, ... 0 when the plan is
/// not here or does not tell.
pub fn planned_steps(state_dir: &Path, task: &CiTask) -> usize {
    forecast_steps(state_dir)(task)
}

/// Count the steps of tasks with a plan cache of its own that lives as long as
/// the returned closure, so a plan swept meanwhile is read again by the next
/// one. A missing plan may still arrive while the worker is answering, so only
/// successful reads are cached.
pub(crate) fn forecast_steps(state_dir: &Path) -> impl Fn(&CiTask) -> usize + '_ {
    let cache = PlanCache::new(1);
    move |task| step_keys_in(&cache, state_dir, task).len()
}

/// A verified plan with the planner built from it.
type PlanEntry = std::sync::Arc<(FrozenPlan, local_ci::demand::DemandPlanner)>;
type PlanKey = (PathBuf, Digest);

/// How many verified plans stay in memory between Forecast requests.
const PLAN_CACHE_ENTRIES: usize = 16;

/// A small bounded LRU of verified frozen plans, keyed by the state directory
/// and the plan digest. A plan is addressed by its digest and was verified
/// against it before it entered the cache, so an entry never changes. A plan
/// that is later swept from disk is still served for a forecast: the figures
/// it gives are estimates and the content cannot differ from what was
/// verified. Only a successful read is ever cached.
struct PlanCache {
    capacity: usize,
    /// Most recently used last.
    entries: std::sync::Mutex<Vec<(PlanKey, PlanEntry)>>,
}

impl PlanCache {
    const fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn touch(entries: &mut Vec<(PlanKey, PlanEntry)>, key: (&Path, &Digest)) -> Option<PlanEntry> {
        let at = entries
            .iter()
            .position(|((dir, digest), _)| dir == key.0 && digest == key.1)?;
        let hit = entries.remove(at);
        let entry = hit.1.clone();
        entries.push(hit);
        Some(entry)
    }

    /// The entry for the key, loading it with `load` when it is absent. The
    /// lock is not held while loading.
    fn get_or_load(
        &self,
        key: (&Path, &Digest),
        load: impl FnOnce() -> Option<(FrozenPlan, local_ci::demand::DemandPlanner)>,
    ) -> Option<PlanEntry> {
        {
            let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = Self::touch(&mut entries, key) {
                return Some(entry);
            }
        }
        let entry = PlanEntry::new(load()?);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        // Another request may have loaded it meanwhile; keep that one.
        if let Some(entry) = Self::touch(&mut entries, key) {
            return Some(entry);
        }
        if entries.len() >= self.capacity.max(1) {
            entries.remove(0);
        }
        entries.push(((key.0.to_path_buf(), key.1.clone()), entry.clone()));
        Some(entry)
    }
}

static FORECAST_PLANS: PlanCache = PlanCache::new(PLAN_CACHE_ENTRIES);

/// The history keys of the steps of a task, with the verified plans kept
/// between Forecast requests.
pub(crate) fn forecast_step_keys(state_dir: &Path) -> impl Fn(&CiTask) -> Vec<Option<Digest>> + '_ {
    move |task| step_keys_in(&FORECAST_PLANS, state_dir, task)
}

fn step_keys_in(cache: &PlanCache, state_dir: &Path, task: &CiTask) -> Vec<Option<Digest>> {
    {
        let Some(entry) = cache.get_or_load((state_dir, &task.plan_digest), || {
            let plan = delivered_plan(state_dir, &task.plan_digest).ok()?;
            let planner = local_ci::demand::DemandPlanner::new(&plan);
            Some((plan, planner))
        }) else {
            return Vec::new();
        };
        let (plan, planner) = &*entry;
        let demand = if let Some(step) =
            crate::ci::discovery::DiscoveryStep::from_task(plan, &task.task_id)
        {
            step.execution_plan(plan).ok().and_then(|probe| {
                local_ci::demand::DemandPlanner::new(&probe)
                    .worker_demand(step.listing_task(&probe)?)
                    .ok()
            })
        } else {
            origin_task(task)
                .ok()
                .and_then(|id| plan.task(&id))
                .and_then(|origin| planner.worker_demand(origin).ok())
        };
        demand
            .map(|demand| {
                crate::ci::timing::keys(
                    &demand,
                    &crate::ci::timing::task_scope(plan, &task.task_id),
                )
            })
            .unwrap_or_default()
    }
}

/// Check the task against the plan that was delivered and say what the
/// supervisor runs. Nothing is started here.
pub fn prepare(
    state_dir: &Path,
    attempt_dir: &Path,
    payload: &AttemptPayload,
    task: &CiTask,
    workspace: &Workspace,
    env: BTreeMap<String, String>,
) -> Result<CiTaskSpec, ApiError> {
    check_payload(payload).map_err(invalid)?;
    if workspace.kind == WorkspaceKind::InPlace {
        return Err(invalid("a CI task never runs in place"));
    }
    let plan_path = plan_path(state_dir, &task.plan_digest);
    let plan = delivered_plan(state_dir, &task.plan_digest)?;
    check_task(&plan, &origin_task(task)?).map_err(invalid)?;
    if task.verify_shard_version
        && plan
            .task(&task.task_id)
            .and_then(|t| t.shard.as_ref())
            .is_none()
    {
        return Err(invalid(
            "runner version verification requires a frozen test shard",
        ));
    }
    let inputs = serde_json::to_vec(&task.inputs)
        .ok()
        .filter(|json| json.len() <= MAX_INPUT_BYTES)
        .ok_or_else(|| invalid("the inputs of the CI task are too large"))?;
    serde_json::from_slice::<TaskInputs>(&inputs)
        .map_err(|_| invalid("the inputs of the CI task cannot be read"))?;
    let ci_source_id = ci_id_of(&payload.source_id)
        .ok_or_else(|| invalid("the source of the attempt has no captured id"))?;
    Ok(CiTaskSpec {
        verify_shard_version: task.verify_shard_version,
        artifact_workflow: task.artifact_workflow.clone(),
        forecast_profile: None,
        history_scope: Some(crate::ci::timing::task_scope(&plan, &task.task_id)),
        dispatch: task.dispatch.clone(),
        plan_path,
        plan_digest: task.plan_digest.clone(),
        task_id: task.task_id.clone(),
        inputs: task.inputs.clone(),
        ci_source_id,
        workspace: workspace.root.clone(),
        prepared: workspace.prepared.clone(),
        scratch: attempt_dir.join("ci"),
        shared_locks: Some(shared_locks_dir(state_dir)),
        env,
        portool: None,
        container_labels: BTreeMap::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_embedded_portool_is_the_link_in_the_tool_bin() {
        assert_eq!(
            embedded_portool(Path::new("/state/tool-bin/abc")),
            PathBuf::from("/state/tool-bin/abc/portool")
        );
    }

    use crate::ci::execute::tests::{fixture, task_of, Fixture, WORKFLOW};

    #[test]
    fn a_plan_is_kept_under_the_digest_of_its_bytes_and_only_once() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let digest = store_plan(dir.path(), b"{\"plan\":1}").unwrap();
        assert_eq!(digest, Digest::of_bytes(b"{\"plan\":1}"));
        let path = plan_path(dir.path(), &digest);
        assert_eq!(std::fs::read(&path).unwrap(), b"{\"plan\":1}");
        assert!(path.starts_with(plans_dir(dir.path())));
        assert!(!path.to_string_lossy().contains(':'));
        assert_eq!(store_plan(dir.path(), b"{\"plan\":1}").unwrap(), digest);
        let other = store_plan(dir.path(), b"{}").unwrap();
        assert_ne!(plan_path(dir.path(), &other), path);
        assert_eq!(std::fs::read_dir(plans_dir(dir.path())).unwrap().count(), 2);
    }

    fn chunk(bytes: &[u8], digest: &Digest, offset: usize, len: usize) -> BlobPutRequest {
        BlobPutRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: crate::ids::RequestId::generate(),
            coordinator_epoch: crate::ids::CoordinatorEpoch(1),
            source_id: crate::ids::SourceId::parse("src_01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap(),
            kind: crate::wire::SourceBlobKind::Plan,
            digest: digest.clone(),
            total_size: bytes.len() as u64,
            offset: offset as u64,
            data: crate::wire::Bytes(bytes[offset..offset + len].to_vec()),
        }
    }

    #[test]
    fn a_delivered_plan_is_kept_only_when_every_byte_arrived_and_hashes_to_its_name() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let bytes = b"{\"a\":\"frozen plan\"}";
        let digest = Digest::of_bytes(bytes);
        let first = put_plan(dir.path(), &chunk(bytes, &digest, 0, 5), nothing_in_use).unwrap();
        assert_eq!((first.received, first.complete), (5, false));
        assert!(!plan_path(dir.path(), &digest).exists());
        // A chunk ahead of what is held writes nothing and says where to
        // go on; a repeated one is harmless.
        let ahead = put_plan(dir.path(), &chunk(bytes, &digest, 9, 3), nothing_in_use).unwrap();
        assert_eq!((ahead.received, ahead.complete), (5, false));
        let again = put_plan(dir.path(), &chunk(bytes, &digest, 0, 5), nothing_in_use).unwrap();
        assert_eq!((again.received, again.complete), (5, false));
        let last = put_plan(
            dir.path(),
            &chunk(bytes, &digest, 5, bytes.len() - 5),
            nothing_in_use,
        )
        .unwrap();
        assert_eq!((last.received, last.complete), (bytes.len() as u64, true));
        assert_eq!(
            std::fs::read(plan_path(dir.path(), &digest)).unwrap(),
            bytes
        );
        assert_eq!(parts_in(&plans_dir(dir.path())), 0, "nothing stays staged");
        let mode = std::fs::metadata(plans_dir(dir.path()))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o700);

        // Held already: complete at once, whatever the chunk.
        let held = put_plan(dir.path(), &chunk(bytes, &digest, 0, 1), nothing_in_use).unwrap();
        assert_eq!((held.received, held.complete), (bytes.len() as u64, true));

        // Bytes that do not hash to the name are not kept, and nothing of
        // them stays.
        let wrong = Digest::of_bytes(b"another plan");
        let e = put_plan(
            dir.path(),
            &chunk(bytes, &wrong, 0, bytes.len()),
            nothing_in_use,
        )
        .unwrap_err();
        assert_eq!(e.code, ErrorCode::InvalidInput);
        assert!(e.message.contains("digest"), "{}", e.message);
        assert!(!plan_path(dir.path(), &wrong).exists());
        assert_eq!(parts_in(&plans_dir(dir.path())), 0);
    }

    #[test]
    fn a_plan_that_is_held_counts_as_delivered_again_when_it_is_sent_again() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let bytes = b"{}";
        let digest = store_plan(dir.path(), bytes).unwrap();
        let path = plan_path(dir.path(), &digest);
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
        std::fs::File::options()
            .append(true)
            .open(&path)
            .unwrap()
            .set_modified(old)
            .unwrap();
        // An hour old: the GC with a minute of retention would take it.
        put_plan(dir.path(), &chunk(bytes, &digest, 0, 2), nothing_in_use).unwrap();
        let none = std::collections::BTreeSet::new();
        assert_eq!(sweep_plans(dir.path(), &none, 60_000), 0);
        assert!(path.is_file());
    }

    #[test]
    fn only_a_few_plans_are_part_way_at_once_and_a_cut_delivery_goes_with_the_gc() {
        assert!(may_start_part(MAX_PLAN_PARTS - 1));
        assert!(!may_start_part(MAX_PLAN_PARTS));
        let dir = crate::test_tmp::tempdir().unwrap();
        for n in 0..MAX_PLAN_PARTS {
            let bytes = format!("plan {n}").into_bytes();
            let digest = Digest::of_bytes(&bytes);
            put_plan(dir.path(), &chunk(&bytes, &digest, 0, 1), nothing_in_use).unwrap();
        }
        let bytes = b"one more";
        let digest = Digest::of_bytes(bytes);
        let e = put_plan(dir.path(), &chunk(bytes, &digest, 0, 1), nothing_in_use).unwrap_err();
        assert_eq!(e.code, ErrorCode::Overloaded);
        // One that is part-way already goes on.
        let bytes = b"plan 0";
        let digest = Digest::of_bytes(bytes);
        let done = put_plan(dir.path(), &chunk(bytes, &digest, 1, 5), nothing_in_use).unwrap();
        assert!(done.complete);
        // What a cut delivery left goes with the GC once it is old enough
        // (here: at once), like a plan nothing names: the seven that are
        // still part-way and the plan that arrived.
        assert_eq!(parts_in(&plans_dir(dir.path())), MAX_PLAN_PARTS - 1);
        assert!(plan_path(dir.path(), &digest).is_file());
        let none = std::collections::BTreeSet::new();
        assert_eq!(
            sweep_plans(dir.path(), &none, u64::MAX),
            0,
            "nothing is old yet"
        );
        assert_eq!(sweep_plans(dir.path(), &none, 0), MAX_PLAN_PARTS);
        assert_eq!(parts_in(&plans_dir(dir.path())), 0);
        assert!(!plan_path(dir.path(), &digest).exists());
    }

    fn nothing_in_use() -> Option<BTreeSet<Digest>> {
        Some(BTreeSet::new())
    }

    /// Say the plan was last used `secs` ago.
    fn aged(state: &Path, digest: &Digest, secs: u64) {
        set_used(
            state,
            digest,
            SystemTime::now() - std::time::Duration::from_secs(secs),
        );
    }

    fn set_used(state: &Path, digest: &Digest, at: SystemTime) {
        std::fs::File::options()
            .append(true)
            .open(plan_path(state, digest))
            .unwrap()
            .set_modified(at)
            .unwrap();
    }

    /// Of `plans`, which are still held.
    fn kept(state: &Path, plans: &[&Digest]) -> Vec<bool> {
        plans
            .iter()
            .map(|d| plan_path(state, d).is_file())
            .collect()
    }

    fn at_most(count: usize, total: u64) -> PlanLimits {
        PlanLimits {
            one: 100,
            count,
            total,
            grace_ms: 60_000,
        }
    }

    #[test]
    fn a_delivery_over_the_count_evicts_the_longest_unused_plan() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let state = dir.path();
        let limits = at_most(3, 100);
        let add = |bytes: &[u8]| store_plan_within(state, bytes, limits, nothing_in_use).unwrap();
        // While there is room, the attempts are not even asked for.
        let unasked = || panic!("nothing has to go");
        let [a, b, c] = [b"a", b"b", b"c"]
            .map(|bytes| store_plan_within(state, bytes, limits, unasked).unwrap());
        // Used in another order than stored.
        aged(state, &a, 100);
        aged(state, &b, 300);
        aged(state, &c, 200);
        let d = add(b"d");
        assert_eq!(kept(state, &[&a, &b, &c, &d]), [true, false, true, true]);
        let e = add(b"e");
        assert_eq!(kept(state, &[&a, &c, &d, &e]), [true, false, true, true]);
        // A plan that is held already needs no room.
        store_plan_within(state, b"a", limits, unasked).unwrap();
        assert_eq!(kept_plans(&plans_dir(state)).len(), 3);
    }

    #[test]
    fn a_delivery_over_the_bytes_evicts_what_it_takes_and_nothing_when_that_is_not_enough() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let state = dir.path();
        let limits = at_most(8, 10);
        let add = |bytes: &[u8]| store_plan_within(state, bytes, limits, nothing_in_use);
        let a = add(b"aaaa").unwrap();
        let b = add(b"bbbb").unwrap();
        aged(state, &a, 300);
        aged(state, &b, 200);
        // Four bytes have to go: one plan, the older one.
        let c = add(b"cccccc").unwrap();
        assert_eq!(kept(state, &[&a, &b, &c]), [false, true, true]);
        aged(state, &c, 100);
        // All of them have to go.
        let d = add(b"dddddddddd").unwrap();
        assert_eq!(kept(state, &[&b, &c, &d]), [false, false, true]);

        // One that would not fit beside what may not go evicts nothing.
        let e = add(b"e").unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::StorageFull, "d is new");
        aged(state, &d, 100);
        let large = add(b"more than ten bytes").unwrap_err();
        assert_eq!(large.kind(), std::io::ErrorKind::StorageFull);
        assert_eq!(kept(state, &[&d]), [true]);
    }

    #[test]
    fn a_plan_an_unfinished_attempt_names_is_never_evicted() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let state = dir.path();
        let limits = at_most(2, 100);
        let a = store_plan_within(state, b"a", limits, nothing_in_use).unwrap();
        let b = store_plan_within(state, b"b", limits, nothing_in_use).unwrap();
        aged(state, &a, 300);
        aged(state, &b, 200);
        let both = BTreeSet::from([a.clone(), b.clone()]);
        let full = store_plan_within(state, b"c", limits, || Some(both)).unwrap_err();
        assert_eq!(full.kind(), std::io::ErrorKind::StorageFull);
        assert_eq!(put_fault(full).code, ErrorCode::Overloaded);
        // Attempts that cannot be listed: any plan may be theirs.
        let full = store_plan_within(state, b"c", limits, || None).unwrap_err();
        assert_eq!(full.kind(), std::io::ErrorKind::StorageFull);
        assert_eq!(kept(state, &[&a, &b]), [true, true]);
        assert_eq!(kept_plans(&plans_dir(state)).len(), 2);
        // The older one is in use: the other goes.
        let in_use = BTreeSet::from([a.clone()]);
        let c = store_plan_within(state, b"c", limits, || Some(in_use)).unwrap();
        assert_eq!(kept(state, &[&a, &b, &c]), [true, false, true]);
    }

    #[test]
    fn a_plan_used_within_the_grace_window_is_never_evicted() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let state = dir.path();
        let limits = at_most(2, 100);
        let add = |bytes: &[u8]| store_plan_within(state, bytes, limits, nothing_in_use);
        let a = add(b"a").unwrap();
        let b = add(b"b").unwrap();
        aged(state, &a, 30);
        // A time ahead of the clock says nothing about the age.
        set_used(
            state,
            &b,
            SystemTime::now() + std::time::Duration::from_secs(3600),
        );
        let full = add(b"c").unwrap_err();
        assert_eq!(full.kind(), std::io::ErrorKind::StorageFull);
        assert_eq!(kept(state, &[&a, &b]), [true, true]);
        aged(state, &a, 61);
        let c = add(b"c").unwrap();
        assert_eq!(kept(state, &[&a, &b, &c]), [false, true, true]);
    }

    #[test]
    fn a_plan_that_is_sent_again_is_evicted_after_the_others() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let state = dir.path();
        // (no grace: the order alone decides)
        let limits = PlanLimits {
            grace_ms: 0,
            ..at_most(2, 100)
        };
        let add = |bytes: &[u8]| store_plan_within(state, bytes, limits, nothing_in_use).unwrap();
        let a = add(b"aa");
        let b = add(b"bb");
        aged(state, &a, 300);
        aged(state, &b, 200);
        put_plan(state, &chunk(b"aa", &a, 0, 2), nothing_in_use).unwrap();
        let c = add(b"cc");
        assert_eq!(kept(state, &[&a, &b, &c]), [true, false, true]);
    }

    #[test]
    fn an_attempt_that_is_accepted_marks_its_plan_as_used() {
        let f = fixture(WORKFLOW);
        let dir = crate::test_tmp::tempdir().unwrap();
        let digest = store_plan(dir.path(), &serde_json::to_vec(&f.plan).unwrap()).unwrap();
        aged(dir.path(), &digest, 3600);
        check_accepted(dir.path(), &payload_for(&f, &digest, "build")).unwrap();
        let none = BTreeSet::new();
        assert_eq!(sweep_plans(dir.path(), &none, 60_000), 0);
    }

    #[test]
    fn a_worker_that_holds_too_many_plans_refuses_one_more_as_overloaded() {
        let full = std::io::Error::new(std::io::ErrorKind::StorageFull, "full");
        assert_eq!(put_fault(full).code, ErrorCode::Overloaded);
        let large = std::io::Error::new(std::io::ErrorKind::InvalidInput, "large");
        assert_eq!(put_fault(large).code, ErrorCode::InvalidInput);
        let other = std::io::Error::other("disk");
        assert_eq!(put_fault(other).code, ErrorCode::Internal);
    }

    #[test]
    fn the_task_an_attempt_runs_the_jobs_of_comes_from_the_delivered_plan() {
        let f = fixture(WORKFLOW);
        let dir = crate::test_tmp::tempdir().unwrap();
        let digest = store_plan(dir.path(), &serde_json::to_vec(&f.plan).unwrap()).unwrap();
        let mut task = payload_for(&f, &digest, "build").ci_task.unwrap();
        let (plan, found) = plan_task(dir.path(), &task).unwrap();
        assert_eq!(plan.digest, f.plan.digest);
        assert_eq!(found.jobs, ["build"]);
        // A discovery attempt lists the tests of another task: that task.
        let test = task_of(&f.plan, "test").to_string();
        task.task_id = "belt-discover-x".into();
        task.inputs["belt_discovery"] = serde_json::json!({ "original_task": test });
        assert_eq!(plan_task(dir.path(), &task).unwrap().1.jobs, ["test"]);
        task.inputs["belt_discovery"] = serde_json::json!({ "original_task": 1 });
        assert_eq!(
            plan_task(dir.path(), &task).unwrap_err().code,
            ErrorCode::InvalidInput
        );
        // A task the plan does not hold, and a plan that was never delivered.
        task.inputs = serde_json::to_value(TaskInputs::default()).unwrap();
        task.task_id = "no such task".into();
        let refused = plan_task(dir.path(), &task).unwrap_err();
        assert_eq!(refused.code, ErrorCode::InvalidInput);
        assert!(refused.message.contains("no such task"), "{refused:?}");
        task.plan_digest = Digest::of_bytes(b"never delivered");
        assert_eq!(
            plan_task(dir.path(), &task).unwrap_err().code,
            ErrorCode::NotFound
        );
    }

    /// The discovery attempt as the submit really stages it resolves to the
    /// task whose tests it lists, so its bundle is checked as that task's.
    #[test]
    fn a_staged_discovery_attempt_resolves_to_the_task_it_lists_the_tests_of() {
        let f = fixture(
            "on: push\njobs:\n  js:\n    runs-on: ubuntu-latest\n    steps:\n      - if: runner.os == 'Linux'\n        run: npm ci\n      - run: npx jest\n",
        );
        let dir = crate::test_tmp::tempdir().unwrap();
        let digest = store_plan(dir.path(), &serde_json::to_vec(&f.plan).unwrap()).unwrap();
        let source = Digest::of_bytes(b"source");
        let mut specs = crate::service::ci_run::task_specs(
            &f.plan,
            &digest,
            &source,
            &Default::default(),
            None,
        )
        .unwrap();
        crate::ci::discovery::stage(&f.plan, &mut specs, 2, 1, "project", &[]);
        let probes: Vec<&CiTask> = specs
            .iter()
            .filter_map(|(_, spec)| spec.ci.as_ref().map(|ci| &ci.task))
            .filter(|task| crate::wire::is_discovery_task(task))
            .collect();
        assert_eq!(probes.len(), 1);
        let expected = specs
            .iter()
            .filter_map(|(_, spec)| spec.ci.as_ref())
            .find(|ci| ci.task.task_id == probes[0].task_id)
            .unwrap();
        let keys = forecast_step_keys(dir.path())(probes[0]);
        assert_eq!(expected.skipped_on["macos"], [0]);
        assert!(!expected.skipped_on.contains_key("linux"));
        let skip = usize::from(cfg!(target_os = "macos"));
        assert_eq!(expected.history_keys.len(), 3);
        assert_eq!(keys, expected.history_keys[skip..]);
        assert!(f.plan.task(&probes[0].task_id).is_none());
        let (_, found) = plan_task(dir.path(), probes[0]).unwrap();
        assert_eq!(found.id, task_of(&f.plan, "js"));
    }

    fn payload_for(f: &Fixture, digest: &Digest, job: &str) -> AttemptPayload {
        let d = Digest::of_bytes(b"x");
        AttemptPayload {
            ci_task: Some(CiTask {
                verify_shard_version: false,
                artifact_workflow: None,
                dispatch: None,
                plan_digest: digest.clone(),
                task_id: task_of(&f.plan, job).to_string(),
                inputs: serde_json::to_value(TaskInputs::default()).unwrap(),
            }),
            toolchains: None,
            outputs: Vec::new(),
            requirements: Default::default(),
            in_place: false,
            setup: None,
            run_id: crate::ids::RunId::generate(),
            task_id: crate::ids::TaskId::generate(),
            generation: crate::ids::Generation(1),
            source_id: crate::source::classify::source_id_of_ci(&f.manifest.source_id).unwrap(),
            plan_digest: d.clone(),
            manifest_digest: d,
            permit_id: None,
            commands: vec![],
            lease_ms: 60_000,
            command_timeout_ms: None,
            deadline_ms: None,
            resource_wait_timeout_ms: None,
            has_secret_bundle: false,
            artifacts: Vec::new(),
        }
    }

    fn prepared(
        f: &Fixture,
        p: &AttemptPayload,
        kind: WorkspaceKind,
    ) -> Result<CiTaskSpec, ApiError> {
        let root = f.area.join("ws");
        let ws = Workspace {
            root: root.clone(),
            cwd: root,
            kind,
            index_reproduced: true,
            warnings: Vec::new(),
            prepared: Vec::new(),
        };
        let env = [("PATH".to_string(), "/usr/bin:/bin".to_string())].into();
        prepare(
            &f.area.join("state"),
            &f.area.join("attempt"),
            p,
            p.ci_task.as_ref().unwrap(),
            &ws,
            env,
        )
    }

    #[test]
    fn a_task_is_prepared_only_from_a_delivered_plan_that_holds_it() {
        let f = fixture(WORKFLOW);
        let state = f.area.join("state");
        let bytes = serde_json::to_vec(&f.plan).unwrap();
        let digest = Digest::of_bytes(&bytes);
        let p = payload_for(&f, &digest, "build");

        // Not delivered: the parent is told so, and nothing is made up.
        let missing = prepared(&f, &p, WorkspaceKind::Directory).unwrap_err();
        assert_eq!(missing.code, ErrorCode::NotFound);
        assert!(missing.message.contains("has not been delivered"));

        assert_eq!(store_plan(&state, &bytes).unwrap(), digest);
        let spec = prepared(&f, &p, WorkspaceKind::Directory).unwrap();
        assert_eq!(spec.plan_path, plan_path(&state, &digest));
        assert_eq!(spec.plan_digest, digest);
        assert_eq!(spec.task_id, task_of(&f.plan, "build"));
        assert_eq!(spec.ci_source_id, f.manifest.source_id);
        assert_eq!(spec.workspace, f.area.join("ws"));
        assert_eq!(spec.scratch, f.area.join("attempt").join("ci"));
        // the locks of the machine are the worker's, not the attempt's
        assert_eq!(spec.shared_locks, Some(state.join("ci-locks")));
        assert!(!state.join("ci-locks").starts_with(f.area.join("attempt")));
        assert_eq!(spec.env["PATH"], "/usr/bin:/bin");
        assert_eq!(spec.validate(), Ok(()));

        // A task the plan does not have, inputs the core cannot read.
        let mut other = p.clone();
        other.ci_task.as_mut().unwrap().task_id = "no such task".into();
        let e = prepared(&f, &other, WorkspaceKind::Directory).unwrap_err();
        assert_eq!(e.code, ErrorCode::InvalidInput);
        assert!(e.message.contains("no such task"));
        let mut other = p.clone();
        other.ci_task.as_mut().unwrap().inputs = serde_json::json!({ "needs": 3 });
        let e = prepared(&f, &other, WorkspaceKind::Directory).unwrap_err();
        assert!(e.message.contains("cannot be read"), "{}", e.message);

        // Bytes that no longer hash to their name are not a plan.
        std::fs::write(plan_path(&state, &digest), b"{}").unwrap();
        let e = prepared(&f, &p, WorkspaceKind::Directory).unwrap_err();
        assert_eq!(e.code, ErrorCode::InvalidInput);
        assert!(e.message.contains("does not hash"));
    }

    #[test]
    fn what_would_change_the_workspace_before_the_task_is_refused() {
        let f = fixture(WORKFLOW);
        let bytes = serde_json::to_vec(&f.plan).unwrap();
        let digest = store_plan(&f.area.join("state"), &bytes).unwrap();
        let base = payload_for(&f, &digest, "build");
        assert_eq!(check_payload(&base), Ok(()));
        let e = prepared(&f, &base, WorkspaceKind::InPlace).unwrap_err();
        assert!(e.message.contains("in place"));

        let refused = |change: fn(&mut AttemptPayload), word: &str| {
            let mut p = base.clone();
            change(&mut p);
            let why = check_payload(&p).unwrap_err();
            assert!(why.contains(word), "{why}");
            assert_eq!(
                prepared(&f, &p, WorkspaceKind::Directory).unwrap_err().code,
                ErrorCode::InvalidInput
            );
        };
        refused(|p| p.has_secret_bundle = true, "secret files");
        refused(|p| p.has_secret_bundle = true, "never carries secret files");
        refused(|p| p.in_place = true, "in place");
        refused(
            |p| {
                p.setup = Some(crate::wire::SetupSpec {
                    steps: vec![],
                    toolchain: vec![],
                    scope: crate::wire::ReuseScope::Run,
                    freshness_secs: None,
                    secrets: vec![],
                    no_cache: false,
                    step_timeout_ms: None,
                })
            },
            "waiting for local-ci's workspace binding to accept prepared setup",
        );
        refused(|p| p.ci_task.as_mut().unwrap().task_id.clear(), "task id");
        refused(
            |p| p.ci_task.as_mut().unwrap().task_id = "a\nb".into(),
            "control character",
        );
        refused(
            |p| p.ci_task.as_mut().unwrap().task_id = "x".repeat(MAX_TASK_ID_BYTES + 1),
            "too long",
        );
        refused(
            |p| p.ci_task.as_mut().unwrap().inputs = serde_json::json!("x"),
            "not an object",
        );
        refused(
            |p| {
                p.commands = vec![crate::wire::CommandSpec {
                    node_id: crate::ids::NodeId::parse("main").unwrap(),
                    argv: vec!["true".into()],
                    cwd: String::new(),
                    env: BTreeMap::new(),
                    depends_on: vec![],
                    timeout_ms: None,
                    setup_step: None,
                }]
            },
            "no commands",
        );
        // A payload without a CI task is not this module's to judge.
        let mut plain = base.clone();
        plain.ci_task = None;
        plain.has_secret_bundle = true;
        assert_eq!(check_payload(&plain), Ok(()));
        // The longest task id still passes.
        let mut long = base.clone();
        long.ci_task.as_mut().unwrap().task_id = "x".repeat(MAX_TASK_ID_BYTES);
        assert_eq!(check_payload(&long), Ok(()));
    }

    #[test]
    fn a_plan_over_the_limit_is_not_kept() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let limits = PlanLimits {
            one: 5,
            count: 8,
            total: 64,
            grace_ms: 0,
        };
        assert!(store_plan_within(dir.path(), b"12345", limits, || None).is_ok());
        let refused = store_plan_within(dir.path(), b"123456", limits, || None).unwrap_err();
        assert_eq!(refused.kind(), std::io::ErrorKind::InvalidInput);
        assert_eq!(std::fs::read_dir(plans_dir(dir.path())).unwrap().count(), 1);
    }

    const WITH_SERVICE: &str = "on: push\njobs:\n  db:\n    runs-on: ubuntu-latest\n    services:\n      postgres:\n        image: postgres:16\n    steps:\n      - run: echo hi\n";

    #[test]
    fn a_task_with_service_containers_is_accepted_and_prepared() {
        let f = fixture(WITH_SERVICE);
        let state = f.area.join("state");
        let task = task_of(&f.plan, "db").to_string();
        assert_eq!(check_task(&f.plan, &task), Ok(()));
        assert_eq!(
            check_task(&f.plan, "no such task"),
            Err("the frozen plan has no such task")
        );

        let digest = Digest::of_bytes(&serde_json::to_vec(&f.plan).unwrap());
        let p = payload_for(&f, &digest, "db");
        // Not delivered yet: nothing to judge the task by.
        assert!(check_accepted(&state, &p).is_ok());
        assert!(!has_services(&state, p.ci_task.as_ref().unwrap()));
        store_plan(&state, &serde_json::to_vec(&f.plan).unwrap()).unwrap();
        assert!(check_accepted(&state, &p).is_ok());
        assert!(has_services(&state, p.ci_task.as_ref().unwrap()));
        assert!(prepared(&f, &p, WorkspaceKind::Directory).is_ok());
        // A payload without a CI task is never read against a plan.
        let mut plain = p.clone();
        plain.ci_task = None;
        assert!(check_accepted(&state, &plain).is_ok());
        // A plan that is here and is not what its name says is refused at
        // once, not only when the attempt is prepared.
        std::fs::write(plan_path(&state, &digest), b"{}").unwrap();
        let refused = check_accepted(&state, &p).unwrap_err();
        assert_eq!(refused.code, ErrorCode::InvalidInput);
        assert!(refused.message.contains("does not hash"));
    }

    #[test]
    fn a_task_without_services_is_accepted_and_its_steps_are_counted_from_the_plan() {
        let f = fixture(WORKFLOW);
        let state = f.area.join("state");
        let bytes = serde_json::to_vec(&f.plan).unwrap();
        let digest = Digest::of_bytes(&bytes);
        let p = payload_for(&f, &digest, "build");
        let task = p.ci_task.clone().unwrap();
        let steps = forecast_steps(&state);
        assert_eq!(steps(&task), 0, "the plan is not here");
        store_plan(&state, &bytes).unwrap();
        assert!(check_accepted(&state, &p).is_ok());
        assert_eq!(check_task(&f.plan, &task.task_id), Ok(()));
        assert!(!has_services(&state, &task));
        // One `run:` step: the supervisor runs it as `step-0`.
        assert_eq!(steps(&task), 1);
        std::fs::remove_file(plan_path(&state, &digest)).unwrap();
        assert_eq!(steps(&task), 1);
        assert_eq!(
            planned_steps(&state, &task),
            0,
            "a new forecast reads again"
        );
        let mut unknown = task.clone();
        unknown.task_id = "no such task".into();
        assert_eq!(steps(&unknown), 0);

        let two = fixture(
            "on: push\njobs:\n  job:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo one\n      - run: echo two\n",
        );
        let bytes = serde_json::to_vec(&two.plan).unwrap();
        let digest = store_plan(&state, &bytes).unwrap();
        let task = payload_for(&two, &digest, "job").ci_task.unwrap();
        assert_eq!(steps(&task), 2);
    }

    #[test]
    fn the_plan_cache_loads_a_plan_once_and_keeps_to_its_bound() {
        let f = fixture(WORKFLOW);
        let load = |reads: &std::cell::Cell<usize>| {
            reads.set(reads.get() + 1);
            Some((
                f.plan.clone(),
                local_ci::demand::DemandPlanner::new(&f.plan),
            ))
        };
        let cache = PlanCache::new(2);
        let reads = std::cell::Cell::new(0);
        let dir = Path::new("state");
        let [a, b, c] = [b"a", b"b", b"c"].map(|x| Digest::of_bytes(x));
        assert!(cache.get_or_load((dir, &a), || load(&reads)).is_some());
        assert!(cache.get_or_load((dir, &a), || load(&reads)).is_some());
        assert_eq!(reads.get(), 1, "the second request reads nothing");
        assert!(cache.get_or_load((dir, &b), || load(&reads)).is_some());
        assert_eq!(reads.get(), 2, "another digest is its own entry");
        assert!(cache
            .get_or_load((Path::new("other"), &a), || load(&reads))
            .is_some());
        assert_eq!(reads.get(), 3, "another state directory is its own entry");
        // The bound is 2: `a` of `state` was used least recently and went.
        assert_eq!(cache.entries.lock().unwrap().len(), 2);
        assert!(cache.get_or_load((dir, &b), || load(&reads)).is_some());
        assert_eq!(reads.get(), 3, "b stayed");
        assert!(cache.get_or_load((dir, &a), || load(&reads)).is_some());
        assert_eq!(reads.get(), 4, "a was evicted and is read again");
        // Using b before c keeps b and drops the other directory's a.
        assert!(cache.get_or_load((dir, &c), || load(&reads)).is_some());
        assert_eq!(cache.entries.lock().unwrap().len(), 2);
        // A failed read is not remembered.
        let missing = Digest::of_bytes(b"missing");
        assert!(cache.get_or_load((dir, &missing), || None).is_none());
        assert!(cache.get_or_load((dir, &missing), || None).is_none());
        assert_eq!(cache.entries.lock().unwrap().len(), 2);
    }

    #[test]
    fn forecast_step_keys_keep_a_verified_plan_between_requests() {
        let f = fixture(WORKFLOW);
        let state = f.area.join("state");
        let bytes = serde_json::to_vec(&f.plan).unwrap();
        let digest = Digest::of_bytes(&bytes);
        let task = payload_for(&f, &digest, "build").ci_task.unwrap();
        assert!(forecast_step_keys(&state)(&task).is_empty());
        store_plan(&state, &bytes).unwrap();
        let first = forecast_step_keys(&state)(&task);
        assert!(!first.is_empty());
        // A later request does not read the file: it is served although swept.
        std::fs::remove_file(plan_path(&state, &digest)).unwrap();
        assert_eq!(forecast_step_keys(&state)(&task), first);
    }

    #[test]
    fn the_name_of_the_result_is_reserved_in_a_ci_payload_only() {
        assert!(is_reserved_name("belt-ci-task-result.json"));
        assert!(is_reserved_name("belt-ci-task-result.json/part"));
        assert!(!is_reserved_name("belt-ci-task-result.json.bak"));
        assert!(!is_reserved_name("belt-ci-task-result"));
        assert!(!is_reserved_name("dir/belt-ci-task-result.json"));
        assert!(!is_reserved_name(""));
        assert_eq!(RESULT_ARTIFACT, "belt-ci-task-result.json");

        let f = fixture(WORKFLOW);
        let digest = Digest::of_bytes(b"plan");
        let base = payload_for(&f, &digest, "build");
        let artifact = |name: &str| crate::wire::ArtifactDecl {
            name: name.into(),
            path: "out.txt".into(),
            if_missing: crate::wire::MissingPolicy::Optional,
        };
        let output = |name: &str| crate::wire::OutputDecl {
            name: name.into(),
            paths: vec!["out".into()],
            if_missing: crate::wire::MissingPolicy::Optional,
            when: crate::wire::OutputWhen::Always,
        };
        let mut p = base.clone();
        p.artifacts = vec![artifact("report"), artifact("belt-ci-task-result.json.bak")];
        p.outputs = vec![output("dist")];
        assert_eq!(check_payload(&p), Ok(()));
        for change in [
            (|p: &mut AttemptPayload, a: crate::wire::ArtifactDecl, _| p.artifacts.push(a))
                as fn(&mut AttemptPayload, crate::wire::ArtifactDecl, crate::wire::OutputDecl),
            |p, _, o| p.outputs.push(o),
        ] {
            for name in ["belt-ci-task-result.json", "belt-ci-task-result.json/x"] {
                let mut clash = p.clone();
                change(&mut clash, artifact(name), output(name));
                let why = check_payload(&clash).unwrap_err();
                assert!(why.contains("reserved"), "{why}");
                // Not this module's rule for an attempt of commands.
                clash.ci_task = None;
                assert_eq!(check_payload(&clash), Ok(()));
            }
        }
    }

    #[test]
    fn inputs_over_the_limit_are_refused_when_the_attempt_is_accepted() {
        let small = serde_json::json!({ "needs": {} });
        let len = serde_json::to_vec(&small).unwrap().len();
        assert!(inputs_fit(&small, len));
        assert!(!inputs_fit(&small, len - 1));

        let f = fixture(WORKFLOW);
        let mut p = payload_for(&f, &Digest::of_bytes(b"plan"), "build");
        assert_eq!(check_payload(&p), Ok(()));
        p.ci_task.as_mut().unwrap().inputs =
            serde_json::json!({ "pad": "x".repeat(MAX_INPUT_BYTES) });
        assert_eq!(
            check_payload(&p),
            Err("the inputs of the CI task are too large")
        );
    }

    #[test]
    fn the_plans_a_worker_keeps_are_bounded_in_number_and_in_bytes() {
        let limits = PlanLimits {
            one: 100,
            count: 2,
            total: 10,
            grace_ms: EVICT_GRACE_MS,
        };
        assert!(room_for(10, 0, 0, limits));
        assert!(room_for(4, 1, 6, limits));
        assert!(!room_for(5, 1, 6, limits), "over the total");
        assert!(!room_for(1, 2, 0, limits), "already as many as allowed");
        assert!(!room_for(u64::MAX, 0, 1, limits), "no overflow");

        let dir = crate::test_tmp::tempdir().unwrap();
        let first = store_plan_within(dir.path(), b"aaaa", limits, || None).unwrap();
        // Over the total with what is held.
        let full = store_plan_within(dir.path(), b"bbbbbbb", limits, || None).unwrap_err();
        assert_eq!(full.kind(), std::io::ErrorKind::StorageFull);
        store_plan_within(dir.path(), b"cccc", limits, || None).unwrap();
        // As many as allowed.
        let full = store_plan_within(dir.path(), b"d", limits, || None).unwrap_err();
        assert_eq!(full.kind(), std::io::ErrorKind::StorageFull);
        // A plan that is held already is no new plan.
        assert_eq!(
            store_plan_within(dir.path(), b"aaaa", limits, || None).unwrap(),
            first
        );
        assert_eq!(kept_plans(&plans_dir(dir.path())).len(), 2);
        assert_eq!(
            std::fs::read_dir(plans_dir(dir.path())).unwrap().count(),
            2,
            "a refused plan leaves nothing"
        );
        assert_eq!((MAX_PLANS, MAX_PLANS_BYTES), (256, 1 << 30));
    }

    #[test]
    fn a_plans_directory_that_was_there_is_made_private() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let plans = plans_dir(dir.path());
        std::fs::create_dir(&plans).unwrap();
        std::fs::set_permissions(&plans, std::fs::Permissions::from_mode(0o755)).unwrap();
        store_plan(dir.path(), b"{}").unwrap();
        let mode = std::fs::metadata(&plans).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
    }

    #[test]
    fn a_plan_goes_only_when_no_unfinished_attempt_names_it_and_it_has_been_kept_long_enough() {
        assert!(plan_is_garbage(false, Some(10), 10));
        assert!(plan_is_garbage(false, Some(11), 10));
        assert!(!plan_is_garbage(false, Some(9), 10), "delivered just now");
        assert!(!plan_is_garbage(true, Some(1_000), 10), "in use");
        assert!(
            !plan_is_garbage(false, None, 0),
            "an age that cannot be told"
        );

        let dir = crate::test_tmp::tempdir().unwrap();
        let used = store_plan(dir.path(), b"{\"used\":1}").unwrap();
        let idle = store_plan(dir.path(), b"{\"idle\":1}").unwrap();
        let plans = plans_dir(dir.path());
        // What a delivery that was cut leaves, and a directory nobody made.
        std::fs::write(plans.join(".tmpAbCd"), b"half").unwrap();
        std::fs::create_dir(plans.join("sub")).unwrap();
        let in_use = [used.clone()].into();
        // Within the time a delivered plan is kept: nothing goes.
        assert_eq!(sweep_plans(dir.path(), &in_use, u64::MAX), 0);
        assert!(plan_path(dir.path(), &idle).exists());
        // After it: the plan nobody names and the leftover go.
        assert_eq!(sweep_plans(dir.path(), &in_use, 0), 2);
        assert!(plan_path(dir.path(), &used).exists());
        assert!(!plan_path(dir.path(), &idle).exists());
        assert!(!plans.join(".tmpAbCd").exists());
        assert!(plans.join("sub").is_dir(), "only files are removed");
        // Without the directory there is nothing to do.
        let none = crate::test_tmp::tempdir().unwrap();
        assert_eq!(sweep_plans(none.path(), &in_use, 0), 0);
    }

    #[test]
    fn the_plans_in_use_are_those_the_unfinished_attempts_name() {
        let a = Digest::of_bytes(b"a");
        let b = Digest::of_bytes(b"b");
        let ci = |d: &Digest| serde_json::json!({ "ci_task": { "plan_digest": d, "task_id": "t", "inputs": {} } });
        let specs = [
            ci(&a),
            serde_json::json!({ "commands": [] }),
            serde_json::json!({ "ci_task": "not a task" }),
            ci(&b),
            ci(&a),
        ];
        assert_eq!(plans_in_use(&specs), [a.clone(), b].into());

        // Through the store: the plan of an attempt that has not ended stays.
        let dir = crate::test_tmp::tempdir().unwrap();
        let worker = crate::ids::WorkerId::parse("w-gc").unwrap();
        let store = crate::storage::WorkerStore::open(dir.path(), &worker).unwrap();
        let named = store_plan(dir.path(), b"{\"named\":1}").unwrap();
        let other = store_plan(dir.path(), b"{\"other\":1}").unwrap();
        store
            .submit(
                crate::storage::NewAcceptance {
                    lease: None,
                    attempt_id: crate::ids::AttemptId::generate(),
                    run_id: crate::ids::RunId::generate(),
                    task_id: crate::ids::TaskId::generate(),
                    generation: crate::ids::Generation(1),
                    payload_hash: crate::ids::PayloadHash::parse(&format!(
                        "sha256:{}",
                        "a".repeat(64)
                    ))
                    .unwrap(),
                    coordinator_epoch: crate::ids::CoordinatorEpoch(1),
                    spec: ci(&named),
                },
                1,
            )
            .unwrap();
        assert_eq!(gc_plans(dir.path(), &store, 0), 1);
        assert!(plan_path(dir.path(), &named).exists());
        assert!(!plan_path(dir.path(), &other).exists());
    }

    #[test]
    fn with_a_profile_the_steps_get_its_environment_and_with_a_binding_the_activated_one() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let home = dir.path().to_str().unwrap().to_string();
        let measured: BTreeMap<String, String> = [
            ("PATH".to_string(), home.clone()),
            ("HOME".to_string(), home.clone()),
        ]
        .into();
        let profile = Profile::load(dir.path(), &measured).unwrap();
        let env = base_env(Some(&profile), None, Path::new("/state/tool-bin/abc")).unwrap();
        assert_eq!(
            env,
            profile.execution_environment(&BTreeMap::new()).unwrap()
        );
        assert_eq!(env.get("PATH"), Some(&home), "not the PATH of the agent");

        let d = Digest::of_bytes(b"x");
        let activated: BTreeMap<String, String> =
            [("PATH".to_string(), "/activated/bin".to_string())].into();
        let binding = ExecutionBinding {
            activation: crate::toolchain::adapters::ActivationReceipt {
                base_profile: d.clone(),
                frozen: d.clone(),
                setup_policy: d.clone(),
                installation: d.clone(),
                environment: activated.clone(),
                shell: crate::toolchain::adapters::FileIdentity {
                    path: "/bin/sh".into(),
                    digest: d.clone(),
                    size: 1,
                    executable: true,
                },
                binding_digest: d.clone(),
                execution_fingerprint: d,
                tools: Default::default(),
            },
        };
        // The activation wins over the profile it was made from.
        assert_eq!(
            base_env(
                Some(&profile),
                Some(&binding),
                Path::new("/state/tool-bin/abc")
            )
            .unwrap(),
            activated
        );
        // Without a profile a binding is not looked at.
        let plain = base_env(None, Some(&binding), Path::new("/state/tool-bin/abc")).unwrap();
        assert_ne!(
            plain.get("PATH").map(String::as_str),
            Some("/activated/bin")
        );
    }

    #[test]
    fn without_a_profile_the_steps_get_only_path_and_home() {
        let bin = Path::new("/state/tool-bin/abc");
        let env = base_env(None, None, bin).unwrap();
        assert!(env.keys().all(|k| k == "PATH" || k == "HOME"));
        // the agent's PATH, after belt's tool-bin: a tool a step names by
        // name is belt's, not a copy installed on the agent's PATH
        let agent = std::env::var("PATH").unwrap_or_default();
        assert_eq!(
            env.get("PATH").cloned(),
            Some(crate::workspace::embedded::prepend(bin, &agent).unwrap())
        );
        assert!(env["PATH"].starts_with("/state/tool-bin/abc"));
    }

    #[test]
    fn the_steps_of_a_ci_task_find_the_embedded_tools_first_bound_or_not() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let home = dir.path().to_str().unwrap().to_string();
        let measured: BTreeMap<String, String> = [
            ("PATH".to_string(), home.clone()),
            ("HOME".to_string(), home.clone()),
        ]
        .into();
        let bin = dir.path().join("tool-bin/x");
        let profile = Profile::load(dir.path(), &measured)
            .unwrap()
            .with_embedded_bin(bin.clone())
            .unwrap();
        let first =
            |env: &BTreeMap<String, String>| std::env::split_paths(&env["PATH"]).next().unwrap();
        assert_eq!(
            first(&base_env(Some(&profile), None, Path::new("/state/tool-bin/abc")).unwrap()),
            bin
        );
        let d = Digest::of_bytes(b"x");
        let activated: BTreeMap<String, String> =
            [("PATH".to_string(), "/activated/bin".to_string())].into();
        let binding = ExecutionBinding {
            activation: crate::toolchain::adapters::ActivationReceipt {
                base_profile: d.clone(),
                frozen: d.clone(),
                setup_policy: d.clone(),
                installation: d.clone(),
                environment: activated,
                shell: crate::toolchain::adapters::FileIdentity {
                    path: "/bin/sh".into(),
                    digest: d.clone(),
                    size: 1,
                    executable: true,
                },
                binding_digest: d.clone(),
                execution_fingerprint: d,
                tools: Default::default(),
            },
        };
        let env = base_env(
            Some(&profile),
            Some(&binding),
            Path::new("/state/tool-bin/abc"),
        )
        .unwrap();
        assert_eq!(first(&env), bin);
        assert!(env["PATH"].ends_with(":/activated/bin"));
        // a binding without a PATH used to work: the tool directory alone
        let mut bare = binding.clone();
        bare.activation.environment.clear();
        assert_eq!(
            base_env(
                Some(&profile),
                Some(&bare),
                Path::new("/state/tool-bin/abc")
            )
            .unwrap()["PATH"],
            bin.to_str().unwrap()
        );
        bare.activation
            .environment
            .insert("PATH".into(), String::new());
        assert_eq!(
            base_env(
                Some(&profile),
                Some(&bare),
                Path::new("/state/tool-bin/abc")
            )
            .unwrap()["PATH"],
            bin.to_str().unwrap()
        );
    }
}
