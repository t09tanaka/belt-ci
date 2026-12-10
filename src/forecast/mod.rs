//! The worker's `forecast` operation (spec chapters 9 and 11): when would a
//! workload start and finish here, if it were queued now?
//!
//! The simulation is task-traffic-controller's. This module lays the overlay
//! on top of the ledger (what the worker accepted but has not registered,
//! what the coordinator is still sending), labels every estimate, and answers
//! in the wire types. It is read-only: it reads the worker's accepted
//! attempts, the ledger without its lock and the sidecars, and writes
//! nothing, so asking a hundred times adds no queue entry, lease or job.
//!
//! - [`plan`]: the decisions, free of I/O (coverage and mutation gates)
//! - this file: the gathering, in the order that cannot lose a demand

pub mod plan;
pub const COMMAND_FEATURE: &str = "forecast_command_v1";

use crate::error::{ApiError, ErrorCode};
use crate::ids::CoordinatorEpoch;
use crate::storage::AcceptedAttempt;
use crate::wire::{AttemptPayload, ForecastRequest, ForecastResponse};
use plan::{AcceptedNode, Defaults, Ident, Wiring};
use std::path::Path;
use task_traffic_controller::config::Config;
use task_traffic_controller::context::Context;
use task_traffic_controller::forecast as ttc;
use task_traffic_controller::inspect::{inspect_with, Inspection};
use task_traffic_controller::managed::{self, Loaded};
use task_traffic_controller::paths::Paths;

fn internal(what: &str, e: impl std::fmt::Display) -> ApiError {
    ApiError::new(ErrorCode::Internal, format!("{what}: {e}"))
}

/// Simulate the request on a given snapshot. No I/O besides the clock.
///
/// Returns the simulation's report of what became of each overlay demand
/// (applied, replaced by the ledger, removed as finished, dropped as a
/// duplicate) next to the answer.
pub fn compute(
    ctx: &Context,
    insp: &Inspection,
    default_weight: u32,
    ident: &Ident,
    req: &ForecastRequest,
    accepted: &[AcceptedNode],
) -> Result<(ForecastResponse, ttc::OverlayReport), ApiError> {
    compute_target(ctx, insp, default_weight, ident, req, accepted, None)
}

fn compute_target(
    ctx: &Context,
    insp: &Inspection,
    default_weight: u32,
    ident: &Ident,
    req: &ForecastRequest,
    accepted: &[AcceptedNode],
    target: Option<task_traffic_controller::forecast::WorkloadPlan>,
) -> Result<(ForecastResponse, ttc::OverlayReport), ApiError> {
    plan::check_request(req).map_err(plan::RequestError::into_api)?;
    let defaults = Defaults {
        weight: default_weight,
    };
    let (numeric_target, mut notes) = plan::target_plan(&req.workload, defaults);
    let target = target.unwrap_or(numeric_target);
    if accepted
        .iter()
        .any(|a| !a.terminal && plan::is_install_node(&a.node_id))
    {
        // Not `soft` either: an install's time is not measured, and one that
        // is already running is counted twice (later, never earlier).
        notes.note(
            "toolchain installs an accepted attempt waits for count as demand ahead; their time is not measured"
                .into(),
        );
    }
    let overlay = plan::merge_overlay(&req.workload, &req.pending, accepted, defaults);
    let fc = ttc::forecast(ctx, insp, &target, &overlay).map_err(|e| match e {
        task_traffic_controller::error::Error::Plan(m) => ApiError::new(ErrorCode::InvalidInput, m),
        other => internal("forecast", other),
    })?;
    let answer = plan::to_wire(
        &fc,
        &Wiring {
            ident,
            plan: &target,
            target_digest: &req.workload.plan_digest,
            insp,
            overlay: &overlay,
            notes: &notes,
        },
    )
    .map_err(|e| internal("forecast answer", e.0))?;
    Ok((answer, fc.overlay))
}

/// How many commands an accepted CI task starts, as far as the frozen plan
/// the worker holds tells (0 when it does not).
pub type CiSteps<'a> = &'a dyn Fn(&crate::wire::CiTask) -> usize;

/// How many toolchain installs an accepted attempt still waits for (0 when it
/// needs none or the worker cannot tell).
pub type ToolInstalls<'a> = &'a dyn Fn(&AttemptPayload) -> usize;

/// Snapshot of accepted work, including installation demand from the worker registry.
pub(crate) struct AcceptedWork<'a> {
    pub attempts: &'a [AcceptedAttempt],
    pub installs: ToolInstalls<'a>,
}

impl<'a> AcceptedWork<'a> {
    fn without_registry(attempts: &'a [AcceptedAttempt]) -> Self {
        Self {
            attempts,
            installs: &|_| 0,
        }
    }
}

#[cfg(test)]
use crate::worker::ci_task::forecast_steps as ci_steps_in;

/// The nodes of the attempts the worker has not finished. An attempt whose
/// record cannot be read is an error: leaving its demand out would show a
/// busy worker as free.
fn accepted_of(
    attempts: &[AcceptedAttempt],
    ci_steps: CiSteps<'_>,
    installs: ToolInstalls<'_>,
) -> Result<Vec<AcceptedNode>, ApiError> {
    let mut out = Vec::new();
    for rec in attempts {
        let payload: AttemptPayload = serde_json::from_value(rec.spec.clone())
            .map_err(|e| internal(&format!("attempt {} payload", rec.attempt_id), e))?;
        let steps = payload.ci_task.as_ref().map_or(0, ci_steps);
        out.extend(accepted_attempt_nodes(rec, &payload, steps, installs)?);
    }
    Ok(out)
}

fn accepted_attempt_nodes(
    rec: &AcceptedAttempt,
    payload: &AttemptPayload,
    steps: usize,
    installs: ToolInstalls<'_>,
) -> Result<Vec<AcceptedNode>, ApiError> {
    let mut out = plan::accepted_nodes(&rec.attempt_id, payload, steps)
        .map_err(|e| internal(&format!("attempt {}", rec.attempt_id), e))?;
    // Ready is persisted after toolchain preparation. Re-detecting
    // installations for running commands hashes their binaries again.
    use crate::state::AttemptState::{Accepted, Preparing};
    if matches!(rec.state, Accepted | Preparing) {
        out.extend(plan::install_nodes(
            &rec.attempt_id,
            &payload.plan_digest,
            installs(payload),
        ));
    }
    Ok(out)
}

/// The three reads, in the one order that cannot lose a demand: the accepted
/// attempts, then the ledger snapshot, then the sidecar of each accepted
/// node. They are arguments so a test can record the order they are called
/// in; swapping any two reintroduces a window in which a node is in neither
/// the ledger nor the overlay, or counted from a finished attempt.
fn gather(
    accepted: impl FnOnce() -> Result<Vec<AcceptedNode>, ApiError>,
    ledger: impl FnOnce() -> Result<Inspection, ApiError>,
    mut sidecar: impl FnMut(&mut AcceptedNode),
) -> Result<(Vec<AcceptedNode>, Inspection), ApiError> {
    let mut nodes = accepted()?;
    let insp = ledger()?;
    nodes.iter_mut().for_each(&mut sidecar);
    Ok((nodes, insp))
}

/// Answer one `forecast` request from the worker's state.
///
/// Reading order: the accepted attempts first, then the ledger snapshot,
/// then which accepted nodes have finished. A node registered between the
/// first two reads is in the ledger (replaces its overlay demand); a node
/// that finished between the last two is dropped (no phantom demand). No
/// order of reads leaves a node in neither, and a node is counted once.
///
/// `attempts` are the attempts that are not terminal, `max_epoch` the highest
/// coordinator epoch the worker has seen (a request below it is stale).
pub fn answer_with(
    ctx: &Context,
    cfg: &Config,
    ident: &Ident,
    attempts: &[AcceptedAttempt],
    max_epoch: CoordinatorEpoch,
    req: &ForecastRequest,
) -> Result<ForecastResponse, ApiError> {
    // Without the worker's plans an accepted CI task has no known step.
    answer_with_ci(ctx, cfg, ident, attempts, max_epoch, req, &|_| 0)
}

/// [`answer_with`]; `ci_steps` says how many commands an accepted CI task
/// starts, so that its steps are demand before they are registered.
pub fn answer_with_ci(
    ctx: &Context,
    cfg: &Config,
    ident: &Ident,
    attempts: &[AcceptedAttempt],
    max_epoch: CoordinatorEpoch,
    req: &ForecastRequest,
    ci_steps: CiSteps<'_>,
) -> Result<ForecastResponse, ApiError> {
    answer_with_work(
        ctx,
        cfg,
        ident,
        AcceptedWork::without_registry(attempts),
        max_epoch,
        req,
        ci_steps,
    )
}

pub(crate) fn answer_with_work(
    ctx: &Context,
    cfg: &Config,
    ident: &Ident,
    work: AcceptedWork<'_>,
    max_epoch: CoordinatorEpoch,
    req: &ForecastRequest,
    ci_steps: CiSteps<'_>,
) -> Result<ForecastResponse, ApiError> {
    if req.coordinator_epoch < max_epoch {
        return Err(ApiError::new(
            ErrorCode::StaleEpoch,
            format!(
                "coordinator epoch {} is behind the worker's {}",
                req.coordinator_epoch, max_epoch
            ),
        ));
    }
    // Refuse an oversized request before any file is read.
    plan::check_request(req).map_err(plan::RequestError::into_api)?;
    let accepted = accepted_of(work.attempts, ci_steps, work.installs)?;
    answer_with_nodes(ctx, cfg, ident, req, accepted, None)
}

fn answer_with_nodes(
    ctx: &Context,
    cfg: &Config,
    ident: &Ident,
    req: &ForecastRequest,
    nodes: Vec<AcceptedNode>,
    target: Option<task_traffic_controller::forecast::WorkloadPlan>,
) -> Result<ForecastResponse, ApiError> {
    let (accepted, insp) = gather(
        || Ok(nodes),
        || inspect_with(ctx, cfg).map_err(|e| internal("inspect", e)),
        |node| {
            // A sidecar that cannot be read keeps the demand.
            if let Loaded::Ok(sc) = managed::load_sidecar(ctx, &node.command_id) {
                node.terminal = sc.terminal.is_some();
            }
        },
    )?;
    compute_target(
        ctx,
        &insp,
        cfg.default_weight,
        ident,
        req,
        &accepted,
        target,
    )
    .map(|(a, _)| a)
}

/// [`answer_with`] on the task-traffic-controller state the worker's
/// supervisors use.
pub fn answer(
    traffic_state_dir: &Path,
    traffic_config: Option<&Path>,
    worker_state: &Path,
    ident: &Ident,
    attempts: &[AcceptedAttempt],
    max_epoch: CoordinatorEpoch,
    req: &ForecastRequest,
) -> Result<ForecastResponse, ApiError> {
    answer_worker(
        traffic_state_dir,
        traffic_config,
        worker_state,
        None,
        ident,
        AcceptedWork::without_registry(attempts),
        max_epoch,
        req,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn answer_worker(
    traffic_state_dir: &Path,
    traffic_config: Option<&Path>,
    worker_state: &Path,
    profile: Option<&crate::ids::Digest>,
    ident: &Ident,
    work: AcceptedWork<'_>,
    max_epoch: CoordinatorEpoch,
    req: &ForecastRequest,
) -> Result<ForecastResponse, ApiError> {
    let config_path = traffic_config
        .map(Path::to_path_buf)
        .unwrap_or_else(|| traffic_state_dir.join("config.toml"));
    let paths = Paths::new(traffic_state_dir, config_path);
    let cfg = Config::load(paths.config_file()).map_err(|e| internal("traffic config", e))?;
    let ctx = Context::new(paths);
    if req.coordinator_epoch < max_epoch {
        return Err(ApiError::new(ErrorCode::StaleEpoch, "stale forecast epoch"));
    }
    plan::check_request(req).map_err(plan::RequestError::into_api)?;
    let mut req = req.clone();
    let accepted = accepted_with_history(&ctx, &cfg, worker_state, profile, work, &mut req)?;
    answer_with_nodes(&ctx, &cfg, ident, &req, accepted, None)
}

fn accepted_with_history(
    ctx: &Context,
    cfg: &Config,
    worker_state: &Path,
    profile: Option<&crate::ids::Digest>,
    work: AcceptedWork<'_>,
    req: &mut ForecastRequest,
) -> Result<Vec<AcceptedNode>, ApiError> {
    let step_keys = crate::worker::ci_task::forecast_step_keys(worker_state);
    let mut history = std::collections::HashMap::new();
    let mut accepted = Vec::new();
    for rec in work.attempts {
        let payload: AttemptPayload = serde_json::from_value(rec.spec.clone())
            .map_err(|e| internal(&format!("attempt {} payload", rec.attempt_id), e))?;
        let keys = payload.ci_task.as_ref().map(&step_keys).unwrap_or_default();
        let nodes = accepted_attempt_nodes(rec, &payload, keys.len(), work.installs)?;
        for (node, key) in nodes.iter().zip(keys) {
            if let Some(key) = key {
                history.insert(node.command_id.clone(), key);
            }
        }
        accepted.extend(nodes);
    }
    if let Some(profile) = profile {
        let estimates = apply_ci_history_and_collect(ctx, cfg, profile, req, history.values())?;
        for node in &mut accepted {
            if let Some(estimate) = history
                .get(&node.command_id)
                .and_then(|step| estimates.get(&crate::ci::timing::profile_key(step, profile)))
            {
                node.predicted_runtime_ms = estimate.runtime_ms;
                node.weight = estimate.weight;
                node.predicted_rss_bytes = estimate.rss_bytes;
            }
        }
    }
    Ok(accepted)
}

/// What the worker's history says about one step: each part is `None` when no
/// usable successful run gives it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct HistoryEstimate {
    runtime_ms: Option<u64>,
    /// CPU weight, the way task-traffic-controller learns it for admission.
    weight: Option<u32>,
    /// Peak memory over the same recent window admission uses.
    rss_bytes: Option<u64>,
}

/// Match samples in the worker's ledger against the requested steps once.
#[cfg(test)]
fn apply_ci_history(
    ctx: &Context,
    cfg: &Config,
    profile: &crate::ids::Digest,
    req: &mut ForecastRequest,
) -> Result<(), ApiError> {
    apply_ci_history_and_collect(ctx, cfg, profile, req, std::iter::empty()).map(|_| ())
}

/// Fill what a request leaves unknown from history; a figure the request
/// carries is kept.
fn apply_ci_history_and_collect<'a>(
    ctx: &Context,
    cfg: &Config,
    profile: &crate::ids::Digest,
    req: &mut ForecastRequest,
    extra: impl Iterator<Item = &'a crate::ids::Digest>,
) -> Result<std::collections::HashMap<String, HistoryEstimate>, ApiError> {
    let unknown = |node: &crate::wire::WorkloadNode| {
        node.predicted_runtime_ms.is_none()
            || node.weight.is_none()
            || node.predicted_rss_bytes.is_none()
    };
    let keys = std::iter::once(&req.workload)
        .chain(&req.pending)
        .flat_map(|plan| &plan.nodes)
        .filter(|node| unknown(node))
        .filter_map(|node| node.ci_history_key.as_ref());
    let scoped = |key: &crate::ids::Digest| crate::ci::timing::profile_key(key, profile);
    let estimates =
        ci_history_estimates(ctx, cfg, profile, keys.map(scoped).chain(extra.map(scoped)))?;
    for node in std::iter::once(&mut req.workload)
        .chain(&mut req.pending)
        .flat_map(|plan| &mut plan.nodes)
        .filter(|node| unknown(node))
    {
        let Some(estimate) = node
            .ci_history_key
            .as_ref()
            .and_then(|step| estimates.get(&crate::ci::timing::profile_key(step, profile)))
        else {
            continue;
        };
        node.predicted_runtime_ms = node.predicted_runtime_ms.or(estimate.runtime_ms);
        node.weight = node.weight.or(estimate.weight);
        node.predicted_rss_bytes = node.predicted_rss_bytes.or(estimate.rss_bytes);
    }
    Ok(estimates)
}

fn ci_history_estimates(
    ctx: &Context,
    cfg: &Config,
    profile: &crate::ids::Digest,
    keys: impl Iterator<Item = String>,
) -> Result<std::collections::HashMap<String, HistoryEstimate>, ApiError> {
    let mut samples: std::collections::HashMap<_, Vec<task_traffic_controller::history::Record>> =
        keys.map(|key| (key, Vec::new())).collect();
    if samples.is_empty() {
        return Ok(Default::default());
    }
    let prefix = crate::ci::timing::STEP_PREFIX;
    for record in
        task_traffic_controller::history::for_argv_prefix(ctx.paths.history_file(), prefix)
            .map_err(|e| internal("CI step history", e))?
    {
        let key = match record.extra.get(crate::ci::timing::FORECAST_PROFILE) {
            Some(base) if base.as_str() == Some(profile.as_str()) => {
                let Some((_, step)) = record.key_argv.rsplit_once(":sha256:") else {
                    continue;
                };
                format!("{prefix}{profile}:sha256:{step}")
            }
            Some(_) => continue,
            None => record.key_argv.clone(),
        };
        if let Some(records) = samples.get_mut(&key) {
            if record.exit_code == 0 && record.wall_secs.is_finite() && record.wall_secs > 0.0 {
                records.push(record);
            }
        }
    }
    Ok(samples
        .into_iter()
        .filter_map(|(key, records)| {
            let walls: Vec<f64> = records.iter().map(|r| r.wall_secs).collect();
            let runtime_ms = (|| {
                // Quick setup commands still need durations below TTC's queue estimate floor.
                let seconds = task_traffic_controller::eta::expected_wall(&walls)
                    .or_else(|| walls.iter().rev().take(5).copied().reduce(f64::max))?;
                let time = std::time::Duration::try_from_secs_f64(seconds).ok()?;
                u64::try_from(time.as_millis().max(1)).ok()
            })();
            // The functions admission uses; a record without a finite CPU time is no sample.
            let measured: Vec<_> = records
                .iter()
                .filter(|r| r.cpu_secs.is_finite() && r.cpu_secs >= 0.0)
                .map(task_traffic_controller::history::Record::measurement)
                .collect();
            // Admission's rule: `exec::plan` with belt's explicit `--key`
            // classifies the command itself, and the latest record says
            // which command that is.
            let weight = records.last().map(|latest| {
                let hint = cfg.hint_for_key(&latest.argv, &latest.argv);
                task_traffic_controller::weight::derive_weight(
                    None,
                    hint,
                    &measured,
                    cfg.default_weight,
                    cfg.budget,
                )
                .0
            });
            let rss_bytes = Some(task_traffic_controller::weight::predicted_rss(&measured))
                .filter(|rss| *rss > 0);
            let estimate = HistoryEstimate {
                runtime_ms,
                weight,
                rss_bytes,
            };
            (estimate != HistoryEstimate::default()).then_some((key, estimate))
        })
        .collect())
}

/// Derive command history only from an existing canonical clone, without preparing it.
#[allow(clippy::too_many_arguments)]
pub fn answer_command(
    traffic: &Path,
    config: Option<&Path>,
    worker_state: &Path,
    profile: Option<&crate::ids::Digest>,
    ident: &Ident,
    attempts: &[AcceptedAttempt],
    max_epoch: CoordinatorEpoch,
    req: &crate::wire::ForecastCommandRequest,
) -> Result<ForecastResponse, ApiError> {
    answer_worker_command(
        traffic,
        config,
        worker_state,
        profile,
        ident,
        AcceptedWork::without_registry(attempts),
        max_epoch,
        req,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn answer_worker_command(
    traffic: &Path,
    config: Option<&Path>,
    worker_state: &Path,
    profile: Option<&crate::ids::Digest>,
    ident: &Ident,
    work: AcceptedWork<'_>,
    max_epoch: CoordinatorEpoch,
    req: &crate::wire::ForecastCommandRequest,
) -> Result<ForecastResponse, ApiError> {
    if req.version != 1
        || req.argv.is_empty()
        || req.argv.len() > 256
        || req.argv.iter().map(String::len).sum::<usize>() > 65536
        || req.argv.iter().any(|a| a.contains('\0'))
        || req.forecast.workload.nodes.len() != 1
        || req.coordinator_epoch != req.forecast.coordinator_epoch
    {
        return Err(ApiError::new(
            ErrorCode::InvalidInput,
            "invalid command forecast",
        ));
    }
    crate::workspace::plan::check_cwd_relative(Path::new(&req.cwd_relative))?;
    let paths = Paths::new(
        traffic,
        config
            .map(Path::to_path_buf)
            .unwrap_or_else(|| traffic.join("config.toml")),
    );
    let cfg = Config::load(paths.config_file()).map_err(|e| internal("traffic config", e))?;
    let ctx = Context::new(paths);
    if req.coordinator_epoch < max_epoch {
        return Err(ApiError::new(
            ErrorCode::StaleEpoch,
            "stale command forecast epoch",
        ));
    }
    plan::check_request(&req.forecast).map_err(plan::RequestError::into_api)?;
    let cwd = req
        .repository_id
        .as_ref()
        .filter(|id| id.len() <= 4096)
        .and_then(|id| {
            let clone = worker_state
                .join("clones")
                .join(crate::workspace::plan::clone_dir_name(id));
            if std::fs::symlink_metadata(&clone)
                .ok()?
                .file_type()
                .is_symlink()
            {
                return None;
            }
            let clones = std::fs::canonicalize(worker_state.join("clones")).ok()?;
            let clone = std::fs::canonicalize(clone).ok()?;
            if !clone.starts_with(clones) {
                return None;
            }
            let cwd = std::fs::canonicalize(clone.join(&req.cwd_relative)).ok()?;
            (req.cwd_relative.is_empty()
                && cwd.starts_with(&clone)
                && cwd.is_dir()
                && clone.join(".git").is_dir()
                && task_traffic_controller::gitctx::main_worktree(&cwd).as_deref()
                    == clone.to_str()
                && task_traffic_controller::gitctx::subdir(&cwd).is_empty())
            .then_some(cwd)
        });
    let target = cwd
        .map(|cwd| {
            let key = crate::supervisor::run::profile_history_key(&ctx, &cwd, &req.argv, profile)
                .map_err(|e| internal("history identity", e))?;
            let opts = task_traffic_controller::exec::Opts {
                weight: None,
                front: false,
                key,
                label: None,
                parent: None,
                argv: req.argv.clone(),
                // (the clone's main checkout: its own repository)
                key_repo: None,
                cwd,
                env: None,
                stdout_log: None,
            };
            let mut target = task_traffic_controller::estimate::command_plan(&ctx, &cfg, &opts)
                .map_err(|e| internal("command plan", e))?;
            let wire = &req.forecast.workload;
            target.attempt_id = wire.attempt_id.to_string();
            target.plan_digest = wire.plan_digest.to_string();
            target.nodes[0].node_id = wire.nodes[0].node_id.to_string();
            target.nodes[0].external_delay_ms = wire.nodes[0].external_delay_ms.unwrap_or(0);
            Ok::<_, ApiError>(target)
        })
        .transpose()?;
    let mut forecast = req.forecast.clone();
    let accepted = accepted_with_history(&ctx, &cfg, worker_state, profile, work, &mut forecast)?;
    answer_with_nodes(&ctx, &cfg, ident, &forecast, accepted, target).map(|mut answer| {
        answer.target.assumptions.push("transfer, setup and result collection costs are unknown; command history requires an existing canonical repository".into());
        answer.target.conditional = true;
        answer
    })
}

#[cfg(test)]
mod tests {
    //! A07 to A10 on hand-built snapshots (no process, no file): the same
    //! simulation task-traffic-controller runs, fed with exact numbers.
    use super::*;
    use crate::ids::{AgentEpoch, AttemptId, BuilderId, Digest, NodeId, WorkerBootId, WorkerId};

    /// An accepted CI task is demand before any of its steps is registered:
    /// its nodes are the steps of the plan the worker holds.
    #[test]
    fn the_accepted_nodes_of_a_ci_task_come_from_the_plan_the_worker_keeps() {
        use crate::ci::execute::tests::{fixture, task_of, WORKFLOW};
        let f = fixture(WORKFLOW);
        let state = f.area.join("state");
        let worker = WorkerId::parse("w-fc").unwrap();
        let store = crate::storage::WorkerStore::open(&state, &worker).unwrap();
        let bytes = serde_json::to_vec(&f.plan).unwrap();
        let attempt = AttemptId::generate();
        let d = Digest::of_bytes(b"x");
        let payload = AttemptPayload {
            ci_task: Some(crate::wire::CiTask {
                verify_shard_version: false,
                artifact_workflow: None,
                dispatch: None,
                plan_digest: Digest::of_bytes(&bytes),
                task_id: task_of(&f.plan, "build").to_string(),
                inputs: serde_json::json!({}),
            }),
            toolchains: None,
            outputs: Vec::new(),
            requirements: Default::default(),
            in_place: false,
            setup: None,
            run_id: crate::ids::RunId::generate(),
            task_id: crate::ids::TaskId::generate(),
            generation: crate::ids::Generation(1),
            source_id: crate::ids::SourceId::generate(),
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
        };
        store
            .submit(
                crate::storage::NewAcceptance {
                    lease: None,
                    attempt_id: attempt.clone(),
                    run_id: payload.run_id.clone(),
                    task_id: payload.task_id.clone(),
                    generation: crate::ids::Generation(1),
                    payload_hash: crate::ids::PayloadHash::parse(&format!(
                        "sha256:{}",
                        "a".repeat(64)
                    ))
                    .unwrap(),
                    coordinator_epoch: CoordinatorEpoch(1),
                    spec: serde_json::to_value(&payload).unwrap(),
                },
                1,
            )
            .unwrap();
        let attempts = store.list_nonterminal().unwrap();
        // The plan has not arrived: the task has no known step yet.
        assert_eq!(
            accepted_of(&attempts, &ci_steps_in(&state), &|_| 0).unwrap(),
            []
        );
        crate::worker::ci_task::store_plan(&state, &bytes).unwrap();
        let nodes = accepted_of(&attempts, &ci_steps_in(&state), &|_| 0).unwrap();
        assert_eq!(nodes.len(), 1, "the one `run:` step of the job");
        assert_eq!(nodes[0].node_id.as_str(), "step-0");
        assert_eq!(nodes[0].attempt_id, attempt);
        assert_eq!(
            nodes[0].command_id,
            crate::supervisor::spec::command_id(&attempt, 0)
        );
        // What says how many steps a task has is asked for CI tasks only.
        assert_eq!(accepted_of(&attempts, &|_| 3, &|_| 0).unwrap().len(), 3);
        assert_eq!(accepted_of(&attempts, &|_| 0, &|_| 0).unwrap(), []);
        // An accepted attempt can still need installations.
        let waiting = accepted_of(&attempts, &|_| 0, &|_| 2).unwrap();
        let names: Vec<&str> = waiting.iter().map(|n| n.node_id.as_str()).collect();
        assert_eq!(names, ["toolchain-install-0", "toolchain-install-1"]);
        assert!(waiting.iter().all(|n| n.attempt_id == attempt));
        let mut prepared = attempts;
        for state in [
            crate::state::AttemptState::Ready,
            crate::state::AttemptState::Starting,
            crate::state::AttemptState::Active,
        ] {
            prepared[0].state = state;
            let nodes = accepted_of(&prepared, &|_| 1, &|_| panic!("already prepared")).unwrap();
            assert_eq!(nodes.len(), 1);
            assert_eq!(nodes[0].node_id.as_str(), "step-0");
        }
    }
    use crate::wire::{
        ConcurrencyLimits, Correlation, ForecastField, RuntimeSource, SchemaVersion, Uncertainty,
        WaitReason, WorkloadNode, WorkloadPlan,
    };
    use chrono::{DateTime, Duration as Cd, Utc};
    use std::sync::Arc;
    use task_traffic_controller::admit::{Limits, LiveSnapshot, State};
    use task_traffic_controller::context::{FakeClock, FixedLive};
    use task_traffic_controller::inspect::{InspectedEntry, SCHEMA_VERSION};
    use task_traffic_controller::ledger::Entry;

    fn t0() -> DateTime<Utc> {
        "2030-01-01T00:00:00Z".parse().unwrap()
    }

    fn ctx() -> Context {
        Context::new(Paths::new("/nonexistent/state", "/nonexistent/config.toml"))
            .with_clock(Arc::new(FakeClock::new(t0())))
            .with_live(Arc::new(FixedLive(None)))
    }

    fn ident() -> Ident {
        Ident {
            worker_id: WorkerId::parse("w-test").unwrap(),
            boot_id: WorkerBootId::parse("boot-1").unwrap(),
            agent_epoch: AgentEpoch(3),
            forecast_ttl_ms: 2000,
        }
    }

    fn calm() -> Option<LiveSnapshot> {
        Some(LiveSnapshot {
            available_memory: 1 << 40,
            cpu_busy: 0.1,
            load_avg: 0.0,
        })
    }

    fn insp(budget: u32, live: Option<LiveSnapshot>, entries: Vec<InspectedEntry>) -> Inspection {
        Inspection {
            schema_version: SCHEMA_VERSION,
            taken_at: t0(),
            snapshot_digest: Digest::of_bytes(b"ledger").to_string(),
            policy_digest: Digest::of_bytes(b"policy").to_string(),
            limits: Limits {
                budget,
                memory_reserve: 1 << 30,
                cpu_threshold: 0.9,
                cpu_guard_max_wait_secs: 30.0,
                front_overload_load: 0.0,
                front_overload_max_wait_secs: 10.0,
                backfill_max_job_secs: 0.0,
                backfill_max_wait_secs: 60.0,
                short_lane_max_secs: 0.0,
                nested_guard_max_wait_secs: 60.0,
                nested_sibling_max_wait_secs: 600.0,
            },
            live,
            ledger_locked: true,
            entries,
            history: Vec::new(),
            history_quality: Vec::new(),
        }
    }

    /// A running ledger entry of `weight` that started `elapsed` seconds ago
    /// with a learned wall time of `expected`.
    fn running(id: &str, weight: u32, expected: Option<f64>, elapsed: i64) -> InspectedEntry {
        InspectedEntry {
            entry: Entry {
                label: None,
                id: id.into(),
                pid: 1,
                state: State::Running,
                front: false,
                weight,
                predicted_rss: 1,
                expected_secs: expected,
                repo: String::new(),
                subdir: String::new(),
                argv: id.into(),
                key: id.into(),
                seq: 1,
                enqueued_at: t0() - Cd::seconds(elapsed),
                started_at: Some(t0() - Cd::seconds(elapsed)),
                using: None,
                backfilled: false,
                short_lane_ok: false,
                short_lane: false,
                worktree: None,
                branch: None,
                parent: None,
                nested_cpu_secs: 0.0,
                extra: Default::default(),
            },
            suspect_dead: false,
        }
    }

    fn node(attempt: &AttemptId, id: &str, runtime_ms: Option<u64>) -> WorkloadNode {
        WorkloadNode {
            ci_history_key: None,
            node_id: NodeId::parse(id).unwrap(),
            depends_on: vec![],
            priority: 0,
            weight: Some(1),
            predicted_rss_bytes: Some(1),
            predicted_runtime_ms: runtime_ms,
            external_delay_ms: None,
            ready_in_ms: Some(0),
            concurrency: ConcurrencyLimits::default(),
            correlation: Correlation {
                attempt_id: attempt.clone(),
                node_id: NodeId::parse(id).unwrap(),
                ledger_entry: None,
            },
            shared_builder: None,
        }
    }

    fn plan_of(attempt: &AttemptId, nodes: Vec<WorkloadNode>) -> WorkloadPlan {
        WorkloadPlan {
            attempt_id: attempt.clone(),
            plan_digest: Digest::of_bytes(attempt.as_str().as_bytes()),
            expansion_seq: 0,
            nodes,
        }
    }

    fn request(workload: WorkloadPlan, pending: Vec<WorkloadPlan>) -> ForecastRequest {
        ForecastRequest {
            schema_version: SchemaVersion::CURRENT,
            request_id: crate::ids::RequestId::generate(),
            coordinator_epoch: CoordinatorEpoch(1),
            workload,
            pending,
        }
    }

    fn run(
        insp: &Inspection,
        req: &ForecastRequest,
        accepted: &[AcceptedNode],
    ) -> (ForecastResponse, ttc::OverlayReport) {
        compute(&ctx(), insp, 2, &ident(), req, accepted).unwrap()
    }

    fn accepted_node(attempt: &AttemptId, id: &str, index: usize, terminal: bool) -> AcceptedNode {
        AcceptedNode {
            predicted_runtime_ms: None,
            weight: None,
            predicted_rss_bytes: None,
            depends_on: Vec::new(),
            attempt_id: attempt.clone(),
            plan_digest: Digest::of_bytes(attempt.as_str().as_bytes()),
            node_id: NodeId::parse(id).unwrap(),
            command_id: crate::supervisor::spec::command_id(attempt, index),
            terminal,
        }
    }

    /// Every missing number has a reason and every present one has none.
    fn assert_reasons_match(a: &ForecastResponse) {
        let t = &a.target;
        for (field, value) in [
            (ForecastField::ReadyInMs, t.ready_in_ms),
            (
                ForecastField::QueueWaitAfterReadyMs,
                t.queue_wait_after_ready_ms,
            ),
            (ForecastField::ExecutionMs, t.execution_ms),
            (ForecastField::FinishInMs, t.finish_in_ms),
        ] {
            assert_eq!(
                value.is_none(),
                t.null_reasons.contains_key(&field),
                "{field:?}: {t:?}"
            );
        }
    }

    #[test]
    fn a07_ready_delay_queue_and_runtime_make_the_finish() {
        let a = AttemptId::generate();
        // The one slot is taken for another 30 s; the node is ready at 10 s
        // and runs 20 s: it waits 20 s after it is ready, and ends at 50 s.
        let i = insp(1, calm(), vec![running("busy", 1, Some(40.0), 10)]);
        let mut n = node(&a, "main", Some(20_000));
        n.ready_in_ms = Some(10_000);
        let (ans, _) = run(&i, &request(plan_of(&a, vec![n]), vec![]), &[]);
        let t = &ans.target;
        assert_eq!(t.ready_in_ms, Some(10_000));
        assert_eq!(t.queue_wait_after_ready_ms, Some(20_000));
        assert_eq!(t.execution_ms, Some(20_000));
        assert_eq!(t.finish_in_ms, Some(50_000));
        assert_eq!(t.runtime_source, RuntimeSource::Measured);
        assert!(t.null_reasons.is_empty());
        assert!(!t.overrun);
        assert_eq!(ans.ttl_ms, 2000);
        assert_eq!(ans.agent_epoch, AgentEpoch(3));
        assert_eq!(ans.worker_boot_id, WorkerBootId::parse("boot-1").unwrap());
    }

    #[test]
    fn a08_an_accepted_node_is_counted_once_in_every_state() {
        let a = AttemptId::generate();
        let b = AttemptId::generate();
        // `b/work` takes the only slot for 20 s; the target runs 10 s after it.
        let mut work = node(&b, "work", Some(20_000));
        let target = plan_of(&a, vec![node(&a, "main", Some(10_000))]);
        let req_of = |pending: Vec<WorkloadPlan>| request(target.clone(), pending);
        let finish = |ans: &ForecastResponse| ans.target.finish_in_ms;

        // Accepted, not registered: the demand is the overlay's.
        let acc = accepted_node(&b, "work", 0, false);
        let (ans, report) = run(
            &insp(1, calm(), vec![]),
            &req_of(vec![plan_of(&b, vec![work.clone()])]),
            std::slice::from_ref(&acc),
        );
        assert_eq!(finish(&ans), Some(30_000));
        assert_eq!(report.applied, vec![format!("{b}/work")]);

        // The same node, sent by the coordinator only (the worker has not
        // accepted it yet): the same answer.
        let (ans, report) = run(
            &insp(1, calm(), vec![]),
            &req_of(vec![plan_of(&b, vec![work.clone()])]),
            &[],
        );
        assert_eq!(finish(&ans), Some(30_000));
        assert_eq!(report.applied.len(), 1);

        // Registered: the ledger entry replaces the overlay demand; the
        // number does not change and nothing is counted twice.
        let entry = running(&acc.command_id, 1, Some(20.0), 0);
        let (ans, report) = run(
            &insp(1, calm(), vec![entry.clone()]),
            &req_of(vec![plan_of(&b, vec![work.clone()])]),
            std::slice::from_ref(&acc),
        );
        assert_eq!(finish(&ans), Some(30_000));
        assert!(report.applied.is_empty());
        assert_eq!(report.replaced_by_ledger, vec![format!("{b}/work")]);

        // The worker alone knows it (no pending copy): same again, with the
        // worker's default numbers for a node it knows nothing about.
        let (ans, report) = run(
            &insp(1, calm(), vec![entry]),
            &req_of(vec![]),
            std::slice::from_ref(&acc),
        );
        assert_eq!(report.replaced_by_ledger.len(), 1);
        assert_eq!(finish(&ans), Some(10_000 + 20_000));

        // Finished: no demand at all.
        let done = accepted_node(&b, "work", 0, true);
        let (ans, report) = run(
            &insp(1, calm(), vec![]),
            &req_of(vec![plan_of(&b, vec![work.clone()])]),
            &[done],
        );
        assert_eq!(finish(&ans), Some(10_000));
        assert_eq!(report.terminal_removed, vec![format!("{b}/work")]);

        // The requested workload is never also demand: a node of it that the
        // worker has accepted, or that is pending, is the plan's.
        work.correlation.attempt_id = a.clone();
        let mut same = node(&a, "main", Some(10_000));
        same.correlation.ledger_entry = None;
        let dup = accepted_node(&a, "main", 0, false);
        let (ans, report) = run(
            &insp(1, calm(), vec![]),
            &req_of(vec![plan_of(&a, vec![same])]),
            &[dup],
        );
        assert_eq!(finish(&ans), Some(10_000));
        assert!(report.applied.is_empty());
    }

    #[test]
    fn a08_coverage_names_the_attempts_and_nodes_counted() {
        let a = AttemptId::generate();
        let b = AttemptId::generate();
        let pending = plan_of(&b, vec![node(&b, "work", Some(5_000))]);
        let req = request(
            plan_of(&a, vec![node(&a, "main", Some(1_000))]),
            vec![pending.clone()],
        );
        let (ans, _) = run(&insp(4, calm(), vec![]), &req, &[]);
        let covered: Vec<(String, String)> = ans
            .coverage
            .iter()
            .flat_map(|c| {
                c.node_ids
                    .iter()
                    .map(move |n| (c.attempt_id.to_string(), n.to_string()))
            })
            .collect();
        assert!(covered.contains(&(a.to_string(), "main".into())));
        assert!(covered.contains(&(b.to_string(), "work".into())));
        let c = ans.coverage.iter().find(|c| c.attempt_id == b).unwrap();
        assert_eq!(c.plan_digest, pending.plan_digest);
        assert_eq!(c.expansion_seq, 0);
    }

    #[test]
    fn a09_no_history_is_fallback_and_never_an_eta() {
        let a = AttemptId::generate();
        let (ans, _) = run(
            &insp(1, calm(), vec![]),
            &request(plan_of(&a, vec![node(&a, "main", None)]), vec![]),
            &[],
        );
        let t = &ans.target;
        assert_eq!(t.runtime_source, RuntimeSource::Fallback);
        assert_eq!(t.execution_ms, None);
        assert_eq!(t.finish_in_ms, None);
        assert_eq!(
            t.null_reasons[&ForecastField::ExecutionMs],
            Uncertainty::NoHistory
        );
        assert_eq!(
            t.null_reasons[&ForecastField::FinishInMs],
            Uncertainty::NoHistory
        );
        assert_eq!(t.ready_in_ms, Some(0));
        assert_reasons_match(&ans);
    }

    #[test]
    fn a09_an_overrun_entry_is_unknown_and_never_zero() {
        let a = AttemptId::generate();
        // It ran 50 s of a learned 10 s, and holds the only slot.
        let i = insp(1, calm(), vec![running("late", 1, Some(10.0), 50)]);
        let (ans, _) = run(
            &i,
            &request(plan_of(&a, vec![node(&a, "main", Some(5_000))]), vec![]),
            &[],
        );
        let t = &ans.target;
        assert!(t.overrun);
        assert_eq!(t.runtime_source, RuntimeSource::Measured);
        assert_eq!(t.finish_in_ms, None);
        assert_eq!(
            t.null_reasons[&ForecastField::FinishInMs],
            Uncertainty::Overrun
        );
        assert!(t.conditional);
        assert_reasons_match(&ans);
        // With room to spare the same node is not held by it.
        let i = insp(2, calm(), vec![running("late", 1, Some(10.0), 50)]);
        let (ans, _) = run(
            &i,
            &request(plan_of(&a, vec![node(&a, "main", Some(5_000))]), vec![]),
            &[],
        );
        assert_eq!(ans.target.finish_in_ms, Some(5_000));
        assert!(!ans.target.overrun);
    }

    #[test]
    fn a09_a_memory_block_is_conditional_and_says_so() {
        let a = AttemptId::generate();
        let low = Some(LiveSnapshot {
            available_memory: 1,
            cpu_busy: 0.1,
            load_avg: 0.0,
        });
        let i = insp(2, low, vec![running("other", 1, Some(30.0), 0)]);
        let (ans, _) = run(
            &i,
            &request(plan_of(&a, vec![node(&a, "main", Some(5_000))]), vec![]),
            &[],
        );
        let t = &ans.target;
        assert_eq!(t.wait_reason, Some(WaitReason::MemoryBlocked));
        assert!(t.conditional);
        assert!(t.assumptions.iter().any(|x| x.contains("live guard")));
        assert_reasons_match(&ans);
    }

    #[test]
    fn a09_the_three_cases_stay_distinct() {
        let a = AttemptId::generate();
        let fallback = run(
            &insp(1, calm(), vec![]),
            &request(plan_of(&a, vec![node(&a, "m", None)]), vec![]),
            &[],
        )
        .0;
        let overrun = run(
            &insp(1, calm(), vec![running("late", 1, Some(1.0), 9)]),
            &request(plan_of(&a, vec![node(&a, "m", Some(1_000))]), vec![]),
            &[],
        )
        .0;
        let measured = run(
            &insp(1, calm(), vec![]),
            &request(plan_of(&a, vec![node(&a, "m", Some(1_000))]), vec![]),
            &[],
        )
        .0;
        assert_eq!(fallback.target.runtime_source, RuntimeSource::Fallback);
        assert!(!fallback.target.overrun);
        assert!(overrun.target.overrun);
        assert_eq!(overrun.target.runtime_source, RuntimeSource::Measured);
        assert_eq!(measured.target.finish_in_ms, Some(1_000));
        assert!(measured.target.null_reasons.is_empty());
    }

    #[test]
    fn a10_matrix_variants_forecast_the_final_step_after_preparation() {
        let fixture = crate::ci::execute::tests::fixture(
            r#"on: push
jobs:
  build:
    runs-on: ubuntu-latest
    strategy:
      matrix:
        flavor: [debug, release]
    steps:
      - run: echo configure
      - run: echo compile
      - run: echo verify
"#,
        );
        let digest = Digest::of_bytes(&serde_json::to_vec(&fixture.plan).unwrap());
        let specs = crate::service::ci_run::task_specs(
            &fixture.plan,
            &digest,
            &Digest::of_bytes(b"manifest"),
            &Default::default(),
            None,
        )
        .unwrap();
        assert_eq!(specs.len(), 2);
        let traffic = tempfile::tempdir().unwrap();
        let context = Context::new(Paths::new(
            traffic.path(),
            traffic.path().join("config.toml"),
        ));
        let profile = Digest::of_bytes(b"profile");
        for (task, spec) in specs {
            assert!(fixture
                .plan
                .tasks
                .iter()
                .any(|t| t.id == task && t.variant.is_some()));
            let attempt = AttemptId::generate();
            let workload =
                crate::coordinator::policy::workload_of_spec(&attempt, &spec, Some(4_000));
            assert_eq!(workload.nodes.len(), 3);
            let mut req = request(workload, vec![]);
            apply_ci_history(&context, &wide_config(), &profile, &mut req).unwrap();
            assert!(req
                .workload
                .nodes
                .iter()
                .all(|node| node.predicted_runtime_ms.is_none()));
            let (cold, _) = run(&insp(4, calm(), vec![]), &req, &[]);
            assert_eq!(cold.target.runtime_source, RuntimeSource::Fallback);
            for (index, (node, seconds)) in req
                .workload
                .nodes
                .iter()
                .zip([0.025, 20.0, 5.0])
                .enumerate()
            {
                let step = node.ci_history_key.as_ref().unwrap();
                let mut extra = serde_json::Map::new();
                let activated = Digest::of_bytes(b"activated-toolchain");
                let execution_profile = if index == 0 {
                    extra.insert(
                        crate::ci::timing::FORECAST_PROFILE.into(),
                        serde_json::json!(profile),
                    );
                    &activated
                } else {
                    &profile
                };
                let record = task_traffic_controller::history::Record {
                    key: "ttc".into(),
                    repo: String::new(),
                    subdir: String::new(),
                    argv: String::new(),
                    key_argv: crate::ci::timing::profile_key(step, execution_profile),
                    started_at: t0(),
                    wall_secs: seconds,
                    cpu_secs: 0.0,
                    max_rss_bytes: 0,
                    exit_code: 0,
                    weight_used: 1,
                    contended: false,
                    measurement_id: None,
                    extra,
                };
                task_traffic_controller::history::append(context.paths.history_file(), &record)
                    .unwrap();
            }
            apply_ci_history(
                &context,
                &wide_config(),
                &Digest::of_bytes(b"other-profile"),
                &mut req,
            )
            .unwrap();
            assert!(req
                .workload
                .nodes
                .iter()
                .all(|node| node.predicted_runtime_ms.is_none()));
            apply_ci_history(&context, &wide_config(), &profile, &mut req).unwrap();
            let (answer, _) = run(&insp(4, calm(), vec![]), &req, &[]);
            assert_eq!(answer.target.runtime_source, RuntimeSource::Measured);
            assert_eq!(answer.target.ready_in_ms, Some(4_000));
            assert_eq!(answer.target.execution_ms, Some(25_025));
            assert_eq!(answer.target.finish_in_ms, Some(29_025));
            assert_eq!(answer.coverage[0].node_ids.len(), 3);
        }
    }

    fn append_step_run(
        context: &Context,
        step: &Digest,
        profile: &Digest,
        (wall_secs, cpu_secs, max_rss_bytes, exit_code): (f64, f64, u64, i32),
    ) {
        let record = task_traffic_controller::history::Record {
            key: "ttc".into(),
            repo: String::new(),
            subdir: String::new(),
            argv: "run step".into(),
            key_argv: crate::ci::timing::profile_key(step, profile),
            started_at: t0(),
            wall_secs,
            cpu_secs,
            max_rss_bytes,
            exit_code,
            weight_used: 1,
            contended: false,
            measurement_id: None,
            extra: Default::default(),
        };
        task_traffic_controller::history::append(context.paths.history_file(), &record).unwrap();
    }

    #[test]
    fn history_fills_the_weight_and_memory_a_request_leaves_unknown() {
        let traffic = tempfile::tempdir().unwrap();
        let context = Context::new(Paths::new(
            traffic.path(),
            traffic.path().join("config.toml"),
        ));
        let profile = Digest::of_bytes(b"profile");
        let attempt = AttemptId::generate();
        let [known, partial, cold, failed] =
            ["known", "partial", "cold", "failed"].map(|s| Digest::of_bytes(s.as_bytes()));
        // Two successful runs: the weight is the larger cpu/wall rounded up
        // (3.2 -> 4), the memory the larger peak. The failed run is ignored.
        for run in [
            (10.0, 22.0, 100, 0),
            (10.0, 32.0, 300, 0),
            (10.0, 90.0, 9_000, 1),
        ] {
            append_step_run(&context, &known, &profile, run);
            append_step_run(&context, &partial, &profile, run);
        }
        // Only a failed run: nothing usable.
        append_step_run(&context, &failed, &profile, (10.0, 50.0, 5_000, 2));
        let with_key = |id: &str, key: &Digest| {
            let mut n = node(&attempt, id, None);
            n.ci_history_key = Some(key.clone());
            n.weight = None;
            n.predicted_rss_bytes = None;
            n
        };
        let mut supplied = with_key("partial", &partial);
        supplied.weight = Some(7);
        supplied.predicted_runtime_ms = Some(1_234);
        let mut req = request(
            plan_of(
                &attempt,
                vec![
                    with_key("known", &known),
                    supplied,
                    with_key("cold", &cold),
                    with_key("failed", &failed),
                ],
            ),
            vec![plan_of(&attempt, vec![with_key("pending", &known)])],
        );
        apply_ci_history(&context, &wide_config(), &profile, &mut req).unwrap();
        let [known_node, partial_node, cold_node, failed_node] = &req.workload.nodes[..] else {
            panic!("four nodes");
        };
        assert_eq!(known_node.weight, Some(4));
        assert_eq!(known_node.predicted_rss_bytes, Some(300));
        assert_eq!(known_node.predicted_runtime_ms, Some(10_000));
        // What the request carries is kept; the rest is filled.
        assert_eq!(partial_node.weight, Some(7));
        assert_eq!(partial_node.predicted_runtime_ms, Some(1_234));
        assert_eq!(partial_node.predicted_rss_bytes, Some(300));
        for unknown in [cold_node, failed_node] {
            assert_eq!(unknown.weight, None);
            assert_eq!(unknown.predicted_rss_bytes, None);
            assert_eq!(unknown.predicted_runtime_ms, None);
        }
        let pending = &req.pending[0].nodes[0];
        assert_eq!(
            (pending.weight, pending.predicted_rss_bytes),
            (Some(4), Some(300))
        );
    }

    #[test]
    fn history_gives_the_weight_and_memory_of_an_accepted_node() {
        let traffic = tempfile::tempdir().unwrap();
        let context = Context::new(Paths::new(
            traffic.path(),
            traffic.path().join("config.toml"),
        ));
        let profile = Digest::of_bytes(b"profile");
        let step = Digest::of_bytes(b"step");
        append_step_run(&context, &step, &profile, (10.0, 25.0, 4_096, 0));
        let estimates = ci_history_estimates(
            &context,
            &wide_config(),
            &profile,
            std::iter::once(crate::ci::timing::profile_key(&step, &profile)),
        )
        .unwrap();
        assert_eq!(
            estimates[&crate::ci::timing::profile_key(&step, &profile)],
            HistoryEstimate {
                runtime_ms: Some(10_000),
                weight: Some(3),
                rss_bytes: Some(4_096),
            }
        );
    }

    /// A budget no learned figure in these tests reaches.
    fn wide_config() -> Config {
        Config {
            budget: 64,
            ..Config::default()
        }
    }

    /// The weight Forecast fills for one step run of 2.5 CPUs (learned 3).
    fn filled_weight(cfg: &Config, with_run: bool) -> Option<u32> {
        let traffic = tempfile::tempdir().unwrap();
        let context = Context::new(Paths::new(
            traffic.path(),
            traffic.path().join("config.toml"),
        ));
        let profile = Digest::of_bytes(b"profile");
        let step = Digest::of_bytes(b"step");
        if with_run {
            append_step_run(&context, &step, &profile, (10.0, 25.0, 4_096, 0));
        }
        let key = crate::ci::timing::profile_key(&step, &profile);
        ci_history_estimates(&context, cfg, &profile, std::iter::once(key.clone()))
            .unwrap()
            .get(&key)
            .and_then(|estimate| estimate.weight)
    }

    fn hinted(pattern: task_traffic_controller::config::Pattern, budget: u32) -> Config {
        Config {
            budget,
            patterns: vec![pattern],
            ..Config::default()
        }
    }

    fn pattern() -> task_traffic_controller::config::Pattern {
        task_traffic_controller::config::Pattern {
            pattern: "run step".into(),
            weight: None,
            min_weight: None,
            initial_weight: None,
        }
    }

    #[test]
    fn forecast_weight_follows_the_admission_rule() {
        assert_eq!(filled_weight(&wide_config(), true), Some(3));
        // A fixed weight in the config beats what history learned.
        let fixed = hinted(
            task_traffic_controller::config::Pattern {
                weight: Some(7),
                ..pattern()
            },
            64,
        );
        assert_eq!(filled_weight(&fixed, true), Some(7));
        // A minimum raises a lower learned figure.
        let floor = hinted(
            task_traffic_controller::config::Pattern {
                min_weight: Some(5),
                ..pattern()
            },
            64,
        );
        assert_eq!(filled_weight(&floor, true), Some(5));
        // The budget caps it.
        assert_eq!(filled_weight(&hinted(pattern(), 2), true), Some(2));
        // No run of the step: no figure, not the default.
        assert_eq!(filled_weight(&fixed, false), None);
    }

    #[test]
    fn a10_a_chain_reports_the_end_of_the_last_step() {
        let a = AttemptId::generate();
        let mut setup = node(&a, "setup", Some(10_000));
        let mut test = node(&a, "test", Some(20_000));
        let mut lint = node(&a, "lint", Some(5_000));
        test.depends_on = vec![setup.node_id.clone()];
        lint.depends_on = vec![test.node_id.clone()];
        setup.priority = 0;
        let (ans, _) = run(
            &insp(4, calm(), vec![]),
            &request(plan_of(&a, vec![setup, test, lint]), vec![]),
            &[],
        );
        let t = &ans.target;
        // Not the first step's 10 s: the whole chain.
        assert_eq!(t.finish_in_ms, Some(35_000));
        assert_eq!(t.ready_in_ms, Some(0));
        // A sum of nodes is no time on the clock; the critical path is.
        assert_eq!(t.execution_ms, Some(35_000));
        assert_eq!(t.queue_wait_after_ready_ms, Some(0));
        assert_reasons_match(&ans);
    }

    #[test]
    fn a10_parallel_nodes_end_with_the_longest_not_the_sum() {
        let a = AttemptId::generate();
        let nodes = (0..4)
            .map(|i| node(&a, &format!("shard-{i}"), Some(20_000)))
            .collect();
        let (ans, _) = run(
            &insp(4, calm(), vec![]),
            &request(plan_of(&a, nodes), vec![]),
            &[],
        );
        assert_eq!(ans.target.finish_in_ms, Some(20_000));
        // One slot: they queue, and the last one ends at the sum.
        let nodes = (0..4)
            .map(|i| node(&a, &format!("shard-{i}"), Some(20_000)))
            .collect();
        let (ans, _) = run(
            &insp(1, calm(), vec![]),
            &request(plan_of(&a, nodes), vec![]),
            &[],
        );
        assert_eq!(ans.target.finish_in_ms, Some(80_000));
    }

    #[test]
    fn a_toolchain_install_an_attempt_waits_for_is_demand_ahead_and_said() {
        let a = AttemptId::generate();
        let b = AttemptId::generate();
        let req = request(plan_of(&a, vec![node(&a, "main", Some(10_000))]), vec![]);
        // One slot: the install queues ahead of the target.
        let one = insp(1, calm(), vec![]);
        let alone = run(&one, &req, &[]).0;
        let installs = plan::install_nodes(&b, &Digest::of_bytes(b"p"), 2);
        let with = run(&one, &req, &installs).0;
        assert!(!alone
            .target
            .assumptions
            .join("\n")
            .contains("toolchain installs"));
        assert!(with
            .target
            .assumptions
            .join("\n")
            .contains("toolchain installs"));
        // An install's time is not measured: the finish is unknown, never an
        // eta that leaves it out.
        assert_eq!(alone.target.finish_in_ms, Some(10_000));
        assert_eq!(with.target.finish_in_ms, None);
        assert_reasons_match(&with);
        // A finished one is no demand and no note.
        let done: Vec<_> = installs
            .into_iter()
            .map(|n| AcceptedNode {
                terminal: true,
                ..n
            })
            .collect();
        let after = run(&one, &req, &done).0;
        assert_eq!(after.target.finish_in_ms, alone.target.finish_in_ms);
        assert!(!after
            .target
            .assumptions
            .join("\n")
            .contains("toolchain installs"));
    }

    #[test]
    fn a10_a_shared_setup_builder_is_counted_once() {
        let a = AttemptId::generate();
        let builder = BuilderId::generate();
        let mut x = node(&a, "unit-a", Some(10_000));
        let mut y = node(&a, "unit-b", Some(10_000));
        x.shared_builder = Some(builder.clone());
        y.shared_builder = Some(builder);
        let (ans, _) = run(
            &insp(1, calm(), vec![]),
            &request(plan_of(&a, vec![x, y]), vec![]),
            &[],
        );
        assert_eq!(ans.target.finish_in_ms, Some(10_000));
        // Both nodes are covered.
        assert_eq!(ans.coverage[0].node_ids.len(), 2);
    }

    #[test]
    fn a10_an_unmeasured_step_makes_the_plan_unmeasured() {
        let a = AttemptId::generate();
        let setup = node(&a, "setup", Some(10_000));
        let mut test = node(&a, "test", None);
        test.depends_on = vec![setup.node_id.clone()];
        let (ans, _) = run(
            &insp(4, calm(), vec![]),
            &request(plan_of(&a, vec![setup, test]), vec![]),
            &[],
        );
        assert_eq!(ans.target.runtime_source, RuntimeSource::Fallback);
        assert_eq!(ans.target.finish_in_ms, None);
        assert_reasons_match(&ans);
    }

    #[test]
    fn a_plan_the_simulation_refuses_is_invalid_input() {
        let a = AttemptId::generate();
        let mut n = node(&a, "main", Some(1));
        n.depends_on = vec![NodeId::parse("nowhere").unwrap()];
        let err = compute(
            &ctx(),
            &insp(1, calm(), vec![]),
            2,
            &ident(),
            &request(plan_of(&a, vec![n]), vec![]),
            &[],
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidInput);
    }

    #[test]
    fn the_snapshot_digest_follows_the_overlay() {
        let a = AttemptId::generate();
        let b = AttemptId::generate();
        let req = request(plan_of(&a, vec![node(&a, "main", Some(1_000))]), vec![]);
        let i = insp(1, calm(), vec![]);
        let alone = run(&i, &req, &[]).0.snapshot_digest;
        let again = run(&i, &req, &[]).0.snapshot_digest;
        let with = run(&i, &req, &[accepted_node(&b, "work", 0, false)])
            .0
            .snapshot_digest;
        assert_eq!(alone, again);
        assert_ne!(alone, with);
        let mut background = [
            accepted_node(&b, "setup", 0, false),
            accepted_node(&b, "work", 1, false),
        ];
        let parallel = run(&i, &req, &background).0.snapshot_digest;
        background[1].depends_on.push("setup".into());
        let serial = run(&i, &req, &background).0;
        assert_ne!(parallel, serial.snapshot_digest);
        assert!(!serial
            .target
            .assumptions
            .iter()
            .any(|s| s.contains("dependencies inside accepted attempts are ignored")));

        // The policy digest is the worker's policy, as `inspect` reports it.
        assert_eq!(
            run(&i, &req, &[]).0.policy_digest.to_string(),
            i.policy_digest
        );
    }

    #[test]
    fn a_measured_target_behind_fallback_demand_is_no_measured_answer() {
        let a = AttemptId::generate();
        let b = AttemptId::generate();
        let i = insp(1, calm(), vec![]);
        let req = request(plan_of(&a, vec![node(&a, "main", Some(10_000))]), vec![]);
        // Alone: measured, a finish.
        let (alone, _) = run(&i, &req, &[]);
        assert_eq!(alone.target.runtime_source, RuntimeSource::Measured);
        assert_eq!(alone.target.finish_in_ms, Some(10_000));
        // An accepted node that is not registered runs on the fallback
        // runtime, and the one slot is its first: the target's start is no
        // measured number, whatever the target's own runtime.
        let (ans, report) = run(&i, &req, &[accepted_node(&b, "work", 0, false)]);
        assert_eq!(report.applied.len(), 1);
        let t = &ans.target;
        assert_eq!(t.finish_in_ms, None);
        assert_eq!(t.runtime_source, RuntimeSource::Fallback);
        assert_eq!(
            t.null_reasons.get(&ForecastField::FinishInMs),
            Some(&Uncertainty::NoHistory)
        );
        assert!(t
            .assumptions
            .iter()
            .any(|x| x.contains("ahead of the target has no recorded runtime")));
        assert_reasons_match(&ans);
        let mut measured = accepted_node(&b, "work", 0, false);
        measured.predicted_runtime_ms = Some(20_000);
        let (after_ack, _) = run(&i, &req, &[measured]);
        assert_eq!(after_ack.target.runtime_source, RuntimeSource::Measured);
        assert_eq!(after_ack.target.finish_in_ms, Some(30_000));
        // The coordinator's recorded 20 s for the same node replaces the
        // fallback: measured again, and the finish is a number.
        let pending = plan_of(&b, vec![node(&b, "work", Some(20_000))]);
        let req = request(
            plan_of(&a, vec![node(&a, "main", Some(10_000))]),
            vec![pending],
        );
        let (ans, _) = run(&i, &req, &[accepted_node(&b, "work", 0, false)]);
        assert_eq!(ans.target.runtime_source, RuntimeSource::Measured);
        assert_eq!(ans.target.finish_in_ms, Some(30_000));
        // A target that is a fallback itself is not "behind" anything: the
        // note about work ahead is not made.
        let (own, _) = run(
            &i,
            &request(plan_of(&a, vec![node(&a, "main", None)]), vec![]),
            &[],
        );
        assert_eq!(own.target.runtime_source, RuntimeSource::Fallback);
        assert!(!own
            .target
            .assumptions
            .iter()
            .any(|x| x.contains("ahead of the target")));
        // A finished node is no demand: no note about it either.
        let (done, _) = run(&i, &req_of_main(&a), &[accepted_node(&b, "work", 0, true)]);
        assert_eq!(done.target.runtime_source, RuntimeSource::Measured);
        assert!(!done
            .target
            .assumptions
            .iter()
            .any(|x| x.contains("accepted attempts")));
    }

    fn req_of_main(a: &AttemptId) -> ForecastRequest {
        request(plan_of(a, vec![node(a, "main", Some(10_000))]), vec![])
    }

    #[test]
    fn the_answer_carries_the_configured_ttl() {
        let a = AttemptId::generate();
        let i = insp(1, calm(), vec![]);
        let mut id = ident();
        id.forecast_ttl_ms = 750;
        let (ans, _) = compute(&ctx(), &i, 2, &id, &req_of_main(&a), &[]).unwrap();
        // Not the simulation's own 2000.
        assert_eq!(ans.ttl_ms, 750);
    }

    #[test]
    fn the_reads_run_accepted_then_ledger_then_sidecars() {
        use std::cell::RefCell;
        let log = RefCell::new(Vec::new());
        let a = AttemptId::generate();
        let (nodes, _) = gather(
            || {
                log.borrow_mut().push("accepted");
                Ok(vec![
                    accepted_node(&a, "x", 0, false),
                    accepted_node(&a, "y", 1, false),
                ])
            },
            || {
                log.borrow_mut().push("ledger");
                Ok(insp(1, calm(), vec![]))
            },
            |n| {
                log.borrow_mut().push("sidecar");
                n.terminal = n.node_id.as_str() == "y";
            },
        )
        .unwrap();
        assert_eq!(
            *log.borrow(),
            ["accepted", "ledger", "sidecar", "sidecar"],
            "a node registered between two reads must be in the ledger, a node finished \
             between them must be dropped"
        );
        assert_eq!(
            nodes.iter().map(|n| n.terminal).collect::<Vec<_>>(),
            [false, true]
        );
        // A failing read stops the later ones.
        let log = RefCell::new(Vec::new());
        let err = gather(
            || Err(ApiError::new(ErrorCode::Internal, "x")),
            || {
                log.borrow_mut().push("ledger");
                Ok(insp(1, calm(), vec![]))
            },
            |_| {},
        );
        assert!(err.is_err() && log.borrow().is_empty());
        let err = gather(
            || Ok(vec![accepted_node(&a, "x", 0, false)]),
            || Err(ApiError::new(ErrorCode::Internal, "y")),
            |_| log.borrow_mut().push("sidecar"),
        );
        assert!(err.is_err() && log.borrow().is_empty());
    }
}
