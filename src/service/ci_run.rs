//! `ci`: capture the input once, freeze its plan once, and submit every task
//! of the plan as one run. The tasks that need no other job are queued; the
//! others wait in the run until the resident's progression gives them the
//! results of the jobs they need ([`crate::ci::advance`]).
use super::{
    completion::Target,
    context::Context,
    control::{self, Report},
    resident::{Operation, Reply},
};
use crate::{
    coordinator::{CiSpec, TaskSpec},
    error::{ApiError, ErrorCode},
    ids::*,
    wire::CiTask,
};
use serde::Serialize;
use std::time::Duration;
use tokio::sync::mpsc;

/// One task of the plan as it was submitted.
#[derive(Debug, Clone, Serialize)]
pub struct SubmittedTask {
    pub task_id: TaskId,
    /// The id of the task in the frozen plan.
    pub plan_task: String,
    /// It waits for the jobs it needs.
    pub waits: bool,
    /// Discovery is listed in the submit receipt but produces no public job line.
    #[serde(skip)]
    discovery: bool,
}

#[derive(Debug, Serialize)]
pub struct Receipt {
    pub schema_version: u32,
    pub run_id: RunId,
    pub source_id: SourceId,
    pub plan_digest: Digest,
    pub tasks: Vec<SubmittedTask>,
    #[serde(skip)]
    pub warnings: Vec<String>,
    /// Said once on stderr: how many local files the CI source left out.
    #[serde(skip)]
    pub note: Option<String>,
    /// The units of the plan that were not queued, as earlier runs passed
    /// them with the same inputs.
    #[serde(skip)]
    pub reused: Vec<ReusedUnit>,
}

/// The one line that says the CI workspace left out `count` local files.
pub(crate) fn left_out_note(count: usize) -> Option<String> {
    let files = if count == 1 { "file" } else { "files" };
    (count > 0).then(|| {
        format!(
            "the CI workspace is the captured source alone, as on GitHub Actions: it leaves \
             out the {count} local {files} declared in .worktreeinclude or [source] secret_files"
        )
    })
}

/// A CI source never has secret files: its workspace is the captured source
/// alone. The capture leaves them out; this holds the coordinator to it, so
/// that no CI task is planned over a source that names one.
fn refuse_secret_files(secret_files: &[local_ci::source::SecretEntry]) -> Result<(), ApiError> {
    match secret_files.first() {
        None => Ok(()),
        Some(entry) => Err(ApiError::new(
            ErrorCode::Internal,
            format!(
                "the CI source names the secret file {} (and {} more): a CI source must have \
                 none, so the run is not submitted",
                entry.path.display(),
                secret_files.len() - 1
            ),
        )),
    }
}

/// How one job of the run ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobLine {
    pub task_id: TaskId,
    pub plan_task: String,
    /// `None` when the task left no result: the line is of the task.
    pub job: Option<String>,
    /// `success`, `failure`, `skipped`, `cancelled`, or `no_result`.
    pub status: String,
    /// The line is one shard of a split job, or the split job as its shards
    /// together (`plan_task` is then the job's id in the plan, and `task_id`
    /// its first shard).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub part: Option<Part>,
    /// Why the job did not run, or what is wrong with its shards together.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skipped: Option<String>,
    /// Why the task could not be run at all (it was cancelled before it was
    /// placed, with this reason). For a split job: what is wrong with its
    /// shards together (a failed or missing test, a shard without a result).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// A shard whose split job has a line of its own: the status counts
    /// the job, not its shards too.
    #[serde(skip)]
    pub superseded: bool,
    /// The job did not run in this run: an earlier run passed it with the
    /// same inputs ([`crate::ci::reuse::unit_key`]), and this is its line
    /// there.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reused_from: Option<RunId>,
}

/// A unit of the plan an earlier run passed with the same inputs
/// ([`crate::ci::reuse::unit_verdict`]): it is not run, and its lines are
/// those of `run`.
#[derive(Debug, Clone)]
pub struct ReusedUnit {
    pub run: RunId,
    /// Its tasks of the plan (a split job by its shards).
    pub tasks: Vec<String>,
    /// Its tasks as the status of a run names them
    /// ([`crate::ci::reuse::report_ids`]).
    pub report: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct CiReport {
    #[serde(flatten)]
    pub report: Report,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan_digest: Option<Digest>,
    pub jobs: Vec<JobLine>,
    /// The GitHub status of the run: what was computed and what became of
    /// the post, kept apart. A post that failed changes nothing else here.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub github_status: Option<crate::ci::status::Record>,
    /// The run is an earlier one that passed with the same inputs
    /// ([`crate::ci::reuse`]): it was reported again and nothing ran.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub reused: bool,
}

/// What the key of a run holds of `belt` itself: its version and, for builds
/// between releases that share it, the size and change time of this
/// binary, as local-ci keys its results. A binary that cannot be read gives
/// the version alone.
fn belt_identity() -> String {
    let binary = std::env::current_exe()
        .and_then(|path| path.metadata())
        .map(|meta| {
            let changed = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or(0, |d| d.as_nanos());
            format!(" {} {changed}", meta.len())
        })
        .unwrap_or_default();
    format!("{}{binary}", env!("CARGO_PKG_VERSION"))
}

/// What a submission of `ci` came to.
enum Submitted {
    /// The run was queued.
    Queued(Receipt),
    /// A run with the same inputs passed before ([`crate::ci::reuse`]):
    /// nothing was queued, and the capture of the new run was given up.
    Reused(RunId),
    /// Earlier runs passed every unit of the plan with the same inputs
    /// ([`crate::ci::reuse::unit_verdict`]), but no one run the whole plan:
    /// nothing was queued, and the capture of the new run was given up.
    ReusedUnits(Vec<ReusedUnit>),
}

fn invalid(message: impl Into<String>) -> ApiError {
    ApiError::new(ErrorCode::InvalidInput, message)
}

/// What a line of a split job is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Part {
    Shard,
    Job,
}

pub mod direct;
pub mod failure;
pub mod junit;
mod lines;
pub use lines::render_jobs;

pub(crate) fn matrix_spread(env: &[(String, String)]) -> bool {
    env.iter()
        .any(|(name, value)| name == "BELT_CI_SPREAD_MATRIX" && value == "1")
}

/// A matrix variant reserves one slot shared by every worker running this job.
fn matrix_admission(
    plan: &local_ci::FrozenPlan,
    task: &local_ci::dag::ExecutionTask,
) -> Result<Option<crate::coordinator::MatrixAdmission>, ApiError> {
    use local_ci::dag::NodeKind;
    let Some(variant) = &task.variant else {
        return Ok(None);
    };
    let group = plan
        .graph
        .nodes
        .iter()
        .find(|node| node.id == variant.group)
        .ok_or_else(|| invalid(format!("missing matrix group for task {}", task.id)))?;
    let NodeKind::MatrixGroup {
        variants,
        max_parallel,
        ..
    } = &group.kind
    else {
        return Err(invalid(format!(
            "invalid matrix group for task {}",
            task.id
        )));
    };
    let limit = max_parallel.unwrap_or(variants.len());
    let max_parallel = u32::try_from(limit)
        .ok()
        .and_then(std::num::NonZeroU32::new)
        .ok_or_else(|| invalid(format!("invalid matrix parallelism for task {}", task.id)))?;
    Ok(Some(crate::coordinator::MatrixAdmission {
        spread: plan
            .workflows
            .iter()
            .find(|w| w.file == task.workflow)
            .and_then(|w| task.jobs.first().and_then(|id| w.job(id)))
            .is_some_and(|job| matrix_spread(&job.env)),
        group: group.id.clone(),
        max_parallel,
    }))
}

/// The tasks of `plan` as they are queued: one spec per task, in plan order.
/// A task that depends on another waits (`hold`) and has no inputs yet.
pub fn task_specs(
    plan: &local_ci::FrozenPlan,
    plan_digest: &Digest,
    manifest_digest: &Digest,
    requirements: &crate::toolchain::capability::ExecutionRequirements,
    command_timeout_ms: Option<u64>,
) -> Result<Vec<(String, TaskSpec)>, ApiError> {
    if let Some(why) = crate::ci::advance::unsupported(plan) {
        return Err(invalid(format!("this plan cannot be run yet: {why}")));
    }
    if plan.tasks.is_empty() {
        return Err(invalid(
            "the plan has no task: no workflow has a job to run",
        ));
    }
    let local_plan = plan.to_plan();
    for workflow in 0..plan.workflows.len() {
        if let Some(reason) = local_ci::artifact_io::workflow_refusal(&local_plan, workflow) {
            return Err(invalid(reason));
        }
    }
    let distributed_matrix = plan
        .tasks
        .iter()
        .any(|t| t.variant.is_some() || t.dynamic_matrix);
    let no_inputs = serde_json::to_value(local_ci::TaskInputs::default())
        .map_err(|e| invalid(e.to_string()))?;
    let planner = local_ci::demand::DemandPlanner::new(plan);
    plan.tasks
        .iter()
        .map(|task| {
            let demand = planner
                .recipe(task)
                .and_then(|recipe| planner.demand(task, &recipe))
                .map_err(|e| invalid(format!("task `{}`: {e:#}", task.id)))?;
            // What the setup steps of the task's jobs install is required of
            // its worker (spec 22.1).
            let mut requirements = requirements.clone();
            let setup = crate::ci::setup_tools::of_task(plan, task);
            requirements.requires.extend(setup.requires);
            // Its service containers and job containers need an engine
            // that answers (the worker's sweeps remove what a lost
            // supervisor left).
            if !task.services.is_empty() || crate::ci::setup_tools::runs_in_a_container(plan, task)
            {
                requirements
                    .requires
                    .push(crate::toolchain::capability::Requirement::Feature(
                        crate::toolchain::capability::DOCKER_ENGINE_FEATURE.into(),
                    ));
            }
            requirements.requires.sort();
            requirements.requires.dedup();
            requirements
                .validate()
                .map_err(|e| invalid(format!("task `{}`: {e}", task.id)))?;
            let skipped_on = crate::ci::timing::skipped_on(&planner, task, &demand)
                .map_err(|e| invalid(e.to_string()))?;
            let scope = crate::ci::timing::task_scope(plan, &task.id);
            let spec = TaskSpec {
                ci: Some(CiSpec {
                    skipped_on,
                    history_keys: crate::ci::timing::keys(&demand, &scope),
                    duration_key: Some(scope),
                    depends_on: task.depends_on.clone(),
                    repository: plan
                        .source
                        .pinned
                        .as_ref()
                        .and_then(|p| p.repository_id.clone()),
                    dynamic_origin: task.dynamic_matrix,
                    core_outcome: None,
                    matrix: matrix_admission(plan, task)?,
                    shard_retry_forbidden: false,
                    shard_preferred_worker: None,
                    task: CiTask {
                        verify_shard_version: false,
                        artifact_workflow: plan
                            .workflows
                            .iter()
                            .find(|w| w.file == task.workflow)
                            .filter(|w| {
                                w.jobs
                                    .iter()
                                    .filter(|j| task.jobs.contains(&j.id))
                                    .flat_map(|j| &j.steps)
                                    .filter_map(|s| s.uses.as_deref())
                                    .any(|u| local_ci::artifact::parse_uses(u).is_some())
                            })
                            .map(|w| w.file.clone()),
                        dispatch: None,
                        plan_digest: plan_digest.clone(),
                        task_id: task.id.clone(),
                        inputs: no_inputs.clone(),
                    },
                    hold: distributed_matrix || !task.depends_on.is_empty(),
                    steps: u32::try_from(demand.nodes.len()).unwrap_or(u32::MAX),
                    unrunnable: None,
                    unplaceable: None,
                    shard_group: crate::ci::shards::group_of(plan, task)
                        .map(|group| group.id.clone()),
                    joined: false,
                    join_failure: None,
                    rerun: false,
                    result_key: None,
                    unit_key: None,
                }),
                toolchains: None,
                requirements,
                in_place: false,
                local: false,
                setup: None,
                plan_digest: plan_digest.clone(),
                manifest_digest: manifest_digest.clone(),
                commands: Vec::new(),
                command_timeout_ms,
                deadline_ms: None,
                resource_wait_timeout_ms: None,
                has_secret_bundle: false,
                artifacts: Vec::new(),
                outputs: Vec::new(),
            };
            Ok((task.id.clone(), spec))
        })
        .collect()
}

/// Each task of `specs` (in the order of `plan`'s tasks) with its own
/// workspace preparation (spec 22.1): a [`Requirement::Prepare`] for each
/// tool it runs and a [`Requirement::SkipPreset`] for each preset it leaves
/// out, from [`crate::ci::setup_tools::task_preparation`].
///
/// [`Requirement::Prepare`]: crate::toolchain::capability::Requirement::Prepare
/// [`Requirement::SkipPreset`]: crate::toolchain::capability::Requirement::SkipPreset
pub(crate) fn with_preparation(
    specs: &mut [(String, TaskSpec)],
    plan: &local_ci::FrozenPlan,
    prepare: &crate::workspace::prepare_tools::PrepareTools,
    configured: &crate::toolchain::capability::ExecutionRequirements,
) -> Result<(), ApiError> {
    use crate::toolchain::capability::Requirement;
    for ((id, spec), task) in specs.iter_mut().zip(&plan.tasks) {
        let prepared = crate::ci::setup_tools::task_preparation(prepare, plan, task, configured);
        let mut requirements = spec
            .requirements
            .clone()
            .with_prepare(&prepared.tools)
            .map_err(|e| invalid(format!("task `{id}`: {e}")))?;
        requirements
            .requires
            .extend(prepared.skip.into_iter().map(Requirement::SkipPreset));
        requirements.requires.sort();
        requirements.requires.dedup();
        requirements
            .validate()
            .map_err(|e| invalid(format!("task `{id}`: {e}")))?;
        spec.requirements = requirements;
    }
    Ok(())
}

/// The requirements every task of a CI run starts from: the configured ones,
/// and [`crate::toolchain::capability::ORIGIN_BASE_FEATURE`] when the source
/// records an origin base (an older worker cannot verify its manifest).
pub(crate) fn source_requirements(
    configured: &crate::toolchain::capability::ExecutionRequirements,
    origin_base: bool,
) -> crate::toolchain::capability::ExecutionRequirements {
    use crate::toolchain::capability::{Requirement, ORIGIN_BASE_FEATURE};
    let mut out = configured.clone();
    if origin_base {
        out.requires
            .push(Requirement::Feature(ORIGIN_BASE_FEATURE.into()));
        out.requires.sort();
        out.requires.dedup();
    }
    out
}

/// The requirements of a plain command: the configured ones, with every
/// tool the workspace's preparation runs (spec 22.1).
pub(crate) fn run_requirements(
    configured: crate::toolchain::capability::ExecutionRequirements,
    prepare: &crate::workspace::prepare_tools::PrepareTools,
) -> Result<crate::toolchain::capability::ExecutionRequirements, ApiError> {
    configured.with_prepare(&prepare.tools).map_err(invalid)
}

/// The notices of the setup tools of every task of `plan`, each once.
pub(crate) fn setup_notices(plan: &local_ci::FrozenPlan) -> Vec<String> {
    let mut all: Vec<String> = Vec::new();
    for task in &plan.tasks {
        for notice in crate::ci::setup_tools::of_task(plan, task).notices {
            if !all.contains(&notice) {
                all.push(notice);
            }
        }
    }
    all
}

/// The setup tool requirements of `requirements`: what a setup step of the
/// task's jobs installs or adds.
pub(crate) fn setup_requirements(
    requirements: &crate::toolchain::capability::ExecutionRequirements,
) -> crate::toolchain::capability::ExecutionRequirements {
    use crate::toolchain::capability::Requirement;
    crate::toolchain::capability::ExecutionRequirements {
        profile: None,
        requires: requirements
            .requires
            .iter()
            .filter(|r| matches!(r, Requirement::Setup(_) | Requirement::Component(_)))
            .cloned()
            .collect(),
    }
}

/// What the owner is asked of one task before it is queued: its setup tools,
/// the presets its preparation skips, and the tools its preparation runs that
/// its own resolved bundle does not serve (the same rule as the submit of a
/// plain command, `submit::unserved_preparation`, and as placement).
pub(crate) fn placement_requirements(
    requirements: &crate::toolchain::capability::ExecutionRequirements,
    bundle: Option<&crate::toolchain::contract::FrozenBundle>,
) -> crate::toolchain::capability::ExecutionRequirements {
    use crate::toolchain::capability::{is_placement_feature, prepare_served, Requirement};
    let mut out = setup_requirements(requirements);
    out.requires.extend(
        requirements
            .requires
            .iter()
            .filter(|r| match r {
                Requirement::SkipPreset(_) => true,
                Requirement::Feature(name) => is_placement_feature(name),
                Requirement::Prepare(name) => !prepare_served(name, bundle),
                _ => false,
            })
            .cloned(),
    );
    out.requires.sort();
    out
}

/// Asks the owner, once for each set of setup tools and preparation tools
/// (spec 22.1), whether some worker has them; a task no worker serves is
/// marked unplaceable with the reason.
async fn check_setup_tools(
    owner: &super::resident::Client,
    specs: &mut [(String, TaskSpec)],
) -> Result<(), ApiError> {
    let mut answers: Vec<(
        crate::toolchain::capability::ExecutionRequirements,
        Option<String>,
    )> = Vec::new();
    for (_, spec) in specs.iter_mut() {
        let setup = placement_requirements(&spec.requirements, spec.toolchains.as_ref());
        if setup.is_empty() {
            continue;
        }
        let refused = match answers.iter().find(|(asked, _)| *asked == setup) {
            Some((_, refused)) => refused.clone(),
            None => {
                let refused = super::submit::ask_preparation(owner, &setup).await?;
                answers.push((setup, refused.clone()));
                refused
            }
        };
        if let (Some(why), Some(ci)) = (refused, spec.ci.as_mut()) {
            if ci.unplaceable.is_none() {
                ci.unplaceable = Some(why);
            }
        }
    }
    Ok(())
}

/// Every task of the run carries its own frozen toolchain selection:
/// `toolchains` is in the order of the plan's tasks, as `specs` is.
pub(crate) fn with_toolchains(
    specs: &mut [(String, TaskSpec)],
    toolchains: Vec<super::submit::Selection>,
) {
    for ((_, spec), selection) in specs.iter_mut().zip(toolchains) {
        match selection {
            Ok(bundle) => spec.toolchains = bundle,
            // No requirement is not what the task requires: it keeps none,
            // carries the refusal, and is never placed (spec 22.1).
            Err(refused) => {
                spec.toolchains = None;
                if let Some(ci) = spec.ci.as_mut() {
                    ci.unplaceable = Some(refused.message);
                }
            }
        }
    }
}

pub async fn submit(
    context: Context,
    revision: Option<String>,
    all: bool,
    base: Option<String>,
    run_id: RunId,
) -> Result<Receipt, ApiError> {
    match submit_or_reuse(context, revision, all, base, run_id, None).await? {
        Submitted::Queued(receipt) => Ok(receipt),
        Submitted::Reused(_) | Submitted::ReusedUnits(_) => {
            unreachable!("a submission that looks for no reuse queues")
        }
    }
}

/// Submit the run, or, when `reuse` is `Some(no_cache)` and the run is not
/// excluded from reuse ([`crate::ci::reuse::excluded`]), find an earlier run
/// with the same inputs that passed and queue nothing.
async fn submit_or_reuse(
    context: Context,
    revision: Option<String>,
    all: bool,
    base: Option<String>,
    run_id: RunId,
    reuse: Option<bool>,
) -> Result<Submitted, ApiError> {
    let (state, run) = (context.state_dir().to_owned(), run_id.clone());
    let result = submit_run(context, revision, all, base, run_id, reuse).await;
    match &result {
        // A submission that failed or was refused will not be sent again.
        Err(error) => super::input::give_up_after(state, run, error).await,
        // Nor one that another run stands for.
        Ok(Submitted::Reused(_)) => super::input::give_up_now(state, run).await,
        // Its capture decides the GitHub status of the units reused, and
        // is given up after ([`reused_units`]).
        Ok(Submitted::ReusedUnits(_) | Submitted::Queued(_)) => {}
    }
    result
}

/// The run of `source` submitted with `key` that stands for the new run:
/// the runs are looked at newest first, as `ci status` decides them, and the
/// first that passed is taken unless a newer one failed, ended in error or
/// cannot be read ([`crate::ci::reuse::verdict`]). A store that cannot be
/// read reuses nothing either: the run runs.
async fn find_passed(
    context: &Context,
    source: &SourceId,
    key: &Digest,
    plan: &local_ci::FrozenPlan,
) -> Option<RunId> {
    let spec = context.bootstrap.clone();
    let (source, key) = (source.clone(), key.clone());
    let tasks: Vec<String> = plan.tasks.iter().map(|task| task.id.clone()).collect();
    tokio::task::spawn_blocking(move || {
        let store = super::bootstrap::read_only_store(&spec).ok()?;
        let runs = store
            .ci_runs_with_result_key(&source, &key, crate::ci::reuse::CANDIDATES)
            .ok()?;
        for run in runs {
            use crate::ci::reuse::Verdict;
            // A run that cannot be read may be a failure whose results are
            // gone: no older pass is taken over it.
            let Ok((end, expected, jobs)) =
                super::status_post::standing(&store, &spec.state_dir, &run)
            else {
                return None;
            };
            let names: Vec<&str> = expected.iter().map(String::as_str).collect();
            match crate::ci::reuse::verdict(end.computed(&names, &jobs), &expected, &tasks) {
                Verdict::Reuse => return Some(run),
                Verdict::Stop => return None,
                Verdict::Next => {}
            }
        }
        None
    })
    .await
    .ok()
    .flatten()
}

/// `plan` without the tasks of the units `reused`, kept as the plan the run
/// is queued with, and `specs` without their tasks and naming the plan that
/// is left. When the plan cannot be cut (a task left needs one that is
/// gone), nothing is left out and every unit runs.
async fn leave_out(
    context: &Context,
    plan: local_ci::FrozenPlan,
    digest: Digest,
    specs: &mut Vec<(String, TaskSpec)>,
    reused: Vec<ReusedUnit>,
) -> Result<(local_ci::FrozenPlan, Digest, Vec<ReusedUnit>), ApiError> {
    let gone: std::collections::BTreeSet<String> = reused
        .iter()
        .flat_map(|unit| unit.tasks.iter().cloned())
        .collect();
    let Some(rest) = crate::ci::reuse::without(&plan, &gone).filter(|_| !gone.is_empty()) else {
        return Ok((plan, digest, Vec::new()));
    };
    let state = context.state_dir().to_owned();
    let kept = rest.clone();
    let (digest, _) =
        tokio::task::spawn_blocking(move || crate::ci::advance::keep_plan(&state, &kept))
            .await
            .map_err(|e| invalid(e.to_string()))?
            .map_err(|e| invalid(format!("cannot keep the frozen plan: {e}")))?;
    specs.retain(|(id, _)| !gone.contains(id));
    for (_, spec) in specs.iter_mut() {
        spec.plan_digest = digest.clone();
        if let Some(ci) = &mut spec.ci {
            ci.task.plan_digest = digest.clone();
        }
    }
    Ok((rest, digest, reused))
}

/// A unit of the plan (indices into its tasks) and its key, if it has one.
type KeyedUnit = (Vec<usize>, Option<Digest>);

/// A unit of the plan that may be reused: its tasks, as [`ReusedUnit`] has
/// them, and its key.
struct Candidate {
    tasks: Vec<String>,
    report: Vec<String>,
    key: Digest,
}

/// What `run` says of `unit` ([`crate::ci::reuse::unit_verdict`]), read as
/// `ci status` reads it; `Err` when it cannot be read.
fn unit_standing(
    store: &crate::storage::CoordinatorStore,
    state_dir: &std::path::Path,
    run: &RunId,
    unit: &ReusedUnit,
) -> Result<crate::ci::reuse::Verdict, String> {
    let (end, expected, jobs) =
        super::status_post::standing(store, state_dir, &unit.run).map_err(|e| e.message)?;
    debug_assert_eq!(run, &unit.run);
    let lines: Vec<(&str, &str)> = jobs
        .iter()
        .map(|line| (line.plan_task.as_str(), line.status.as_str()))
        .collect();
    // What the lines do not say: an attempt of the unit that did not
    // succeed, a collection that did not complete, a split job that failed.
    let rows = store.ci_run_tasks(&unit.run).map_err(|e| e.to_string())?;
    let failed = rows.iter().any(|row| {
        let Some(ci) = serde_json::from_value::<TaskSpec>(row.spec.clone())
            .ok()
            .and_then(|spec| spec.ci)
        else {
            return false;
        };
        let attempt = row.attempt.as_ref();
        // A shard a discovery split a task of the unit into is of the unit.
        let of_unit = unit.tasks.contains(&ci.task.task_id)
            || ci
                .shard_group
                .as_ref()
                .is_some_and(|group| unit.tasks.contains(group) || unit.report.contains(group));
        of_unit
            && (ci.join_failure.is_some()
                || attempt
                    .and_then(|a| a.termination.as_ref())
                    .is_some_and(|t| t.outcome() != crate::state::Outcome::Succeeded)
                || attempt
                    .and_then(|a| a.collection.as_deref())
                    .is_some_and(|verdict| verdict != "complete"))
    });
    Ok(crate::ci::reuse::unit_verdict(
        end.clean(),
        failed,
        &expected,
        &lines,
        &unit.report,
    ))
}

/// For each of `candidates`, the run that stands for it: the runs with its
/// key are looked at newest first, and the first that passed it is taken
/// unless a newer one failed it or cannot be read
/// ([`crate::ci::reuse::unit_verdict`]). A store that cannot be read reuses
/// nothing.
async fn find_passed_units(context: &Context, candidates: Vec<Candidate>) -> Vec<ReusedUnit> {
    let spec = context.bootstrap.clone();
    tokio::task::spawn_blocking(move || {
        use crate::ci::reuse::Verdict;
        let Ok(store) = super::bootstrap::read_only_store(&spec) else {
            return Vec::new();
        };
        let keys: Vec<Digest> = candidates.iter().map(|c| c.key.clone()).collect();
        let since = crate::platform::clock::wall_ms().saturating_sub(crate::ci::reuse::UNIT_TTL_MS);
        let Ok(found) = store.ci_runs_with_unit_keys(&keys, since, crate::ci::reuse::CANDIDATES)
        else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for (candidate, (_, runs)) in candidates.into_iter().zip(found) {
            for run in runs {
                let unit = ReusedUnit {
                    run: run.clone(),
                    tasks: candidate.tasks.clone(),
                    report: candidate.report.clone(),
                };
                // A run that cannot be read may be a failure whose results
                // are gone: no older pass is taken over it.
                match unit_standing(&store, &spec.state_dir, &run, &unit) {
                    Ok(Verdict::Reuse) => {
                        out.push(unit);
                        break;
                    }
                    Ok(Verdict::Next) => {}
                    Ok(Verdict::Stop) | Err(_) => break,
                }
            }
        }
        out
    })
    .await
    .unwrap_or_default()
}

/// The units of `plan` with their keys, each task's spec (in `specs`, in the
/// order of the plan's tasks) marked with the key of its unit; a unit that
/// runs a volatile check ([`crate::ci::reuse::volatile`]) has none. No unit
/// when the plan is not reused unit by unit
/// ([`crate::ci::reuse::unit_reuse_applies`]).
fn key_units(
    plan: &local_ci::FrozenPlan,
    specs: &mut [(String, TaskSpec)],
    manifest: &crate::source::SourceManifest,
    origin_base: &serde_json::Value,
    project: &str,
) -> Result<Vec<KeyedUnit>, ApiError> {
    let aligned = specs.len() == plan.tasks.len()
        && specs
            .iter()
            .zip(&plan.tasks)
            .all(|((id, _), task)| *id == task.id);
    if !aligned || !crate::ci::reuse::unit_reuse_applies(plan) {
        return Ok(Vec::new());
    }
    let key_error = |e: serde_json::Error| invalid(format!("cannot key a unit of the run: {e}"));
    // What the source is besides its files, and the base its jobs see
    // (`github.base_ref`, `origin/<base>`).
    let rest = serde_json::json!({
        "submodules": manifest.submodules,
        "lfs": manifest.lfs,
        "canonical": manifest.canonical,
        "cwd": manifest.cwd_relative,
        "base": manifest.base,
        "merge_base": manifest.merge_base,
        "origin_base": origin_base,
        "plan_base": plan.source.base,
        "base_branch": plan.source.pinned.as_ref().map(|p| &p.base_branch),
    });
    let mut out = Vec::new();
    for unit in crate::ci::reuse::units(plan) {
        let workflow = &plan.tasks[unit[0]].workflow;
        let spec = plan.workflows.iter().find(|spec| &spec.file == workflow);
        let jobs: Vec<String> = unit
            .iter()
            .flat_map(|&i| plan.tasks[i].jobs.iter().cloned())
            .collect();
        // A check whose result changes without the code is never reused.
        if spec.is_none_or(|spec| crate::ci::reuse::volatile(spec, &jobs)) {
            out.push((unit, None));
            continue;
        }
        // A unit of more than one workflow reads the whole source.
        let single = unit.iter().all(|&i| &plan.tasks[i].workflow == workflow);
        let scope = spec.filter(|_| single).and_then(crate::ci::reuse::scope);
        let inputs = crate::ci::reuse::inputs(
            scope,
            &plan.config.workflow_dirs,
            manifest.source_id.as_str(),
            &manifest.object_manifest.entries,
            &rest,
        )
        .map_err(key_error)?;
        let key =
            crate::ci::reuse::unit_key(&belt_identity(), project, plan, &unit, specs, &inputs)
                .map_err(key_error)?;
        for &i in &unit {
            if let Some(ci) = &mut specs[i].1.ci {
                ci.unit_key = Some(key.clone());
            }
        }
        out.push((unit, Some(key)));
    }
    Ok(out)
}

async fn submit_run(
    context: Context,
    revision: Option<String>,
    all: bool,
    base: Option<String>,
    run_id: RunId,
    reuse: Option<bool>,
) -> Result<Submitted, ApiError> {
    let requirements = crate::toolchain::capability::ExecutionRequirements::parse(
        context.config.profile.value.clone(),
        &context.config.requires.value,
    )
    .map_err(invalid)?;
    let timeout = context
        .config
        .timeout_seconds
        .value
        .map(|s| {
            s.checked_mul(1000)
                .ok_or_else(|| invalid("command timeout overflow"))
        })
        .transpose()?;
    let owner = context
        .owner()
        .await
        .map_err(|e| ApiError::new(ErrorCode::CommunicationUnknown, e.to_string()))?;
    let (frozen_context, frozen_run) = (context.clone(), run_id.clone());
    let configured = requirements.clone();
    super::input::capture_begins(&run_id);
    // Blocking source IO keeps its own ownership when this future is dropped.
    let frozen = tokio::task::spawn_blocking(move || -> Result<_, ApiError> {
        let (context, run_id) = (frozen_context, frozen_run);
        // The source alone, as a GitHub Actions job sees it: what a command
        // would carry as secret files is left out (spec 22.3).
        let (captured, left_out) =
            super::input::capture_ci(&context, &run_id, revision.as_deref(), base.as_deref())?;
        refuse_secret_files(&captured.manifest.secret_files)?;
        let manifest = super::input::source_manifest(&context, &run_id)?;
        let (store, guard) = crate::source::SourceStore::open_capture(context.state_dir())
            .map_err(|error| {
                if error.is::<crate::source::retention::ForegroundBusy>() {
                    crate::source::classify::api_error_of(&error)
                } else {
                    invalid(error.to_string())
                }
            })?;
        let prepare = crate::toolchain::snapshot::read_captured_prepare_tools(&store, &manifest)
            .map_err(|e| invalid(format!("cannot read how the workspace is prepared: {e}")))?;
        let (plan, policies) = super::planning::freeze_selected(
            &store,
            &manifest,
            all,
            base.as_deref(),
            captured.changed_files.clone(),
            &context.ci_selection,
        )?;
        let (plan_digest, _) = crate::ci::advance::keep_plan(context.state_dir(), &plan)
            .map_err(|e| invalid(format!("cannot keep the frozen plan: {e}")))?;
        let source = source_requirements(&configured, manifest.origin_base.is_some());
        let origin_base = serde_json::to_value(&manifest.origin_base)
            .map_err(|e| invalid(format!("cannot read the base of the source: {e}")))?;
        Ok((
            captured,
            left_out,
            plan,
            plan_digest,
            policies,
            guard,
            prepare,
            (source, origin_base),
        ))
    })
    .await
    .map_err(|e| invalid(e.to_string()))?;
    let (captured, left_out, plan, plan_digest, policies, guard, prepare, (source, origin_base)) =
        frozen?;
    let source_id = captured.manifest.source_id.clone();
    let manifest_digest = Digest::parse(&captured.manifest.manifest_digest)
        .or_else(|_| Digest::parse(&format!("sha256:{}", captured.manifest.manifest_digest)))
        .map_err(|e| invalid(e.to_string()))?;
    let mut specs = task_specs(&plan, &plan_digest, &manifest_digest, &source, timeout)?;
    // Each task prepares the presets it sets up, and the tools those run are
    // required of its worker (spec 22.1).
    with_preparation(&mut specs, &plan, &prepare, &requirements)?;
    let task_requirements: Vec<_> = specs.iter().map(|(_, s)| s.requirements.clone()).collect();
    // Frozen once for the run: the declarations a plain command of this
    // source would freeze, and for each task the `setup-*` inputs of its own
    // jobs. Every task carries its bundle, and the worker activates it
    // before the job's steps.
    let (toolchains, notices) = super::submit::freeze_resolved_tasks(
        &context,
        &owner,
        &captured.manifest,
        &manifest_digest,
        &requirements,
        &task_requirements,
        &plan,
        guard,
    )
    .await?;
    with_toolchains(&mut specs, toolchains);
    // A task whose setup steps install what no worker has is never placed,
    // with the reason (spec 22.1); the other tasks of the run still run.
    check_setup_tools(&owner, &mut specs).await?;
    // The tasks are what the run is submitted with now: before discovery
    // stages them on the members at hand, which differ from run to run.
    let result_key = crate::ci::reuse::key(&belt_identity(), source_id.as_str(), &specs)
        .map_err(|e| invalid(format!("cannot key the run: {e}")))?;
    let project = {
        use std::os::unix::ffi::OsStrExt;
        let root = context.repo_root.as_deref().unwrap_or(&context.cwd);
        captured
            .manifest
            .repository_id
            .clone()
            .unwrap_or_else(|| Digest::of_bytes(root.as_os_str().as_bytes()).to_string())
    };
    // Each task carries the key of its unit, whether or not this run looks
    // for one that passed: a later run may reuse it.
    let units = key_units(
        &plan,
        &mut specs,
        &captured.manifest,
        &origin_base,
        &project,
    )?;
    let candidates = |listed: &[String]| -> Vec<Candidate> {
        units
            .iter()
            .filter(|(unit, _)| !crate::ci::reuse::unit_excluded(listed, &plan, unit))
            .filter_map(|(unit, key)| {
                Some(Candidate {
                    tasks: unit.iter().map(|&i| plan.tasks[i].id.clone()).collect(),
                    report: crate::ci::reuse::report_ids(&plan, unit),
                    key: key.clone()?,
                })
            })
            .collect()
    };
    if let Some(no_cache) = reuse {
        if !crate::ci::reuse::excluded(no_cache, &context.config.no_cache.value, &plan) {
            if let Some(passed) = find_passed(&context, &source_id, &result_key, &plan).await {
                // The run stands for the plan only if no unit of it failed
                // since with the same inputs (in a run of another source).
                let all = candidates(&[]);
                let count = all.len();
                if find_passed_units(&context, all).await.len() == count {
                    return Ok(Submitted::Reused(passed));
                }
            }
        }
    }
    for (_, spec) in &mut specs {
        if let Some(ci) = &mut spec.ci {
            ci.result_key = Some(result_key.clone());
        }
    }
    let (plan, plan_digest, reused) = match reuse {
        Some(false) => {
            let listed = context.config.no_cache.value.clone();
            let reused = find_passed_units(&context, candidates(&listed)).await;
            if !reused.is_empty() && reused.len() == units.len() {
                return Ok(Submitted::ReusedUnits(reused));
            }
            leave_out(&context, plan, plan_digest, &mut specs, reused).await?
        }
        _ => (plan, plan_digest, Vec::new()),
    };
    let notices: Vec<String> = notices.into_iter().chain(setup_notices(&plan)).collect();
    let capacity = context.config.workers.len() + usize::from(context.config.local_worker.value);
    let capacity = capacity.saturating_mul(context.config.max_active_task.value as usize);
    if capacity > 1 {
        let project = crate::ci::discovery::history_project(
            &project,
            &plan,
            &captured.manifest.object_manifest.entries,
        );
        crate::ci::discovery::stage(
            &plan,
            &mut specs,
            capacity,
            context.config.max_active_task.value,
            &project,
            &policies,
        );
    }
    let mut submitted = Vec::with_capacity(specs.len());
    let mut tasks = Vec::with_capacity(specs.len());
    for (plan_task, spec) in specs {
        let task_id = TaskId::generate();
        submitted.push(SubmittedTask {
            task_id: task_id.clone(),
            plan_task,
            waits: spec.ci.as_ref().is_some_and(|ci| ci.hold),
            discovery: spec
                .ci
                .as_ref()
                .is_some_and(|ci| crate::wire::is_discovery_task(&ci.task)),
        });
        tasks.push((task_id, spec));
    }
    let origin = super::run_origin::RunOrigin::of_context(&context).await;
    let reply = owner
        .request(Operation::SubmitCaptured {
            run_id: run_id.clone(),
            source_id: source_id.clone(),
            tasks,
            origin: Some(origin),
        })
        .await
        .map_err(|e| {
            ApiError::new(
                ErrorCode::CommunicationUnknown,
                format!("submit unconfirmed for run {run_id}: {e}"),
            )
        })?;
    match reply {
        Reply::Accepted { run_id: accepted } if accepted == run_id => {
            Ok(Submitted::Queued(Receipt {
                schema_version: 1,
                run_id,
                source_id,
                plan_digest,
                tasks: submitted,
                // What the capture warned of, then what the freeze left out.
                warnings: captured.warnings.into_iter().chain(notices).collect(),
                note: left_out_note(left_out),
                reused,
            }))
        }
        Reply::ControlError { error } => Err(error),
        Reply::Error { message } => Err(invalid(message)),
        _ => Err(ApiError::new(
            ErrorCode::CommunicationUnknown,
            "unexpected submit receipt",
        )),
    }
}

/// Submit the run and wait for it, like `exec`: an interrupt cancels the
/// run (every task of it, placed or waiting) and waits for the stop.
/// Unless `no_cache`, a run with the same inputs that passed is reported
/// instead ([`crate::ci::reuse`]).
#[allow(clippy::too_many_arguments)]
pub async fn run(
    context: Context,
    revision: Option<String>,
    all: bool,
    base: Option<String>,
    no_cache: bool,
    signals: &mut mpsc::UnboundedReceiver<()>,
    status: super::github_status::Options,
    poster: std::sync::Arc<dyn super::github_status::Poster>,
) -> Result<CiReport, ApiError> {
    let run_id = RunId::generate();
    let target = Target::Run(run_id.clone());
    let budget = Duration::from_secs(30);
    let submitted = submit_or_reuse(
        context.clone(),
        revision,
        all,
        base,
        run_id.clone(),
        Some(no_cache),
    );
    let (report, receipt) = tokio::select! {biased;
        _ = control::interrupted(signals) => {
            (control::stop_submission(&context, &run_id, signals, budget).await, None)
        }
        submitted = submitted => {
            let receipt = match submitted? {
                Submitted::Queued(receipt) => receipt,
                Submitted::Reused(passed) => {
                    crate::audit::reused(&context.bootstrap, &[passed.to_string()], 1);
                    return reused(context, passed, signals, status, poster).await;
                }
                Submitted::ReusedUnits(units) => {
                    note_reused_units(&context, &units);
                    let state = context.state_dir().to_owned();
                    let reported =
                        reused_units(context, run_id.clone(), units, signals, status, poster)
                            .await;
                    super::input::give_up_now(state, run_id).await;
                    return reported;
                }
            };
            if let Some(note) = &receipt.note {
                eprintln!("note: {note}");
            }
            for unit in &receipt.reused {
                say_reused(unit);
            }
            note_reused_units(&context, &receipt.reused);
            for warning in &receipt.warnings {
                eprintln!("warning: {warning}");
            }
            // While it waits, a task no worker can take is said on stderr.
            let names = receipt
                .tasks
                .iter()
                .map(|task| (task.task_id.clone(), task.plan_task.clone()))
                .collect();
            let workers = context
                .config
                .worker_names(Some(context.bootstrap.worker_id.as_str()));
            let blocked = report_blocked(context.bootstrap.clone(), run_id.clone(), names, workers);
            let observed = {
                let wait = control::wait(&context.bootstrap, target.clone(), signals);
                tokio::pin!(wait);
                tokio::select! {biased;
                    observed = &mut wait => observed?,
                    () = blocked => wait.await?,
                }
            };
            let report = if observed.state == "wait_interrupted" {
                control::cancel_and_stop(&context.bootstrap, target, signals, budget).await
            } else {
                observed
            };
            (report, Some(receipt))
        }
    };
    // Nothing is cancelled from here on: a signal ends belt at once, even
    // while a GitHub status is being posted.
    signals.close();
    let (spec, settled) = (context.bootstrap.clone(), context.clone());
    let end = Ended::of(&report);
    let mut expected = receipt.as_ref().map(|receipt| {
        let tasks = receipt.tasks.iter().filter(|task| !task.discovery);
        tasks.map(|task| task.plan_task.clone()).collect::<Vec<_>>()
    });
    let reused = receipt
        .as_ref()
        .map_or_else(Vec::new, |receipt| receipt.reused.clone());
    let ran = run_id.clone();
    // Decided only here, after the wait: on the parent, from the result of
    // the run and what it collected, with the lines of the units it reused.
    let (executed_digest, jobs, github_status) = tokio::task::spawn_blocking(move || {
        let results = spec.state_dir.join("results");
        let store = super::bootstrap::read_only_store(&spec).map_err(|e| format!("{e:#}"));
        let (executed_digest, mut jobs, _) = store
            .as_ref()
            .map_err(Clone::clone)
            .and_then(|store| job_report(store, &spec.state_dir, &results, &run_id, false))
            .unwrap_or_else(|why| {
                eprintln!("warning: the job report of the run could not be read: {why}");
                Default::default()
            });
        if !reused.is_empty() {
            let store = store?;
            for unit in &reused {
                jobs.extend(reused_lines(&store, &spec.state_dir, &results, unit)?);
                if let Some(expected) = &mut expected {
                    expected.extend(unit.report.iter().cloned());
                }
            }
        }
        let record = expected.map(|expected| {
            let verdict = verdict_of(&settled, &run_id, end, &expected, &jobs, &status);
            let posting = post_status(verdict.decision.clone(), poster.as_ref());
            verdict.record(posting)
        });
        Ok::<_, String>((executed_digest, jobs, record.map(|record| (run_id, record))))
    })
    .await
    .map_err(|e| {
        ApiError::new(
            ErrorCode::Internal,
            format!(
                "the verdict of the run could not be settled, so no GitHub status was posted: {e}"
            ),
        )
    })?
    .map_err(|why| {
        ApiError::new(
            ErrorCode::Internal,
            format!("run {ran} settled, but no GitHub status was posted: {why}"),
        )
    })?;
    let github_status = match github_status {
        Some((run_id, record)) => {
            if let Err(why) = keep_status(&context, run_id, record.clone()).await {
                eprintln!("warning: the status of the run was not recorded: {why}");
            }
            Some(record)
        }
        None => None,
    };
    Ok(CiReport {
        report,
        plan_digest: executed_digest.or_else(|| receipt.map(|receipt| receipt.plan_digest)),
        jobs,
        github_status,
        reused: false,
    })
}

/// Report `run`, an earlier run with the same inputs that passed, as the run
/// of this `ci` (spec 第8章「計算結果のreuse」). Nothing runs and nothing is
/// cancelled. The GitHub status is decided from `run` and posted as this
/// command's options say, like `ci status <run> --post`: a post that was
/// skipped is shown and not kept with `run`, where it would hide the last
/// real attempt.
async fn reused(
    context: Context,
    run_id: RunId,
    signals: &mut mpsc::UnboundedReceiver<()>,
    status: super::github_status::Options,
    poster: std::sync::Arc<dyn super::github_status::Poster>,
) -> Result<CiReport, ApiError> {
    eprintln!(
        "belt ci: reusing run {run_id}: it passed with the same source and plan \
         (--no-cache runs it again)"
    );
    // The run is settled: the wait reads how it ended and returns.
    let report = control::wait(&context.bootstrap, Target::Run(run_id.clone()), signals).await?;
    signals.close();
    if report.state == "wait_interrupted" {
        // Stopped while reading it: said as it is, nothing posted.
        return Ok(CiReport {
            report,
            plan_digest: None,
            jobs: Vec::new(),
            github_status: None,
            reused: true,
        });
    }
    let (spec, settled) = (context.bootstrap.clone(), context.clone());
    let end = Ended::of(&report);
    let read = run_id.clone();
    let (executed_digest, jobs, record, skipped) = tokio::task::spawn_blocking(move || {
        let store = super::bootstrap::read_only_store(&spec).map_err(|e| format!("{e:#}"))?;
        let results = spec.state_dir.join("results");
        let (executed_digest, jobs, split) =
            job_report(&store, &spec.state_dir, &results, &read, false)?;
        let expected = expected_of(row_tasks(&store, &read)?, &split);
        // Read again as the lookup read it (a run being pruned meanwhile is
        // not found): only a run that still passed is reported, and its
        // status posted.
        let (again, strict, lines) =
            super::status_post::standing(&store, &spec.state_dir, &read).map_err(|e| e.message)?;
        let names: Vec<&str> = strict.iter().map(String::as_str).collect();
        let verdict = verdict_of(&settled, &read, end, &expected, &jobs, &status);
        if again.computed(&names, &lines) != crate::ci::status::Computed::Success
            || verdict.computed != crate::ci::status::Computed::Success
        {
            return Err("it no longer reads as passed; run `belt ci --no-cache`".into());
        }
        let skipped = matches!(verdict.decision, crate::ci::status::Decision::Skip(_));
        let posting = post_status(verdict.decision.clone(), poster.as_ref());
        Ok::<_, String>((executed_digest, jobs, verdict.record(posting), skipped))
    })
    .await
    .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?
    .map_err(|why| {
        ApiError::new(
            ErrorCode::Internal,
            format!("the run {run_id} that passed could not be read again: {why}"),
        )
    })?;
    if !skipped {
        if let Err(why) = keep_status(&context, run_id, record.clone()).await {
            eprintln!("warning: the status of the run was not recorded: {why}");
        }
    }
    Ok(CiReport {
        report,
        plan_digest: executed_digest,
        jobs,
        github_status: Some(record),
        reused: true,
    })
}

/// Say on stderr that `unit` is not run: an earlier run passed it.
/// The reuse counter and the audit log: each reused unit counts one.
fn note_reused_units(context: &Context, units: &[ReusedUnit]) {
    let runs: Vec<String> = units.iter().map(|u| u.run.to_string()).collect();
    crate::audit::reused(&context.bootstrap, &runs, units.len() as u64);
}

fn say_reused(unit: &ReusedUnit) {
    eprintln!(
        "belt ci: reusing {} from run {}: it passed with the same inputs \
         (--no-cache runs it again)",
        unit.report.join(", "),
        unit.run
    );
}

/// The lines of `unit` in the run that passed it, read again as the lookup
/// read them: `Err` unless the run still passes the unit.
fn reused_lines(
    store: &crate::storage::CoordinatorStore,
    state_dir: &std::path::Path,
    results: &std::path::Path,
    unit: &ReusedUnit,
) -> Result<Vec<JobLine>, String> {
    let again = unit_standing(store, state_dir, &unit.run, unit).map_err(|why| {
        format!(
            "the jobs reused from run {} cannot be read: {why}",
            unit.run
        )
    })?;
    if again != crate::ci::reuse::Verdict::Reuse {
        return Err(format!(
            "the jobs reused from run {} no longer read as passed; run `belt ci --no-cache`",
            unit.run
        ));
    }
    let (_, lines, _) = job_report(store, state_dir, results, &unit.run, false)?;
    Ok(lines
        .into_iter()
        .filter(|line| {
            unit.tasks.contains(&line.plan_task) || unit.report.contains(&line.plan_task)
        })
        .map(|mut line| {
            line.reused_from = Some(unit.run.clone());
            line
        })
        .collect())
}

/// Report the units `units`, each passed by an earlier run with the same
/// inputs, as the run of this `ci`: nothing runs. The run that passed the
/// most of them is the one reported; the lines are those of each unit in its
/// run, read again. The GitHub status is decided from all of them for the
/// source captured for this `ci` (`run`, which is never queued), so it is
/// posted for the commit at hand, and it is kept with no run: each run
/// reused keeps the status of its own commit.
async fn reused_units(
    context: Context,
    run: RunId,
    units: Vec<ReusedUnit>,
    signals: &mut mpsc::UnboundedReceiver<()>,
    status: super::github_status::Options,
    poster: std::sync::Arc<dyn super::github_status::Poster>,
) -> Result<CiReport, ApiError> {
    for unit in &units {
        say_reused(unit);
    }
    let anchor = units
        .iter()
        .rev()
        .max_by_key(|unit| unit.tasks.len())
        .map(|unit| unit.run.clone())
        .expect("at least one unit is reused");
    let mut report =
        control::wait(&context.bootstrap, Target::Run(anchor.clone()), signals).await?;
    signals.close();
    if report.state == "wait_interrupted" {
        return Ok(CiReport {
            report,
            plan_digest: None,
            jobs: Vec::new(),
            github_status: None,
            reused: true,
        });
    }
    let (spec, settled) = (context.bootstrap.clone(), context.clone());
    let (jobs, record) = tokio::task::spawn_blocking(move || {
        let store = super::bootstrap::read_only_store(&spec).map_err(|e| format!("{e:#}"))?;
        let results = spec.state_dir.join("results");
        let mut jobs = Vec::new();
        let mut expected = Vec::new();
        for unit in &units {
            jobs.extend(reused_lines(&store, &spec.state_dir, &results, unit)?);
            expected.extend(unit.report.iter().cloned());
        }
        let verdict = verdict_of(
            &settled,
            &run,
            Ended::reused_whole(),
            &expected,
            &jobs,
            &status,
        );
        let posting = post_status(verdict.decision.clone(), poster.as_ref());
        Ok::<_, String>((jobs, verdict.record(posting)))
    })
    .await
    .map_err(|e| ApiError::new(ErrorCode::Internal, e.to_string()))?
    .map_err(|why| ApiError::new(ErrorCode::Internal, why))?;
    // Every unit passed, read again: the run reported may have had others
    // that did not, which are not of this plan.
    report.cli_exit_code = 0;
    Ok(CiReport {
        report,
        plan_digest: None,
        jobs,
        github_status: Some(record),
        reused: true,
    })
}

/// How often `belt ci` looks at the waiting tasks of its run.
const BLOCKED_POLL: Duration = Duration::from_secs(2);

/// Print to stderr each task of `run` that is blocked, as
/// [`blocked_notices`] says, and each whose command has made no progress, as
/// [`super::stall_notice::stall_notices`] says, and each that runs unusually long, as
/// [`super::overrun_notice::overrun_notices`] says, and each failure of its
/// input to reach a worker that the resident told the run of, as
/// [`super::delivery_notice::delivery_notice`] says, for as long as it is polled: `belt ci` drops it
/// when the wait ends. A read that fails is tried again at the next poll,
/// with the same reader once one is open, and said once.
async fn report_blocked(
    spec: super::bootstrap::Spec,
    run: RunId,
    names: std::collections::BTreeMap<TaskId, String>,
    workers: crate::config::worker_names::WorkerNames,
) {
    use super::query::{Query, Reader, Response};
    let mut seen = std::collections::BTreeMap::new();
    let mut stalls = std::collections::BTreeMap::new();
    let mut slow = std::collections::BTreeMap::new();
    let mut replaced = std::collections::BTreeMap::new();
    let mut reader: Option<Reader> = None;
    let mut deliveries = DeliveryFailures::default();
    let mut warned = false;
    let mut warn = |why: String| {
        if !std::mem::replace(&mut warned, true) {
            eprintln!("belt ci: cannot read which tasks are blocked ({why}); trying again");
        }
    };
    loop {
        for notice in deliveries.poll(&spec, &run, &workers).await {
            eprintln!("{notice}");
        }
        if reader.is_none() {
            match Reader::open(spec.clone()).await {
                Ok(open) => reader = Some(open),
                Err(e) => warn(e.to_string()),
            }
        }
        if let Some(open) = &reader {
            let mut tasks = Vec::new();
            let mut after = None;
            let complete = loop {
                let query = Query::Tasks {
                    run_id: run.clone(),
                    limit: 32,
                    after,
                };
                match open.query(query).await {
                    Ok(Response::Tasks { page }) => {
                        tasks.extend(page.items);
                        match page.next_cursor.map(|id| TaskId::parse(&id)) {
                            Some(Ok(next)) => after = Some(next),
                            Some(Err(_)) => {
                                warn("a page cursor that is not a task ID".into());
                                break false;
                            }
                            None => break true,
                        }
                    }
                    Ok(_) => {
                        warn("an answer that is not a page of tasks".into());
                        break false;
                    }
                    Err(e) => {
                        warn(e.to_string());
                        break false;
                    }
                }
            };
            if complete {
                for notice in blocked_notices(&mut seen, &tasks, &names, &workers) {
                    eprintln!("{notice}");
                }
                let watched = tasks
                    .iter()
                    .map(|t| watched(t, names.get(&t.task_id).map(String::as_str), &workers))
                    .collect::<Vec<_>>();
                let now = crate::platform::wall_ms();
                for notice in
                    super::stall_notice::stall_notices("belt ci", &mut stalls, &watched, now)
                {
                    eprintln!("{notice}");
                }
                let timed = tasks
                    .iter()
                    .map(|t| timed(t, names.get(&t.task_id).map(String::as_str)))
                    .collect::<Vec<_>>();
                for notice in super::overrun_notice::overrun_notices("belt ci", &mut slow, &timed) {
                    eprintln!("{notice}");
                }
                let lost = tasks
                    .iter()
                    .map(|t| lease_watched(t, names.get(&t.task_id).map(String::as_str)))
                    .collect::<Vec<_>>();
                for notice in super::lease_notice::lease_notices("belt ci", &mut replaced, &lost) {
                    eprintln!("{notice}");
                }
            }
        }
        tokio::time::sleep(BLOCKED_POLL).await;
    }
}

/// The events `source_delivery_failed` of a run as `belt ci` follows them:
/// read from the parent's store, read only (opened once, like the job report
/// at the end), each said once. Not a query of the resident, so a resident
/// that does not write the event is only one that says nothing.
#[derive(Default)]
struct DeliveryFailures {
    store: Option<std::sync::Arc<crate::storage::CoordinatorStore>>,
    after: u64,
    warned: bool,
}
impl DeliveryFailures {
    /// The lines to print now: one for each event written since the last
    /// poll. A read that fails is said once and tried again at the next poll.
    async fn poll(
        &mut self,
        spec: &super::bootstrap::Spec,
        run: &RunId,
        workers: &crate::config::worker_names::WorkerNames,
    ) -> Vec<String> {
        let (store, spec, run, after) = (self.store.clone(), spec.clone(), run.clone(), self.after);
        let read = tokio::task::spawn_blocking(move || {
            let store = match store {
                Some(store) => store,
                None => std::sync::Arc::new(
                    super::bootstrap::read_only_store(&spec).map_err(|e| format!("{e:#}"))?,
                ),
            };
            let events = store
                .run_events_after(&run, super::resident::DELIVERY_FAILED_EVENT, after, 32)
                .map_err(|e| e.to_string())?;
            Ok::<_, String>((store, events))
        })
        .await
        .map_err(|e| e.to_string())
        .and_then(|read| read);
        match read {
            Ok((store, events)) => {
                self.store = Some(store);
                self.after = events.last().map_or(self.after, |e| e.seq);
                events
                    .iter()
                    .map(|e| {
                        let payload = super::workers::names::shown_worker(&e.payload, workers);
                        super::delivery_notice::delivery_notice("belt ci", &payload)
                    })
                    .collect()
            }
            Err(why) if !std::mem::replace(&mut self.warned, true) => vec![format!(
                "belt ci: cannot read whether the source reaches the workers ({why}); trying again"
            )],
            Err(_) => Vec::new(),
        }
    }
}

/// A task as the stall notices read it, its worker by its display name.
pub(crate) fn watched<'a>(
    task: &'a crate::storage::query::Task,
    name: Option<&'a str>,
    workers: &'a crate::config::worker_names::WorkerNames,
) -> super::stall_notice::Watched<'a> {
    let current = task.current_attempt.as_ref();
    super::stall_notice::Watched {
        task_id: &task.task_id,
        name,
        stalled: current
            .and_then(|a| a.stalled.as_ref())
            .map(|s| (s.since_ms, workers.label(s.worker_id.as_str()))),
        ended: current.is_some_and(|a| a.state == crate::state::AttemptState::Terminal),
    }
}

/// A task as the notices of leases that ran out read it.
pub(crate) fn lease_watched<'a>(
    task: &'a crate::storage::query::Task,
    name: Option<&'a str>,
) -> super::lease_notice::Watched<'a> {
    super::lease_notice::Watched {
        task_id: &task.task_id,
        name,
        replaced: task
            .lease_replaced
            .as_ref()
            .map(|r| (r.count, r.last.as_str(), r.next_generation)),
    }
}

/// A task as the notices of unusually slow commands read it.
pub(crate) fn timed<'a>(
    task: &'a crate::storage::query::Task,
    name: Option<&'a str>,
) -> super::overrun_notice::Watched<'a> {
    let current = task.current_attempt.as_ref();
    super::overrun_notice::Watched {
        task_id: &task.task_id,
        name,
        attempt_id: current.map(|a| a.attempt_id.as_str()),
        overrun: current.and_then(|a| a.overrun),
        ended: current.is_some_and(|a| a.state == crate::state::AttemptState::Terminal),
    }
}

/// What a line of a worker's `unmet` says, as a code that does not change
/// with its wording (versions, the worker's own message): what `belt ci`
/// compares to tell whether a blocked task changed.
pub(crate) fn unmet_code(line: &str) -> &'static str {
    use crate::toolchain::capability as c;
    if let Some(refused) = line.strip_prefix("worker refused: ") {
        return match refused {
            c::PROPOSAL_BASELINE_MISMATCH => "refused_baseline_mismatch",
            c::PROPOSAL_BASELINE_UNKNOWN => "refused_baseline_unknown",
            c::PROPOSAL_REQUIREMENTS_MISMATCH => "refused_requirements_mismatch",
            _ if refused.starts_with(c::TOOLCHAIN_UNSERVABLE) => "refused_toolchain_unservable",
            _ if refused.starts_with(c::TOOLCHAIN_UNAVAILABLE) => "refused_toolchain_unavailable",
            _ => "refused_other",
        };
    }
    if line.starts_with(c::DOCKER_ENGINE_FEATURE) {
        "docker_engine"
    } else if line.starts_with(c::ORIGIN_BASE_FEATURE) {
        "origin_base"
    } else if line.starts_with("protocol feature ") {
        "protocol_feature"
    } else if line.starts_with("toolchain ") && line.ends_with(" not answered in time") {
        "toolchain_unanswered"
    } else if line.starts_with("toolchain ") && line.ends_with(" unavailable") {
        "toolchain_unavailable"
    } else if line.starts_with("worker_capabilities_v1 ") {
        "report_unavailable"
    } else {
        "requirement"
    }
}

/// One worker left out of a blocked task, as `belt ci` compares it: the
/// worker, the kind of exclusion, and the [`unmet_code`] of a line.
type BlockedKey = (WorkerId, String, &'static str);

/// What `belt ci` says about the tasks of its run that are blocked: those
/// every worker was left out of for what it lacks, for refusing the task, or
/// for not answering (at least one for one of the first two), and not those
/// that wait for room. Each such task is said with every worker the
/// placement left out and why, when a worker, kind of exclusion or
/// [`unmet_code`] appears that was not said for it yet: wording that varies
/// alone, or one that comes back, is not said again. A task that is no
/// longer blocked is forgotten, so it is said again if it is blocked again.
/// `seen` is what was said, by task; `names` the task of the plan each task
/// is.
pub(crate) fn blocked_notices(
    seen: &mut std::collections::BTreeMap<TaskId, std::collections::BTreeSet<BlockedKey>>,
    tasks: &[crate::storage::query::Task],
    names: &std::collections::BTreeMap<TaskId, String>,
    workers: &crate::config::worker_names::WorkerNames,
) -> Vec<String> {
    let mut notices = Vec::new();
    for task in tasks {
        use crate::scheduler::decide::Exclusion;
        let blocked = task.placement.as_ref().filter(|p| {
            task.unrunnable.is_none()
                && !p.chosen
                && p.excluded.iter().all(|e| {
                    matches!(
                        e.why,
                        Exclusion::CapabilityMismatch
                            | Exclusion::RefusedTask
                            | Exclusion::Unreached
                            | Exclusion::SourcePending
                    )
                })
                && p.excluded.iter().any(|e| {
                    matches!(
                        e.why,
                        Exclusion::CapabilityMismatch | Exclusion::RefusedTask
                    )
                })
        });
        let Some(placement) = blocked else {
            seen.remove(&task.task_id);
            continue;
        };
        let mut lines = Vec::new();
        let mut keys = std::collections::BTreeSet::new();
        for excluded in &placement.excluded {
            let why = serde_json::to_value(excluded.why)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default();
            if excluded.unmet.is_empty() {
                lines.push(format!(
                    "  {}: {why}",
                    workers.label(excluded.worker_id.as_str())
                ));
                keys.insert((excluded.worker_id.clone(), why.clone(), ""));
            }
            for unmet in &excluded.unmet {
                lines.push(format!(
                    "  {}: {unmet}",
                    workers.label(excluded.worker_id.as_str())
                ));
                keys.insert((excluded.worker_id.clone(), why.clone(), unmet_code(unmet)));
            }
        }
        // A member that has not answered may take it: the task waits for it
        // (one every member refuses for good fails instead).
        let waiting: Vec<String> = placement
            .excluded
            .iter()
            .filter(|e| e.why == Exclusion::Unreached)
            .map(|e| workers.label(e.worker_id.as_str()).to_string())
            .collect();
        if !waiting.is_empty() {
            lines.push(format!("  waiting for {} to answer", waiting.join(", ")));
        }
        if placement.truncated {
            lines.push("  (more not shown)".into());
        }
        let said = seen.entry(task.task_id.clone()).or_default();
        if keys.is_subset(said) {
            continue;
        }
        said.extend(keys);
        let name = names.get(&task.task_id).map_or_else(
            || task.task_id.to_string(),
            |n| format!("{n} ({})", task.task_id),
        );
        notices.push(format!("belt ci: {name} is blocked:\n{}", lines.join("\n")));
    }
    notices
}

/// Keep the status with the run, so that `show` says it later. The resident
/// owns the journal; an older one does not know the request and says so.
pub(super) async fn keep_status(
    context: &Context,
    run_id: RunId,
    record: crate::ci::status::Record,
) -> Result<(), String> {
    let owner = context.owner().await.map_err(|e| e.to_string())?;
    let request = Operation::RecordStatus { run_id, record };
    match owner.request(request).await.map_err(|e| e.to_string())? {
        Reply::Accepted { .. } => Ok(()),
        Reply::Error { message } => Err(message),
        Reply::ControlError { error } => Err(error.message),
        _ => Err("unexpected reply".into()),
    }
}

/// How the run ended, as the status of the run reads it: the result of the
/// run that its completion made (`CoordinatorStore::completion`), which the
/// exit code of `ci` and `show` read too. Nothing is judged again here.
#[derive(Debug, Clone, Copy)]
pub struct Ended {
    settled: bool,
    cancel_requested: bool,
    collection_pending: Option<bool>,
    exit_code: i32,
    failed: Option<crate::ci::status::Cause>,
}

/// The failure of a run in the plain values the status decides from.
fn fault(failure: &super::completion::Failure) -> crate::ci::status::Fault {
    use crate::state::{Exit, Outcome};
    let end = failure.termination;
    crate::ci::status::Fault {
        exit_code: failure.exit_code,
        own_exit: end
            .and_then(super::completion::compute_failure)
            .map(|(_, exit)| exit),
        exited: matches!(end.and_then(|t| t.exit()), Some(Exit::Code(code)) if code != 0),
        cancelled: end.is_none_or(|t| t.outcome() == Outcome::Cancelled),
    }
}

impl Ended {
    pub fn of(report: &Report) -> Self {
        let snapshot = report.snapshot.as_ref();
        Self {
            settled: report.state == "settled",
            cancel_requested: report.cancel_requested
                || snapshot.is_some_and(|s| s.cancel_requested),
            collection_pending: report.collection_pending,
            exit_code: report.cli_exit_code,
            failed: snapshot
                .and_then(|s| s.first_compute_failure.as_ref())
                .map(|failure| crate::ci::status::cause(&fault(failure))),
        }
    }

    /// How a run that has not been waited for stands, from what the parent
    /// has recorded of it. `settled` is whether its completion has an exit
    /// code, as `wait` reads it.
    pub fn of_snapshot(snapshot: &super::completion::Snapshot) -> Self {
        Self {
            settled: snapshot.exit_code().is_some(),
            cancel_requested: snapshot.cancel_requested,
            collection_pending: Some(snapshot.collection_pending_tasks > 0),
            exit_code: snapshot.exit_code().unwrap_or(0),
            failed: snapshot
                .first_compute_failure
                .as_ref()
                .map(|failure| crate::ci::status::cause(&fault(failure))),
        }
    }

    /// The run settled with every result collected and no cancel asked for:
    /// what each of its jobs says is final.
    pub(super) fn clean(&self) -> bool {
        self.settled && !self.cancel_requested && self.collection_pending == Some(false)
    }

    /// How a run whose every reused unit was read again as passed stands:
    /// settled, collected and with nothing that failed.
    fn reused_whole() -> Self {
        Self {
            settled: true,
            cancel_requested: false,
            collection_pending: Some(false),
            exit_code: 0,
            failed: None,
        }
    }

    pub(super) fn with<'a>(
        &self,
        expected: &'a [&'a str],
        jobs: &'a [crate::ci::status::Job<'a>],
    ) -> crate::ci::status::RunEnd<'a> {
        crate::ci::status::RunEnd {
            settled: self.settled,
            cancel_requested: self.cancel_requested,
            collection_pending: self.collection_pending,
            exit_code: self.exit_code,
            failed: self.failed,
            expected,
            jobs,
        }
    }

    /// What the run computed, with the tasks that were submitted and the
    /// lines of the run.
    pub fn computed(&self, expected: &[&str], jobs: &[JobLine]) -> crate::ci::status::Computed {
        let lines: Vec<_> = jobs.iter().map(JobLine::status_line).collect();
        crate::ci::status::computed(&self.with(expected, &lines))
    }
}

/// What the status of the run is and whether it may be posted: the one
/// decision the automatic post after `ci` and a post again share.
pub(super) fn verdict_of(
    context: &Context,
    run: &RunId,
    end: Ended,
    expected: &[String],
    jobs: &[JobLine],
    options: &super::github_status::Options,
) -> super::github_status::Verdict {
    let expected: Vec<&str> = expected.iter().map(String::as_str).collect();
    let lines: Vec<_> = jobs.iter().map(JobLine::status_line).collect();
    let end = end.with(&expected, &lines);
    super::github_status::verdict(context, run, &end, options)
}

fn post_status(
    decision: crate::ci::status::Decision,
    poster: &dyn super::github_status::Poster,
) -> crate::ci::status::Posting {
    crate::ci::status::outcome(decision, |post| poster.post(post))
}

/// The tasks of the run now that are not discovery tasks.
fn row_tasks(store: &crate::storage::CoordinatorStore, run: &RunId) -> Result<Vec<String>, String> {
    let rows = store.ci_run_tasks(run).map_err(|e| e.to_string())?;
    let specs = rows.iter().filter_map(|row| {
        serde_json::from_value::<TaskSpec>(row.spec.clone())
            .ok()?
            .ci
    });
    Ok(specs
        .filter(|ci| !crate::wire::is_discovery_task(&ci.task))
        .map(|ci| ci.task.task_id)
        .collect())
}

impl JobLine {
    #[cfg(test)]
    fn clone_line(&self) -> JobLine {
        JobLine {
            task_id: self.task_id.clone(),
            plan_task: self.plan_task.clone(),
            job: self.job.clone(),
            status: self.status.clone(),
            part: self.part,
            skipped: self.skipped.clone(),
            reason: self.reason.clone(),
            superseded: self.superseded,
            reused_from: self.reused_from.clone(),
        }
    }

    /// The line as the status decision reads it.
    pub(super) fn status_line(&self) -> crate::ci::status::Job<'_> {
        crate::ci::status::Job {
            plan_task: &self.plan_task,
            status: &self.status,
            counted: !self.superseded,
        }
    }
}

/// How the jobs of a run ended, read from what the parent collected. Reads
/// only; a task that left no result gets one line of its own.
pub fn jobs(spec: &super::bootstrap::Spec, run: &RunId) -> Result<Vec<JobLine>, String> {
    let store = super::bootstrap::read_only_store(spec).map_err(|e| e.to_string())?;
    job_lines(
        &store,
        &spec.state_dir,
        &spec.state_dir.join("results"),
        run,
    )
}

/// What a post again decides from: the tasks the submit receipt named and
/// the lines of the run. A result or the plan that the run recorded and that
/// cannot be read, a join of a split job that cannot be replayed, and a split
/// job without a joined result are errors: posting `error` over the success
/// GitHub holds because a file is gone, or `success` when the join is missing,
/// would not be what the automatic post said.
pub fn strict_report(
    store: &crate::storage::CoordinatorStore,
    state_dir: &std::path::Path,
    results: &std::path::Path,
    run: &RunId,
) -> Result<(Vec<String>, Vec<JobLine>), String> {
    let (_, lines, split) = job_report(store, state_dir, results, run, true)?;
    Ok((expected_of(row_tasks(store, run)?, &split), lines))
}

/// `state_dir` holds the frozen plan of the run. Without it (it is kept as
/// long as the results, a day at least) the lines of a split job are those
/// of its shards alone.
pub fn job_lines(
    store: &crate::storage::CoordinatorStore,
    state_dir: &std::path::Path,
    results: &std::path::Path,
    run: &RunId,
) -> Result<Vec<JobLine>, String> {
    job_report(store, state_dir, results, run, false).map(|(_, lines, _)| lines)
}

/// The result a finished attempt kept, if it kept one. `Err` when it did and
/// the file cannot be read.
fn row_result(
    store: &crate::storage::CoordinatorStore,
    results: &std::path::Path,
    attempt: &crate::ids::AttemptId,
) -> Result<Option<local_ci::WireTaskResult>, String> {
    let kept = store
        .persisted_artifacts(attempt)
        .map_err(|e| e.to_string())?;
    let Some((_, digest)) = kept
        .iter()
        .find(|(name, _)| name == crate::supervisor::ci_task::RESULT_ARTIFACT)
    else {
        return Ok(None);
    };
    crate::ci::advance::read_result(results, attempt, digest).map(Some)
}

/// `strict`: a result or the plan that the run recorded but that cannot be
/// read now (kept "a day at least") is an error, not a task without a result.
fn job_report(
    store: &crate::storage::CoordinatorStore,
    state_dir: &std::path::Path,
    results: &std::path::Path,
    run: &RunId,
    strict: bool,
) -> Result<JobReport, String> {
    let mut lines = Vec::new();
    let rows = store.ci_run_tasks(run).map_err(|e| e.to_string())?;
    let mut by_plan_task = std::collections::BTreeMap::new();
    let mut digest = crate::ci::discovery::active_plan(&rows)
        .map(Digest::parse)
        .transpose()
        .map_err(|e| e.to_string())?;
    let mut joined: Option<(usize, String)> = None;
    for row in &rows {
        let Some(ci) = serde_json::from_value::<TaskSpec>(row.spec.clone())
            .ok()
            .and_then(|spec| spec.ci)
        else {
            continue;
        };
        if !lines::has_lines(&ci.task.inputs) {
            continue;
        }
        by_plan_task.insert(ci.task.task_id.clone(), row);
        digest.get_or_insert_with(|| ci.task.plan_digest.clone());
        let result = match row.attempt.as_ref() {
            None => None,
            Some(attempt) => match row_result(store, results, &attempt.attempt_id) {
                Ok(result) => result,
                Err(why) if strict => {
                    return Err(format!(
                        "the result of task {} cannot be read: {why}",
                        row.task_id
                    ))
                }
                Err(_) => None,
            },
        };
        let ended = match (&result, &row.attempt) {
            (None, Some(attempt)) => attempt
                .termination
                .and_then(|t| lines::ended_without_result(t.outcome())),
            _ => None,
        };
        // A task that left no result says why its attempt ended, when its
        // worker told (the preparation failed, the lease ran out).
        let unrunnable = ci
            .unrunnable
            .clone()
            .or_else(|| match (&result, &row.attempt) {
                (None, Some(attempt)) => store
                    .events_of(&attempt.attempt_id, crate::ci::FAILURE_REASON_EVENT)
                    .ok()
                    .and_then(|events| {
                        events
                            .last()
                            .and_then(|e| e.payload.get("reason")?.as_str().map(str::to_string))
                    }),
                _ => None,
            })
            // An attempt that ended otherwise than succeeding left nothing
            // to read: how it ended says more than the missing result.
            .or_else(|| ended.map(|(_, why)| why.to_string()))
            // A task whose collection closed as `required_missing` says
            // which required output is missing, and why.
            .or_else(|| {
                let attempt = row.attempt.as_ref()?;
                store
                    .events_of(&attempt.attempt_id, crate::ci::COLLECTION_MISSING_EVENT)
                    .ok()?
                    .last()?
                    .payload
                    .get("reason")?
                    .as_str()
                    .map(str::to_string)
            });
        // The first job joined as a failure, for the line it is named on.
        if joined.is_none() {
            joined = ci.join_failure.clone().map(|why| (lines.len(), why));
        }
        lines.extend(lines::row_lines(
            &row.task_id,
            &ci.task.task_id,
            unrunnable.as_deref(),
            // A task no worker could be placed for failed (spec 22.1).
            ci.core_outcome
                .as_deref()
                .or(ci.unplaceable.as_ref().map(|_| "failure"))
                .or(ended.and_then(|(status, _)| status)),
            result,
        ));
    }
    lines::name_join_failure(&mut lines, joined);
    let read = digest.as_ref().map(|digest| {
        let bytes = crate::ci::advance::plan_bytes(state_dir, digest)?;
        serde_json::from_slice::<local_ci::FrozenPlan>(&bytes).map_err(|e| e.to_string())
    });
    let plan = match read {
        Some(Err(why)) if strict => {
            return Err(format!("the frozen plan of the run cannot be read: {why}"))
        }
        read => read.and_then(Result::ok),
    }
    .filter(lines::has_split_job);
    let mut split = Vec::new();
    if let Some(plan) = plan {
        let row_of = |task: &str| by_plan_task.get(task).copied();
        match crate::ci::advance::replay(store, results, &plan, row_of) {
            Ok(progress) => lines::mark_split_jobs(&mut lines, &plan, &progress),
            Err(why) if strict => {
                return Err(format!(
                    "the join of the split jobs cannot be replayed: {}",
                    why.reason()
                ))
            }
            Err(_) => {}
        }
        split = plan
            .shard_groups
            .iter()
            .filter(|group| group.split)
            .map(|group| (group.id.clone(), group.shards.clone()))
            .collect();
        if let Some(job) = strict.then(|| unjoined(&lines, &split)).flatten() {
            return Err(format!("the split job {job} has no joined result"));
        }
    }
    Ok((digest, lines, split))
}

/// A split job: its id (the task of the plan it was submitted as) and its
/// shards.
type SplitGroup = (String, Vec<String>);

/// The digest of the plan the lines are of, the lines, and the split jobs.
type JobReport = (Option<Digest>, Vec<JobLine>, Vec<SplitGroup>);

/// The first split job whose join left no line of its own. The automatic
/// post needs that line (the job was submitted as one task); without it the
/// status cannot be told from what the shards say.
fn unjoined(lines: &[JobLine], split: &[SplitGroup]) -> Option<String> {
    split
        .iter()
        .find(|(id, _)| {
            !lines
                .iter()
                .any(|line| &line.plan_task == id && line.part == Some(Part::Job))
        })
        .map(|(id, _)| id.clone())
}

/// The tasks the submit receipt named, from the tasks of the run now: a
/// shard that discovery made of a task stands for the task it was made of,
/// which is the id of its split job.
fn expected_of(tasks: Vec<String>, split: &[SplitGroup]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for task in tasks {
        let task = split
            .iter()
            .find(|(_, shards)| shards.contains(&task))
            .map_or(task, |(id, _)| id.clone());
        if !out.contains(&task) {
            out.push(task);
        }
    }
    out
}

#[cfg(test)]
mod tests {

    /// A blocked task is said once with every worker and why, again only
    /// when a worker, kind of exclusion or kind of reason appears that was
    /// not said (not when the wording alone varies, or a reason comes back),
    /// and again after it was placeable for a while; other tasks are never
    /// said.
    #[test]
    fn a_blocked_task_is_said_once_and_again_only_when_a_new_reason_appears() {
        use crate::scheduler::decide::{Excluded, Exclusion};
        use crate::storage::query::{PlacementDiagnostics, Task};
        let id = TaskId::generate();
        let out = |worker: &str, why: Exclusion, unmet: &[&str]| Excluded {
            unmet: unmet.iter().map(|u| u.to_string()).collect(),
            worker_id: WorkerId::parse(worker).unwrap(),
            why,
        };
        let waiting = |excluded: Vec<Excluded>| Task {
            unrunnable: None,
            plan_task: None,
            placement: Some(PlacementDiagnostics {
                blocked_reason: None,
                excluded,
                truncated: false,
                chosen: false,
            }),
            in_place: false,
            task_id: id.clone(),
            run_id: RunId::generate(),
            created_at_ms: 0,
            cancel_requested_at_ms: None,
            current_attempt: None,
            lease_replaced: None,
        };
        let names = [(id.clone(), "ci.yml/db".to_string())].into();
        let no_names = crate::config::worker_names::WorkerNames::default();
        let mut seen = Default::default();
        let mismatch =
            |unmet: &str| waiting(vec![out("w-a", Exclusion::CapabilityMismatch, &[unmet])]);
        let docker = mismatch("docker_engine_v1 unavailable");
        // A worker was chosen and the task waits a moment for a source on
        // its way: not blocked, whatever the others lack.
        let mut chosen = waiting(vec![
            out(
                "w-a",
                Exclusion::CapabilityMismatch,
                &["docker_engine_v1 unavailable"],
            ),
            out(
                "w-b",
                Exclusion::SourcePending,
                &["source not delivered yet"],
            ),
        ]);
        chosen.placement.as_mut().unwrap().chosen = true;
        assert!(
            blocked_notices(&mut seen, std::slice::from_ref(&chosen), &names, &no_names).is_empty()
        );
        let first = blocked_notices(&mut seen, std::slice::from_ref(&docker), &names, &no_names);
        assert_eq!(
            first,
            [format!(
                "belt ci: ci.yml/db ({id}) is blocked:\n  w-a: docker_engine_v1 unavailable"
            )]
        );
        assert!(
            blocked_notices(&mut seen, std::slice::from_ref(&docker), &names, &no_names).is_empty()
        );
        let changed = mismatch("worker refused: toolchain unavailable: ResolveRequired (node 21)");
        assert_eq!(
            blocked_notices(&mut seen, std::slice::from_ref(&changed), &names, &no_names).len(),
            1
        );
        // The same kind of refusal in other words, and a reason said before
        // that comes back: nothing new.
        let reworded = mismatch("worker refused: toolchain unavailable: ResolveRequired (node 22)");
        assert!(blocked_notices(&mut seen, &[reworded], &names, &no_names).is_empty());
        assert!(blocked_notices(&mut seen, &[docker], &names, &no_names).is_empty());
        let silent = mismatch("toolchain node=21 not answered in time");
        assert_eq!(
            blocked_notices(&mut seen, std::slice::from_ref(&silent), &names, &no_names).len(),
            1
        );
        let unavailable = mismatch("toolchain node=21 unavailable");
        assert_eq!(
            blocked_notices(
                &mut seen,
                std::slice::from_ref(&unavailable),
                &names,
                &no_names
            )
            .len(),
            1
        );
        assert!(blocked_notices(&mut seen, &[silent, unavailable], &names, &no_names).is_empty());
        // Out for room: not blocked, and forgotten.
        let full = waiting(vec![out("w-a", Exclusion::Full, &[])]);
        assert!(blocked_notices(&mut seen, &[full], &names, &no_names).is_empty());
        assert_eq!(
            blocked_notices(&mut seen, std::slice::from_ref(&changed), &names, &no_names).len(),
            1
        );
        // A worker that did not answer, or that kept refusing the task,
        // beside one that lacks something: said, with the kind of exclusion.
        let mixed = waiting(vec![
            out(
                "w-a",
                Exclusion::CapabilityMismatch,
                &["Os(\"linux\") unavailable"],
            ),
            out("w-b", Exclusion::Unreached, &[]),
            out("w-c", Exclusion::RefusedTask, &[]),
        ]);
        assert_eq!(
            blocked_notices(&mut seen, &[mixed], &names, &no_names),
            [format!(
                "belt ci: ci.yml/db ({id}) is blocked:\n  w-a: Os(\"linux\") unavailable\n  w-b: unreached\n  w-c: refused_task\n  waiting for w-b to answer"
            )]
        );
        // A configured member that is not connected is named with what the
        // task waits for.
        let off = waiting(vec![
            out("w-off", Exclusion::Unreached, &["not connected"]),
            out(
                "w-a",
                Exclusion::CapabilityMismatch,
                &["Os(\"linux\") unavailable"],
            ),
        ]);
        // A worker with a display name is named by it.
        let shown = crate::config::worker_names::WorkerNames::new(vec![
            crate::config::worker_names::Named {
                id: Some("w-off".into()),
                display_name: Some("mini-1".into()),
                local: false,
            },
        ]);
        assert_eq!(
            blocked_notices(&mut seen, &[off], &names, &shown),
            [format!(
                "belt ci: ci.yml/db ({id}) is blocked:\n  mini-1: not connected\n  w-a: Os(\"linux\") unavailable\n  waiting for mini-1 to answer"
            )]
        );
        // A worker the source has not reached yet is waited for as one that
        // did not answer: a blocked notice still says who lacks what.
        let pending = waiting(vec![
            out(
                "w-a",
                Exclusion::SourcePending,
                &["source not delivered yet"],
            ),
            out(
                "w-b",
                Exclusion::CapabilityMismatch,
                &["Os(\"linux\") unavailable"],
            ),
        ]);
        let notices = blocked_notices(&mut seen, &[pending], &names, &no_names);
        assert_eq!(notices.len(), 1, "{notices:?}");
        assert!(
            notices[0].contains("w-b: Os(\"linux\") unavailable"),
            "{notices:?}"
        );
        assert!(
            notices[0].contains("w-a: source not delivered yet"),
            "{notices:?}"
        );
        // Nobody answered: nothing is known yet.
        let silent = waiting(vec![out("w-b", Exclusion::Unreached, &[])]);
        assert!(blocked_notices(&mut seen, &[silent], &names, &no_names).is_empty());
        // Failed with the reason: the result says it.
        let mut failed = changed;
        failed.unrunnable = Some("no compatible worker".into());
        assert!(blocked_notices(&mut seen, &[failed], &names, &no_names).is_empty());
    }

    #[test]
    fn an_unmet_line_has_a_code_that_does_not_change_with_its_wording() {
        use crate::toolchain::capability as c;
        let refused = |m: &str| unmet_code(&format!("worker refused: {m}"));
        assert_eq!(
            refused(c::PROPOSAL_BASELINE_MISMATCH),
            "refused_baseline_mismatch"
        );
        assert_eq!(
            refused(c::PROPOSAL_BASELINE_UNKNOWN),
            "refused_baseline_unknown"
        );
        assert_eq!(
            refused(c::PROPOSAL_REQUIREMENTS_MISMATCH),
            "refused_requirements_mismatch"
        );
        assert_eq!(
            refused(&format!(
                "{}NotInInventory (node 1)",
                c::TOOLCHAIN_UNSERVABLE
            )),
            "refused_toolchain_unservable"
        );
        assert_eq!(
            refused(&format!("{}Invalid (node 2)", c::TOOLCHAIN_UNAVAILABLE)),
            "refused_toolchain_unavailable"
        );
        assert_eq!(refused("anything else"), "refused_other");
        assert_eq!(
            unmet_code(&c::unmet_line(&c::Requirement::Feature(
                c::DOCKER_ENGINE_FEATURE.into()
            ))),
            "docker_engine"
        );
        assert_eq!(
            unmet_code(&c::unmet_line(&c::Requirement::Feature(
                c::ORIGIN_BASE_FEATURE.into()
            ))),
            "origin_base"
        );
        assert_eq!(
            unmet_code(crate::coordinator::policy::CI_TASK_UNMET),
            "protocol_feature"
        );
        assert_eq!(
            unmet_code("worker_capabilities_v1 report unavailable"),
            "report_unavailable"
        );
        assert_eq!(unmet_code("Os(\"linux\") unavailable"), "requirement");
    }
    use super::*;
    use crate::ci::execute::tests::{fixture, task_of};

    /// The coordinator refuses a CI source that names a secret file, whatever
    /// the capture did (spec 22.3).
    #[test]
    fn a_ci_source_with_a_secret_file_is_refused() {
        assert!(refuse_secret_files(&[]).is_ok());
        let entry = local_ci::source::SecretEntry {
            path: local_ci::source::RelPath(b".env".to_vec()),
            hmac: "hmac-sha256:00".into(),
        };
        let error = refuse_secret_files(&[entry]).unwrap_err();
        assert!(error.message.contains(".env"), "{}", error.message);
    }

    /// run5: the coverage job's setup steps are its requirements (spec 22.1).
    /// A task with service containers is placed only on a worker whose
    /// engine answers: a docker binary alone (a worker whose engine is down)
    /// does not meet it, and the reason says what is missing.
    #[test]
    fn a_task_with_services_requires_a_docker_engine_and_the_other_does_not() {
        use crate::toolchain::capability::*;
        const SERVICES: &str = "on: push\njobs:\n  db:\n    runs-on: ubuntu-latest\n    services:\n      cache:\n        image: redis:7-alpine\n    steps:\n      - run: echo db\n  plain:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo plain\n";
        let f = fixture(SERVICES);
        let digest = Digest::of_bytes(b"plan bytes");
        let specs = task_specs(&f.plan, &digest, &digest, &Default::default(), None).unwrap();
        let of = |job: &str| {
            let (_, spec) = specs.iter().find(|(id, _)| id.contains(job)).unwrap();
            spec.requirements.clone()
        };
        let engine = Requirement::Feature(DOCKER_ENGINE_FEATURE.into());
        assert_eq!(of("db").requires, std::slice::from_ref(&engine));
        assert!(of("plain").requires.is_empty());
        // Asked of the owner at submit, as the setup tools are.
        assert_eq!(
            placement_requirements(&of("db"), None).requires,
            std::slice::from_ref(&engine)
        );
        // A docker binary on the PATH is not an engine.
        let mut worker = WorkerCapabilities {
            disk_free_bytes: None,
            resource_budget: None,
            cpu_cores: None,
            memory_bytes: None,
            schema_version: 1,
            os: "macos".into(),
            arch: "aarch64".into(),
            profile: "default".into(),
            profile_digest: Digest::of_bytes(b"definition"),
            execution_uid: 1,
            protocol_versions: vec![1],
            profile_fingerprint: Digest::of_bytes(b"p"),
            tools: [(
                "docker".to_string(),
                ToolObservation::Available {
                    version: "27.0.0".into(),
                    identity: Digest::of_bytes(b"docker"),
                },
            )]
            .into(),
            features: [FEATURE.into()].into(),
            rustup: Vec::new(),
            installs: Vec::new(),
            path_tools: Vec::new(),
        };
        let unmet = missing(&of("db"), Some(&worker));
        assert_eq!(unmet.len(), 1, "{unmet:?}");
        assert!(unmet[0].contains("service containers"), "{unmet:?}");
        worker.features.insert(DOCKER_ENGINE_FEATURE.into());
        assert!(missing(&of("db"), Some(&worker)).is_empty());
    }

    /// A job container needs an engine as service containers do; a job
    /// beside it in the same workflow does not.
    #[test]
    fn a_task_with_a_job_container_requires_a_docker_engine() {
        use crate::toolchain::capability::*;
        const CONTAINER: &str = "on: push\njobs:\n  boxed:\n    runs-on: ubuntu-latest\n    container: node:22\n    steps:\n      - run: echo boxed\n  plain:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo plain\n";
        let f = fixture(CONTAINER);
        let digest = Digest::of_bytes(b"plan bytes");
        let specs = task_specs(&f.plan, &digest, &digest, &Default::default(), None).unwrap();
        let of = |job: &str| {
            let (_, spec) = specs.iter().find(|(id, _)| id.contains(job)).unwrap();
            spec.requirements.clone()
        };
        let engine = Requirement::Feature(DOCKER_ENGINE_FEATURE.into());
        assert_eq!(of("boxed").requires, std::slice::from_ref(&engine));
        assert!(of("plain").requires.is_empty());
    }

    /// A source that records an origin base asks every task of the run for
    /// a worker that reports `origin_base_v1` (asked at submit too); one
    /// without asks nothing more. A worker without the feature is not one.
    #[test]
    fn an_origin_base_is_required_of_every_task() {
        use crate::toolchain::capability::*;
        let f = fixture("on: push\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo a\n  b:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo b\n");
        let digest = Digest::of_bytes(b"plan bytes");
        let feature = Requirement::Feature(ORIGIN_BASE_FEATURE.into());
        let configured = ExecutionRequirements::default();
        assert_eq!(source_requirements(&configured, false), configured);
        let source = source_requirements(&configured, true);
        assert_eq!(source.requires, std::slice::from_ref(&feature));
        let specs = task_specs(&f.plan, &digest, &digest, &source, None).unwrap();
        assert_eq!(specs.len(), 2);
        for (_, spec) in &specs {
            assert_eq!(spec.requirements.requires, std::slice::from_ref(&feature));
            assert_eq!(
                placement_requirements(&spec.requirements, None).requires,
                std::slice::from_ref(&feature)
            );
        }
        assert!(unmet_line(&feature).contains("upgrade the worker"));
    }

    #[test]
    fn the_coverage_job_requires_its_setup_tools_and_the_other_job_does_not() {
        use crate::toolchain::capability::*;
        const COVERAGE: &str = "on: push\njobs:\n  test:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n  coverage:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@stable\n        with:\n          components: llvm-tools-preview\n      - uses: taiki-e/install-action@cargo-llvm-cov\n      - run: echo cover\n      - uses: taiki-e/install-action@v2\n        with:\n          tool: ${{ env.MORE }}\n";
        let f = fixture(COVERAGE);
        let digest = Digest::of_bytes(b"plan bytes");
        let specs = task_specs(&f.plan, &digest, &digest, &Default::default(), None).unwrap();
        let of = |job: &str| {
            let (_, spec) = specs.iter().find(|(id, _)| id.contains(job)).unwrap();
            spec.requirements.clone()
        };
        let coverage = of("coverage");
        assert_eq!(
            coverage.requires,
            vec![
                Requirement::Setup("cargo-llvm-cov".into()),
                Requirement::Component("llvm-tools".into()),
            ]
        );
        assert!(of("test").requires.is_empty());
        assert_eq!(setup_requirements(&coverage), coverage);
        let notices = setup_notices(&f.plan);
        assert_eq!(notices.len(), 1, "{notices:?}");
        assert!(notices[0].contains("${{ env.MORE }}"), "{notices:?}");
        // A worker without the tool (mini, run5) is no candidate.
        let worker = |tools: &[&str], components: &[&str]| WorkerCapabilities {
            disk_free_bytes: None,
            resource_budget: None,
            cpu_cores: None,
            memory_bytes: None,
            schema_version: 1,
            os: "macos".into(),
            arch: "aarch64".into(),
            profile: "default".into(),
            profile_digest: Digest::of_bytes(b"definition"),
            execution_uid: 1,
            protocol_versions: vec![1],
            profile_fingerprint: Digest::of_bytes(b"p"),
            tools: Default::default(),
            features: [FEATURE.into(), SETUP_TOOLS_FEATURE.into()].into(),
            rustup: vec![DetectedRustup {
                name: "stable-aarch64-apple-darwin".into(),
                version: "1.100.0".into(),
                bin: "/r/bin".into(),
                rustc: Digest::of_bytes(b"r"),
                cargo: Digest::of_bytes(b"c"),
                components: components.iter().map(|c| c.to_string()).collect(),
            }],
            installs: Vec::new(),
            path_tools: tools.iter().map(|t| t.to_string()).collect(),
        };
        let mini = worker(&["cargo-schemata"], &["llvm-tools"]);
        let unmet = missing_with_installable(&coverage, Some(&mini), None);
        assert_eq!(unmet.len(), 1, "{unmet:?}");
        assert!(
            unmet[0].starts_with("cargo-llvm-cov unavailable"),
            "{unmet:?}"
        );
        let studio = worker(&["cargo-llvm-cov"], &["llvm-tools"]);
        assert!(missing_with_installable(&coverage, Some(&studio), None).is_empty());
        assert!(missing_with_installable(&of("test"), Some(&mini), None).is_empty());
    }

    /// A job whose only step is `run: npm run lint` uses npm without a setup
    /// step (the runner image has it): its preparation runs the npm preset
    /// and requires node and npm, while a job that names no preset program
    /// skips it (spec 22.1).
    #[test]
    fn a_run_step_that_names_npm_prepares_the_npm_preset() {
        use crate::toolchain::capability::Requirement;
        let f = fixture(
            "on: push\njobs:\n  lint:\n    runs-on: ubuntu-latest\n    steps:\n      - run: npm run lint\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: cargo build\n",
        );
        let paths = ["Cargo.lock", "package-lock.json"];
        let prepare = crate::workspace::prepare_tools::prepare_tools(paths, None).unwrap();
        let requirements = Default::default();
        let digest = Digest::of_bytes(b"plan bytes");
        let mut specs = task_specs(&f.plan, &digest, &digest, &requirements, None).unwrap();
        with_preparation(&mut specs, &f.plan, &prepare, &requirements).unwrap();
        let of = |job: &str| {
            let id = task_of(&f.plan, job).to_string();
            let spec = &specs.iter().find(|(t, _)| t == &id).unwrap().1;
            spec.requirements.requires.clone()
        };
        assert_eq!(
            of("lint"),
            [
                Requirement::Prepare("node".into()),
                Requirement::Prepare("npm".into())
            ]
        );
        assert_eq!(of("build"), [Requirement::SkipPreset("npm".into())]);
    }

    /// A Rust-only job of a source with a tracked npm example prepares no
    /// npm project, as on GitHub Actions: it requires neither node nor npm,
    /// only a worker that skips the preset, so a worker without node (mini
    /// of the acceptance run7) is a candidate. A job that sets up node
    /// prepares it: a worker without node is a candidate only when the
    /// task's bundle selects node, whose activation then prepares (spec 22.1).
    #[test]
    fn only_a_job_that_sets_up_node_requires_node_for_its_preparation() {
        use crate::toolchain::capability::{
            missing_with_installable, Requirement, ToolObservation, PREPARE_SKIP_FEATURE,
        };
        use crate::toolchain::versions::*;
        let f = fixture(
            "on: push\njobs:\n  lint:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@stable\n      - run: cargo clippy\n  test:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/setup-node@v4\n        with:\n          node-version: ${{ github.sha }}\n      - run: npm test\n",
        );
        let paths = ["Cargo.lock", "examples/sharding/node/package-lock.json"];
        let prepare = crate::workspace::prepare_tools::prepare_tools(paths, None).unwrap();
        let requirements = Default::default();
        let digest = Digest::of_bytes(b"plan bytes");
        let mut specs = task_specs(&f.plan, &digest, &digest, &requirements, None).unwrap();
        with_preparation(&mut specs, &f.plan, &prepare, &requirements).unwrap();
        let of = |job: &str| {
            let id = task_of(&f.plan, job).to_string();
            specs
                .iter()
                .find(|(t, _)| t == &id)
                .unwrap()
                .1
                .requirements
                .clone()
        };
        let (lint, test) = (of("lint"), of("test"));
        assert_eq!(lint.requires, [Requirement::SkipPreset("npm".into())]);
        assert!(lint.skipped_presets() == ["npm"]);
        assert_eq!(
            test.requires,
            [
                Requirement::Prepare("node".into()),
                Requirement::Prepare("npm".into())
            ]
        );
        assert!(test.skipped_presets().is_empty());
        let scope = Scope::project("");
        let mut node = crate::toolchain::contract::FrozenBundle::seal_exact(
            FrozenToolchains::freeze(
                Digest::of_bytes(b"source"),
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
                &Default::default(),
                MatchPolicy::Exact,
            )
            .unwrap(),
        )
        .unwrap();
        // The bundle provides node for the job's steps.
        node.frozen.selections.push(ResolvedSelection {
            tool: ToolId::parse("node").unwrap(),
            concrete: "20.0.0".parse().unwrap(),
            requirement_digest: Digest::of_bytes(b"requirement"),
            authority: Digest::of_bytes(b"authority"),
        });
        let worker =
            |tools: &[&str], skips: bool| crate::toolchain::capability::WorkerCapabilities {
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
                tools: tools
                    .iter()
                    .map(|t| {
                        let seen = ToolObservation::Available {
                            version: "1.0.0".into(),
                            identity: Digest::of_bytes(t.as_bytes()),
                        };
                        (t.to_string(), seen)
                    })
                    .collect(),
                features: std::iter::once(crate::toolchain::capability::FEATURE)
                    .chain(skips.then_some(PREPARE_SKIP_FEATURE))
                    .map(str::to_string)
                    .collect(),
                rustup: Vec::new(),
                installs: Vec::new(),
                path_tools: Vec::new(),
            };
        let (mini, studio) = (
            worker(&["cargo", "rustc"], true),
            worker(&["cargo", "node", "npm"], true),
        );
        // The Rust-only job: mini is a candidate, with a bundle or without.
        for bundle in [None, Some(&node)] {
            let unmet = missing_with_installable(&lint, Some(&mini), bundle);
            assert!(unmet.is_empty(), "mini prepares no npm project: {unmet:?}");
        }
        // Only a worker that skips presets: an older one would run `npm ci`.
        let old = worker(&["cargo", "rustc"], false);
        let unmet = missing_with_installable(&lint, Some(&old), None);
        assert!(unmet[0].contains(PREPARE_SKIP_FEATURE), "{unmet:?}");
        // The job that sets up node: mini only with node selected.
        let unmet = missing_with_installable(&test, Some(&mini), None);
        assert!(unmet.iter().any(|u| u.contains("\"node\"")), "{unmet:?}");
        let unmet = missing_with_installable(&test, Some(&mini), Some(&node));
        assert!(unmet.is_empty(), "the selected node prepares: {unmet:?}");
        for bundle in [None, Some(&node)] {
            assert!(missing_with_installable(&test, Some(&studio), bundle).is_empty());
        }
    }

    const WORKFLOW: &str = "on: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo one\n      - run: echo two\n  test:\n    needs: build\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo test\n";

    #[test]
    fn every_task_of_the_plan_is_a_spec_and_only_the_ones_that_need_a_job_wait() {
        let f = fixture(WORKFLOW);
        let digest = Digest::of_bytes(b"plan bytes");
        let manifest = Digest::of_bytes(b"manifest");
        let specs = task_specs(&f.plan, &digest, &manifest, &Default::default(), Some(7)).unwrap();
        assert_eq!(specs.len(), 2);
        let of = |job: &str| {
            let id = task_of(&f.plan, job).to_string();
            specs
                .iter()
                .find(|(task, _)| task == &id)
                .unwrap()
                .1
                .clone()
        };
        let build = of("build");
        let ci = build.ci.as_ref().unwrap();
        assert!(!ci.hold);
        assert_eq!(ci.steps, 2, "the commands the plan says the task starts");
        assert_eq!(ci.task.plan_digest, digest);
        assert!(ci.task.inputs.is_object());
        assert!(build.commands.is_empty());
        assert_eq!(build.plan_digest, digest);
        assert_eq!(build.manifest_digest, manifest);
        assert_eq!(build.command_timeout_ms, Some(7));
        assert!(!build.has_secret_bundle && build.setup.is_none() && !build.in_place);
        let test = of("test");
        let ci = test.ci.as_ref().unwrap();
        assert!(ci.hold);
        assert_eq!(ci.steps, 1);
    }

    #[test]
    fn every_task_of_a_run_carries_the_one_frozen_toolchain_or_none() {
        use crate::toolchain::{
            contract::FrozenBundle,
            versions::{
                Constraint, Declaration, FrozenToolchains, Location, MatchPolicy, Scope, ToolId,
            },
        };
        let f = fixture(WORKFLOW);
        let digest = Digest::of_bytes(b"plan bytes");
        let manifest = Digest::of_bytes(b"manifest");
        let mut specs = task_specs(&f.plan, &digest, &manifest, &Default::default(), None).unwrap();
        assert!(specs.iter().all(|(_, spec)| spec.toolchains.is_none()));
        let scope = Scope::project("");
        let frozen = FrozenToolchains::freeze(
            manifest.clone(),
            Digest::of_bytes(b"capture"),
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
            &Default::default(),
            MatchPolicy::Exact,
        )
        .unwrap();
        let bundle = FrozenBundle::seal_exact(frozen).unwrap();
        // Each task takes the bundle frozen for it, in plan order.
        with_toolchains(&mut specs, vec![Ok(None), Ok(Some(bundle.clone()))]);
        assert_eq!(specs.len(), 2);
        assert!(specs[0].1.toolchains.is_none());
        assert_eq!(specs[1].1.toolchains.as_ref(), Some(&bundle));
        // The bundle is bound to the same source the task is.
        bundle
            .validate_partial(&specs[1].1.manifest_digest)
            .unwrap();
        with_toolchains(&mut specs, vec![Ok(Some(bundle.clone())), Ok(None)]);
        assert_eq!(specs[0].1.toolchains.as_ref(), Some(&bundle));
        assert!(specs[1].1.toolchains.is_none());
        assert!(specs[1].1.ci.as_ref().unwrap().unplaceable.is_none());
        // A task no worker resolves keeps no bundle and carries the refusal
        // (spec 22.1); the other task keeps its bundle.
        let refused = ApiError::blocked(
            crate::error::BlockedReason::EnvironmentMismatch,
            "toolchain resolve required: no coherent worker proposal (rust=1.89)",
        );
        with_toolchains(&mut specs, vec![Ok(Some(bundle.clone())), Err(refused)]);
        assert_eq!(specs[0].1.toolchains.as_ref(), Some(&bundle));
        assert!(specs[0].1.ci.as_ref().unwrap().unplaceable.is_none());
        assert!(specs[1].1.toolchains.is_none());
        assert_eq!(
            specs[1].1.ci.as_ref().unwrap().unplaceable.as_deref(),
            Some("toolchain resolve required: no coherent worker proposal (rust=1.89)")
        );
    }

    #[test]
    fn a_plan_that_cannot_be_run_is_refused_before_anything_is_submitted() {
        let f = fixture(WORKFLOW);
        let d = Digest::of_bytes(b"d");
        let mut matrix = f.plan.clone();
        matrix.tasks[0].dynamic_matrix = true;
        let e = task_specs(&matrix, &d, &d, &Default::default(), None).unwrap_err();
        assert_eq!(e.code, ErrorCode::InvalidInput);
        assert!(e.message.contains("cannot be run yet"), "{}", e.message);
        let mut empty = f.plan.clone();
        empty.tasks.clear();
        let e = task_specs(&empty, &d, &d, &Default::default(), None).unwrap_err();
        assert!(e.message.contains("no task"), "{}", e.message);
    }

    #[test]
    fn the_status_counts_a_split_job_once() {
        use crate::ci::progress::{Input, NeedsProgression, Progression};
        let plan = crate::ci::shards::tests::split_plan(false);
        let group = crate::ci::shards::tests::group(&plan).clone();
        let mut progress = NeedsProgression::new(&plan).unwrap();
        let mut lines = Vec::new();
        for shard in &group.shards {
            progress
                .step(Input::Fence {
                    task: shard.clone(),
                    status: local_ci::task::JobStatus::Failure,
                    reason: "failed".into(),
                })
                .unwrap();
            lines.push(JobLine {
                task_id: TaskId::generate(),
                plan_task: shard.clone(),
                job: Some("test".into()),
                status: "failure".into(),
                part: None,
                skipped: None,
                reason: None,
                superseded: false,
                reused_from: None,
            });
        }
        lines::mark_split_jobs(&mut lines, &plan, &progress);
        assert_eq!(lines.len(), group.shards.len() + 1);
        let status: Vec<_> = lines.iter().map(JobLine::status_line).collect();
        // Every task of the plan is still covered by a line, and the one
        // split job is one failure in the description.
        assert_eq!(
            crate::ci::status::description(crate::ci::status::Computed::Failure, &status),
            "failure: pass 0 / fail 1 / error 0 / skip 0"
        );
    }

    /// A split job whose shards all succeeded, with or without the join the
    /// automatic post sees: the post again decides the same, or refuses.
    #[test]
    fn a_split_job_is_expected_as_the_task_it_was_submitted_as_and_needs_its_join() {
        use crate::ci::progress::{Input, NeedsProgression, Progression};
        use crate::ci::status::{computed, Computed, RunEnd};
        let plan = crate::ci::shards::tests::split_plan(false);
        let group = crate::ci::shards::tests::group(&plan).clone();
        let split = vec![(group.id.clone(), group.shards.clone())];
        // The shards are the tasks of the run now; the receipt named the job.
        let mut tasks = group.shards.clone();
        tasks.insert(1, "other".into());
        tasks.push(group.shards[0].clone());
        let expected = expected_of(tasks, &split);
        assert_eq!(expected, [group.id.clone(), "other".to_string()]);
        let mut progress = NeedsProgression::new(&plan).unwrap();
        let mut lines = Vec::new();
        for shard in &group.shards {
            progress
                .step(Input::Fence {
                    task: shard.clone(),
                    status: local_ci::task::JobStatus::Success,
                    reason: "ok".into(),
                })
                .unwrap();
            lines.push(JobLine {
                task_id: TaskId::generate(),
                plan_task: shard.clone(),
                job: Some("test".into()),
                status: "success".into(),
                part: None,
                skipped: None,
                reason: None,
                superseded: false,
                reused_from: None,
            });
        }
        lines.push(JobLine {
            plan_task: "other".into(),
            ..lines[0].clone_line()
        });
        let end = |lines: &[JobLine]| {
            let status: Vec<_> = lines.iter().map(JobLine::status_line).collect();
            let names: Vec<&str> = expected.iter().map(String::as_str).collect();
            computed(&RunEnd {
                settled: true,
                cancel_requested: false,
                collection_pending: Some(false),
                exit_code: 0,
                failed: None,
                expected: &names,
                jobs: &status,
            })
        };
        // The join is missing: the automatic post says error, and the post
        // again refuses instead of saying success from the shards.
        assert_eq!(unjoined(&lines, &split), Some(group.id.clone()));
        assert_eq!(end(&lines), Computed::Error);
        lines::mark_split_jobs(&mut lines, &plan, &progress);
        assert_eq!(unjoined(&lines, &split), None);
        // The join of these shards (no test results) is a failure: that line
        // of the job, not the successes of the shards, is what both say.
        let job = lines.iter().find(|line| line.part == Some(Part::Job));
        assert_eq!(job.map(|line| line.status.as_str()), Some("failure"));
        assert_eq!(end(&lines), Computed::Failure);
        assert_eq!(unjoined(&[], &[]), None);
    }

    #[test]
    fn a_shard_is_queued_at_once_and_says_which_split_job_it_is_of() {
        let d = Digest::of_bytes(b"x");
        for fail_fast in [true, false] {
            let plan = crate::ci::shards::tests::split_plan(fail_fast);
            let group = crate::ci::shards::tests::group(&plan);
            let specs = task_specs(&plan, &d, &d, &Default::default(), None).unwrap();
            assert_eq!(specs.len(), 3);
            for (task, spec) in &specs {
                let ci = spec.ci.as_ref().unwrap();
                let shard = group.shards.contains(task);
                assert_eq!(ci.hold, !shard, "{task}");
                let of = shard.then(|| group.id.clone());
                assert_eq!(ci.shard_group, of, "{task} {fail_fast}");
                assert!(!ci.joined && ci.join_failure.is_none());
            }
        }
    }
}
