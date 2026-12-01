//! The SDK gives both planning and execution the same logical step key.
//! Scope it to this repository (or exact directory snapshot), matrix task,
//! working directory and service profile. Only digests reach the wire/ledger.
use crate::ids::Digest;
use local_ci::FrozenPlan;

pub(crate) fn task_scope(plan: &FrozenPlan, task: &str) -> Digest {
    let repository = plan
        .source
        .pinned
        .as_ref()
        .and_then(|p| p.repository_id.as_deref());
    let identity = repository.map_or(("source", plan.source.source_id.as_str()), |id| {
        ("repository", id)
    });
    Digest::of_bytes(&serde_json::to_vec(&(identity, task)).expect("strings serialize"))
}

pub(crate) fn step(scope: &Digest, sdk_key: &str, cwd: &str) -> Digest {
    Digest::of_bytes(&serde_json::to_vec(&(scope, sdk_key, cwd)).expect("strings serialize"))
}

pub(crate) fn skipped_on(
    planner: &local_ci::demand::DemandPlanner,
    task: &local_ci::dag::ExecutionTask,
    demand: &local_ci::TaskDemand,
) -> anyhow::Result<std::collections::BTreeMap<String, Vec<usize>>> {
    let mut skipped_on = std::collections::BTreeMap::new();
    for (platform, os) in [("macos", "macOS"), ("linux", "Linux")] {
        let skipped = planner.skipped_on(task, demand, os)?;
        if !skipped.is_empty() {
            skipped_on.insert(platform.to_owned(), skipped);
        }
    }
    Ok(skipped_on)
}

pub(crate) fn keys(demand: &local_ci::TaskDemand, scope: &Digest) -> Vec<Option<Digest>> {
    demand
        .nodes
        .iter()
        .map(|node| node.key.as_deref().map(|key| step(scope, key, &node.cwd)))
        .collect()
}

pub(crate) const FORECAST_PROFILE: &str = "belt_forecast_profile";

pub(crate) const STEP_PREFIX: &str = "belt-ci-step:";

pub(crate) fn profile_key(step: &Digest, profile: &Digest) -> String {
    format!("{STEP_PREFIX}{profile}:{step}")
}
