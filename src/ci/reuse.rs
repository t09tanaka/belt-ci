//! Reuse of a run of `belt ci` that passed (spec 第8章「計算結果のreuse」).
//!
//! `belt ci` keys a run by what it would submit: belt's version, the source,
//! and every task of the frozen plan as it is queued (the plan by its digest,
//! the manifest, the requirements, the frozen toolchains, the timeout), before
//! discovery stages it on the members at hand. When a run with the same key
//! passed, `belt ci` reports that run and starts none. `--no-cache`, and a
//! `[ci] no_cache` entry that names a workflow or job of the plan, always run
//! again. This module decides; the caller reads the store and submits.
//!
//! When no run stands for the whole plan, the plan is cut into units
//! ([`units`]): tasks that need one another, run the same job, or share the
//! artifacts of their workflow stay together. Each unit is keyed by what it
//! runs and what it reads ([`unit_key`], [`inputs`]); a unit whose newest
//! result with the key passed ([`unit_verdict`]) is reported from that run,
//! and the rest of the plan ([`without`]) is what runs.

use crate::coordinator::TaskSpec;
use crate::ids::Digest;
use local_ci::wire::{PathFilter, WorkflowSpec};
use local_ci::FrozenPlan;
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

/// How many runs with the key, newest first, are looked at for one that
/// passed. A key is one source and one plan, so the newest runs are the ones
/// that tell.
pub const CANDIDATES: u32 = 8;

/// Bumped when what the key covers changes, so that a run keyed the old way
/// is not taken for one keyed the new way.
const SCHEMA: u32 = 1;

/// The key of a run of `belt ci` that `belt` at `version` submits for the
/// source `source` with `specs` (in the order of the plan's tasks, before
/// discovery stages them, without a key of their own).
pub fn key(
    version: &str,
    source: &str,
    specs: &[(String, TaskSpec)],
) -> serde_json::Result<Digest> {
    specs
        .iter()
        .map(|(id, spec)| serde_json::to_value(spec).map(|v| json!([id, v])))
        .collect::<serde_json::Result<Vec<_>>>()
        .map(|tasks| {
            let value = json!({
                "schema": SCHEMA,
                "belt": version,
                "source": source,
                "tasks": tasks,
            });
            Digest::of_bytes(canonical(value).to_string().as_bytes())
        })
}

/// `value` with the keys of every object in order, so that the key does not
/// depend on the order fields or map entries were written in.
fn canonical(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(String, Value)> = map.into_iter().collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Object(
                entries
                    .into_iter()
                    .map(|(k, v)| (k, canonical(v)))
                    .collect::<Map<_, _>>(),
            )
        }
        Value::Array(items) => Value::Array(items.into_iter().map(canonical).collect()),
        other => other,
    }
}

/// Whether the run must run again whatever passed before: `--no-cache`
/// (`flag`), or a `[ci] no_cache` entry (`listed`) that names the workflow or
/// a job of one of the tasks.
pub fn excluded(flag: bool, listed: &[String], plan: &local_ci::FrozenPlan) -> bool {
    flag || plan.tasks.iter().any(|task| {
        task.jobs
            .iter()
            .any(|job| crate::setup::policy::no_cache_applies(false, listed, &task.workflow, job))
    })
}

/// Whether a run with the key may stand for the new one: its status, decided
/// as `ci status` decides it, is `success`, and the tasks it was submitted with
/// (`expected`, a split job by its own id) are the tasks of the plan.
pub fn passed(computed: crate::ci::status::Computed, expected: &[String], plan: &[String]) -> bool {
    let set = |tasks: &[String]| {
        let mut tasks = tasks.to_vec();
        tasks.sort();
        tasks.dedup();
        tasks
    };
    computed == crate::ci::status::Computed::Success && set(expected) == set(plan)
}

/// What a run with the key, looked at newest first, says of the new run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// It passed ([`passed`]): it is reported for the new run.
    Reuse,
    /// It failed or ended in error: the newest result of these inputs is not
    /// a pass, so no older run stands for them, and the new run runs.
    Stop,
    /// It says nothing of the inputs (cancelled, still going, or other
    /// tasks): the next older run is looked at.
    Next,
}

/// The [`Verdict`] of a run whose status computes `computed`, with the
/// tasks it was submitted with (`expected`) and those of the plan.
pub fn verdict(
    computed: crate::ci::status::Computed,
    expected: &[String],
    plan: &[String],
) -> Verdict {
    use crate::ci::status::Computed;
    match computed {
        Computed::Failure | Computed::Error => Verdict::Stop,
        _ if passed(computed, expected, plan) => Verdict::Reuse,
        _ => Verdict::Next,
    }
}

/// Bumped when what a unit key covers changes.
const UNIT_SCHEMA: u32 = 1;

/// How long a unit's pass stands for a later run, as local-ci keeps its
/// results: tests that depend on the date change without the code.
pub const UNIT_TTL_MS: u64 = 86_400_000;

/// Whether the tasks of `plan` may be reused unit by unit. A matrix is
/// expanded and progressed as one whole by the parent, so a plan with one is
/// only reused as a whole run.
pub fn unit_reuse_applies(plan: &FrozenPlan) -> bool {
    !plan
        .tasks
        .iter()
        .any(|task| task.variant.is_some() || task.dynamic_matrix)
}

/// Whether the jobs of `workflow` may exchange artifacts: such a workflow is
/// one unit, as a job may read what another uploaded without needing it. A
/// local action may upload or download as well.
fn shares_artifacts(workflow: Option<&WorkflowSpec>) -> bool {
    workflow.is_some_and(|workflow| {
        workflow
            .jobs
            .iter()
            .flat_map(|job| &job.steps)
            .filter_map(|step| step.uses.as_deref())
            .any(|uses| uses.starts_with("./") || local_ci::artifact::parse_uses(uses).is_some())
    })
}

/// Whether a job of `jobs` (of `workflow`) runs a check whose result changes
/// without the code (an advisory database), as local-ci tells them: such a
/// unit is never reused alone.
pub fn volatile(workflow: &WorkflowSpec, jobs: &[String]) -> bool {
    workflow
        .jobs
        .iter()
        .filter(|job| jobs.contains(&job.id))
        .flat_map(|job| &job.steps)
        .filter_map(|step| step.run.as_deref())
        .any(|run| {
            let text = run.to_lowercase().replace("--no-audit", "");
            text.contains("advisor")
                || text.contains("osv-scanner")
                || text
                    .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                    .any(|word| word == "audit")
        })
}

fn workflow_of<'a>(plan: &'a FrozenPlan, file: &str) -> Option<&'a WorkflowSpec> {
    plan.workflows.iter().find(|workflow| workflow.file == file)
}

/// The units of `plan`: indices into its tasks, each unit in plan order and
/// the units in the order of their first task. Two tasks are in one unit
/// when one depends on the other, when they run a job in common (the
/// variants and shards of a job), or when their workflow shares artifacts.
/// A unit is closed under what its tasks need and what needs them, so it
/// can be left out of a plan whole.
pub fn units(plan: &FrozenPlan) -> Vec<Vec<usize>> {
    let tasks = &plan.tasks;
    let mut links = Vec::new();
    for (i, a) in tasks.iter().enumerate() {
        for (j, b) in tasks[..i].iter().enumerate() {
            let together = a.depends_on.contains(&b.id)
                || b.depends_on.contains(&a.id)
                || (a.workflow == b.workflow
                    && (a.jobs.iter().any(|job| b.jobs.contains(job))
                        || shares_artifacts(workflow_of(plan, &a.workflow))));
            if together {
                links.push((i, j));
            }
        }
    }
    // Each task takes the lowest label of the tasks it is linked to; as
    // many passes as there are tasks carry a label along any path.
    let mut label: Vec<usize> = (0..tasks.len()).collect();
    for _ in 0..tasks.len() {
        for &(i, j) in &links {
            let low = label[i].min(label[j]);
            label[i] = low;
            label[j] = low;
        }
    }
    let mut out: Vec<(usize, Vec<usize>)> = Vec::new();
    for (i, &l) in label.iter().enumerate() {
        match out.iter_mut().find(|(first, _)| *first == l) {
            Some((_, unit)) => unit.push(i),
            None => out.push((l, vec![i])),
        }
    }
    out.into_iter().map(|(_, unit)| unit).collect()
}

/// The paths that are the inputs of the jobs of `workflow`: its `paths` or
/// `paths-ignore` filter, as the plan selected it by. `None` (the whole
/// source) when it has none, or when a job runs a local action or a
/// reusable workflow, whose definition is in files the filter may not name.
pub fn scope(workflow: &WorkflowSpec) -> Option<&PathFilter> {
    let filter = workflow.path_filter.as_ref()?;
    let local = workflow.jobs.iter().any(|job| {
        job.reusable.is_some()
            || job
                .steps
                .iter()
                .filter_map(|step| step.uses.as_deref())
                .any(|uses| uses.starts_with("./"))
    });
    let empty = filter.paths.is_empty() && filter.paths_ignore.is_empty();
    (!local && !empty).then_some(filter)
}

/// Whether `path` is one `filter` takes in: one `paths` matches, or, without
/// `paths`, no `paths-ignore` does (the last pattern that matches decides,
/// as GitHub Actions reads them).
pub fn in_scope(filter: &PathFilter, path: &str) -> bool {
    if filter.paths.is_empty() {
        local_ci::filter::last_match(&filter.paths_ignore, path) != Some(true)
    } else {
        local_ci::filter::last_match(&filter.paths, path) == Some(true)
    }
}

/// Whether a unit with a scope reads `path` whatever its scope, as local-ci
/// keys its results: a file at the root (lockfiles, shared configuration),
/// the workflows and local actions (`.github/`, the workflow directories
/// `dirs`), and every `package.json` (the scripts a step starts).
fn always_read(path: &str, dirs: &[String]) -> bool {
    !path.contains('/')
        || path.starts_with(".github/")
        || path.ends_with("/package.json")
        || dirs
            .iter()
            .any(|dir| path.starts_with(&format!("{}/", dir.trim_end_matches('/'))))
}

/// The digest of what a unit reads: with no scope, the source (`source`) as
/// a whole; with a scope, the files of `entries` in the scope or read
/// whatever it is ([`always_read`], with the workflow directories `dirs`),
/// and `rest` (what the source is besides its files: submodules, LFS
/// objects, how it is checked out, its base).
pub fn inputs(
    scope: Option<&PathFilter>,
    dirs: &[String],
    source: &str,
    entries: &[local_ci::source::FileEntry],
    rest: &Value,
) -> serde_json::Result<Digest> {
    match scope {
        None => Ok(Digest::of_bytes(
            canonical(json!({"source": source})).to_string().as_bytes(),
        )),
        Some(filter) => entries
            .iter()
            .filter(|entry| {
                let path = String::from_utf8_lossy(&entry.path.0);
                always_read(&path, dirs) || in_scope(filter, &path)
            })
            .map(serde_json::to_value)
            .collect::<serde_json::Result<Vec<_>>>()
            .map(|read| {
                let value = json!({"files": read, "rest": rest});
                Digest::of_bytes(canonical(value).to_string().as_bytes())
            }),
    }
}

/// `spec` as a unit key holds it: without what names the source or plan as
/// a whole (its digests), which the unit's [`inputs`] stand for, and without
/// the keys it is found by.
fn unit_spec(spec: &TaskSpec) -> serde_json::Result<Value> {
    serde_json::to_value(spec).map(|mut value| {
        for pointer in [
            "/plan_digest",
            "/manifest_digest",
            "/ci/task/plan_digest",
            "/toolchains/frozen/source_manifest",
        ] {
            if let Some(field) = value.pointer_mut(pointer) {
                *field = Value::Null;
            }
        }
        if let Some(Value::Object(ci)) = value.get_mut("ci") {
            ci.remove("result_key");
            ci.remove("unit_key");
        }
        value
    })
}

/// The key of the unit `unit` (indices into the tasks of `plan`, whose specs
/// `specs` are in the same order) of a project (`project`), for `belt` at
/// `version`, reading `inputs` ([`inputs`]). It holds what the unit's tasks
/// run (their specs as queued, the tasks, jobs and split groups of the plan,
/// the workflow), what the plan was made with (the branch, the repository,
/// local-ci's settings), and what they read. It leaves out the commit and
/// the files the plan saw changed.
pub fn unit_key(
    version: &str,
    project: &str,
    plan: &FrozenPlan,
    unit: &[usize],
    specs: &[(String, TaskSpec)],
    inputs: &Digest,
) -> serde_json::Result<Digest> {
    let mut jobs = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut workflows = BTreeSet::new();
    for &i in unit {
        let task = &plan.tasks[i];
        jobs.extend(task.jobs.iter().map(|job| (&task.workflow, job)));
        ids.insert(&task.id);
        workflows.insert(&task.workflow);
    }
    let nodes: Vec<_> = plan
        .graph
        .nodes
        .iter()
        .filter(|node| jobs.contains(&(&node.workflow, &node.job)))
        .collect();
    let groups: Vec<_> = plan
        .shard_groups
        .iter()
        .filter(|group| group.shards.iter().any(|shard| ids.contains(shard)))
        .collect();
    let workflows: Vec<_> = workflows
        .into_iter()
        .map(|file| workflow_of(plan, file))
        .collect();
    unit.iter()
        .map(|&i| {
            let task = &plan.tasks[i];
            let (id, spec) = &specs[i];
            serde_json::to_value(task).and_then(|t| unit_spec(spec).map(|s| json!([id, t, s])))
        })
        .collect::<serde_json::Result<Vec<_>>>()
        .map(|tasks| {
            let value = json!({
                "schema": UNIT_SCHEMA,
                "belt": version,
                "project": project,
                "branch": plan.branch,
                "repository": plan.repository,
                "config": plan.config,
                "workflows": workflows,
                "tasks": tasks,
                "nodes": nodes,
                "groups": groups,
                "inputs": inputs,
            });
            Digest::of_bytes(canonical(value).to_string().as_bytes())
        })
}

/// Whether a `[ci] no_cache` entry (`listed`) names the workflow or a job of
/// a task of `unit`: the unit runs again whatever passed before.
pub fn unit_excluded(listed: &[String], plan: &FrozenPlan, unit: &[usize]) -> bool {
    unit.iter().any(|&i| {
        let task = &plan.tasks[i];
        task.jobs
            .iter()
            .any(|job| crate::setup::policy::no_cache_applies(false, listed, &task.workflow, job))
    })
}

/// The tasks of `unit` as the status of a run names them: a shard by the
/// split job it is part of.
pub fn report_ids(plan: &FrozenPlan, unit: &[usize]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for &i in unit {
        let task = &plan.tasks[i];
        let id = task.shard.as_ref().map_or(&task.id, |shard| &shard.group);
        if !out.contains(id) {
            out.push(id.clone());
        }
    }
    out
}

/// What a run that has tasks with a unit's key says of the unit (`unit`,
/// as [`report_ids`] names it). `clean`: the run settled with every result
/// collected and no cancel asked for. `failed`: a task of the unit has an
/// attempt that did not succeed, a collection that did not complete, or a
/// split job that failed, whatever its lines say. `expected` and `lines`
/// (each the task of the plan and its status) are read as `ci status` reads
/// them.
///
/// A failed task, or a line of the unit that failed or has no result, stops
/// the look. A run
/// that did not end cleanly, or did not run the whole unit, says nothing.
/// The unit is reused when each of its tasks has a line and every line is
/// `success` or `skipped` (a job skipped because a job it needs failed is in
/// the same unit as that failure).
pub fn unit_verdict(
    clean: bool,
    failed: bool,
    expected: &[String],
    lines: &[(&str, &str)],
    unit: &[String],
) -> Verdict {
    let of_unit: Vec<&str> = lines
        .iter()
        .filter(|(task, _)| unit.iter().any(|id| id == task))
        .map(|(_, status)| *status)
        .collect();
    let good = |status: &&str| matches!(*status, "success" | "skipped");
    if failed
        || of_unit
            .iter()
            .any(|status| matches!(*status, "failure" | "no_result"))
    {
        return Verdict::Stop;
    }
    if !clean || !unit.iter().all(|id| expected.contains(id)) {
        return Verdict::Next;
    }
    let covered = unit
        .iter()
        .all(|id| lines.iter().any(|(task, _)| task == id));
    if covered && of_unit.iter().all(good) {
        Verdict::Reuse
    } else {
        Verdict::Stop
    }
}

/// `plan` without the tasks `gone` (a set of whole units): their jobs leave
/// the units of the plan (a unit left with none goes), the job graph is made
/// again from what is left, as a worker checks it, and so is the digest.
/// `None` when a task or job left would need one that is gone, or when
/// nothing is left.
pub fn without(plan: &FrozenPlan, gone: &BTreeSet<String>) -> Option<FrozenPlan> {
    let jobs: BTreeSet<(&str, &str)> = plan
        .tasks
        .iter()
        .filter(|task| gone.contains(&task.id))
        .flat_map(|task| {
            task.jobs
                .iter()
                .map(|job| (task.workflow.as_str(), job.as_str()))
        })
        .collect();
    let mut next = plan.clone();
    // Where each unit of the plan is in the units left.
    let mut moved = Vec::with_capacity(plan.units.len());
    next.units.clear();
    for unit in &plan.units {
        let file = plan
            .workflows
            .get(unit.workflow)
            .map_or("", |w| w.file.as_str());
        let mut kept = unit.clone();
        kept.jobs
            .retain(|job| !jobs.contains(&(file, job.as_str())));
        moved.push((!kept.jobs.is_empty()).then_some(next.units.len()));
        if !kept.jobs.is_empty() {
            next.units.push(kept);
        }
    }
    next.tasks.retain(|task| !gone.contains(&task.id));
    for task in &mut next.tasks {
        task.unit = moved.get(task.unit).copied().flatten()?;
    }
    next.shard_groups
        .retain(|group| !group.shards.iter().any(|shard| gone.contains(shard)));
    next.graph = local_ci::dag::build_graph(&next.workflows, &next.units).ok()?;
    let tasks: BTreeSet<&String> = next.tasks.iter().map(|task| &task.id).collect();
    let closed = next
        .tasks
        .iter()
        .all(|task| task.depends_on.iter().all(|d| tasks.contains(d)));
    if !closed || next.tasks.is_empty() {
        return None;
    }
    next.compute_digest().ok().map(|digest| {
        next.digest = digest;
        next
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ci::status::Computed;

    fn spec(timeout: Option<u64>) -> TaskSpec {
        TaskSpec {
            ci: None,
            toolchains: None,
            requirements: Default::default(),
            in_place: false,
            local: false,
            setup: None,
            plan_digest: Digest::of_bytes(b"plan"),
            manifest_digest: Digest::of_bytes(b"manifest"),
            commands: Vec::new(),
            command_timeout_ms: timeout,
            deadline_ms: None,
            resource_wait_timeout_ms: None,
            has_secret_bundle: false,
            artifacts: Vec::new(),
            outputs: Vec::new(),
        }
    }

    fn tasks(specs: &[(&str, Option<u64>)]) -> Vec<(String, TaskSpec)> {
        specs
            .iter()
            .map(|(id, timeout)| (id.to_string(), spec(*timeout)))
            .collect()
    }

    #[test]
    fn the_key_is_the_same_for_the_same_inputs_and_changes_with_each() {
        let base = tasks(&[("a", None), ("b", Some(5))]);
        let k = key("1.0.0", "src_x", &base).unwrap();
        assert_eq!(k, key("1.0.0", "src_x", &base.clone()).unwrap());
        assert_ne!(k, key("1.0.1", "src_x", &base).unwrap());
        assert_ne!(k, key("1.0.0", "src_y", &base).unwrap());
        assert_ne!(
            k,
            key("1.0.0", "src_x", &tasks(&[("a", None), ("b", Some(6))])).unwrap()
        );
        assert_ne!(
            k,
            key("1.0.0", "src_x", &tasks(&[("a", None), ("c", Some(5))])).unwrap()
        );
        assert_ne!(k, key("1.0.0", "src_x", &tasks(&[("a", None)])).unwrap());
        assert_ne!(
            k,
            key("1.0.0", "src_x", &tasks(&[("b", Some(5)), ("a", None)])).unwrap()
        );
        let mut other = base.clone();
        other[0].1.plan_digest = Digest::of_bytes(b"other plan");
        assert_ne!(k, key("1.0.0", "src_x", &other).unwrap());
        let mut other = base.clone();
        other[0].1.manifest_digest = Digest::of_bytes(b"other manifest");
        assert_ne!(k, key("1.0.0", "src_x", &other).unwrap());
    }

    #[test]
    fn the_key_does_not_depend_on_the_order_of_fields() {
        let a = canonical(json!({"b": 1, "a": {"d": [ {"y": 1, "x": 2} ], "c": 3}}));
        // objects are sorted at every depth, arrays keep their order
        assert_eq!(a.to_string(), r#"{"a":{"c":3,"d":[{"x":2,"y":1}]},"b":1}"#);
        assert_eq!(canonical(json!([2, 1])).to_string(), "[2,1]");
    }

    fn plan(jobs: &[(&str, &[&str])]) -> local_ci::FrozenPlan {
        use crate::ci::execute::tests::{fixture, WORKFLOW};
        let mut plan = fixture(WORKFLOW).plan.clone();
        let template = plan.tasks[0].clone();
        plan.tasks = jobs
            .iter()
            .enumerate()
            .map(|(i, (workflow, jobs))| {
                let mut task = template.clone();
                task.id = format!("t{i}");
                task.workflow = workflow.to_string();
                task.jobs = jobs.iter().map(|j| j.to_string()).collect();
                task
            })
            .collect();
        plan
    }

    #[test]
    fn the_flag_or_an_entry_that_names_a_task_runs_again() {
        let p = plan(&[
            (".github/workflows/ci.yml", &["lint", "unit"]),
            (".github/workflows/e2e.yml", &["browser"]),
        ]);
        assert!(!excluded(false, &[], &p));
        assert!(excluded(true, &[], &p));
        assert!(excluded(true, &[], &plan(&[])));
        assert!(excluded(false, &["ci.yml".into()], &p));
        assert!(excluded(false, &["ci.yml:unit".into()], &p));
        assert!(excluded(false, &["e2e.yml:browser".into()], &p));
        assert!(!excluded(false, &["e2e.yml:unit".into()], &p));
        assert!(!excluded(false, &["other.yml".into()], &p));
    }

    #[test]
    fn only_a_run_that_passed_with_the_same_tasks_stands_for_the_new_one() {
        let ids = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let plan = ids(&["a", "b"]);
        assert!(passed(Computed::Success, &ids(&["b", "a"]), &plan));
        assert!(passed(Computed::Success, &ids(&["a", "b", "a"]), &plan));
        for other in [
            Computed::Failure,
            Computed::Error,
            Computed::Cancelled,
            Computed::Pending,
        ] {
            assert!(!passed(other, &plan, &plan));
        }
        assert!(!passed(Computed::Success, &ids(&["a"]), &plan));
        assert!(!passed(Computed::Success, &ids(&["a", "b", "c"]), &plan));
        assert!(!passed(Computed::Success, &ids(&[]), &plan));
    }

    #[test]
    fn a_failure_or_an_error_stops_the_look_and_what_says_nothing_goes_on() {
        let ids = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let plan = ids(&["a", "b"]);
        assert_eq!(verdict(Computed::Success, &plan, &plan), Verdict::Reuse);
        assert_eq!(verdict(Computed::Failure, &plan, &plan), Verdict::Stop);
        assert_eq!(verdict(Computed::Error, &plan, &plan), Verdict::Stop);
        assert_eq!(verdict(Computed::Cancelled, &plan, &plan), Verdict::Next);
        assert_eq!(verdict(Computed::Pending, &plan, &plan), Verdict::Next);
        assert_eq!(
            verdict(Computed::Success, &ids(&["a"]), &plan),
            Verdict::Next
        );
        assert_eq!(
            verdict(Computed::Failure, &ids(&["a"]), &plan),
            Verdict::Stop
        );
        assert_eq!(
            format!(
                "{:?}/{:?}/{:?}",
                Verdict::Reuse,
                Verdict::Stop,
                Verdict::Next
            ),
            "Reuse/Stop/Next"
        );
    }

    /// A plan of `tasks` (id, workflow, jobs, depends on), with a workflow
    /// spec for each workflow named; `c.yml` uploads an artifact.
    fn graph(tasks: &[(&str, &str, &[&str], &[&str])]) -> FrozenPlan {
        let mut plan = fixture_plan();
        let template = plan.tasks[0].clone();
        let workflow = plan.workflows[0].clone();
        plan.tasks = tasks
            .iter()
            .map(|(id, file, jobs, needs)| {
                let mut task = template.clone();
                task.id = id.to_string();
                task.workflow = file.to_string();
                task.jobs = jobs.iter().map(|j| j.to_string()).collect();
                task.depends_on = needs.iter().map(|d| d.to_string()).collect();
                task
            })
            .collect();
        let mut files: Vec<&str> = tasks.iter().map(|t| t.1).collect();
        files.dedup();
        plan.workflows = files
            .iter()
            .map(|file| {
                let mut spec = workflow.clone();
                spec.file = file.to_string();
                let uses = match *file {
                    "c.yml" => Some("actions/upload-artifact@v4"),
                    "e.yml" => Some("./.github/actions/publish"),
                    _ => None,
                };
                if let Some(uses) = uses {
                    let mut step = spec.jobs[0].steps[0].clone();
                    step.uses = Some(uses.into());
                    spec.jobs[0].steps.push(step);
                }
                spec
            })
            .collect();
        plan
    }

    fn fixture_plan() -> FrozenPlan {
        use crate::ci::execute::tests::{fixture, WORKFLOW};
        fixture(WORKFLOW).plan.clone()
    }

    #[test]
    fn a_plan_with_a_matrix_is_reused_only_whole() {
        let mut p = graph(&[("a", "a.yml", &["a"], &[])]);
        assert!(unit_reuse_applies(&p));
        p.tasks[0].dynamic_matrix = true;
        assert!(!unit_reuse_applies(&p));
        p.tasks[0].dynamic_matrix = false;
        p.tasks[0].variant = Some(local_ci::dag::TaskVariant {
            group: "g".into(),
            index: 0,
            values: Default::default(),
            label: "l".into(),
        });
        assert!(!unit_reuse_applies(&p));
    }

    #[test]
    fn tasks_that_need_one_another_share_a_job_or_artifacts_are_one_unit() {
        let p = graph(&[
            ("a0", "a.yml", &["build"], &[]),
            ("a1", "a.yml", &["lint"], &[]),
            ("a2", "a.yml", &["test"], &["a0"]),
            ("b0", "b.yml", &["build"], &["b2"]),
            ("b1", "b.yml", &["other"], &[]),
            ("b2", "b.yml", &["first"], &[]),
            ("a3", "a.yml", &["test", "more"], &[]),
            ("c0", "c.yml", &["x"], &[]),
            ("c1", "c.yml", &["y"], &[]),
            ("d0", "d.yml", &["lint"], &[]),
            ("e0", "e.yml", &["x"], &[]),
            ("e1", "e.yml", &["y"], &[]),
        ]);
        // a0 <- a2 shares `test` with a3; b0 needs b2 (a later task); the
        // jobs of c.yml exchange artifacts, and those of e.yml run a local
        // action that may; `lint` of a.yml and of d.yml are different jobs.
        assert_eq!(
            units(&p),
            vec![
                vec![0, 2, 6],
                vec![1],
                vec![3, 5],
                vec![4],
                vec![7, 8],
                vec![9],
                vec![10, 11]
            ]
        );
        assert!(units(&graph(&[])).is_empty());
        // A chain joins through every step of it.
        let chain = graph(&[
            ("t0", "a.yml", &["j0"], &[]),
            ("t1", "a.yml", &["j1"], &[]),
            ("t2", "a.yml", &["j2"], &["t1"]),
            ("t3", "a.yml", &["j3"], &["t2", "t0"]),
        ]);
        assert_eq!(units(&chain), vec![vec![0, 1, 2, 3]]);
        // A workflow the plan has no spec of shares nothing.
        let mut lone = graph(&[("c0", "c.yml", &["x"], &[]), ("c1", "c.yml", &["y"], &[])]);
        lone.workflows.clear();
        assert_eq!(units(&lone), vec![vec![0], vec![1]]);
    }

    #[test]
    fn a_split_job_and_the_job_that_needs_it_are_one_unit_named_by_the_job() {
        use crate::ci::shards::tests::{group, split_plan};
        let p = split_plan(false);
        let all: Vec<usize> = (0..p.tasks.len()).collect();
        assert_eq!(units(&p), vec![all.clone()]);
        let g = group(&p).id.clone();
        let ids = report_ids(&p, &all);
        assert_eq!(ids[0], g);
        assert_eq!(ids.len(), 2, "{ids:?}");
        assert!(!ids.contains(&p.tasks[0].id));
        // Every task gone leaves no plan.
        let gone = p.tasks.iter().map(|t| t.id.clone()).collect();
        assert!(without(&p, &gone).is_none());
    }

    fn filter(paths: &[&str], ignore: &[&str]) -> PathFilter {
        PathFilter {
            paths: paths.iter().map(|p| p.to_string()).collect(),
            paths_ignore: ignore.iter().map(|p| p.to_string()).collect(),
        }
    }

    #[test]
    fn a_workflow_reads_its_paths_unless_a_job_runs_what_they_may_not_name() {
        let mut w = fixture_plan().workflows[0].clone();
        w.path_filter = None;
        assert!(scope(&w).is_none());
        w.path_filter = Some(filter(&[], &[]));
        assert!(scope(&w).is_none());
        w.path_filter = Some(filter(&["front/**"], &[]));
        assert_eq!(scope(&w), Some(&filter(&["front/**"], &[])));
        w.path_filter = Some(filter(&[], &["docs/**"]));
        assert!(scope(&w).is_some());
        w.jobs[0].steps[0].uses = Some("actions/checkout@v4".into());
        assert!(scope(&w).is_some());
        w.jobs[0].steps[0].uses = Some("./.github/actions/setup".into());
        assert!(scope(&w).is_none());
        w.jobs[0].steps[0].uses = None;
        w.jobs[1].reusable = Some("./.github/workflows/other.yml".into());
        assert!(scope(&w).is_none());
    }

    #[test]
    fn a_path_is_read_when_paths_take_it_or_paths_ignore_does_not() {
        let paths = filter(&["front/**", "!front/docs/**"], &[]);
        assert!(in_scope(&paths, "front/a.ts"));
        assert!(!in_scope(&paths, "front/docs/a.md"));
        assert!(!in_scope(&paths, "back/a.rs"));
        let ignore = filter(&[], &["docs/**"]);
        assert!(!in_scope(&ignore, "docs/a.md"));
        assert!(in_scope(&ignore, "src/a.rs"));
        // `paths` decides when both are given.
        let both = filter(&["src/**"], &["src/**"]);
        assert!(in_scope(&both, "src/a.rs"));
    }

    fn entry(path: &str, hash: &str) -> local_ci::source::FileEntry {
        local_ci::source::FileEntry {
            path: local_ci::source::RelPath(path.as_bytes().to_vec()),
            mode: 0o100644,
            size: 1,
            hash: hash.into(),
        }
    }

    #[test]
    fn the_inputs_of_a_scoped_unit_are_its_files_and_what_every_unit_reads() {
        let f = filter(&["front/**"], &[]);
        let dirs = vec!["ci/flows/".to_string()];
        let base_files = [
            "Cargo.lock",
            ".github/workflows/front.yml",
            ".github/actions/setup/action.yml",
            "ci/flows/other.yml",
            "tools/package.json",
            "back/b.rs",
            "front/a.ts",
            "cinder/x",
        ];
        let files = |changed: Option<&str>| -> Vec<local_ci::source::FileEntry> {
            base_files
                .iter()
                .map(|path| entry(path, if Some(*path) == changed { "2" } else { "1" }))
                .collect()
        };
        let rest = json!({"lfs": []});
        let at = |entries: &[local_ci::source::FileEntry], rest: &Value, source: &str| {
            inputs(Some(&f), &dirs, source, entries, rest).unwrap()
        };
        let base = at(&files(None), &rest, "src_a");
        // Another source whose files outside what the unit reads differ.
        for other in ["back/b.rs", "cinder/x"] {
            assert_eq!(base, at(&files(Some(other)), &rest, "src_b"), "{other}");
        }
        // The scope, the root, `.github/`, the workflow directories and
        // every package.json are read.
        for read in [
            "front/a.ts",
            "Cargo.lock",
            ".github/workflows/front.yml",
            ".github/actions/setup/action.yml",
            "ci/flows/other.yml",
            "tools/package.json",
        ] {
            assert_ne!(base, at(&files(Some(read)), &rest, "src_a"), "{read}");
        }
        assert_ne!(base, at(&files(None), &json!({"lfs": [1]}), "src_a"));
        // A file of the scope that comes or goes.
        let mut more = files(None);
        more.push(entry("front/b.ts", "1"));
        assert_ne!(base, at(&more, &rest, "src_a"));
        // Without a scope, the source is what is read.
        let whole = |source: &str, changed: Option<&str>| {
            inputs(None, &dirs, source, &files(changed), &rest).unwrap()
        };
        assert_eq!(whole("src_a", None), whole("src_a", Some("front/a.ts")));
        assert_ne!(whole("src_a", None), whole("src_b", None));
        assert_ne!(whole("src_a", None), base);
    }

    #[test]
    fn a_pass_of_a_unit_stands_for_a_day() {
        assert_eq!(
            std::time::Duration::from_millis(UNIT_TTL_MS),
            std::time::Duration::from_secs(24 * 60 * 60)
        );
    }

    #[test]
    fn a_check_against_an_advisory_database_is_volatile() {
        let mut w = fixture_plan().workflows[0].clone();
        let jobs = vec![w.jobs[0].id.clone()];
        let with = |w: &mut WorkflowSpec, run: &str| {
            w.jobs[0].steps[0].run = Some(run.into());
        };
        assert!(!volatile(&w, &jobs));
        for run in [
            "cargo audit",
            "npm AUDIT --json",
            "osv-scanner .",
            "pip-advisory-db",
        ] {
            with(&mut w, run);
            assert!(volatile(&w, &jobs), "{run}");
            // only for the jobs of the unit
            assert!(!volatile(&w, &[w.jobs[1].id.clone()]), "{run}");
        }
        for run in [
            "npm ci --no-audit",
            "auditor check",
            "./audit_log.sh",
            "true",
        ] {
            with(&mut w, run);
            assert!(!volatile(&w, &jobs), "{run}");
        }
        w.jobs[0].steps[0].run = None;
        assert!(!volatile(&w, &jobs));
    }

    #[test]
    fn a_unit_key_holds_what_the_unit_runs_and_reads_and_not_the_digests_of_the_whole() {
        let p = graph(&[
            ("a0", "a.yml", &["build"], &[]),
            ("a1", "a.yml", &["test"], &["a0"]),
            ("b0", "b.yml", &["build"], &[]),
        ]);
        let mut specs: Vec<(String, TaskSpec)> =
            p.tasks.iter().map(|t| (t.id.clone(), spec(None))).collect();
        let input = Digest::of_bytes(b"inputs");
        let unit = [0, 1];
        let k = |p: &FrozenPlan, specs: &[(String, TaskSpec)]| {
            unit_key("1.0.0", "proj", p, &unit, specs, &input).unwrap()
        };
        let base = k(&p, &specs);
        // What names the whole source or plan, and the keys, are left out.
        let mut other = specs.clone();
        other[0].1.plan_digest = Digest::of_bytes(b"x");
        other[1].1.manifest_digest = Digest::of_bytes(b"y");
        assert_eq!(base, k(&p, &other));
        let mut ci_spec = specs.clone();
        for (_, s) in &mut ci_spec {
            s.ci = Some(
                serde_json::from_value(json!({
                    "task": {"plan_digest": Digest::of_bytes(b"p"), "task_id": "t", "inputs": {}},
                    "result_key": Digest::of_bytes(b"r"),
                    "unit_key": Digest::of_bytes(b"u"),
                }))
                .unwrap(),
            );
        }
        let with_ci = k(&p, &ci_spec);
        for (_, s) in &mut ci_spec {
            let ci = s.ci.as_mut().unwrap();
            ci.task.plan_digest = Digest::of_bytes(b"q");
            ci.result_key = None;
            ci.unit_key = Some(Digest::of_bytes(b"v"));
        }
        assert_eq!(with_ci, k(&p, &ci_spec));
        let mut plan_digest = p.clone();
        plan_digest.digest = "sha256:other".into();
        plan_digest.changed_files = vec!["back/x".into()];
        plan_digest.source.execution_commit = Some("abc".into());
        assert_eq!(base, k(&plan_digest, &specs));
        // A task of another unit is not in the key.
        let mut elsewhere = specs.clone();
        elsewhere[2].1.command_timeout_ms = Some(1);
        assert_eq!(base, k(&p, &elsewhere));
        // What the unit runs and reads, and where, is.
        assert_ne!(
            base,
            unit_key("1.0.1", "proj", &p, &unit, &specs, &input).unwrap()
        );
        assert_ne!(
            base,
            unit_key("1.0.0", "other", &p, &unit, &specs, &input).unwrap()
        );
        let other_input = Digest::of_bytes(b"other");
        assert_ne!(
            base,
            unit_key("1.0.0", "proj", &p, &unit, &specs, &other_input).unwrap()
        );
        assert_ne!(
            base,
            unit_key("1.0.0", "proj", &p, &[0], &specs, &input).unwrap()
        );
        specs[1].1.command_timeout_ms = Some(9);
        assert_ne!(base, k(&p, &specs));
        specs[1].1.command_timeout_ms = None;
        let changed = |f: &dyn Fn(&mut FrozenPlan)| {
            let mut q = p.clone();
            f(&mut q);
            k(&q, &specs)
        };
        assert_ne!(base, changed(&|q| q.branch = Some("other".into())));
        assert_ne!(base, changed(&|q| q.repository = Some("o/r".into())));
        assert_ne!(
            base,
            changed(&|q| q.config.link_node_modules = !q.config.link_node_modules)
        );
        assert_ne!(
            base,
            changed(&|q| q.workflows[0].env.push(("A".into(), "1".into())))
        );
        assert_ne!(
            base,
            changed(&|q| q.tasks[1].exclusive = !q.tasks[1].exclusive)
        );
        // The workflow of another unit is not.
        assert_eq!(
            base,
            changed(&|q| q.workflows[1].env.push(("A".into(), "1".into())))
        );
    }

    #[test]
    fn a_unit_key_holds_the_jobs_and_split_groups_of_its_tasks() {
        use crate::ci::shards::tests::split_plan;
        let p = split_plan(false);
        let specs: Vec<(String, TaskSpec)> =
            p.tasks.iter().map(|t| (t.id.clone(), spec(None))).collect();
        let all: Vec<usize> = (0..p.tasks.len()).collect();
        let input = Digest::of_bytes(b"inputs");
        let k = |p: &FrozenPlan| unit_key("1", "p", p, &all, &specs, &input).unwrap();
        let base = k(&p);
        let mut q = p.clone();
        q.shard_groups[0].fail_fast = !q.shard_groups[0].fail_fast;
        let group_changed = q
            .shard_groups
            .iter()
            .zip(&p.shard_groups)
            .any(|(a, b)| a != b);
        assert!(group_changed);
        assert_ne!(base, k(&q));
        let mut q = p.clone();
        let node = q
            .graph
            .nodes
            .iter_mut()
            .find(|n| n.job == "report")
            .unwrap();
        node.depends_on.push("extra".into());
        assert_ne!(base, k(&q));
    }

    #[test]
    fn an_entry_that_names_a_job_of_a_unit_runs_the_unit_again() {
        let p = graph(&[
            ("a0", ".github/workflows/ci.yml", &["lint"], &[]),
            ("a1", ".github/workflows/ci.yml", &["test", "unit"], &[]),
        ]);
        assert!(!unit_excluded(&[], &p, &[0, 1]));
        assert!(unit_excluded(&["ci.yml:unit".into()], &p, &[1]));
        assert!(!unit_excluded(&["ci.yml:unit".into()], &p, &[0]));
        assert!(unit_excluded(&["ci.yml".into()], &p, &[0]));
        assert!(!unit_excluded(&["other.yml".into()], &p, &[0, 1]));
    }

    #[test]
    fn a_unit_is_reused_only_when_a_clean_run_passed_every_task_of_it() {
        let ids = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let unit = ids(&["a", "b"]);
        let expected = ids(&["a", "b", "c"]);
        let v = |clean: bool, expected: &[String], lines: &[(&str, &str)]| {
            unit_verdict(clean, false, expected, lines, &unit)
        };
        let good = [("a", "success"), ("b", "skipped"), ("c", "failure")];
        assert_eq!(v(true, &expected, &good), Verdict::Reuse);
        // A task of the unit that failed where its lines do not say so.
        assert_eq!(
            unit_verdict(true, true, &expected, &good, &unit),
            Verdict::Stop
        );
        // Another unit's failure says nothing of this one; a job of it that
        // failed or left no result does, even before the run ended.
        assert_eq!(
            v(false, &expected, &[("a", "failure"), ("b", "success")]),
            Verdict::Stop
        );
        assert_eq!(
            v(true, &expected, &[("a", "success"), ("b", "no_result")]),
            Verdict::Stop
        );
        // A run that did not end cleanly, or did not run the whole unit,
        // says nothing.
        assert_eq!(v(false, &expected, &good), Verdict::Next);
        assert_eq!(v(true, &ids(&["a"]), &good), Verdict::Next);
        // A clean run that ran it without a line for each task, or with a
        // line that is neither a success nor a skip, is no pass.
        assert_eq!(v(true, &expected, &[("a", "success")]), Verdict::Stop);
        assert_eq!(
            v(true, &expected, &[("a", "success"), ("c", "success")]),
            Verdict::Stop
        );
        assert_eq!(
            v(true, &expected, &[("a", "success"), ("b", "cancelled")]),
            Verdict::Stop
        );
        // Two lines of one task (two jobs of it) must both pass.
        assert_eq!(
            v(
                true,
                &expected,
                &[("a", "success"), ("a", "cancelled"), ("b", "success")]
            ),
            Verdict::Stop
        );
    }

    #[test]
    fn a_plan_without_whole_units_keeps_the_rest_with_a_digest_of_its_own() {
        let p = fixture_plan();
        // build and test: test needs build.
        assert_eq!(p.tasks.len(), 2);
        let none = BTreeSet::new();
        let same = without(&p, &none).unwrap();
        assert_eq!(same.digest, p.digest);
        // A task whose unit index is out of range is refused.
        let mut bad_unit = p.clone();
        bad_unit.tasks[0].unit = 99;
        assert!(without(&bad_unit, &none).is_none());
        // Leaving out the job another needs leaves a plan that cannot run.
        let build: BTreeSet<String> = [p.tasks[0].id.clone()].into();
        assert!(without(&p, &build).is_none());
        // Leaving out the job that needs another keeps the one it needs.
        let test: BTreeSet<String> = [p.tasks[1].id.clone()].into();
        let rest = without(&p, &test).unwrap();
        assert_eq!(rest.tasks, vec![p.tasks[0].clone()]);
        assert!(rest.graph.nodes.iter().all(|n| n.job != "test"));
        assert_eq!(rest.graph.nodes.len() + 1, p.graph.nodes.len());
        assert_ne!(rest.digest, p.digest);
        assert_eq!(rest.digest, rest.compute_digest().unwrap());
        rest.verify().unwrap();
        // A job left that needs one gone is refused too.
        let mut q = p.clone();
        q.tasks[0].depends_on.clear();
        q.tasks[1].depends_on.clear();
        assert!(without(&q, &build).is_none());
        // Split groups of the units gone go with them.
        use crate::ci::shards::tests::split_plan;
        let s = split_plan(false);
        let report = s
            .tasks
            .iter()
            .find(|t| t.shard.is_none())
            .unwrap()
            .id
            .clone();
        let shards: BTreeSet<String> = s
            .tasks
            .iter()
            .filter(|t| t.id != report)
            .map(|t| t.id.clone())
            .collect();
        let mut q = s.clone();
        for t in &mut q.tasks {
            t.depends_on.clear();
        }
        for job in &mut q.workflows[0].jobs {
            job.needs.clear();
        }
        let rest = without(&q, &shards).unwrap();
        assert_eq!(rest.shard_groups.len() + 1, q.shard_groups.len());
        assert!(rest
            .shard_groups
            .iter()
            .all(|g| g.shards == [report.clone()]));
        assert_eq!(rest.tasks.len(), 1);
    }
}
