//! Reuse of a run of `belt ci` that passed (spec 第8章「計算結果のreuse」).
//!
//! `belt ci` keys a run by what it would submit: belt's version, the source,
//! and every task of the frozen plan as it is queued (the plan by its digest,
//! the manifest, the requirements, the frozen toolchains, the timeout), before
//! discovery stages it on the members at hand. When a run with the same key
//! passed, `belt ci` reports that run and starts none. `--no-cache`, and a
//! `[ci] no_cache` entry that names a workflow or job of the plan, always run
//! again. This module decides; the caller reads the store and submits.

use crate::coordinator::TaskSpec;
use crate::ids::Digest;
use serde_json::{json, Map, Value};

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
}
