//! Shared pure job evaluation extracted from Runner::run_job.
//!
//! Legacy worker evaluation preserves expansion before per-variant conditions.
//! Portable evaluation opts into early condition/context validation and bounded
//! expansion, while reusing the same expression/matrix/display implementation.
use crate::dag::TaskShard;
use crate::expr::{self, Ctx, Status};
use crate::matrix;
use crate::workflow::Job;
use anyhow::Result;
use serde_json::{json, Map, Value};
use std::collections::HashSet;
pub(crate) const PORTABLE_OUTPUT_BYTES: usize = 1024 * 1024;
const PORTABLE_EVALUATION_BYTES: usize = 8 * 1024 * 1024;
fn bounded(ctx: Ctx<'_>, portable: bool) -> Ctx<'_> {
    if portable {
        ctx.with_output_limit(PORTABLE_OUTPUT_BYTES)
    } else {
        ctx
    }
}

#[derive(Debug)]
pub(crate) enum Decision {
    Run(Map<String, Value>),
    Skip(String),
    Error(String),
}
#[derive(Debug)]
pub(crate) struct EvaluatedEntry {
    pub display: String,
    pub decision: Decision,
}
#[derive(Debug)]
pub(crate) struct JobEvaluation {
    pub entries: Vec<EvaluatedEntry>,
    pub(crate) budget_exceeded: bool,
}
impl JobEvaluation {
    fn budget(display: String, reason: &str) -> Self {
        let mut result = Self::terminal(display, Decision::Error(reason.into()));
        result.budget_exceeded = true;
        result
    }
    fn terminal(display: String, decision: Decision) -> Self {
        Self {
            entries: vec![EvaluatedEntry { display, decision }],
            budget_exceeded: false,
        }
    }
}
#[allow(clippy::too_many_arguments)]
pub(crate) fn evaluate_job(
    job: &Job,
    github: Value,
    runner: Value,
    needs: &Map<String, Value>,
    ancestor_failed: bool,
    run_cancelled: bool,
    only: Option<usize>,
    shard: Option<&TaskShard>,
    // the `vars` and `inputs` the run is given (see `crate::facts`)
    facts: Option<&Map<String, Value>>,
) -> JobEvaluation {
    evaluate_inner(
        job,
        github,
        runner,
        needs,
        ancestor_failed,
        run_cancelled,
        only,
        shard,
        None,
        false,
        facts,
    )
}

pub(crate) fn evaluate_portable(
    job: &Job,
    contexts: &Map<String, Value>,
    needs: &Map<String, Value>,
    ancestor_failed: bool,
    run_cancelled: bool,
    limit: usize,
) -> JobEvaluation {
    evaluate_inner(
        job,
        contexts.get("github").cloned().unwrap_or(json!({})),
        json!({}),
        needs,
        ancestor_failed,
        run_cancelled,
        None,
        None,
        Some((contexts, limit)),
        false,
        None,
    )
}

/// Atomic replay uses legacy expansion-before-if order with bounded allocations.
/// Resource refusal is not a fabricated one-report worker matrix failure.
pub(crate) fn evaluate_atomic(
    job: &Job,
    github: Value,
    needs: &Map<String, Value>,
    ancestor_failed: bool,
    run_cancelled: bool,
) -> Result<JobEvaluation> {
    let result = evaluate_inner(
        job,
        github,
        json!({}),
        needs,
        ancestor_failed,
        run_cancelled,
        None,
        None,
        None,
        true,
        None,
    );
    anyhow::ensure!(
        !result.budget_exceeded,
        "atomic membership evaluation budget exceeded"
    );
    Ok(result)
}

/// The status functions of an `if:` (`cond`) over the jobs `ids` (their
/// results in `needs`), as on GitHub: `success()` when every one succeeded
/// (a skipped one does not count), `failure()` when one failed, or any job
/// further up did, `cancelled()` when the run was cancelled; and why the
/// job is not run when the `if:` is false.
fn status_over(
    ids: &[&String],
    needs: &Map<String, Value>,
    cond: Option<&str>,
    ancestor_failed: bool,
    run_cancelled: bool,
) -> (expr::StatusFns, &'static str) {
    let results: Vec<&str> = ids
        .iter()
        .filter_map(|n| needs.get(n.as_str()))
        .map(|v| v["result"].as_str().unwrap_or("success"))
        .collect();
    let any_result = |r: &str| results.contains(&r);
    let fns = expr::StatusFns {
        success: results.iter().all(|r| *r == "success"),
        failure: ancestor_failed || any_result("failure"),
        cancelled: run_cancelled,
    };
    let why = if fns.success || !expr::success_gated(cond) {
        "if: false"
    } else if any_result("failure") {
        "needs failed"
    } else if any_result("cancelled") {
        "needs cancelled"
    } else if any_result("skipped") {
        "needs skipped"
    } else {
        "if: false"
    };
    (fns, why)
}

#[allow(clippy::too_many_arguments)]
fn evaluate_inner(
    job: &Job,
    github: Value,
    runner: Value,
    needs: &Map<String, Value>,
    ancestor_failed: bool,
    run_cancelled: bool,
    only: Option<usize>,
    shard: Option<&TaskShard>,
    portable: Option<(&Map<String, Value>, usize)>,
    bounded_legacy: bool,
    facts: Option<&Map<String, Value>>,
) -> JobEvaluation {
    let allocation_bounds = portable.is_some() || bounded_legacy;
    let base_name = job.name.clone().unwrap_or_else(|| job.id.clone());
    let needs_of_job: Map<String, Value> = job
        .needs
        .iter()
        .filter_map(|n| needs.get(n).map(|v| (n.clone(), v.clone())))
        .collect();
    // The status functions of a job, as on GitHub: `success()` when every
    // job it needs succeeded (a skipped one does not count), `failure()`
    // when one failed, or any job further up did, `cancelled()` when the
    // run was cancelled.
    // A job of a called workflow reads the status of the jobs it needs
    // there, not of every job it waits for (the caller's `if:` reads the
    // caller's).
    let status_of: Vec<&String> = match &job.call {
        Some(call) if call.jobs.is_empty() && !call.layers.is_empty() => call.layers
            [call.layers.len() - 1]
            .needs
            .iter()
            .map(|(_, real)| real)
            .collect(),
        _ => job.needs.iter().collect(),
    };
    let status = |ids: &[&String], cond: Option<&str>| {
        status_over(ids, &needs_of_job, cond, ancestor_failed, run_cancelled)
    };
    let (needs_fns, why) = status(&status_of, job.cond.as_deref());
    // why a job that is not run by its `if:` is not run
    let why_not = || why;
    let mut ctx_map = Map::new();
    ctx_map.insert("github".into(), github);
    ctx_map.insert("needs".into(), Value::Object(needs_of_job.clone()));
    ctx_map.insert("runner".into(), runner);
    ctx_map.insert("inputs".into(), json!({}));
    ctx_map.insert("vars".into(), json!({}));
    ctx_map.insert("env".into(), json!({}));
    ctx_map.insert("matrix".into(), json!({}));
    ctx_map.insert("strategy".into(), json!({}));

    if let Some(contexts) = portable.map(|(c, _)| c).or(facts) {
        for root in ["vars", "inputs"] {
            if let Some(value) = contexts.get(root) {
                ctx_map.insert(root.into(), value.clone());
            }
        }
    }
    if let Some(why) = &job.invalid {
        return JobEvaluation::terminal(base_name, Decision::Error(why.clone()));
    }
    // a job of a called reusable workflow runs when each call's `if:` holds
    // (read in the caller's scope), and reads the inputs of the call
    if let Some(call) = &job.call {
        let gate = |layer: &crate::workflow::CallLayer, scope: &Map<String, Value>| {
            let after: Vec<&String> = layer.after.iter().collect();
            let (fns, why) = status(&after, layer.cond.as_deref());
            if let (Some(cond), true) = (&layer.cond, portable.is_some()) {
                expr::validate_portable_context(
                    cond,
                    true,
                    expr::PortableStage::JobIf,
                    Some(scope),
                )?;
            }
            let ctx = bounded(Ctx::with_fns(scope, fns), allocation_bounds);
            Ok((!expr::condition(layer.cond.as_deref(), &ctx)?).then(|| why.to_string()))
        };
        match crate::expand::call_scope(call, &ctx_map, &gate) {
            Ok((_, _, Some(why))) => {
                return JobEvaluation::terminal(base_name, Decision::Skip(why))
            }
            Ok((inputs, needs, None)) => {
                ctx_map.insert("inputs".into(), inputs);
                if let Some(needs) = needs {
                    ctx_map.insert("needs".into(), needs);
                }
            }
            Err(e) => return JobEvaluation::terminal(base_name, Decision::Error(format!("{e:#}"))),
        }
    }
    if portable.is_some() {
        let check = || -> Result<bool> {
            if let Some(cond) = &job.cond {
                expr::validate_portable_context(
                    cond,
                    true,
                    expr::PortableStage::JobIf,
                    Some(&ctx_map),
                )?;
            }
            expr::condition(
                job.cond.as_deref(),
                &bounded(Ctx::with_fns(&ctx_map, needs_fns), true),
            )
        };
        match check() {
            Ok(false) => {
                return JobEvaluation::terminal(base_name, Decision::Skip(why_not().into()))
            }
            Err(e) => {
                return JobEvaluation::terminal(base_name, Decision::Error(format!("if: {e:#}")))
            }
            Ok(true) => {}
        }
        if job.max_parallel == Some(0) {
            return JobEvaluation::terminal(
                base_name,
                Decision::Error("strategy.max-parallel: must be positive".into()),
            );
        }
    }
    // The matrix may be an expression over `needs`.
    let combos = match &job.matrix {
        None => vec![Map::new()],
        Some(m) => {
            let ctx = bounded(Ctx::new(&ctx_map, Status::Success), allocation_bounds);
            let raw = matrix::yaml_to_json(m);
            let value = if portable.is_some() {
                validate_strings(&raw, &ctx_map, expr::PortableStage::Matrix)
                    .and_then(|()| eval_strings(&raw, &ctx))
            } else {
                eval_strings(&raw, &ctx)
            };
            match value.and_then(|v| match portable {
                Some((_, 0)) => anyhow::bail!("matrix expansion data budget exhausted"),
                Some((_, limit)) => matrix::expand_portable(&v, limit, PORTABLE_OUTPUT_BYTES),
                None if bounded_legacy => matrix::expand_portable(&v, 4096, PORTABLE_OUTPUT_BYTES),
                None => matrix::expand(&v),
            }) {
                Ok(c) => c,
                Err(e) => {
                    let budget_exceeded =
                        e.downcast_ref::<expr::EvaluationBudgetExceeded>().is_some();
                    let mut result = JobEvaluation::terminal(
                        base_name,
                        Decision::Error(format!("matrix: {e:#}")),
                    );
                    result.budget_exceeded = budget_exceeded;
                    return result;
                }
            }
        }
    };
    // a `container:` that names an image runs in it (see `crate::exec`)
    if job.container && job.container_spec.is_none() {
        return JobEvaluation::terminal(
            base_name,
            Decision::Skip("container: names no image".into()),
        );
    }
    if let Some(u) = &job.reusable {
        return JobEvaluation::terminal(
            base_name,
            Decision::Skip(if portable.is_some() {
                "reusable workflow is not supported".into()
            } else {
                format!("reusable workflow {u} is not supported")
            }),
        );
    }

    if portable.is_some() {
        if let Some(name) = &job.name {
            // Matrix/strategy keys are validated for availability by stage;
            // actual values are supplied for each member below.
            if let Err(e) = expr::validate_portable_context(
                name,
                false,
                expr::PortableStage::Name,
                Some(&ctx_map),
            ) {
                return JobEvaluation::terminal(base_name, Decision::Error(format!("name: {e:#}")));
            }
        }
    }
    if allocation_bounds && expr::serialized_size(&job.name, PORTABLE_OUTPUT_BYTES).is_err() {
        return JobEvaluation::budget(base_name, "name: byte budget exceeded");
    }
    // Combinations that pass `if:` run after this loop.
    let mut evaluated_bytes = 0usize;
    let mut entries = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let total = combos.len();
    for (idx, combo) in combos.into_iter().enumerate() {
        if allocation_bounds {
            let next =
                expr::serialized_size(&(&ctx_map, &combo, &job.name), PORTABLE_EVALUATION_BYTES)
                    .ok()
                    .and_then(|bytes| evaluated_bytes.checked_add(bytes));
            if next.is_none_or(|bytes| bytes > PORTABLE_EVALUATION_BYTES) {
                return JobEvaluation::budget(base_name, "evaluation byte budget exceeded");
            }
        }
        let mut cm = ctx_map.clone();
        cm.insert("matrix".into(), Value::Object(combo.clone()));
        cm.insert(
            "strategy".into(),
            json!({"job-index": idx, "job-total": total}),
        );
        let mut display = {
            let ctx = bounded(Ctx::new(&cm, Status::Success), allocation_bounds);
            match &job.name {
                Some(n) if n.contains("${{") => match expr::interpolate(n, &ctx) {
                    Ok(value) => value,
                    Err(e)
                        if bounded_legacy
                            && e.downcast_ref::<expr::EvaluationBudgetExceeded>().is_some() =>
                    {
                        return JobEvaluation::budget(base_name, "name: byte budget exceeded");
                    }
                    Err(e) if portable.is_some() => {
                        return JobEvaluation::terminal(
                            base_name,
                            Decision::Error(format!("name: {e:#}")),
                        )
                    }
                    Err(_) => n.clone(),
                },
                Some(n) if !combo.is_empty() => format!("{n} ({})", matrix::describe(&combo)),
                Some(n) => n.clone(),
                None if !combo.is_empty() => {
                    format!("{} ({})", job.id, matrix::describe(&combo))
                }
                None => job.id.clone(),
            }
        };
        if allocation_bounds && expr::serialized_size(&display, PORTABLE_OUTPUT_BYTES).is_err() {
            return JobEvaluation::budget(base_name, "name: byte budget exceeded");
        }
        // each shard of a job has a name (and so a log) of its own
        if let Some(t) = shard {
            display = format!("{display} (shard {}/{})", t.index + 1, t.count);
        }
        // a name over some of the matrix only: keep the entries (and their logs) apart
        if !seen.insert(display.clone()) {
            display = format!("{display} #{}", idx + 1);
            seen.insert(display.clone());
        }
        if only.is_some_and(|o| o != idx) {
            continue;
        }
        if allocation_bounds {
            let next = expr::serialized_size(&(&cm, &display), PORTABLE_EVALUATION_BYTES)
                .ok()
                .and_then(|bytes| evaluated_bytes.checked_add(bytes));
            match next {
                Some(bytes) if bytes <= PORTABLE_EVALUATION_BYTES => evaluated_bytes = bytes,
                _ => return JobEvaluation::budget(base_name, "evaluation byte budget exceeded"),
            }
        }
        let run_it = {
            let ctx = bounded(Ctx::with_fns(&cm, needs_fns), allocation_bounds);
            expr::condition(job.cond.as_deref(), &ctx)
        };
        let decision = match run_it {
            Ok(true) => Decision::Run(cm),
            Ok(false) => Decision::Skip(why_not().into()),
            Err(e) => Decision::Error(format!("if: {e:#}")),
        };
        entries.push(EvaluatedEntry { display, decision });
    }

    JobEvaluation {
        entries,
        budget_exceeded: false,
    }
}

pub(crate) fn validate_strings(
    value: &Value,
    contexts: &Map<String, Value>,
    stage: expr::PortableStage,
) -> Result<()> {
    match value {
        Value::String(s) => expr::validate_portable_context(s, false, stage, Some(contexts)),
        Value::Array(a) => a
            .iter()
            .try_for_each(|v| validate_strings(v, contexts, stage)),
        Value::Object(m) => m
            .values()
            .try_for_each(|v| validate_strings(v, contexts, stage)),
        _ => Ok(()),
    }
}

/// Evaluate every `${{ }}` string inside a JSON value, keeping the result's type.
pub(crate) fn eval_strings(v: &Value, ctx: &Ctx) -> Result<Value> {
    ctx.check_value(v)?;
    let result = match v {
        Value::String(s) => expr::interpolate_value(s, ctx)?,
        Value::Array(a) => Value::Array(
            a.iter()
                .map(|x| eval_strings(x, ctx))
                .collect::<Result<_>>()?,
        ),
        Value::Object(o) => Value::Object(
            o.iter()
                .map(|(k, x)| Ok((k.clone(), eval_strings(x, ctx)?)))
                .collect::<Result<_>>()?,
        ),
        other => other.clone(),
    };
    ctx.check_value(&result)?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn job(text: &str) -> Job {
        crate::workflow::parse("ci.yml", &format!("on: push\njobs:\n  test:\n{text}"))
            .unwrap()
            .jobs
            .remove(0)
    }
    fn evaluate(job: &Job, needs: &Map<String, Value>, only: Option<usize>) -> JobEvaluation {
        evaluate_job(
            job,
            json!({"workspace": "/actual-worker/root"}),
            json!({"os": "actual-worker-os", "temp": "/actual-worker/tmp"}),
            needs,
            false,
            false,
            only,
            None,
            None,
        )
    }
    #[test]
    fn the_runs_vars_and_inputs_reach_the_if_and_the_job() {
        let j = job("    if: vars.GO == 'yes' && inputs.n == 2\n    runs-on: x\n    steps: []\n");
        let facts = json!({"vars": {"GO": "yes"}, "inputs": {"n": 2}})
            .as_object()
            .unwrap()
            .clone();
        let run = |facts: Option<&Map<String, Value>>| {
            evaluate_job(
                &j,
                json!({}),
                json!({}),
                &Map::new(),
                false,
                false,
                None,
                None,
                facts,
            )
        };
        assert!(matches!(
            &run(Some(&facts)).entries[0].decision,
            Decision::Run(cm) if cm["vars"] == json!({"GO": "yes"}) && cm["inputs"] == json!({"n": 2})
        ));
        assert!(matches!(
            &run(None).entries[0].decision,
            Decision::Skip(why) if why == "if: false"
        ));
    }
    #[test]
    fn an_invalid_job_ends_in_its_error_before_anything_else() {
        let mut j = job("    if: false\n    runs-on: x\n    steps: []\n");
        j.invalid = Some("action ./x: no action.yml".into());
        let legacy = evaluate(&j, &Map::new(), None);
        assert_eq!(legacy.entries.len(), 1);
        assert!(
            matches!(&legacy.entries[0].decision, Decision::Error(why) if why == "action ./x: no action.yml")
        );
        let contexts = json!({"github": {}, "vars": {}, "inputs": {}})
            .as_object()
            .unwrap()
            .clone();
        let portable = evaluate_portable(&j, &contexts, &Map::new(), false, false, 4);
        assert!(
            matches!(&portable.entries[0].decision, Decision::Error(why) if why == "action ./x: no action.yml")
        );
    }
    /// Every job of a call is gated by the caller's `if:` over the caller's
    /// needs; a called job's own status functions read the jobs it needs in
    /// the called workflow, not every job it waits for.
    #[test]
    fn a_called_job_reads_the_status_of_the_jobs_it_needs_there() {
        use crate::workflow::{Call, CallLayer};
        let layer = |needs: &[(&str, &str)]| Call {
            layers: vec![CallLayer {
                needs: needs
                    .iter()
                    .map(|(a, r)| (a.to_string(), r.to_string()))
                    .collect(),
                after: vec!["pre".into()],
                ..Default::default()
            }],
            jobs: vec![],
        };
        let results = |pre: &str, first: &str| {
            json!({"pre": {"result": pre, "outputs": {}}, "c--first": {"result": first, "outputs": {}}})
                .as_object()
                .unwrap()
                .clone()
        };
        let decision =
            |j: &Job, r: &Map<String, Value>| evaluate(j, r, None).entries.swap_remove(0).decision;
        let mut first = job("    runs-on: x\n    steps: []\n");
        first.needs = vec!["pre".into()];
        first.call = Some(layer(&[]));
        let mut after = job("    runs-on: x\n    steps: []\n");
        after.needs = vec!["pre".into(), "c--first".into()];
        after.call = Some(layer(&[("first", "c--first")]));
        // none runs after the caller's need failed ...
        for j in [&first, &after] {
            assert!(matches!(
                decision(j, &results("failure", "success")),
                Decision::Skip(why) if why == "needs failed"
            ));
        }
        // ... unless the caller runs `always()`: then the jobs of the call
        // go by the jobs they need there
        for j in [&mut first, &mut after] {
            j.call.as_mut().unwrap().layers[0].cond = Some("always()".into());
            assert!(matches!(
                decision(j, &results("failure", "success")),
                Decision::Run(_)
            ));
        }
        assert!(matches!(
            decision(&after, &results("failure", "failure")),
            Decision::Skip(why) if why == "needs failed"
        ));
        // a job of the call that runs `always()` does not run when the
        // caller's `if:` is false; an `if:` that cannot be read is an error
        let mut late = after.clone();
        late.cond = Some("always()".into());
        late.call.as_mut().unwrap().layers[0].cond = Some("false".into());
        assert!(matches!(
            decision(&late, &results("success", "success")),
            Decision::Skip(why) if why == "if: false"
        ));
        late.call.as_mut().unwrap().layers[0].cond = Some("${{ (( }}".into());
        assert!(matches!(
            decision(&late, &results("success", "success")),
            Decision::Error(why) if why.starts_with("if: ")
        ));
        // the job that stands for the call reads every job it waits for
        let mut stand = after.clone();
        stand.call = Some(Call {
            layers: vec![],
            jobs: vec![("first".into(), "c--first".into())],
        });
        assert!(matches!(
            decision(&stand, &results("failure", "success")),
            Decision::Skip(why) if why == "needs failed"
        ));
        let mut layers = layer(&[("first", "c--first")]).layers;
        layers[0].cond = Some("always()".into());
        stand.call.as_mut().unwrap().layers = layers;
        assert!(matches!(
            decision(&stand, &results("failure", "success")),
            Decision::Skip(why) if why == "needs failed"
        ));
    }

    #[test]
    fn a_called_job_reads_the_inputs_and_needs_of_its_call() {
        use crate::workflow::{Call, CallInput, CallLayer};
        let mut j = job("    runs-on: x\n    steps: []\n");
        j.needs = vec!["first".into(), "c--b".into()];
        j.cond = Some("inputs.flag && needs.b.outputs.o == 'v'".into());
        j.call = Some(Call {
            layers: vec![CallLayer {
                inputs: vec![CallInput {
                    name: "flag".into(),
                    value: "${{ needs.first.outputs.f }}".into(),
                    kind: "boolean".into(),
                }],
                secrets: None,
                needs: vec![("b".into(), "c--b".into())],
                ..Default::default()
            }],
            jobs: vec![],
        });
        let needs = |f: &str| {
            json!({
                "first": {"result": "success", "outputs": {"f": f}},
                "c--b": {"result": "success", "outputs": {"o": "v"}}
            })
            .as_object()
            .unwrap()
            .clone()
        };
        let contexts = json!({"github": {}, "vars": {}, "inputs": {"outer": 1}})
            .as_object()
            .unwrap()
            .clone();
        for result in [
            evaluate(&j, &needs("true"), None),
            evaluate_portable(&j, &contexts, &needs("true"), false, false, 4),
        ] {
            let want = json!({"b": {"result": "success", "outputs": {"o": "v"}}});
            assert!(matches!(
                &result.entries[0].decision,
                Decision::Run(cm) if cm["inputs"] == json!({"flag": true}) && cm["needs"] == want
            ));
        }
        for result in [
            evaluate(&j, &needs("false"), None),
            evaluate_portable(&j, &contexts, &needs("false"), false, false, 4),
        ] {
            assert!(
                matches!(&result.entries[0].decision, Decision::Skip(why) if why == "if: false")
            );
        }
        j.call.as_mut().unwrap().layers[0].inputs[0].value = "${{ secrets.X }}".into();
        assert!(matches!(
            &evaluate(&j, &needs("true"), None).entries[0].decision,
            Decision::Error(why) if why == "inputs: an input of a reusable workflow call reads a secret"
        ));
        // the job that stands for a call keeps the needs it has
        j.cond = None;
        j.call = Some(Call {
            layers: vec![],
            jobs: vec![("b".into(), "c--b".into())],
        });
        assert!(matches!(
            &evaluate(&j, &needs("true"), None).entries[0].decision,
            Decision::Run(cm) if cm["needs"] == json!(needs("true")) && cm["inputs"] == json!({})
        ));
    }
    #[test]
    fn selected_variant_preserves_order_display_dedup_and_worker_context() {
        let j = job("    name: '${{ matrix.name }}'\n    runs-on: x\n    strategy:\n      matrix:\n        n: [0, 1]\n        name: [same]\n    steps: []\n");
        let all = evaluate(&j, &Map::new(), None);
        assert_eq!(all.entries.len(), 2);
        assert_eq!(all.entries[0].display, "same");
        assert_eq!(all.entries[1].display, "same #2");
        for (i, expected_entry) in all.entries.iter().enumerate() {
            let selected = evaluate(&j, &Map::new(), Some(i));
            assert_eq!(selected.entries.len(), 1);
            assert_eq!(selected.entries[0].display, expected_entry.display);
            assert!(
                matches!((&selected.entries[0].decision, &expected_entry.decision),
                (Decision::Run(cm), Decision::Run(expected)) if cm == expected
                    && cm["strategy"] == json!({"job-index": i, "job-total": 2})
                    && cm["github"]["workspace"] == "/actual-worker/root"
                    && cm["runner"]["os"] == "actual-worker-os")
            );
        }
    }
    #[test]
    fn legacy_per_combo_if_keeps_matrix_and_strategy_contexts() {
        let j = job("    if: matrix.n == 1 && strategy.job-index == 1 && strategy.job-total == 2\n    strategy:\n      matrix:\n        n: [0, 1]\n    steps: []\n");
        let all = evaluate(&j, &Map::new(), None);
        assert_eq!(all.entries.len(), 2);
        assert!(
            matches!(&all.entries[0].decision, Decision::Skip(reason) if reason == "if: false")
        );
        assert!(matches!(&all.entries[1].decision, Decision::Run(cm) if cm["matrix"]["n"] == 1));
        let selected = evaluate(&j, &Map::new(), Some(1));
        assert!(
            matches!(&selected.entries[0].decision, Decision::Run(cm) if cm["strategy"]["job-index"] == 1)
        );
    }
    #[test]
    fn direct_needs_status_and_if_errors_keep_legacy_reasons() {
        let mut j = job("    needs: seed\n    runs-on: x\n    steps: []\n");
        for (status, reason) in [
            ("failure", "needs failed"),
            ("skipped", "needs skipped"),
            ("cancelled", "needs cancelled"),
        ] {
            let needs = json!({"seed": {"result": status, "outputs": {}}, "unrelated": {"result": "failure"}}).as_object().unwrap().clone();
            let evaluated = evaluate(&j, &needs, None);
            assert!(matches!(&evaluated.entries[0].decision, Decision::Skip(why) if why == reason));
            j.cond = Some("always()".into());
            let evaluated = evaluate(&j, &needs, None);
            assert!(
                matches!(&evaluated.entries[0].decision, Decision::Run(cm) if cm["needs"].get("unrelated").is_none())
            );
            j.cond = None;
        }
        j.cond = Some("unknownFunction()".into());
        assert!(
            matches!(&evaluate(&j, &Map::new(), None).entries[0].decision, Decision::Error(why) if why.starts_with("if: "))
        );
    }
    #[test]
    fn matrix_evaluation_precedes_if_and_unsupported_constructs() {
        let mut j = job("    if: false\n    runs-on: x\n    container:\n      options: --cpus 1\n    strategy:\n      matrix: '${{ fromJSON(needs.seed.outputs.matrix) }}'\n    steps: []\n");
        let error = evaluate(&j, &Map::new(), None);
        assert!(
            matches!(&error.entries[0].decision, Decision::Error(why) if why.starts_with("matrix: "))
        );
        let needs = json!({"seed": {"result": "success", "outputs": {"matrix": "{\"n\":[0,1]}"}}})
            .as_object()
            .unwrap()
            .clone();
        j.needs = vec!["seed".into()];
        let unsupported = evaluate(&j, &needs, None);
        assert_eq!(unsupported.entries.len(), 1);
        assert!(
            matches!(&unsupported.entries[0].decision, Decision::Skip(why) if why == "container: names no image")
        );
        // with an image it is evaluated as any job
        j.container_spec = Some(crate::workflow::Container {
            image: "node:22".into(),
            ..Default::default()
        });
        assert_eq!(evaluate(&j, &needs, None).entries.len(), 2);
        j.container_spec = None;
        j.container = false;
        j.reusable = Some("other.yml".into());
        assert!(
            matches!(&evaluate(&j, &needs, None).entries[0].decision, Decision::Skip(why) if why == "reusable workflow other.yml is not supported")
        );
        j.reusable = None;
        assert_eq!(evaluate(&j, &needs, None).entries.len(), 2);
        assert!(evaluate(&j, &needs, None)
            .entries
            .iter()
            .all(|e| matches!(&e.decision, Decision::Skip(why) if why == "if: false")));
    }
    #[test]
    fn portable_conditions_limits_and_unsupported_jobs_have_exact_diagnostics() {
        let contexts = json!({"github": {}, "vars": {}, "inputs": {}})
            .as_object()
            .unwrap()
            .clone();
        let mut j = job("    runs-on: x\n    steps: []\n");
        let check = |j: &Job, reason: &str| {
            let result = evaluate_portable(j, &contexts, &Map::new(), false, false, 4);
            assert_eq!(result.entries.len(), 1);
            assert!(
                matches!(&result.entries[0].decision, Decision::Error(why) if why.contains(reason)),
                "{result:?}"
            );
        };
        j.cond = Some("unknownFunction()".into());
        check(&j, "if:");
        j.cond = None;
        // a call's `if:` is held to the same rules, and read when it keeps them
        let gated = |cond: &str| crate::workflow::Call {
            layers: vec![crate::workflow::CallLayer {
                cond: Some(cond.into()),
                ..Default::default()
            }],
            jobs: vec![],
        };
        j.call = Some(gated("unknownFunction()"));
        check(&j, "if: ");
        j.call = Some(gated("inputs.go == 'no'"));
        let result = evaluate_portable(&j, &contexts, &Map::new(), false, false, 4);
        assert!(matches!(&result.entries[0].decision, Decision::Skip(why) if why == "if: false"));
        j.call = None;
        j.max_parallel = Some(0);
        check(&j, "strategy.max-parallel: must be positive");
        j.max_parallel = None;
        j.name = Some("${{ runner.temp }}".into());
        check(&j, "name:");
        j.name = Some("${{ fromJSON('broken') }}".into());
        check(&j, "name:");
        j.name = None;
        j.reusable = Some("other.yml".into());
        let result = evaluate_portable(&j, &contexts, &Map::new(), false, false, 4);
        assert!(
            matches!(&result.entries[0].decision, Decision::Skip(why) if why == "reusable workflow is not supported")
        );
    }

    #[test]
    fn legacy_names_and_missing_or_unrecognized_need_results_preserve_behavior() {
        let mut j = job("    needs: seed\n    name: '${{ fromJSON(\"broken\") }}'\n    strategy:\n      matrix:\n        n: [0, 1]\n    steps: []\n");
        let result = evaluate(&j, &Map::new(), None);
        assert_eq!(result.entries[0].display, j.name.as_ref().unwrap().as_str());
        assert!(matches!(result.entries[0].decision, Decision::Run(_)));
        j.name = Some("literal".into());
        assert_eq!(
            evaluate(&j, &Map::new(), None).entries[0].display,
            "literal (0)"
        );
        j.matrix = None;
        assert_eq!(
            evaluate(&j, &Map::new(), None).entries[0].display,
            "literal"
        );
        for result in [json!({}), json!({"result": "unknown"})] {
            let needs: Map<String, Value> = [("seed".into(), result)].into_iter().collect();
            let evaluated = evaluate(&j, &needs, None);
            if needs["seed"].get("result").is_none() {
                assert!(matches!(evaluated.entries[0].decision, Decision::Run(_)));
            } else {
                assert!(
                    matches!(&evaluated.entries[0].decision, Decision::Skip(reason) if reason == "if: false")
                );
            }
        }
    }

    #[test]
    fn survivor_names_nested_portable_facts_and_explicit_false_status() {
        let j = job("    steps: []\n");
        assert_eq!(evaluate(&j, &Map::new(), None).entries[0].display, "test");
        let j = job("    strategy:\n      matrix:\n        n: [0, 1]\n    steps: []\n");
        assert_eq!(
            evaluate(&j, &Map::new(), None)
                .entries
                .iter()
                .map(|e| e.display.as_str())
                .collect::<Vec<_>>(),
            vec!["test (0)", "test (1)"]
        );
        let j = job("    needs: seed\n    if: failure() && false\n    steps: []\n");
        let needs = json!({"seed": {"result": "failure", "outputs": {}}})
            .as_object()
            .unwrap()
            .clone();
        assert!(
            matches!(&evaluate(&j, &needs, None).entries[0].decision, Decision::Skip(reason) if reason == "if: false")
        );
        let j = job("    name: '${{ fromJSON(\"invalid\") }}'\n    steps: []\n");
        let evaluated = evaluate_atomic(&j, json!({}), &Map::new(), false, false).unwrap();
        assert_eq!(evaluated.entries[0].display, j.name.as_deref().unwrap());
        assert!(matches!(evaluated.entries[0].decision, Decision::Run(_)));
        let j =
            job("    strategy:\n      matrix:\n        n: ['${{ runner.temp }}']\n    steps: []\n");
        let contexts = json!({"github": {}, "vars": {}, "inputs": {}})
            .as_object()
            .unwrap()
            .clone();
        let evaluated = evaluate_portable(&j, &contexts, &Map::new(), false, false, 4);
        assert!(matches!(&evaluated.entries[0].decision, Decision::Error(_)));
    }

    #[test]
    fn survivor_aggregate_exact_boundary_and_cumulative_display_charges() {
        assert_eq!(PORTABLE_EVALUATION_BYTES, 8_388_608);
        let contexts = json!({"github": {}, "vars": {}, "inputs": {}})
            .as_object()
            .unwrap()
            .clone();
        let mut j = job("    needs: seed\n    steps: []\n");
        j.name = Some(format!("${{{{ {}'x' }}}}", " ".repeat(400_000)));
        let mut needs = json!({"seed": {"result": "success", "outputs": {"padding": ""}}})
            .as_object()
            .unwrap()
            .clone();
        let initial = evaluate_portable(&j, &contexts, &needs, false, false, 1);
        assert_eq!(initial.entries.len(), 1);
        assert!(matches!(initial.entries[0].decision, Decision::Run(_)));
        // The portable context contract is explicit, so calibration does not
        // need an unreachable extraction branch in the test fixture.
        let cm = json!({"github": {}, "runner": {}, "needs": needs,
            "inputs": {}, "vars": {}, "env": {}, "matrix": {}, "strategy": {}})
        .as_object()
        .unwrap()
        .clone();
        let mut running = cm.clone();
        running.insert("strategy".into(), json!({"job-index": 0, "job-total": 1}));
        assert!(
            matches!(&initial.entries[0].decision, Decision::Run(actual) if actual == &running)
        );
        let base = serde_json::to_vec(&(&cm, &Map::<String, Value>::new(), &j.name))
            .unwrap()
            .len();
        assert!(base < 8_388_608);
        let padding = 8_388_608 - base;
        assert!(padding < 8_388_608);
        needs.get_mut("seed").unwrap()["outputs"]["padding"] = json!("p".repeat(padding));
        let exact = evaluate_portable(&j, &contexts, &needs, false, false, 1);
        assert!(
            matches!(exact.entries[0].decision, Decision::Run(_)),
            "{exact:?}"
        );
        needs.get_mut("seed").unwrap()["outputs"]["padding"] = json!("p".repeat(padding + 1));
        assert!(evaluate_portable(&j, &contexts, &needs, false, false, 1).budget_exceeded);

        let mut j = job("    needs: seed\n    name: '${{ vars.display }}'\n    strategy:\n      matrix:\n        n: [0, 1, 2, 3, 4]\n    steps: []\n");
        let contexts =
            json!({"github": {}, "vars": {"display": "d".repeat(600 * 1024)}, "inputs": {}})
                .as_object()
                .unwrap()
                .clone();
        let needs =
            json!({"seed": {"result": "success", "outputs": {"padding": "p".repeat(500 * 1024)}}})
                .as_object()
                .unwrap()
                .clone();
        assert!(evaluate_portable(&j, &contexts, &needs, false, false, 5).budget_exceeded);
        j.matrix = Some(serde_norway::from_str("n: [0, 1, 2, 3]").unwrap());
        let four = evaluate_portable(&j, &contexts, &needs, false, false, 5);
        assert_eq!(four.entries.len(), 4);
        assert!(!four.budget_exceeded);
        assert!(four
            .entries
            .iter()
            .all(|entry| matches!(entry.decision, Decision::Run(_))));
    }

    #[test]
    fn literal_strings_preserve_bytes_and_raw_value_bounds() {
        let contexts = Map::new();
        let ctx = Ctx::new(&contexts, Status::Success).with_output_limit(64);
        let value = json!({"plain": ["literal runner.temp", "é\n\"\\"]});
        assert_eq!(eval_strings(&value, &ctx).unwrap(), value);
        assert!(eval_strings(&json!("x".repeat(65)), &ctx).is_err());
    }

    #[test]
    fn portable_and_atomic_name_and_context_budgets_refuse_amplification() {
        // Assert the protocol before allocating fixed, bounded fixtures. Never
        // derive allocation lengths (including subtraction) from mutable limits.
        assert_eq!(PORTABLE_OUTPUT_BYTES, 1_048_576);
        assert_eq!(PORTABLE_EVALUATION_BYTES, 8_388_608);
        let contexts = json!({"github": {}, "vars": {}, "inputs": {}})
            .as_object()
            .unwrap()
            .clone();
        let mut j = job("    runs-on: x\n    steps: []\n");
        j.name = Some("x".repeat(1_048_576));
        let result = evaluate_portable(&j, &contexts, &Map::new(), false, false, 4);
        assert!(result.budget_exceeded);
        assert!(
            matches!(&result.entries[0].decision, Decision::Error(reason) if reason == "name: byte budget exceeded")
        );
        j.name = Some("${{ format('{0}{0}', github.large) }}".into());
        let github = json!({"large": "x".repeat(524_289)});
        assert!(evaluate_atomic(&j, github, &Map::new(), false, false).is_err());
        j.name = Some("n".repeat(1_048_572));
        j.matrix = Some(serde_norway::from_str("n: [0]").unwrap());
        let result = evaluate_portable(&j, &contexts, &Map::new(), false, false, 4);
        assert!(result.budget_exceeded);
        assert!(
            matches!(&result.entries[0].decision, Decision::Error(reason) if reason == "name: byte budget exceeded")
        );
        j.name = None;
        j.matrix = None;
        let large = json!({"github": {"large": "x".repeat(8_388_608)}})
            .as_object()
            .unwrap()
            .clone();
        assert!(evaluate_portable(&j, &large, &Map::new(), false, false, 4).budget_exceeded);
    }

    #[test]
    fn portable_expanded_display_is_charged_against_aggregate_byte_budget() {
        let j = job("    name: '${{ vars.display }}'\n    steps: []\n");
        let contexts = json!({"github": {"padding": "p".repeat(7 * 1024 * 1024)}, "vars": {"display": "d".repeat(768 * 1024)}}).as_object().unwrap().clone();
        let result = evaluate_portable(&j, &contexts, &Map::new(), false, false, 1);
        assert!(result.budget_exceeded);
        assert!(
            matches!(&result.entries[0].decision, Decision::Error(reason) if reason == "evaluation byte budget exceeded")
        );
    }

    #[test]
    fn ancestor_failure_and_run_cancellation_are_explicit_facts() {
        let mut j = job("    runs-on: x\n    if: failure()\n    steps: []\n");
        let result = evaluate_job(
            &j,
            json!({}),
            json!({}),
            &Map::new(),
            true,
            false,
            None,
            None,
            None,
        );
        assert!(matches!(result.entries[0].decision, Decision::Run(_)));
        j.cond = Some("cancelled()".into());
        let result = evaluate_job(
            &j,
            json!({}),
            json!({}),
            &Map::new(),
            false,
            true,
            None,
            None,
            None,
        );
        assert!(matches!(result.entries[0].decision, Decision::Run(_)));
    }
}

#[cfg(test)]
mod runtime_tests;
