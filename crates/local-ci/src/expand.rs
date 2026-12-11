//! Local composite actions (`uses: ./.github/actions/x`) and local reusable
//! workflows (`jobs.<id>.uses: ./.github/workflows/w.yml`), expanded into
//! plain steps and jobs when a workflow is read, before anything is planned.
//! Every reader of a workflow file goes through [`parse`], so the planner and
//! the worker that checks the frozen plan against the source see the same
//! jobs. Pure: the files come from `read`.
//!
//! - A composite action's steps take the place of the `uses:` step. Each
//!   carries the [`Frame`]s it is in: the `if:`, `env:` and inputs of the
//!   `uses:` step and the action's outputs, which the executor evaluates in
//!   the action's own scope (`inputs`, `steps`). A local action that is not a
//!   composite one stays a `uses:` step (and is not run).
//! - A call of a reusable workflow becomes the called jobs, named
//!   `<caller>--<job>`, which need what the caller needs and get the call's
//!   `with:` and `secrets:` ([`Call`]), and a job with the caller's id that
//!   needs them all, has no steps, and gives the workflow's outputs from its
//!   `jobs` context, so `needs.<caller>.outputs` works downstream.
//! - What cannot be read (a path that leaves the repository, a missing file,
//!   a cycle, a nesting deeper than GitHub's limits) makes the job
//!   [`Job::invalid`]: it ends in an error that says why.

use crate::repo_path;
use crate::workflow::{
    self, bool_of, get, pairs, parse_step, scalar, str_of, Call, CallInput, CallLayer, Frame, Job,
    Step, Workflow,
};
use anyhow::{Context as _, Result};
use serde_norway::Value as Y;

/// Reusable workflows called from reusable workflows, as on GitHub.
pub const MAX_CALL_DEPTH: usize = 4;
/// Composite actions used from composite actions.
pub const MAX_ACTION_DEPTH: usize = 10;
/// Steps of one job once its composite actions are expanded.
pub const MAX_STEPS: usize = 1000;
/// Jobs of one workflow once its calls are expanded (GitHub's limit per run).
pub const MAX_JOBS: usize = 256;

/// What a file of the repository holds, by its path relative to the root;
/// `None` when there is no such regular file.
pub type Read<'a> = dyn FnMut(&str) -> Option<String> + 'a;

/// A workflow file, read as [`workflow::parse`] reads it, with its local
/// composite actions and local reusable workflows expanded.
pub fn parse(file: &str, text: &str, read: &mut Read) -> Result<Workflow> {
    let mut w = workflow::parse(file, text)?;
    let doc: Y = serde_norway::from_str(text)?;
    let mut stack = vec![repo_path::normalize(file).unwrap_or_else(|| file.to_string())];
    w.jobs = calls(std::mem::take(&mut w.jobs), &doc, read, &mut stack);
    if w.jobs.len() > MAX_JOBS {
        let why = format!(
            "the workflow has {} jobs once its reusable workflows are expanded (at most {MAX_JOBS})",
            w.jobs.len()
        );
        for j in &mut w.jobs {
            j.invalid.get_or_insert_with(|| why.clone());
        }
    }
    for j in &mut w.jobs {
        if j.invalid.is_some() {
            continue;
        }
        let mut budget = MAX_STEPS;
        match steps(&j.steps, &[], "", read, &mut budget, 0) {
            Ok(s) => j.steps = s,
            Err(why) => j.invalid = Some(why),
        }
    }
    Ok(w)
}

fn raw_job<'a>(doc: &'a Y, id: &str) -> Option<&'a Y> {
    get(doc, "jobs").and_then(|j| get(j, id))
}

/// The jobs of a workflow with its local calls expanded.
fn calls(jobs: Vec<Job>, doc: &Y, read: &mut Read, stack: &mut Vec<String>) -> Vec<Job> {
    let mut out = Vec::new();
    for j in jobs {
        let Some(uses) = j.reusable.clone().filter(|u| u.starts_with("./")) else {
            out.push(j);
            continue;
        };
        let raw = raw_job(doc, &j.id).cloned().unwrap_or(Y::Null);
        match call(&j, &raw, &uses, read, stack) {
            Ok(jobs) => out.extend(jobs),
            Err(why) => {
                let mut j = j;
                j.invalid = Some(why);
                out.push(j);
            }
        }
    }
    out
}

/// Whether `on:` holds `workflow_call`.
fn callable(doc: &Y) -> Option<&Y> {
    let on = get(doc, "on").or_else(|| doc.as_mapping()?.get(Y::Bool(true)))?;
    match on {
        Y::String(s) if s == "workflow_call" => Some(&Y::Null),
        Y::Sequence(s) => s
            .iter()
            .any(|e| matches!(e, Y::String(s) if s == "workflow_call"))
            .then_some(&Y::Null),
        m @ Y::Mapping(_) => get(m, "workflow_call").or_else(|| {
            m.as_mapping()?
                .contains_key(Y::String("workflow_call".into()))
                .then_some(&Y::Null)
        }),
        _ => None,
    }
}

fn mapping(v: Option<&Y>) -> Vec<(String, &Y)> {
    v.and_then(Y::as_mapping)
        .map(|m| {
            m.iter()
                .filter_map(|(k, v)| Some((scalar(k)?, v)))
                .collect()
        })
        .unwrap_or_default()
}

fn call(
    caller: &Job,
    raw: &Y,
    uses: &str,
    read: &mut Read,
    stack: &mut Vec<String>,
) -> Result<Vec<Job>, String> {
    let what = format!("reusable workflow {uses}");
    let path = repo_path::normalize(uses)
        .ok_or_else(|| format!("{what}: the path leaves the repository"))?;
    if !(path.ends_with(".yml") || path.ends_with(".yaml")) {
        return Err(format!("{what}: not a .yml or .yaml file"));
    }
    if stack.contains(&path) {
        return Err(format!(
            "{what}: calls itself ({} -> {path})",
            stack.join(" -> ")
        ));
    }
    if stack.len() > MAX_CALL_DEPTH {
        return Err(format!(
            "{what}: reusable workflows nested more than {MAX_CALL_DEPTH} deep"
        ));
    }
    if caller.matrix.is_some() {
        return Err(format!(
            "{what}: a matrix of reusable workflow calls is not supported"
        ));
    }
    let text = read(&path).ok_or_else(|| format!("{what}: no such file"))?;
    let callee = workflow::parse(&path, &text).map_err(|e| format!("{what}: {e:#}"))?;
    let doc: Y = serde_norway::from_str(&text).map_err(|e| format!("{what}: {e}"))?;
    let spec = callable(&doc).ok_or_else(|| format!("{what}: its `on:` has no workflow_call"))?;

    // the call's inputs: what the caller gives, else the default
    let with = pairs(get(raw, "with"));
    let declared = mapping(get(spec, "inputs"));
    if let Some((k, _)) = with
        .iter()
        .find(|(k, _)| !declared.iter().any(|(d, _)| d == k))
    {
        return Err(format!("{what}: input `{k}` is not defined there"));
    }
    let mut inputs = Vec::new();
    for (name, def) in &declared {
        let value = with
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
            .or_else(|| str_of(def, "default"));
        match value {
            Some(value) => inputs.push(CallInput {
                name: name.clone(),
                value,
                kind: str_of(def, "type").unwrap_or_else(|| "string".into()),
            }),
            None if bool_of(def, "required") => {
                return Err(format!("{what}: input `{name}` is required"))
            }
            None => {}
        }
    }
    let secrets = match get(raw, "secrets") {
        Some(Y::String(s)) if s == "inherit" => None,
        other => Some(pairs(other)),
    };
    let layer = CallLayer {
        inputs,
        secrets,
        needs: vec![],
        cond: caller.cond.clone(),
        after: caller.needs.clone(),
    };

    stack.push(path);
    let inner = calls(callee.jobs.clone(), &doc, read, stack);
    stack.pop();

    let prefix = |id: &str| format!("{}--{id}", caller.id);
    let caller_name = caller.name.clone().unwrap_or_else(|| caller.id.clone());
    let mut out = Vec::new();
    for ij in &inner {
        let mut nj = ij.clone();
        nj.id = prefix(&ij.id);
        nj.name = Some(format!(
            "{caller_name} / {}",
            ij.name.clone().unwrap_or_else(|| ij.id.clone())
        ));
        // Every called job waits for the caller's needs: the caller's
        // `if:` (in the call's layer) and its `with:` read them. The job's
        // own `if:` is its own: its status functions read the jobs it needs
        // in the called workflow (the last layer's needs).
        nj.needs = caller.needs.clone();
        nj.needs.extend(ij.needs.iter().map(|n| prefix(n)));
        nj.env = callee.env.iter().chain(ij.env.iter()).cloned().collect();
        nj.working_directory = ij
            .working_directory
            .clone()
            .or_else(|| callee.working_directory.clone());
        nj.shell = ij.shell.clone().or_else(|| callee.shell.clone());
        let mut call = ij.call.clone().unwrap_or_default();
        for l in &mut call.layers {
            l.needs = l
                .needs
                .iter()
                .map(|(k, v)| (k.clone(), prefix(v)))
                .collect();
            l.after = l.after.iter().map(|n| prefix(n)).collect();
        }
        let mut own = layer.clone();
        own.needs = ij.needs.iter().map(|n| (n.clone(), prefix(n))).collect();
        call.layers.insert(0, own);
        call.jobs = call
            .jobs
            .iter()
            .map(|(k, v)| (k.clone(), prefix(v)))
            .collect();
        nj.call = Some(call);
        out.push(nj);
    }
    // the job that stands for the call
    let outputs = mapping(get(spec, "outputs"))
        .into_iter()
        .map(|(k, v)| (k, str_of(v, "value").unwrap_or_default()))
        .collect();
    out.push(Job {
        id: caller.id.clone(),
        name: Some(caller_name),
        needs: inner.iter().map(|j| prefix(&j.id)).collect(),
        cond: Some("${{ always() }}".into()),
        env: vec![],
        working_directory: None,
        shell: None,
        services: vec![],
        container: false,
        reusable: None,
        runs_on: None,
        matrix: None,
        fail_fast: true,
        max_parallel: None,
        steps: vec![],
        timeout_minutes: None,
        continue_on_error: false,
        outputs,
        job_exprs: vec![],
        container_spec: None,
        concurrency: None,
        invalid: None,
        call: Some(Call {
            layers: vec![],
            jobs: inner
                .iter()
                .map(|j| (j.id.clone(), prefix(&j.id)))
                .collect(),
        }),
    });
    Ok(out)
}

/// `list` with its local composite actions expanded, each step in `frames`.
fn steps(
    list: &[Step],
    frames: &[Frame],
    prefix: &str,
    read: &mut Read,
    budget: &mut usize,
    depth: usize,
) -> Result<Vec<Step>, String> {
    let mut out = Vec::new();
    for (n, s) in list.iter().enumerate() {
        let id = if prefix.is_empty() {
            n.to_string()
        } else {
            format!("{prefix}.{n}")
        };
        let Some(uses) = s.uses.as_deref().filter(|u| u.starts_with("./")) else {
            if *budget == 0 {
                return Err(format!(
                    "more than {MAX_STEPS} steps once local actions are expanded"
                ));
            }
            *budget -= 1;
            let mut s = s.clone();
            s.frames = frames.to_vec();
            out.push(s);
            continue;
        };
        let what = format!("action {uses}");
        let dir = repo_path::normalize(uses)
            .ok_or_else(|| format!("{what}: the path leaves the repository"))?;
        // not in the source (made by an earlier step, or in a checkout of
        // another repository): a `uses:` step like any other, as before
        let Some(text) =
            read(&format!("{dir}/action.yml")).or_else(|| read(&format!("{dir}/action.yaml")))
        else {
            let mut s = s.clone();
            s.frames = frames.to_vec();
            out.push(s);
            continue;
        };
        let doc: Y = serde_norway::from_str(&text).map_err(|e| format!("{what}: {e}"))?;
        let runs = get(&doc, "runs");
        if runs.and_then(|r| str_of(r, "using")).as_deref() != Some("composite") {
            // a JavaScript or Docker action: a `uses:` step like any other
            let mut s = s.clone();
            s.frames = frames.to_vec();
            out.push(s);
            continue;
        }
        if depth >= MAX_ACTION_DEPTH {
            return Err(format!(
                "{what}: composite actions nested more than {MAX_ACTION_DEPTH} deep"
            ));
        }
        let mut inputs: Vec<(String, String)> = Vec::new();
        for (name, def) in mapping(get(&doc, "inputs")) {
            let given = s
                .with
                .iter()
                .find(|(k, _)| k == &name)
                .map(|(_, v)| v.clone());
            if let Some(v) = given.or_else(|| str_of(def, "default")) {
                inputs.push((name, v));
            }
        }
        for (k, v) in &s.with {
            if !inputs.iter().any(|(n, _)| n == k) {
                inputs.push((k.clone(), v.clone()));
            }
        }
        let frame = Frame {
            id: id.clone(),
            step_id: s.id.clone(),
            action: dir,
            cond: s.cond.clone(),
            env: s.env.clone(),
            inputs,
            outputs: mapping(get(&doc, "outputs"))
                .into_iter()
                .map(|(k, v)| (k, str_of(v, "value").unwrap_or_default()))
                .collect(),
            continue_on_error: s.continue_on_error,
        };
        let inner: Vec<Step> = match runs.and_then(|r| get(r, "steps")) {
            Some(Y::Sequence(seq)) => seq
                .iter()
                .map(|y| {
                    let mut st = parse_step(y);
                    // a composite action's `run:` steps start in the
                    // workspace, with their own shell, whatever the job's
                    // defaults say
                    if st.run.is_some() {
                        st.working_directory.get_or_insert_with(|| ".".into());
                        st.shell.get_or_insert_with(|| "bash".into());
                    }
                    st
                })
                .collect(),
            _ => vec![],
        };
        let mut fr = frames.to_vec();
        fr.push(frame);
        out.extend(steps(&inner, &fr, &id, read, budget, depth + 1)?);
    }
    Ok(out)
}

/// An input's value as its declared type gives it: `boolean` → a boolean,
/// `number` → a number (when it reads as one); text otherwise.
pub fn typed(value: &str, kind: &str) -> serde_json::Value {
    use serde_json::Value;
    match kind {
        "boolean" => Value::Bool(value.trim().eq_ignore_ascii_case("true")),
        "number" => value
            .trim()
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(|n| match n.as_f64() {
                Some(f) if f.fract() == 0.0 && f.abs() < 1e15 => Value::from(f as i64),
                _ => Value::Number(n),
            })
            .unwrap_or_else(|| Value::String(value.to_string())),
        _ => Value::String(value.to_string()),
    }
}

/// Reads the `if:` of a call (its layer) in the caller's scope: why the job
/// is not run, or `None` to go on.
pub(crate) type Gate<'a> =
    dyn Fn(&CallLayer, &serde_json::Map<String, serde_json::Value>) -> Result<Option<String>> + 'a;

/// The `inputs` and `needs` contexts of a job of a called workflow: the
/// inputs of each call it is in, from the outermost, each read in the scope
/// of the one before (the first with the job's own `contexts`), and its
/// needs under their names in the called workflow (`None`: as they are, for
/// a job outside any call and for the job that stands for one). An input may
/// not read a secret: `with:` has no `secrets` context.
///
/// Before the inputs of a call, `gate` reads the caller's `if:` in the
/// caller's scope: `Ok(Some(why))` stops there, and that is the third value
/// (the job is not run).
pub(crate) fn call_scope(
    call: &Call,
    contexts: &serde_json::Map<String, serde_json::Value>,
    gate: &Gate,
) -> Result<(serde_json::Value, Option<serde_json::Value>, Option<String>)> {
    use crate::expr::{self, Ctx, Status};
    let mut inputs = contexts
        .get("inputs")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    let all_needs = contexts.get("needs").and_then(|n| n.as_object());
    let named = |aliases: &[(String, String)]| {
        let mut m = serde_json::Map::new();
        for (alias, real) in aliases {
            if let Some(v) = all_needs.and_then(|n| n.get(real)) {
                m.insert(alias.clone(), v.clone());
            }
        }
        serde_json::Value::Object(m)
    };
    let mut scope = contexts.clone();
    for (k, layer) in call.layers.iter().enumerate() {
        scope.insert("inputs".into(), inputs);
        if k > 0 {
            scope.insert("needs".into(), named(&call.layers[k - 1].needs));
        }
        if let Some(why) = gate(layer, &scope).context("if")? {
            return Ok((serde_json::json!({}), None, Some(why)));
        }
        let ctx = Ctx::new(&scope, Status::Success);
        let read = || -> Result<serde_json::Value> {
            let mut next = serde_json::Map::new();
            for i in &layer.inputs {
                let v = expr::interpolate(&i.value, &ctx)?;
                next.insert(i.name.clone(), typed(&v, &i.kind));
            }
            anyhow::ensure!(
                !ctx.used_secrets.get(),
                "an input of a reusable workflow call reads a secret"
            );
            Ok(serde_json::Value::Object(next))
        };
        inputs = read().context("inputs")?;
    }
    let needs = match call.layers.last() {
        Some(last) if call.jobs.is_empty() => Some(named(&last.needs)),
        _ => None,
    };
    Ok((inputs, needs, None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    /// The inputs and needs of `call`, with no `if:` in the way.
    fn scope(
        call: &Call,
        contexts: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<(serde_json::Value, Option<serde_json::Value>)> {
        let (inputs, needs, stopped) = call_scope(call, contexts, &|_, _| Ok(None))?;
        assert_eq!(stopped, None);
        Ok((inputs, needs))
    }

    /// Each call's `if:` is read before its inputs, in the scope of the
    /// call before it (the first in the job's own); one that stops the
    /// job stops it there, and an error is the `if:`'s.
    #[test]
    fn the_gate_of_each_call_is_read_in_the_callers_scope() {
        let layer = |cond: &str, input: &str| CallLayer {
            inputs: vec![input_of("v", input)],
            cond: Some(cond.into()),
            ..Default::default()
        };
        let call = Call {
            layers: vec![layer("outer", "${{ inputs.top }}"), layer("inner", "x")],
            jobs: vec![],
        };
        let ctx = serde_json::json!({"inputs": {"top": "t"}});
        let seen = std::cell::RefCell::new(Vec::new());
        let gate = |l: &CallLayer, scope: &serde_json::Map<String, serde_json::Value>| {
            seen.borrow_mut()
                .push((l.cond.clone().unwrap(), scope["inputs"].clone()));
            Ok((l.cond.as_deref() == Some("inner")).then(|| "if: false".to_string()))
        };
        let got = call_scope(&call, ctx.as_object().unwrap(), &gate).unwrap();
        assert_eq!(got, (serde_json::json!({}), None, Some("if: false".into())));
        assert_eq!(
            seen.into_inner(),
            vec![
                ("outer".to_string(), serde_json::json!({"top": "t"})),
                ("inner".to_string(), serde_json::json!({"v": "t"})),
            ]
        );
        let e = call_scope(&call, ctx.as_object().unwrap(), &|_, _| {
            anyhow::bail!("bad")
        })
        .unwrap_err();
        assert_eq!(format!("{e:#}"), "if: bad");
    }

    fn input_of(name: &str, value: &str) -> CallInput {
        CallInput {
            name: name.into(),
            value: value.into(),
            kind: "string".into(),
        }
    }

    #[test]
    fn inputs_are_typed_and_layered() {
        use serde_json::json;
        assert_eq!(typed("true", "boolean"), json!(true));
        assert_eq!(typed("no", "boolean"), json!(false));
        assert_eq!(typed("3", "number"), json!(3));
        assert_eq!(typed("1.5", "number"), json!(1.5));
        assert_eq!(typed("x", "number"), json!("x"));
        assert_eq!(typed("1e20", "number"), json!(1e20));
        assert_eq!(typed("7", "string"), json!("7"));
        let input = |name: &str, value: &str, kind: &str| CallInput {
            name: name.into(),
            value: value.into(),
            kind: kind.into(),
        };
        let call = Call {
            layers: vec![
                CallLayer {
                    inputs: vec![
                        input("a", "${{ needs.n.outputs.v }}", "string"),
                        input("on", "true", "boolean"),
                    ],
                    secrets: None,
                    needs: vec![("m".into(), "c--m".into())],
                    ..Default::default()
                },
                CallLayer {
                    inputs: vec![input(
                        "b",
                        "${{ inputs.a }}-${{ inputs.on }}-${{ needs.m.outputs.w }}",
                        "string",
                    )],
                    secrets: None,
                    needs: vec![
                        ("x".into(), "c--d--x".into()),
                        ("gone".into(), "nope".into()),
                    ],
                    ..Default::default()
                },
            ],
            jobs: vec![],
        };
        let ctx = json!({
            "needs": {
                "n": {"outputs": {"v": "x"}},
                "c--m": {"outputs": {"w": "mid"}},
                "c--d--x": {"result": "success"}
            },
            "inputs": {"top": 1}
        });
        let (inputs, needs) = scope(&call, ctx.as_object().unwrap()).unwrap();
        assert_eq!(inputs, json!({"b": "x-true-mid"}));
        assert_eq!(needs, Some(json!({"x": {"result": "success"}})));
        // the job that stands for a call keeps its needs as they are
        let stands = Call {
            jobs: vec![("x".into(), "c--d--x".into())],
            ..call.clone()
        };
        assert_eq!(scope(&stands, ctx.as_object().unwrap()).unwrap().1, None);
        // no layers: the job's own inputs and needs
        let got = scope(&Call::default(), ctx.as_object().unwrap()).unwrap();
        assert_eq!(got, (json!({"top": 1}), None));
        assert_eq!(
            scope(&Call::default(), &serde_json::Map::new()).unwrap(),
            (json!({}), None)
        );
        let one = |value: &str| Call {
            layers: vec![CallLayer {
                inputs: vec![input("t", value, "string")],
                secrets: None,
                needs: vec![],
                ..Default::default()
            }],
            jobs: vec![],
        };
        let e = scope(&one("${{ secrets.T }}"), ctx.as_object().unwrap()).unwrap_err();
        assert_eq!(
            format!("{e:#}"),
            "inputs: an input of a reusable workflow call reads a secret"
        );
        assert!(scope(&one("${{ (( }}"), ctx.as_object().unwrap()).is_err());
        // without a needs context nothing is named
        assert_eq!(
            scope(&one("v"), &serde_json::Map::new()).unwrap(),
            (json!({"t": "v"}), Some(json!({})))
        );
    }

    fn expand(main: &str, files: &[(&str, &str)]) -> Workflow {
        let files: HashMap<String, String> = files
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let mut read = |p: &str| files.get(p).cloned();
        parse(".github/workflows/ci.yml", main, &mut read).unwrap()
    }

    const ACTION: &str = r#"
name: greet
inputs:
  who:
    default: world
  loud:
    default: "false"
outputs:
  said:
    value: ${{ steps.say.outputs.text }}
runs:
  using: composite
  steps:
    - id: say
      run: echo "text=hi ${{ inputs.who }}" >> "$GITHUB_OUTPUT"
    - uses: ./.github/actions/inner
      with:
        x: ${{ inputs.who }}
    - uses: actions/setup-node@v4
"#;
    const INNER: &str = r#"
runs:
  using: composite
  steps:
    - run: echo inner
      shell: sh
      working-directory: sub
"#;

    #[test]
    fn composite_steps_take_the_place_of_the_uses_step() {
        let w = expand(
            r#"
on: push
jobs:
  a:
    runs-on: x
    steps:
      - run: echo before
      - id: g
        if: github.ref == 'x'
        uses: ./.github/actions/greet
        env:
          E: 1
        with:
          who: you
          extra: e
        continue-on-error: true
      - run: echo after
"#,
            &[
                (".github/actions/greet/action.yml", ACTION),
                (".github/actions/inner/action.yaml", INNER),
            ],
        );
        let s = &w.jobs[0].steps;
        assert_eq!(s.len(), 5);
        assert!(s[0].frames.is_empty() && s[4].frames.is_empty());
        let f = &s[1].frames[0];
        assert_eq!(f.id, "1");
        assert_eq!(f.step_id.as_deref(), Some("g"));
        assert_eq!(f.action, ".github/actions/greet");
        assert_eq!(f.cond.as_deref(), Some("github.ref == 'x'"));
        assert_eq!(f.env, vec![("E".into(), "1".into())]);
        assert_eq!(
            f.inputs,
            vec![
                ("who".into(), "you".into()),
                ("loud".into(), "false".into()),
                ("extra".into(), "e".into())
            ]
        );
        assert_eq!(
            f.outputs,
            vec![("said".into(), "${{ steps.say.outputs.text }}".into())]
        );
        assert!(f.continue_on_error);
        assert_eq!(s[1].id.as_deref(), Some("say"));
        assert_eq!(s[1].shell.as_deref(), Some("bash"));
        assert_eq!(s[1].working_directory.as_deref(), Some("."));
        // nested: two frames, the inner one's own
        assert_eq!(s[2].frames.len(), 2);
        assert_eq!(s[2].frames[1].id, "1.1");
        assert_eq!(
            s[2].frames[1].inputs,
            vec![("x".into(), "${{ inputs.who }}".into())]
        );
        assert_eq!(s[2].shell.as_deref(), Some("sh"));
        assert_eq!(s[2].working_directory.as_deref(), Some("sub"));
        // a remote action inside stays a uses: step, in the frame
        assert_eq!(s[3].uses.as_deref(), Some("actions/setup-node@v4"));
        assert_eq!(s[3].frames.len(), 1);
        assert_eq!(s[3].shell, None);
        assert!(w.jobs[0].invalid.is_none());
    }

    #[test]
    fn local_actions_that_cannot_be_read() {
        for (uses, files, want) in [
            ("./../outside", vec![], "the path leaves the repository"),
            ("./bad", vec![("bad/action.yml", ": [")], "action ./bad: "),
        ] {
            let w = expand(
                &format!("on: push\njobs:\n  a:\n    steps:\n      - uses: {uses}\n"),
                &files,
            );
            let why = w.jobs[0].invalid.clone().unwrap();
            assert!(why.contains(want), "{why}");
        }
        // one that is not in the source stays a uses: step
        let w = expand(
            "on: push\njobs:\n  a:\n    steps:\n      - uses: ./missing\n",
            &[],
        );
        assert_eq!(w.jobs[0].steps[0].uses.as_deref(), Some("./missing"));
        assert!(w.jobs[0].invalid.is_none());
        // a JavaScript action stays as it is
        let w = expand(
            "on: push\njobs:\n  a:\n    steps:\n      - uses: ./js\n",
            &[("js/action.yml", "runs:\n  using: node20\n  main: x.js\n")],
        );
        assert_eq!(w.jobs[0].steps[0].uses.as_deref(), Some("./js"));
        assert!(w.jobs[0].invalid.is_none());
        // an empty composite leaves nothing
        let w = expand(
            "on: push\njobs:\n  a:\n    steps:\n      - uses: ./e\n",
            &[("e/action.yml", "runs:\n  using: composite\n")],
        );
        assert!(w.jobs[0].steps.is_empty());
    }

    #[test]
    fn a_composite_action_that_uses_itself_is_stopped() {
        let w = expand(
            "on: push\njobs:\n  a:\n    steps:\n      - uses: ./loop\n",
            &[(
                "loop/action.yml",
                "runs:\n  using: composite\n  steps:\n    - uses: ./loop\n",
            )],
        );
        let why = w.jobs[0].invalid.clone().unwrap();
        assert!(why.contains("nested more than 10 deep"), "{why}");
    }

    #[test]
    fn too_many_steps() {
        let many: String = (0..600).map(|_| "    - run: x\n").collect();
        let action = format!("runs:\n  using: composite\n  steps:\n{many}");
        let w = expand(
            "on: push\njobs:\n  a:\n    steps:\n      - uses: ./m\n      - uses: ./m\n",
            &[("m/action.yml", &action)],
        );
        let why = w.jobs[0].invalid.clone().unwrap();
        assert!(why.contains("more than 1000 steps"), "{why}");
        let w = expand(
            "on: push\njobs:\n  a:\n    steps:\n      - uses: ./m\n",
            &[("m/action.yml", &action)],
        );
        assert_eq!(w.jobs[0].steps.len(), 600);
    }

    const CALLED: &str = r#"
name: called
on:
  workflow_call:
    inputs:
      target:
        type: string
        required: true
      flag:
        type: boolean
        default: true
    outputs:
      result:
        value: ${{ jobs.build.outputs.r }}
    secrets:
      token:
        required: false
env:
  CALLED_ENV: 1
defaults:
  run:
    working-directory: sub
jobs:
  build:
    runs-on: ubuntu-latest
    outputs:
      r: ${{ steps.s.outputs.r }}
    steps:
      - id: s
        run: echo "r=${{ inputs.target }}" >> "$GITHUB_OUTPUT"
  test:
    needs: build
    if: inputs.flag
    runs-on: ubuntu-latest
    steps:
      - uses: ./.github/actions/greet
"#;

    #[test]
    fn a_call_becomes_the_called_jobs_and_one_that_stands_for_it() {
        let w = expand(
            r#"
on: push
jobs:
  first:
    runs-on: x
    steps: [{run: echo}]
  call:
    name: Call it
    needs: first
    if: github.event_name == 'push'
    uses: ./.github/workflows/called.yml
    with:
      target: ${{ needs.first.outputs.t }}
    secrets:
      token: ${{ secrets.MY_TOKEN }}
  after:
    needs: call
    runs-on: x
    steps:
      - run: echo ${{ needs.call.outputs.result }}
"#,
            &[
                (".github/workflows/called.yml", CALLED),
                (".github/actions/greet/action.yml", ACTION),
                (".github/actions/inner/action.yaml", INNER),
            ],
        );
        let ids: Vec<&str> = w.jobs.iter().map(|j| j.id.as_str()).collect();
        assert_eq!(ids, ["first", "call--build", "call--test", "call", "after"]);
        let build = &w.jobs[1];
        assert_eq!(build.name.as_deref(), Some("Call it / build"));
        assert_eq!(build.needs, vec!["first"]);
        // the caller's `if:` is the call's, read before its inputs
        assert_eq!(build.cond, None);
        assert_eq!(build.env, vec![("CALLED_ENV".into(), "1".into())]);
        assert_eq!(build.working_directory.as_deref(), Some("sub"));
        let call = build.call.as_ref().unwrap();
        assert_eq!(call.layers.len(), 1);
        assert_eq!(
            call.layers[0].inputs,
            vec![
                CallInput {
                    name: "target".into(),
                    value: "${{ needs.first.outputs.t }}".into(),
                    kind: "string".into()
                },
                CallInput {
                    name: "flag".into(),
                    value: "true".into(),
                    kind: "boolean".into()
                }
            ]
        );
        assert_eq!(
            call.layers[0].secrets,
            Some(vec![("token".into(), "${{ secrets.MY_TOKEN }}".into())])
        );
        assert_eq!(
            call.layers[0].cond.as_deref(),
            Some("github.event_name == 'push'")
        );
        assert_eq!(call.layers[0].after, ["first"]);
        assert_eq!(call.layers[0].needs, vec![]);
        let test = &w.jobs[2];
        assert_eq!(test.needs, vec!["first", "call--build"]);
        assert_eq!(
            test.call.as_ref().unwrap().layers[0].needs,
            vec![("build".to_string(), "call--build".to_string())]
        );
        // its own `if:` only; the call's comes with the layer
        assert_eq!(test.cond.as_deref(), Some("inputs.flag"));
        assert_eq!(
            test.call.as_ref().unwrap().layers[0].cond.as_deref(),
            Some("github.event_name == 'push'")
        );
        // the called job's composite action is expanded too
        assert_eq!(test.steps.len(), 3);
        let stand = &w.jobs[3];
        assert_eq!(stand.needs, vec!["call--build", "call--test"]);
        assert_eq!(stand.cond.as_deref(), Some("${{ always() }}"));
        assert!(stand.steps.is_empty());
        assert_eq!(
            stand.outputs,
            vec![("result".into(), "${{ jobs.build.outputs.r }}".into())]
        );
        assert_eq!(
            stand.call.as_ref().unwrap().jobs,
            vec![
                ("build".into(), "call--build".into()),
                ("test".into(), "call--test".into())
            ]
        );
        assert!(w.jobs.iter().all(|j| j.invalid.is_none()));
    }

    #[test]
    fn calls_inherit_secrets_and_nest() {
        let middle = r#"
on: workflow_call
jobs:
  deep:
    uses: ./.github/workflows/leaf.yml
    secrets: inherit
    with:
      v: ${{ inputs.v }}
"#;
        let leaf = r#"
on: [workflow_call]
jobs:
  l:
    runs-on: x
    steps: [{run: echo}]
"#;
        let leaf_with_input = leaf.replace(
            "on: [workflow_call]",
            "on:\n  workflow_call:\n    inputs:\n      v: {}",
        );
        let w = expand(
            "on: push\njobs:\n  top:\n    uses: ./.github/workflows/middle.yml\n    secrets: inherit\n",
            &[
                (".github/workflows/middle.yml", middle),
                (".github/workflows/leaf.yml", &leaf_with_input),
            ],
        );
        let ids: Vec<&str> = w.jobs.iter().map(|j| j.id.as_str()).collect();
        assert_eq!(ids, ["top--deep--l", "top--deep", "top"]);
        // a caller with needs and `if:`: every job of the calls under it
        // reads them in its outermost layer
        let after = expand(
            "on: push\njobs:\n  pre:\n    steps: []\n  top:\n    needs: pre\n    if: always()\n    uses: ./.github/workflows/middle.yml\n",
            &[
                (".github/workflows/middle.yml", middle),
                (".github/workflows/leaf.yml", &leaf_with_input),
            ],
        );
        let l = &after.jobs[1];
        assert_eq!(l.id, "top--deep--l");
        assert_eq!(l.needs, ["pre"]);
        assert_eq!(l.cond, None);
        let layers = &l.call.as_ref().unwrap().layers;
        assert_eq!(layers[0].cond.as_deref(), Some("always()"));
        assert_eq!(layers[0].after, ["pre"]);
        assert_eq!(layers[1].cond, None);
        assert!(layers[1].after.is_empty() && layers[1].needs.is_empty());
        // the inner call's caller needs a job of the middle workflow: the
        // inner layer reads it under its id here
        let nested = middle.replace(
            "  deep:\n",
            "  m0:\n    steps: []\n  deep:\n    needs: m0\n",
        );
        let w2 = expand(
            "on: push\njobs:\n  top:\n    uses: ./.github/workflows/middle.yml\n",
            &[
                (".github/workflows/middle.yml", &nested),
                (".github/workflows/leaf.yml", &leaf_with_input),
            ],
        );
        let l = w2.jobs.iter().find(|j| j.id == "top--deep--l").unwrap();
        assert_eq!(l.call.as_ref().unwrap().layers[1].after, ["top--m0"]);
        let l = &w.jobs[0];
        let layers = &l.call.as_ref().unwrap().layers;
        assert_eq!(layers.len(), 2);
        assert_eq!(layers[0].secrets, None);
        assert_eq!(layers[1].secrets, None);
        assert_eq!(layers[1].inputs[0].value, "${{ inputs.v }}");
        assert_eq!(l.name.as_deref(), Some("top / deep / l"));
        assert_eq!(
            w.jobs[1].call.as_ref().unwrap().jobs,
            vec![("l".into(), "top--deep--l".into())]
        );
        assert_eq!(
            w.jobs[2].call.as_ref().unwrap().jobs,
            vec![
                ("deep--l".into(), "top--deep--l".into()),
                ("deep".into(), "top--deep".into())
            ]
        );
        // the bare `on: workflow_call` and `on: [workflow_call]` forms are callable
        let w = expand(
            "on: push\njobs:\n  top:\n    uses: ./.github/workflows/leaf.yml\n",
            &[(".github/workflows/leaf.yml", leaf)],
        );
        assert!(w.jobs.iter().all(|j| j.invalid.is_none()), "{:?}", w.jobs);
    }

    #[test]
    fn calls_that_cannot_be_made() {
        let selfcall = "on: workflow_call\njobs:\n  again:\n    uses: ./.github/workflows/ci.yml\n";
        for (call, files, want) in [
            ("./../x.yml", vec![], "the path leaves the repository"),
            ("./w.txt", vec![], "not a .yml or .yaml file"),
            ("./.github/workflows/none.yml", vec![], "no such file"),
            (
                "./.github/workflows/push.yml",
                vec![(".github/workflows/push.yml", "on: push\njobs: {}\n")],
                "has no workflow_call",
            ),
            (
                "./.github/workflows/bad.yml",
                vec![(".github/workflows/bad.yml", "on: [")],
                "reusable workflow ./.github/workflows/bad.yml: ",
            ),
            (
                "./.github/workflows/w.yml",
                vec![(
                    ".github/workflows/w.yml",
                    "on:\n  workflow_call:\n    inputs:\n      need:\n        required: true\njobs: {}\n",
                )],
                "input `need` is required",
            ),
            (
                "./.github/workflows/self.yml",
                vec![(".github/workflows/self.yml", selfcall)],
                "calls itself (.github/workflows/ci.yml -> .github/workflows/self.yml -> .github/workflows/ci.yml)",
            ),
        ] {
            let w = expand(
                &format!("on: push\njobs:\n  c:\n    uses: {call}\n"),
                &files,
            );
            let bad = w.jobs.iter().find_map(|j| j.invalid.clone());
            let why = bad.unwrap_or_else(|| panic!("{call}: {:?}", w.jobs));
            assert!(why.contains(want), "{call}: {why}");
        }
        // an input it does not define, and a matrix
        let defined = "on:\n  workflow_call:\n    inputs:\n      a: {}\njobs: {}\n";
        let w = expand(
            "on: push\njobs:\n  c:\n    uses: ./w.yml\n    with:\n      b: 1\n",
            &[("w.yml", defined)],
        );
        assert!(w.jobs[0]
            .invalid
            .as_ref()
            .unwrap()
            .contains("input `b` is not defined"));
        let w = expand(
            "on: push\njobs:\n  c:\n    strategy:\n      matrix:\n        x: [1]\n    uses: ./w.yml\n",
            &[("w.yml", defined)],
        );
        assert!(w.jobs[0].invalid.as_ref().unwrap().contains("matrix"));
        // a remote call is left as it is
        let w = expand(
            "on: push\njobs:\n  c:\n    uses: o/r/.github/workflows/x.yml@v1\n",
            &[],
        );
        assert_eq!(
            w.jobs[0].reusable.as_deref(),
            Some("o/r/.github/workflows/x.yml@v1")
        );
        assert!(w.jobs[0].invalid.is_none());
    }

    #[test]
    fn calls_nested_too_deep_and_too_many_jobs() {
        let mut files = Vec::new();
        for i in 0..6 {
            files.push((
                format!("w{i}.yml"),
                format!(
                    "on: workflow_call\njobs:\n  j:\n    uses: ./w{}.yml\n",
                    i + 1
                ),
            ));
        }
        files.push((
            "w6.yml".into(),
            "on: workflow_call\njobs:\n  j:\n    steps: []\n".into(),
        ));
        let refs: Vec<(&str, &str)> = files
            .iter()
            .map(|(a, b)| (a.as_str(), b.as_str()))
            .collect();
        let w = expand("on: push\njobs:\n  c:\n    uses: ./w0.yml\n", &refs);
        let why = w.jobs.iter().find_map(|j| j.invalid.clone()).unwrap();
        assert!(why.contains("nested more than 4 deep"), "{why}");

        let many: String = (0..300)
            .map(|i| format!("  j{i}:\n    steps: []\n"))
            .collect();
        let w = expand(
            "on: push\njobs:\n  c:\n    uses: ./m.yml\n",
            &[("m.yml", &format!("on: workflow_call\njobs:\n{many}"))],
        );
        assert!(w
            .jobs
            .iter()
            .all(|j| j.invalid.as_deref().is_some_and(|w| w.contains("301 jobs"))));

        // at the bounds: four calls deep and 256 jobs are made, one more is not
        let w = expand("on: push\njobs:\n  c:\n    uses: ./w3.yml\n", &refs);
        assert!(w.jobs.iter().all(|j| j.invalid.is_none()), "{w:?}");
        let w = expand("on: push\njobs:\n  c:\n    uses: ./w2.yml\n", &refs);
        let why = w.jobs.iter().find_map(|j| j.invalid.clone()).unwrap();
        assert!(why.contains("nested more than 4 deep"), "{why}");
        for (called, made) in [(MAX_JOBS - 1, true), (MAX_JOBS, false)] {
            let many: String = (0..called)
                .map(|i| format!("  j{i}:\n    steps: []\n"))
                .collect();
            let w = expand(
                "on: push\njobs:\n  c:\n    uses: ./m.yml\n",
                &[("m.yml", &format!("on: workflow_call\njobs:\n{many}"))],
            );
            assert_eq!(w.jobs.len(), called + 1);
            assert_eq!(w.jobs.iter().all(|j| j.invalid.is_none()), made, "{called}");
        }
    }

    #[test]
    fn an_optional_input_left_out_and_secrets_named_by_a_word() {
        let callee = "on:\n  workflow_call:\n    inputs:\n      opt: {type: string}\njobs:\n  j:\n    steps: []\n";
        let w = expand(
            "on: push\njobs:\n  c:\n    uses: ./m.yml\n    secrets: nope\n",
            &[("m.yml", callee)],
        );
        assert!(w.jobs.iter().all(|j| j.invalid.is_none()), "{w:?}");
        let layer = &w.jobs[0].call.as_ref().unwrap().layers[0];
        assert!(layer.inputs.is_empty());
        // only `inherit` passes every secret on
        assert_eq!(layer.secrets, Some(vec![]));
        // a whole number at the bound stays a float
        assert_eq!(
            typed("1000000000000000", "number"),
            serde_json::Value::Number(serde_json::Number::from_f64(1e15).unwrap())
        );
        assert_eq!(
            typed("999999999999999", "number"),
            serde_json::json!(999999999999999i64)
        );
    }
}
