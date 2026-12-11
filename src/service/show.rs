//! The text `belt show` prints without `--json`: a summary of the run or
//! task, then its tasks or attempts as an aligned table. `--json` prints
//! the query response itself (see `cli::run_query`).

use super::ls::{standing, table, when};
use super::query::{Attempt, Show};
use crate::config::worker_names::WorkerNames;
use crate::state::{AttemptState, Exit, Outcome, Termination};
use crate::storage::query::{CurrentAttempt, Task};

/// The serialized name of a unit enum value (`terminal`, `failed`).
fn word<T: serde::Serialize>(value: &T) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(s)) => s,
        Ok(other) => other.to_string(),
        Err(_) => "-".into(),
    }
}

/// How an attempt ended, or the state it is in.
pub(crate) fn result(state: AttemptState, termination: Option<&Termination>) -> String {
    let Some(termination) = termination else {
        return word(&state);
    };
    let how = match termination.exit() {
        Some(Exit::Code(code)) if termination.outcome() != Outcome::Succeeded => {
            format!(" (exit {code})")
        }
        Some(Exit::Signal(signal)) => format!(" (signal {signal})"),
        _ => String::new(),
    };
    format!("{}{how}", word(&termination.outcome()))
}

fn current(attempt: Option<&CurrentAttempt>) -> String {
    match attempt {
        None => "not placed".into(),
        Some(a) => {
            let mut said = result(a.state, a.termination.as_ref());
            if a.stalled.is_some() {
                said.push_str(" (stalled)");
            }
            if a.overrun.is_some() {
                said.push_str(" (slow)");
            }
            said
        }
    }
}

/// A task did not end in success (or has not ended): worth its logs.
fn unsettled(task: &Task) -> bool {
    !matches!(
        task.current_attempt.as_ref().and_then(|a| a.termination),
        Some(t) if t.outcome() == Outcome::Succeeded
    )
}

fn task_line(task: &Task) -> Vec<String> {
    let mut state = match &task.unrunnable {
        Some(why) => format!("unrunnable ({why})"),
        None => current(task.current_attempt.as_ref()),
    };
    if task.cancel_requested_at_ms.is_some() && task.unrunnable.is_none() {
        state.push_str(" [cancel requested]");
    }
    vec![
        task.task_id.to_string(),
        task.plan_task.clone().unwrap_or_else(|| "-".into()),
        state,
    ]
}

fn attempt_line(attempt: &Attempt, names: &WorkerNames) -> Vec<String> {
    let mut said = result(attempt.state, attempt.termination.as_ref());
    if attempt.retired {
        said.push_str(" [retired]");
    }
    vec![
        word(&attempt.generation),
        attempt.attempt_id.to_string(),
        names.label(attempt.worker_id.as_str()).to_string(),
        said,
        when(attempt.created_at_ms),
        attempt
            .collection_verdict
            .clone()
            .unwrap_or_else(|| "-".into()),
    ]
}

/// What became of the GitHub status of a run, as recorded
/// (`{"computed":…,"posting":"posted"|"failed"|"skipped",…}`).
fn github_line(status: &serde_json::Value) -> String {
    let text = |key: &str| status.get(key).and_then(|v| v.as_str());
    let computed = text("computed").unwrap_or("-");
    match text("posting") {
        Some("posted") => format!(
            "{computed}, posted as {} to {}",
            text("context").unwrap_or("-"),
            text("sha").map_or("-", |sha| sha.get(..7).unwrap_or(sha))
        ),
        Some("skipped") => format!(
            "{computed}, not posted ({})",
            text("reason").unwrap_or("skipped")
        ),
        Some("failed") => format!(
            "{computed}, the post failed ({})",
            text("reason").or(text("error")).unwrap_or("unknown")
        ),
        _ => computed.to_string(),
    }
}

/// `belt show <run|task>` as text; workers are shown by their display
/// names.
pub fn render(shown: &Show, names: &WorkerNames) -> String {
    let mut out = String::new();
    match shown {
        Show::Run { run, tasks } => {
            out.push_str(&format!(
                "run {}  {}\n",
                run.run_id,
                standing(run.task_count, &run.facts)
            ));
            out.push_str(&format!("created  {}\n", when(run.created_at_ms)));
            if let Some(closed) = run.closed_at_ms {
                out.push_str(&format!("closed   {}\n", when(closed)));
            }
            let f = &run.facts;
            out.push_str(&format!(
                "tasks    {} (computed {}, collected {}, not successful {})\n",
                run.task_count, f.computed_tasks, f.collected_tasks, f.non_successful_tasks
            ));
            if let Some(status) = &run.github_status {
                out.push_str(&format!("github   {}\n", github_line(status)));
            }
            if tasks.items.is_empty() {
                out.push_str("no tasks\n");
            } else {
                out.push('\n');
                let rows: Vec<_> = tasks.items.iter().map(task_line).collect();
                out.push_str(&table(&["TASK", "JOB", "STATE"], &rows));
                let logs: Vec<_> = tasks.items.iter().filter(|t| unsettled(t)).collect();
                if let Some(first) = logs.first() {
                    out.push_str(&format!(
                        "logs: belt logs {}  (retry: belt retry {})\n",
                        first.task_id, first.task_id
                    ));
                }
            }
            if let Some(cursor) = &tasks.next_cursor {
                out.push_str(&format!(
                    "more: belt show {} --cursor {cursor}\n",
                    run.run_id
                ));
            }
        }
        Show::Task { task, attempts } => {
            out.push_str(&format!(
                "task {}  {}\n",
                task.task_id,
                match &task.unrunnable {
                    Some(why) => format!("unrunnable ({why})"),
                    None => current(task.current_attempt.as_ref()),
                }
            ));
            out.push_str(&format!("run      {}\n", task.run_id));
            if let Some(job) = &task.plan_task {
                out.push_str(&format!("job      {job}\n"));
            }
            out.push_str(&format!("created  {}\n", when(task.created_at_ms)));
            if task.in_place {
                out.push_str("in-place: ran in the original workspace\n");
            }
            if let Some(lost) = &task.lease_replaced {
                out.push_str(&format!(
                    "placed again {} time(s) after a lost lease (last: {})\n",
                    lost.count, lost.last
                ));
            }
            if attempts.items.is_empty() {
                out.push_str("no attempts\n");
            } else {
                out.push('\n');
                let rows: Vec<_> = attempts
                    .items
                    .iter()
                    .map(|a| attempt_line(a, names))
                    .collect();
                out.push_str(&table(
                    &["GEN", "ATTEMPT", "WORKER", "RESULT", "CREATED", "COLLECTED"],
                    &rows,
                ));
                for attempt in &attempts.items {
                    if let Some(why) = &attempt.failure_reason {
                        out.push_str(&format!("{}: {why}\n", attempt.attempt_id));
                    }
                }
            }
            if unsettled(task) {
                out.push_str(&format!(
                    "logs: belt logs {}  (retry: belt retry {})\n",
                    task.task_id, task.task_id
                ));
            }
            if let Some(cursor) = &attempts.next_cursor {
                out.push_str(&format!(
                    "more: belt show {} --cursor {cursor}\n",
                    task.task_id
                ));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{RunId, TaskId};
    use crate::storage::query::{Page, Run};

    fn task(outcome: Option<Outcome>) -> Task {
        Task {
            unrunnable: None,
            plan_task: Some("ci.yml::test".into()),
            placement: None,
            in_place: false,
            task_id: TaskId::generate(),
            run_id: RunId::generate(),
            created_at_ms: 1_700_000_000_000,
            cancel_requested_at_ms: None,
            current_attempt: outcome.map(|outcome| CurrentAttempt {
                attempt_id: crate::ids::AttemptId::generate(),
                state: AttemptState::Terminal,
                observation: crate::state::Observation::Known,
                termination: Some(
                    Termination::new(
                        outcome,
                        Some(Exit::Code(if outcome == Outcome::Succeeded {
                            0
                        } else {
                            2
                        })),
                        None,
                    )
                    .unwrap(),
                ),
                stalled: None,
                overrun: None,
            }),
            lease_replaced: None,
        }
    }

    #[test]
    fn a_run_is_summarized_and_its_tasks_are_a_table_with_the_logs_to_read() {
        let ok = task(Some(Outcome::Succeeded));
        let bad = task(Some(Outcome::Failed));
        let waiting = task(None);
        let shown = Show::Run {
            run: Run {
                run_id: ok.run_id.clone(),
                created_at_ms: 1_700_000_000_000,
                closed_at_ms: None,
                task_count: 3,
                facts: crate::storage::query::RunFacts {
                    compute_complete: false,
                    ..super::super::ls::tests::facts(2, 1, 2)
                },
                github_status: None,
            },
            tasks: Page {
                items: vec![ok.clone(), bad.clone(), waiting],
                next_cursor: Some("task_next".into()),
            },
        };
        let text = render(&shown, &WorkerNames::default());
        assert!(
            text.starts_with(&format!("run {}  running 2/3\n", ok.run_id)),
            "{text}"
        );
        assert!(text.contains("TASK"), "{text}");
        assert!(text.contains("succeeded\n"), "{text}");
        assert!(text.contains("failed (exit 2)"), "{text}");
        assert!(text.contains("not placed"), "{text}");
        assert!(
            text.contains(&format!("logs: belt logs {}", bad.task_id)),
            "{text}"
        );
        assert!(
            text.contains(&format!("belt show {} --cursor task_next", ok.run_id)),
            "{text}"
        );
        assert!(serde_json::from_str::<serde_json::Value>(&text).is_err());
    }

    #[test]
    fn the_github_status_line_says_what_became_of_the_post() {
        let line = |v| github_line(&v);
        assert_eq!(
            line(
                serde_json::json!({"computed":"success","posting":"posted","context":"local-ci","sha":"186d478bbbe845f1"})
            ),
            "success, posted as local-ci to 186d478"
        );
        assert_eq!(
            line(
                serde_json::json!({"computed":"success","posting":"skipped","reason":"--no-status"})
            ),
            "success, not posted (--no-status)"
        );
        assert_eq!(
            line(serde_json::json!({"computed":"failure","posting":"failed","reason":"gh: 403"})),
            "failure, the post failed (gh: 403)"
        );
        assert_eq!(line(serde_json::json!({})), "-");
    }

    /// `render` without display names.
    fn render_plain(shown: &Show) -> String {
        render(shown, &WorkerNames::default())
    }

    #[test]
    fn a_task_names_its_run_job_and_attempts() {
        let t = task(Some(Outcome::Failed));
        let current = t.current_attempt.clone().unwrap();
        let attempt = Attempt {
            attempt_id: current.attempt_id.clone(),
            task_id: t.task_id.clone(),
            worker_id: crate::ids::WorkerId::parse("worker-a").unwrap(),
            generation: serde_json::from_value(serde_json::json!(1)).unwrap(),
            state: AttemptState::Terminal,
            observation: crate::state::Observation::Known,
            termination: current.termination,
            receipts: Default::default(),
            retired: false,
            cancel_requested_at_ms: None,
            collection_failed_at_ms: None,
            created_at_ms: 1_700_000_000_000,
            terminal_at_ms: Some(1_700_000_001_000),
            collection_verdict: Some("complete".into()),
            collection_closed_at_ms: None,
            failure_reason: Some("the service did not start".into()),
        };
        let shown = Show::Task {
            task: t.clone(),
            attempts: Page {
                items: vec![attempt],
                next_cursor: None,
            },
        };
        // A worker with a display name is shown by it.
        let named = render(
            &shown,
            &WorkerNames::new(vec![crate::config::worker_names::Named {
                id: Some("worker-a".into()),
                display_name: Some("mini-1".into()),
                local: false,
            }]),
        );
        assert!(named.contains("mini-1"), "{named}");
        assert!(!named.contains("worker-a"), "{named}");
        let text = render_plain(&shown);
        assert!(text.starts_with(&format!("task {}  failed (exit 2)\n", t.task_id)));
        assert!(text.contains(&format!("run      {}\n", t.run_id)), "{text}");
        assert!(text.contains("job      ci.yml::test\n"), "{text}");
        assert!(text.contains("worker-a"), "{text}");
        assert!(text.contains("complete"), "{text}");
        assert!(text.contains(": the service did not start\n"), "{text}");
        assert!(
            text.contains(&format!("belt retry {}", t.task_id)),
            "{text}"
        );
        let fine = task(Some(Outcome::Succeeded));
        let text = render_plain(&Show::Task {
            task: fine,
            attempts: Page {
                items: vec![],
                next_cursor: None,
            },
        });
        assert!(text.contains("no attempts"), "{text}");
        assert!(!text.contains("belt logs"), "{text}");
    }
}
