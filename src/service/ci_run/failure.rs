//! What `ci` says of a job that did not pass, beside its line: the step
//! that failed, its exit code and the end of the task's log, with the
//! commands to read the whole log and to run it again; and the cases of
//! the JUnit report.

use super::junit::{split_plan_task, Case, Verdict};
use super::{JobLine, Part};
use crate::ids::{AttemptId, RunId, TaskId};
use local_ci::exec::Outcome;
use std::collections::BTreeMap;

/// What the result of a job's task says of the job.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Detail {
    pub secs: Option<f64>,
    /// The first step that failed or could not be checked.
    pub step: Option<String>,
    pub exit: Option<i32>,
    /// Why the step could not be checked.
    pub note: Option<String>,
    /// The last lines the task printed, by stream.
    pub stdout: Vec<String>,
    pub stderr: Vec<String>,
}

/// The line did not pass: it gets the failure summary and the commands.
/// A split job is summarized by its shards that did not pass (each is a
/// task with a log), not by its own line, whose task is only its first
/// shard.
pub fn unsettled(line: &JobLine) -> bool {
    !matches!(line.status.as_str(), "success" | "skipped") && line.part != Some(Part::Job)
}

/// The last `n` lines of `path`, read from at most its last 256 KiB.
pub(crate) fn tail_lines(path: &std::path::Path, n: usize) -> Vec<String> {
    use std::io::{Read, Seek, SeekFrom};
    const WINDOW: u64 = 256 * 1024;
    if n == 0 {
        return Vec::new();
    }
    let Ok(mut file) = std::fs::File::open(path) else {
        return Vec::new();
    };
    let len = file.metadata().map(|m| m.len()).unwrap_or(0);
    let start = len.saturating_sub(WINDOW);
    if file.seek(SeekFrom::Start(start)).is_err() {
        return Vec::new();
    }
    let mut bytes = Vec::new();
    if file.take(WINDOW).read_to_end(&mut bytes).is_err() {
        return Vec::new();
    }
    let text = String::from_utf8_lossy(&bytes);
    let mut lines: Vec<&str> = text.lines().collect();
    // A window that starts mid-file starts mid-line.
    if start > 0 && !lines.is_empty() {
        lines.remove(0);
    }
    let skip = lines.len().saturating_sub(n);
    lines[skip..].iter().map(|l| l.to_string()).collect()
}

/// What the result says of `job` (all of the task's jobs when `None`).
fn of_result(result: &local_ci::WireTaskResult, job: Option<&str>) -> Detail {
    let jobs: Vec<_> = result
        .jobs
        .iter()
        .filter(|j| job.is_none_or(|name| j.job == name))
        .collect();
    let mut detail = Detail {
        secs: (!jobs.is_empty()).then(|| jobs.iter().map(|j| j.secs).sum()),
        ..Detail::default()
    };
    let failed = jobs
        .iter()
        .flat_map(|j| j.steps.iter())
        .find(|s| matches!(s.outcome, Outcome::Fail | Outcome::Error(_)));
    if let Some(step) = failed {
        detail.step = Some(step.label.clone());
        detail.exit = step.exit;
        // Why it could not be checked; the notes of a step that ran (a
        // cleanup that was incomplete) are in its log.
        detail.note = match &step.outcome {
            Outcome::Error(why) => Some(why.clone()),
            _ => None,
        };
    } else if let Some(Outcome::Error(why)) = jobs
        .iter()
        .map(|j| &j.outcome)
        .find(|o| matches!(o, Outcome::Error(_)))
    {
        detail.note = Some(why.clone());
    }
    detail
}

/// The detail of each of `jobs` (lines of `run`, or of the runs they were
/// reused from): its time, and for a line that did not pass its failed step
/// and the last `tail` lines of each output stream of its task. A line
/// whose task left nothing readable has no detail.
pub fn details(
    spec: &crate::service::bootstrap::Spec,
    run: &RunId,
    jobs: &[JobLine],
    tail: usize,
) -> Vec<Option<Detail>> {
    let Ok(store) = crate::service::bootstrap::read_only_store(spec) else {
        return vec![None; jobs.len()];
    };
    let results = spec.state_dir.join("results");
    let mut attempts: BTreeMap<TaskId, AttemptId> = BTreeMap::new();
    let mut runs = vec![run.clone()];
    runs.extend(jobs.iter().filter_map(|j| j.reused_from.clone()));
    runs.sort();
    runs.dedup();
    for run in &runs {
        for row in store.ci_run_tasks(run).unwrap_or_default() {
            if let Some(attempt) = row.attempt {
                attempts.insert(row.task_id, attempt.attempt_id);
            }
        }
    }
    let mut read: BTreeMap<AttemptId, Option<local_ci::WireTaskResult>> = BTreeMap::new();
    jobs.iter()
        .map(|line| {
            let attempt = attempts.get(&line.task_id)?;
            let result = read
                .entry(attempt.clone())
                .or_insert_with(|| super::row_result(&store, &results, attempt).ok().flatten())
                .clone();
            let mut detail = match &result {
                Some(result) => of_result(result, line.job.as_deref()),
                None => Detail::default(),
            };
            if unsettled(line) && line.reused_from.is_none() {
                let logs = results.join(attempt.as_str()).join("logs");
                detail.stdout = tail_lines(&logs.join("stdout.log"), tail);
                detail.stderr = tail_lines(&logs.join("stderr.log"), tail);
            }
            Some(detail)
        })
        .collect()
}

fn named(line: &JobLine) -> String {
    let job = line
        .job
        .as_deref()
        .filter(|_| line.part != Some(Part::Shard));
    job.unwrap_or(&line.plan_task).to_string()
}

fn what_failed(line: &JobLine, detail: Option<&Detail>) -> String {
    let step = detail.and_then(|d| d.step.as_deref());
    let exit = detail.and_then(|d| d.exit);
    let mut said = match (step, exit) {
        (Some(step), Some(code)) => format!("step \"{step}\" exited {code}"),
        (Some(step), None) => format!("step \"{step}\" failed"),
        (None, _) => format!("the job ended {}", line.status),
    };
    if let Some(note) = detail.and_then(|d| d.note.as_deref()) {
        said.push_str(&format!(" ({note})"));
    }
    if let Some(why) = line.reason.as_deref().or(line.skipped.as_deref()) {
        said.push_str(&format!(": {why}"));
    }
    said
}

/// The summary of every line that did not pass: what failed, the end of
/// its log, and the commands to read it all and to run it again. Empty
/// when every line passed.
pub fn render(jobs: &[JobLine], details: &[Option<Detail>]) -> String {
    let mut out = String::new();
    for (line, detail) in jobs.iter().zip(details) {
        if !unsettled(line) {
            continue;
        }
        let detail = detail.as_ref();
        out.push_str(&format!(
            "\n{} {}: {}\n",
            line.status.to_uppercase(),
            named(line),
            what_failed(line, detail)
        ));
        for (stream, lines) in [
            ("stdout", detail.map(|d| &d.stdout)),
            ("stderr", detail.map(|d| &d.stderr)),
        ] {
            let Some(lines) = lines.filter(|l| !l.is_empty()) else {
                continue;
            };
            out.push_str(&format!("  last {} lines of {stream}:\n", lines.len()));
            for text in lines {
                out.push_str(&format!("  | {text}\n"));
            }
        }
        let task = &line.task_id;
        match &line.reused_from {
            Some(run) => out.push_str(&format!(
                "  logs:  belt logs {task}  (from {run})\n  retry: belt ci --no-cache\n"
            )),
            None => out.push_str(&format!(
                "  logs:  belt logs {task}\n  retry: belt retry {task}\n"
            )),
        }
    }
    out
}

/// The JUnit cases of the lines (each job once: the shards a split job
/// has a line of its own for are left out).
pub fn cases(jobs: &[JobLine], details: &[Option<Detail>]) -> Vec<Case> {
    jobs.iter()
        .zip(details)
        .filter(|(line, _)| !line.superseded)
        .map(|(line, detail)| {
            let (suite, _) = split_plan_task(&line.plan_task);
            let detail = detail.as_ref();
            let log = || {
                detail
                    .map(|d| {
                        let mut text = String::new();
                        for l in d.stdout.iter().chain(&d.stderr) {
                            text.push_str(l);
                            text.push('\n');
                        }
                        text
                    })
                    .unwrap_or_default()
            };
            let verdict = match line.status.as_str() {
                "success" => Verdict::Passed,
                "skipped" => Verdict::Skipped {
                    message: line
                        .skipped
                        .clone()
                        .unwrap_or_else(|| "the job did not run".into()),
                },
                "failure" => Verdict::Failed {
                    message: what_failed(line, detail),
                    detail: log(),
                },
                _ => Verdict::Errored {
                    message: what_failed(line, detail),
                    detail: log(),
                },
            };
            Case {
                suite: suite.to_string(),
                name: named(line),
                secs: detail.and_then(|d| d.secs).unwrap_or(0.0),
                verdict,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(status: &str) -> JobLine {
        JobLine {
            task_id: TaskId::generate(),
            plan_task: "ci.yml::test".into(),
            job: Some("test".into()),
            status: status.into(),
            part: None,
            skipped: None,
            reason: None,
            superseded: false,
            reused_from: None,
        }
    }

    #[test]
    fn a_failed_job_names_its_step_the_end_of_its_log_and_what_to_run() {
        let ok = line("success");
        let bad = line("failure");
        let details = vec![
            Some(Detail {
                secs: Some(2.0),
                ..Detail::default()
            }),
            Some(Detail {
                secs: Some(3.0),
                step: Some("cargo test".into()),
                exit: Some(101),
                note: None,
                stdout: vec!["running 2 tests".into(), "test a ... FAILED".into()],
                stderr: vec![],
            }),
        ];
        let jobs = vec![ok, bad.clone()];
        let text = render(&jobs, &details);
        assert!(
            text.contains("FAILURE test: step \"cargo test\" exited 101\n"),
            "{text}"
        );
        assert!(
            text.contains(
                "  last 2 lines of stdout:\n  | running 2 tests\n  | test a ... FAILED\n"
            ),
            "{text}"
        );
        assert!(!text.contains("stderr"), "{text}");
        assert!(
            text.contains(&format!("logs:  belt logs {}", bad.task_id)),
            "{text}"
        );
        assert!(
            text.contains(&format!("retry: belt retry {}", bad.task_id)),
            "{text}"
        );
        assert_eq!(render(&jobs[..1], &details[..1]), "");
        let cases = cases(&jobs, &details);
        assert_eq!(cases.len(), 2);
        assert_eq!(cases[0].verdict, Verdict::Passed);
        assert_eq!(cases[0].suite, "ci.yml");
        assert_eq!(cases[1].secs, 3.0);
        assert!(matches!(&cases[1].verdict,
            Verdict::Failed { message, detail }
                if message == "step \"cargo test\" exited 101" && detail.ends_with("FAILED\n")));
    }

    #[test]
    fn a_job_without_a_result_says_how_it_ended() {
        let mut gone = line("no_result");
        gone.job = None;
        gone.reason = Some("the lease ran out".into());
        let text = render(std::slice::from_ref(&gone), &[None]);
        assert!(
            text.contains("NO_RESULT ci.yml::test: the job ended no_result: the lease ran out"),
            "{text}"
        );
        let cases = cases(std::slice::from_ref(&gone), &[None]);
        assert!(matches!(cases[0].verdict, Verdict::Errored { .. }));
        // A failed shard of a split job is summarized with its own task;
        // the job's line is not, and JUnit counts the job once.
        let mut shard = line("failure");
        shard.superseded = true;
        shard.part = Some(Part::Shard);
        let mut job = line("failure");
        job.part = Some(Part::Job);
        let both = [shard.clone(), job];
        let text = render(&both, &[None, None]);
        assert_eq!(text.matches("FAILURE").count(), 1, "{text}");
        assert!(
            text.contains(&format!("belt retry {}", shard.task_id)),
            "{text}"
        );
        let counted = super::cases(&both, &[None, None]);
        assert_eq!(counted.len(), 1);
    }

    #[test]
    fn the_tail_is_the_last_lines_of_a_window_at_the_end() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let path = dir.path().join("log");
        let text: String = (0..100_000).map(|i| format!("line {i}\n")).collect();
        std::fs::write(&path, &text).unwrap();
        assert_eq!(tail_lines(&path, 2), ["line 99998", "line 99999"]);
        assert_eq!(tail_lines(&path, 0), Vec::<String>::new());
        std::fs::write(&path, "a\nb").unwrap();
        assert_eq!(tail_lines(&path, 5), ["a", "b"]);
        assert!(tail_lines(&dir.path().join("absent"), 5).is_empty());
    }

    #[test]
    fn a_result_names_the_first_step_that_failed() {
        let result: local_ci::WireTaskResult = serde_json::from_value(serde_json::json!({
            "schema_version": local_ci::wire::WIRE_SCHEMA_VERSION,
            "task": "ci.yml::test",
            "jobs": [{
                "workflow": "ci.yml", "job": "test", "display": "test",
                "result": "fail", "secs": 4.5,
                "steps": [
                    {"label": "checkout", "result": "pass", "secs": 0.5},
                    {"label": "cargo test", "result": "fail", "exit": 101, "secs": 4.0},
                    {"label": "after", "result": "fail", "exit": 1, "secs": 0.0}
                ]
            }],
            "outcomes": [],
            "receipt_ignored": null,
            "artifacts": []
        }))
        .unwrap();
        let detail = of_result(&result, Some("test"));
        assert_eq!(detail.secs, Some(4.5));
        assert_eq!(detail.step.as_deref(), Some("cargo test"));
        assert_eq!(detail.exit, Some(101));
        assert_eq!(of_result(&result, Some("other")).secs, None);
    }
}
