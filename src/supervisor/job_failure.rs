//! What the log of a CI task says about a job that ended in an error of its
//! own (a service that did not start, an environment that could not be
//! built) rather than in a step that failed: the reason is in the task's
//! result, which `belt logs` does not show. Pure: it reads a result and
//! returns the lines.

use local_ci::exec::Outcome;
use local_ci::result_wire::WireJobResult;

/// The message of a job that ended in an error without any step having run.
const BEFORE_ANY_STEP: &str = "the job failed before any step ran";
/// The message of a job that ended in an error after some of its steps ran.
const AFTER_STEPS: &str = "the job failed";

/// One message (`<what>: <reason>`) for each job of the task that ended in an
/// error whose reason its steps' logs do not hold: a job that was cancelled
/// is not one, nor is a job with a step that is an error and has a log
/// (that log says what went wrong). The reason is as the result has it; the
/// caller bounds and masks it.
pub(crate) fn messages(jobs: &[WireJobResult]) -> Vec<(String, String)> {
    jobs.iter()
        .filter_map(|job| {
            let Outcome::Error(reason) = &job.outcome else {
                return None;
            };
            let logged = job
                .steps
                .iter()
                .any(|s| matches!(s.outcome, Outcome::Error(_)) && s.log.is_some());
            if job.cancelled || logged {
                return None;
            }
            let what = if job.steps.is_empty() {
                BEFORE_ANY_STEP
            } else {
                AFTER_STEPS
            };
            Some((what.to_string(), reason.clone()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use local_ci::result_wire::WireStepResult;

    fn step(outcome: Outcome, log: Option<&str>) -> WireStepResult {
        WireStepResult {
            time: None,
            label: "s".into(),
            outcome,
            exit: None,
            secs: 0.0,
            log: log.map(str::to_string),
            note: None,
        }
    }

    fn job(outcome: Outcome, steps: Vec<WireStepResult>, cancelled: bool) -> WireJobResult {
        WireJobResult {
            workflow: "w".into(),
            job: "j".into(),
            display: "j".into(),
            outcome,
            secs: 0.0,
            steps,
            cancelled,
            time: None,
            build_cache: None,
            os_note: None,
        }
    }

    fn err(why: &str) -> Outcome {
        Outcome::Error(why.into())
    }

    #[test]
    fn a_job_that_failed_without_a_step_says_so() {
        let jobs = [job(err("services: x"), vec![], false)];
        assert_eq!(
            messages(&jobs),
            vec![(BEFORE_ANY_STEP.to_string(), "services: x".to_string())]
        );
    }

    #[test]
    fn a_job_that_failed_after_steps_says_so_unless_a_step_log_holds_the_reason() {
        let ran = vec![step(Outcome::Pass, Some("a.log"))];
        assert_eq!(
            messages(&[job(err("env: x"), ran, false)]),
            vec![(AFTER_STEPS.to_string(), "env: x".to_string())]
        );
        let logged = vec![step(err("boom"), Some("a.log"))];
        assert!(messages(&[job(err("s: boom"), logged, false)]).is_empty());
        let unlogged = vec![step(err("boom"), None)];
        assert_eq!(messages(&[job(err("s: boom"), unlogged, false)]).len(), 1);
    }

    #[test]
    fn jobs_that_did_not_end_in_an_error_or_were_cancelled_say_nothing() {
        let jobs = [
            job(Outcome::Pass, vec![], false),
            job(Outcome::Fail, vec![], false),
            job(Outcome::Skip("if".into()), vec![], false),
            job(err("cancelled"), vec![], true),
        ];
        assert!(messages(&jobs).is_empty());
    }
}
