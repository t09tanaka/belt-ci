//! `ci` and `ci plan` on a machine where `belt init` was never run: the
//! embedded local-ci plans and runs the commit here, in a throwaway
//! worktree, and prints its report. Nothing of belt's own state is created
//! (no coordinator, no worker, no key); `belt init` gives the durable queue
//! and the other machines of a group.

use super::junit::{Case, Verdict};
use crate::error::{exit, ApiError, ErrorCode};
use crate::service::planning::Selection;
use local_ci::exec::Outcome;
use std::collections::BTreeMap;
use std::path::PathBuf;

/// Said on stderr before a direct `ci` or `ci plan`.
pub const NOTICE: &str = "belt ci: running directly on this machine (run 'belt init' for durable queue & multi-machine cluster)";

/// What a direct `ci` takes from the command line.
#[derive(Debug, Clone)]
pub struct Options {
    pub selection: Selection,
    pub all: bool,
    pub base: Option<String>,
    /// The commit to run (`--ref`); `HEAD` by default.
    pub revision: Option<String>,
    pub no_status: bool,
    pub no_cache: bool,
    pub tail: usize,
    pub junit: Option<PathBuf>,
}

/// The options a direct run cannot honour, as an error that says so.
pub fn refusal(snapshot: Option<&str>, status_context: &str) -> Option<ApiError> {
    let invalid = |m: &str| Some(ApiError::new(ErrorCode::InvalidInput, m));
    if snapshot.is_some_and(|kind| kind != "commit") {
        return invalid(
            "without 'belt init', belt ci runs a commit (--snapshot commit): a worktree snapshot needs 'belt init'",
        );
    }
    if status_context != crate::ci::status::DEFAULT_CONTEXT {
        return invalid("without 'belt init', the status is posted as local-ci: --status-context needs 'belt init'");
    }
    None
}

fn target(cwd: PathBuf, options: &Options) -> local_ci::Target {
    local_ci::Target {
        base: options.base.clone(),
        sha: options.revision.clone().unwrap_or_else(|| "HEAD".into()),
        all: options.all,
        include_disabled: options.selection.include_disabled,
        workflows_dirs: options.selection.workflows_dirs.clone(),
        workflows: options.selection.workflows.clone(),
        jobs: options.selection.jobs.clone(),
        dir: cwd,
    }
}

/// Notices of local-ci on stderr, as `local-ci` prints them; the run is
/// cancelled on SIGINT, SIGTERM or SIGHUP once it starts processes.
struct Stderr {
    cancel: local_ci::CancelHandle,
    watching: bool,
}

impl local_ci::Observer for Stderr {
    fn notice(&mut self, msg: &str) {
        eprintln!("local-ci: {msg}");
    }
    fn executing(&mut self) {
        if std::mem::replace(&mut self.watching, true) {
            return;
        }
        let cancel = self.cancel.clone();
        let _ = std::thread::Builder::new()
            .name("ci-direct-signals".into())
            .spawn(move || {
                let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    return;
                };
                runtime.block_on(async move {
                    use tokio::signal::unix::{signal, SignalKind};
                    let (Ok(mut int), Ok(mut term), Ok(mut hup)) = (
                        signal(SignalKind::interrupt()),
                        signal(SignalKind::terminate()),
                        signal(SignalKind::hangup()),
                    ) else {
                        return;
                    };
                    loop {
                        tokio::select! {
                            _ = int.recv() => {}
                            _ = term.recv() => {}
                            _ = hup.recv() => {}
                        }
                        eprintln!("belt ci: cancelling the run");
                        cancel.cancel();
                    }
                });
            });
    }
}

fn context(env: &BTreeMap<String, String>) -> local_ci::ExecContext {
    local_ci::ExecContext::new(env.clone())
}

fn failed(e: anyhow::Error) -> ApiError {
    ApiError::new(ErrorCode::InvalidInput, format!("local-ci: {e:#}"))
}

/// `ci plan` here: the plan local-ci would run, summarized as `ci plan`
/// summarizes a frozen plan.
pub fn plan(
    env: &BTreeMap<String, String>,
    cwd: PathBuf,
    options: &Options,
) -> Result<crate::ci::summary::PlanSummary, ApiError> {
    let ctx = context(env);
    let target = target(cwd, options);
    let mut observer = Stderr {
        cancel: ctx.cancel.clone(),
        watching: true,
    };
    let (repo, plan) = local_ci::resolve(&ctx, &target, &mut observer).map_err(failed)?;
    let frozen = local_ci::freeze(&ctx, &repo, plan, &target).map_err(failed)?;
    crate::ci::CiPlan::from_frozen(frozen)
        .map(|plan| plan.summary().clone())
        .map_err(|e| ApiError::new(ErrorCode::InvalidInput, e.to_string()))
}

/// The exit code of a direct run, from the state local-ci gives it: as
/// `local-ci run` exits, with an error that is not a failure of a job
/// (`error`) as a failure too.
pub fn exit_code(state: &str, cancelled: bool) -> i32 {
    if cancelled {
        return exit::CANCELLED;
    }
    match state {
        // the changes trigger no workflow
        "success" | "no_work" => exit::SUCCESS,
        // checked what it could, and left out what local-ci cannot reproduce
        "incomplete" => 3,
        _ => exit::FAILURE,
    }
}

/// The JUnit cases of a local-ci result: each job of each unit, with the
/// end of the log of the step that failed.
pub fn cases(result: &local_ci::report::RunResult, tail: usize) -> Vec<Case> {
    result
        .units
        .iter()
        .flat_map(|unit| unit.jobs.iter().map(move |job| (unit, job)))
        .map(|(unit, job)| {
            let step = job
                .steps
                .iter()
                .find(|s| matches!(s.outcome, Outcome::Fail | Outcome::Error(_)));
            let message = || match step {
                Some(step) => match (&step.outcome, step.exit) {
                    (Outcome::Error(why), _) => format!("step \"{}\": {why}", step.label),
                    (_, Some(code)) => format!("step \"{}\" exited {code}", step.label),
                    _ => format!("step \"{}\" failed", step.label),
                },
                None => match &job.outcome {
                    Outcome::Error(why) => why.clone(),
                    _ => "the job failed".into(),
                },
            };
            let detail = || {
                step.and_then(|s| s.log.as_deref())
                    .map(|log| {
                        super::failure::tail_lines(log, tail)
                            .into_iter()
                            .map(|l| l + "\n")
                            .collect::<String>()
                    })
                    .unwrap_or_default()
            };
            let verdict = match &job.outcome {
                Outcome::Pass => Verdict::Passed,
                Outcome::Skip(why) => Verdict::Skipped {
                    message: why.clone(),
                },
                Outcome::Fail => Verdict::Failed {
                    message: message(),
                    detail: detail(),
                },
                Outcome::Error(_) => Verdict::Errored {
                    message: message(),
                    detail: detail(),
                },
            };
            Case {
                suite: unit.workflow.clone(),
                name: job.display.clone(),
                secs: if unit.cached.is_some() { 0.0 } else { job.secs },
                verdict,
            }
        })
        .collect()
}

/// `ci` here: the run local-ci makes, reported as `local-ci run` reports
/// it (the end of the log of each step that failed included). Returns the
/// exit code; `json` prints the result as the `--json` envelope.
pub fn run(
    env: &BTreeMap<String, String>,
    cwd: PathBuf,
    options: &Options,
    json: bool,
) -> Result<i32, ApiError> {
    let ctx = context(env);
    if options.revision.is_none() && local_ci::git::is_dirty(&ctx, &cwd) {
        eprintln!("belt ci: the uncommitted changes are not part of this run, which runs the commit HEAD (commit them, or run 'belt init' to run the worktree as it is)");
    }
    let run_options = local_ci::RunOptions {
        target: target(cwd, options),
        parallel: None,
        no_traffic_controller: false,
        no_portool: false,
        containers: 2,
        keep: false,
        job_timeout: 60.0,
        no_cache: options.no_cache,
        no_build_cache: false,
        all_os_legs: false,
        cache_dir: ctx.cache_dir().map_err(failed)?,
        source: None,
    };
    let report = local_ci::run(
        &ctx,
        run_options,
        &mut Stderr {
            cancel: ctx.cancel.clone(),
            watching: false,
        },
    )
    .map_err(failed)?;
    let result = &report.result;
    let mut code = exit_code(&result.state, report.cancelled);
    if let Some(path) = &options.junit {
        let name = format!("local-ci {}", result.sha.get(..7).unwrap_or(&result.sha));
        if let Err(e) = super::junit::write(path, &name, &cases(result, options.tail)) {
            eprintln!(
                "error: cannot write the JUnit report {}: {e}",
                path.display()
            );
            if code == exit::SUCCESS {
                code = exit::FAILURE;
            }
        }
    }
    let narrowed = options.selection.narrowed();
    let status = if options.no_status || report.cancelled || narrowed {
        format!(
            "status: not posted ({})",
            if report.cancelled {
                "cancelled"
            } else if options.no_status {
                "--no-status"
            } else {
                "-w/-j run only part of the plan"
            }
        )
    } else {
        // a run over a captured source posts only to a commit whose
        // content it tested
        match local_ci::publish_target(&ctx, &report.repo_root, &result.sha, report.source.as_ref())
            .and_then(|target| {
                local_ci::post_status(
                    &ctx,
                    &report.repo_root,
                    &target,
                    &result.state,
                    &result.description,
                )
                .map(|()| target)
                .map_err(|e| format!("{e:#}"))
            }) {
            Ok(target) => format!(
                "status: local-ci={} posted to {}",
                local_ci::report::github_state(&result.state),
                target.get(..7).unwrap_or(&target)
            ),
            Err(e) => format!("status: not posted ({e})"),
        }
    };
    if json {
        println!(
            "{}",
            serde_json::json!({"schema_version":1,"ok":code==0,"result":{"mode":"direct","local_ci":result}})
        );
        eprintln!("{status}");
    } else {
        local_ci::report::print(result, options.tail, &report.style);
        println!("{status}");
    }
    Ok(code)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_direct_run_exits_as_local_ci_does() {
        assert_eq!(exit_code("success", false), 0);
        assert_eq!(exit_code("no_work", false), 0);
        assert_eq!(exit_code("failure", false), 1);
        assert_eq!(exit_code("incomplete", false), 3);
        assert_eq!(exit_code("error", false), 1);
        assert_eq!(exit_code("success", true), 130);
    }

    #[test]
    fn only_a_commit_and_the_local_ci_status_can_be_run_directly() {
        let default = crate::ci::status::DEFAULT_CONTEXT;
        assert!(refusal(None, default).is_none());
        assert!(refusal(Some("commit"), default).is_none());
        let worktree = refusal(Some("worktree"), default).unwrap();
        assert_eq!(worktree.code, ErrorCode::InvalidInput);
        assert!(worktree.message.contains("belt init"), "{worktree:?}");
        assert!(refusal(None, "other")
            .unwrap()
            .message
            .contains("--status-context"));
    }
}
