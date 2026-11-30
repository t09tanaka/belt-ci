use crate::admit::State;
use crate::config::Config;
use crate::display::{label, truncate};
use crate::error::{Error, Result};
use crate::exec::{self, Gated, Opts, POLL_INTERVAL};
use crate::jobs::{self, Job, JobState};
use crate::ledger::Ledger;
use crate::runner::Exit;
use crate::signals::reraise;
use crate::{lock, Context};
use chrono::{Local, Utc};
use std::collections::HashMap;
use std::io::{self, Write};
use std::thread;
use std::time::{Duration, Instant};

pub fn submit(ctx: &Context, cfg: &Config, opts: Opts, detach: bool) -> Result<i32> {
    if opts.argv.is_empty() {
        return Err(Error::Spawn(
            "usage: task-traffic-controller submit [--weight N] [--front] [--key K] -- <command> [args...]".into(),
        ));
    }
    let job = Job {
        id: exec::new_id(),
        argv: opts.argv,
        cwd: opts.cwd,
        weight: opts.weight,
        front: opts.front,
        key: opts.key,
        label: opts.label,
        submitted_at: ctx.clock.now(),
        submitter_pid: std::process::id(),
        detach,
        orphaned: false,
        finished_at: None,
        extra: Default::default(),
    };
    jobs::save(ctx, &job)?;
    let mut runner = jobs::spawn_runner(ctx, &std::env::current_exe()?, &job)?;
    // Return only once the runner has a ledger entry, so the next submit
    // (or `jobs`) sees this job in the queue: back-to-back submits keep
    // their order and their estimates count each other.
    let deadline = Instant::now() + Duration::from_secs(STARTING_GRACE_SECS as u64);
    let ledger = loop {
        let ledger = lock::load_reaped(ctx)?;
        let gone =
            jobs::read_exit(ctx, &job.id).is_some() || matches!(runner.try_wait(), Ok(Some(_)));
        if ledger.find(&job.id).is_some() || gone || Instant::now() >= deadline {
            break ledger;
        }
        thread::sleep(REGISTER_POLL);
    };
    let registered = ledger.find(&job.id).is_some();
    let estimate = registered
        .then(|| crate::eta::estimate(&exec::timed_queue(ctx, &ledger), cfg.limits(), &job.id))
        .flatten();
    if !registered && jobs::read_exit(ctx, &job.id).is_none() {
        // The runner exists and may still start, so the id is printed and
        // the submit succeeds; but `state_of` stops treating a missing
        // entry as "starting" after the same grace, hence the warning.
        eprintln!(
            "task-traffic-controller: warning: job {} has not joined the queue within \
             {STARTING_GRACE_SECS}s; a later submit may start before it, \
             and `wait` may report it as lost",
            job.id
        );
    }
    println!("{}", job.id);
    if let Some(e) = estimate {
        eprintln!(
            "task-traffic-controller: job {} {}",
            job.id,
            exec::fmt_estimate(&e)
        );
    }
    Ok(0)
}

/// Hidden: the detached runner. Runs the v0.1 path, persists the exit.
pub fn run_job(ctx: &Context, cfg: &Config, id: &str) -> Result<i32> {
    let job = jobs::load(ctx, id)?;
    let opts = Opts {
        weight: job.weight,
        front: job.front,
        key: job.key.clone(),
        label: job.label.clone(),
        argv: job.argv.clone(),
        cwd: job.cwd.clone(),
        ..Opts::default()
    };
    if !job.detach {
        spawn_orphan_watchdog(
            ctx.clone(),
            id.to_string(),
            job.submitted_at,
            cfg.jobs_orphan_grace_secs,
        );
    }
    spawn_log_watch(ctx.clone(), id.to_string(), log_max_bytes(cfg));
    // The outcome is recorded when the run says how it ends, which is
    // before it releases its ledger entry and lease: `wait` then never
    // finds a job with no entry, no lease and no exit file whose runner is
    // alive (it would call it lost).
    let ended = std::cell::Cell::new(false);
    let ending = |e: &exec::Ending| {
        ended.set(true);
        let code = match e {
            exec::Ending::Finished(exit) => exit.code(),
            exec::Ending::Interrupted(sig) => 128 + sig,
            exec::Ending::Failed(e) => {
                eprintln!("task-traffic-controller: {e}");
                2
            }
        };
        end_job(ctx, cfg, id, code);
    };
    let hooks = exec::Hooks {
        cancelled: &|| !ended.get() && jobs::read_exit(ctx, id).is_some(),
        // Stderr is the job's log. What the retention sweep has to say
        // comes after the exit file, when `wait` may already have printed
        // and removed the log: it is not written there (`gc` shows it).
        progress: &|line| {
            if !line.starts_with("task-traffic-controller: cleanup:") {
                eprintln!("{line}")
            }
        },
        progress_tty: std::io::IsTerminal::is_terminal(&io::stderr()),
    };
    let exit = match exec::run_gated_with(ctx, cfg, &opts, id, &hooks, &ending) {
        Ok(Gated::Finished(exit)) => exit,
        Ok(Gated::Interrupted(sig)) => {
            end_job(ctx, cfg, id, 128 + sig);
            reraise(sig);
        }
        Err(e) => {
            // Already said and recorded, unless it failed before it had a
            // lease (nothing was ever registered then).
            if !ended.get() {
                eprintln!("task-traffic-controller: {e}");
                end_job(ctx, cfg, id, 2);
            }
            return Ok(2);
        }
    };
    end_job(ctx, cfg, id, exit.code());
    match exit {
        Exit::Code(c) => {
            crate::signals::restore();
            Ok(c)
        }
        Exit::Signal(s) => reraise(s),
    }
}

/// Record how the job ended. The log is cut to `jobs_log_max_mib` first,
/// so that whoever sees the exit file reads the log in its final size, and
/// the watcher cuts nothing after it ([`jobs::end`]).
fn end_job(ctx: &Context, cfg: &Config, id: &str, code: i32) {
    jobs::end(ctx, id, code, log_max_bytes(cfg));
}

fn log_max_bytes(cfg: &Config) -> u64 {
    cfg.jobs_log_max_mib.saturating_mul(1024 * 1024)
}

/// How often the runner looks at the size of its job's log.
const LOG_WATCH: Duration = Duration::from_millis(200);

/// Keep the job's log within `max` bytes while the job runs: when it is
/// longer it is cut, in place, to its last half ([`jobs::cap_running_log`]).
/// Between two looks it can exceed the limit by what the job writes in
/// [`LOG_WATCH`]. Ends when the exit file is there.
fn spawn_log_watch(ctx: Context, id: String, max: u64) {
    // Never the thread a forwarded signal lands on (see the watchdog).
    let old = crate::usage::block_all_signals();
    thread::spawn(move || loop {
        thread::sleep(LOG_WATCH);
        if jobs::read_exit(&ctx, &id).is_some() {
            return;
        }
        let _ = jobs::cap_running_log(&ctx, &id, max);
    });
    crate::usage::restore_signals(&old);
}

/// Once the grace period is over, a job nobody waits on is cancelled:
/// SIGTERM to ourselves, which the wait-phase handler or the run-phase
/// forwarding turns into a clean 143 with the exit file written.
fn spawn_orphan_watchdog(
    ctx: Context,
    id: String,
    submitted_at: chrono::DateTime<Utc>,
    grace_secs: u64,
) {
    // Never the thread a forwarded SIGTERM lands on (see the usage
    // sampler): block everything while spawning so the mask is inherited.
    let old = crate::usage::block_all_signals();
    thread::spawn(move || loop {
        thread::sleep(std::time::Duration::from_secs(1));
        if jobs::read_exit(&ctx, &id).is_some() {
            return;
        }
        let age = (ctx.clock.now() - submitted_at).num_seconds().max(0) as u64;
        if age >= grace_secs && !jobs::has_waiter(&ctx, &id) {
            jobs::mark_orphaned(&ctx, &id);
            unsafe {
                libc::kill(std::process::id() as libc::pid_t, libc::SIGTERM);
            }
            return;
        }
    });
    crate::usage::restore_signals(&old);
}

/// How often `submit` checks whether its runner has registered.
const REGISTER_POLL: Duration = Duration::from_millis(10);

/// Seconds after submit during which "no ledger entry yet" means the
/// runner is still starting, not lost.
const STARTING_GRACE_SECS: i64 = 5;

/// Queued / running / done / lost, from the exit file and the ledger.
pub fn state_of(ctx: &Context, id: &str, ledger: &Ledger) -> JobState {
    if let Some(code) = jobs::read_exit(ctx, id) {
        return JobState::Done(code);
    }
    match ledger.find(id) {
        Some(e) if e.state == State::Running => JobState::Running,
        Some(_) => JobState::Queued,
        None => {
            let starting = jobs::load(ctx, id)
                .map(|j| (ctx.clock.now() - j.submitted_at).num_seconds() < STARTING_GRACE_SECS)
                .unwrap_or(false);
            if starting {
                JobState::Queued
            } else {
                JobState::Lost
            }
        }
    }
}

pub fn wait(ctx: &Context, ids: &[String], no_output: bool) -> Result<i32> {
    if ids.is_empty() {
        return Err(Error::Spawn(
            "usage: task-traffic-controller wait [--no-output] <job-id>...".into(),
        ));
    }
    let mut waiter_locks: Vec<Option<lock::Lock>> = Vec::with_capacity(ids.len());
    for id in ids {
        jobs::load(ctx, id)?;
        waiter_locks.push(Some(jobs::take_waiter(ctx, id)?));
    }
    let mut lost_strikes: HashMap<&str, u32> = HashMap::new();
    let mut final_code = 0;
    let mut reported: Vec<&str> = Vec::new();
    while reported.len() < ids.len() {
        let lock::Snapshot { ledger, locked } = lock::snapshot(ctx)?;
        let mut progressed = false;
        for id in ids {
            if reported.contains(&id.as_str()) {
                continue;
            }
            let state = state_of(ctx, id, &ledger);
            let code = match state {
                JobState::Done(c) => Some(c),
                JobState::Lost => {
                    // The runner may be between registration steps; give
                    // it two polls before declaring it lost. A read made
                    // without the lock does not count: the runner may be
                    // waiting for that same lock to register.
                    let n = lost_strikes.entry(id.as_str()).or_default();
                    if locked {
                        *n += 1;
                    }
                    if *n >= 3 {
                        Some(2)
                    } else {
                        None
                    }
                }
                _ => {
                    lost_strikes.insert(id.as_str(), 0);
                    None
                }
            };
            let Some(code) = code else { continue };
            // Report in the order given: only the first unreported id
            // prints now; later ones wait their turn.
            let first_pending = ids.iter().find(|i| !reported.contains(&i.as_str()));
            if first_pending.map(|i| i != id).unwrap_or(false) {
                continue;
            }
            let lost = matches!(state, JobState::Lost);
            let handed_over = report(ctx, id, code, lost, no_output)?;
            if final_code == 0 && code != 0 {
                final_code = code;
            }
            reported.push(id.as_str());
            progressed = true;
            // The output has been handed over and nothing reads it again:
            // remove it now, unless another `wait` is on the job. Only the
            // output of a job that has its exit record: a job reported as
            // lost keeps its log (its runner may only have been slow, and
            // the log is what is left to look at). The descriptor and exit
            // file, a few bytes, stay for `jobs` and a repeated `wait`.
            if let Some(i) = ids.iter().position(|x| x == id) {
                waiter_locks[i] = None;
            }
            if handed_over && !lost {
                jobs::remove_output(ctx, id);
            }
        }
        if !progressed {
            thread::sleep(POLL_INTERVAL);
        }
    }
    Ok(final_code)
}

/// Print the job's header and, unless `no_output`, its log. True when the
/// log was printed in full (or there is none to print): only then may it be
/// removed.
fn report(ctx: &Context, id: &str, code: i32, lost: bool, no_output: bool) -> Result<bool> {
    let job = jobs::load(ctx, id)?;
    let argv = crate::key::argv_string(&job.argv);
    let stdout = io::stdout();
    let mut out = stdout.lock();
    writeln!(
        out,
        "=== task-traffic-controller job {id} {} — {argv}",
        if lost {
            "lost (runner died before finishing)".to_string()
        } else if job.orphaned {
            format!("exit {code} (orphaned: nobody was waiting)")
        } else {
            format!("exit {code}")
        }
    )?;
    if no_output {
        return Ok(false);
    }
    match std::fs::read(ctx.paths.job_log(id)) {
        Ok(log) => {
            out.write_all(&log)?;
            if !log.ends_with(b"\n") {
                writeln!(out)?;
            }
            out.flush()?;
            Ok(true)
        }
        Err(e) => Ok(e.kind() == io::ErrorKind::NotFound),
    }
}

pub fn list(ctx: &Context, cfg: &Config, json: bool) -> Result<i32> {
    let ledger = lock::load_reaped(ctx)?;
    let all = jobs::list(ctx)?;
    if json {
        let rows: Vec<serde_json::Value> = all
            .iter()
            .map(|j| {
                let mut v = serde_json::to_value(j).unwrap_or_default();
                let st = state_of(ctx, &j.id, &ledger);
                v["state"] = serde_json::Value::String(if j.orphaned {
                    format!("orphaned {}", jobs::read_exit(ctx, &j.id).unwrap_or(143))
                } else {
                    st.label()
                });
                v["exit_code"] = match jobs::read_exit(ctx, &j.id) {
                    Some(c) => serde_json::Value::from(c),
                    None => serde_json::Value::Null,
                };
                v
            })
            .collect();
        println!("{}", serde_json::to_string_pretty(&rows)?);
        return Ok(0);
    }
    if all.is_empty() {
        println!("no jobs");
        return Ok(0);
    }
    let timed = exec::timed_queue(ctx, &ledger);
    for j in &all {
        let state = state_of(ctx, &j.id, &ledger);
        let state_label = if j.orphaned {
            format!("orphaned {}", jobs::read_exit(ctx, &j.id).unwrap_or(143))
        } else {
            state.label()
        };
        let repo = crate::gitctx::main_worktree(&j.cwd).unwrap_or_default();
        let subdir = if repo.is_empty() {
            String::new()
        } else {
            crate::gitctx::subdir(&j.cwd)
        };
        let eta = match state {
            JobState::Queued | JobState::Running => {
                crate::eta::estimate(&timed, cfg.limits(), &j.id)
                    .map(|e| format!("  ({})", exec::fmt_estimate(&e)))
                    .unwrap_or_default()
            }
            _ => String::new(),
        };
        println!(
            "{}  {:<12} {}  {}{eta}",
            j.id,
            state_label,
            j.submitted_at.with_timezone(&Local).format("%m-%d %H:%M"),
            truncate(
                &label(&repo, &subdir, &crate::key::argv_string(&j.argv)),
                70
            )
        );
    }
    Ok(0)
}

/// Whether `cancel` may write the exit record itself. Only when the job has
/// no ledger entry and nobody holds its lease: a held lease is a live
/// runner (mis-seen, or still registering), and it writes its own record
/// under its cutting order ([`jobs::end`]); one written here could land
/// while its watcher is cutting the log, and `wait` would print a log
/// mid-cut and remove it.
pub fn may_write_exit(entry_present: bool, lease_held: bool) -> bool {
    !entry_present && !lease_held
}

fn runner_alive_not_cancelled(id: &str) {
    println!("{id}: its runner is alive but not in the queue yet; not cancelled, try again");
}

pub fn cancel(ctx: &Context, ids: &[String]) -> Result<i32> {
    if ids.is_empty() {
        return Err(Error::Spawn(
            "usage: task-traffic-controller cancel <job-id>...".into(),
        ));
    }
    let ledger = lock::load_reaped(ctx)?;
    let mut code = 0;
    for id in ids {
        jobs::load(ctx, id)?;
        match state_of(ctx, id, &ledger) {
            JobState::Done(c) => println!("{id}: already finished (exit {c})"),
            JobState::Lost => {
                if may_write_exit(ledger.find(id).is_some(), lock::lease_is_held(ctx, id)) {
                    jobs::write_exit(ctx, id, 2);
                    println!("{id}: runner already gone, marked lost");
                } else {
                    runner_alive_not_cancelled(id);
                    code = 1;
                }
            }
            JobState::Queued | JobState::Running => {
                match ledger.find(id).map(|e| e.pid) {
                    // pid 1 is init, and a pid above i32::MAX wraps to a negative
                    // pid_t: u32::MAX would become kill(-1), every process of the
                    // user. A damaged ledger must never get there.
                    Some(pid) if pid > 1 && pid <= i32::MAX as u32 => {
                        unsafe {
                            libc::kill(pid as libc::pid_t, libc::SIGTERM);
                        }
                        println!("{id}: sent SIGTERM to runner {pid}");
                    }
                    _ if may_write_exit(false, lock::lease_is_held(ctx, id)) => {
                        // Runner not registered yet: the exit file doubles
                        // as the cancellation request it will see on start.
                        jobs::write_exit(ctx, id, 128 + libc::SIGTERM);
                        println!("{id}: cancelled before it started");
                    }
                    _ => {
                        runner_alive_not_cancelled(id);
                        code = 1;
                    }
                }
            }
        }
    }
    Ok(code)
}

#[cfg(test)]
mod tests {
    use super::may_write_exit;

    #[test]
    fn cancel_writes_the_exit_only_without_an_entry_and_a_lease() {
        assert!(may_write_exit(false, false));
        assert!(!may_write_exit(false, true));
        assert!(!may_write_exit(true, false));
        assert!(!may_write_exit(true, true));
    }
}
