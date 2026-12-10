//! Spawn the gated command, forward signals, and collect rusage via
//! `wait4` (spec `exec` steps 5–6).
//!
//! Nothing here installs a signal handler or reads the process
//! environment: stop signals arrive through [`crate::Supervisor`], which
//! the caller owns. To run several commands in one process, give each run
//! its own supervisor; this module has no process-global state. (A
//! supervisor can only interrupt `wait4` on the thread that receives the
//! signal, so a multi-threaded embedder cancels through the `cancelled`
//! hook of [`crate::exec::run_gated`] and kills by pid instead.)

use crate::error::{Error, Result};
use crate::lineage::Tracked;
use crate::marker;
use crate::reap::Probe;
use crate::Context;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Exit {
    Code(i32),
    Signal(i32),
}

impl Exit {
    /// Shell-style code: 128+N for a signal death.
    pub fn code(self) -> i32 {
        match self {
            Exit::Code(c) => c,
            Exit::Signal(s) => 128 + s,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Outcome {
    pub exit: Exit,
    pub wall_secs: f64,
    pub cpu_secs: f64,
    pub max_rss_bytes: u64,
    /// A managed command still had descendants after the leader was reaped
    /// (in its process group, or carrying its `TASK_TRAFFIC_CONTROLLER_MANAGED_ID`
    /// elsewhere) and they were sent SIGTERM, then SIGKILL, but were not
    /// confirmed gone in time or could not be checked. Always false for a
    /// plain run.
    pub descendants_left: bool,
    /// The recorder of the descendants failed (or recorded more than fit):
    /// whether anything is left cannot be ruled out. [`crate::managed::finish`]
    /// then keeps the entry. Always false for a plain run.
    pub tracker_unknown: bool,
    /// When the last look at the process table was taken, if the tracker
    /// provably covered the command's whole life (see
    /// [`crate::tracker::Finished::covered`]): the command had been reaped,
    /// and nothing it started can have been missed after that time.
    pub tracked_to_exit_at: Option<chrono::DateTime<chrono::Utc>>,
    /// When entries were nested in this one while it ran: the largest
    /// resident size sampled among the command's own processes, with the
    /// nested entries' trees left out. `max_rss_bytes` covers those too.
    pub own_max_rss_bytes: Option<u64>,
}

/// Run `argv` with inherited stdio in our process group, in `cwd`, with
/// `TASK_TRAFFIC_CONTROLLER_LEASE=lease` in its environment. With `measure`, the child's
/// process tree is sampled while it runs and the cores it uses are written
/// to the ledger entry `lease`.
pub fn run(
    ctx: &Context,
    argv: &[String],
    cwd: &Path,
    lease: &str,
    measure: bool,
) -> Result<Outcome> {
    run_with(ctx, argv, cwd, lease, measure, Spawn::default())
}

/// How a launch that may be refused ended.
pub(crate) enum Launch<T> {
    Ran(T),
    /// A stop signal arrived before the command existed, so it was not
    /// started.
    Interrupted(i32),
}

/// How [`run_with`] spawns.
#[derive(Default)]
pub struct Spawn<'a> {
    /// Put the child in a process group of its own (a managed command, so
    /// the whole tree can be probed and stopped by group). Off for a plain
    /// `exec`, where terminal signals must keep reaching the child.
    pub own_process_group: bool,
    /// Put `TASK_TRAFFIC_CONTROLLER_MANAGED_ID=<id>` in the child's environment, and after
    /// the leader exits also stop any process still carrying it, even one
    /// that left the process group.
    pub marker_id: Option<&'a str>,
    /// Called with the child's pid after the fork and its `setsid`, but
    /// before the command is executed (the launch gate, see
    /// [`gated_spawn`]): the command runs only when this returns true.
    /// False makes the spawn fail without running anything.
    pub on_spawn: Option<&'a dyn Fn(u32) -> bool>,
    /// With `own_process_group` and `marker_id`: the descendants of the
    /// child are recorded while it runs (see [`crate::tracker`]) and handed
    /// to this each time the set grows. Those still running are stopped
    /// together with the marked ones.
    pub on_descendants: Option<crate::tracker::Record>,
    /// Replaces [`crate::tracker::Tracker::start`] (tests make it fail).
    #[doc(hidden)]
    pub start_tracker: Option<StartTracker>,
    /// The child's whole environment (see [`crate::exec::Opts::env`]); the
    /// reserved variables are added after it. `None` inherits.
    pub env: Option<&'a std::collections::BTreeMap<String, String>>,
    /// Append stdout and stderr to this file, stdin from `/dev/null`.
    pub stdout_log: Option<&'a Path>,
    /// The entry this one is nested in ([`crate::exec::Opts::parent`]).
    pub parent: Option<&'a str>,
}

/// Starts the recorder of a command's descendants.
pub type StartTracker = fn(u32, crate::tracker::Record) -> crate::tracker::Tracker;

/// Grace between SIGTERM and SIGKILL for descendants that outlive a
/// managed command's leader, and how long to wait for the group to empty
/// after SIGKILL.
const GROUP_TERM_GRACE: Duration = Duration::from_secs(2);
const GROUP_KILL_WAIT: Duration = Duration::from_secs(3);

/// How often the marker scan is repeated while waiting for marked
/// processes to exit.
const MARKER_POLL: Duration = Duration::from_millis(100);
/// How long to wait for marked processes to be gone after SIGKILL; a scan
/// reads every process of the user, so it is slower than a group probe.
const MARKER_KILL_WAIT: Duration = Duration::from_secs(8);
/// Rescans before an unknown answer is believed (see [`settled_scan`]).
const UNKNOWN_RETRIES: usize = 3;

fn group_empty(pgid: libc::pid_t) -> bool {
    crate::process::probe_group(Some(pgid)) == crate::reap::Probe::Gone
}

/// Stop whatever is left of the process group `pgid` once its leader is
/// gone; true if it is confirmed empty.
fn clear_group(ctx: &Context, pgid: libc::pid_t) -> bool {
    if group_empty(pgid) {
        return true;
    }
    for (sig, wait) in [
        (libc::SIGTERM, GROUP_TERM_GRACE),
        (libc::SIGKILL, GROUP_KILL_WAIT),
    ] {
        unsafe {
            libc::killpg(pgid, sig);
        }
        let until = ctx.clock.monotonic() + wait;
        while ctx.clock.monotonic() < until {
            if group_empty(pgid) {
                return true;
            }
            ctx.clock.sleep(Duration::from_millis(20));
        }
        if group_empty(pgid) {
            return true;
        }
    }
    false
}

/// What the session `sid` (the leader's pid) still holds. The leader was
/// just reaped by us, and its number is not handed out again while the
/// session has members, so a live process that has the number as its own pid
/// is a new, unrelated one (the session was empty and the number was handed
/// out again): the session is then not ours to stop.
fn session_state(sid: libc::pid_t) -> crate::reap::Probe {
    if u32::try_from(sid).is_ok_and(|p| crate::process::start_time(p).is_some()) {
        return crate::reap::Probe::Gone;
    }
    let (found, failed) = crate::process::session_members(sid);
    crate::reap::session_probe(found.len(), failed)
}

/// Stop whatever is left of the session `sid` (members that left the group
/// but not the session): SIGTERM, a grace, then SIGKILL, signalling only a
/// pid that is still the process that was seen. True once the session is
/// confirmed empty by two scans in a row (see [`settled_session`]), and
/// every process could be read.
fn clear_session(ctx: &Context, sid: libc::pid_t) -> bool {
    clear_session_with(
        ctx,
        || session_state(sid),
        || crate::process::session_members(sid).0,
    )
}

/// [`clear_session`] with the session's state and members read through
/// `state` and `members`.
fn clear_session_with(
    ctx: &Context,
    mut state: impl FnMut() -> Probe,
    mut members: impl FnMut() -> Vec<crate::marker::ProcRef>,
) -> bool {
    if settled_session(&mut state) == Probe::Gone {
        return true;
    }
    for (sig, wait) in [
        (libc::SIGTERM, GROUP_TERM_GRACE),
        (libc::SIGKILL, MARKER_KILL_WAIT),
    ] {
        for p in &members() {
            crate::process::signal_if_same(p, sig);
        }
        let until = ctx.clock.monotonic() + wait;
        loop {
            ctx.clock.sleep(MARKER_POLL);
            match settled_session(&mut state) {
                Probe::Gone => return true,
                Probe::Unknown => return false,
                Probe::Alive => {}
            }
            if ctx.clock.monotonic() >= until {
                break;
            }
        }
    }
    false
}

/// The session's state, with `Gone` believed only when a second scan agrees.
/// A member that forks and exits while one scan reads the process table can
/// leave a child the scan never saw; the child exists before its parent
/// exits, so the next scan (a fresh read of the table) sees it, and needs no
/// pause first. `Alive` and `Unknown` are answered at once.
fn settled_session(state: &mut impl FnMut() -> Probe) -> Probe {
    match state() {
        Probe::Gone => state(),
        other => other,
    }
}

/// Scan for the processes of managed command `id` (marked, or recorded in
/// `tracked`) until the answer can be
/// believed. A process that exits while the scan reads it can make one scan
/// `Unknown` (only an answer that stays unknown through
/// [`UNKNOWN_RETRIES`] rescans counts, each after [`MARKER_POLL`]) or miss
/// a process that was just forked (so `Gone` must come twice in a row).
/// `Alive` is believed at once. The scan that confirms a `Gone` follows at
/// once, as in [`settled_session`]: a child forked by a process that exited
/// during the first scan exists before its parent exits and carries the
/// parent's environment, so the next read of the table finds it.
pub(crate) fn settled_scan(ctx: &Context, id: &str, tracked: &Tracked) -> crate::marker::Scan {
    let (mut gone, mut unknown) = (0, 0);
    loop {
        let scan = ctx.scan_tracked(id, tracked);
        match scan.probe {
            Probe::Alive => return scan,
            Probe::Gone => {
                gone += 1;
                if gone >= 2 {
                    return scan;
                }
                continue;
            }
            Probe::Unknown => {
                gone = 0;
                unknown += 1;
                if unknown > UNKNOWN_RETRIES {
                    return scan;
                }
            }
        }
        ctx.clock.sleep(MARKER_POLL);
    }
}

/// Stop every process still carrying `TASK_TRAFFIC_CONTROLLER_MANAGED_ID=<id>` (and this
/// state directory's scope): SIGTERM, a grace, then SIGKILL, signalling
/// only a pid that is still the process that was seen. True only when
/// scans then find none, twice in a row, and every process could be read.
pub(crate) fn stop_marked(ctx: &Context, id: &str, tracked: &Tracked) -> bool {
    let mut scan = settled_scan(ctx, id, tracked);
    if scan.probe != Probe::Alive {
        return scan.probe == Probe::Gone;
    }
    for (sig, wait) in [
        (libc::SIGTERM, GROUP_TERM_GRACE),
        (libc::SIGKILL, MARKER_KILL_WAIT),
    ] {
        for p in &scan.alive {
            crate::process::signal_if_same(p, sig);
        }
        let until = ctx.clock.monotonic() + wait;
        loop {
            ctx.clock.sleep(MARKER_POLL);
            scan = settled_scan(ctx, id, tracked);
            if scan.probe != Probe::Alive {
                return scan.probe == Probe::Gone;
            }
            if ctx.clock.monotonic() >= until {
                break;
            }
        }
    }
    false
}

/// [`run`] with spawn options.
pub fn run_with(
    ctx: &Context,
    argv: &[String],
    cwd: &Path,
    lease: &str,
    measure: bool,
    spawn: Spawn<'_>,
) -> Result<Outcome> {
    match launch(ctx, argv, cwd, lease, measure, spawn, false)? {
        Launch::Ran(out) => Ok(out),
        Launch::Interrupted(_) => unreachable!("only reported when asked to check"),
    }
}

/// [`run_with`]; with `abort_if_pending` a stop signal that is pending once
/// the supervisor is in its running state, right before the spawn, means
/// the command is not started.
pub(crate) fn launch(
    ctx: &Context,
    argv: &[String],
    cwd: &Path,
    lease: &str,
    measure: bool,
    spawn: Spawn<'_>,
    abort_if_pending: bool,
) -> Result<Launch<Outcome>> {
    let (prog, args) = argv
        .split_first()
        .ok_or_else(|| Error::Spawn("no command given".into()))?;
    ctx.supervisor.running();
    if abort_if_pending {
        let sig = ctx.supervisor.take_pending();
        if sig != 0 {
            return Ok(Launch::Interrupted(sig));
        }
    }
    let start = ctx.clock.monotonic();
    let mut cmd = Command::new(prog);
    cmd.args(args).current_dir(cwd);
    if let Some(env) = spawn.env {
        cmd.env_clear().envs(env);
    }
    cmd.env("TASK_TRAFFIC_CONTROLLER_LEASE", lease);
    if let Some(log) = spawn.stdout_log {
        let open = |p: &Path| {
            std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(p)
        };
        let out = open(log)
            .map_err(|e| Error::Spawn(format!("cannot open log {}: {e}", log.display())))?;
        let err = out
            .try_clone()
            .map_err(|e| Error::Spawn(format!("cannot open log {}: {e}", log.display())))?;
        cmd.stdin(Stdio::null()).stdout(out).stderr(err);
    }
    if spawn.own_process_group {
        // Its own session (so also its own group, with the pid as both ids):
        // a descendant that clears its environment still stays in it.
        unsafe {
            std::os::unix::process::CommandExt::pre_exec(&mut cmd, || {
                if libc::setsid() < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    if let Some(id) = spawn.marker_id {
        cmd.env(marker::ENV_VAR, id)
            .env(marker::SCOPE_VAR, marker::scope(ctx.paths.state_dir()));
    }
    let child = match spawn.on_spawn {
        Some(record) => gated_spawn(&mut cmd, record),
        None => cmd.spawn(),
    }
    .map_err(|e| {
        Error::Spawn(format!(
            "cannot run {prog:?}: {e}{}",
            spawn_hint(ctx.program, argv, &e)
        ))
    })?;
    let pid = child.id() as libc::pid_t;
    // Records what the child starts, to find it again if it leaves the
    // group. Stopped and joined once the child has been reaped.
    let tracker = match (
        &spawn.on_descendants,
        spawn.own_process_group,
        spawn.marker_id,
    ) {
        (Some(record), true, Some(_)) => {
            let start = spawn
                .start_tracker
                .unwrap_or(crate::tracker::Tracker::start);
            Some(start(child.id(), record.clone()))
        }
        _ => None,
    };
    // Dropped (stopped and joined) once the child has been reaped.
    let monitor = measure.then(|| {
        crate::usage::Monitor::start(
            ctx.clone(),
            lease.to_string(),
            child.id(),
            spawn.parent.map(str::to_string),
        )
    });
    // From here a supervisor may forward by itself; what arrived before
    // that is forwarded now rather than waiting for the next EINTR.
    ctx.supervisor
        .child_started(child.id(), spawn.own_process_group);
    // A managed command leads its own group, so the signal goes to all of
    // it; a plain run keeps the terminal's own delivery and signals the
    // child alone.
    let forward = |sig: libc::c_int| unsafe {
        if spawn.own_process_group {
            libc::killpg(pid, sig);
        } else {
            libc::kill(pid, sig);
        }
    };
    for _ in 0..MAX_DRAIN {
        let sig = ctx.supervisor.take_pending();
        if sig == 0 {
            break;
        }
        forward(sig);
    }

    let mut status: libc::c_int = 0;
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    // Wait for the exit without reaping, so the pid stays the child's own
    // until the supervisor has stopped forwarding to it.
    loop {
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let r = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOWAIT,
            )
        };
        if r == 0 {
            break;
        }
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINTR) {
            for _ in 0..MAX_DRAIN {
                let sig = ctx.supervisor.take_pending();
                if sig == 0 {
                    break;
                }
                forward(sig);
            }
            continue;
        }
        ctx.supervisor.child_exited();
        return Err(Error::Spawn(format!("waitid failed: {err}")));
    }
    ctx.supervisor.child_exited();
    let r = unsafe { libc::wait4(pid, &mut status, 0, &mut ru) };
    if r != pid {
        return Err(Error::Spawn(format!(
            "wait4 failed: {}",
            std::io::Error::last_os_error()
        )));
    }
    let wall_secs = (ctx.clock.monotonic().saturating_sub(start)).as_secs_f64();
    // The leader is gone, but a managed command's descendants may not be:
    // the budget is only free once the whole group, and anything marked
    // that left it, is confirmed stopped.
    // No tracker for a managed command is not "nothing recorded": a clear
    // scan cannot be believed.
    // The command was reaped by `wait4`, so the final look is told it is
    // gone rather than asking the kernel about a pid that may be reused.
    let (tracked, covered) = match tracker {
        Some(t) => {
            let f = t.finish(true);
            (f.tracked, f.covered)
        }
        None if spawn.own_process_group && spawn.marker_id.is_some() => (Tracked::unknown(), false),
        None => (Tracked::default(), false),
    };
    // A recorder that failed left nothing in the sidecar to say so: write
    // the unknown there too, or the reaper would read an empty record as
    // "nothing was running".
    if tracked.truncated {
        if let Some(record) = &spawn.on_descendants {
            // Not stamped: nothing was seen. If this write fails too the
            // supervisor still holds the entry (`tracker_unknown`).
            let _ = record(&tracked, false);
        }
    }
    let tracker_unknown = tracked.truncated;
    let descendants_left = spawn.own_process_group && {
        let group = clear_group(ctx, pid) && clear_session(ctx, pid);
        let marked = spawn
            .marker_id
            .is_none_or(|id| stop_marked(ctx, id, &tracked));
        !(group && marked)
    };
    // Taken only now, after the group and the marked processes are confirmed
    // stopped, and only if nothing was left: a daemon that outlived the
    // root could still have forked a hidden child before this point.
    let tracked_to_exit_at =
        crate::lineage::closed_at(covered, descendants_left, || ctx.clock.now());

    let exit = if libc::WIFEXITED(status) {
        Exit::Code(libc::WEXITSTATUS(status))
    } else if libc::WIFSIGNALED(status) {
        Exit::Signal(libc::WTERMSIG(status))
    } else {
        Exit::Code(1)
    };
    let cpu_secs = tv(ru.ru_utime) + tv(ru.ru_stime);
    let max_rss_bytes = normalise_maxrss(ru.ru_maxrss as u64);
    let own_max_rss_bytes = monitor.and_then(crate::usage::Monitor::finish);
    Ok(Launch::Ran(Outcome {
        exit,
        wall_secs,
        cpu_secs,
        max_rss_bytes,
        descendants_left,
        tracker_unknown,
        tracked_to_exit_at,
        own_max_rss_bytes,
    }))
}

/// `task-traffic-controller exec -- "npm run x"` looks for a program named `npm run x`.
/// When that is the likely mistake, say how to write it instead.
/// Upper bound on `take_pending` calls per drain, so an embedder that
/// breaks the one-shot contract cannot spin the runner forever.
const MAX_DRAIN: usize = 64;

/// How long the forked child waits for the gate's answer before it looks
/// whether its parent is still there.
const GATE_POLL_MS: libc::c_int = 100;

/// Spawn `cmd` so that it is executed only after `record` was called with
/// the child's pid and returned true: the launch gate. The fork (after any
/// `pre_exec` already on `cmd`, such as the `setsid`) writes its pid to a
/// pipe and waits for one byte on another before it executes the command.
/// `record` runs on this thread while `spawn` (which returns only once the
/// command was executed or failed) waits on another.
///
/// - 1: the command is executed (argv, environment, descriptors and spawn
///   errors as without the gate; both pipes are close-on-exec).
/// - 0 (`record` returned false): the fork fails with `ECANCELED`, so the
///   spawn fails and the standard library reaps it. Nothing was executed.
/// - The parent is gone (it died before answering): the fork exits with
///   127 without executing anything. Its end of file is not waited for: a
///   fork started meanwhile from another thread may hold a copy of the
///   writing end.
///
/// So a command that was executed had its identity recorded first, which
/// is what lets recovery settle a launch intent without the child (see
/// `launch_gated` in [`crate::managed::Sidecar`]).
fn gated_spawn(
    cmd: &mut Command,
    record: &dyn Fn(u32) -> bool,
) -> std::io::Result<std::process::Child> {
    use std::io::{Read, Write};
    use std::os::fd::AsRawFd;
    let (mut pid_r, pid_w) = std::io::pipe()?;
    let (go_r, mut go_w) = std::io::pipe()?;
    let (pid_w_fd, go_r_fd) = (pid_w.as_raw_fd(), go_r.as_raw_fd());
    let parent = unsafe { libc::getpid() };
    unsafe {
        std::os::unix::process::CommandExt::pre_exec(cmd, move || {
            gate_in_child(pid_w_fd, go_r_fd, parent)
        });
    }
    std::thread::scope(|s| {
        let spawned = s.spawn(|| cmd.spawn());
        let mut answered: Option<bool> = None;
        while answered.is_none() && !spawned.is_finished() {
            let mut p = libc::pollfd {
                fd: pid_r.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            if unsafe { libc::poll(&mut p, 1, GATE_POLL_MS) } <= 0 {
                continue;
            }
            let mut buf = [0u8; 4];
            // One write of 4 bytes to a pipe is atomic.
            if pid_r.read_exact(&mut buf).is_err() {
                continue;
            }
            // A panic in `record` must still answer, or the fork waits at
            // the gate and the scope never returns: it counts as false.
            let pid = u32::from_ne_bytes(buf);
            let ok = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| record(pid)))
                .unwrap_or(false);
            // The fork may be gone already (EPIPE); spawn then says so.
            let _ = go_w.write_all(&[u8::from(ok)]);
            answered = Some(ok);
        }
        let result = spawned
            .join()
            .unwrap_or_else(|_| Err(std::io::Error::other("the spawn thread panicked")));
        drop((pid_w, go_r));
        match (answered, result) {
            (Some(false), Err(e)) if e.raw_os_error() == Some(libc::ECANCELED) => Err(
                std::io::Error::other("its identity could not be recorded, so it was not started"),
            ),
            (_, r) => r,
        }
    })
}

/// The forked child's side of [`gated_spawn`]. Runs between fork and exec,
/// so only async-signal-safe calls and no allocation.
fn gate_in_child(
    pid_w: libc::c_int,
    go_r: libc::c_int,
    parent: libc::pid_t,
) -> std::io::Result<()> {
    let errno = || std::io::Error::last_os_error();
    let pid = unsafe { libc::getpid() } as u32;
    let bytes = pid.to_ne_bytes();
    loop {
        let n = unsafe { libc::write(pid_w, bytes.as_ptr().cast(), bytes.len()) };
        if n == bytes.len() as isize {
            break;
        }
        let e = errno();
        if n < 0 && e.raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        return Err(e);
    }
    loop {
        let mut p = libc::pollfd {
            fd: go_r,
            events: libc::POLLIN,
            revents: 0,
        };
        let r = unsafe { libc::poll(&mut p, 1, GATE_POLL_MS) };
        if r < 0 && errno().raw_os_error() != Some(libc::EINTR) {
            return Err(errno());
        }
        if r > 0 {
            let mut byte = 0u8;
            let n = unsafe { libc::read(go_r, (&mut byte as *mut u8).cast(), 1) };
            if n == 1 {
                return if byte == 1 {
                    Ok(())
                } else {
                    Err(std::io::Error::from_raw_os_error(libc::ECANCELED))
                };
            }
            if n < 0 && errno().raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            // End of file without an answer. The fork holds its own copy of
            // the writing end until exec, so this is not how a parent that
            // is gone is noticed (that is the `getppid` check below); it is
            // kept only so that an end of file never spins.
            if n == 0 {
                unsafe { libc::_exit(127) };
            }
            return Err(errno());
        }
        // No answer yet: only a parent that is gone stops waiting.
        if unsafe { libc::getppid() } != parent {
            unsafe { libc::_exit(127) };
        }
    }
}

fn spawn_hint(program: &str, argv: &[String], e: &std::io::Error) -> String {
    match argv {
        [one] if e.kind() == std::io::ErrorKind::NotFound && one.contains(char::is_whitespace) => {
            format!(
                "\n{program}: hint: the command after `--` is one quoted argument; \
                 pass it as separate words: `-- {0}`, not `-- \"{0}\"` \
                 (for shell syntax, `-- sh -c '...'`)",
                one.trim()
            )
        }
        _ => String::new(),
    }
}

fn tv(t: libc::timeval) -> f64 {
    t.tv_sec as f64 + t.tv_usec as f64 / 1_000_000.0
}

/// macOS reports `ru_maxrss` in bytes, Linux in kibibytes.
fn normalise_maxrss(raw: u64) -> u64 {
    if cfg!(target_os = "macos") {
        raw
    } else {
        raw.saturating_mul(1024)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_live_process_with_the_sessions_number_means_it_was_reused() {
        // This test process is alive and has a pid: as a "session leader's"
        // number it is a different process, so the session is not ours.
        let me = std::process::id() as libc::pid_t;
        assert_eq!(super::session_state(me), crate::reap::Probe::Gone);
    }

    use super::*;
    use std::io::{Error as IoError, ErrorKind};

    use crate::marker::{ProcRef, Scan};
    use crate::{FakeClock, NoSupervisor, Paths, ProcessScan};
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    /// Answers the scripted probes in order, then the last one forever, and
    /// counts the scans.
    struct Scripted {
        left: Mutex<VecDeque<Probe>>,
        last: Mutex<Probe>,
        calls: Mutex<usize>,
    }

    impl ProcessScan for Scripted {
        fn scan(&self, _id: &str, _scope: &str) -> Scan {
            *self.calls.lock().unwrap() += 1;
            let mut left = self.left.lock().unwrap();
            let probe = left.pop_front().unwrap_or(*self.last.lock().unwrap());
            *self.last.lock().unwrap() = probe;
            // A marked process whose start time is unknown is never signalled.
            let alive = if probe == Probe::Alive {
                vec![ProcRef {
                    pid: u32::MAX,
                    start_time: None,
                }]
            } else {
                Vec::new()
            };
            Scan::new(probe, alive)
        }
    }

    /// The probes the scan answers (then the last repeats) and how many
    /// scans one call to `f` made.
    fn scripted<T>(probes: &[Probe], f: impl FnOnce(&Context) -> T) -> (T, usize) {
        let scan = Arc::new(Scripted {
            left: Mutex::new(probes.iter().copied().collect()),
            last: Mutex::new(*probes.last().unwrap()),
            calls: Mutex::new(0),
        });
        let ctx = Context::new(Paths::new("/nonexistent-state", "/nonexistent-config"))
            .with_clock(Arc::new(FakeClock::new(chrono::Utc::now())))
            .with_supervisor(Arc::new(NoSupervisor))
            .with_scan(scan.clone());
        let out = f(&ctx);
        let n = *scan.calls.lock().unwrap();
        (out, n)
    }

    use Probe::{Alive, Gone, Unknown};

    #[test]
    fn gone_is_believed_only_when_it_comes_twice_in_a_row() {
        let (s, n) = scripted(&[Gone, Gone], |c| settled_scan(c, "i", &Tracked::default()));
        assert_eq!((s.probe, n), (Gone, 2));
        let (s, n) = scripted(&[Gone, Alive], |c| {
            settled_scan(c, "i", &Tracked::default())
        });
        assert_eq!((s.probe, n), (Alive, 2));
        // An unknown between two clear scans starts the count again.
        let (s, n) = scripted(&[Gone, Unknown, Gone, Gone], |c| {
            settled_scan(c, "i", &Tracked::default())
        });
        assert_eq!((s.probe, n), (Gone, 4));
        let (s, n) = scripted(&[Alive], |c| settled_scan(c, "i", &Tracked::default()));
        assert_eq!((s.probe, n), (Alive, 1));
    }

    /// The pause is for an exiting process to be gone from the table: only
    /// an unknown answer waits for the next scan, a clear one is confirmed
    /// at once.
    #[test]
    fn only_an_unknown_scan_pauses_before_the_next() {
        let waited = |probes: &[Probe]| {
            scripted(probes, |c| {
                let t0 = c.clock.monotonic();
                let s = settled_scan(c, "i", &Tracked::default());
                (s.probe, c.clock.monotonic() - t0)
            })
            .0
        };
        assert_eq!(waited(&[Gone, Gone]), (Gone, Duration::ZERO));
        assert_eq!(waited(&[Gone, Alive]), (Alive, Duration::ZERO));
        assert_eq!(waited(&[Unknown, Gone, Gone]), (Gone, MARKER_POLL));
        assert_eq!(waited(&[Gone, Unknown, Gone, Gone]), (Gone, MARKER_POLL));
        assert_eq!(
            waited(&[Unknown]),
            (Unknown, MARKER_POLL * UNKNOWN_RETRIES as u32)
        );
    }

    #[test]
    fn unknown_is_rescanned_a_few_times_before_it_is_believed() {
        let (s, n) = scripted(&[Unknown], |c| settled_scan(c, "i", &Tracked::default()));
        assert_eq!((s.probe, n), (Unknown, UNKNOWN_RETRIES + 1));
        let (s, n) = scripted(&[Unknown, Unknown, Unknown, Gone, Gone], |c| {
            settled_scan(c, "i", &Tracked::default())
        });
        assert_eq!((s.probe, n), (Gone, 5));
    }

    #[test]
    fn stop_marked_confirms_gone_twice_and_retries_unknown_after_signalling() {
        assert!(!scripted(&[Unknown], |c| stop_marked(c, "i", &Tracked::default())).0);
        assert!(scripted(&[Gone, Gone], |c| stop_marked(c, "i", &Tracked::default())).0);
        assert!(
            !scripted(&[Gone, Alive, Alive], |c| stop_marked(
                c,
                "i",
                &Tracked::default()
            ))
            .0
        );
        // After the signals an unknown is rescanned like the first one, and
        // a single clear scan is not enough.
        let after = [Alive, Unknown, Unknown, Unknown, Gone, Gone];
        assert!(scripted(&after, |c| stop_marked(c, "i", &Tracked::default())).0);
        let one_clear = [Alive, Gone, Alive];
        assert!(!scripted(&one_clear, |c| stop_marked(c, "i", &Tracked::default())).0);
        let stays_unknown = [Alive, Unknown];
        assert!(!scripted(&stays_unknown, |c| stop_marked(c, "i", &Tracked::default())).0);
    }

    /// Runs `clear_session_with` on the scripted session states (then the
    /// last repeats), with members that are never signalled; returns the
    /// answer and how many states were read.
    fn session_scripted(probes: &[Probe]) -> (bool, usize) {
        let ctx = Context::new(Paths::new("/nonexistent-state", "/nonexistent-config"))
            .with_clock(Arc::new(FakeClock::new(chrono::Utc::now())))
            .with_supervisor(Arc::new(NoSupervisor));
        let mut left: VecDeque<Probe> = probes.iter().copied().collect();
        let mut last = *probes.last().unwrap();
        let mut n = 0;
        let state = || {
            n += 1;
            last = left.pop_front().unwrap_or(last);
            last
        };
        // A member whose start time is unknown is never signalled.
        let members = || {
            vec![ProcRef {
                pid: u32::MAX,
                start_time: None,
            }]
        };
        let cleared = clear_session_with(&ctx, state, members);
        (cleared, n)
    }

    #[test]
    fn a_session_is_gone_only_when_two_scans_in_a_row_find_it_empty() {
        assert_eq!(session_scripted(&[Gone, Gone]), (true, 2));
        // A clear scan the next one contradicts is not believed: the
        // session is stopped and confirmed again.
        assert_eq!(session_scripted(&[Gone, Alive, Gone, Gone]), (true, 4));
        assert_eq!(
            session_scripted(&[Gone, Alive, Gone, Alive, Gone, Gone]),
            (true, 6)
        );
        // Never confirmed twice: never cleared.
        assert!(!session_scripted(&[Gone, Alive]).0);
        assert!(!session_scripted(&[Gone, Unknown]).0);
        // Alive costs no extra scan before the stop starts.
        assert_eq!(session_scripted(&[Alive, Gone, Gone]), (true, 3));
    }

    fn argv(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn hint_only_for_one_spaced_argument_not_found() {
        let nf = IoError::from(ErrorKind::NotFound);
        let h = spawn_hint("task-traffic-controller", &argv(&["npm run x"]), &nf);
        assert!(h.contains("`-- npm run x`"), "{h}");
        assert!(h.contains("sh -c"), "{h}");
        assert_eq!(
            spawn_hint("task-traffic-controller", &argv(&["npm"]), &nf),
            ""
        );
        assert_eq!(
            spawn_hint("task-traffic-controller", &argv(&["npm run", "x"]), &nf),
            ""
        );
        let denied = IoError::from(ErrorKind::PermissionDenied);
        assert_eq!(
            spawn_hint("task-traffic-controller", &argv(&["npm run x"]), &denied),
            ""
        );
    }
}
