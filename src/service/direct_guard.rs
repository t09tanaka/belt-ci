//! A direct `exec` that stops its whole command tree when the caller goes
//! away.
//!
//! `task-traffic-controller exec` keeps the command in the caller's process
//! group and forwards a stop signal to the command alone, so a tree such as
//! `cargo test` (or a shell with a background job) can outlive a caller that
//! was terminated, and a caller killed with SIGKILL leaves the command
//! running. Harnesses that run a heavy command as a background job and kill
//! the job later need the whole tree to stop.
//!
//! The guard splits the process in two before the command runs:
//!
//! - the *front* (the process the caller started) only waits. It relays
//!   SIGTERM, SIGINT and SIGHUP to the *work* process's group and returns
//!   the work's exit code;
//! - the *work* process leads a new session, so the command and everything
//!   it starts share one group. It runs the embedded admission and the
//!   command exactly as without the guard. A watcher thread reads a pipe
//!   whose write end only the front holds: when the front dies for any
//!   reason, including SIGKILL, the pipe closes, and the watcher sends
//!   SIGTERM to the group and SIGKILL after a grace period.
//!
//! The command's own argv, environment, stdio and the admission ledger are
//! untouched. When the caller's stdin is a terminal the guard is not used:
//! the terminal then delivers Ctrl-C and hangup to the whole foreground
//! group itself, and a command in another session could not read the
//! terminal.

use crate::platform::process::signal_process_group;
use std::time::Duration;

/// Between SIGTERM and SIGKILL for a tree whose caller is gone.
pub const GRACE: Duration = Duration::from_secs(3);

/// The exit code of a process that `waitpid` reported: its own code, or
/// 128 + the signal that ended it (the shell's convention, and the one the
/// direct run uses for the command).
pub fn exit_code(status: libc::c_int) -> i32 {
    if libc::WIFSIGNALED(status) {
        128 + libc::WTERMSIG(status)
    } else {
        libc::WEXITSTATUS(status)
    }
}

/// Whether the guard applies for a caller whose stdin is (not) a terminal.
pub fn applies(stdin_is_terminal: bool) -> bool {
    !stdin_is_terminal
}

fn close(fd: libc::c_int) {
    // SAFETY: closes a descriptor this module opened and owns.
    unsafe { libc::close(fd) };
}

fn pipe() -> Option<(libc::c_int, libc::c_int)> {
    let mut fds = [0 as libc::c_int; 2];
    // SAFETY: `fds` has room for the two descriptors pipe(2) writes.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return None;
    }
    for fd in fds {
        // SAFETY: both descriptors are ours; the command must not inherit them.
        unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
    }
    Some((fds[0], fds[1]))
}

/// Whether the caller started with `sig` ignored (a background job of a
/// non-interactive shell has SIGINT ignored, `nohup` SIGHUP). That stays so:
/// it is neither relayed nor does it stop the command.
fn ignored(sig: libc::c_int) -> bool {
    // SAFETY: reads the current action without changing it.
    unsafe {
        let mut old: libc::sigaction = std::mem::zeroed();
        libc::sigaction(sig, std::ptr::null(), &mut old) == 0 && old.sa_sigaction == libc::SIG_IGN
    }
}

/// The signals the front relays, and SIGCHLD to know when the work ends.
fn relayed() -> libc::sigset_t {
    // SAFETY: the set is initialised by sigemptyset before any use.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        for sig in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            if !ignored(sig) {
                libc::sigaddset(&mut set, sig);
            }
        }
        libc::sigaddset(&mut set, libc::SIGCHLD);
        set
    }
}

/// The number of threads in this process, or `None` where it cannot be
/// read. Only the debug assertion before the fork uses it.
fn thread_count() -> Option<usize> {
    #[cfg(target_os = "linux")]
    {
        Some(std::fs::read_dir("/proc/self/task").ok()?.count())
    }
    #[cfg(target_os = "macos")]
    {
        // SAFETY: proc_pidinfo fills the buffer it is given, of the stated size.
        unsafe {
            let mut info: libc::proc_taskinfo = std::mem::zeroed();
            let size = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
            let n = libc::proc_pidinfo(
                libc::getpid(),
                libc::PROC_PIDTASKINFO,
                0,
                (&mut info as *mut libc::proc_taskinfo).cast(),
                size,
            );
            (n == size).then_some(info.pti_threadnum as usize)
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        None
    }
}

/// Run `work` (the direct execution, returning its exit code) so that the
/// caller's death or stop signal ends the whole command tree. Returns the
/// exit code the caller should end with.
pub fn run(work: impl FnOnce() -> i32) -> i32 {
    let Some((alive_r, alive_w)) = pipe() else {
        return work();
    };
    let Some((ready_r, ready_w)) = pipe() else {
        close(alive_r);
        close(alive_w);
        return work();
    };
    let held = relayed();
    // SIGCHLD is ignored by default, and an ignored signal may never become
    // pending for `sigwait`; a handler that does nothing keeps it deliverable.
    extern "C" fn nothing(_: libc::c_int) {}
    // SAFETY: installs a handler that does nothing.
    unsafe {
        libc::signal(
            libc::SIGCHLD,
            nothing as extern "C" fn(libc::c_int) as usize,
        )
    };
    // SAFETY: single-threaded here; the mask is restored in the work process
    // and the front only waits with it.
    let mut before: libc::sigset_t = unsafe { std::mem::zeroed() };
    unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &held, &mut before) };
    debug_assert_eq!(
        thread_count(),
        Some(1),
        "the guard forks, so no thread may exist before it"
    );
    // SAFETY: the process has no other thread, so the child may keep running
    // Rust code.
    let pid = unsafe { libc::fork() };
    if pid < 0 {
        unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, &before, std::ptr::null_mut()) };
        for fd in [alive_r, alive_w, ready_r, ready_w] {
            close(fd);
        }
        return work();
    }
    if pid == 0 {
        close(alive_w);
        close(ready_r);
        work_process(alive_r, ready_w, &before, work)
    }
    close(alive_r);
    close(ready_w);
    front(pid, ready_r, alive_w, &held)
}

fn work_process(
    alive_r: libc::c_int,
    ready_w: libc::c_int,
    before: &libc::sigset_t,
    work: impl FnOnce() -> i32,
) -> ! {
    // SAFETY: a fresh child: it leads a new session and group (its pid).
    if unsafe { libc::setsid() } < 0 {
        eprintln!("error: cannot start a process group for the command");
        std::process::exit(1);
    }
    close(ready_w);
    // The mask the caller had, not the front's: nothing of it reaches the command.
    // SAFETY: restores a mask this process saved before the fork.
    unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, before, std::ptr::null_mut()) };
    // SAFETY: getpid cannot fail.
    let group = unsafe { libc::getpid() };
    assert!(group > 1);
    // The front signals this whole group, command included: the direct run
    // must not send the command a second copy.
    crate::service::direct::command_group_gets_signals();
    let watcher = std::thread::spawn(move || watch(alive_r, group, GRACE));
    let code = work();
    // A caller that is gone: the tree gets its grace, then SIGKILL (which
    // ends this process too), also when the command ended on the TERM. The
    // pipe itself says whether the front is gone (it is read-hung-up), so a
    // front that died just as the work ended is not missed.
    if front_is_gone(alive_r) {
        let _ = watcher.join();
    }
    std::process::exit(code)
}

/// Whether every write end of `fd` is closed (the front is gone). Reads
/// nothing, so the watcher still sees the end-of-file.
fn front_is_gone(fd: libc::c_int) -> bool {
    let mut p = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: polls one descriptor of ours without blocking.
    let n = unsafe { libc::poll(&mut p, 1, 0) };
    n > 0 && p.revents & libc::POLLHUP != 0
}

/// Block until `fd` reads end-of-file (every write end closed), then stop
/// the process group `group`: SIGTERM, and SIGKILL after `grace`.
fn watch(fd: libc::c_int, group: libc::pid_t, grace: Duration) {
    let mut byte = 0u8;
    loop {
        // SAFETY: reads at most one byte into a local.
        let n = unsafe { libc::read(fd, (&mut byte as *mut u8).cast(), 1) };
        if n == 0 {
            break;
        }
        if n < 0 && std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            return;
        }
    }
    stop_group(group, grace);
}

/// SIGTERM to the group, then SIGKILL once `grace` has passed. `group` is a
/// group this process leads (its own pid), never 0 or 1.
fn stop_group(group: libc::pid_t, grace: Duration) {
    assert!(group > 1);
    // SAFETY: signals the group this process created with setsid.
    let _ = signal_process_group(group, libc::SIGTERM);
    std::thread::sleep(grace);
    let _ = signal_process_group(group, libc::SIGKILL);
}

fn front(
    work: libc::pid_t,
    ready_r: libc::c_int,
    alive_w: libc::c_int,
    held: &libc::sigset_t,
) -> i32 {
    assert!(work > 1);
    // The work process is a group leader once the pipe closes (or it died);
    // until then a relayed signal would have no group to go to.
    let mut byte = 0u8;
    loop {
        let n = unsafe { libc::read(ready_r, (&mut byte as *mut u8).cast(), 1) };
        if n >= 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            break;
        }
    }
    close(ready_r);
    let code = loop {
        let mut status: libc::c_int = 0;
        // SAFETY: waits for our own child.
        let r = unsafe { libc::waitpid(work, &mut status, libc::WNOHANG) };
        if r == work {
            break exit_code(status);
        }
        if r < 0 && std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            break 1;
        }
        let mut sig: libc::c_int = 0;
        // SAFETY: the signals in `held` are blocked, so they wait here.
        if unsafe { libc::sigwait(held, &mut sig) } != 0 {
            continue;
        }
        if sig != libc::SIGCHLD {
            // SAFETY: `work` is our unreaped child and leads its own group.
            let _ = signal_process_group(work, sig);
        }
    };
    close(alive_w);
    code
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_code_is_the_code_or_128_plus_the_signal() {
        assert_eq!(exit_code(0), 0);
        assert_eq!(exit_code(23 << 8), 23);
        assert_eq!(exit_code(libc::SIGTERM), 128 + libc::SIGTERM);
        assert_eq!(exit_code(libc::SIGKILL), 128 + libc::SIGKILL);
    }

    #[test]
    fn a_process_that_is_not_hung_up_is_not_gone_and_a_closed_one_is() {
        let (r, w) = pipe().unwrap();
        assert!(!front_is_gone(r));
        close(w);
        assert!(front_is_gone(r));
        close(r);
    }

    #[test]
    fn the_thread_count_is_read() {
        // The test harness runs this on a thread of its own besides main.
        if let Some(n) = thread_count() {
            assert!(n >= 2, "{n}");
        }
    }

    #[test]
    fn the_guard_is_used_only_without_a_terminal_on_stdin() {
        assert!(applies(false));
        assert!(!applies(true));
    }
}
