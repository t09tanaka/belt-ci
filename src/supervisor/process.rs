//! The supervisor as its own process: `belt supervise --spec F`.
//!
//! The agent starts it with [`spawn_detached`] and may then die, restart or
//! lose its SSH session: the supervisor is in its own session, ignores
//! hang-ups, and talks only to the worker database.

use super::error::SupervisorError;
use super::lock::SupervisorLock;
use super::run::{run, Report};
use super::spec::SuperviseSpec;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

/// Exit codes of the supervisor process.
pub mod code {
    /// The attempt is settled (whatever its outcome).
    pub const SETTLED: i32 = 0;
    /// The spec could not be used.
    pub const BAD_SPEC: i32 = 2;
    /// The processes could not be confirmed stopped (after bounded retries);
    /// the attempt is unresolved and a `supervisor_unresolved` event says why.
    /// Not retried here: the parent's reconcile sees the supervisor lock free
    /// and the attempt non-terminal, starts `supervise` again, and recovery
    /// redoes the stop (S10/S12).
    pub const UNRESOLVED: i32 = 3;
    /// Another supervisor holds the attempt.
    pub const ALIVE: i32 = 4;
    /// The attempt is unresolved for no other reason than that whose a
    /// recorded process or group is could not be told (an identity could not
    /// be read, or what a gone leader left is not known to be the
    /// command's): nothing of it was signalled. Not a failure of the
    /// supervisor: the parent starts `supervise` again later, for as long as
    /// it takes, and recovery looks again.
    pub const IDENTITY_UNKNOWN: i32 = 5;
    /// Any other failure.
    pub const FAILED: i32 = 1;
}

/// Start `exe supervise --spec <spec>` detached from the caller: own session
/// and process group, null stdio.
///
/// Descriptors of the caller that are not close-on-exec are inherited, and
/// the supervisor passes them on to the setup builder and the command the
/// same way. An ephemeral worker relies on this: its `ephemeral.lock`
/// descriptor travels to every process of the attempt, which keeps the lock
/// held for as long as any of them lives (spec 25.4 (d)). Nothing on this
/// path may close descriptors it does not know.
pub fn spawn_detached(exe: &Path, spec: &Path) -> std::io::Result<Child> {
    let mut cmd = Command::new(exe);
    cmd.arg("supervise")
        .arg("--spec")
        .arg(spec)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    // SAFETY: only async-signal-safe calls between fork and exec.
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    cmd.spawn()
}

/// Where a supervisor that fails says why: its stderr is /dev/null, and the
/// agent that started it has only the exit code. One short file beside the
/// spec, rewritten by each failing run.
pub fn failure_file(spec: &Path) -> PathBuf {
    spec.with_file_name("supervisor-failure.txt")
}

/// Print `text` and leave it in [`failure_file`] (best effort).
fn fail_with(spec: &Path, text: &str) {
    use std::os::unix::fs::OpenOptionsExt;
    eprintln!("supervise: {text}");
    let cause: String = text.chars().take(crate::error::STDERR_TAIL).collect();
    let _ = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(failure_file(spec))
        .and_then(|mut f| std::io::Write::write_all(&mut f, cause.as_bytes()));
}

/// The cause a failing supervisor left for the spec at `spec`, if any.
pub fn read_failure(spec: &Path) -> Option<String> {
    let text = crate::error::stderr_tail(&std::fs::read(failure_file(spec)).ok()?);
    (!text.is_empty()).then_some(text)
}

extern "C" fn ignore_hangup(_: libc::c_int) {}

/// Run the supervisor for the spec file and return the process exit code.
pub fn main(spec_path: &Path) -> i32 {
    // Not tied to a terminal or an SSH session that goes away.
    // SAFETY: setting dispositions with valid signal numbers.
    unsafe {
        // Leave the caller's session and process group. Fails harmlessly when
        // this process already leads its own (spawn_detached does that).
        libc::setsid();
        // A handler, not SIG_IGN: an ignored signal stays ignored across exec
        // and would reach the user's command; a handler is reset to the
        // default by exec, so the command keeps the default SIGHUP.
        libc::signal(
            libc::SIGHUP,
            ignore_hangup as extern "C" fn(libc::c_int) as usize,
        );
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
    }
    // Every command of the attempt inherits it, whoever started this
    // process (launchd starts a job with a soft limit of 256).
    if let Err(e) = crate::platform::raise_open_files_limit() {
        eprintln!("supervise: could not raise the open-file limit: {e}");
    }
    let spec = match SuperviseSpec::from_file(spec_path) {
        Ok(s) => s,
        Err(e) => {
            fail_with(spec_path, &e.to_string());
            return code::BAD_SPEC;
        }
    };
    match supervise(&spec) {
        Ok(report) => {
            if let Some(why) = &report.unresolved {
                fail_with(spec_path, &format!("unresolved: {why}"));
                if report.identity_unknown {
                    code::IDENTITY_UNKNOWN
                } else {
                    code::UNRESOLVED
                }
            } else {
                code::SETTLED
            }
        }
        Err(SupervisorError::Alive(_)) => code::ALIVE,
        Err(e @ SupervisorError::Spec(_)) => {
            fail_with(spec_path, &e.to_string());
            code::BAD_SPEC
        }
        Err(e) => {
            fail_with(spec_path, &e.to_string());
            code::FAILED
        }
    }
}

/// Take the attempt's supervisor lock, then run (or recover) it.
pub fn supervise(spec: &SuperviseSpec) -> Result<Report, SupervisorError> {
    let Some(_lock) = SupervisorLock::try_acquire(&spec.state_dir, &spec.attempt_id)? else {
        return Err(SupervisorError::Alive(spec.attempt_id.to_string()));
    };
    run(spec)
}

#[cfg(test)]
mod failure_tests {
    use super::*;

    #[test]
    fn a_failure_is_left_beside_the_spec_and_each_run_replaces_it() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let spec = dir.path().join("spec.json");
        assert_eq!(read_failure(&spec), None);
        fail_with(&spec, "first\nreason");
        assert_eq!(read_failure(&spec).as_deref(), Some("first reason"));
        fail_with(&spec, "second");
        assert_eq!(read_failure(&spec).as_deref(), Some("second"));
        assert_eq!(
            failure_file(&spec),
            dir.path().join("supervisor-failure.txt")
        );
    }

    #[test]
    fn a_long_failure_is_cut_to_its_cap() {
        let dir = crate::test_tmp::tempdir().unwrap();
        let spec = dir.path().join("spec.json");
        fail_with(&spec, &"x".repeat(crate::error::STDERR_TAIL * 3));
        let len = std::fs::metadata(failure_file(&spec)).unwrap().len();
        assert_eq!(len as usize, crate::error::STDERR_TAIL);
    }
}
