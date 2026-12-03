//! The launch gate: a managed command is executed only after its identity
//! was recorded (`runner::Spawn::on_spawn` returned true). Every process
//! here is started by the test and ends by itself; nothing is signalled.

use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use task_traffic_controller::runner::{self, Spawn};
use task_traffic_controller::{Context, FixedBoot, FixedLive, Paths};

const DIR: &str = "TASK_TRAFFIC_CONTROLLER_TEST_GATE_DIR";

fn ctx(dir: &Path) -> Context {
    Context::new(Paths::new(dir.join("state"), dir.join("config.toml")))
        .with_live(Arc::new(FixedLive(None)))
        .with_boot(Arc::new(FixedBoot(Some("boot-1".into()))))
}

/// A command whose only effect is to create `file`.
fn touch(file: &Path) -> Vec<String> {
    vec![
        "sh".into(),
        "-c".into(),
        "echo ran > \"$0\"".into(),
        file.display().to_string(),
    ]
}

fn gated(on_spawn: &dyn Fn(u32) -> bool) -> Spawn<'_> {
    Spawn {
        own_process_group: true,
        on_spawn: Some(on_spawn),
        ..Default::default()
    }
}

#[test]
fn the_command_runs_only_after_its_identity_is_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("effect");
    let seen = Mutex::new(None);
    let record = |pid: u32| {
        // The fork exists and already leads its own session, but the
        // command has not been executed.
        let sid = unsafe { libc::getsid(pid as libc::pid_t) };
        *seen.lock().unwrap() = Some((pid, sid, file.exists()));
        true
    };
    let out = runner::run_with(
        &ctx(dir.path()),
        &touch(&file),
        dir.path(),
        "gate-ok",
        false,
        gated(&record),
    )
    .unwrap();
    assert_eq!(out.exit, runner::Exit::Code(0));
    let (pid, sid, existed) = seen.lock().unwrap().unwrap();
    assert!(pid > 1);
    assert_eq!(sid, pid as libc::pid_t, "its own session at the record");
    assert!(!existed, "the command ran before it was recorded");
    assert!(file.exists(), "the command ran after it was recorded");
}

#[test]
fn a_child_whose_identity_is_not_recorded_never_runs() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("effect");
    let seen = Mutex::new(None);
    let record = |pid: u32| {
        *seen.lock().unwrap() = Some(pid);
        false
    };
    let err = runner::run_with(
        &ctx(dir.path()),
        &touch(&file),
        dir.path(),
        "gate-no",
        false,
        gated(&record),
    )
    .unwrap_err();
    assert!(err.to_string().contains("not started"), "{err}");
    assert!(!file.exists(), "the command ran unrecorded");
    // The fork was reaped by the spawn: it is no longer this process's.
    let pid = seen.lock().unwrap().expect("the gate was reached") as libc::pid_t;
    assert!(pid > 1);
    let r = unsafe { libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG) };
    assert_eq!(r, -1, "the fork was left unreaped");
}

#[test]
fn a_record_that_panics_refuses_the_launch_instead_of_hanging() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("effect");
    let record = |_pid: u32| -> bool { panic!("record failed") };
    let err = runner::run_with(
        &ctx(dir.path()),
        &touch(&file),
        dir.path(),
        "gate-panic",
        false,
        gated(&record),
    )
    .unwrap_err();
    assert!(err.to_string().contains("not started"), "{err}");
    assert!(!file.exists(), "the command ran unrecorded");
}

/// Runs only when re-executed by the test below: a supervisor that dies
/// at the gate, after the fork and before it answers.
#[test]
fn gate_supervisor_entry() {
    let Some(dir) = std::env::var_os(DIR) else {
        return;
    };
    let dir = Path::new(&dir).to_path_buf();
    let file = dir.join("effect");
    let record = |pid: u32| -> bool {
        println!("fork {pid}");
        use std::io::Write;
        let _ = std::io::stdout().flush();
        // Dies on the spot, without answering or unwinding.
        unsafe { libc::_exit(0) }
    };
    let _ = runner::run_with(
        &ctx(&dir),
        &touch(&file),
        &dir,
        "gate-dead",
        false,
        gated(&record),
    );
}

#[test]
fn a_fork_whose_supervisor_died_at_the_gate_exits_without_running_the_command() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("effect");
    // The fork inherits the helper's stdout: the pipe reaches its end only
    // once both the helper and the fork are gone (or the fork executed the
    // command, which then wrote `file` before ending).
    let mut sup = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "gate_supervisor_entry",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(DIR, dir.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut stdout = sup.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut all = String::new();
        let _ = stdout.read_to_string(&mut all);
        let _ = tx.send(all);
    });
    let all = rx
        .recv_timeout(Duration::from_secs(60))
        .expect("the fork at the gate did not end after its supervisor died");
    sup.wait().unwrap();
    assert!(all.contains("fork "), "the gate was not reached: {all:?}");
    assert!(
        !file.exists(),
        "the command ran although nothing recorded it"
    );
}
