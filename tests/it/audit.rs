//! `belt audit export` and the records of an administrative command, on a
//! private state with no resident: the database source reads the
//! coordinator database read-only, the log source reads the files.
use belt::ids::{AttemptId, PayloadHash, RunId, TaskId, WorkerId};
use belt::service::bootstrap::Spec;
use belt::state::{AttemptState, Exit, Outcome, Termination};
use belt::storage::{CoordinatorStore, NewAttempt};
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

const SECRET: &str = "planted-audit-s3cr3t";

fn private_dir(path: &Path) {
    std::fs::create_dir_all(path).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
}

struct Fx {
    root: super::common::DaemonRoot,
    state: PathBuf,
    config: PathBuf,
}

fn fixture() -> Fx {
    let root = crate::test_tmp::prefixed("belt-audit-").unwrap();
    private_dir(root.path());
    let (state, worker, config) = (
        root.path().join("parent"),
        root.path().join("worker"),
        root.path().join("config"),
    );
    for dir in [&state, &worker, &config, &config.join("belt")] {
        private_dir(dir);
    }
    let key = root.path().join("key");
    belt::secrets::key::init(&key).unwrap();
    let spec = Spec {
        state_dir: state.clone(),
        worker_state_dir: worker,
        worker_id: WorkerId::parse("local").unwrap(),
        cluster_key_path: key,
        executable: env!("CARGO_BIN_EXE_belt").into(),
        env: BTreeMap::new(),
        repo_root: None,
        expected_cluster: None,
        managed_service: None,
    };
    belt::service::bootstrap::write_input(&config.join("belt").join("coordinator.json"), &spec)
        .unwrap();
    // One run with a planted secret in its spec and its task's, one attempt
    // that ran and failed.
    let store = CoordinatorStore::open(&state, 1).unwrap();
    let (run, task) = (RunId::generate(), TaskId::generate());
    let spec = serde_json::json!({"origin":{"project":"acme/app","branch":"main"},
        "env":{"API_TOKEN":SECRET}});
    store.create_run(&run, None, None, &spec, 1_000).unwrap();
    store
        .create_task(&task, &run, &serde_json::json!({"argv":[SECRET]}), 1_000)
        .unwrap();
    let attempt = store
        .create_attempt(
            NewAttempt {
                attempt_id: AttemptId::generate(),
                task_id: task,
                worker_id: WorkerId::parse("w1").unwrap(),
                payload_hash: PayloadHash::parse(&format!("sha256:{}", "a".repeat(64))).unwrap(),
                permit_id: None,
            },
            2_000,
        )
        .unwrap()
        .attempt_id;
    for to in [
        AttemptState::Preparing,
        AttemptState::Ready,
        AttemptState::Starting,
        AttemptState::Active,
        AttemptState::Finalizing,
    ] {
        store.transition_attempt(&attempt, to, 3_000).unwrap();
    }
    let failed = Termination::new(Outcome::Failed, Some(Exit::Code(3)), None).unwrap();
    store.finalize_attempt(&attempt, failed, 4_000).unwrap();
    drop(store);
    let root = super::common::DaemonRoot::new(root, &state);
    Fx {
        root,
        state,
        config,
    }
}

impl Fx {
    fn belt(&self, args: &[&str]) -> (i32, String, String) {
        let mut command = Command::new(env!("CARGO_BIN_EXE_belt"));
        command
            .args(args)
            .env_clear()
            .env("HOME", self.root.path())
            .env("XDG_CONFIG_HOME", &self.config)
            .env("PATH", "/usr/bin:/bin");
        if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", profile);
        }
        let out = command.output().unwrap();
        (
            out.status.code().unwrap_or(-1),
            String::from_utf8(out.stdout).unwrap(),
            String::from_utf8(out.stderr).unwrap(),
        )
    }

    fn enable(&self) {
        std::fs::write(
            self.config.join("belt").join("config.toml"),
            "schema_version = 1\n[audit]\nenabled = true\nmax_files = 2\n",
        )
        .unwrap();
    }
}

#[test]
fn export_reads_the_database_and_the_log() {
    let fx = fixture();

    // Disabled (the default): the log source says so and names the other.
    let (code, _, err) = fx.belt(&["audit", "export"]);
    assert_ne!(code, 0);
    assert!(
        err.contains("disabled") && err.contains("--source db"),
        "{err}"
    );

    // The database, read-only, without a resident: same record shape, no secret.
    let (code, out, err) = fx.belt(&["--json", "audit", "export", "--source", "db"]);
    assert_eq!(code, 0, "{err}");
    assert!(!out.contains(SECRET), "{out}");
    let value: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(value["ok"], true);
    let records = value["result"]["records"].as_array().unwrap();
    let events: Vec<_> = records
        .iter()
        .map(|r| r["event"].as_str().unwrap())
        .collect();
    assert_eq!(
        events,
        ["run.created", "attempt.started", "attempt.finished"]
    );
    assert_eq!(records[0]["repo"], "acme/app");
    assert_eq!(records[2]["exit_code"], 3);
    assert_eq!(records[2]["duration_ms"], 2_000);
    let (_, out, _) = fx.belt(&["audit", "export", "--source", "db", "--limit", "1"]);
    assert_eq!(out.lines().count(), 1);
    assert!(out.contains("attempt.finished"), "{out}");

    // Enabled: rotated files first, junk skipped, --since and --limit.
    fx.enable();
    let live = fx.state.join("audit.jsonl");
    let line =
        |ts: &str, n: u32| format!("{{\"schema_version\":1,\"ts\":\"{ts}\",\"event\":\"e{n}\"}}\n");
    std::fs::write(
        format!("{}.1", live.display()),
        line("2026-01-01T00:00:00.000Z", 1),
    )
    .unwrap();
    std::fs::write(
        &live,
        format!(
            "{}garbage\n{}",
            line("2026-02-01T00:00:00.000Z", 2),
            line("2026-03-01T00:00:00.000Z", 3)
        ),
    )
    .unwrap();
    std::fs::set_permissions(&live, std::fs::Permissions::from_mode(0o600)).unwrap();
    let (code, out, err) = fx.belt(&["audit", "export"]);
    assert_eq!(code, 0, "{err}");
    let events: Vec<_> = out
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap()["event"].clone())
        .collect();
    assert_eq!(events, ["e1", "e2", "e3"]);
    let (_, out, _) = fx.belt(&[
        "audit",
        "export",
        "--since",
        "2026-01-15T00:00:00Z",
        "--limit",
        "1",
    ]);
    assert_eq!(out.lines().count(), 1);
    assert!(out.contains("\"e3\""), "{out}");
    let (code, _, err) = fx.belt(&["audit", "export", "--since", "yesterday"]);
    assert_ne!(code, 0);
    assert!(err.contains("--since"), "{err}");

    // An administrative command that failed is recorded, private.
    let (code, _, _) = fx.belt(&["workers", "forget", "NOT/A/NAME"]);
    assert_ne!(code, 0);
    let (_, out, _) = fx.belt(&["audit", "export", "--limit", "1"]);
    let record: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(record["event"], "admin.workers.remove");
    assert_eq!(record["outcome"], "error");
    assert_eq!(record["exit_code"], code);
    assert!(record["os_user"].is_string() && record["host"].is_string());
    let mode = std::fs::metadata(&live).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
}
