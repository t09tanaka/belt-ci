//! Real owner processes, all under private temporary state and environment.
use belt::ids::{ClusterId, WorkerId};
use belt::service::bootstrap::{ensure, Spec};
use belt::service::resident::{Client, Operation, Reply};
use belt::storage::CoordinatorStore;
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Stdio};
use std::time::Duration;

fn fixture() -> (super::common::DaemonRoot, Spec) {
    let root = crate::test_tmp::prefixed("belt-boot-").unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let state = root.path().join("parent");
    let worker = root.path().join("worker");
    for dir in [&state, &worker] {
        std::fs::create_dir(dir).unwrap();
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let key = root.path().join("key");
    belt::secrets::key::init(&key).unwrap();
    let mut spec = Spec {
        state_dir: state,
        worker_state_dir: worker,
        worker_id: WorkerId::parse("persistent-local").unwrap(),
        cluster_key_path: key,
        executable: env!("CARGO_BIN_EXE_belt").into(),
        env: BTreeMap::from([
            ("HOME".into(), root.path().display().to_string()),
            (
                "PATH".into(),
                format!(
                    "{}:/usr/bin:/bin",
                    super::common::tool_stubs(root.path()).display()
                ),
            ),
            ("TOKIO_WORKER_THREADS".into(), "2".into()),
            ("GIT_CONFIG_GLOBAL".into(), "/dev/null".into()),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
        ]),
        repo_root: None,
        expected_cluster: None,
        managed_service: None,
    };
    // Instrumented CLI/daemon/supervisor descendants keep the harness's private
    // profile destination (including %p/%m), outside captured inputs and HOME.
    if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
        spec.env.insert(
            "LLVM_PROFILE_FILE".into(),
            profile
                .into_string()
                .expect("coverage profile path is UTF-8"),
        );
    }
    // Every daemon these tests start, directly or through the CLI, owns this
    // state directory; the root stops it when the test ends or panics.
    let root = super::common::DaemonRoot::new(root, &spec.state_dir);
    (root, spec)
}
// Decode only public diagnostic enums. Journal payloads also contain private
// commands, paths and arbitrary remote error messages; never format those.
/// A worker tool path holding only the named host tools, next to the base
/// system directory. A worker measures every native tool found on its path
/// under a short deadline, at startup and on each inspection. A launcher that
/// answers too late only at startup changes the worker identity afterwards,
/// the coordinator excludes the worker, and the task waits for good. The
/// whole host PATH offers many such launchers; these fixtures do not test
/// tool discovery, so they offer none.
fn private_tool_path(root: &std::path::Path, names: &[&str]) -> String {
    let bin = root.join("bin");
    std::fs::create_dir(&bin).unwrap();
    for name in names {
        // belt's own tools are the belt under test's, never a host copy
        if ["fast-worktree", "portool", "task-traffic-controller"].contains(name) {
            std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_belt"), bin.join(name)).unwrap();
            continue;
        }
        let tool = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .map(|dir| dir.join(name))
            .find(|path| path.is_file())
            .unwrap_or_else(|| panic!("{name} must be installed for this fixture"));
        std::os::unix::fs::symlink(std::fs::canonicalize(tool).unwrap(), bin.join(name)).unwrap();
    }
    format!("{}:/bin", bin.display())
}

fn coordinator_event_summary(
    event: &belt::storage::Event,
) -> (
    &str,
    Option<belt::error::ErrorCode>,
    Option<belt::error::BlockedReason>,
) {
    let code = event
        .payload
        .get("code")
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok());
    let reason = event
        .payload
        .get("reason")
        .or_else(|| event.payload.get("blocked_reason"))
        .cloned()
        .and_then(|value| serde_json::from_value(value).ok());
    (&event.kind, code, reason)
}

// Classify fixed server diagnostics without ever printing their arbitrary text.
fn coordinator_refusal_class(event: &belt::storage::Event) -> Option<&'static str> {
    let message = event.payload.get("message")?.as_str()?;
    match message {
        "toolchain_baseline_mismatch" => Some("native_baseline_mismatch"),
        "worker profile identity unavailable" => Some("profile_identity_unavailable"),
        "worker configured profile fingerprint mismatch" => Some("configured_profile_mismatch"),
        "worker profile gained a native observation" => Some("profile_gained_observation"),
        "worker profile native observation changed" => Some("profile_observation_changed"),
        "worker profile executable or context changed" => {
            Some("profile_executable_or_context_changed")
        }
        "worker capabilities changed or unmet: " => Some("profile_report_unavailable"),
        "toolchain registry unavailable" => Some("registry_unavailable"),
        "accepted base profile changed" => Some("accepted_profile_changed"),
        "activated tool identity changed" => Some("activation_changed"),
        "toolchain preparation unavailable" => Some("preparation_unavailable"),
        "proposal worker requirements mismatch" => Some("proposal_requirements_mismatch"),
        _ if message.starts_with("worker capabilities changed or unmet: ") => {
            Some("requirements_unmet")
        }
        _ if message.starts_with("toolchain unavailable: ")
            || message.starts_with("toolchain cannot be served: ") =>
        {
            Some("registry_plan_unavailable")
        }
        _ => None,
    }
}

/// Why the worker refused or failed an attempt before any command ran. Only
/// the event kinds and the typed code and message of the agent's own refusals
/// are printed, never other payloads.
fn diagnose_worker(spec: &Spec) {
    let Ok(store) = belt::storage::WorkerStore::open_read_only(&spec.worker_state_dir) else {
        eprintln!("worker journal readable=false");
        return;
    };
    // The whole journal, a page at a time, without the periodic renewals that
    // would otherwise fill it.
    let mut events = Vec::new();
    let mut after = 0;
    loop {
        let Ok(page) = store.events_after(after, 128) else {
            eprintln!("worker journal readable=false");
            return;
        };
        let Some(last) = page.last() else { break };
        after = last.seq;
        events.extend(
            page.into_iter()
                .filter(|event| event.kind != "lease_renewal_observed"),
        );
        if events.len() > 4096 {
            break;
        }
    }
    let origin = events.first().map_or(0, |event| event.at_ms);
    for event in events.iter().rev().take(96).rev() {
        // The last characters tell two attempts apart; the time is relative
        // to the first event, so a silent wait shows as a gap.
        let attempt = event
            .attempt_id
            .as_deref()
            .and_then(|id| id.get(id.len().saturating_sub(6)..))
            .unwrap_or("-");
        let at = event.at_ms.saturating_sub(origin);
        match event.kind.as_str() {
            "agent_environment_changed" | "agent_prepare_failed" | "agent_spawn_failed" => {
                eprintln!(
                    "worker event: +{at}ms {attempt} {} code={} reason={} message={}",
                    event.kind,
                    event.payload["code"],
                    event.payload["blocked_reason"],
                    event.payload["message"]
                )
            }
            "attempt_state" => eprintln!(
                "worker event: +{at}ms {attempt} attempt_state {}->{}",
                event.payload["from"], event.payload["to"]
            ),
            "agent_setup_unavailable" => eprintln!(
                "worker event: +{at}ms {attempt} {} reason={}",
                event.kind, event.payload["reason"]
            ),
            kind => eprintln!("worker event: +{at}ms {attempt} {kind}"),
        }
    }
}

fn diagnose_coordinator(spec: &Spec) {
    let Ok(store) = CoordinatorStore::open_read_only(&spec.state_dir) else {
        eprintln!("coordinator journal readable=false");
        return;
    };
    let Ok(events) = store.events_after(0, 128) else {
        eprintln!("coordinator journal readable=false");
        return;
    };
    for event in events.iter().rev().take(32).rev() {
        let (kind, code, reason) = coordinator_event_summary(event);
        let refusal = coordinator_refusal_class(event);
        eprintln!("coordinator event: {kind} code={code:?} reason={reason:?} refusal={refusal:?}");
    }
}

#[test]
fn coordinator_timeout_diagnostic_keeps_only_kind_and_typed_codes() {
    let mut event = belt::storage::Event {
        seq: 1,
        run_id: None,
        attempt_id: None,
        attempt_seq: None,
        kind: "submit_deferred".into(),
        at_ms: 0,
        payload: serde_json::json!({"code":"BLOCKED", "reason":"secret_unavailable",
            "message":"PRIVATE_DIAGNOSTIC_SENTINEL", "payload":{"env":"PRIVATE_DIAGNOSTIC_SENTINEL"}}),
    };
    assert_eq!(
        coordinator_event_summary(&event),
        (
            "submit_deferred",
            Some(belt::error::ErrorCode::Blocked),
            Some(belt::error::BlockedReason::SecretUnavailable)
        )
    );
    assert!(
        !format!("{:?}", coordinator_event_summary(&event)).contains("PRIVATE_DIAGNOSTIC_SENTINEL")
    );
    assert_eq!(coordinator_refusal_class(&event), None);
    for (message, expected) in [
        ("toolchain_baseline_mismatch", "native_baseline_mismatch"),
        (
            "worker capabilities changed or unmet: ",
            "profile_report_unavailable",
        ),
        (
            "worker capabilities changed or unmet: PRIVATE_DIAGNOSTIC_SENTINEL",
            "requirements_unmet",
        ),
    ] {
        event.payload["message"] = serde_json::json!(message);
        assert_eq!(coordinator_refusal_class(&event), Some(expected));
        assert!(!format!("{:?}", coordinator_refusal_class(&event))
            .contains("PRIVATE_DIAGNOSTIC_SENTINEL"));
    }
    event.payload = serde_json::json!({"code":"PRIVATE_DIAGNOSTIC_SENTINEL", "reason":"PRIVATE_DIAGNOSTIC_SENTINEL"});
    assert_eq!(
        coordinator_event_summary(&event),
        ("submit_deferred", None, None)
    );
}

// Private fixture metadata only: never dump argv, env, paths, journal payloads,
// or arbitrary parse errors. Cap reads even when a child leaves malformed files.
pub(super) fn diagnose_attempt(spec: &Spec, attempt: &belt::ids::AttemptId) {
    use belt::supervisor::spec::{command_id, SuperviseSpec};
    use task_traffic_controller::managed::Sidecar;
    fn read_json<T: serde::de::DeserializeOwned>(path: &std::path::Path) -> Option<T> {
        let file = std::fs::File::open(path).ok()?;
        if file.metadata().ok()?.len() > 256 * 1024 {
            return None;
        }
        serde_json::from_reader(file.take(256 * 1024)).ok()
    }
    let dir = spec
        .worker_state_dir
        .join("attempts")
        .join(attempt.as_str());
    let input = dir.join("supervise.json");
    let Some(supervise) = read_json::<SuperviseSpec>(&input) else {
        eprintln!("supervisor spec exists={} readable=false", input.exists());
        return;
    };
    let traffic = &supervise.traffic_state_dir;
    let ledger_path = traffic.join("ledger.json");
    let ledger = read_json::<serde_json::Value>(&ledger_path);
    eprintln!(
        "private TTC ledger exists={} readable={} entries={:?}",
        ledger_path.exists(),
        ledger.is_some(),
        ledger
            .as_ref()
            .and_then(|l| l.get("entries_v2").or_else(|| l.get("entries")))
            .and_then(|e| e.as_array())
            .map(Vec::len)
    );
    for index in 0..supervise.nodes.len().min(8) {
        let id = command_id(attempt, index);
        let sidecar_path = traffic.join("managed").join(format!("{id}.json"));
        let sidecar = read_json::<Sidecar>(&sidecar_path);
        eprintln!(
            "private TTC node={index} pipe_exists={} lease_exists={} sidecar_exists={} readable={}",
            belt::supervisor::spool::logs_dir(&supervise.spool_dir(), attempt)
                .join(format!("node-{index}.pipe"))
                .exists(),
            traffic.join("leases").join(format!("{id}.lock")).exists(),
            sidecar_path.exists(),
            sidecar.is_some()
        );
        if let Some(sc) = sidecar {
            eprintln!(
                "private TTC phase={:?} owner_pid={} child_pid={:?} terminal={} descendants={}",
                sc.phase,
                sc.owner_pid,
                sc.child.map(|c| c.pid),
                sc.terminal.is_some(),
                sc.descendants.len()
            );
        }
    }
}
async fn shutdown(client: &Client) {
    assert!(matches!(
        client.request(Operation::Shutdown).await.unwrap(),
        Reply::Stopping
    ));
    let state = client.socket_path().parent().unwrap().parent().unwrap();
    crate::common::wait_owner_released(state).await;
}
fn load(spec: &Spec) -> Client {
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    Client::load(&spec.state_dir, store.cluster_id().clone()).unwrap()
}

#[test]
#[ignore = "invoked as a dedicated launcher subprocess by the process regression"]
fn launcher_process() {
    let mut bytes = Vec::new();
    std::io::stdin().read_to_end(&mut bytes).unwrap();
    let spec: Spec = serde_json::from_slice(&bytes).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(ensure(spec)).unwrap();
    // Runtime teardown and launcher exit must leave the owner running.
}

#[test]
#[ignore = "invoked as a dedicated panicking subprocess by the cleanup regression"]
fn panicking_fixture_process() {
    let mut record = String::new();
    std::io::stdin().read_to_string(&mut record).unwrap();
    let (_root, spec) = fixture();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (pid, start) = rt.block_on(async {
        let client = ensure(spec).await.unwrap();
        let pid = super::common::listener_pid(client.socket_path())
            .await
            .unwrap();
        (pid, super::common::identity_of(pid).unwrap())
    });
    std::fs::write(record.trim(), format!("{pid}\n{start}")).unwrap();
    // The test body fails before any explicit shutdown, as a failed assert does.
    panic!("fixture test failed with a live owner");
}

/// The task-traffic-controller scope of a worker started from `env`.
fn worker_traffic(env: &BTreeMap<String, String>) -> belt::config::traffic::Scope {
    belt::config::traffic::resolve(env).unwrap()
}

#[tokio::test]
async fn panicking_fixture_test_leaves_no_owner_process() {
    let dir = crate::test_tmp::tempdir().unwrap();
    let record = dir.path().join("owner");
    let mut helper = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "bootstrap::panicking_fixture_process",
            "--ignored",
            "--nocapture",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    helper
        .stdin
        .take()
        .unwrap()
        .write_all(record.to_str().unwrap().as_bytes())
        .unwrap();
    let output = tokio::task::spawn_blocking(move || helper.wait_with_output().unwrap())
        .await
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(
        stderr.contains("fixture test failed with a live owner"),
        "{stderr}"
    );
    let text = std::fs::read_to_string(&record).unwrap();
    let (pid, start) = text.split_once('\n').unwrap();
    let pid: u32 = pid.parse().unwrap();
    assert!(pid > 1);
    // The fixture root stopped the owner before the helper process ended.
    assert_ne!(
        belt::platform::process_start_identity(pid),
        belt::platform::StartIdentity::Identity(start.to_string())
    );
}

#[tokio::test]
async fn owner_survives_launcher_exit_and_rotation_reconnects() {
    let (_root, spec) = fixture();
    let mut launcher = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "bootstrap::launcher_process",
            "--ignored",
            "--nocapture",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    launcher
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(&spec).unwrap())
        .unwrap();
    let output = tokio::task::spawn_blocking(move || launcher.wait_with_output().unwrap())
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let client = load(&spec);
    let epoch = match client.request(Operation::Ping).await.unwrap() {
        Reply::Ready { epoch } => epoch,
        other => panic!("{other:?}"),
    };
    shutdown(&client).await;
    let mut again = spec.clone();
    again.expected_cluster = Some(client.cluster_id().clone());
    let fresh = ensure(again).await.unwrap();
    assert!(
        matches!(fresh.request(Operation::Ping).await.unwrap(), Reply::Ready { epoch: e } if e != epoch)
    );
    assert!(client.request(Operation::Ping).await.is_err());
    assert_eq!(fresh.cluster_id(), client.cluster_id());
    shutdown(&fresh).await;
}

#[tokio::test]
async fn concurrent_startup_has_one_owner_and_foreign_cluster_is_refused() {
    let (_root, spec) = fixture();
    let mut joins = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let copy = spec.clone();
        joins.spawn(ensure(copy));
    }
    let mut clients = Vec::new();
    while let Some(result) = joins.join_next().await {
        clients.push(result.unwrap().unwrap());
    }
    let first = clients.first().unwrap();
    let before = first.request(Operation::Ping).await.unwrap();
    for client in &clients {
        assert_eq!(client.cluster_id(), first.cluster_id());
        assert_eq!(
            serde_json::to_value(client.request(Operation::Ping).await.unwrap()).unwrap(),
            serde_json::to_value(&before).unwrap()
        );
    }
    let mut foreign = spec.clone();
    foreign.expected_cluster = Some(ClusterId::generate());
    assert!(ensure(foreign)
        .await
        .err()
        .unwrap()
        .to_string()
        .contains("foreign"));
    shutdown(first).await;
}

#[tokio::test]
async fn unsafe_keys_and_tokens_are_rejected_without_changing_files() {
    let (_root, spec) = fixture();
    std::fs::set_permissions(
        &spec.cluster_key_path,
        std::fs::Permissions::from_mode(0o644),
    )
    .unwrap();
    assert!(ensure(spec.clone()).await.is_err());
    assert!(!spec.state_dir.join("coordinator.db").exists());
    std::fs::set_permissions(
        &spec.cluster_key_path,
        std::fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    let key = std::fs::read(&spec.cluster_key_path).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&spec.cluster_key_path)
        .unwrap()
        .set_len(1 << 34)
        .unwrap();
    assert!(ensure(spec.clone())
        .await
        .err()
        .unwrap()
        .to_string()
        .contains("exceeds"));
    assert!(!spec.state_dir.join("coordinator.db").exists());
    std::fs::write(&spec.cluster_key_path, key).unwrap();
    let client = ensure(spec.clone()).await.unwrap();
    let token = client.socket_path().parent().unwrap().join("owner.token");
    let original = std::fs::read(&token).unwrap();
    std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(Client::load(&spec.state_dir, client.cluster_id().clone()).is_err());
    std::fs::set_permissions(&token, std::fs::Permissions::from_mode(0o600)).unwrap();
    let alias = token.with_extension("alias");
    std::fs::hard_link(&token, &alias).unwrap();
    assert!(Client::load(&spec.state_dir, client.cluster_id().clone()).is_err());
    std::fs::remove_file(alias).unwrap();
    let saved = token.with_extension("saved");
    std::fs::rename(&token, &saved).unwrap();
    std::os::unix::fs::symlink(&saved, &token).unwrap();
    assert!(Client::load(&spec.state_dir, client.cluster_id().clone()).is_err());
    std::fs::remove_file(&token).unwrap();
    std::fs::rename(saved, &token).unwrap();
    std::fs::write(&token, "bad-token").unwrap();
    assert!(Client::load(&spec.state_dir, client.cluster_id().clone()).is_err());
    std::fs::write(&token, original).unwrap();
    shutdown(&client).await;
}

#[tokio::test]
async fn retained_input_is_private_idempotent_and_restarts_through_shared_argv() {
    use belt::service::bootstrap::{daemon_argv, write_input};
    let (root, spec) = fixture();
    let input = root.path().join("resident.json");
    let managed = write_input(&input, &spec).unwrap();
    let same = write_input(&input, &spec).unwrap();
    assert_eq!(
        (managed.device, managed.inode, &managed.sha256),
        (same.device, same.inode, &same.sha256)
    );
    assert_eq!(
        std::fs::metadata(&input).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let mut changed = spec.clone();
    changed.worker_id = WorkerId::parse("different").unwrap();
    assert!(write_input(&input, &changed).is_err());
    let mut previous = None;
    for _ in 0..2 {
        let mut child = tokio::process::Command::new(&spec.executable)
            .args(daemon_argv(&input).unwrap())
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let client = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                assert!(child.try_wait().unwrap().is_none(), "daemon exited early");
                if let Ok(store) = CoordinatorStore::open_read_only(&spec.state_dir) {
                    if let Ok(client) = Client::load(&spec.state_dir, store.cluster_id().clone()) {
                        if matches!(
                            client.request(Operation::Ping).await,
                            Ok(Reply::Ready { .. })
                        ) {
                            break client;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            std::fs::read_to_string(spec.worker_state_dir.join("boot_id")).unwrap(),
            belt::platform::boot_id().unwrap()
        );
        let worker = belt::storage::WorkerStore::open_read_only(&spec.worker_state_dir).unwrap();
        assert_eq!(worker.worker_id(), &spec.worker_id);
        let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
        if let Some(epoch) = previous {
            assert_ne!(store.epoch(), epoch);
        }
        previous = Some(store.epoch());
        shutdown(&client).await;
        assert!(child.wait().await.unwrap().success());
        assert!(input.exists());
    }
    std::fs::set_permissions(&input, std::fs::Permissions::from_mode(0o644)).unwrap();
    let failed = tokio::process::Command::new(&spec.executable)
        .args(daemon_argv(&input).unwrap())
        .stdin(Stdio::null())
        .output()
        .await
        .unwrap();
    assert!(!failed.status.success());
    assert!(write_input(&input, &spec).is_err());
}

#[tokio::test]
async fn failed_child_and_interrupted_startup_do_not_keep_startup_lock() {
    let (root, spec) = fixture();
    // System utilities may be symlinks, rejected before startup by the private
    // executable checks. Exercise an actual failed child on every platform.
    let executable = root.path().join("failed-child");
    let started = root.path().join("failed-child-started");
    std::fs::write(
        &executable,
        "#!/bin/sh\n: > \"$BOOTSTRAP_FAILED_MARKER\"\nexit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut failed = spec.clone();
    failed.executable = executable;
    failed.env.insert(
        "BOOTSTRAP_FAILED_MARKER".into(),
        started.to_str().unwrap().into(),
    );
    let error = ensure(failed).await.err().expect("child must fail startup");
    assert!(started.exists(), "failed child did not start: {error:#}");
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(spec.state_dir.join("startup.lock"))
        .unwrap();
    lock.lock().unwrap();
    let waiting = tokio::spawn(ensure(spec.clone()));
    tokio::time::sleep(Duration::from_millis(80)).await;
    waiting.abort();
    assert!(waiting.await.err().unwrap().is_cancelled());
    lock.unlock().unwrap();
    let client = ensure(spec).await.unwrap();
    shutdown(&client).await;
}

/// What a prepared template leaves under the worker state: directories
/// without write permission, which a plain recursive removal cannot empty.
fn seal_template(worker: &std::path::Path) -> std::path::PathBuf {
    let template = worker.join("setup/templates/sha256-sealed");
    std::fs::create_dir_all(template.join("tree")).unwrap();
    std::fs::write(template.join("tree/prepared.txt"), b"x").unwrap();
    for dir in [template.join("tree"), template.clone()] {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    }
    template
}

#[tokio::test]
async fn failed_bootstrap_leaves_no_fixture_directory() {
    let (root, spec) = fixture();
    let path = root.path().to_path_buf();
    assert!(path.starts_with(crate::test_tmp::root()));
    let executable = root.path().join("failed-child");
    std::fs::write(&executable, "#!/bin/sh\nexit 1\n").unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut failed = spec.clone();
    failed.executable = executable;
    ensure(failed).await.err().expect("child must fail startup");
    seal_template(&spec.worker_state_dir);
    drop(root);
    assert!(!path.exists(), "the failed fixture left {path:?}");
}

#[tokio::test]
async fn stopped_owner_with_sealed_templates_leaves_no_fixture_directory() {
    let (root, spec) = fixture();
    let path = root.path().to_path_buf();
    let client = ensure(spec.clone()).await.unwrap();
    client.request(Operation::Ping).await.unwrap();
    // The owner and its worker are running and have written their state.
    assert!(spec.worker_state_dir.join("worker.db").exists());
    seal_template(&spec.worker_state_dir);
    // No explicit shutdown: the root stops the owner, then removes everything.
    drop(root);
    assert!(!path.exists(), "the stopped fixture left {path:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_queries_cli_configured_fixture_does_not_advance_epoch() {
    use belt::ids::{RunId, TaskId};
    use serde_json::json;
    let (root, spec) = fixture();
    let run = RunId::generate();
    let task = TaskId::generate();
    {
        let owner = CoordinatorStore::open(&spec.state_dir, 1).unwrap();
        owner
            .create_run(&run, None, None, &json!({"env":"PRIVATE_PAYLOAD"}), 1)
            .unwrap();
        owner
            .create_task(&task, &run, &json!({"argv":["PRIVATE_PAYLOAD"]}), 1)
            .unwrap();
        owner.close_run(&run, 2).unwrap();
    }
    let dir = root.path().join(".config/belt");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    belt::service::bootstrap::write_input(&dir.join("coordinator.json"), &spec).unwrap();
    // Simulate v3 with durable rows and no owner, removing later indexes and
    // feature markers as well as tables so every migration can run again.
    let db = rusqlite::Connection::open(spec.state_dir.join("coordinator.db")).unwrap();
    db.execute_batch(
        "DROP TRIGGER collection_closed_insert; DROP TRIGGER collection_closed_update; DROP TRIGGER collection_closed_delete; DROP INDEX attempt_uncollected; DROP INDEX attempt_live_log; ALTER TABLE attempt DROP COLUMN collection_closed; DROP INDEX task_duration_key; DROP INDEX event_unowned; DROP INDEX run_source; DROP INDEX run_secret_bundle; DROP INDEX run_pruning; DROP INDEX placement_task; DROP INDEX matrix_group_run; DROP INDEX matrix_permit_group; DROP TRIGGER event_no_delete; CREATE TRIGGER event_no_delete BEFORE DELETE ON event BEGIN SELECT RAISE(ABORT, 'event journal is append-only'); END; CREATE TRIGGER retire_tombstone_no_delete BEFORE DELETE ON retire_tombstone BEGIN SELECT RAISE(ABORT, 'retire tombstones are kept for the life of the cluster'); END; DROP TRIGGER result_gc_ref_insert; DROP TABLE result_gc_ref; DROP TABLE result_delete_claim; DROP TABLE result_gc_clock; DROP INDEX attempt_task_key; DROP TABLE collection_log; DROP TRIGGER task_inherit_cancel; DROP TRIGGER task_keep_cancel; DROP TRIGGER attempt_cancel_gate; DROP TRIGGER run_inherit_control_revision; DROP TABLE run_cancel_intent; DROP TABLE control_request; ALTER TABLE run DROP COLUMN control_revision; ALTER TABLE task DROP COLUMN min_generation; ALTER TABLE task DROP COLUMN authorization_revision; DROP INDEX task_run_key; DROP INDEX event_task_waiting; DROP INDEX placement_unacked; DROP INDEX attempt_worker_live; DROP TABLE worker_identity; DROP TABLE worker_identity_tombstone; DROP TABLE ci_test_timing; DROP TABLE identity_retired_notice; DROP TABLE removed_member; ALTER TABLE placement DROP COLUMN submit_sends; ALTER TABLE run DROP COLUMN pruning_at_ms; DROP INDEX event_run; DROP TRIGGER event_no_delete; CREATE TRIGGER event_no_delete BEFORE DELETE ON event BEGIN SELECT RAISE(ABORT, 'event journal is append-only'); END; DROP TABLE workflow_upload_inflight; DROP TABLE workflow_download; DROP TABLE workflow_artifact; DROP TABLE ci_driver_transition; DROP TRIGGER matrix_attempt_ended; DROP INDEX matrix_permit_held; DELETE FROM schema_meta WHERE key IN ('execution_requirements_v1','frozen_toolchains_v1'); UPDATE schema_meta SET value='3' WHERE key='schema_version';",
    )
    .unwrap();
    let old_epoch: i64 = db
        .query_row("SELECT epoch FROM coordinator_state", [], |r| r.get(0))
        .unwrap();
    drop(db);
    for args in [
        vec!["--json", "ls"],
        vec!["--json", "show", run.as_str()],
        vec!["--json", "show", task.as_str()],
    ] {
        let output = Command::new(&spec.executable)
            .args(args)
            .current_dir(root.path())
            .env_clear()
            .envs(
                std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)),
            )
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(output.stderr.is_empty());
    }
    assert!(
        !spec.state_dir.join("parent").exists(),
        "read-only CLI started owner IPC"
    );
    assert!(
        !spec.state_dir.join("startup.lock").exists(),
        "read-only CLI entered bootstrap"
    );
    let db = rusqlite::Connection::open_with_flags(
        spec.state_dir.join("coordinator.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    assert_eq!(
        db.query_row("SELECT epoch FROM coordinator_state", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        old_epoch
    );
    assert_eq!(
        db.query_row(
            "SELECT value FROM schema_meta WHERE key='schema_version'",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "3"
    );
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM sqlite_master WHERE name='task_run_key'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    drop(db);
    let client = ensure(spec.clone()).await.unwrap();
    let epoch = CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .epoch();
    for args in [
        vec!["--json", "ls", "--limit", "1"],
        vec!["--json", "show", run.as_str()],
        vec!["--json", "show", task.as_str()],
    ] {
        let output = Command::new(&spec.executable)
            .args(args)
            .current_dir(root.path())
            .env_clear()
            .envs(
                std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)),
            )
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(output.stderr.is_empty());
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(!text.contains("PRIVATE_PAYLOAD"));
        let value: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["ok"], true);
    }
    for (id, code) in [
        ("invalid".to_string(), 2),
        (RunId::generate().to_string(), 73),
    ] {
        let output = Command::new(&spec.executable)
            .args(["--json", "show", &id])
            .current_dir(root.path())
            .env_clear()
            .envs(
                std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)),
            )
            .envs(&spec.env)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(code));
        assert!(output.stderr.is_empty());
    }
    assert_eq!(
        CoordinatorStore::open_read_only(&spec.state_dir)
            .unwrap()
            .epoch(),
        epoch
    );
    shutdown(&client).await;
}

#[tokio::test]
async fn readonly_queries_refuse_foreign_cluster_and_unsafe_key_without_owner() {
    let (_root, mut spec) = fixture();
    let epoch = {
        let owner = CoordinatorStore::open(&spec.state_dir, 1).unwrap();
        owner.epoch()
    };
    spec.expected_cluster = Some(ClusterId::generate());
    assert!(belt::service::query::Reader::open(spec.clone())
        .await
        .is_err());
    spec.expected_cluster = None;
    std::fs::set_permissions(
        &spec.cluster_key_path,
        std::fs::Permissions::from_mode(0o644),
    )
    .unwrap();
    assert!(belt::service::query::Reader::open(spec.clone())
        .await
        .is_err());
    assert_eq!(
        CoordinatorStore::open_read_only(&spec.state_dir)
            .unwrap()
            .epoch(),
        epoch
    );
    assert!(!spec.state_dir.join("startup.lock").exists());
    assert!(!spec.state_dir.join("parent").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn configured_cli_submit_captures_worktree_and_secrets_then_outlives_caller() {
    use belt::ids::TaskId;
    use belt::service::bootstrap::write_input;
    let (root, mut spec) = fixture();
    let repo = root.path().join("repo");
    std::fs::create_dir(&repo).unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(
                std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)),
            )
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    git(&["init", "-q"]);
    git(&["config", "user.email", "fixture@example.invalid"]);
    git(&["config", "user.name", "Fixture"]);
    std::fs::write(repo.join("input.txt"), "committed").unwrap();
    std::fs::write(repo.join(".gitignore"), "private.env\n").unwrap();
    std::fs::write(
        repo.join(".belt.toml"),
        "schema_version = 1\n[source]\nsecret_files = [{ glob = 'private.env', required = true }]\n",
    )
    .unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "fixture"]);
    std::fs::write(repo.join("input.txt"), "dirty-snapshot").unwrap();
    let secret = "fixture-secret-value-abcdefghijkl";
    std::fs::write(repo.join("private.env"), format!("TOKEN={secret}\n")).unwrap();
    spec.env.insert(
        "PATH".into(),
        private_tool_path(root.path(), &["git", "fast-worktree", "wc"]),
    );
    let configdir = root.path().join(".config/belt");
    std::fs::create_dir_all(&configdir).unwrap();
    std::fs::set_permissions(&configdir, std::fs::Permissions::from_mode(0o700)).unwrap();
    write_input(&configdir.join("coordinator.json"), &spec).unwrap();
    start_resident(&spec).await;
    let output=tokio::process::Command::new(&spec.executable).args(["--json","submit","--","/bin/sh","-c","set -e; sleep 1; test \"$(cat input.txt)\" = dirty-snapshot; test \"$(wc -c <private.env)\" -eq 40; cat private.env"])
        .current_dir(&repo).env_clear().envs(std::env::var_os("LLVM_PROFILE_FILE").map(|profile|("LLVM_PROFILE_FILE",profile))).envs(&spec.env).output().await.unwrap();
    assert!(
        output.status.success(),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["result"]["state"], "coordinator_accepted");
    assert!(!String::from_utf8_lossy(&output.stdout).contains(secret));
    let task = TaskId::parse(value["result"]["task_id"].as_str().unwrap()).unwrap();
    let second = tokio::process::Command::new(&spec.executable)
        .args(["--json", "submit", "--", "/usr/bin/true"])
        .current_dir(&repo)
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)))
        .envs(&spec.env)
        .output()
        .await
        .unwrap();
    assert!(
        second.status.success(),
        "{}",
        String::from_utf8_lossy(&second.stdout)
    );
    let second: serde_json::Value = serde_json::from_slice(&second.stdout).unwrap();
    assert_eq!(
        second["result"]["source_id"], value["result"]["source_id"],
        "same immutable input must be reusable"
    );
    let second_task = TaskId::parse(second["result"]["task_id"].as_str().unwrap()).unwrap();
    std::fs::write(repo.join("input.txt"), "changed-after-caller-exit").unwrap();
    std::fs::write(repo.join("private.env"), "changed-after-capture").unwrap();
    let client = load(&spec);
    let attempts = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Reply::Task { attempts } = client
                .request(Operation::Task {
                    task_id: task.clone(),
                })
                .await
                .unwrap()
            {
                if attempts
                    .iter()
                    .any(|a| a.state == belt::state::AttemptState::Terminal)
                {
                    break attempts;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    let attempts = match attempts {
        Ok(attempts) => attempts,
        Err(error) => {
            let snapshot = client
                .request(Operation::Task {
                    task_id: task.clone(),
                })
                .await;
            eprintln!("timed out task snapshot: {snapshot:?}");
            diagnose_coordinator(&spec);
            if let Ok(Reply::Task { attempts }) = &snapshot {
                let worker =
                    belt::storage::WorkerStore::open_read_only(&spec.worker_state_dir).unwrap();
                for a in attempts.iter().take(8) {
                    diagnose_attempt(&spec, &a.attempt_id);
                    eprintln!(
                        "worker launch intents={:?}",
                        worker.launches(&a.attempt_id).map(|l| l.len())
                    );
                    if let Some(rec) = worker.get(&a.attempt_id).unwrap() {
                        eprintln!("worker state: {:?}", rec.state);
                    }
                    for event in worker.events_of_attempt(&a.attempt_id, 30).unwrap() {
                        eprintln!("worker event: {}", event.kind);
                    }
                }
            }
            shutdown(&client).await;
            panic!("terminal timeout: {error}");
        }
    };
    if attempts.len() != 1
        || attempts[0].termination.as_ref().map(|end| end.outcome())
            != Some(belt::state::Outcome::Succeeded)
    {
        let worker = belt::storage::WorkerStore::open_read_only(&spec.worker_state_dir);
        for attempt in attempts.iter().take(8) {
            diagnose_attempt(&spec, &attempt.attempt_id);
            if let Ok(worker) = &worker {
                if let Ok(Some(record)) = worker.get(&attempt.attempt_id) {
                    eprintln!("terminal fixture worker state: {:?}", record.state);
                }
                if let Ok(events) = worker.events_of_attempt(&attempt.attempt_id, 30) {
                    for event in events {
                        eprintln!("terminal fixture worker event: {}", event.kind);
                    }
                }
            }
        }
        // Drain the private owner before reporting terminal preparation or
        // execution failures, just as the timeout branch does.
        shutdown(&client).await;
        panic!("submitted fixture did not succeed: {attempts:?}");
    }
    let attempt_dir = spec
        .worker_state_dir
        .join("attempts")
        .join(attempts[0].attempt_id.as_str());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if !attempt_dir.join("workspace.json").exists()
                && !attempt_dir.join("supervise.json").exists()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let results = belt::results::ResultStore::open(&spec.state_dir.join("results")).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if results
                .read_result(&attempts[0].attempt_id)
                .unwrap()
                .is_some()
                && results
                    .log_len(&attempts[0].attempt_id, belt::wire::LogStream::Stdout)
                    .unwrap()
                    > 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let log = results
        .read_log(&attempts[0].attempt_id, belt::wire::LogStream::Stdout)
        .unwrap();
    assert!(!String::from_utf8_lossy(&log).contains(secret));
    assert!(
        !log.is_empty(),
        "collected masked stdout must survive workspace cleanup"
    );
    let sources = open_sources(&spec.state_dir);
    let id = belt::ids::RunId::parse(value["result"]["run_id"].as_str().unwrap()).unwrap();
    let ci = sources.source_of_run(&id).unwrap().unwrap();
    let manifest = sources.manifest(&ci).unwrap().unwrap();
    assert!(!manifest
        .object_manifest
        .entries
        .iter()
        .any(|e| e.path.0 == b"private.env"));
    assert_eq!(manifest.secret_files.len(), 1);
    let vault = belt::secrets::vault::Vault::open(&spec.state_dir).unwrap();
    let key = belt::secrets::key::load(&spec.cluster_key_path).unwrap();
    assert!(vault.has(&id));
    assert_eq!(
        vault.load(&id, &manifest.secret_files, &key).unwrap().files[0]
            .content
            .0,
        format!("TOKEN={secret}\n").as_bytes()
    );
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Reply::Task { attempts } = client
                .request(Operation::Task {
                    task_id: second_task.clone(),
                })
                .await
                .unwrap()
            {
                if let Some(a) = attempts
                    .iter()
                    .find(|a| a.state == belt::state::AttemptState::Terminal)
                {
                    if a.termination.as_ref().unwrap().outcome() != belt::state::Outcome::Succeeded
                    {
                        eprintln!("second attempt: {a:?}");
                        let worker =
                            belt::storage::WorkerStore::open_read_only(&spec.worker_state_dir)
                                .unwrap();
                        for event in worker.events_of_attempt(&a.attempt_id, 40).unwrap() {
                            eprintln!(
                                "second event {}: code={:?} message={:?}",
                                event.kind,
                                event.payload.get("code"),
                                event.payload.get("message")
                            );
                        }
                        eprintln!(
                            "second result: {:?}",
                            worker.get_result(&a.attempt_id).unwrap()
                        );
                        shutdown(&client).await;
                        panic!("same-source second attempt failed");
                    }
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    // Same-run retry must use the retained run bundle after the file changes.
    let target = belt::service::completion::Target::Task(task.clone());
    let accepted = client
        .request(Operation::Retry {
            target: target.clone(),
            expected_control_revision: 0,
            request_id: "retained-secret".into(),
        })
        .await
        .unwrap();
    assert!(
        matches!(accepted, Reply::RetryAccepted { .. }),
        "{accepted:?}"
    );
    let (_sender, mut signals) = tokio::sync::mpsc::unbounded_channel();
    let report = tokio::time::timeout(
        Duration::from_secs(30),
        belt::service::control::wait(&spec, target.clone(), &mut signals),
    )
    .await
    .unwrap()
    .unwrap();
    if report.cli_exit_code != 0 {
        eprintln!("retained retry snapshot: {:?}", report.snapshot);
        if let Ok(Reply::Task { attempts }) = client
            .request(Operation::Task {
                task_id: task.clone(),
            })
            .await
        {
            let worker =
                belt::storage::WorkerStore::open_read_only(&spec.worker_state_dir).unwrap();
            for attempt in attempts.iter().take(8) {
                diagnose_attempt(&spec, &attempt.attempt_id);
                for event in worker.events_of_attempt(&attempt.attempt_id, 30).unwrap() {
                    eprintln!(
                        "retry event: {} code={:?}",
                        event.kind,
                        event.payload.get("code")
                    );
                }
            }
        }
        shutdown(&client).await;
        panic!("retained retry failed");
    }
    vault.erase(&id).unwrap();
    let unavailable = client
        .request(Operation::Retry {
            target,
            expected_control_revision: 1,
            request_id: "erased-secret".into(),
        })
        .await
        .unwrap();
    let Reply::ControlError { error } = unavailable else {
        panic!("{unavailable:?}")
    };
    assert_eq!(
        error.blocked_reason,
        Some(belt::error::BlockedReason::SecretUnavailable)
    );
    let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    assert_eq!(owner.attempts_of_task(&task).unwrap().len(), 2);
    assert_eq!(
        owner
            .completion(belt::service::completion::Target::Run(id.clone()))
            .unwrap()
            .control_revision,
        1
    );
    drop(owner);
    let count_runs = || {
        let db = rusqlite::Connection::open_with_flags(
            spec.state_dir.join("coordinator.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        db.query_row("SELECT COUNT(*) FROM run", [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    let before = count_runs();
    std::fs::remove_file(repo.join("private.env")).unwrap();
    let failed = tokio::process::Command::new(&spec.executable)
        .args(["--json", "submit", "--", "/usr/bin/true"])
        .current_dir(&repo)
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)))
        .envs(&spec.env)
        .output()
        .await
        .unwrap();
    assert!(!failed.status.success());
    let error: serde_json::Value = serde_json::from_slice(&failed.stdout).unwrap();
    assert_eq!(error["ok"], false);
    assert_eq!(count_runs(), before, "failed capture dispatched a run");
    shutdown(&client).await;
}

#[test]
fn command_capture_directory_is_bound_once_and_source_view_reuses_it() {
    use belt::service::{context::Context, input};
    let (root, spec) = fixture();
    let dir = root.path().join("directory");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("input"), "first immutable input").unwrap();
    std::fs::write(dir.join("ignored.txt"), "excluded by directory policy").unwrap();
    std::fs::write(
        dir.join(".belt.toml"),
        "schema_version=1\n[[outputs]]\nname='report'\npaths=['report.txt']\n[source]\nexclude=['ignored.txt']\n",
    ).unwrap();
    let mut context = Context::load(spec.env.clone(), dir.clone(), spec).unwrap();
    assert!(context.repo_root.is_none());
    assert_eq!(context.config.outputs.len(), 1);
    let run = belt::ids::RunId::generate();
    // A capture for a plan draft goes into the draft's own store and has no
    // owner row, there or in the parent (spec 25.4 (b), (xiii)); the capture
    // of a submission writes the row of its run, once.
    let draft = root.path().join("draft");
    std::fs::create_dir(&draft).unwrap();
    std::fs::set_permissions(&draft, std::fs::Permissions::from_mode(0o700)).unwrap();
    input::capture_into(&context, &belt::ids::RunId::generate(), None, None, &draft).unwrap();
    assert!(open_sources(&draft).capture_owners().unwrap().is_empty());
    assert!(belt::source::retention::inspect_owners(context.state_dir())
        .unwrap()
        .is_none_or(|owners| owners.is_empty()));
    let first = input::capture(&context, &run, None, None).unwrap();
    let owners = open_sources(context.state_dir()).capture_owners().unwrap();
    assert_eq!(owners.len(), 1);
    assert!(owners[0].run == run.as_str() && !owners[0].given_up);
    assert!(!first
        .manifest
        .object_manifest
        .entries
        .iter()
        .any(|entry| entry.path.0 == b"ignored.txt"));
    std::fs::write(dir.join("input"), "later content").unwrap();
    let second = input::capture(&context, &run, None, None).unwrap();
    assert_eq!(first.manifest.source_id, second.manifest.source_id);
    assert_eq!(
        open_sources(context.state_dir())
            .capture_owners()
            .unwrap()
            .len(),
        1
    );
    let view = root.path().join("view");
    input::source_view(&context, &run, &view).unwrap();
    assert_eq!(
        std::fs::read_to_string(view.join("input")).unwrap(),
        "first immutable input"
    );
    assert_eq!(
        std::fs::read_to_string(dir.join("input")).unwrap(),
        "later content"
    );
    assert!(
        !context.state_dir().join("coordinator.db").exists(),
        "capture took writable owner state"
    );
    assert!(input::capture(&context, &belt::ids::RunId::generate(), Some("HEAD"), None).is_err());
    context.config.source_mode.value = belt::config::model::SourceMode::Commit;
    assert!(input::capture(&context, &belt::ids::RunId::generate(), None, None).is_err());
    let mut invalid_env = context.env.clone();
    invalid_env.insert(
        "GIT_DIR".into(),
        root.path().join("absent-git-dir").display().to_string(),
    );
    assert!(
        Context::load(invalid_env, dir, context.bootstrap.clone()).is_err(),
        "invalid Git context must not become a directory snapshot"
    );
    // The owner gives up: the row stays, for the resident, and says so.
    input::give_up(context.state_dir(), &run);
    let owners = open_sources(context.state_dir()).capture_owners().unwrap();
    assert!(owners.len() == 1 && owners[0].given_up);
}

#[test]
fn uninitialized_submit_is_typed_without_creating_config_or_state() {
    let root = crate::test_tmp::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_belt"))
        .args(["--json", "submit", "--", "true"])
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)))
        .env("HOME", root.path())
        .env("PATH", "/usr/bin:/bin")
        .current_dir(root.path())
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stderr.is_empty());
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["error"]["code"], "NOT_FOUND");
    assert!(value["error"]["message"].as_str().unwrap().contains("init"));
    assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
}

#[test]
fn command_commit_capture_requires_and_preserves_explicit_revision() {
    use belt::service::{context::Context, input};
    let (root, spec) = fixture();
    let repo = root.path().join("commit-repo");
    std::fs::create_dir(&repo).unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(
                std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)),
            )
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    git(&["init", "-q"]);
    git(&["config", "user.name", "Fixture"]);
    git(&["config", "user.email", "fixture@example.invalid"]);
    std::fs::write(repo.join("input"), "explicit old revision").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "first"]);
    let old = git(&["rev-parse", "HEAD"]).trim().to_string();
    std::fs::write(repo.join("input"), "new HEAD").unwrap();
    git(&["commit", "-qam", "second"]);
    std::fs::write(repo.join("input"), "dirty worktree").unwrap();
    let mut context = Context::load(spec.env.clone(), repo.clone(), spec).unwrap();
    context.config.source_mode.value = belt::config::model::SourceMode::Commit;
    assert!(input::capture(&context, &belt::ids::RunId::generate(), None, None).is_err());
    let run = belt::ids::RunId::generate();
    let captured = input::capture(&context, &run, Some(&old), None).unwrap();
    assert_eq!(
        captured.manifest.original_head.as_deref(),
        Some(old.as_str())
    );
    let view = root.path().join("commit-view");
    input::source_view(&context, &run, &view).unwrap();
    assert_eq!(
        std::fs::read_to_string(view.join("input")).unwrap(),
        "explicit old revision"
    );
    assert_eq!(
        std::fs::read_to_string(repo.join("input")).unwrap(),
        "dirty worktree"
    );
}

/// Opens the source store of a state directory a daemon is running on. The open
/// is nonblocking by design and the daemon takes the exclusive source guard for
/// its retention passes, so a test that looks at the store while the daemon is
/// up sees a transient `WouldBlock`; only a guard that stays held fails it.
fn open_sources(state: &std::path::Path) -> belt::source::SourceStore {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match belt::source::SourceStore::open(state) {
            Err(error)
                if std::time::Instant::now() < deadline
                    && error.chain().any(|cause| {
                        cause
                            .downcast_ref::<std::io::Error>()
                            .is_some_and(|io| io.kind() == std::io::ErrorKind::WouldBlock)
                    }) =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            other => return other.unwrap(),
        }
    }
}
/// Start the resident the CLI talks to. With none running, `exec` runs the
/// command here (direct execution) and `submit` is refused.
pub(super) async fn start_resident(spec: &Spec) {
    belt::service::bootstrap::ensure(spec.clone())
        .await
        .expect("the fixture's resident starts");
}
pub(super) fn control_fixture() -> (super::common::DaemonRoot, Spec, std::path::PathBuf) {
    control_fixture_with(|_| {})
}

pub(super) fn control_fixture_with(
    configure: impl FnOnce(&mut Spec),
) -> (super::common::DaemonRoot, Spec, std::path::PathBuf) {
    let (root, mut spec) = fixture();
    configure(&mut spec);
    let config = root.path().join(".config/belt");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(
        config.join("config.toml"),
        "schema_version = 1\n[coordinator]\nheartbeat_seconds = 1\nstale_seconds = 3\n",
    )
    .unwrap();
    belt::service::bootstrap::write_input(&config.join("coordinator.json"), &spec).unwrap();
    let input = root.path().join("input");
    std::fs::create_dir(&input).unwrap();
    std::fs::write(input.join("input.txt"), "snapshot").unwrap();
    (root, spec, input)
}
/// A50: with a resident running and no other worker, `exec` makes a run on
/// the local worker, with `--local` as well; neither runs directly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a50_with_a_resident_exec_runs_on_the_local_worker_with_or_without_local() {
    let (_root, spec, input) = control_fixture();
    start_resident(&spec).await;
    for local in [false, true] {
        let mut args = vec!["--json", "exec"];
        if local {
            args.push("--local");
        }
        args.extend(["--", "/bin/sh", "-c", "exit 0"]);
        let output = tokio::time::timeout(
            Duration::from_secs(30),
            tokio::process::Command::new(&spec.executable)
                .args(&args)
                .env_clear()
                .envs(
                    std::env::var_os("LLVM_PROFILE_FILE")
                        .map(|profile| ("LLVM_PROFILE_FILE", profile)),
                )
                .envs(&spec.env)
                .current_dir(&input)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(0), "{local} {stderr}");
        assert!(!stderr.contains(belt::service::direct::NOTICE), "{stderr}");
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["result"]["state"], "settled");
        assert!(value["result"]["target"]["id"].is_string(), "{value}");
        assert!(value["result"].get("mode").is_none(), "{value}");
    }
}

/// With a resident running, `exec --in-place --local` still runs here, in
/// the caller's directory and environment, as `task-traffic-controller exec`
/// does: no run is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_a_resident_exec_in_place_local_runs_here_and_makes_no_run() {
    let (_root, spec, input) = control_fixture();
    start_resident(&spec).await;
    let output = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::process::Command::new(&spec.executable)
            .args([
                "--json",
                "exec",
                "--in-place",
                "--local",
                "--",
                "/bin/sh",
                "-c",
                "echo \"$CALLER_ONLY\" > seen; exit 5",
            ])
            .env_clear()
            .envs(
                std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)),
            )
            .envs(&spec.env)
            .env("CALLER_ONLY", "from-the-caller")
            .current_dir(&input)
            .stdin(Stdio::null())
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(5), "{stderr}");
    assert!(
        stderr.contains(belt::service::direct::IN_PLACE_NOTICE),
        "{stderr}"
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["result"]["mode"], "direct", "{value}");
    assert!(value["result"].get("target").is_none(), "{value}");
    assert_eq!(
        std::fs::read_to_string(input.join("seen")).unwrap().trim(),
        "from-the-caller"
    );
    shutdown(&load(&spec)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn configured_control_exec_exit_and_offline_wait_ignore_current_project_and_git() {
    let (_root, spec, input) = control_fixture();
    start_resident(&spec).await;
    let mut run = None;
    for (script, exit) in [("exit 0", 0), ("exit 23", 23), ("kill -TERM $$", 143)] {
        let output = tokio::time::timeout(
            Duration::from_secs(30),
            tokio::process::Command::new(&spec.executable)
                .args(["--json", "exec", "--", "/bin/sh", "-c", script])
                .env_clear()
                .envs(
                    std::env::var_os("LLVM_PROFILE_FILE")
                        .map(|profile| ("LLVM_PROFILE_FILE", profile)),
                )
                .envs(&spec.env)
                .current_dir(&input)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            output.status.code(),
            Some(exit),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["result"]["state"], "settled");
        assert_eq!(value["result"]["snapshot"]["collection_pending_tasks"], 0);
        if exit == 23 {
            run = Some(
                value["result"]["target"]["id"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            );
        }
    }
    let client = load(&spec);
    let epoch = CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .epoch();
    shutdown(&client).await;
    std::fs::write(input.join(".belt.toml"), "invalid project config [").unwrap();
    for args in [
        vec!["ls"],
        vec!["show", run.as_deref().unwrap()],
        vec!["wait", run.as_deref().unwrap()],
    ] {
        let output = tokio::process::Command::new(&spec.executable)
            .arg("--json")
            .args(&args)
            .env_clear()
            .envs(
                std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)),
            )
            .envs(&spec.env)
            .env("PATH", "/does-not-contain-git")
            .current_dir(&input)
            .output()
            .await
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(if args[0] == "wait" { 23 } else { 0 }),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert!(serde_json::from_slice::<serde_json::Value>(&output.stdout).is_ok());
    }
    assert_eq!(
        CoordinatorStore::open_read_only(&spec.state_dir)
            .unwrap()
            .epoch(),
        epoch
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_interrupt_before_acceptance_is_durable_and_late_submit_never_starts() {
    use belt::service::{
        completion::Target,
        context::Context,
        control,
        query::{Query, Response},
    };
    let (_root, spec, input) = control_fixture();
    let context = Context::load(spec.env.clone(), input, spec.clone()).unwrap();
    let (sender, mut signals) = tokio::sync::mpsc::unbounded_channel();
    sender.send(()).unwrap();
    let report = control::exec(
        context.clone(),
        vec!["/bin/sh".into(), "-c".into(), "exit 99".into()],
        &mut signals,
    )
    .await
    .unwrap();
    // An interrupt before the command owns a capture (spec 25.4 (b)):
    // nothing exists, so no cancel is sent and nothing is recorded.
    assert_eq!(report.state, "not_submitted");
    assert_eq!(report.cli_exit_code, 130);
    assert!(!report.cancel_acknowledged && report.snapshot.is_none());
    // A cancel that is answered "not found" ends the wait at once: there
    // is nothing to stop, and nothing was recorded.
    let asked = std::time::Instant::now();
    let unknown = control::cancel_and_stop(
        &spec,
        Target::Run(belt::ids::RunId::generate()),
        &mut signals,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(unknown.state, "run_not_found");
    assert_eq!(unknown.cli_exit_code, 130);
    assert!(!unknown.cancel_acknowledged && unknown.snapshot.is_none());
    assert!(asked.elapsed() < Duration::from_secs(10));
    // An interrupt while the capture is in progress: the owner row is
    // there, the cancel is accepted and durable, and the enqueue that
    // arrives late is a run that never starts.
    let run = belt::ids::RunId::generate();
    let task = belt::ids::TaskId::generate();
    open_sources(&spec.state_dir).own_capture(&run).unwrap();
    let report = control::cancel_and_stop(
        &spec,
        Target::Run(run.clone()),
        &mut signals,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(report.state, "stop_confirmed");
    assert_eq!(report.cli_exit_code, 130);
    assert!(report.cancel_acknowledged);
    assert!(!report.snapshot.as_ref().unwrap().accepted);
    belt::service::submit::command_with_ids(
        context.clone(),
        vec!["/bin/sh".into(), "-c".into(), "exit 99".into()],
        None,
        run.clone(),
        task,
    )
    .await
    .unwrap();
    let reader = context.readonly().await.unwrap();
    let Response::Completion { snapshot } = reader
        .query(Query::Completion {
            target: Target::Run(run),
        })
        .await
        .unwrap()
    else {
        panic!("completion")
    };
    assert!(snapshot.accepted);
    assert_eq!(snapshot.task_count, 1);
    assert_eq!(snapshot.exit_code(), Some(130));
    assert!(CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .list_nonterminal_attempts()
        .unwrap()
        .is_empty());
    let missing = belt::ids::TaskId::generate().to_string();
    let error = tokio::process::Command::new(&spec.executable)
        .args(["--json", "cancel", &missing])
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)))
        .envs(&spec.env)
        .env("PATH", "/no-git")
        .current_dir(&context.cwd)
        .output()
        .await
        .unwrap();
    assert_eq!(
        error.status.code(),
        Some(73),
        "{}",
        String::from_utf8_lossy(&error.stdout)
    );
    let absent = belt::ids::RunId::generate().to_string();
    let receipt = tokio::process::Command::new(&spec.executable)
        .args(["--json", "cancel", &absent])
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)))
        .envs(&spec.env)
        .env("PATH", "/no-git")
        .current_dir(&context.cwd)
        .output()
        .await
        .unwrap();
    // A run ID that nobody is capturing is not found, like a task ID that
    // does not exist (spec 25.4 (b)): nothing is recorded for it.
    assert_eq!(
        receipt.status.code(),
        Some(73),
        "{}",
        String::from_utf8_lossy(&receipt.stdout)
    );
    shutdown(&load(&spec)).await;
}
/// An interrupt that comes before the cancel was sent (Ctrl-C, then SIGTERM
/// from a parent that stops the command) does not let the command go: the
/// cancel is sent first. Here the run is a capture in progress, so the
/// cancel stops it at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_interrupt_before_the_cancel_was_sent_still_sends_it() {
    use belt::service::{completion::Target, control};
    let (_root, spec, _input) = control_fixture();
    let run = belt::ids::RunId::generate();
    open_sources(&spec.state_dir).own_capture(&run).unwrap();
    let (sender, mut signals) = tokio::sync::mpsc::unbounded_channel();
    // The second interrupt is already there when the cancel begins.
    sender.send(()).unwrap();
    let report = control::cancel_and_stop(
        &spec,
        Target::Run(run.clone()),
        &mut signals,
        Duration::from_secs(30),
    )
    .await;
    assert!(report.cancel_acknowledged, "{report:?}");
    assert_eq!(report.state, "stop_confirmed", "{report:?}");
    assert!(report.snapshot.as_ref().unwrap().cancel_requested);
    shutdown(&load(&spec)).await;
}

/// Spec 25.4 (b): once a submission began its capture, an interrupt always
/// sends the cancel. The owner row cannot tell it that there is nothing to
/// cancel: (a) the resident deletes the row when it accepts the enqueue, so
/// a command that is interrupted before it read the answer finds no row for
/// a run that is running; (b) while a deletion holds the source lock the row
/// cannot be read at all, and the enqueue may be on its way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupt_after_the_capture_began_always_sends_the_cancel() {
    use belt::service::{completion::Target, context::Context, control, input};
    let (_root, spec, input_dir) = control_fixture();
    let context = Context::load(spec.env.clone(), input_dir, spec.clone()).unwrap();
    let (_sender, mut signals) = tokio::sync::mpsc::unbounded_channel();
    // (a) The enqueue was accepted and the owner row released.
    let run = belt::ids::RunId::generate();
    belt::service::submit::command_with_ids(
        context.clone(),
        vec!["/bin/sh".into(), "-c".into(), "sleep 30".into()],
        None,
        run.clone(),
        belt::ids::TaskId::generate(),
    )
    .await
    .unwrap();
    assert!(open_sources(&spec.state_dir)
        .capture_owner(&run)
        .unwrap()
        .is_none());
    let report =
        control::stop_submission(&context, &run, &mut signals, Duration::from_secs(30)).await;
    assert_eq!(report.state, "stop_confirmed", "{:?}", report.error);
    assert!(report.cancel_acknowledged);
    assert!(report.snapshot.as_ref().unwrap().accepted);
    assert!(matches!(report.target, Target::Run(ref cancelled) if *cancelled == run));
    // (b) The capture is in progress and the source lock is held exclusively
    // for longer than a reader waits for it.
    let run = belt::ids::RunId::generate();
    input::capture_begins(&run);
    open_sources(&spec.state_dir).own_capture(&run).unwrap();
    let lock = std::fs::File::options()
        .read(true)
        .write(true)
        .open(spec.state_dir.join("sources/mutation.lock"))
        .unwrap();
    lock.lock().unwrap();
    let holder = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(3));
        lock.unlock().unwrap();
    });
    let report =
        control::stop_submission(&context, &run, &mut signals, Duration::from_secs(30)).await;
    crate::common::join_within(holder, "the lock holder");
    assert_eq!(report.state, "stop_confirmed", "{:?}", report.error);
    assert!(report.cancel_acknowledged);
    assert!(!report.snapshot.as_ref().unwrap().accepted);
    // The capture was given up after the cancel: the row says so until the
    // resident deletes it.
    assert!(open_sources(&spec.state_dir)
        .capture_owner(&run)
        .unwrap()
        .is_none_or(|row| row.given_up));
    shutdown(&load(&spec)).await;
}
/// Spec 25.4 (b): a submission that fails after it began its capture says
/// `given_up` on its way out, through `submit` and through `ci run`. The
/// owner (this process) is alive, so nothing else makes the capture
/// deletable: the resident answers a cancel of the run "not found", as for
/// an abandoned capture, where it would accept the cancel of a capture that
/// is still `capturing`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_submission_that_fails_after_its_capture_began_gives_the_capture_up() {
    use belt::service::{completion::Target, context::Context, control};
    let (_root, spec, input_dir) = control_fixture();
    let mut context = Context::load(spec.env.clone(), input_dir, spec.clone()).unwrap();
    // The capture fails after the owner row was written: a required secret
    // file is missing.
    context
        .config
        .secret_files
        .value
        .push(belt::config::model::SecretSpec {
            glob: "absent.env".into(),
            required: true,
        });
    let (_sender, mut signals) = tokio::sync::mpsc::unbounded_channel();
    for ci in [false, true] {
        let run = belt::ids::RunId::generate();
        let failed = if ci {
            belt::service::ci_run::submit(context.clone(), None, false, None, run.clone())
                .await
                .is_err()
        } else {
            belt::service::submit::command_with_ids(
                context.clone(),
                vec!["/bin/sh".into(), "-c".into(), "exit 0".into()],
                None,
                run.clone(),
                belt::ids::TaskId::generate(),
            )
            .await
            .is_err()
        };
        assert!(failed, "ci={ci}");
        assert!(belt::service::input::capture_begun(&run), "ci={ci}");
        let row = open_sources(&spec.state_dir).capture_owner(&run).unwrap();
        assert!(row.is_some_and(|row| row.given_up), "ci={ci}");
        let report = control::cancel_and_stop(
            &spec,
            Target::Run(run.clone()),
            &mut signals,
            Duration::from_secs(30),
        )
        .await;
        assert_eq!(report.state, "run_not_found", "ci={ci}");
        assert!(!report.cancel_acknowledged);
        // The resident judged the capture abandoned (its owner lives, so
        // by `given_up` alone) and deletes it: in that request when the
        // store is ready for deletions, else on a pass of its driver. Until
        // then the row still says `given_up`.
        assert!(belt::source::retention::inspect_owners(&spec.state_dir)
            .unwrap()
            .unwrap()
            .iter()
            .all(|row| row.run != run.as_str() || row.given_up));
    }
    shutdown(&load(&spec)).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_wait_interrupt_detaches_without_cancelling_work() {
    use belt::service::{completion::Target, context::Context, control};
    let (_root, spec, input) = control_fixture();
    let context = Context::load(spec.env.clone(), input, spec.clone()).unwrap();
    let receipt = belt::service::submit::command(
        context.clone(),
        vec!["/bin/sh".into(), "-c".into(), "sleep 1; exit 0".into()],
        None,
    )
    .await
    .unwrap();
    let (sender, mut signals) = tokio::sync::mpsc::unbounded_channel();
    sender.send(()).unwrap();
    let target = Target::Task(receipt.task_id.clone());
    let detached = control::wait(&spec, target.clone(), &mut signals)
        .await
        .unwrap();
    assert_eq!(detached.state, "wait_interrupted");
    assert!(!detached.cancel_requested);
    assert!(CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .task_cancel_requested(&receipt.task_id)
        .unwrap()
        .is_none());
    let finished = tokio::time::timeout(
        Duration::from_secs(20),
        control::wait(&spec, target, &mut signals),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(finished.cli_exit_code, 0);
    shutdown(&load(&spec)).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_real_exec_sigint_only_signals_owned_cli_and_confirms_worker_stop() {
    control_exec_sigint(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_place_real_exec_sigint_confirms_stop_and_preserves_original() {
    control_exec_sigint(true).await;
}
async fn control_exec_sigint(in_place: bool) {
    let (_root, spec, input) = control_fixture();
    start_resident(&spec).await;
    let script = crate::fixture_process::script("sleep 30");
    let mut child = tokio::process::Command::new(&spec.executable)
        .args(if in_place {
            vec![
                "--json",
                "exec",
                "--in-place",
                "--",
                "/bin/sh",
                "-c",
                &script,
            ]
        } else {
            vec!["--json", "exec", "--", "/bin/sh", "-c", &script]
        })
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)))
        .envs(&spec.env)
        .current_dir(&input)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    assert!(pid > 1);
    let identity = belt::platform::process_start_identity(pid);
    assert!(identity.identity().is_some());
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            assert!(
                child.try_wait().unwrap().is_none(),
                "CLI exited before its command started"
            );
            if let Ok(store) = CoordinatorStore::open_read_only(&spec.state_dir) {
                if store
                    .list_nonterminal_attempts()
                    .unwrap()
                    .iter()
                    .any(|a| a.receipts.running_at_ms.is_some())
                {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|elapsed| {
        diagnose_coordinator(&spec);
        diagnose_worker(&spec);
        panic!("no attempt reached running: {elapsed}");
    });
    assert_eq!(belt::platform::process_start_identity(pid), identity);
    assert!(belt::platform::signal_pid(pid, libc::SIGINT));
    let output = tokio::time::timeout(Duration::from_secs(35), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(output.status.code(), Some(130 | 143)),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["result"]["state"], "stop_confirmed");
    assert_eq!(value["result"]["cancel_acknowledged"], true);
    assert!(CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .list_nonterminal_attempts()
        .unwrap()
        .is_empty());
    shutdown(&load(&spec)).await;
    assert!(input.is_dir());
    assert_eq!(
        std::fs::read_to_string(input.join("input.txt")).unwrap(),
        "snapshot"
    );
    if in_place {
        assert_eq!(value["result"]["snapshot"]["in_place"], true);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_wait_reopens_after_owner_restart_without_new_attempt() {
    use belt::service::{completion::Target, context::Context, control};
    let (_root, spec, input) = control_fixture();
    let context = Context::load(spec.env.clone(), input, spec.clone()).unwrap();
    let receipt = belt::service::submit::command(
        context,
        vec![
            "/bin/sh".into(),
            "-c".into(),
            crate::fixture_process::script("sleep 3; exit 0"),
        ],
        None,
    )
    .await
    .unwrap();
    let (_sender, mut signals) = tokio::sync::mpsc::unbounded_channel();
    let reading_spec = spec.clone();
    let target = Target::Task(receipt.task_id.clone());
    let waiting =
        tokio::spawn(async move { control::wait(&reading_spec, target, &mut signals).await });
    let client = load(&spec);
    shutdown(&client).await;
    let restarted = ensure(spec.clone()).await.unwrap();
    let waited = tokio::time::timeout(Duration::from_secs(20), waiting).await;
    let result = match waited {
        Ok(result) => result.unwrap().unwrap(),
        Err(error) => {
            let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
            eprintln!(
                "restart completion: {:?}",
                store
                    .completion(belt::service::completion::Target::Task(
                        receipt.task_id.clone()
                    ))
                    .unwrap()
            );
            let attempts = store.attempts_of_task(&receipt.task_id).unwrap();
            let worker =
                belt::storage::WorkerStore::open_read_only(&spec.worker_state_dir).unwrap();
            for attempt in attempts {
                eprintln!(
                    "parent attempt: state={:?} observation={:?} termination={:?}",
                    attempt.state, attempt.observation, attempt.termination
                );
                for event in worker.events_of_attempt(&attempt.attempt_id, 40).unwrap() {
                    eprintln!(
                        "restart event {} code={:?} reason={:?} verdict={:?}",
                        event.kind,
                        event.payload.get("code"),
                        event.payload.get("reason"),
                        event.payload.get("verdict")
                    );
                }
            }
            shutdown(&restarted).await;
            panic!("wait did not settle after owner restart: {error}");
        }
    };
    assert_eq!(result.cli_exit_code, 0);
    assert_eq!(
        CoordinatorStore::open_read_only(&spec.state_dir)
            .unwrap()
            .attempts_of_task(&receipt.task_id)
            .unwrap()
            .len(),
        1
    );
    shutdown(&restarted).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_exec_succeeded_compute_but_missing_collection_exits_78() {
    use belt::service::{context::Context, control};
    let (_root, spec, input) = control_fixture();
    let mut context = Context::load(spec.env.clone(), input, spec.clone()).unwrap();
    context
        .config
        .outputs
        .push(belt::config::resolve::OutputSpec {
            name: "required.txt".into(),
            paths: vec!["not-created.txt".into()],
            required: true,
            when: belt::config::model::OutputWhen::Always,
        });
    let (_sender, mut signals) = tokio::sync::mpsc::unbounded_channel();
    // The outer bound must exceed the 20s the exec itself allows for the
    // resident to start (and the run after it): with an equal bound a slow
    // start on a loaded or instrumented runner trips this unwrap before the
    // exec can report anything.
    let report = tokio::time::timeout(
        Duration::from_secs(60),
        control::exec(
            context,
            vec!["/bin/sh".into(), "-c".into(), "exit 0".into()],
            &mut signals,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(report.state, "settled");
    assert_eq!(report.cli_exit_code, 78);
    let snapshot = report.snapshot.unwrap();
    assert_eq!(
        snapshot.first_termination.unwrap().outcome(),
        belt::state::Outcome::Succeeded
    );
    assert_eq!(snapshot.collection_failed_tasks, 1);
    assert_eq!(snapshot.collection_pending_tasks, 0);
    shutdown(&load(&spec)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retry_same_run_cli_uses_original_inputs_and_restart_receipt() {
    use belt::ids::{RunId, TaskId};
    use belt::service::{completion::Target, control};
    let (_root, spec, input) = control_fixture();
    start_resident(&spec).await;
    let output = tokio::process::Command::new(&spec.executable)
        .args([
            "--json",
            "exec",
            "--",
            "/bin/sh",
            "-c",
            "cat input.txt; exit 23",
        ])
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|value| ("LLVM_PROFILE_FILE", value)))
        .envs(&spec.env)
        .current_dir(&input)
        .output()
        .await
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(23),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let initial: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let run = RunId::parse(initial["result"]["target"]["id"].as_str().unwrap()).unwrap();
    let task = TaskId::parse(initial["result"]["task_id"].as_str().unwrap()).unwrap();
    let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let old = owner.attempts_of_task(&task).unwrap().remove(0);
    drop(owner);
    std::fs::write(input.join("input.txt"), "changed after initial capture").unwrap();
    // Retry ignores current project configuration and does not need git.
    std::fs::write(input.join(".belt.toml"), "invalid [ config").unwrap();
    let client = load(&spec);
    // Treat this accepted cancellation response as lost by the transport.
    let cancelled = client
        .request(Operation::Cancel {
            target: Target::Run(run.clone()),
            expected_control_revision: 0,
            request_id: "lost-cancel-response".into(),
        })
        .await
        .unwrap();
    let Reply::Cancelled {
        snapshot: cancel_ack,
    } = cancelled
    else {
        panic!("{cancelled:?}")
    };
    assert_eq!(cancel_ack.control_revision, 1);
    shutdown(&client).await;
    let retry = tokio::process::Command::new(&spec.executable)
        .args(["--json", "retry", run.as_str()])
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|value| ("LLVM_PROFILE_FILE", value)))
        .envs(&spec.env)
        .env("PATH", "/no-git")
        .current_dir(&input)
        .output()
        .await
        .unwrap();
    assert!(
        retry.status.success(),
        "{} {}",
        String::from_utf8_lossy(&retry.stdout),
        String::from_utf8_lossy(&retry.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&retry.stdout).unwrap();
    assert_eq!(value["result"]["state"], "queued");
    let receipt = value["result"]["retry_receipt"].clone();
    assert_eq!(receipt["run_id"], run.as_str());
    assert_eq!(receipt["control_revision"], 2);
    for forbidden in [
        "changed after initial capture",
        "commands",
        "manifest_digest",
        "snapshot",
    ] {
        assert!(!receipt.to_string().contains(forbidden));
    }
    let (_sender, mut signals) = tokio::sync::mpsc::unbounded_channel();
    let report = tokio::time::timeout(
        Duration::from_secs(30),
        control::wait(&spec, Target::Run(run.clone()), &mut signals),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(report.cli_exit_code, 23);
    let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let attempts = owner.attempts_of_task(&task).unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0], old);
    assert_eq!(attempts[1].generation.0, 2);
    drop(owner);
    let results = belt::results::ResultStore::open(&spec.state_dir.join("results")).unwrap();
    let log = results
        .read_log(&attempts[1].attempt_id, belt::wire::LogStream::Stdout)
        .unwrap();
    assert!(String::from_utf8_lossy(&log).contains("snapshot"));
    let client = load(&spec);
    assert!(matches!(
        client
            .request(Operation::Cancel {
                request_id: RunId::generate().to_string(),
                target: Target::Run(run.clone()),
                expected_control_revision: 0
            })
            .await
            .unwrap(),
        Reply::ControlError { .. }
    ));
    shutdown(&client).await;
    let client = ensure(spec.clone()).await.unwrap();
    let replay = client
        .request(Operation::Retry {
            target: Target::Run(run.clone()),
            expected_control_revision: 1,
            request_id: receipt["request_id"].as_str().unwrap().into(),
        })
        .await
        .unwrap();
    let Reply::RetryAccepted { receipt: replayed } = replay else {
        panic!("{replay:?}")
    };
    assert_eq!(serde_json::to_value(replayed).unwrap(), receipt);
    let sources = open_sources(&spec.state_dir);
    let source = sources.source_of_run(&run).unwrap().unwrap();
    let manifest = sources.manifest(&source).unwrap().unwrap();
    let blob = &manifest.object_manifest.entries[0].hash;
    std::fs::remove_file(sources.object_store().unwrap().object_path(blob)).unwrap();
    let rejected = client
        .request(Operation::Retry {
            target: Target::Run(run.clone()),
            expected_control_revision: 2,
            request_id: "missing-source".into(),
        })
        .await
        .unwrap();
    assert!(
        matches!(rejected, Reply::ControlError { .. }),
        "{rejected:?}"
    );
    let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    assert_eq!(
        owner
            .completion(Target::Run(run.clone()))
            .unwrap()
            .control_revision,
        2
    );
    assert_eq!(owner.attempts_of_task(&task).unwrap().len(), 2);
    assert!(
        !owner
            .completion(Target::Run(run.clone()))
            .unwrap()
            .cancel_requested
    );
    drop(owner);
    let replayed = client
        .request(Operation::Cancel {
            target: Target::Run(run.clone()),
            expected_control_revision: 0,
            request_id: "lost-cancel-response".into(),
        })
        .await
        .unwrap();
    let Reply::Cancelled {
        snapshot: replayed_ack,
    } = replayed
    else {
        panic!("{replayed:?}")
    };
    assert_eq!(
        serde_json::to_value(cancel_ack).unwrap(),
        serde_json::to_value(replayed_ack).unwrap()
    );
    let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let snapshot = owner.completion(Target::Run(run)).unwrap();
    assert_eq!(snapshot.control_revision, 2);
    assert!(!snapshot.cancel_requested);
    drop(owner);
    shutdown(&client).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_logs_offline_raw_ndjson_and_sigint_detach_without_owner_or_git() {
    use belt::ids::{AttemptId, Digest, RunId, TaskId};
    use belt::state::AttemptState;
    use belt::storage::NewAttempt;
    use belt::wire::LogStream;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt};
    let (root, spec, _) = control_fixture();
    let run = RunId::generate();
    let task = TaskId::generate();
    let attempt = AttemptId::generate();
    let owner = CoordinatorStore::open(&spec.state_dir, 1).unwrap();
    owner
        .create_run(
            &run,
            None,
            None,
            &serde_json::json!({"secret":"NO_LOG_PAYLOAD"}),
            1,
        )
        .unwrap();
    owner
        .create_task(&task, &run, &serde_json::json!({}), 1)
        .unwrap();
    owner
        .create_attempt(
            NewAttempt {
                attempt_id: attempt.clone(),
                task_id: task.clone(),
                worker_id: spec.worker_id.clone(),
                payload_hash: Digest::of_bytes(b"p"),
                permit_id: None,
            },
            2,
        )
        .unwrap();
    for state in [
        AttemptState::Preparing,
        AttemptState::Ready,
        AttemptState::Starting,
        AttemptState::Active,
    ] {
        owner.transition_attempt(&attempt, state, 3).unwrap();
    }
    let files = belt::results::store::ResultStore::open(&spec.state_dir.join("results")).unwrap();
    owner
        .prepare_log_progress(&attempt, LogStream::Stdout, 3)
        .unwrap();
    files
        .append_log(&attempt, LogStream::Stdout, 0, b"\xff\0active")
        .unwrap();
    owner
        .commit_log_progress(&attempt, LogStream::Stdout, 0, 8, false, false, 0, 4)
        .unwrap();
    let epoch = owner.epoch();
    drop(owner);
    let mut snapshot = tokio::process::Command::new(&spec.executable);
    snapshot
        .args(["logs", task.as_str()])
        .env_clear()
        .envs(&spec.env)
        .env("PATH", "/no-programs")
        .current_dir(root.path());
    let output = tokio::time::timeout(Duration::from_secs(10), snapshot.output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b"\xff\0active");
    let mut child = tokio::process::Command::new(&spec.executable)
        .args(["--json", "logs", task.as_str(), "--follow"])
        .env_clear()
        .envs(&spec.env)
        .env("PATH", "/no-programs")
        .current_dir(root.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    assert!(pid > 1);
    let identity = belt::platform::process_start_identity(pid);
    assert!(identity.identity().is_some());
    let mut stdout = tokio::io::BufReader::new(child.stdout.take().unwrap());
    let mut first = String::new();
    tokio::time::timeout(Duration::from_secs(10), stdout.read_line(&mut first))
        .await
        .unwrap()
        .unwrap();
    assert!(!first.is_empty());
    assert_eq!(belt::platform::process_start_identity(pid), identity);
    assert!(belt::platform::signal_pid(pid, libc::SIGINT));
    let output = tokio::time::timeout(Duration::from_secs(10), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(output.status.code(), Some(130));
    let mut rest = Vec::new();
    stdout.read_to_end(&mut rest).await.unwrap();
    let all = [first.as_bytes(), rest.as_slice()].concat();
    let records = all
        .split(|b| *b == b'\n')
        .filter(|s| !s.is_empty())
        .map(|s| serde_json::from_slice::<serde_json::Value>(s).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        records
            .iter()
            .filter(|r| r["data"]["kind"] == "final")
            .count(),
        1
    );
    assert_eq!(records.last().unwrap()["data"]["summary"]["detached"], true);
    let reader = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    assert_eq!(reader.epoch(), epoch);
    assert!(reader.task_cancel_requested(&task).unwrap().is_none());
    assert!(reader
        .get_attempt(&attempt)
        .unwrap()
        .unwrap()
        .cancel_requested_at_ms
        .is_none());
    assert!(!spec.state_dir.join("parent").exists());
    drop(reader);
    let owner = CoordinatorStore::open(&spec.state_dir, 5).unwrap();
    let bytes = vec![b'x'; 1024 * 1024];
    files
        .append_log(&attempt, LogStream::Stdout, 8, &bytes)
        .unwrap();
    owner
        .commit_log_progress(
            &attempt,
            LogStream::Stdout,
            8,
            8 + bytes.len() as u64,
            false,
            false,
            0,
            6,
        )
        .unwrap();
    drop(owner);
    let mut blocked = tokio::process::Command::new(&spec.executable)
        .args(["--json", "logs", task.as_str(), "--follow"])
        .env_clear()
        .envs(&spec.env)
        .env("PATH", "/no-programs")
        .current_dir(root.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = blocked.id().unwrap();
    assert!(pid > 1);
    let identity = belt::platform::process_start_identity(pid);
    assert!(identity.identity().is_some());
    let mut unconsumed = tokio::io::BufReader::new(blocked.stdout.take().unwrap());
    let mut first = String::new();
    tokio::time::timeout(Duration::from_secs(10), unconsumed.read_line(&mut first))
        .await
        .unwrap()
        .unwrap();
    assert!(!first.is_empty());
    // Deliberately stop reading while an encoded 64-KiB chunk fills the pipe.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(blocked.try_wait().unwrap().is_none());
    assert_eq!(belt::platform::process_start_identity(pid), identity);
    assert!(belt::platform::signal_pid(pid, libc::SIGINT));
    // wait() does NOT drain stdout. Detach must finish even with no consumer.
    let status = tokio::time::timeout(Duration::from_secs(3), blocked.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.code(), Some(130));
    assert!(CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .task_cancel_requested(&task)
        .unwrap()
        .is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_logs_closed_run_final_blocked_stdout_still_detaches() {
    use belt::ids::RunId;
    use std::os::fd::OwnedFd;
    let (root, spec, _) = control_fixture();
    let owner = CoordinatorStore::open(&spec.state_dir, 1).unwrap();
    let run = RunId::generate();
    owner
        .create_run(&run, None, None, &serde_json::json!({}), 1)
        .unwrap();
    owner.close_run(&run, 2).unwrap();
    let epoch = owner.epoch();
    drop(owner);
    // This closed no-work run emits no status/chunk records: its only stdout
    // operation is final. Prefill an owned socket so that final cannot finish.
    let (_unconsumed, mut writer) = std::os::unix::net::UnixStream::pair().unwrap();
    writer.set_nonblocking(true).unwrap();
    let buffer = [0_u8; 16384];
    let mut filled = 0;
    loop {
        match writer.write(&buffer) {
            Ok(n) => {
                assert!(n > 0);
                filled += n;
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(error) => panic!("prefill stdout: {error}"),
        }
    }
    assert!(filled > 0);
    writer.set_nonblocking(false).unwrap();
    let stdout: OwnedFd = writer.into();
    let temporary = root.path().join("reader-tmp");
    std::fs::create_dir(&temporary).unwrap();
    std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut child = tokio::process::Command::new(&spec.executable)
        .args(["--json", "logs", run.as_str(), "--follow"])
        .env_clear()
        .envs(&spec.env)
        .env("TMPDIR", &temporary)
        .env("PATH", "/no-programs")
        .current_dir(root.path())
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    assert!(pid > 1);
    let identity = belt::platform::process_start_identity(pid);
    assert!(identity.identity().is_some());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(child.try_wait().unwrap().is_none());
            if std::fs::read_dir(&temporary).unwrap().next().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // Allow the empty, read-only sweep to reach its sole final write.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(child.try_wait().unwrap().is_none());
    assert_eq!(belt::platform::process_start_identity(pid), identity);
    assert!(belt::platform::signal_pid(pid, libc::SIGINT));
    let status = tokio::time::timeout(Duration::from_secs(3), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.code(), Some(130));
    assert_eq!(
        CoordinatorStore::open_read_only(&spec.state_dir)
            .unwrap()
            .epoch(),
        epoch
    );
    assert_eq!(
        std::fs::read_dir(&temporary).unwrap().count(),
        0,
        "cursor directory leaked during blocked final detach"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_outputs_blocked_stdout_detaches_without_cancel_or_owner() {
    use belt::ids::RunId;
    use std::os::fd::OwnedFd;
    let (root, spec, _) = control_fixture();
    let owner = CoordinatorStore::open(&spec.state_dir, 1).unwrap();
    let run = RunId::generate();
    owner
        .create_run(&run, None, None, &serde_json::json!({}), 1)
        .unwrap();
    owner.close_run(&run, 2).unwrap();
    drop(owner);
    // Prefill an owned socket: observation output must remain interruptible.
    let (_unconsumed, mut writer) = std::os::unix::net::UnixStream::pair().unwrap();
    writer.set_nonblocking(true).unwrap();
    let buffer = [0_u8; 16384];
    let mut filled = 0;
    loop {
        match writer.write(&buffer) {
            Ok(n) => {
                assert!(n > 0);
                filled += n;
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
            Err(error) => panic!("prefill stdout: {error}"),
        }
    }
    assert!(filled > 0);
    writer.set_nonblocking(false).unwrap();
    let stdout: OwnedFd = writer.into();
    let temporary = root.path().join("reader-tmp");
    std::fs::create_dir(&temporary).unwrap();
    std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut child = tokio::process::Command::new(&spec.executable)
        .args(["--json", "outputs", run.as_str(), "--dir"])
        .arg(root.path().join("exported"))
        .env_clear()
        .envs(&spec.env)
        .env("TMPDIR", &temporary)
        .env("PATH", "/no-programs")
        .current_dir(root.path())
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    assert!(pid > 1);
    let identity = belt::platform::process_start_identity(pid);
    assert!(identity.identity().is_some());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(child.try_wait().unwrap().is_none());
            if root.path().join("exported").exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // Allow the read-only observer to reach its blocked status write.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(child.try_wait().unwrap().is_none());
    let gc_owner = CoordinatorStore::open(&spec.state_dir, 10).unwrap();
    assert!(
        matches!(gc_owner.result_gc_guard(&run), Err(belt::storage::StorageError::Io(e)) if e.kind()==std::io::ErrorKind::WouldBlock)
    );
    let epoch = gc_owner.epoch();
    drop(gc_owner);
    assert_eq!(belt::platform::process_start_identity(pid), identity);
    assert!(belt::platform::signal_pid(pid, libc::SIGINT));
    let status = tokio::time::timeout(Duration::from_secs(3), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.code(), Some(130));

    assert_eq!(
        CoordinatorStore::open_read_only(&spec.state_dir)
            .unwrap()
            .epoch(),
        epoch
    );
    let gc_owner = CoordinatorStore::open(&spec.state_dir, 11).unwrap();
    drop(gc_owner.result_gc_guard(&run).unwrap());
    drop(gc_owner);
    assert!(
        !CoordinatorStore::open_read_only(&spec.state_dir)
            .unwrap()
            .completion(belt::service::completion::Target::Run(run))
            .unwrap()
            .cancel_requested
    );
    assert_eq!(
        std::fs::read_dir(&temporary).unwrap().count(),
        0,
        "output reader leaked a temporary file"
    );
}

fn seed_public_output(
    spec: &Spec,
    bytes: &[u8],
    encoding: belt::wire::ArtifactEncoding,
) -> (
    belt::ids::RunId,
    belt::ids::TaskId,
    belt::ids::AttemptId,
    belt::wire::ArtifactRecord,
) {
    use belt::ids::{AttemptId, Digest, RunId, SourceId, TaskId};
    use belt::results::ResultStore;
    use belt::state::{AttemptState, Outcome, Termination};
    use belt::storage::{ArtifactReceipt, NewAttempt};
    use belt::wire::ArtifactRecord;
    let db = CoordinatorStore::open(&spec.state_dir, 1).unwrap();
    let run = RunId::generate();
    let task = TaskId::generate();
    let attempt = AttemptId::generate();
    db.create_run(&run, None, None, &serde_json::json!({}), 1)
        .unwrap();
    db.create_task(&task, &run, &serde_json::json!({}), 1)
        .unwrap();
    db.create_attempt(
        NewAttempt {
            attempt_id: attempt.clone(),
            task_id: task.clone(),
            worker_id: spec.worker_id.clone(),
            payload_hash: Digest::of_bytes(b"payload"),
            permit_id: None,
        },
        2,
    )
    .unwrap();
    for state in [
        AttemptState::Preparing,
        AttemptState::Ready,
        AttemptState::Starting,
        AttemptState::Active,
        AttemptState::Finalizing,
    ] {
        db.transition_attempt(&attempt, state, 3).unwrap();
    }
    db.finalize_attempt(
        &attempt,
        Termination::new(Outcome::Succeeded, None, None).unwrap(),
        4,
    )
    .unwrap();
    let artifact = ArtifactRecord {
        encoding,
        name: "bundle".into(),
        path: "PRIVATE_DECLARATION_SENTINEL".into(),
        size: bytes.len() as u64,
        digest: Digest::of_bytes(bytes),
        source_id: SourceId::generate(),
        plan_digest: Digest::of_bytes(b"plan"),
        attempt_id: attempt.clone(),
        profile_fingerprint: Digest::of_bytes(b"profile"),
    };
    db.begin_collection(
        &attempt,
        &Digest::of_bytes(b"result"),
        &serde_json::json!({"artifacts":[artifact.clone()]}),
        &[(artifact.name.clone(), true)],
        &[belt::storage::ResultRef {
            ref_id: format!("{attempt}:result"),
            kind: belt::storage::BlobKind::Result,
            locator: ResultStore::result_locator(&attempt),
        }],
        5,
    )
    .unwrap();
    db.record_collected_artifact(
        &ArtifactReceipt {
            attempt_id: attempt.clone(),
            name: artifact.name.clone(),
            rel_path: artifact.path.clone(),
            size: artifact.size,
            digest: artifact.digest.clone(),
            source_id: artifact.source_id.clone(),
            plan_digest: artifact.plan_digest.clone(),
            profile_fingerprint: artifact.profile_fingerprint.to_string(),
        },
        &belt::storage::ResultRef {
            ref_id: format!("{attempt}:artifact:{}", artifact.name),
            kind: belt::storage::BlobKind::Result,
            locator: ResultStore::artifact_locator(&attempt, &artifact.digest),
        },
        6,
    )
    .unwrap();
    let store = ResultStore::open(&spec.state_dir.join("results")).unwrap();
    store
        .append_part(&attempt, &artifact.digest, 0, bytes)
        .unwrap();
    store
        .publish_artifact(&attempt, &artifact.digest, artifact.size)
        .unwrap();
    drop(store);
    drop(db);
    (run, task, attempt, artifact)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_outputs_retained_corruption_is_internal_before_publication() {
    use belt::ids::Digest;
    use belt::results::ResultStore;
    use belt::wire::ArtifactEncoding;
    let mut builder = tar::Builder::new(Vec::new());
    for path in ["ordinary", "nested/.GiT/config"] {
        let mut header = tar::Header::new_gnu();
        header.set_size(1);
        header.set_mode(0o600);
        header.set_cksum();
        builder
            .append_data(&mut header, path, b"x".as_slice())
            .unwrap();
    }
    let reserved = builder.into_inner().unwrap();
    let mut checksum = reserved.clone();
    checksum[0] ^= 1;
    for bytes in [reserved, checksum, vec![0; 511]] {
        let (root, spec, _) = control_fixture();
        let (run, task, attempt, artifact) =
            seed_public_output(&spec, &bytes, ArtifactEncoding::TarV1);
        let destination = root.path().join("exported");
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::process::Command::new(&spec.executable)
                .args(["--json", "outputs", task.as_str(), "--dir"])
                .arg(&destination)
                .env_clear()
                .envs(&spec.env)
                .env("PATH", "/no-programs")
                .current_dir(root.path())
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            output.status.code(),
            Some(79),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(text.contains("INTERNAL"), "{text}");
        assert!(!text.contains("PRIVATE_DECLARATION_SENTINEL"));
        assert_eq!(std::fs::read_dir(&destination).unwrap().count(), 0);
        let files = ResultStore::open(&spec.state_dir.join("results")).unwrap();
        std::fs::remove_file(files.artifact_path(&attempt, &artifact.digest)).unwrap();
        let missing = tokio::process::Command::new(&spec.executable)
            .args(["--json", "outputs", task.as_str(), "--dir"])
            .arg(&destination)
            .env_clear()
            .envs(&spec.env)
            .env("PATH", "/no-programs")
            .current_dir(root.path())
            .output()
            .await
            .unwrap();
        assert_eq!(
            missing.status.code(),
            Some(79),
            "live reference must preserve corruption classification"
        );
        files
            .append_part(&attempt, &artifact.digest, 0, &bytes)
            .unwrap();
        files
            .publish_artifact(&attempt, &artifact.digest, artifact.size)
            .unwrap();
        let db = CoordinatorStore::open(&spec.state_dir, 20).unwrap();
        db.close_collection(
            &attempt,
            Some(&Digest::of_bytes(b"result")),
            belt::results::plan::Verdict::Complete,
            true,
            8,
        )
        .unwrap();
        let guard = crate::test_tmp::gc_guard(&db, &run);
        assert!(
            db.claim_result_page(&guard, &run, "", 64, 100, 10, Some("boot".into()), 10)
                .unwrap()
                .clock_held
        );
        assert_eq!(
            db.claim_result_page(&guard, &run, "", 64, 110, 20, Some("boot".into()), 10)
                .unwrap()
                .removed,
            2
        );
        let claims = db.pending_result_page(&guard, &run, 64).unwrap();
        drop(guard);
        drop(db); // Simulate owner crash after durable claim, before filesystem deletion.
        for phase in 0..2 {
            let unavailable = tokio::process::Command::new(&spec.executable)
                .args(["--json", "outputs", task.as_str(), "--dir"])
                .arg(&destination)
                .env_clear()
                .envs(&spec.env)
                .env("PATH", "/no-programs")
                .current_dir(root.path())
                .output()
                .await
                .unwrap();
            assert_eq!(
                unavailable.status.code(),
                Some(73),
                "phase {phase}: {}",
                String::from_utf8_lossy(&unavailable.stdout)
            );
            assert_eq!(std::fs::read_dir(&destination).unwrap().count(), 0);
            if phase == 0 {
                assert!(files.artifact_path(&attempt, &artifact.digest).exists());
                let restarted = CoordinatorStore::open(&spec.state_dir, 30).unwrap();
                let guard = crate::test_tmp::gc_guard(&restarted, &run);
                for claim in &claims {
                    files.remove(&claim.locator).unwrap();
                    restarted.finish_result_delete(&guard, claim).unwrap();
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_place_exec_updates_original_directory_and_retries_mutable_input_after_restart() {
    use belt::{
        ids::{RunId, TaskId},
        service::{completion::Target, control},
    };
    let (_root, spec, input) = control_fixture();
    start_resident(&spec).await;
    let out = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::process::Command::new(&spec.executable)
            .args([
                "--json",
                "exec",
                "--in-place",
                "--",
                "/bin/sh",
                "-c",
                "cat input.txt > output.txt; exit 23",
            ])
            .env_clear()
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|v| ("LLVM_PROFILE_FILE", v)))
            .envs(&spec.env)
            .current_dir(&input)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        out.status.code(),
        Some(23),
        "{} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["result"]["snapshot"]["in_place"], true);
    let run = RunId::parse(value["result"]["target"]["id"].as_str().unwrap()).unwrap();
    let task = TaskId::parse(value["result"]["task_id"].as_str().unwrap()).unwrap();
    assert_eq!(
        std::fs::read_to_string(input.join("output.txt")).unwrap(),
        "snapshot"
    );
    shutdown(&load(&spec)).await;
    std::fs::write(input.join("input.txt"), "mutable retry").unwrap();
    std::fs::write(input.join(".belt.toml"), "invalid [ config").unwrap();
    let report = control::retry(&spec, Target::Run(run.clone()))
        .await
        .unwrap();
    assert!(report.retry_receipt.is_some());
    let (_tx, mut signals) = tokio::sync::mpsc::unbounded_channel();
    let done = control::wait(&spec, Target::Run(run.clone()), &mut signals)
        .await
        .unwrap();
    assert_eq!(done.cli_exit_code, 23);
    assert!(done.snapshot.unwrap().in_place);
    assert_eq!(
        std::fs::read_to_string(input.join("output.txt")).unwrap(),
        "mutable retry"
    );
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    assert_eq!(store.attempts_of_task(&task).unwrap().len(), 2);
    let public = serde_json::to_string(&store.query_task(task).unwrap()).unwrap();
    assert!(public.contains("\"in_place\":true"));
    assert!(!public.contains(input.to_str().unwrap()));
    let source = open_sources(&spec.state_dir);
    let source_id = source.source_of_run(&run).unwrap().unwrap();
    let manifest = source.manifest(&source_id).unwrap().unwrap();
    let baseline = input.parent().unwrap().join("baseline-check");
    source.materialize(&manifest, &baseline).unwrap();
    assert_eq!(
        std::fs::read_to_string(baseline.join("input.txt")).unwrap(),
        "snapshot"
    );
    shutdown(&load(&spec)).await;
    assert!(input.is_dir());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_place_secret_values_are_read_only_masked_and_inventory_changes_reject_retry() {
    use belt::{
        ids::{RunId, TaskId},
        service::{completion::Target, control},
        wire::LogStream,
    };
    let (_root, spec, input) = control_fixture();
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.name", "Fixture"],
        vec!["config", "user.email", "fixture@example.invalid"],
    ] {
        assert!(Command::new("git")
            .args(args)
            .current_dir(&input)
            .envs(&spec.env)
            .status()
            .unwrap()
            .success());
    }
    std::fs::write(input.join(".gitignore"), ".env*\n").unwrap();
    std::fs::write(
        input.join(".belt.toml"),
        "schema_version = 1\n[source]\nsecret_files = [\".env*\"]\n",
    )
    .unwrap();
    assert!(Command::new("git")
        .args(["add", "."])
        .current_dir(&input)
        .envs(&spec.env)
        .status()
        .unwrap()
        .success());
    assert!(Command::new("git")
        .args(["commit", "-qm", "fixture"])
        .current_dir(&input)
        .envs(&spec.env)
        .status()
        .unwrap()
        .success());
    let secret = input.join(".env.test");
    std::fs::write(&secret, "TOKEN=initial-private-secret\n").unwrap();
    let original_mode = std::fs::metadata(&secret).unwrap().permissions().mode();
    start_resident(&spec).await;
    let out = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::process::Command::new(&spec.executable)
            .args([
                "--json",
                "exec",
                "--in-place",
                "--",
                "/bin/sh",
                "-c",
                "cat .env.test; exit 23",
            ])
            .env_clear()
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|v| ("LLVM_PROFILE_FILE", v)))
            .envs(&spec.env)
            .current_dir(&input)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        out.status.code(),
        Some(23),
        "{} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let run = RunId::parse(value["result"]["target"]["id"].as_str().unwrap()).unwrap();
    let task = TaskId::parse(value["result"]["task_id"].as_str().unwrap()).unwrap();
    let old = CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .attempts_of_task(&task)
        .unwrap()
        .remove(0);
    let files = belt::results::ResultStore::open(&spec.state_dir.join("results")).unwrap();
    let log = files.read_log(&old.attempt_id, LogStream::Stdout).unwrap();
    assert!(!String::from_utf8_lossy(&log).contains("initial-private-secret"));
    assert_eq!(
        std::fs::read_to_string(&secret).unwrap(),
        "TOKEN=initial-private-secret\n"
    );
    assert_eq!(
        std::fs::metadata(&secret).unwrap().permissions().mode(),
        original_mode
    );
    belt::secrets::vault::Vault::open(&spec.state_dir)
        .unwrap()
        .erase(&run)
        .unwrap();
    std::fs::write(&secret, "TOKEN=changed-private-secret\n").unwrap();
    control::retry(&spec, Target::Run(run.clone()))
        .await
        .unwrap();
    let (_tx, mut signals) = tokio::sync::mpsc::unbounded_channel();
    let done = control::wait(&spec, Target::Run(run.clone()), &mut signals)
        .await
        .unwrap();
    assert_eq!(done.cli_exit_code, 23);
    let second = CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .attempts_of_task(&task)
        .unwrap()
        .pop()
        .unwrap();
    let log = files
        .read_log(&second.attempt_id, LogStream::Stdout)
        .unwrap();
    assert!(!String::from_utf8_lossy(&log).contains("changed-private-secret"));
    std::fs::write(input.join(".env.new"), "TOKEN=new-private-secret\n").unwrap();
    assert!(control::retry(&spec, Target::Run(run)).await.is_err());
    assert_eq!(
        std::fs::read_to_string(&secret).unwrap(),
        "TOKEN=changed-private-secret\n"
    );
    assert!(input.join(".env.new").exists());
    shutdown(&load(&spec)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_place_preparation_runs_in_original_and_artifacts_use_normal_collection() {
    use belt::service::{context::Context, control};
    let (_root, spec, input) = control_fixture();
    let mut context = Context::load(spec.env.clone(), input.clone(), spec.clone()).unwrap();
    context.config.prepare_commands = vec![vec![
        "/bin/sh".into(),
        "-c".into(),
        "printf preparation > prepared.txt".into(),
    ]];
    context
        .config
        .outputs
        .push(belt::config::resolve::OutputSpec {
            name: "kept".into(),
            paths: vec!["output.txt".into()],
            required: true,
            when: belt::config::model::OutputWhen::Always,
        });
    let (_tx, mut signals) = tokio::sync::mpsc::unbounded_channel();
    let done = control::exec_mode(
        context,
        vec![
            "/bin/sh".into(),
            "-c".into(),
            "cat prepared.txt > output.txt".into(),
        ],
        None,
        belt::service::submit::Mode {
            in_place: true,
            local: false,
        },
        &mut signals,
    )
    .await
    .unwrap();
    assert_eq!(done.cli_exit_code, 0);
    assert!(done.snapshot.unwrap().in_place);
    assert_eq!(
        std::fs::read_to_string(input.join("output.txt")).unwrap(),
        "preparation"
    );
    let task = done.task_id.unwrap();
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    assert_eq!(store.attempts_of_task(&task).unwrap().len(), 1);
    shutdown(&load(&spec)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_place_retry_rejects_original_subdirectory_replaced_by_external_symlink() {
    use belt::{
        ids::{RunId, TaskId},
        service::{completion::Target, control},
    };
    let (root, spec, input) = control_fixture();
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.name", "Fixture"],
        vec!["config", "user.email", "fixture@example.invalid"],
    ] {
        assert!(Command::new("git")
            .args(args)
            .current_dir(&input)
            .envs(&spec.env)
            .status()
            .unwrap()
            .success());
    }
    let sub = input.join("sub");
    std::fs::create_dir(&sub).unwrap();
    std::fs::write(sub.join("input.txt"), "original subdirectory").unwrap();
    std::fs::write(input.join(".gitignore"), ".env.test\n").unwrap();
    std::fs::write(
        input.join(".belt.toml"),
        "schema_version = 1\n[source]\nsecret_files = [\".env.test\"]\n",
    )
    .unwrap();
    assert!(Command::new("git")
        .args(["add", "."])
        .current_dir(&input)
        .envs(&spec.env)
        .status()
        .unwrap()
        .success());
    assert!(Command::new("git")
        .args(["commit", "-qm", "fixture"])
        .current_dir(&input)
        .envs(&spec.env)
        .status()
        .unwrap()
        .success());
    let secret = input.join(".env.test");
    std::fs::write(&secret, "TOKEN=private-original-secret\n").unwrap();
    start_resident(&spec).await;
    let out = tokio::time::timeout(
        Duration::from_secs(30),
        tokio::process::Command::new(&spec.executable)
            .args([
                "--json",
                "exec",
                "--in-place",
                "--",
                "/bin/sh",
                "-c",
                "printf ran > marker; exit 23",
            ])
            .env_clear()
            .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|v| ("LLVM_PROFILE_FILE", v)))
            .envs(&spec.env)
            .current_dir(&sub)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        out.status.code(),
        Some(23),
        "{} {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let run = RunId::parse(value["result"]["target"]["id"].as_str().unwrap()).unwrap();
    let task = TaskId::parse(value["result"]["task_id"].as_str().unwrap()).unwrap();
    assert!(sub.join("marker").exists());
    shutdown(&load(&spec)).await;
    let saved = input.join("saved-sub");
    std::fs::rename(&sub, &saved).unwrap();
    let outside = root.path().join("outside");
    std::fs::create_dir(&outside).unwrap();
    std::os::unix::fs::symlink(&outside, &sub).unwrap();
    control::retry(&spec, Target::Run(run.clone()))
        .await
        .unwrap();
    let (_tx, mut signals) = tokio::sync::mpsc::unbounded_channel();
    let done = tokio::time::timeout(
        Duration::from_secs(30),
        control::wait(&spec, Target::Run(run), &mut signals),
    )
    .await
    .unwrap()
    .unwrap();
    assert_ne!(done.cli_exit_code, 0);
    assert_ne!(done.cli_exit_code, 23);
    assert!(!outside.join("marker").exists());
    assert_eq!(
        std::fs::read_to_string(saved.join("input.txt")).unwrap(),
        "original subdirectory"
    );
    assert_eq!(
        std::fs::read_to_string(&secret).unwrap(),
        "TOKEN=private-original-secret\n"
    );
    let attempts = CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .attempts_of_task(&task)
        .unwrap();
    assert_eq!(attempts.len(), 2);
    assert!(attempts[1].receipts.running_at_ms.is_none());
    shutdown(&load(&spec)).await;
    assert!(input.is_dir());
    assert!(saved.join("marker").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_outputs_sigint_drains_blocked_tar_worker_before_releasing_pin() {
    use std::os::fd::OwnedFd;
    let (root, spec, _) = control_fixture();
    let mut builder = tar::Builder::new(Vec::new());
    for n in 0..2048 {
        let mut header = tar::Header::new_gnu();
        header.set_size(1);
        header.set_mode(0o600);
        header.set_cksum();
        builder
            .append_data(&mut header, format!("member-{n:04}"), b"x".as_slice())
            .unwrap();
    }
    let bytes = builder.into_inner().unwrap();
    let (run, task, attempt, _) =
        seed_public_output(&spec, &bytes, belt::wire::ArtifactEncoding::TarV1);
    let (_unconsumed, writer) = std::os::unix::net::UnixStream::pair().unwrap();
    let stdout: OwnedFd = writer.into();
    let temporary = root.path().join("reader-tmp");
    std::fs::create_dir(&temporary).unwrap();
    std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut child = tokio::process::Command::new(&spec.executable)
        .args(["--json", "outputs", run.as_str(), "--dir"])
        .arg(root.path().join("exported"))
        .env_clear()
        .envs(&spec.env)
        .env("TMPDIR", &temporary)
        .env("PATH", "/no-programs")
        .current_dir(root.path())
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    assert!(pid > 1);
    let identity = belt::platform::process_start_identity(pid);
    assert!(identity.identity().is_some());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(child.try_wait().unwrap().is_none());
            if root
                .path()
                .join("exported")
                .join(task.as_str())
                .join(attempt.as_str())
                .join("bundle/member-0000")
                .exists()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // The bounded channel and unread stdout leave the owned worker mid-export.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(child.try_wait().unwrap().is_none());
    let gc_owner = CoordinatorStore::open(&spec.state_dir, 10).unwrap();
    assert!(
        matches!(gc_owner.result_gc_guard(&run), Err(belt::storage::StorageError::Io(e)) if e.kind()==std::io::ErrorKind::WouldBlock)
    );
    let epoch = gc_owner.epoch();
    drop(gc_owner);
    assert_eq!(belt::platform::process_start_identity(pid), identity);
    assert!(belt::platform::signal_pid(pid, libc::SIGINT));
    let status = tokio::time::timeout(Duration::from_secs(3), child.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.code(), Some(130));

    assert_eq!(
        CoordinatorStore::open_read_only(&spec.state_dir)
            .unwrap()
            .epoch(),
        epoch
    );
    let gc_owner = CoordinatorStore::open(&spec.state_dir, 11).unwrap();
    drop(gc_owner.result_gc_guard(&run).unwrap());
    drop(gc_owner);
    assert!(
        !CoordinatorStore::open_read_only(&spec.state_dir)
            .unwrap()
            .completion(belt::service::completion::Target::Run(run))
            .unwrap()
            .cancel_requested
    );
    let members = root
        .path()
        .join("exported")
        .join(task.as_str())
        .join(attempt.as_str())
        .join("bundle");
    let names = std::fs::read_dir(&members)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect::<Vec<_>>();
    assert!(!names.is_empty() && names.len() < 2048);
    assert!(
        names
            .iter()
            .all(|name| name.to_str().unwrap().starts_with("member-")),
        "owned destination temp leaked"
    );
    assert_eq!(
        std::fs::read_dir(&temporary).unwrap().count(),
        0,
        "output reader leaked a temporary file"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn capability_cli_named_profile_and_requires_use_actual_path_and_freeze_retry() {
    use belt::service::{completion::Target, control};
    use belt::toolchain::capability::ExecutionRequirements;
    let (root, spec, input) = control_fixture();
    let bin = root.path().join("profile-bin");
    // The host tools this test does not use are answered by the fixture.
    let stubs = root.path().join("tool-stubs");
    std::fs::create_dir(&bin).unwrap();
    crate::common::write_executable(&bin.join("node"), "#!/bin/sh\nprintf 'v22.0.0\\n'\n");
    // The shell is named through a symlink, as /bin/sh is on many Linux hosts.
    let shell = root.path().join("shell-link/sh");
    std::fs::create_dir(shell.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink("/bin/sh", &shell).unwrap();
    let profile_text=format!("schema_version=1\nactive='node22'\n[profiles.node22]\npath=[{:?}, {stubs:?}, '/usr/bin', '/bin']\nshell={shell:?}\ncache_namespace='node22'\nrequired_tools=['node']\nallowed_env=['MARKER','GIT_CONFIG_GLOBAL','GIT_CONFIG_NOSYSTEM','LLVM_PROFILE_FILE']\n[profiles.node22.env]\nMARKER='profile-constant'\n",bin.to_str().unwrap());
    std::fs::write(spec.worker_state_dir.join("profiles.toml"), profile_text).unwrap();
    std::fs::set_permissions(
        spec.worker_state_dir.join("profiles.toml"),
        std::fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    std::fs::write(
        input.join(".belt.toml"),
        "schema_version=1\n[[outputs]]\nname='report'\npaths=['report.txt']\nrequired=true\nwhen='always'\n",
    ).unwrap();
    start_resident(&spec).await;
    // The command holds until the test releases it: what the worker accepted
    // is read meanwhile, because once the parent acknowledges a result the
    // worker keeps no copy of it.
    let hold = root.path().join("profile-hold");
    let gate = root.path().join("profile-gate");
    let script = format!("test \"$(node --version)\" = v22.0.0 && test \"$MARKER\" = profile-constant || exit 99; echo report > report.txt; : > '{hold}'; while [ ! -f '{gate}' ]; do kill -0 {owner} 2>/dev/null || exit 1; /bin/sleep 0.05; done; exit 23", hold = hold.display(), gate = gate.display(), owner = std::process::id());
    let expected = ExecutionRequirements::parse(Some("node22".into()), &["node".into()]).unwrap();
    let held = |what: &'static str| {
        let end = std::time::Instant::now() + Duration::from_secs(30);
        while !hold.exists() {
            assert!(std::time::Instant::now() < end, "{what} never started");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    // The attempt that is held now: the only directory the worker has that was
    // not there before.
    let attempt_dirs = || -> Vec<String> {
        std::fs::read_dir(spec.worker_state_dir.join("attempts"))
            .map(|d| {
                d.map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                    .collect()
            })
            .unwrap_or_default()
    };
    let view = |known: &[String]| {
        let fresh: Vec<String> = attempt_dirs()
            .into_iter()
            .filter(|d| !known.contains(d))
            .collect();
        assert_eq!(fresh.len(), 1, "{fresh:?}");
        let attempt = belt::ids::AttemptId::parse(&fresh[0]).unwrap();
        let worker = belt::storage::WorkerStore::open_read_only(&spec.worker_state_dir).unwrap();
        let accepted = worker.get(&attempt).unwrap().unwrap();
        let payload: belt::wire::AttemptPayload =
            serde_json::from_value(accepted.spec.clone()).unwrap();
        assert_eq!(payload.requirements, expected);
        assert_eq!(payload.outputs.len(), 1);
        assert_eq!(payload.outputs[0].name, "report");
        assert!(!accepted.spec["_worker_profile_fingerprint"].is_null());
        fresh
    };
    start_resident(&spec).await;
    let known_before = attempt_dirs();
    let child = tokio::process::Command::new(&spec.executable)
        .args([
            "--json",
            "exec",
            "--profile",
            "node22",
            "--requires",
            "node",
            "--",
            "/bin/sh",
            "-c",
            &script,
        ])
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|v| ("LLVM_PROFILE_FILE", v)))
        .envs(&spec.env)
        .current_dir(&input)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    held("the first attempt");
    let first_dir = view(&known_before);
    std::fs::write(&gate, "").unwrap();
    let output = tokio::time::timeout(Duration::from_secs(30), child.wait_with_output())
        .await
        .unwrap_or_else(|elapsed| {
            diagnose_coordinator(&spec);
            diagnose_worker(&spec);
            panic!("named-profile exec did not finish: {elapsed}");
        })
        .unwrap();
    if output.status.code() != Some(23) {
        diagnose_worker(&spec);
    }
    assert_eq!(
        output.status.code(),
        Some(23),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let initial: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let run = belt::ids::RunId::parse(initial["result"]["target"]["id"].as_str().unwrap()).unwrap();
    let task = belt::ids::TaskId::parse(initial["result"]["task_id"].as_str().unwrap()).unwrap();
    std::fs::remove_file(&hold).unwrap();
    std::fs::remove_file(&gate).unwrap();
    std::fs::write(input.join(".belt.toml"), "invalid [ config").unwrap();
    let retry = tokio::process::Command::new(&spec.executable)
        .args(["--json", "retry", run.as_str()])
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|v| ("LLVM_PROFILE_FILE", v)))
        .envs(&spec.env)
        .current_dir(&input)
        .output()
        .await
        .unwrap();
    assert!(
        retry.status.success(),
        "{}",
        String::from_utf8_lossy(&retry.stderr)
    );
    held("the retry");
    view(&first_dir);
    std::fs::write(&gate, "").unwrap();
    let (_sender, mut signals) = tokio::sync::mpsc::unbounded_channel();
    let report = tokio::time::timeout(
        Duration::from_secs(30),
        control::wait(&spec, Target::Run(run), &mut signals),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(report.cli_exit_code, 23);
    let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let attempts = owner.attempts_of_task(&task).unwrap();
    assert_eq!(attempts.len(), 2);
    for attempt in attempts {
        let artifacts = owner.persisted_artifacts(&attempt.attempt_id).unwrap();
        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].0, "report");
    }
    shutdown(&load(&spec)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_exec_nested_git_cwd_uses_snapshot_root_and_preserves_in_place() {
    let (root, mut spec) = fixture();
    spec.env.insert(
        "PATH".into(),
        private_tool_path(root.path(), &["git", "fast-worktree"]),
    );
    let repo = root.path().join("project");
    let sub = repo.join("sub");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::write(repo.join("parent.txt"), "root input").unwrap();
    std::fs::write(sub.join("input.txt"), "committed nested input").unwrap();
    for args in [
        vec!["init", "-q"],
        vec!["config", "user.name", "Fixture"],
        vec!["config", "user.email", "fixture@example.invalid"],
        vec!["add", "."],
        vec!["commit", "-qm", "nested fixture"],
    ] {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    std::fs::write(sub.join("input.txt"), "dirty nested input").unwrap();
    let config = root.path().join(".config/belt");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(
        config.join("config.toml"),
        "schema_version = 1\n[coordinator]\nheartbeat_seconds = 1\nstale_seconds = 3\n",
    )
    .unwrap();
    let retained = config.join("coordinator.json");
    belt::service::bootstrap::write_input(&retained, &spec).unwrap();
    let mut child = tokio::process::Command::new(&spec.executable)
        .args(belt::service::bootstrap::daemon_argv(&retained).unwrap())
        .env_clear()
        .envs(&spec.env)
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let client = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            assert!(
                child.try_wait().unwrap().is_none(),
                "private owner exited early"
            );
            if let Ok(store) = CoordinatorStore::open_read_only(&spec.state_dir) {
                if let Ok(client) = Client::load(&spec.state_dir, store.cluster_id().clone()) {
                    if matches!(
                        client.request(Operation::Ping).await,
                        Ok(Reply::Ready { .. })
                    ) {
                        break client;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    start_resident(&spec).await;
    let results = async {
        for in_place in [false, true] {
            let marker = if in_place { "nested-in-place" } else { "nested-snapshot" };
            let script = format!("set -eu; test \"$(cat input.txt)\" = 'dirty nested input'; test \"$(cat ../parent.txt)\" = 'root input'; test \"${{PWD##*/}}\" = sub; printf '%s' {marker} > proof.txt; cat proof.txt");
            let mut command = tokio::process::Command::new(&spec.executable);
            command.args(["--json", "exec"]);
            if in_place { command.arg("--in-place"); }
            let output = tokio::time::timeout(Duration::from_secs(40), command.args(["--", "/bin/sh", "-c", &script]).env_clear().envs(&spec.env).current_dir(&sub).output()).await.map_err(|_| "nested exec timed out".to_string())?.map_err(|e|e.to_string())?;
            if !output.status.success() { return Err(format!("nested exec failed: {} {}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr))); }
            let value: serde_json::Value = serde_json::from_slice(&output.stdout).map_err(|e|e.to_string())?;
            if value["result"]["snapshot"]["in_place"].as_bool().unwrap_or(false) != in_place { return Err("wrong execution mode".into()); }
            let task = value["result"]["task_id"].as_str().ok_or("missing task id")?;
            let logs = tokio::process::Command::new(&spec.executable).args(["logs", task]).env_clear().envs(&spec.env).current_dir(&sub).output().await.map_err(|e|e.to_string())?;
            if !logs.status.success() || !String::from_utf8_lossy(&logs.stdout).contains(marker) { return Err("nested command did not produce its expected collected log".into()); }
            if in_place {
                if std::fs::read_to_string(sub.join("proof.txt")).map_err(|e|e.to_string())? != marker { return Err("in-place command did not write in the original subdirectory".into()); }
            } else if sub.join("proof.txt").exists() { return Err("snapshot command changed the original subdirectory".into()); }
        }
        Ok::<_, String>(())
    }.await;
    shutdown(&client).await;
    assert!(child.wait().await.unwrap().success());
    results.unwrap();
    assert_eq!(
        std::fs::read_to_string(sub.join("input.txt")).unwrap(),
        "dirty nested input"
    );
    assert_eq!(
        std::fs::read_to_string(repo.join("parent.txt")).unwrap(),
        "root input"
    );
}

#[tokio::test]
async fn estimate_offline_100_calls_without_git_leave_db_epoch_and_source_roots_unchanged() {
    let (_root, mut spec, input) = control_fixture();
    let store = CoordinatorStore::open(&spec.state_dir, 1).unwrap();
    let epoch = store.epoch();
    drop(store);
    let db = std::fs::read(spec.state_dir.join("coordinator.db")).unwrap();
    spec.env.insert("PATH".into(), "/nonexistent".into());
    for _ in 0..100 {
        let context =
            belt::service::context::Context::discover_estimate(spec.env.clone(), input.clone())
                .unwrap();
        let answer = belt::service::estimate::command(context, vec!["echo".into(), "hello".into()])
            .await
            .unwrap();
        assert!(!answer.online);
        assert!(answer.conditional && answer.decision.is_none() && answer.forecasts.is_empty());
    }
    assert_eq!(
        db,
        std::fs::read(spec.state_dir.join("coordinator.db")).unwrap()
    );
    assert_eq!(
        CoordinatorStore::open_read_only(&spec.state_dir)
            .unwrap()
            .epoch(),
        epoch
    );
    assert!(!spec.state_dir.join("parent").exists());
    assert!(!spec.state_dir.join("startup.lock").exists());
    assert!(!spec.state_dir.join("sources").exists());
    assert!(!spec.worker_state_dir.join("traffic").exists());
    assert!(!worker_traffic(&spec.env).state_dir.exists());
    assert!(!spec.worker_state_dir.join("clones").exists());
}

#[tokio::test]
async fn estimate_known_task_without_database_does_not_initialize_state() {
    let (_root, spec, input) = control_fixture();
    let missing = belt::ids::TaskId::generate();
    let error = belt::service::estimate::task(spec.clone(), missing.clone())
        .await
        .unwrap_err();
    assert_eq!(error.code, belt::error::ErrorCode::InvalidInput);
    let output = tokio::process::Command::new(&spec.executable)
        .args(["estimate", "--task", missing.as_str(), "--json"])
        .env_clear()
        .envs(&spec.env)
        .current_dir(&input)
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    assert!(!spec.state_dir.join("coordinator.db").exists());
    assert!(!spec.state_dir.join("owner.json").exists());
    assert!(!spec.state_dir.join("startup.lock").exists());
    assert!(!spec.state_dir.join("sources").exists());
    assert!(!spec.worker_state_dir.join("traffic").exists());
    assert!(!worker_traffic(&spec.env).state_dir.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn estimate_reads_real_worker_execution_history_through_authenticated_owner() {
    let (root, mut spec, repo) = control_fixture();
    // This history test needs the real workspace tool, but no optional host
    // managers. Keep Inspect independent of unrelated tool startup latency.
    // (belt's own fast-worktree, as a worker runs it)
    let bin = root.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_belt"), bin.join("fast-worktree")).unwrap();
    spec.env
        .insert("PATH".into(), format!("{}:/usr/bin:/bin", bin.display()));
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    git(&["init", "-q"]);
    git(&["config", "user.email", "fixture@example.invalid"]);
    git(&["config", "user.name", "Fixture"]);
    git(&["add", "."]);
    git(&["commit", "-qm", "fixture"]);
    // The retained fixture input has a deliberately minimal PATH; keep its
    // existing content and start the explicit owned child with the intended env.
    let resident_input = repo.parent().unwrap().join("history-resident.json");
    belt::service::bootstrap::write_input(&resident_input, &spec).unwrap();
    let mut child = tokio::process::Command::new(&spec.executable)
        .args(belt::service::bootstrap::daemon_argv(&resident_input).unwrap())
        .env_clear()
        .envs(&spec.env)
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let client = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            assert!(child.try_wait().unwrap().is_none());
            if let Ok(store) = CoordinatorStore::open_read_only(&spec.state_dir) {
                if let Ok(client) = Client::load(&spec.state_dir, store.cluster_id().clone()) {
                    if matches!(
                        client.request(Operation::Ping).await,
                        Ok(Reply::Ready { .. })
                    ) {
                        break client;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    start_resident(&spec).await;
    let mut successful_task = None;
    for _ in 0..2 {
        let output = tokio::time::timeout(
            Duration::from_secs(40),
            tokio::process::Command::new(&spec.executable)
                .args(["--json", "exec", "--", "/bin/sh", "-c", "sleep 1"])
                .env_clear()
                .envs(&spec.env)
                .current_dir(&repo)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            output.status.success(),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        successful_task =
            Some(belt::ids::TaskId::parse(result["result"]["task_id"].as_str().unwrap()).unwrap());
    }
    let successful_task = successful_task.unwrap();
    // `exec` settles once collection is durable, but the measured terminal tail
    // of that collection reaches the parent's cost writer only afterwards and is
    // visible to estimates once the writer commits it. Both runs share one cost
    // key, so the last run's sample would otherwise replace the first run's
    // between the two estimates below. Wait until the estimate reads it.
    let attempt = match client
        .request(Operation::Task {
            task_id: successful_task.clone(),
        })
        .await
        .unwrap()
    {
        Reply::Task { attempts } => {
            attempts
                .into_iter()
                .find(|attempt| attempt.receipts.collected_at_ms.is_some())
                .unwrap()
                .attempt_id
        }
        other => panic!("{other:?}"),
    };
    let receipt = format!("terminal-tail:{attempt}:");
    let costs = spec.state_dir.join("parent/stats/costs-v1.sqlite");
    let first_known = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let observed = rusqlite::Connection::open_with_flags(
                &costs,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .and_then(|db| {
                db.query_row(
                    "SELECT observed FROM costs WHERE substr(receipt,1,length(?1))=?1",
                    [&receipt],
                    |row| row.get::<_, i64>(0),
                )
            })
            .ok();
            if let Some(observed) = observed {
                let estimate = belt::service::estimate::task(spec.clone(), successful_task.clone())
                    .await
                    .unwrap();
                if estimate.components.first().is_some_and(|entry| {
                    entry.costs.collection.observed_monotonic_ms == u64::try_from(observed).ok()
                }) {
                    break estimate;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(first_known.online);
    assert_eq!(first_known.forecasts.len(), 1, "{}", first_known.human());
    assert_ne!(
        first_known.forecasts[0].target.runtime_source,
        belt::wire::RuntimeSource::Measured
    );
    assert!(!first_known.components.is_empty());
    // This uses the successful transfer/collection producers, not hand-inserted stats.
    assert!(
        first_known.components.iter().any(|entry| matches!(
            entry.costs.collection.kind,
            belt::scheduler::measured::EvidenceKind::Measured
        )),
        "{:?}",
        first_known.components
    );
    std::fs::write(
        repo.join("input.txt"),
        "changed after successful captured execution",
    )
    .unwrap();
    std::fs::write(
        repo.join(".belt.toml"),
        "deliberately invalid current project config",
    )
    .unwrap();
    let changed = belt::service::estimate::task(spec.clone(), successful_task.clone())
        .await
        .unwrap();
    assert_eq!(
        changed.forecasts[0].target.plan_digest,
        first_known.forecasts[0].target.plan_digest
    );
    assert_eq!(
        serde_json::to_value(&changed.components[0].costs.collection.provenance).unwrap(),
        serde_json::to_value(&first_known.components[0].costs.collection.provenance).unwrap()
    );
    assert_eq!(
        changed.components[0].costs.collection.ms,
        first_known.components[0].costs.collection.ms
    );
    // Remove intentionally invalid config before exercising the original raw-command path.
    std::fs::remove_file(repo.join(".belt.toml")).unwrap();
    let history = task_traffic_controller::history::read_all(
        &worker_traffic(&spec.env).state_dir.join("history.jsonl"),
    )
    .unwrap();
    assert_eq!(history.len(), 2);
    assert!(history.iter().all(|record| record.wall_secs >= 1.0
        && record.exit_code == 0
        && record.measurement_id.is_some()));
    let context =
        belt::service::context::Context::discover_estimate(spec.env.clone(), repo.clone()).unwrap();
    let answer = belt::service::estimate::command(
        context,
        vec!["/bin/sh".into(), "-c".into(), "sleep 1".into()],
    )
    .await
    .unwrap();
    shutdown(&client).await;
    assert!(child.wait().await.unwrap().success());
    let before_startup_lock = spec.state_dir.join("startup.lock").exists();
    let before_db = std::fs::read(spec.state_dir.join("coordinator.db")).unwrap();
    let before_epoch = CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .epoch();
    // Public CLI task mode must work from a changed checkout with no Git in PATH.
    let mut offline_env = spec.env.clone();
    offline_env.insert("PATH".into(), "/nonexistent".into());
    std::fs::write(repo.join(".belt.toml"), "invalid project config").unwrap();
    for _ in 0..100 {
        let offline = belt::service::estimate::task(spec.clone(), successful_task.clone())
            .await
            .unwrap();
        assert!(!offline.online && offline.decision.is_none());
        assert_eq!(offline.source_kind, "captured");
    }
    let output = tokio::process::Command::new(&spec.executable)
        .args(["estimate", "--task", successful_task.as_str(), "--json"])
        .env_clear()
        .envs(&offline_env)
        .current_dir(&repo)
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["result"]["online"], false);
    assert_eq!(value["result"]["source_kind"], "captured");
    let unknown = belt::service::estimate::task(spec.clone(), belt::ids::TaskId::generate())
        .await
        .unwrap_err();
    assert_eq!(unknown.code, belt::error::ErrorCode::NotFound);
    let invalid = tokio::process::Command::new(&spec.executable)
        .args(["estimate", "--task", "not-a-task", "--json"])
        .env_clear()
        .envs(&offline_env)
        .current_dir(&repo)
        .output()
        .await
        .unwrap();
    let value: serde_json::Value = serde_json::from_slice(&invalid.stdout).unwrap();
    assert_eq!(value["error"]["code"], "INVALID_INPUT");
    assert_eq!(
        before_db,
        std::fs::read(spec.state_dir.join("coordinator.db")).unwrap()
    );
    assert_eq!(
        before_epoch,
        CoordinatorStore::open_read_only(&spec.state_dir)
            .unwrap()
            .epoch()
    );
    assert_eq!(
        before_startup_lock,
        spec.state_dir.join("startup.lock").exists()
    );
    assert!(answer.online, "{}", answer.human());
    assert_eq!(answer.forecasts.len(), 1, "{}", answer.human());
    let forecast = &answer.forecasts[0];
    assert_eq!(
        forecast.target.runtime_source,
        belt::wire::RuntimeSource::Measured,
        "{}",
        answer.human()
    );
    assert_eq!(forecast.target.history_count, 2);
    assert!(forecast.target.execution_ms.is_some());
    assert!(forecast.target.conditional);
}

// Publish a valid same-plan, same-version replacement in this fixture's own
// private root. Only the node script comment and its exact tree identity change;
// both the receipt validator and registry detection must accept the replacement.
fn replace_private_node_receipt(
    state: &std::path::Path,
    profile: &belt::toolchain::profile::Profile,
    bundle: &belt::toolchain::contract::FrozenBundle,
    node: &std::path::Path,
) {
    use belt::toolchain::{
        adapters::{Availability, FileIdentity, InstallationReceipt},
        registry::Registry,
        versions::ToolId,
    };
    let registry = Registry::load(state, profile, profile.report().profile_fingerprint).unwrap();
    let tool = ToolId::parse("node").unwrap();
    let evidence = bundle.evidence.iter().find(|e| e.tool == tool).unwrap();
    let request = registry
        .request(&bundle.frozen, &tool, Some(evidence))
        .unwrap();
    let plan = belt::toolchain::adapters::plan(
        request.kind,
        &request.frozen,
        &request.tool,
        &request.evidence,
        &request.private_root,
        &request.host,
    )
    .unwrap();
    let path = plan.root().join("receipt.json");
    let mut value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let previous: InstallationReceipt = serde_json::from_value(value.clone()).unwrap();
    previous.validate(&plan).unwrap();
    let mut bytes = std::fs::read(node).unwrap();
    bytes.extend_from_slice(
        format!("\n# valid replacement after {}\n", previous.digest()).as_bytes(),
    );
    // A finished install is sealed read-only; open the one file for this
    // replacement and seal it again, as it was.
    let sealed = std::fs::metadata(node).unwrap().permissions();
    std::fs::set_permissions(node, std::fs::Permissions::from_mode(sealed.mode() | 0o200)).unwrap();
    std::fs::write(node, bytes).unwrap();
    std::fs::set_permissions(node, sealed).unwrap();
    let identity = FileIdentity::capture(node).unwrap();
    let entry = value["tree"]["files"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|file| file["path"].as_str() == node.to_str())
        .unwrap();
    *entry = serde_json::to_value(identity).unwrap();
    let replacement: InstallationReceipt = serde_json::from_value(value).unwrap();
    replacement.validate(&plan).unwrap();
    assert_eq!(replacement.version(), previous.version());
    assert_ne!(replacement.digest(), previous.digest());
    std::fs::write(path, serde_json::to_vec(&replacement).unwrap()).unwrap();
    let Availability::Installed(detected) = registry.detect(&request).unwrap() else {
        panic!("valid replacement must remain installed");
    };
    assert_eq!(detected.digest(), replacement.digest());
    let version = Command::new(node)
        .arg("--version")
        .env_clear()
        .output()
        .unwrap();
    assert!(version.status.success());
    assert_eq!(version.stdout, b"v20.0.0\n");
}

/// A42, the not-installable half: a pinned version the operator never
/// authorized leaves no compatible worker (`blocked: no_compatible_worker`,
/// `capability_mismatch`) before the command or any manager runs, and the base
/// profile stays as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frozen_toolchain_public_exec_blocks_what_cannot_be_installed_before_running() {
    use belt::toolchain::profile::Profile;
    let (root, spec, input) = control_fixture();
    let host = root.path().join("private-managers");
    let stubs = root.path().join("tool-stubs");
    std::fs::create_dir(&host).unwrap();
    crate::common::write_executable(&host.join("node"), "#!/bin/sh\nprintf 'v22.0.0\\n'\n");
    let profile_text = format!("schema_version=1\nactive='base22'\n[profiles.base22]\npath=[{:?},{stubs:?},'/usr/bin','/bin']\nshell='/bin/sh'\ncache_namespace='base22'\nrequired_tools=['node']\nallowed_env=['GIT_CONFIG_GLOBAL','GIT_CONFIG_NOSYSTEM','LLVM_PROFILE_FILE']\n", host.to_str().unwrap());
    let profile_file = spec.worker_state_dir.join("profiles.toml");
    std::fs::write(&profile_file, &profile_text).unwrap();
    std::fs::set_permissions(&profile_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    let profile = Profile::load(&spec.worker_state_dir, &spec.env).unwrap();
    let manager = format!(
        "#!/bin/sh\nprintf '%s\\n' \"$1\" >> '{}/calls'\n",
        host.display()
    );
    crate::common::write_executable(&host.join("manager"), &manager);
    crate::common::write_executable(&host.join("node-build"), &manager);
    let registry = format!("schema_version=1\nactive_profile='base22'\nprofile_definition={:?}\n[[recipes]]\ntool='node'\nkind='Nodenv'\nmanager={:?}\ndependencies=[{:?}]\nsearch_path=[{:?}{}]\ninventory=['20.0.0']\n", profile.definition_digest().as_str(), host.join("manager").to_str().unwrap(),host.join("node-build").to_str().unwrap(),host.to_str().unwrap(), crate::common::system_search_path_toml());
    let registry_file = spec.worker_state_dir.join("toolchains.toml");
    std::fs::write(&registry_file, registry).unwrap();
    std::fs::set_permissions(&registry_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    let escaped = host.join("consumer-ran");
    let script = format!("echo unsafe > '{}'", escaped.display());
    // The pinned Node version is not in the operator inventory.
    std::fs::write(input.join(".node-version"), "21.0.0\n").unwrap();
    let context =
        belt::service::context::Context::load(spec.env.clone(), input.clone(), spec.clone())
            .unwrap();
    let accepted =
        belt::service::submit::command(context, vec!["/bin/sh".into(), "-c".into(), script], None)
            .await
            .unwrap();
    let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let mut waiting = None;
    for _ in 0..600 {
        waiting =
            owner.events_after(0, 512).unwrap().into_iter().find(|e| {
                e.kind == "task_waiting" && e.payload["task"] == accepted.task_id.as_str()
            });
        if waiting.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let payload = waiting
        .expect("the task must be reported as blocked")
        .payload;
    assert_eq!(payload["blocked_reason"], "no_compatible_worker");
    assert_eq!(payload["decision"]["winner"], serde_json::Value::Null);
    assert_eq!(
        payload["decision"]["excluded"][0]["why"], "capability_mismatch",
        "{payload}"
    );
    assert!(!escaped.exists(), "the command ran anyway");
    assert!(!host.join("calls").exists(), "a manager ran");
    assert_eq!(std::fs::read_to_string(profile_file).unwrap(), profile_text);
    shutdown(&load(&spec)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frozen_toolchain_public_exec_installs_once_activates_setup_isolates_and_retries() {
    use belt::service::{completion::Target, context::Context, control};
    use belt::toolchain::profile::Profile;
    let (root, spec, input) = control_fixture();
    let host = root.path().join("private-managers");
    // The host tools this test does not use are answered by the fixture.
    let stubs = root.path().join("tool-stubs");
    std::fs::create_dir(&host).unwrap();
    crate::common::write_executable(&host.join("node"), "#!/bin/sh\nprintf 'v22.0.0\\n'\n");
    // Both commands are alive at once: the second waits for the first, which
    // has to be admitted meanwhile. The default admission budget is the
    // host's core count and the default weight is 2, so on a 3-core host the
    // first stays ready until the second gave up; a busy host holds a start
    // as well. This test is about toolchains, so its admission is fixed here
    // instead of taken from the host.
    let traffic_config = worker_traffic(&spec.env).config_file;
    let traffic = traffic_config.parent().unwrap();
    std::fs::create_dir_all(traffic).unwrap();
    std::fs::set_permissions(traffic, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(
        &traffic_config,
        "budget = 8\ncpu_threshold_percent = 100.0\nmemory_reserve_mib = 0\n",
    )
    .unwrap();
    let profile_text = format!("schema_version=1\nactive='base22'\n[profiles.base22]\npath=[{:?},{stubs:?},'/usr/bin','/bin']\nshell='/bin/sh'\ncache_namespace='base22'\nrequired_tools=['node']\nallowed_env=['GIT_CONFIG_GLOBAL','GIT_CONFIG_NOSYSTEM','LLVM_PROFILE_FILE']\n", host.to_str().unwrap());
    let profile_file = spec.worker_state_dir.join("profiles.toml");
    std::fs::write(&profile_file, &profile_text).unwrap();
    std::fs::set_permissions(&profile_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    let profile = Profile::load(&spec.worker_state_dir, &spec.env).unwrap();
    let manager = format!(
        r#"#!/bin/sh
set -eu
printf '%s\n' "$1" >> '{host}/calls'
version="$1"
bin="$NODENV_ROOT/versions/$version/bin"
/bin/mkdir -p "$bin"
/usr/bin/printf '#!/bin/sh\necho v%s\n' "$version" > "$bin/node"
/bin/chmod 700 "$bin/node"
"#,
        host = host.display()
    );
    crate::common::write_executable(&host.join("manager"), &manager);
    crate::common::write_executable(&host.join("node-build"), &manager);
    let registry = format!("schema_version=1\nactive_profile='base22'\nprofile_definition={:?}\n[[recipes]]\ntool='node'\nkind='Nodenv'\nmanager={:?}\ndependencies=[{:?}]\nsearch_path=[{:?}{}]\ninventory=['20.0.0','22.0.0']\n", profile.definition_digest().as_str(), host.join("manager").to_str().unwrap(),host.join("node-build").to_str().unwrap(),host.to_str().unwrap(), crate::common::system_search_path_toml());
    let registry_file = spec.worker_state_dir.join("toolchains.toml");
    std::fs::write(&registry_file, registry).unwrap();
    std::fs::set_permissions(&registry_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::write(input.join(".node-version"), "20.0.0\n").unwrap();
    // The public submit capture path, with the existing project builder enabled.
    let mut context = Context::load(spec.env.clone(), input.clone(), spec.clone()).unwrap();
    context.config.prepare_commands = vec![vec![
        "/bin/sh".into(),
        "-c".into(),
        "node --version > prepared-node.txt".into(),
    ]];
    let ready = host.join("node20-ready");
    let release = host.join("node20-release");
    let first_script = format!("test \"$(node --version)\" = v20.0.0 && test \"$(cat prepared-node.txt)\" = v20.0.0 || exit 91; : > '{}'; while [ ! -f '{}' ]; do kill -0 {owner} 2>/dev/null || exit 1; /bin/sleep 0.05; done; test \"$(node --version)\" = v20.0.0 || exit 93; exit 23", ready.display(), release.display(), owner = std::process::id());
    let first = belt::service::submit::command(
        context,
        vec!["/bin/sh".into(), "-c".into(), first_script],
        None,
    )
    .await
    .unwrap();
    // A different snapshot requests Node22 without changing operator defaults.
    std::fs::write(input.join(".node-version"), "22.0.0\n").unwrap();
    // What the worker accepted is read while each attempt is held: once the
    // parent acknowledges a result the worker keeps no copy of it.
    let view = |attempt: &belt::ids::AttemptId| {
        let worker = belt::storage::WorkerStore::open_read_only(&spec.worker_state_dir).unwrap();
        let accepted = worker.get(attempt).unwrap().unwrap();
        let payload: belt::wire::AttemptPayload = serde_json::from_value(accepted.spec).unwrap();
        let binding: belt::toolchain::contract::ExecutionBinding = serde_json::from_slice(
            &std::fs::read(
                spec.worker_state_dir
                    .join("attempts")
                    .join(attempt.as_str())
                    .join("execution-binding.json"),
            )
            .unwrap(),
        )
        .unwrap();
        (payload.toolchains.unwrap(), binding)
    };
    let held = |what: &'static str| {
        let end = std::time::Instant::now() + Duration::from_secs(45);
        while !ready.exists() {
            assert!(std::time::Instant::now() < end, "{what} never started");
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    held("the first attempt");
    let mut views = Vec::new();
    {
        let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
        let attempts = owner.attempts_of_task(&first.task_id).unwrap();
        assert_eq!(attempts.len(), 1);
        views.push(view(&attempts[0].attempt_id));
    }
    let second_script = format!("test \"$(node --version)\" = v22.0.0 || exit 94; while [ ! -f '{}' ]; do kill -0 {owner} 2>/dev/null || exit 1; /bin/sleep 0.05; done; : > '{}'", ready.display(), release.display(), owner = std::process::id());
    start_resident(&spec).await;
    // The first attempt waits for the release file with no budget of its own;
    // this timeout and the wait below are the only bounds, so load cannot make
    // it give up early.
    let output = tokio::time::timeout(
        Duration::from_secs(120),
        tokio::process::Command::new(&spec.executable)
            .args(["--json", "exec", "--", "/bin/sh", "-c", &second_script])
            .env_clear()
            .envs(&spec.env)
            .current_dir(&input)
            .output(),
    )
    .await
    .expect("the Node22 exec never finished")
    .unwrap();
    if !output.status.success() {
        diagnose_coordinator(&spec);
        diagnose_worker(&spec);
    }
    assert!(
        output.status.success(),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let (_tx, mut signals) = tokio::sync::mpsc::unbounded_channel();
    let done = tokio::time::timeout(
        Duration::from_secs(45),
        control::wait(&spec, Target::Run(first.run_id.clone()), &mut signals),
    )
    .await
    .unwrap()
    .unwrap();
    if done.cli_exit_code != 23 {
        eprintln!("public activation completion: {done:?}");
        let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
        let worker = belt::storage::WorkerStore::open_read_only(&spec.worker_state_dir).unwrap();
        for attempt in owner.attempts_of_task(&first.task_id).unwrap() {
            eprintln!(
                "private preparation diagnostics: {:?}",
                worker
                    .events_of(&attempt.attempt_id, "agent_prepare_failed")
                    .unwrap()
            );
        }
        shutdown(&load(&spec)).await;
        panic!("activated setup and command must both see Node20");
    }
    // Retry keeps the original capture and exact evidence even after changing the checkout.
    std::fs::remove_file(&ready).unwrap();
    std::fs::remove_file(&release).unwrap();
    let before = CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .attempts_of_task(&first.task_id)
        .unwrap();
    control::retry(&spec, Target::Run(first.run_id.clone()))
        .await
        .unwrap();
    held("the retry");
    {
        let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
        let retried: Vec<_> = owner
            .attempts_of_task(&first.task_id)
            .unwrap()
            .into_iter()
            .filter(|a| !before.iter().any(|b| b.attempt_id == a.attempt_id))
            .collect();
        assert_eq!(retried.len(), 1);
        views.push(view(&retried[0].attempt_id));
    }
    std::fs::write(&release, "").unwrap();
    let (_tx, mut signals) = tokio::sync::mpsc::unbounded_channel();
    let done = tokio::time::timeout(
        Duration::from_secs(45),
        control::wait(&spec, Target::Run(first.run_id.clone()), &mut signals),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(done.cli_exit_code, 23);
    std::fs::write(input.join(".node-version"), "20.0.0\n").unwrap();
    let public20 = tokio::process::Command::new(&spec.executable)
        .args([
            "--json",
            "exec",
            "--",
            "/bin/sh",
            "-c",
            "test \"$(node --version)\" = v20.0.0",
        ])
        .env_clear()
        .envs(&spec.env)
        .current_dir(&input)
        .output()
        .await
        .unwrap();
    if !public20.status.success() {
        shutdown(&load(&spec)).await;
        panic!(
            "public Node20 exec failed: {}",
            String::from_utf8_lossy(&public20.stderr)
        );
    }
    let calls = std::fs::read_to_string(host.join("calls")).unwrap();
    assert_eq!(calls.lines().filter(|v| *v == "20.0.0").count(), 1);
    assert_eq!(calls.lines().filter(|v| *v == "22.0.0").count(), 1);
    assert_eq!(std::fs::read_to_string(profile_file).unwrap(), profile_text);
    let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let attempts = owner.attempts_of_task(&first.task_id).unwrap();
    assert_eq!(attempts.len(), 2);
    let worker = belt::storage::WorkerStore::open_read_only(&spec.worker_state_dir).unwrap();
    let mut bundles = Vec::new();
    let mut node20 = None;
    for (bundle, binding) in views {
        bundles.push(bundle);
        node20 = std::env::split_paths(&binding.activation.environment["PATH"])
            .next()
            .map(|bin| bin.join("node"));
        assert_eq!(binding.activation.environment["HOME"], spec.env["HOME"]);
        assert_ne!(binding.fingerprint(), &profile.report().profile_fingerprint);
    }
    assert_eq!(bundles[0], bundles[1]);
    let node20 = node20.unwrap();
    // The binding is already accepted while project setup waits. A fully valid
    // replacement receipt must reject both a later launch and preparation recovery.
    for recover in [false, true] {
        let ready = host.join(if recover {
            "recover-setup-ready"
        } else {
            "waiting-setup-ready"
        });
        let release = host.join(if recover {
            "recover-setup-release"
        } else {
            "waiting-setup-release"
        });
        let escaped = host.join(if recover {
            "recover-consumer-ran"
        } else {
            "waiting-consumer-ran"
        });
        let setup_script = format!(
            ": > '{}'; while [ ! -f '{}' ]; do kill -0 {owner} 2>/dev/null || exit 1; /bin/sleep 0.05; done",
            ready.display(),
            release.display(),
            owner = std::process::id()
        );
        let mut context = Context::load(spec.env.clone(), input.clone(), spec.clone()).unwrap();
        context.config.prepare_commands = vec![vec!["/bin/sh".into(), "-c".into(), setup_script]];
        let consumer_script = format!("echo unsafe > '{}'", escaped.display());
        let waiting = belt::service::submit::command(
            context,
            vec!["/bin/sh".into(), "-c".into(), consumer_script],
            None,
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            while !ready.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let waiting_task = waiting.task_id.clone();
        let accepted = owner
            .attempts_of_task(&waiting.task_id)
            .unwrap()
            .pop()
            .unwrap();
        let binding_path = spec
            .worker_state_dir
            .join("attempts")
            .join(accepted.attempt_id.as_str())
            .join("execution-binding.json");
        let original_binding = std::fs::read(&binding_path).unwrap();
        assert!(worker.launches(&accepted.attempt_id).unwrap().is_empty());
        let payload: belt::wire::AttemptPayload =
            serde_json::from_value(worker.get(&accepted.attempt_id).unwrap().unwrap().spec)
                .unwrap();
        if recover {
            shutdown(&load(&spec)).await;
        }
        replace_private_node_receipt(
            &spec.worker_state_dir,
            &profile,
            payload.toolchains.as_deref().unwrap(),
            &node20,
        );
        // The binding is read while nothing can drop it: the waiting attempt
        // is held by its setup, and the stopped worker runs nothing. A
        // restarted worker refuses the attempt as soon as it recovers it,
        // before any setup, and once the parent acknowledges that refusal
        // the worker keeps nothing of it, so it is not read after `ensure`.
        assert_eq!(std::fs::read(&binding_path).unwrap(), original_binding);
        if recover {
            ensure(spec.clone()).await.unwrap();
        }
        std::fs::write(&release, "release").unwrap();
        let (_tx, mut signals) = tokio::sync::mpsc::unbounded_channel();
        let refused = tokio::time::timeout(
            Duration::from_secs(30),
            control::wait(&spec, Target::Run(waiting.run_id), &mut signals),
        )
        .await
        .unwrap()
        .unwrap();
        if refused.cli_exit_code == 0 || escaped.exists() {
            shutdown(&load(&spec)).await;
            panic!("a waiting/recovered consumer used a replaced installation receipt");
        }
        // The worker no longer has the attempt, so what is left to show is the
        // parent's record: the command never registered or ran.
        let record = owner
            .attempts_of_task(&waiting_task)
            .unwrap()
            .pop()
            .unwrap();
        assert!(record.receipts.command_registered_at_ms.is_none());
        assert!(record.receipts.running_at_ms.is_none());
        assert_eq!(std::fs::read_to_string(host.join("calls")).unwrap(), calls);
    }
    // A running supervisor keeps its accepted immutable execution binding even
    // when a later owner observes drift. It must be adopted, never relaunched.
    let adoption_ready = host.join("adoption-ready");
    let adoption_release = host.join("adoption-release");
    let adoption_script = format!("test \"$(node --version)\" = v20.0.0 || exit 96; : > '{}'; while [ ! -f '{}' ]; do kill -0 {owner} 2>/dev/null || exit 1; /bin/sleep 0.05; done; exit 23", adoption_ready.display(), adoption_release.display(), owner = std::process::id());
    let context = Context::load(spec.env.clone(), input.clone(), spec.clone()).unwrap();
    let adopting = belt::service::submit::command(
        context,
        vec!["/bin/sh".into(), "-c".into(), adoption_script],
        None,
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while !adoption_ready.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let active = owner
        .attempts_of_task(&adopting.task_id)
        .unwrap()
        .pop()
        .unwrap();
    let binding_path = spec
        .worker_state_dir
        .join("attempts")
        .join(active.attempt_id.as_str())
        .join("execution-binding.json");
    let accepted_binding = std::fs::read(&binding_path).unwrap();
    assert_eq!(worker.launches(&active.attempt_id).unwrap().len(), 1);
    let active_payload: belt::wire::AttemptPayload =
        serde_json::from_value(worker.get(&active.attempt_id).unwrap().unwrap().spec).unwrap();
    shutdown(&load(&spec)).await;
    replace_private_node_receipt(
        &spec.worker_state_dir,
        &profile,
        active_payload.toolchains.as_deref().unwrap(),
        &node20,
    );
    ensure(spec.clone()).await.unwrap();
    assert_eq!(std::fs::read(&binding_path).unwrap(), accepted_binding);
    assert_eq!(worker.launches(&active.attempt_id).unwrap().len(), 1);
    std::fs::write(&adoption_release, "release").unwrap();
    let (_tx, mut signals) = tokio::sync::mpsc::unbounded_channel();
    let adopted = tokio::time::timeout(
        Duration::from_secs(30),
        control::wait(&spec, Target::Run(adopting.run_id), &mut signals),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(adopted.cli_exit_code, 23);
    // The launch count above was read while the command was held and after
    // the owner's recovery; the worker keeps nothing once the result is
    // acknowledged, so what is left is that the same attempt ended, once.
    let attempts = owner.attempts_of_task(&adopting.task_id).unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].attempt_id, active.attempt_id);
    assert!(attempts[0].receipts.running_at_ms.is_some());
    // Invalid bytes still block a new task without repair/install, independently
    // of the valid replacement receipt checks above.
    let sealed = std::fs::metadata(&node20).unwrap().permissions();
    std::fs::set_permissions(
        &node20,
        std::fs::Permissions::from_mode(sealed.mode() | 0o200),
    )
    .unwrap();
    crate::common::write_executable(&node20, "#!/bin/sh\necho v99.0.0\n");
    let escaped = host.join("drift-consumer-ran");
    let drift_script = format!("echo unsafe > '{}'", escaped.display());
    let drift = tokio::process::Command::new(&spec.executable)
        .args(["--json", "exec", "--", "/bin/sh", "-c", &drift_script])
        .env_clear()
        .envs(&spec.env)
        .current_dir(&input)
        .output()
        .await
        .unwrap();
    // Nothing holds the modified install any more, so the next preparation
    // discards it and installs it once again: the task runs on a fresh copy
    // (the manager ran once more), never on the modified bytes.
    assert!(
        drift.status.success(),
        "{}",
        String::from_utf8_lossy(&drift.stderr)
    );
    assert!(escaped.exists());
    let after = std::fs::read_to_string(host.join("calls")).unwrap();
    assert!(
        after.starts_with(&calls) && after.len() > calls.len(),
        "{after}"
    );
    assert_ne!(
        std::fs::read(&node20).unwrap(),
        b"#!/bin/sh\necho v99.0.0\n"
    );
    let native = Command::new(host.join("node"))
        .arg("--version")
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(native.stdout, b"v22.0.0\n");
    shutdown(&load(&spec)).await;
}

#[test]
fn ci_plan_public_cli_frozen_worktree_commit_directory_and_private_failures() {
    use belt::service::{context::Context, planning};
    let (root, spec) = fixture();
    let config = root.path().join(".config/belt");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o700)).unwrap();
    belt::service::bootstrap::write_input(&config.join("coordinator.json"), &spec).unwrap();
    let repo = root.path().join("repo");
    std::fs::create_dir_all(repo.join(".github/workflows")).unwrap();
    let workflow = repo.join(".github/workflows/ci.yml");
    let old = "on: push\njobs:\n  old_job:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo PRIVATE_SCRIPT_SENTINEL\n";
    let dirty = old.replace("old_job", "dirty_job");
    std::fs::write(&workflow, old).unwrap();
    std::fs::write(repo.join(".gitignore"), "private.env\n").unwrap();
    std::fs::write(
        repo.join(".belt.toml"),
        "schema_version=1\n[source]\nsecret_files=[{glob='private.env',required=true}]\n",
    )
    .unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    git(&["init", "-q"]);
    git(&["config", "user.name", "Fixture"]);
    git(&["config", "user.email", "fixture@example.invalid"]);
    git(&["add", "."]);
    git(&["commit", "-qm", "first"]);
    let commit = git(&["rev-parse", "HEAD"]).trim().to_string();
    std::fs::write(&workflow, old.replace("old_job", "head_job")).unwrap();
    git(&["commit", "-qam", "second"]);
    std::fs::write(&workflow, &dirty).unwrap();
    std::fs::write(repo.join("private.env"), "TOKEN=PRIVATE_SECRET_SENTINEL").unwrap();
    let epoch = {
        let store = CoordinatorStore::open(&spec.state_dir, 1).unwrap();
        store.epoch()
    };
    let initial_events: i64 = rusqlite::Connection::open(spec.state_dir.join("coordinator.db"))
        .unwrap()
        .query_row("SELECT count(*) FROM event", [], |row| row.get(0))
        .unwrap();
    let call = |dir: &std::path::Path, args: &[&str]| {
        let output = Command::new(&spec.executable)
            .args(args)
            .current_dir(dir)
            .env_clear()
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.stderr.is_empty(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let text = String::from_utf8(output.stdout).unwrap();
        for hidden in [
            "PRIVATE_SCRIPT_SENTINEL",
            "PRIVATE_SECRET_SENTINEL",
            root.path().to_str().unwrap(),
        ] {
            assert!(!text.contains(hidden), "{text}");
        }
        serde_json::from_str::<serde_json::Value>(&text).unwrap()
    };
    let value = call(&repo, &["--json", "ci", "plan"]);
    assert_eq!(value["ok"], true, "{value}");
    assert_eq!(value["result"]["nodes"][0]["job"], "dirty_job");
    let value = call(
        &repo,
        &[
            "--json",
            "ci",
            "--snapshot",
            "commit",
            "--ref",
            &commit,
            "plan",
        ],
    );
    assert_eq!(value["ok"], true, "{value}");
    assert_eq!(value["result"]["nodes"][0]["job"], "old_job");
    assert_eq!(std::fs::read_to_string(&workflow).unwrap(), dirty);
    for args in [
        vec!["--json", "ci", "--snapshot", "commit", "plan"],
        vec!["--json", "ci", "--snapshot", "unknown", "plan"],
        vec![
            "--json",
            "ci",
            "--snapshot",
            "worktree",
            "--ref",
            "HEAD",
            "plan",
        ],
    ] {
        assert_eq!(call(&repo, &args)["ok"], false);
    }
    let context = Context::load(spec.env.clone(), repo.clone(), spec.clone()).unwrap();
    let prepared = planning::prepare(context, None, false, None).unwrap();
    let digest = prepared.plan().frozen().digest.clone();
    assert_eq!(
        prepared
            .source_store()
            .source_of_run(prepared.run_id())
            .unwrap()
            .as_deref(),
        Some(prepared.manifest().source_id.as_str())
    );
    let bindings = std::fs::read_dir(prepared.source_store().root().join("runs"))
        .unwrap()
        .filter(|e| {
            !e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".lock")
        })
        .count();
    assert_eq!(bindings, 1, "prepare must bind exactly one capture");
    let pinned = prepared.plan().frozen().source.pinned.as_ref().unwrap();
    assert_eq!(pinned.manifest_digest, prepared.manifest().manifest_digest);
    assert_eq!(
        prepared.plan().frozen().source.source_id,
        prepared.manifest().source_id
    );

    // `ci plan` shows the source `ci` would run: the declared secret file is
    // left out of it, neither carried as a secret nor as content (spec 22.3).
    assert!(prepared.manifest().secret_files.is_empty());
    assert!(!prepared
        .manifest()
        .object_manifest
        .entries
        .iter()
        .any(|e| e.path.0 == b"private.env"));
    let draft = prepared.source_store().root().parent().unwrap().to_owned();
    std::fs::write(&workflow, old.replace("old_job", "after_prepare")).unwrap();
    assert_eq!(prepared.plan().frozen().digest, digest);
    assert_eq!(prepared.plan().summary().nodes[0].job, "dirty_job");
    prepared.close().unwrap();
    assert!(!draft.exists());
    let directory = root.path().join("directory");
    std::fs::create_dir_all(directory.join(".github/workflows")).unwrap();
    std::fs::write(directory.join(".github/workflows/ci.yml"), old).unwrap();
    assert_eq!(call(&directory, &["--json", "ci", "plan"])["ok"], true);
    std::fs::write(
        directory.join(".github/workflows/ci.yml"),
        "on:\n  push:\n    paths: ['PRIVATE_FILTER_SENTINEL']\njobs: {}\n",
    )
    .unwrap();
    let failed = call(&directory, &["--json", "ci", "plan"]);
    assert_eq!(failed["ok"], false);
    assert!(!failed.to_string().contains("PRIVATE_FILTER_SENTINEL"));
    assert_eq!(
        call(&directory, &["--json", "ci", "plan", "--all"])["ok"],
        true
    );
    assert_eq!(
        CoordinatorStore::open_read_only(&spec.state_dir)
            .unwrap()
            .epoch(),
        epoch
    );
    let database = rusqlite::Connection::open(spec.state_dir.join("coordinator.db")).unwrap();
    for table in ["run", "task", "attempt", "event"] {
        let count: i64 = database
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(
            count,
            if table == "event" { initial_events } else { 0 },
            "planning changed {table}"
        );
    }
    let names: Vec<_> = std::fs::read_dir(&spec.state_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        !names
            .iter()
            .any(|n| n.starts_with("ci-plan-") || n.ends_with(".sock")),
        "{names:?}"
    );
}

// `paths` / `paths-ignore` filters are decided by what the source changes
// since its merge base with `origin/<base>`, without `--all`: the worktree
// with its uncommitted and untracked changes, or the commit of `--ref`.
#[test]
fn ci_plan_selects_the_workflows_whose_paths_the_change_touches() {
    let (root, spec) = fixture();
    let config = root.path().join(".config/belt");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o700)).unwrap();
    belt::service::bootstrap::write_input(&config.join("coordinator.json"), &spec).unwrap();
    let repo = root.path().join("repo");
    for dir in [".github/workflows", "src", "docs"] {
        std::fs::create_dir_all(repo.join(dir)).unwrap();
    }
    for (name, filter) in [
        ("code", "paths-ignore: ['docs/**']"),
        ("docs", "paths: ['docs/**']"),
        ("src", "paths: ['src/**']"),
    ] {
        std::fs::write(
            repo.join(format!(".github/workflows/{name}.yml")),
            format!("on:\n  pull_request:\n    {filter}\njobs:\n  {name}_job:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo checked\n"),
        )
        .unwrap();
    }
    std::fs::write(repo.join("src/lib.rs"), "one\n").unwrap();
    std::fs::write(repo.join("docs/guide.md"), "one\n").unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    git(&["init", "-q", "-b", "main"]);
    git(&["config", "user.name", "Fixture"]);
    git(&["config", "user.email", "fixture@example.invalid"]);
    git(&["add", "."]);
    git(&["commit", "-qm", "base"]);
    git(&["update-ref", "refs/remotes/origin/main", "HEAD"]);
    git(&[
        "symbolic-ref",
        "refs/remotes/origin/HEAD",
        "refs/remotes/origin/main",
    ]);
    git(&["checkout", "-qb", "topic"]);
    std::fs::write(repo.join("docs/guide.md"), "two\n").unwrap();
    git(&["commit", "-qam", "docs"]);
    let call = |args: &[&str]| {
        let output = Command::new(&spec.executable)
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(&spec.env)
            .output()
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        value
    };
    let jobs = |args: &[&str]| {
        let value = call(args);
        assert_eq!(value["ok"], true, "{value}");
        let mut jobs: Vec<String> = value["result"]["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|n| n["job"].as_str().unwrap().to_string())
            .collect();
        jobs.sort();
        (jobs, value["result"]["skipped_workflows"].clone())
    };

    // The committed change touches docs only: `--ref` and a clean worktree.
    for args in [
        vec!["--json", "ci", "plan"],
        vec![
            "--json",
            "ci",
            "--snapshot",
            "commit",
            "--ref",
            "topic",
            "plan",
        ],
    ] {
        assert_eq!(jobs(&args), (vec!["docs_job".to_string()], 2.into()));
    }
    // An untracked file under src is part of the worktree capture.
    std::fs::write(repo.join("src/new.rs"), "untracked\n").unwrap();
    assert_eq!(
        jobs(&["--json", "ci", "plan"]),
        (
            vec!["code_job".into(), "docs_job".into(), "src_job".into()],
            0.into()
        )
    );
    // The commit of `--ref` does not have it.
    assert_eq!(
        jobs(&[
            "--json",
            "ci",
            "--snapshot",
            "commit",
            "--ref",
            "topic",
            "plan"
        ])
        .0,
        ["docs_job"]
    );
    // An explicit base is diffed against its own `origin/<base>`; one with no
    // such ref leaves the changes unknown, which the filters refuse.
    git(&["update-ref", "refs/remotes/origin/release", "HEAD"]);
    assert_eq!(
        jobs(&["--json", "ci", "plan", "--base", "release"]),
        (vec!["code_job".into(), "src_job".into()], 1.into())
    );
    assert_eq!(
        call(&["--json", "ci", "plan", "--base", "absent"])["ok"],
        false
    );
    // A known empty change set: `paths` skips, `paths-ignore` runs (as
    // GitHub does for a push that changed nothing); `--all` selects every
    // workflow whatever changed.
    git(&["checkout", "-q", "main"]);
    std::fs::remove_file(repo.join("src/new.rs")).unwrap();
    assert_eq!(
        jobs(&["--json", "ci", "plan"]),
        (vec!["code_job".to_string()], 2.into())
    );
    assert_eq!(
        jobs(&["--json", "ci", "plan", "--all"]).0,
        ["code_job", "docs_job", "src_job"]
    );
}

// A28: jobs that write the same file stay one task on one host, and the plan
// says why in both output forms without printing scripts or host paths.
#[test]
fn ci_plan_shows_why_a_shared_workspace_task_is_not_split() {
    let (root, spec) = fixture();
    let config = root.path().join(".config/belt");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o700)).unwrap();
    belt::service::bootstrap::write_input(&config.join("coordinator.json"), &spec).unwrap();
    let project = root.path().join("project");
    std::fs::create_dir_all(project.join(".github/workflows")).unwrap();
    std::fs::write(
        project.join(".github/workflows/ci.yml"),
        "on: push\njobs:\n  first:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo PRIVATE_SCRIPT_SENTINEL > shared.txt\n  second:\n    needs: first\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo PRIVATE_SCRIPT_SENTINEL > shared.txt\n  alone:\n    needs: second\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo PRIVATE_SCRIPT_SENTINEL\n",
    )
    .unwrap();
    let call = |args: &[&str]| {
        let output = Command::new(&spec.executable)
            .args(args)
            .current_dir(&project)
            .env_clear()
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success() && output.stderr.is_empty(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let text = String::from_utf8(output.stdout).unwrap();
        for hidden in ["PRIVATE_SCRIPT_SENTINEL", root.path().to_str().unwrap()] {
            assert!(!text.contains(hidden), "{text}");
        }
        text
    };
    let value: serde_json::Value = serde_json::from_str(&call(&["--json", "ci", "plan"])).unwrap();
    let result = &value["result"];
    let tasks = result["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 2, "{value}");
    let shared = &tasks[0];
    assert_eq!(shared["jobs"], serde_json::json!(["first", "second"]));
    assert_eq!(shared["grouping"], "shared_outputs");
    assert_eq!(shared["shared_by_jobs"], true);
    assert_eq!(tasks[1]["jobs"], serde_json::json!(["alone"]));
    assert_eq!(tasks[1]["grouping"], serde_json::Value::Null);
    assert_eq!(tasks[1]["depends_on"], serde_json::json!([shared["id"]]));
    assert_eq!(result["dependency_layer_width"], 1);
    let group = result["shard_groups"]
        .as_array()
        .unwrap()
        .iter()
        .find(|g| g["shards"] == serde_json::json!([shared["id"]]))
        .unwrap();
    assert_eq!(group["split"], false);
    assert!(group["not_split"]
        .as_array()
        .unwrap()
        .contains(&serde_json::json!("shared_workspace")));

    let text = call(&["ci", "plan"]);
    let (shared, alone) = (
        shared["id"].as_str().unwrap(),
        tasks[1]["id"].as_str().unwrap(),
    );
    for line in [
        "1 workflows, 2 tasks, 3 nodes".to_string(),
        "2 tasks can be placed independently, widest dependency layer 1".to_string(),
        format!("task {shared} keeps 2 jobs on one host: shared_outputs"),
        format!("task {alone} waits for {shared}"),
    ] {
        assert!(text.lines().any(|l| l == line), "{line}\n{text}");
    }
    assert!(
        text.lines().any(|l| l
            .strip_prefix(&format!(
                "task {} is not split: [",
                group["id"].as_str().unwrap()
            ))
            .is_some_and(|rest| rest.contains("shared_workspace"))),
        "{text}"
    );
}

#[test]
fn ci_plan_captured_belt_workflow_directories_never_use_live_config() {
    use belt::{
        config::{model::SourceMode, Origin, Overlay},
        service::{context::Context, planning},
    };
    let (root, spec) = fixture();
    let repo = root.path().join("repo");
    std::fs::create_dir_all(repo.join("old-ci")).unwrap();
    let yaml = "on: push\njobs:\n  old_job:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo safe\n";
    std::fs::write(repo.join("old-ci/ci.yml"), yaml).unwrap();
    let config = repo.join(".belt.toml");
    std::fs::write(
        &config,
        "schema_version=1\n[ci]\nworkflows_dirs=['old-ci']\n",
    )
    .unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    git(&["init", "-q"]);
    git(&["config", "user.name", "Fixture"]);
    git(&["config", "user.email", "fixture@example.invalid"]);
    git(&["add", "."]);
    git(&["commit", "-qm", "old"]);
    let old = git(&["rev-parse", "HEAD"]).trim().to_owned();
    std::fs::create_dir(repo.join("live-ci")).unwrap();
    std::fs::write(
        repo.join("live-ci/ci.yml"),
        yaml.replace("old_job", "live_job"),
    )
    .unwrap();
    std::fs::write(
        &config,
        "schema_version=1\n[ci]\nworkflows_dirs=['live-ci']\n",
    )
    .unwrap();
    let context = Context::load(spec.env.clone(), repo.clone(), spec.clone()).unwrap();
    let prepared = planning::prepare(context, None, false, None).unwrap();
    assert_eq!(prepared.plan().summary().nodes[0].job, "live_job");
    assert_eq!(
        prepared.plan().frozen().config.workflow_dirs,
        vec!["live-ci"]
    );
    std::fs::write(
        &config,
        "schema_version=1\n[ci]\nworkflows_dirs=['missing-private-directory']\n",
    )
    .unwrap();
    assert_eq!(prepared.plan().summary().nodes[0].job, "live_job");
    prepared.close().unwrap();
    let context = Context::load_with_overlay(
        spec.env.clone(),
        repo.clone(),
        spec.clone(),
        &Overlay {
            source_mode: Some(SourceMode::Commit),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(context.config.source_mode.origin, Origin::Cli);
    let prepared = planning::prepare(context, Some(&old), false, None).unwrap();
    assert_eq!(prepared.plan().summary().nodes[0].job, "old_job");
    assert_eq!(
        prepared.plan().frozen().config.workflow_dirs,
        vec!["old-ci"]
    );
    prepared.close().unwrap();
    let directory = root.path().join("plain");
    std::fs::create_dir_all(directory.join("custom-ci")).unwrap();
    std::fs::write(
        directory.join("custom-ci/ci.yml"),
        yaml.replace("old_job", "directory_job"),
    )
    .unwrap();
    std::fs::write(
        directory.join(".belt.toml"),
        "schema_version=1\n[ci]\nworkflows_dirs=['custom-ci']\n",
    )
    .unwrap();
    let context = Context::load(spec.env.clone(), directory.clone(), spec.clone()).unwrap();
    let prepared = planning::prepare(context, None, false, None).unwrap();
    assert_eq!(prepared.plan().summary().nodes[0].job, "directory_job");
    assert_eq!(prepared.plan().frozen().source.execution_commit, None);
    assert_eq!(prepared.plan().frozen().source.base, None);
    assert_eq!(
        prepared
            .plan()
            .frozen()
            .source
            .pinned
            .as_ref()
            .unwrap()
            .kind,
        local_ci::source::SourceKind::Directory
    );

    assert_eq!(
        prepared.plan().frozen().config.workflow_dirs,
        vec!["custom-ci"]
    );
    let draft = prepared.source_store().root().parent().unwrap().to_owned();
    drop(prepared);
    assert!(!draft.exists());
    let context = Context::load(spec.env.clone(), directory.clone(), spec).unwrap();
    std::fs::write(
        directory.join(".local-ci.toml"),
        "workflows-dirs=['other-ci']\n",
    )
    .unwrap();
    let error = planning::prepare(context, None, false, None).err().unwrap();
    assert_eq!(error.message, "captured planning configuration is invalid");
}

#[test]
fn ci_plan_submodules_and_distinct_capture_bindings_keep_exact_identity() {
    use belt::service::{context::Context, planning};
    let (root, spec) = fixture();
    let git = |dir: &std::path::Path, args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(dir)
            .env_clear()
            .envs(&spec.env)
            .env(
                "PATH",
                std::env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into()),
            )
            .output()
            .unwrap();
        assert!(output.status.success(), "fixture git failed");
    };
    let module = root.path().join("module");
    let project = root.path().join("project");
    for dir in [&module, &project] {
        std::fs::create_dir_all(dir).unwrap();
        git(dir, &["init", "-q"]);
        git(dir, &["config", "user.name", "Fixture"]);
        git(dir, &["config", "user.email", "fixture@example.invalid"]);
        std::fs::write(dir.join("tracked"), "base").unwrap();
        git(dir, &["add", "."]);
        git(dir, &["commit", "-qm", "initial"]);
    }
    git(
        &project,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-q",
            module.to_str().unwrap(),
            "module",
        ],
    );
    std::fs::create_dir_all(project.join(".github/workflows")).unwrap();
    let workflow = project.join(".github/workflows/ci.yml");
    std::fs::write(&workflow, "on: push\njobs:\n  first:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo private\n").unwrap();
    git(&project, &["add", "."]);
    git(&project, &["commit", "-qm", "workflow and submodule"]);
    std::fs::write(project.join("module/tracked"), "dirty module").unwrap();
    let context = Context::load(spec.env.clone(), project.clone(), spec.clone()).unwrap();
    let first = planning::prepare(context, None, false, None).unwrap();
    assert_eq!(first.manifest().submodules.len(), 1);
    assert!(first.manifest().submodules[0].dirty);
    let nested = first.manifest().submodules[0].source_id.as_ref().unwrap();
    assert!(first.source_store().manifest(nested).unwrap().is_some());
    std::fs::write(&workflow, "on: push\njobs:\n  second:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo private\n").unwrap();
    let second = planning::prepare(
        Context::load(spec.env.clone(), project, spec.clone()).unwrap(),
        None,
        false,
        None,
    )
    .unwrap();
    assert_ne!(first.manifest().source_id, second.manifest().source_id);
    for prepared in [&first, &second] {
        assert_eq!(
            prepared
                .source_store()
                .source_of_run(prepared.run_id())
                .unwrap()
                .as_ref(),
            Some(&prepared.manifest().source_id)
        );
        assert_eq!(
            prepared
                .plan()
                .frozen()
                .source
                .pinned
                .as_ref()
                .unwrap()
                .manifest_digest,
            prepared.manifest().manifest_digest
        );
    }
    assert_eq!(first.plan().summary().nodes[0].job, "first");
    assert_eq!(second.plan().summary().nodes[0].job, "second");
    first.close().unwrap();
    second.close().unwrap();
    assert_eq!(
        std::fs::read_to_string(module.join("tracked")).unwrap(),
        "base"
    );
    assert!(!spec.state_dir.join("coordinator.db").exists());
}

// ---------------------------------------------------------------------------
// `workers sync`: the warm-up through the running resident (A44, sync half)
// ---------------------------------------------------------------------------

/// A local worker whose registry may install node 20.0.0 and 22.0.0 with a
/// fixture manager. The manager writes each version it is asked for to
/// `calls`, fails while `fail` exists and waits while `hold` exists. Nothing
/// leaves the fixture's directory.
fn sync_fixture() -> (super::common::DaemonRoot, Spec, std::path::PathBuf) {
    use belt::toolchain::profile::Profile;
    let (root, spec, _input) = control_fixture();
    let host = root.path().join("private-managers");
    let stubs = root.path().join("tool-stubs");
    std::fs::create_dir(&host).unwrap();
    crate::common::write_executable(&host.join("node"), "#!/bin/sh\nprintf 'v18.0.0\\n'\n");
    // The worker's scope is the command's (HOME / XDG), not `<state>/traffic`.
    let traffic_config = worker_traffic(&spec.env).config_file;
    let traffic = traffic_config.parent().unwrap();
    std::fs::create_dir_all(traffic).unwrap();
    std::fs::set_permissions(traffic, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(
        &traffic_config,
        "budget = 8\ncpu_threshold_percent = 100.0\nmemory_reserve_mib = 0\n",
    )
    .unwrap();
    let profile_text = format!("schema_version=1\nactive='base18'\n[profiles.base18]\npath=[{:?},{stubs:?},'/usr/bin','/bin']\nshell='/bin/sh'\ncache_namespace='base18'\nrequired_tools=['node']\nallowed_env=['GIT_CONFIG_GLOBAL','GIT_CONFIG_NOSYSTEM','LLVM_PROFILE_FILE']\n", host.to_str().unwrap());
    let profile_file = spec.worker_state_dir.join("profiles.toml");
    std::fs::write(&profile_file, &profile_text).unwrap();
    std::fs::set_permissions(&profile_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    let profile = Profile::load(&spec.worker_state_dir, &spec.env).unwrap();
    let manager = format!(
        r#"#!/bin/sh
set -eu
printf '%s\n' "$1" >> '{host}/calls'
if [ -e '{host}/fail' ]; then exit 19; fi
while [ -e '{host}/hold' ]; do /bin/sleep 0.05; done
version="$1"
bin="$NODENV_ROOT/versions/$version/bin"
/bin/mkdir -p "$bin"
/usr/bin/printf '#!/bin/sh\necho v%s\n' "$version" > "$bin/node"
/bin/chmod 700 "$bin/node"
"#,
        host = host.display()
    );
    crate::common::write_executable(&host.join("manager"), &manager);
    crate::common::write_executable(&host.join("node-build"), &manager);
    let registry = format!("schema_version=1\nactive_profile='base18'\nprofile_definition={:?}\n[[recipes]]\ntool='node'\nkind='Nodenv'\nmanager={:?}\ndependencies=[{:?}]\nsearch_path=[{:?}{}]\ninventory=['20.0.0','22.0.0']\n", profile.definition_digest().as_str(), host.join("manager").to_str().unwrap(),host.join("node-build").to_str().unwrap(),host.to_str().unwrap(), crate::common::system_search_path_toml());
    let registry_file = spec.worker_state_dir.join("toolchains.toml");
    std::fs::write(&registry_file, registry).unwrap();
    std::fs::set_permissions(&registry_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    (root, spec, host)
}

fn node_requirement(version: &str) -> Vec<belt::toolchain::versions::EffectiveRequirement> {
    use belt::toolchain::versions::{Constraint, EffectiveRequirement, ToolId};
    vec![EffectiveRequirement {
        tool: ToolId::parse("node").unwrap(),
        constraints: vec![Constraint::parse(version).unwrap()],
        provenance: vec![],
    }]
}

/// The real measurement of the local worker, reduced to node: the other
/// tools are stubs that answer nothing here, so they cannot be measured, and
/// what cannot be measured is (rightly) never called in sync.
fn measure(spec: &Spec) -> belt::toolchain::envdiff::EnvReport {
    let mut report =
        belt::toolchain::envreport::collect(&spec.worker_state_dir, &spec.env).unwrap();
    report.tools.retain(|name, _| name == "node");
    report
}

/// `workers sync` for the local worker, the way the command runs it: measure,
/// install through the running resident, measure again.
async fn sync_node(
    spec: &Spec,
    version: &str,
) -> Result<belt::service::workers::SyncResult, belt::error::ApiError> {
    use belt::service::workers::{sync_measured, warmup::ResidentWarmup};
    let (spec, version) = (spec.clone(), version.to_string());
    tokio::task::spawn_blocking(move || {
        let parent = measure(&spec);
        let mut installer = ResidentWarmup::new(spec.clone())
            .paced(Duration::from_millis(50), Duration::from_secs(60));
        sync_measured(
            spec.worker_id.as_str(),
            &parent,
            || Ok(measure(&spec)),
            Some(&node_requirement(&version)),
            &mut installer,
        )
    })
    .await
    .unwrap()
}

fn calls_of(host: &std::path::Path, version: &str) -> usize {
    std::fs::read_to_string(host.join("calls"))
        .unwrap_or_default()
        .lines()
        .filter(|line| *line == version)
        .count()
}

fn installed_node(spec: &Spec) -> Vec<String> {
    measure(spec).tools["node"]
        .managed
        .as_ref()
        .expect("the registry manages node")
        .installed
        .clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_sync_installs_through_the_resident_then_measures_again_and_needs_the_resident() {
    let (_root, spec, host) = sync_fixture();
    let client = ensure(spec.clone()).await.unwrap();
    assert!(installed_node(&spec).is_empty());
    // The request reaches the worker, the worker installs, the second
    // measurement sees it.
    let done = sync_node(&spec, "20.0.0").await.unwrap();
    assert_eq!(done.installed.len(), 1);
    assert_eq!(done.installed[0].tool, "node");
    assert_eq!(done.installed[0].version, "20.0.0");
    assert_eq!(installed_node(&spec), ["20.0.0"]);
    assert_eq!(calls_of(&host, "20.0.0"), 1);
    assert!(done.in_sync);
    let line = belt::service::workers::render_sync(&done, true);
    assert_eq!(
        line,
        format!(
            "worker {} is in sync; installed node 20.0.0",
            spec.worker_id
        )
    );
    // Again: nothing to install, nothing is run.
    let again = sync_node(&spec, "20.0.0").await.unwrap();
    assert!(again.installed.is_empty());
    assert_eq!(calls_of(&host, "20.0.0"), 1);
    // A warm-up of what is installed answers `unchanged` and runs no manager.
    let Reply::EnvSync { results } = client
        .request(Operation::EnvSync {
            worker: spec.worker_id.clone(),
            sync_id: belt::ids::RequestId::generate(),
            tools: vec![belt::wire::ToolRequirement {
                name: "node".into(),
                version: "20.0.0".into(),
            }],
        })
        .await
        .unwrap()
    else {
        panic!("the resident must answer the warm-up")
    };
    assert_eq!(results[0].outcome, belt::wire::SyncOutcome::Unchanged);
    assert_eq!(calls_of(&host, "20.0.0"), 1);
    // A worker the resident does not hold is said.
    let Reply::ControlError { error } = client
        .request(Operation::EnvSync {
            worker: WorkerId::parse("nobody").unwrap(),
            sync_id: belt::ids::RequestId::generate(),
            tools: vec![],
        })
        .await
        .unwrap()
    else {
        panic!("an unknown worker is an error")
    };
    assert_eq!(error.code, belt::error::ErrorCode::NotFound);
    // Without a resident nothing is installed, none is started, and it is said.
    shutdown(&client).await;
    let error = sync_node(&spec, "22.0.0").await.unwrap_err();
    assert!(
        error.message.contains("the resident is not running"),
        "{}",
        error.message
    );
    assert_eq!(calls_of(&host, "22.0.0"), 0);
    assert!(!client.socket_path().exists(), "sync started a resident");
    assert_eq!(installed_node(&spec), ["20.0.0"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_warm_up_is_blocked_and_two_syncs_at_once_share_one_install() {
    let (_root, spec, host) = sync_fixture();
    let client = ensure(spec.clone()).await.unwrap();
    // The manager fails: blocked with what was not installed, never success.
    std::fs::write(host.join("fail"), "").unwrap();
    let error = sync_node(&spec, "20.0.0").await.unwrap_err();
    assert_eq!(error.code, belt::error::ErrorCode::Blocked);
    assert_eq!(
        error.blocked_reason,
        Some(belt::error::BlockedReason::EnvironmentMismatch)
    );
    assert!(
        error.message.contains("node 20.0.0 was not installed"),
        "{}",
        error.message
    );
    assert!(installed_node(&spec).is_empty());
    std::fs::remove_file(host.join("fail")).unwrap();
    // H1: the failed install left a private root without a receipt. The
    // same version installs on the next sync; it is not blocked for good.
    let again = sync_node(&spec, "20.0.0").await.unwrap();
    assert_eq!(again.installed.len(), 1);
    assert_eq!(again.installed[0].version, "20.0.0");
    assert_eq!(calls_of(&host, "20.0.0"), 2);
    assert_eq!(installed_node(&spec), ["20.0.0"]);
    // Two syncs of the same version at once: one manager run, both done.
    std::fs::write(host.join("hold"), "").unwrap();
    let first = tokio::spawn({
        let spec = spec.clone();
        async move { sync_node(&spec, "22.0.0").await }
    });
    let second = tokio::spawn({
        let spec = spec.clone();
        async move { sync_node(&spec, "22.0.0").await }
    });
    for _ in 0..600 {
        if calls_of(&host, "22.0.0") > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(calls_of(&host, "22.0.0"), 1, "the install must have begun");
    // Both are asking by now; the second one joins instead of installing.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!first.is_finished() && !second.is_finished());
    assert_eq!(calls_of(&host, "22.0.0"), 1);
    std::fs::remove_file(host.join("hold")).unwrap();
    for done in [first.await.unwrap(), second.await.unwrap()] {
        let done = done.unwrap();
        assert_eq!(done.installed.len(), 1);
        assert_eq!(done.installed[0].version, "22.0.0");
    }
    assert_eq!(calls_of(&host, "22.0.0"), 1);
    assert_eq!(installed_node(&spec), ["20.0.0", "22.0.0"]);
    shutdown(&client).await;
}

async fn wait_calls(host: &std::path::Path, version: &str, wanted: usize) {
    for _ in 0..1200 {
        if calls_of(host, version) >= wanted {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the manager was not asked for {version} {wanted} time(s)");
}

/// What a failed wait after a restart needs to be understood from the log
/// alone: how long each part took, what the setup area holds, and which
/// processes of this test's root are alive.
fn restart_report(spec: &Spec, host: &std::path::Path, t0: std::time::Instant) -> String {
    fn walk(dir: &std::path::Path, depth: usize, out: &mut Vec<String>) {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return;
        };
        for ent in rd.flatten() {
            out.push(ent.path().display().to_string());
            if depth > 0 && ent.path().is_dir() {
                walk(&ent.path(), depth - 1, out);
            }
        }
    }
    let mut files = Vec::new();
    walk(&spec.worker_state_dir.join("setup"), 3, &mut files);
    let root = host.parent().unwrap().display().to_string();
    let ps = std::process::Command::new("ps")
        .args(["-axo", "pid,ppid,pgid,stat,etime,command"])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
        .unwrap_or_default();
    let ours: Vec<&str> = ps.lines().filter(|l| l.contains(&root)).collect();
    format!(
        "after {:?}; manager runs of 22.0.0: {}; hold present: {}\nsetup area:\n{}\nprocesses of this root:\n{}",
        t0.elapsed(),
        calls_of(host, "22.0.0"),
        host.join("hold").exists(),
        files.join("\n"),
        ours.join("\n")
    )
}

/// M4 (c), and a worker that restarts in the middle of an install: the local
/// worker lives in the resident, so both go away and come back together.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sync_goes_on_over_a_restart_of_the_resident_in_the_middle_of_an_install() {
    let (_root, spec, host) = sync_fixture();
    let t0 = std::time::Instant::now();
    let client = ensure(spec.clone()).await.unwrap();
    eprintln!("T ensure1 {:?}", t0.elapsed());
    std::fs::write(host.join("hold"), "").unwrap();
    let sync = tokio::spawn({
        let spec = spec.clone();
        async move { sync_node(&spec, "22.0.0").await }
    });
    // The manager runs: the sync was answered `pending` well before that.
    wait_calls(&host, "22.0.0", 1).await;
    eprintln!("T called {:?}", t0.elapsed());
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!sync.is_finished());
    shutdown(&client).await;
    eprintln!("T shut {:?}", t0.elapsed());
    // While nothing listens, the sync asks again instead of ending.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !sync.is_finished(),
        "the sync ended while the resident was away"
    );
    let client = ensure(spec.clone()).await.unwrap();
    eprintln!("T ensure2 {:?}", t0.elapsed());
    std::fs::remove_file(host.join("hold")).unwrap();
    let done = tokio::time::timeout(Duration::from_secs(120), sync)
        .await
        .expect("the sync must end after the resident is back")
        .unwrap();
    let done = done.unwrap_or_else(|e| {
        panic!(
            "the sync after the restart failed: {e:?}\n{}",
            restart_report(&spec, &host, t0)
        )
    });
    eprintln!(
        "T done {:?} calls {}",
        t0.elapsed(),
        calls_of(&host, "22.0.0")
    );
    assert_eq!(done.installed.len(), 1);
    assert_eq!(done.installed[0].version, "22.0.0");
    assert_eq!(installed_node(&spec), ["22.0.0"]);
    // The stopped installer left a root without a receipt; it was cleared
    // and the version installed again, or the first one finished: never
    // more than one installer at a time, never a failure.
    assert!((1..=2).contains(&calls_of(&host, "22.0.0")));
    shutdown(&client).await;
}

/// M4 (d), before the worker forgets the interrupted warm-up: the install
/// the first sync started goes on, and the second sync does not start
/// another one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_sync_after_an_interrupted_one_finds_or_joins_the_same_install() {
    let (_root, spec, host) = sync_fixture();
    let client = ensure(spec.clone()).await.unwrap();
    std::fs::write(host.join("hold"), "").unwrap();
    // The first sync: one look, then nobody asks any more (Ctrl-C).
    let Reply::EnvSync { results } = client
        .request(Operation::EnvSync {
            worker: spec.worker_id.clone(),
            sync_id: belt::ids::RequestId::generate(),
            tools: vec![belt::wire::ToolRequirement {
                name: "node".into(),
                version: "20.0.0".into(),
            }],
        })
        .await
        .unwrap()
    else {
        panic!("the resident must answer the warm-up")
    };
    assert_eq!(results[0].outcome, belt::wire::SyncOutcome::Pending);
    wait_calls(&host, "20.0.0", 1).await;
    let second = tokio::spawn({
        let spec = spec.clone();
        async move { sync_node(&spec, "20.0.0").await }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!second.is_finished());
    assert_eq!(calls_of(&host, "20.0.0"), 1);
    std::fs::remove_file(host.join("hold")).unwrap();
    let done = tokio::time::timeout(Duration::from_secs(120), second)
        .await
        .expect("the second sync must end")
        .unwrap()
        .unwrap();
    assert!(done.in_sync);
    assert!(done.installed.len() <= 1);
    assert_eq!(calls_of(&host, "20.0.0"), 1, "one install, shared");
    assert_eq!(installed_node(&spec), ["20.0.0"]);
    shutdown(&client).await;
}

/// M4 (e): the install of a warm-up passes the worker's
/// task-traffic-controller gate. With the budget taken, its entry waits in
/// the worker's ledger and the manager is not run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_install_of_a_warm_up_waits_for_the_traffic_gate_of_the_worker() {
    use task_traffic_controller::config::Config;
    use task_traffic_controller::{managed, Context};
    let (_root, spec, host) = sync_fixture();
    let client = ensure(spec.clone()).await.unwrap();
    let scope = worker_traffic(&spec.env);
    let cfg = Config {
        budget: 8,
        cpu_threshold_percent: 100.0,
        memory_reserve_mib: 0,
        ..Config::default()
    };
    let ctx = Context::new(task_traffic_controller::paths::Paths::new(
        &scope.state_dir,
        &scope.config_file,
    ));
    // The whole budget of the worker is taken by something else.
    let id = "warm-up-admission-blocker".to_string();
    let command = managed::CommandSpec {
        command_id: id.clone(),
        spec_digest: "private-fixture".into(),
        opts: task_traffic_controller::exec::Opts {
            label: None,
            weight: Some(8),
            front: false,
            key: None,
            argv: vec!["/usr/bin/true".into()],
            cwd: host.clone(),
            key_repo: None,
            env: None,
            stdout_log: None,
            parent: None,
        },
        attempt: None,
        services: vec![],
    };
    let managed::Registration::Registered(_, guard) =
        managed::register(&ctx, &cfg, &command).unwrap()
    else {
        panic!("fresh blocker")
    };
    assert!(matches!(
        managed::try_admit(&ctx, cfg.limits(), &id, 0.0).unwrap(),
        managed::TryAdmit::Admitted
    ));
    let entries = || {
        task_traffic_controller::ledger::Ledger::load(&ctx.paths.ledger_file())
            .map(|ledger| ledger.entries.len())
            .unwrap_or(0)
    };
    assert_eq!(entries(), 1);
    let sync = tokio::spawn({
        let spec = spec.clone();
        async move { sync_node(&spec, "20.0.0").await }
    });
    // The installer registers in the worker's ledger, behind the blocker.
    for _ in 0..1200 {
        if entries() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        entries(),
        2,
        "the install did not enter the worker's ledger"
    );
    // It is not admitted: the manager cannot start during this wait.
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(calls_of(&host, "20.0.0"), 0);
    assert!(!sync.is_finished());
    managed::finish(&ctx, guard, managed::TerminalKind::Cancelled).unwrap();
    let done = tokio::time::timeout(Duration::from_secs(120), sync)
        .await
        .expect("the sync must end once the gate opens")
        .unwrap()
        .unwrap();
    assert_eq!(done.installed.len(), 1);
    assert_eq!(calls_of(&host, "20.0.0"), 1);
    assert_eq!(installed_node(&spec), ["20.0.0"]);
    shutdown(&client).await;
}

/// The project file's output plan reaches the worker through the public
/// commands: `success`, `failure` and `always` follow the command's outcome,
/// and globs and several paths select the members of one output.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_exec_output_conditions_globs_and_multiple_paths_follow_the_outcome() {
    let (root, spec, input) = control_fixture();
    std::fs::write(
        input.join(".belt.toml"),
        "schema_version=1\n\
         [[outputs]]\nname='passed'\npaths=['ok/**']\nrequired=true\nwhen='success'\n\
         [[outputs]]\nname='failed'\npaths=['fail/*.log','extra/note.txt']\nrequired=true\nwhen='failure'\n\
         [[outputs]]\nname='both'\npaths=['reports/**','coverage/*.txt']\n",
    )
    .unwrap();
    let script = "mkdir ok fail fail/deep extra reports reports/unit coverage || exit 98; \
                  echo ok > ok/done; echo log > fail/a.log; echo skipped > fail/a.txt; \
                  echo deep > fail/deep/b.log; echo note > extra/note.txt; \
                  echo report > reports/unit/r.xml; echo cover > coverage/c.txt; \
                  echo raw > coverage/c.bin; exit \"$1\"";
    let temporary = root.path().join("reader-tmp");
    std::fs::create_dir(&temporary).unwrap();
    std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o700)).unwrap();
    let profile = || std::env::var_os("LLVM_PROFILE_FILE").map(|v| ("LLVM_PROFILE_FILE", v));
    start_resident(&spec).await;
    for (code, stored, skipped) in [
        (23, ["both", "failed"], "passed"),
        (0, ["both", "passed"], "failed"),
    ] {
        let output = tokio::time::timeout(
            Duration::from_secs(30),
            tokio::process::Command::new(&spec.executable)
                .args(["--json", "exec", "--", "/bin/sh", "-c", script, "sh"])
                .arg(code.to_string())
                .env_clear()
                .envs(profile())
                .envs(&spec.env)
                .current_dir(&input)
                .output(),
        )
        .await
        .unwrap_or_else(|elapsed| {
            diagnose_coordinator(&spec);
            diagnose_worker(&spec);
            panic!("output-plan exec did not finish: {elapsed}");
        })
        .unwrap();
        // A required output whose condition does not hold is not a missing one:
        // the command's own exit code is what the caller sees.
        assert_eq!(
            output.status.code(),
            Some(code),
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let done: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        let run = done["result"]["target"]["id"].as_str().unwrap().to_string();
        let task = belt::ids::TaskId::parse(done["result"]["task_id"].as_str().unwrap()).unwrap();
        let attempt = {
            let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
            let attempts = owner.attempts_of_task(&task).unwrap();
            assert_eq!(attempts.len(), 1);
            let names: Vec<String> = owner
                .persisted_artifacts(&attempts[0].attempt_id)
                .unwrap()
                .into_iter()
                .map(|(name, _)| name)
                .collect();
            assert_eq!(names, stored, "exit {code}");
            attempts[0].attempt_id.clone()
        };

        let exported = root.path().join(format!("exported-{code}"));
        let export = tokio::process::Command::new(&spec.executable)
            .args(["--json", "outputs", &run, "--dir"])
            .arg(&exported)
            .env_clear()
            .envs(profile())
            .envs(&spec.env)
            .env("TMPDIR", &temporary)
            .env("PATH", "/no-programs")
            .current_dir(root.path())
            .output()
            .await
            .unwrap();
        assert!(
            export.status.success(),
            "{} {}",
            String::from_utf8_lossy(&export.stdout),
            String::from_utf8_lossy(&export.stderr)
        );
        let prefix = exported.join(task.as_str()).join(attempt.as_str());
        let text = |path: &str| std::fs::read_to_string(prefix.join(path)).unwrap();
        // `**` descends, `*` stays in one directory, and a literal path is one member.
        assert_eq!(text("both/reports/unit/r.xml"), "report\n");
        assert_eq!(text("both/coverage/c.txt"), "cover\n");
        assert!(!prefix.join("both/coverage/c.bin").exists());
        assert!(!prefix.join(skipped).exists());
        if code == 0 {
            assert_eq!(text("passed/ok/done"), "ok\n");
        } else {
            assert_eq!(text("failed/fail/a.log"), "log\n");
            assert_eq!(text("failed/extra/note.txt"), "note\n");
            assert!(!prefix.join("failed/fail/a.txt").exists());
            assert!(!prefix.join("failed/fail/deep").exists());
        }
    }
    shutdown(&load(&spec)).await;
}

// ---------------------------------------------------------------- `ci`

/// A project of one workflow in the directory `ci` is run from. Every step
/// leaves a line in `marks/<job>`, outside the workspace: what ran, and how
/// often, is read from there.
pub(super) fn ci_project(
    root: &std::path::Path,
    input: &std::path::Path,
    jobs: &str,
) -> std::path::PathBuf {
    let marks = root.join("marks");
    std::fs::create_dir_all(&marks).unwrap();
    std::fs::create_dir_all(input.join(".github/workflows")).unwrap();
    let workflow = format!("on: push\njobs:\n{jobs}")
        .replace("MARKS", marks.to_str().unwrap())
        .replace("OWNERPID", &std::process::id().to_string());
    std::fs::write(input.join(".github/workflows/ci.yml"), workflow).unwrap();
    marks
}

pub(super) fn ci_command(spec: &Spec, input: &std::path::Path) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(&spec.executable);
    command
        .args(["--json", "ci"])
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)))
        .envs(&spec.env)
        .current_dir(input);
    command
}

async fn ci_output(spec: &Spec, input: &std::path::Path) -> (Option<i32>, serde_json::Value) {
    ci_output_with(spec, input, &[]).await
}

/// [`ci_output`] with more arguments after `ci`.
async fn ci_output_with(
    spec: &Spec,
    input: &std::path::Path,
    more: &[&str],
) -> (Option<i32>, serde_json::Value) {
    let mut command = ci_command(spec, input);
    command.args(more).kill_on_drop(true);
    let waited = tokio::time::timeout(Duration::from_secs(240), command.output());
    let output = match waited.await {
        Ok(output) => output.unwrap(),
        Err(elapsed) => {
            diagnose_coordinator(spec);
            diagnose_worker(spec);
            panic!("ci did not end: {elapsed}");
        }
    };
    let value = serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
        panic!(
            "{e}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        )
    });
    (output.status.code(), value)
}

/// The jobs of the report, by name: status and why it did not run.
fn ci_jobs(value: &serde_json::Value) -> BTreeMap<String, (String, Option<String>)> {
    let jobs = value["result"]["jobs"].as_array().unwrap();
    jobs.iter()
        .map(|job| {
            let text = |key: &str| job[key].as_str().map(str::to_string);
            let name = text("job").unwrap_or_else(|| text("plan_task").unwrap());
            (name, (text("status").unwrap(), text("skipped")))
        })
        .collect()
}

fn ci_marks(marks: &std::path::Path, job: &str) -> Vec<String> {
    let text = std::fs::read_to_string(marks.join(job)).unwrap_or_default();
    text.lines().map(str::to_string).collect()
}

/// How many attempts each task of the run had, by the task of the plan.
fn ci_attempts(spec: &Spec, value: &serde_json::Value) -> BTreeMap<String, usize> {
    let run = belt::ids::RunId::parse(value["result"]["target"]["id"].as_str().unwrap()).unwrap();
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let rows = store.ci_run_tasks(&run).unwrap();
    rows.into_iter()
        .map(|row| {
            let task = row.spec["ci"]["task"]["task_id"]
                .as_str()
                .unwrap()
                .to_string();
            (task, store.attempts_of_task(&row.task_id).unwrap().len())
        })
        .collect()
}

/// `ci` end to end with the real binary, the resident and its local worker:
/// a workflow file, real processes, three jobs in a chain of `needs`. Each
/// job is a task of its own, runs once, and the next one gets the outputs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_runs_a_chain_of_needs_with_outputs_and_every_job_once() {
    let (root, spec, input) = control_fixture();
    let marks = ci_project(
        root.path(),
        &input,
        "  build:\n    runs-on: ubuntu-latest\n    outputs:\n      version: ${{ steps.v.outputs.version }}\n    steps:\n      - run: echo ran >> MARKS/build\n      - id: v\n        run: echo \"version=1.2.3\" >> \"$GITHUB_OUTPUT\"\n  test:\n    needs: build\n    runs-on: ubuntu-latest\n    outputs:\n      seen: ${{ steps.s.outputs.seen }}\n    steps:\n      - id: s\n        run: |\n          echo \"got ${{ needs.build.outputs.version }}\" >> MARKS/test\n          echo \"seen=${{ needs.build.outputs.version }}\" >> \"$GITHUB_OUTPUT\"\n  deploy:\n    needs: test\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo \"deploy ${{ needs.test.outputs.seen }}\" >> MARKS/deploy\n",
    );
    let (code, value) = ci_output(&spec, &input).await;
    assert_eq!(code, Some(0), "{value}");
    assert_eq!(value["ok"], true);
    assert_eq!(value["result"]["state"], "settled");
    assert_eq!(value["result"]["snapshot"]["task_count"], 3);
    assert!(value["result"]["plan_digest"]
        .as_str()
        .unwrap()
        .starts_with("sha256:"));
    let jobs = ci_jobs(&value);
    for job in ["build", "test", "deploy"] {
        assert_eq!(jobs[job], ("success".to_string(), None), "{job}: {value}");
    }
    assert_eq!(ci_marks(&marks, "build"), ["ran"]);
    assert_eq!(ci_marks(&marks, "test"), ["got 1.2.3"]);
    assert_eq!(ci_marks(&marks, "deploy"), ["deploy 1.2.3"]);
    let attempts = ci_attempts(&spec, &value);
    assert_eq!(attempts.len(), 3, "a task per job: {attempts:?}");
    assert!(attempts.values().all(|n| *n == 1), "{attempts:?}");
    shutdown(&load(&spec)).await;
}

/// A worker whose base PATH has Node 22 and whose operator inventory allows
/// Nodenv to install the versions in `inventory`; the manager logs each
/// install to `<returned dir>/calls`.
fn node_toolchain_worker(
    root: &std::path::Path,
    spec: &Spec,
    inventory: &str,
) -> std::path::PathBuf {
    use belt::toolchain::profile::Profile;
    let host = root.join("private-managers");
    let stubs = root.join("tool-stubs");
    std::fs::create_dir(&host).unwrap();
    crate::common::write_executable(&host.join("node"), "#!/bin/sh\nprintf 'v22.0.0\\n'\n");
    let profile_text = format!("schema_version=1\nactive='base22'\n[profiles.base22]\npath=[{:?},{stubs:?},'/usr/bin','/bin']\nshell='/bin/sh'\ncache_namespace='base22'\nrequired_tools=['node']\nallowed_env=['GIT_CONFIG_GLOBAL','GIT_CONFIG_NOSYSTEM','LLVM_PROFILE_FILE']\n", host.to_str().unwrap());
    let profile_file = spec.worker_state_dir.join("profiles.toml");
    std::fs::write(&profile_file, &profile_text).unwrap();
    std::fs::set_permissions(&profile_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    let profile = Profile::load(&spec.worker_state_dir, &spec.env).unwrap();
    let manager = format!(
        r#"#!/bin/sh
set -eu
printf '%s\n' "$1" >> '{host}/calls'
version="$1"
bin="$NODENV_ROOT/versions/$version/bin"
/bin/mkdir -p "$bin"
/usr/bin/printf '#!/bin/sh\necho v%s\n' "$version" > "$bin/node"
/bin/chmod 700 "$bin/node"
"#,
        host = host.display()
    );
    crate::common::write_executable(&host.join("manager"), &manager);
    crate::common::write_executable(&host.join("node-build"), &manager);
    let registry = format!("schema_version=1\nactive_profile='base22'\nprofile_definition={:?}\n[[recipes]]\ntool='node'\nkind='Nodenv'\nmanager={:?}\ndependencies=[{:?}]\nsearch_path=[{:?}{}]\ninventory=[{inventory}]\n", profile.definition_digest().as_str(), host.join("manager").to_str().unwrap(),host.join("node-build").to_str().unwrap(),host.to_str().unwrap(), crate::common::system_search_path_toml());
    let registry_file = spec.worker_state_dir.join("toolchains.toml");
    std::fs::write(&registry_file, registry).unwrap();
    std::fs::set_permissions(&registry_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    host
}

/// A CI task carries the frozen toolchain a plain task of the same source
/// would: the worker lacks the Node version the project declares, activates it
/// (through the same adapters `exec` uses) before the job's steps, and the job
/// sees that version and not the one on the base PATH.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_task_gets_the_declared_toolchain_activated_on_the_worker_before_its_steps() {
    let (root, spec, input) = control_fixture();
    let host = node_toolchain_worker(root.path(), &spec, "'20.0.0','22.0.0'");
    // The project declares Node 20; the worker's base PATH has Node 22.
    std::fs::write(input.join(".node-version"), "20.0.0\n").unwrap();
    let marks = ci_project(
        root.path(),
        &input,
        "  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: node --version >> MARKS/build\n",
    );
    let (code, value) = ci_output(&spec, &input).await;
    if code != Some(0) {
        diagnose_coordinator(&spec);
        diagnose_worker(&spec);
    }
    assert_eq!(code, Some(0), "{value}");
    assert_eq!(ci_jobs(&value)["build"].0, "success", "{value}");
    assert_eq!(ci_marks(&marks, "build"), ["v20.0.0"]);
    // The manager ran once, for the declared version, on the worker.
    let calls = std::fs::read_to_string(host.join("calls")).unwrap();
    assert_eq!(calls.lines().collect::<Vec<_>>(), ["20.0.0"], "{calls}");
    // The task carries the frozen bundle that was activated.
    let run = belt::ids::RunId::parse(value["result"]["target"]["id"].as_str().unwrap()).unwrap();
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let rows = store.ci_run_tasks(&run).unwrap();
    assert!(
        rows.iter().all(|row| !row.spec["toolchains"].is_null()),
        "every CI task of the run carries the frozen toolchain"
    );
    shutdown(&load(&spec)).await;
}

/// The refusal half: a version the operator never authorized leaves no
/// compatible worker for a CI task, as for a plain command. No step runs, no
/// manager runs, and the job does not fall back to the Node on the PATH.
///
/// The block is at placement, not at submit: the run is accepted (its
/// `task_waiting` event exists), and the worker is left out with
/// `capability_mismatch` whose `unmet` line is the worker's own refusal,
/// naming node 21.0.0. That refusal lasts and the worker is the only one, so
/// the task fails with it instead of waiting for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_task_needing_an_unauthorized_toolchain_is_blocked_and_runs_with_no_other_version() {
    let (root, spec, input) = control_fixture();
    let host = node_toolchain_worker(root.path(), &spec, "'20.0.0'");
    std::fs::write(input.join(".node-version"), "21.0.0\n").unwrap();
    let marks = ci_project(
        root.path(),
        &input,
        "  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: node --version >> MARKS/build\n",
    );
    let (code, value) = ci_output(&spec, &input).await;
    // Placed nowhere, and failed rather than left waiting: the worker
    // refused for its own lasting reason, and it is the only one.
    assert_ne!(code, Some(0), "{value}");
    let build = value["result"]["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|job| {
            job["plan_task"]
                .as_str()
                .is_some_and(|t| t.ends_with("build"))
        })
        .unwrap_or_else(|| panic!("{value}"));
    let reason = build["reason"].as_str().unwrap_or_default();
    assert!(
        reason.starts_with("no compatible worker: ")
            && reason.contains(
                "worker refused: toolchain cannot be served: NotInInventory (node 21.0.0)"
            ),
        "{value}"
    );
    let waiting = CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .events_after(0, 10_000)
        .unwrap()
        .into_iter()
        .find(|e| e.kind == "task_waiting")
        .unwrap_or_else(|| panic!("no task_waiting: {value}"));
    assert_eq!(waiting.payload["blocked_reason"], "no_compatible_worker");
    assert_eq!(
        waiting.payload["decision"]["excluded"][0]["unmet"],
        serde_json::json!([
            "worker refused: toolchain cannot be served: NotInInventory (node 21.0.0)"
        ]),
        "{}",
        waiting.payload
    );
    assert!(ci_marks(&marks, "build").is_empty(), "a step ran anyway");
    assert!(!host.join("calls").exists(), "a manager ran");
    shutdown(&load(&spec)).await;
}

/// The frozen toolchain of each CI task of the run, by the task of the plan:
/// the scope it was frozen in and its requirements as `tool=version`.
fn ci_task_toolchains(
    spec: &Spec,
    value: &serde_json::Value,
) -> BTreeMap<String, (serde_json::Value, Vec<String>)> {
    let run = belt::ids::RunId::parse(value["result"]["target"]["id"].as_str().unwrap()).unwrap();
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let rows = store.ci_run_tasks(&run).unwrap();
    rows.into_iter()
        .map(|row| {
            let task = row.spec["ci"]["task"]["task_id"].as_str().unwrap();
            let bundle: belt::toolchain::contract::FrozenBundle =
                serde_json::from_value(row.spec["toolchains"].clone())
                    .unwrap_or_else(|e| panic!("task {task} carries no bundle: {e}"));
            let lines = bundle.frozen.requirements.iter().map(|r| r.describe());
            (
                task.to_string(),
                (
                    serde_json::to_value(&bundle.frozen.scope).unwrap(),
                    lines.collect(),
                ),
            )
        })
        .collect()
}

/// Spec 22.1: the `*-version` input of a `setup-*` step is a declaration of
/// the job it is written in. No version file exists here. The job with the
/// step runs under the version the step names, each leg of a matrix under
/// its own value, and a job without a setup step is frozen and run exactly as
/// before (the project scope, the Node of the base PATH).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_task_runs_under_the_version_its_own_setup_step_declares() {
    let (root, spec, input) = control_fixture();
    let host = node_toolchain_worker(root.path(), &spec, "'18.0.0','20.0.0'");
    let setup = |version: &str| {
        format!("      - uses: actions/setup-node@v4\n        with:\n          node-version: {version}\n")
    };
    let jobs = format!(
        "  plain:\n    runs-on: ubuntu-latest\n    steps:\n      - run: node --version >> MARKS/plain\n  build:\n    runs-on: ubuntu-latest\n    steps:\n{}      - run: node --version >> MARKS/build\n  legs:\n    runs-on: ubuntu-latest\n    strategy:\n      matrix:\n        node: ['18.0.0', '20.0.0']\n    steps:\n{}      - run: node --version >> MARKS/legs-${{{{ matrix.node }}}}\n",
        setup("20.0.0"),
        setup("${{ matrix.node }}"),
    );
    let marks = ci_project(root.path(), &input, &jobs);
    let (code, value) = ci_output(&spec, &input).await;
    if code != Some(0) {
        diagnose_coordinator(&spec);
        diagnose_worker(&spec);
    }
    assert_eq!(code, Some(0), "{value}");
    assert_eq!(ci_marks(&marks, "plain"), ["v22.0.0"]);
    assert_eq!(ci_marks(&marks, "build"), ["v20.0.0"]);
    assert_eq!(ci_marks(&marks, "legs-18.0.0"), ["v18.0.0"]);
    assert_eq!(ci_marks(&marks, "legs-20.0.0"), ["v20.0.0"]);
    // What each task carries: the job's own requirement in the job's scope.
    let file = ".github/workflows/ci.yml";
    let project = serde_json::json!({"project": "", "workflow": null, "job": null, "step": null});
    let job =
        |id: &str| serde_json::json!({"project": "", "workflow": file, "job": id, "step": null});
    let mut carried: Vec<(serde_json::Value, Vec<String>)> =
        ci_task_toolchains(&spec, &value).into_values().collect();
    carried.sort_by_key(|(scope, lines)| format!("{scope} {lines:?}"));
    let mut expected = vec![
        (project, vec![]),
        (job("build"), vec!["node=20.0.0".to_string()]),
        (job("legs"), vec!["node=18.0.0".to_string()]),
        (job("legs"), vec!["node=20.0.0".to_string()]),
    ];
    expected.sort_by_key(|(scope, lines)| format!("{scope} {lines:?}"));
    assert_eq!(carried, expected);
    // The managers ran for the declared versions only.
    let calls = std::fs::read_to_string(host.join("calls")).unwrap();
    let mut calls: Vec<&str> = calls.lines().collect();
    calls.sort();
    calls.dedup();
    assert_eq!(calls, ["18.0.0", "20.0.0"]);
    shutdown(&load(&spec)).await;
}

/// The version only a `setup-*` step names is a requirement of placement as
/// a version file is: a worker that may not provide it is left out with the
/// same `unmet` line, no step runs and no other version is used.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_task_whose_setup_step_needs_an_unauthorized_version_is_not_placed() {
    let (root, spec, input) = control_fixture();
    let host = node_toolchain_worker(root.path(), &spec, "'20.0.0'");
    let marks = ci_project(
        root.path(),
        &input,
        "  build:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/setup-node@v4\n        with:\n          node-version: 21.0.0\n      - run: node --version >> MARKS/build\n",
    );
    let (code, value) = ci_output(&spec, &input).await;
    // Placed nowhere, and failed rather than left waiting: the worker
    // refused for its own lasting reason, and it is the only one.
    assert_ne!(code, Some(0), "{value}");
    let build = value["result"]["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|job| {
            job["plan_task"]
                .as_str()
                .is_some_and(|t| t.ends_with("build"))
        })
        .unwrap_or_else(|| panic!("{value}"));
    let reason = build["reason"].as_str().unwrap_or_default();
    assert!(
        reason.starts_with("no compatible worker: ")
            && reason.contains(
                "worker refused: toolchain cannot be served: NotInInventory (node 21.0.0)"
            ),
        "{value}"
    );
    let waiting = CoordinatorStore::open_read_only(&spec.state_dir)
        .unwrap()
        .events_after(0, 10_000)
        .unwrap()
        .into_iter()
        .find(|e| e.kind == "task_waiting")
        .unwrap_or_else(|| panic!("no task_waiting: {value}"));
    assert_eq!(waiting.payload["blocked_reason"], "no_compatible_worker");
    assert_eq!(
        waiting.payload["decision"]["excluded"][0]["unmet"],
        serde_json::json!([
            "worker refused: toolchain cannot be served: NotInInventory (node 21.0.0)"
        ]),
        "{}",
        waiting.payload
    );
    assert!(ci_marks(&marks, "build").is_empty(), "a step ran anyway");
    assert!(!host.join("calls").exists(), "a manager ran");
    shutdown(&load(&spec)).await;
}

/// Two steps of one job that ask, without a condition, for different
/// versions of one tool are refused when the run is submitted: nothing is
/// queued, nothing is installed, no step runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_refuses_two_setup_versions_of_one_tool_in_one_job() {
    let (root, spec, input) = control_fixture();
    let host = node_toolchain_worker(root.path(), &spec, "'18.0.0','20.0.0'");
    let setup = |version: &str| {
        format!("      - uses: actions/setup-node@v4\n        with:\n          node-version: {version}\n")
    };
    let marks = ci_project(
        root.path(),
        &input,
        &format!(
            "  build:\n    runs-on: ubuntu-latest\n    steps:\n{}{}      - run: node --version >> MARKS/build\n",
            setup("18.0.0"),
            setup("20.0.0")
        ),
    );
    let (code, value) = ci_output(&spec, &input).await;
    assert_ne!(code, Some(0), "{value}");
    let text = value.to_string();
    assert_eq!(value["ok"], false, "{text}");
    assert!(text.contains("environment_mismatch"), "{text}");
    // Both places are named.
    assert!(
        text.contains(
            "(job build): conflicting_versions at .github/workflows/ci.yml:8 and .github/workflows/ci.yml:11"
        ),
        "{text}"
    );
    // A channel the project's own version file names is refused as it was,
    // also when a setup step names the same channel.
    std::fs::write(input.join("rust-toolchain"), "stable\n").unwrap();
    ci_project(
        root.path(),
        &input,
        "  build:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@stable\n      - run: node --version >> MARKS/build\n",
    );
    let (code, value) = ci_output(&spec, &input).await;
    assert_ne!(code, Some(0), "{value}");
    let text = value.to_string();
    assert!(text.contains("environment_mismatch"), "{text}");
    assert!(text.contains("toolchain resolve required"), "{text}");
    assert!(text.contains("rust=stable"), "{text}");
    assert!(ci_marks(&marks, "build").is_empty(), "a step ran anyway");
    assert!(!host.join("calls").exists(), "a manager ran");
    shutdown(&load(&spec)).await;
}

/// Spec 22.1: an input of a setup step belt does not interpret requires
/// nothing. The run is accepted, each such step is told once on stderr, and
/// every job runs on the worker as it did before setup steps were read: the
/// worker reads the same from the source and takes the bundle. What is read
/// of the same job is still required.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_accepts_what_it_does_not_interpret_with_a_notice_and_the_worker_agrees() {
    let (root, spec, input) = control_fixture();
    let host = node_toolchain_worker(root.path(), &spec, "'18.0.0','20.0.0'");
    // The steps themselves only look for their tool on the PATH, so the
    // forms are written for tools this host has.
    let project = "[project]\nrequires-python = '>=3.12'\n";
    std::fs::write(input.join("pyproject.toml"), project).unwrap();
    let job = |id: &str, more: &str, step: &str| {
        format!("  {id}:\n    runs-on: ubuntu-latest\n{more}    steps:\n{step}      - run: node --version >> MARKS/{id}\n")
    };
    let node = |version: &str| {
        format!("      - uses: actions/setup-node@v4\n        with:\n          node-version: {version}\n")
    };
    let python_file = |file: &str| {
        format!(
            "      - uses: actions/setup-python@v5\n        with:\n          python-version-file: {file}\n"
        )
    };
    let jobs = [
        // An expression that is not one matrix or env reference.
        job("expr", "", &node("${{ github.ref_name }}")),
        // A version string belt does not read.
        job(
            "unknown",
            "",
            "      - uses: actions/setup-python@v5\n        with:\n          python-version: pypy3.10\n",
        ),
        // A version file in a format of its own, and one the source lacks.
        job("structured", "", &python_file("pyproject.toml")),
        job("missing", "", &python_file("absent.txt")),
        // A step under a condition.
        job(
            "cond",
            "",
            "      - uses: actions/setup-node@v4\n        if: always()\n        with:\n          node-version: 18.0.0\n",
        ),
        // A channel nothing here resolves to a version, of a tool with a
        // recipe and of one without.
        job("channel", "", "      - uses: dtolnay/rust-toolchain@stable\n"),
        job("alias", "", &node("lts/*")),
        // A matrix key the legs do not have.
        job(
            "legs",
            "    strategy:\n      matrix:\n        os: [a, b]\n",
            &node("${{ matrix.node }}"),
        ),
        // What is read of a job is required; what is not is told.
        job("mixed", "", &format!("{}{}", node("20.0.0"), python_file("pyproject.toml"))),
    ]
    .concat();
    let marks = ci_project(root.path(), &input, &jobs);
    // The rust step looks for `rustc` (and `cargo`); no rust version is asked of it.
    crate::common::write_executable(&host.join("cargo"), "#!/bin/sh\nprintf 'cargo 1.80.0\\n'\n");
    crate::common::write_executable(&host.join("rustc"), "#!/bin/sh\nprintf 'rustc 1.80.0\\n'\n");
    let output = ci_command(&spec, &input).output().await.unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    let value: serde_json::Value =
        serde_json::from_slice(&output.stdout).unwrap_or_else(|e| panic!("{e}: {stderr}"));
    if output.status.code() != Some(0) {
        diagnose_coordinator(&spec);
        diagnose_worker(&spec);
    }
    assert_eq!(output.status.code(), Some(0), "{value} {stderr}");
    // Every job ran: under the Node of the base PATH, or the one its step pins.
    for id in [
        "expr",
        "unknown",
        "structured",
        "missing",
        "cond",
        "alias",
        "channel",
        "legs",
    ] {
        let ran = ci_marks(&marks, id);
        assert!(!ran.is_empty(), "{id} did not run: {stderr}");
        assert!(ran.iter().all(|line| line == "v22.0.0"), "{id}: {ran:?}");
    }
    assert_eq!(ci_marks(&marks, "legs").len(), 2);
    assert_eq!(ci_marks(&marks, "mixed"), ["v20.0.0"]);
    // One notice for each step, with the job and the step's line; the legs of
    // the matrix are one line.
    let workflow = std::fs::read_to_string(input.join(".github/workflows/ci.yml")).unwrap();
    let step_line = |id: &str, nth: usize| {
        let lines: Vec<&str> = workflow.lines().collect();
        let start = lines.iter().position(|l| *l == format!("  {id}:")).unwrap();
        let uses = lines.iter().enumerate().skip(start);
        let mut uses = uses.filter(|(_, l)| l.contains("uses:"));
        uses.nth(nth).unwrap().0 + 1
    };
    let notices: Vec<&str> = stderr
        .lines()
        .filter(|l| l.contains("is required from this step"))
        .collect();
    let told = |id: &str, nth: usize, text: &str| {
        let at = format!(".github/workflows/ci.yml:{}): {text}", step_line(id, nth));
        let found: Vec<&&str> = notices.iter().filter(|l| l.ends_with(&at)).collect();
        assert_eq!(found.len(), 1, "{at}: {stderr}");
        assert!(found[0].starts_with("warning: "), "{}", found[0]);
        assert!(found[0].contains(&format!("job {id}")), "{}", found[0]);
        found[0].to_string()
    };
    told("expr", 0, "node: the version is the expression ${{ github.ref_name }}, which is not known until the run; no node version is required from this step");
    told("unknown", 0, "python: `pypy3.10` is not a version belt reads (invalid_version); no python version is required from this step");
    told("structured", 0, "python: the version file pyproject.toml is not a plain version file; no python version is required from this step");
    told("missing", 0, "python: the version file absent.txt is not a readable file of the captured source; no python version is required from this step");
    told(
        "cond",
        0,
        "node: the step has an `if:` condition; no node version is required from this step",
    );
    told(
        "alias",
        0,
        "node: `lts/*` names no concrete version; no node version is required from this step",
    );
    let legs = told("legs", 0, "node: the version is the expression ${{ matrix.node }}, which is not known until the run; no node version is required from this step");
    assert!(legs.starts_with("warning: job legs, 2 tasks ("), "{legs}");
    told("mixed", 1, "python: the version file pyproject.toml is not a plain version file; no python version is required from this step");
    told(
        "channel",
        0,
        "rust: `stable` names no concrete version; no rust version is required from this step",
    );
    assert_eq!(notices.len(), 9, "{stderr}");
    // What each task carries: nothing of a step that was not interpreted, in
    // the project's scope; the pinned Node in the job's scope.
    let file = ".github/workflows/ci.yml";
    let project = serde_json::json!({"project": "", "workflow": null, "job": null, "step": null});
    let mixed = serde_json::json!({"project": "", "workflow": file, "job": "mixed", "step": null});
    let carried: Vec<(serde_json::Value, Vec<String>)> =
        ci_task_toolchains(&spec, &value).into_values().collect();
    assert_eq!(carried.len(), 10);
    let pinned = (mixed, vec!["node=20.0.0".to_string()]);
    assert_eq!(carried.iter().filter(|c| **c == pinned).count(), 1);
    let none = (project, vec![]);
    assert_eq!(
        carried.iter().filter(|c| **c == none).count(),
        9,
        "{carried:?}"
    );
    // The manager ran for the pinned version only.
    let calls = std::fs::read_to_string(host.join("calls")).unwrap();
    let mut calls: Vec<&str> = calls.lines().collect();
    calls.dedup();
    assert_eq!(calls, ["20.0.0"]);
    shutdown(&load(&spec)).await;
}

/// What each task of the run carries: the job of its bundle's scope, its
/// requirements, and the versions its bundle was frozen to.
fn ci_task_selections(
    spec: &Spec,
    value: &serde_json::Value,
) -> Vec<(Option<String>, Vec<String>, Vec<String>)> {
    let run = belt::ids::RunId::parse(value["result"]["target"]["id"].as_str().unwrap()).unwrap();
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let rows = store.ci_run_tasks(&run).unwrap();
    let mut carried: Vec<_> = rows
        .into_iter()
        .map(|row| {
            let bundle: belt::toolchain::contract::FrozenBundle =
                serde_json::from_value(row.spec["toolchains"].clone()).unwrap();
            let frozen = &bundle.frozen;
            let scope = serde_json::to_value(&frozen.scope).unwrap();
            (
                scope["job"].as_str().map(String::from),
                frozen.requirements.iter().map(|r| r.describe()).collect(),
                frozen
                    .selections
                    .iter()
                    .map(|s| s.concrete.to_string())
                    .collect(),
            )
        })
        .collect();
    carried.sort();
    carried
}

/// A range no registry resolves is frozen, for the task that asks for it, to
/// the version this host's own tool reports when that version is in the
/// range: the range of a setup step, and the range of the project's version
/// file. The worker reads the same from the source, takes the bundle and
/// runs the job on its own tool of exactly that version. An alias of a setup
/// step in another job of the same run is no requirement, as before: that job
/// is told so and runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_accepts_a_range_the_native_tool_satisfies_frozen_to_the_observed_version() {
    let (root, spec, input) = control_fixture();
    native_node_profile(root.path(), &spec, "20.11.1");
    let job = |id: &str, version: &str| {
        format!("  {id}:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/setup-node@v4\n        with:\n          node-version: {version}\n      - run: node --version >> MARKS/{id}\n")
    };
    let marks = ci_project(
        root.path(),
        &input,
        &[job("range", "20"), job("alias", "lts/*")].concat(),
    );
    let output = ci_command(&spec, &input).output().await.unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    let value: serde_json::Value =
        serde_json::from_slice(&output.stdout).unwrap_or_else(|e| panic!("{e}: {stderr}"));
    if output.status.code() != Some(0) {
        diagnose_coordinator(&spec);
        diagnose_worker(&spec);
    }
    assert_eq!(output.status.code(), Some(0), "{value} {stderr}");
    assert_eq!(ci_marks(&marks, "range"), ["v20.11.1"]);
    assert_eq!(ci_marks(&marks, "alias"), ["v20.11.1"]);
    // The alias is told once; the range is a requirement and is not.
    let notices: Vec<&str> = stderr
        .lines()
        .filter(|l| l.contains("is required from this step"))
        .collect();
    assert_eq!(notices.len(), 1, "{stderr}");
    assert!(notices[0].contains("job alias"), "{stderr}");
    assert!(
        notices[0].ends_with(
            "node: `lts/*` names no concrete version; no node version is required from this step"
        ),
        "{stderr}"
    );
    let range = "node=>=20.0.0 <21.0.0-0".to_string();
    assert_eq!(
        ci_task_selections(&spec, &value),
        [
            (None, Vec::<String>::new(), Vec::<String>::new()),
            (
                Some("range".to_string()),
                vec![range.clone()],
                vec!["20.11.1".to_string()]
            ),
        ]
    );
    // The same range written in the project's version file, for a job with
    // no setup step.
    std::fs::write(input.join(".nvmrc"), "20\n").unwrap();
    let marks = ci_project(
        root.path(),
        &input,
        "  plain:\n    runs-on: ubuntu-latest\n    steps:\n      - run: node --version >> MARKS/plain\n",
    );
    let (code, value) = ci_output(&spec, &input).await;
    if code != Some(0) {
        diagnose_coordinator(&spec);
        diagnose_worker(&spec);
    }
    assert_eq!(code, Some(0), "{value}");
    assert_eq!(ci_marks(&marks, "plain"), ["v20.11.1"]);
    assert_eq!(
        ci_task_selections(&spec, &value),
        [(None, vec![range], vec!["20.11.1".to_string()])]
    );
    assert!(
        !spec.worker_state_dir.join("toolchains").exists()
            || std::fs::read_dir(spec.worker_state_dir.join("toolchains"))
                .unwrap()
                .count()
                == 0,
        "something was installed"
    );
    shutdown(&load(&spec)).await;
}

/// Two setup steps of one job name an alias each: the one the registry
/// resolves stays a requirement of the task, frozen to the resolved version,
/// and the job runs on it. Only the one nothing resolves is no requirement,
/// and only that one is told.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_accepts_an_alias_the_registry_resolves_beside_one_nothing_resolves() {
    let (root, spec, input) = control_fixture();
    let host = node_toolchain_worker(root.path(), &spec, "'20.0.0'");
    // The operator maps the alias to a version of the inventory.
    let registry_file = spec.worker_state_dir.join("toolchains.toml");
    let registry = std::fs::read_to_string(&registry_file).unwrap();
    std::fs::write(
        &registry_file,
        format!("{registry}resolved_inputs={{'lts/*'='20.0.0'}}\n"),
    )
    .unwrap();
    // The rust step looks for `rustc` (and `cargo`); no rust version is asked of it.
    crate::common::write_executable(&host.join("cargo"), "#!/bin/sh\nprintf 'cargo 1.80.0\\n'\n");
    crate::common::write_executable(&host.join("rustc"), "#!/bin/sh\nprintf 'rustc 1.80.0\\n'\n");
    let marks = ci_project(
        root.path(),
        &input,
        "  build:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: dtolnay/rust-toolchain@stable\n      - uses: actions/setup-node@v4\n        with:\n          node-version: lts/*\n      - run: node --version >> MARKS/build\n",
    );
    let output = ci_command(&spec, &input).output().await.unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    let value: serde_json::Value =
        serde_json::from_slice(&output.stdout).unwrap_or_else(|e| panic!("{e}: {stderr}"));
    if output.status.code() != Some(0) {
        diagnose_coordinator(&spec);
        diagnose_worker(&spec);
    }
    assert_eq!(output.status.code(), Some(0), "{value} {stderr}");
    assert_eq!(ci_marks(&marks, "build"), ["v20.0.0"]);
    let notices: Vec<&str> = stderr
        .lines()
        .filter(|l| l.contains("is required from this step"))
        .collect();
    assert_eq!(notices.len(), 1, "{stderr}");
    assert!(
        notices[0].ends_with(
            "rust: `stable` names no concrete version; no rust version is required from this step"
        ),
        "{stderr}"
    );
    assert_eq!(
        ci_task_selections(&spec, &value),
        [(
            Some("build".to_string()),
            vec!["node=lts/*".to_string()],
            vec!["20.0.0".to_string()]
        )]
    );
    shutdown(&load(&spec)).await;
}

/// A job of a setup step whose range neither a registry resolves nor this
/// host's own tool is in.
fn ci_node_job(id: &str, version: &str, more: &str) -> String {
    format!("  {id}:\n{more}    runs-on: ubuntu-latest\n    steps:\n      - uses: actions/setup-node@v4\n        with:\n          node-version: {version}\n      - run: node --version >> MARKS/{id}\n")
}

/// A job with no toolchain requirement.
fn ci_plain_job(id: &str, more: &str) -> String {
    format!("  {id}:\n{more}    runs-on: ubuntu-latest\n    steps:\n      - run: echo ran >> MARKS/{id}\n")
}

/// The line of the report for the job `id`.
fn ci_job<'a>(value: &'a serde_json::Value, id: &str) -> &'a serde_json::Value {
    let jobs = value["result"]["jobs"].as_array().unwrap();
    let named = |job: &&serde_json::Value| {
        job["job"] == id || job["plan_task"].as_str().is_some_and(|t| t.ends_with(id))
    };
    jobs.iter()
        .find(named)
        .unwrap_or_else(|| panic!("no job {id}: {value}"))
}

/// Spec 22.1: a job no worker resolves the toolchains of does not stop the
/// run. Every other job runs (one that requires nothing, and one whose
/// alias is no requirement); that job fails without a step, with the
/// refusal and what it requires as its reason; the run is a failure, not a
/// cancel.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_runs_the_other_jobs_when_one_cannot_be_placed() {
    let (root, spec, input) = control_fixture();
    native_node_profile(root.path(), &spec, "20.11.1");
    let marks = ci_project(
        root.path(),
        &input,
        &[
            ci_node_job("range", "18", ""),
            ci_node_job("alias", "lts/*", ""),
            ci_plain_job("plain", ""),
        ]
        .concat(),
    );
    let (code, value) = ci_output(&spec, &input).await;
    let text = value.to_string();
    assert!(code.is_some_and(|code| code != 0), "{code:?} {text}");
    assert_ne!(code, Some(belt::error::exit::CANCELLED), "{text}");
    assert_eq!(value["ok"], false, "{text}");
    assert_eq!(value["result"]["state"], "settled", "{text}");
    assert_eq!(
        value["result"]["snapshot"]["cancel_requested"], false,
        "{text}"
    );
    let jobs = ci_jobs(&value);
    assert_eq!(ci_job(&value, "range")["status"], "failure", "{text}");
    assert_eq!(jobs["alias"].0, "success", "{text}");
    assert_eq!(jobs["plain"].0, "success", "{text}");
    // The refusal names the requirements, then what the worker has and the
    // command that would give it a version in range (spec 22.1).
    let reason = ci_job(&value, "range")["reason"]
        .as_str()
        .unwrap_or_default();
    assert!(
        reason.starts_with(
            "toolchain resolve required: no coherent worker proposal (node=>=18.0.0 <19.0.0-0) | "
        ) && reason.contains("node >=18.0.0 <19.0.0-0 wanted, found PATH node 20.11.1; fix: ")
            && reason.contains("`mise install node@18`"),
        "{text}"
    );
    assert!(ci_marks(&marks, "range").is_empty(), "a step ran anyway");
    assert_eq!(ci_marks(&marks, "plain"), ["ran"]);
    assert_eq!(ci_marks(&marks, "alias"), ["v20.11.1"]);
    let attempts = ci_attempts(&spec, &value);
    let placed: Vec<_> = attempts
        .iter()
        .filter(|(_, n)| **n > 0)
        .map(|(t, _)| t.as_str())
        .collect();
    assert!(placed.iter().all(|t| !t.ends_with("range")), "{attempts:?}");
    assert_eq!(placed.len(), 2, "{attempts:?}");
    shutdown(&load(&spec)).await;
}

/// Spec 22.1: the jobs that need a job no worker can be placed for settle
/// as after any failure: skipped, unless `if: always()` lets them run, and
/// then they see the job as a failure. The run ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_settles_what_needs_a_job_that_cannot_be_placed_as_after_a_failure() {
    let (root, spec, input) = control_fixture();
    native_node_profile(root.path(), &spec, "20.11.1");
    let marks = ci_project(
        root.path(),
        &input,
        &[
            ci_node_job("range", "18", ""),
            ci_plain_job("after", "    needs: range\n"),
            ci_plain_job("last", "    needs: after\n"),
            "  report:\n    needs: range\n    if: always()\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo \"range was ${{ needs.range.result }}\" >> MARKS/report\n".to_string(),
        ]
        .concat(),
    );
    let (code, value) = ci_output(&spec, &input).await;
    let text = value.to_string();
    assert!(code.is_some_and(|code| code != 0), "{code:?} {text}");
    assert_ne!(code, Some(belt::error::exit::CANCELLED), "{text}");
    assert_eq!(value["result"]["state"], "settled", "{text}");
    let jobs = ci_jobs(&value);
    assert_eq!(ci_job(&value, "range")["status"], "failure", "{text}");
    assert_eq!(
        jobs["after"],
        ("skipped".to_string(), Some("needs failed".to_string())),
        "{text}"
    );
    assert_eq!(jobs["last"].0, "skipped", "{text}");
    assert_eq!(jobs["report"].0, "success", "{text}");
    assert_eq!(ci_marks(&marks, "report"), ["range was failure"]);
    for idle in ["range", "after", "last"] {
        assert!(ci_marks(&marks, idle).is_empty(), "{idle} ran");
    }
    shutdown(&load(&spec)).await;
}

/// Spec 22.1: when no job of the run can be placed, nothing would run: the
/// run is refused when it is submitted, with the refusal of the first job,
/// and nothing is queued.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_refuses_a_run_of_which_no_job_can_be_placed() {
    let (root, spec, input) = control_fixture();
    native_node_profile(root.path(), &spec, "20.11.1");
    let marks = ci_project(
        root.path(),
        &input,
        &[
            ci_node_job("range", "18", ""),
            ci_node_job("other", "19", ""),
        ]
        .concat(),
    );
    let (code, value) = ci_output(&spec, &input).await;
    let text = value.to_string();
    assert_eq!(code, Some(76), "{text}");
    assert_eq!(value["ok"], false, "{text}");
    assert!(text.contains("environment_mismatch"), "{text}");
    assert!(
        text.contains(
            "toolchain resolve required: no coherent worker proposal (node=>=18.0.0 <19.0.0-0)"
        ),
        "{text}"
    );
    assert!(ci_marks(&marks, "range").is_empty(), "a step ran anyway");
    assert!(ci_marks(&marks, "other").is_empty(), "a step ran anyway");
    shutdown(&load(&spec)).await;
}

/// Fill the worker's plan store with as many plans as it keeps. Their time is
/// ahead of the clock, so no delivery evicts them however long the test takes.
fn fill_plan_store(worker_state_dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let plans = belt::worker::ci_task::plans_dir(worker_state_dir);
    std::fs::create_dir_all(&plans).unwrap();
    let later = std::time::SystemTime::now() + Duration::from_secs(24 * 3600);
    (0..belt::worker::ci_task::MAX_PLANS)
        .map(|n| {
            let digest = belt::ids::Digest::of_bytes(format!("filler {n}").as_bytes());
            let path = belt::worker::ci_task::plan_path(worker_state_dir, &digest);
            std::fs::write(&path, b"{}").unwrap();
            std::fs::File::options()
                .append(true)
                .open(&path)
                .unwrap()
                .set_modified(later)
                .unwrap();
            path
        })
        .collect()
}

/// A worker that holds as many frozen plans as it may does not take one
/// more. The run does not wait without a word: it gets the event
/// `ci_plan_refused` once, the worker is left out of the placement by name
/// (shown with the task), the refusals that go on are told as the event
/// `source_delivery_failed` that `belt ci` says on stderr, and when the
/// worker has room again the plan is delivered and the run goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_says_why_it_waits_for_a_worker_whose_plan_store_is_full_and_goes_on_after() {
    let (root, spec, input) = control_fixture();
    let marks = ci_project(
        root.path(),
        &input,
        "  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ran >> MARKS/build\n",
    );
    // As many plans as a worker keeps, none of them the plan of this run.
    let fillers = fill_plan_store(&spec.worker_state_dir);

    let mut command = ci_command(&spec, &input);
    command.kill_on_drop(true);
    let running = tokio::spawn(async move { command.output().await.unwrap() });
    let events = |kind: &str| -> Vec<belt::storage::Event> {
        let Ok(store) = CoordinatorStore::open_read_only(&spec.state_dir) else {
            return Vec::new();
        };
        let all = store.events_after(0, 10_000).unwrap_or_default();
        all.into_iter().filter(|e| e.kind == kind).collect()
    };
    let started = std::time::Instant::now();
    let (refused, waiting) = loop {
        let (refused, waiting) = (events("ci_plan_refused"), events("task_waiting"));
        if !refused.is_empty() && !waiting.is_empty() {
            break (refused, waiting);
        }
        if started.elapsed() > Duration::from_secs(120) {
            diagnose_coordinator(&spec);
            diagnose_worker(&spec);
            panic!("the run did not say why it waits");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert!(!running.is_finished());
    let reason = refused[0].payload["reason"].as_str().unwrap().to_string();
    assert!(reason.contains("OVERLOADED"), "{reason}");
    assert!(refused[0].payload["worker"].is_string());
    let excluded = &waiting[0].payload["decision"]["excluded"];
    assert_eq!(excluded[0]["why"], "input_refused", "{excluded}");
    assert_eq!(excluded[0]["unmet"], serde_json::json!([reason]));
    // As `show` reads it.
    let run = belt::ids::RunId::parse(refused[0].run_id.as_deref().unwrap()).unwrap();
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let tasks = store.query_tasks(run, 16, None).unwrap();
    assert_eq!(tasks.items.len(), 1);
    let placement = tasks.items[0].placement.clone().unwrap();
    assert_eq!(placement.excluded[0].unmet, std::slice::from_ref(&reason));
    drop(store);
    assert!(ci_marks(&marks, "build").is_empty());

    // The refusals go on: once they have lasted, the run is told why its
    // input does not reach the worker, and `belt ci` says it.
    let started = std::time::Instant::now();
    let failed = loop {
        let failed = events("source_delivery_failed");
        if !failed.is_empty() {
            break failed;
        }
        if started.elapsed() > Duration::from_secs(120) {
            diagnose_coordinator(&spec);
            diagnose_worker(&spec);
            panic!("the run was not told that its input does not arrive");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let why = failed[0].payload["reason"].as_str().unwrap();
    assert!(why.contains("OVERLOADED"), "{why}");
    assert!(failed[0].payload["failures"].as_u64().unwrap() >= 3);
    // `belt ci` reads it every 2 s: leave it the time to.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!running.is_finished());

    // The worker has room again: the delivery that is tried again arrives.
    for path in &fillers {
        std::fs::remove_file(path).unwrap();
    }
    let output = match tokio::time::timeout(Duration::from_secs(240), running).await {
        Ok(output) => output.unwrap(),
        Err(elapsed) => {
            diagnose_coordinator(&spec);
            diagnose_worker(&spec);
            panic!("ci did not end: {elapsed}");
        }
    };
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(output.status.code(), Some(0), "{value}");
    assert_eq!(ci_jobs(&value)["build"].0, "success", "{value}");
    assert_eq!(ci_marks(&marks, "build"), ["ran"]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("belt ci: the source of the run has not reached worker ")
            && stderr.contains("OVERLOADED"),
        "{stderr}"
    );
    // Told once, however often the delivery was tried.
    assert_eq!(events("ci_plan_refused").len(), 1);
    shutdown(&load(&spec)).await;
}

/// A run with no waiting task whose frozen plan the parent loses while the
/// job is still queued (the worker's plan store is full, so the delivery is
/// tried again): the delivery finds the plan gone, cancels the queued job
/// with the reason, says so once (`ci_task_unrunnable`), and `ci` ends as no
/// success instead of waiting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_ends_a_queued_job_whose_plan_the_parent_lost_without_a_waiting_task() {
    let (root, spec, input) = control_fixture();
    let marks = ci_project(
        root.path(),
        &input,
        "  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ran >> MARKS/build\n",
    );
    fill_plan_store(&spec.worker_state_dir);
    let mut command = ci_command(&spec, &input);
    command.kill_on_drop(true);
    let running = tokio::spawn(async move { command.output().await.unwrap() });
    let events = |kind: &str| -> Vec<belt::storage::Event> {
        let Ok(store) = CoordinatorStore::open_read_only(&spec.state_dir) else {
            return Vec::new();
        };
        let all = store.events_after(0, 10_000).unwrap_or_default();
        all.into_iter().filter(|e| e.kind == kind).collect()
    };
    // The delivery is refused and tried again: the job is queued, and the run
    // has no task that waits for an input.
    let started = std::time::Instant::now();
    let refused = loop {
        let refused = events("ci_plan_refused");
        if !refused.is_empty() {
            break refused;
        }
        if started.elapsed() > Duration::from_secs(120) {
            diagnose_coordinator(&spec);
            diagnose_worker(&spec);
            panic!("the delivery was never refused");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let run = belt::ids::RunId::parse(refused[0].run_id.as_deref().unwrap()).unwrap();
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    assert!(store.ci_waiting_runs(16).unwrap().is_empty());
    let rows = store.ci_run_tasks(&run).unwrap();
    let digest = belt::ids::Digest::parse(rows[0].spec["plan_digest"].as_str().unwrap()).unwrap();
    drop(store);
    std::fs::remove_file(belt::worker::ci_task::plan_path(&spec.state_dir, &digest)).unwrap();

    let output = match tokio::time::timeout(Duration::from_secs(120), running).await {
        Ok(output) => output.unwrap(),
        Err(elapsed) => {
            diagnose_coordinator(&spec);
            diagnose_worker(&spec);
            panic!("ci did not end: {elapsed}");
        }
    };
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        output.status.code().is_some_and(|code| code != 0),
        "{value}"
    );
    let jobs = ci_jobs(&value);
    assert_eq!(jobs.len(), 1, "{value}");
    assert!(
        jobs.values().all(|(status, _)| status != "success"),
        "{value}"
    );
    assert!(ci_marks(&marks, "build").is_empty());
    let unrunnable = events("ci_task_unrunnable");
    assert_eq!(unrunnable.len(), 1, "{unrunnable:?}");
    assert_eq!(unrunnable[0].run_id.as_deref(), Some(run.as_str()));
    let reason = unrunnable[0].payload["reason"].as_str().unwrap();
    assert!(reason.contains("frozen plan"), "{reason}");
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let shown = store.query_tasks(run, 16, None).unwrap();
    assert_eq!(shown.items[0].unrunnable.as_deref(), Some(reason));
    drop(store);
    // The delivery does not go on trying: nothing more is recorded.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(events("ci_task_unrunnable").len(), 1);
    shutdown(&load(&spec)).await;
}

/// A job that fails: the jobs that need it are skipped without a step
/// started (and so is what needs those), `if: always()` and `if: failure()`
/// run, and the run is a failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_skips_what_needs_a_failed_job_and_runs_always_and_failure() {
    let (root, spec, input) = control_fixture();
    let marks = ci_project(
        root.path(),
        &input,
        "  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ran >> MARKS/build; exit 3\n  test:\n    needs: build\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ran >> MARKS/test\n  deploy:\n    needs: test\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ran >> MARKS/deploy\n  report:\n    needs: test\n    if: always()\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo \"test was ${{ needs.test.result }}\" >> MARKS/report\n  alarm:\n    needs: build\n    if: failure()\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ran >> MARKS/alarm\n  calm:\n    needs: build\n    if: success()\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ran >> MARKS/calm\n",
    );
    let (code, value) = ci_output(&spec, &input).await;
    assert!(code.is_some_and(|code| code != 0), "{code:?} {value}");
    assert_eq!(value["ok"], false);
    assert_eq!(value["result"]["state"], "settled");
    assert_eq!(value["result"]["snapshot"]["task_count"], 6);
    let jobs = ci_jobs(&value);
    assert_eq!(jobs["build"].0, "failure", "{value}");
    assert_eq!(
        jobs["test"],
        ("skipped".to_string(), Some("needs failed".to_string()))
    );
    assert_eq!(jobs["deploy"].0, "skipped", "{value}");
    assert_eq!(jobs["calm"].0, "skipped", "{value}");
    assert_eq!(jobs["report"].0, "success", "{value}");
    assert_eq!(jobs["alarm"].0, "success", "{value}");
    assert_eq!(ci_marks(&marks, "build"), ["ran"]);
    assert_eq!(ci_marks(&marks, "report"), ["test was skipped"]);
    assert_eq!(ci_marks(&marks, "alarm"), ["ran"]);
    for skipped in ["test", "deploy", "calm"] {
        assert!(ci_marks(&marks, skipped).is_empty(), "{skipped} ran");
    }
    let attempts = ci_attempts(&spec, &value);
    assert_eq!(attempts.len(), 6);
    assert!(attempts.values().all(|n| *n == 1), "{attempts:?}");
    shutdown(&load(&spec)).await;
}

/// Without `--json`, a job that failed is followed by the step that failed,
/// its exit code, the end of its log and the commands to read all of it and
/// to run it again; `--junit` writes every job as JUnit XML. `-j` runs only
/// the job named, and says that such a run posts no GitHub status.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_says_what_failed_writes_junit_and_runs_only_the_jobs_named() {
    let (root, spec, input) = control_fixture();
    ci_project(
        root.path(),
        &input,
        "  build:\n    runs-on: ubuntu-latest\n    steps:\n      - name: compile\n        run: echo compiling; echo 'boom <error> & more' >&2; exit 3\n  lint:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo linted\n",
    );
    let report = root.path().join("report.xml");
    let text = |args: &[&str]| {
        let mut command = tokio::process::Command::new(&spec.executable);
        command
            .args(args)
            .env_clear()
            .envs(
                std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)),
            )
            .envs(&spec.env)
            .current_dir(&input)
            .kill_on_drop(true);
        async move {
            tokio::time::timeout(Duration::from_secs(240), command.output())
                .await
                .expect("ci ends")
                .unwrap()
        }
    };
    let out = text(&[
        "ci",
        "--no-status",
        "--tail",
        "5",
        "--junit",
        report.to_str().unwrap(),
    ])
    .await;
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(!out.status.success(), "{out:?}");
    assert!(
        stdout.contains("build: failure [belt logs task_"),
        "{stdout}"
    );
    assert!(stdout.contains("lint: success\n"), "{stdout}");
    assert!(
        stdout.contains("FAILURE build: step \"compile\" exited 3"),
        "{stdout}"
    );
    assert!(stdout.contains("  | boom <error> & more\n"), "{stdout}");
    assert!(stdout.contains("  logs:  belt logs task_"), "{stdout}");
    assert!(stdout.contains("  retry: belt retry task_"), "{stdout}");
    let failed_run = stdout
        .lines()
        .find_map(|l| l.strip_prefix("run_").and(l.split_whitespace().next()))
        .unwrap()
        .to_string();
    let xml = std::fs::read_to_string(&report).unwrap();
    assert!(
        xml.contains(
            "<testsuite name=\".github/workflows/ci.yml\" tests=\"2\" failures=\"1\" errors=\"0\" skipped=\"0\""
        ),
        "{xml}"
    );
    assert!(
        xml.contains("<failure message=\"step &quot;compile&quot; exited 3\">"),
        "{xml}"
    );
    assert!(xml.contains("boom &lt;error&gt; &amp; more"), "{xml}");
    assert!(
        xml.contains("<testcase classname=\".github/workflows/ci.yml\" name=\"lint\""),
        "{xml}"
    );

    let out = text(&["--json", "ci", "-j", "lint"]).await;
    assert!(out.status.success(), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr)
            .contains("posting no GitHub status: -w/-j run only part of the plan"),
        "{out:?}"
    );
    let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let jobs = ci_jobs(&value);
    assert_eq!(jobs.keys().collect::<Vec<_>>(), ["lint"], "{value}");
    assert_eq!(jobs["lint"].0, "success", "{value}");
    let status = &value["result"]["github_status"];
    assert_eq!(status["posting"], "skipped", "{value}");
    assert_eq!(
        status["reason"], "-w/-j run only part of the plan",
        "{value}"
    );
    // Nor is it posted later: it does not speak for the commit.
    let run = value["result"]["target"]["id"].as_str().unwrap();
    let out = text(&["--json", "ci", "status", run, "--post"]).await;
    assert!(!out.status.success(), "{out:?}");
    let refused: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(
        refused["error"]["message"]
            .as_str()
            .unwrap()
            .contains("ran only part of the plan"),
        "{refused}"
    );
    // `ls` and `show` print the runs for a person.
    let out = text(&["ls"]).await;
    let listed = String::from_utf8_lossy(&out.stdout);
    assert!(listed.starts_with("RUN "), "{listed}");
    let line = listed
        .lines()
        .find(|l| l.starts_with(&failed_run))
        .unwrap_or_else(|| panic!("{listed}"));
    assert!(line.ends_with("failed (1)"), "{listed}");
    let out = text(&["show", &failed_run]).await;
    let shown = String::from_utf8_lossy(&out.stdout);
    assert!(
        shown.starts_with(&format!("run {failed_run}  failed (1)\n")),
        "{shown}"
    );
    assert!(
        shown.contains("github   failure, not posted (--no-status)"),
        "{shown}"
    );
    assert!(shown.contains("logs: belt logs task_"), "{shown}");
    shutdown(&load(&spec)).await;
}

/// Ctrl-C on `ci`: the job that runs is stopped, the job that waits for it
/// is never placed, and the run settles as cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_sigint_cancels_the_running_job_and_the_ones_that_wait() {
    ci_signal_cancels_the_run(libc::SIGINT, "SIGINT").await;
}

/// SIGTERM on `ci` (a supervisor or `timeout` stopping it) cancels the run
/// as Ctrl-C does: the run does not go on without anyone waiting for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_sigterm_cancels_the_running_job_and_the_ones_that_wait() {
    ci_signal_cancels_the_run(libc::SIGTERM, "SIGTERM").await;
}

async fn ci_signal_cancels_the_run(signal: libc::c_int, name: &str) {
    let (root, spec, input) = control_fixture();
    let marks = ci_project(
        root.path(),
        &input,
        &crate::fixture_process::script("  first:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo started >> MARKS/first; sleep 60\n  second:\n    needs: first\n    if: always()\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ran >> MARKS/second\n"),
    );
    let mut child = ci_command(&spec, &input)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    assert!(pid > 1);
    let identity = belt::platform::process_start_identity(pid);
    assert!(identity.identity().is_some());
    let started = tokio::time::timeout(Duration::from_secs(120), async {
        while ci_marks(&marks, "first").is_empty() {
            assert!(
                child.try_wait().unwrap().is_none(),
                "ci exited before its job started"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    started.await.unwrap_or_else(|elapsed| {
        diagnose_coordinator(&spec);
        diagnose_worker(&spec);
        panic!("the first job did not start: {elapsed}");
    });
    assert_eq!(belt::platform::process_start_identity(pid), identity);
    assert!(belt::platform::signal_pid(pid, signal));
    let output = tokio::time::timeout(Duration::from_secs(60), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        matches!(output.status.code(), Some(130 | 143)),
        "{} {stderr}",
        String::from_utf8_lossy(&output.stdout),
    );
    // It says on stderr that the signal cancels the run.
    assert!(
        stderr.contains(&format!("belt ci: {name}: cancelling the run")),
        "{stderr}"
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["result"]["state"], "stop_confirmed");
    assert_eq!(value["result"]["cancel_acknowledged"], true);
    // Each line of the report has its task, and `show` maps a task back
    // to its job.
    let run = value["result"]["target"]["id"].as_str().unwrap();
    let jobs = value["result"]["jobs"].as_array().unwrap();
    assert!(!jobs.is_empty(), "{value}");
    let show = |id: &str| -> serde_json::Value {
        let output = std::process::Command::new(&spec.executable)
            .args(["--json", "show", id])
            .env_clear()
            .envs(
                std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)),
            )
            .envs(&spec.env)
            .current_dir(&input)
            .output()
            .unwrap();
        serde_json::from_slice(&output.stdout).unwrap()
    };
    let listed = show(run);
    let items = listed["data"]["tasks"]["items"].as_array().unwrap();
    for job in jobs {
        let task = job["task_id"].as_str().unwrap();
        let shown = show(task);
        assert_eq!(
            shown["data"]["task"]["plan_task"], job["plan_task"],
            "{shown}"
        );
        let item = items.iter().find(|t| t["task_id"] == task).unwrap();
        assert_eq!(item["plan_task"], job["plan_task"], "{listed}");
    }
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    assert!(store.list_nonterminal_attempts().unwrap().is_empty());
    assert!(store.ci_waiting_runs(8).unwrap().is_empty());
    let attempts = ci_attempts(&spec, &value);
    let mut counts: Vec<usize> = attempts.values().copied().collect();
    counts.sort();
    assert_eq!(
        counts,
        [0, 1],
        "the job that waited was never placed: {attempts:?}"
    );
    // Not even `always()` runs after the run was cancelled before it was placed.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(ci_marks(&marks, "second").is_empty());
    assert_eq!(ci_marks(&marks, "first"), ["started"]);
    shutdown(&load(&spec)).await;
}

/// `ci` on a Git repository: the worktree as it is (with what is not
/// committed), and a commit named on the command line.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ci_runs_the_worktree_of_a_git_repository_and_a_named_commit() {
    let (root, mut spec) = fixture();
    // The worker makes the workspace of a Git source with fast-worktree.
    spec.env.insert(
        "PATH".into(),
        private_tool_path(root.path(), &["git", "fast-worktree"]),
    );
    let config = root.path().join(".config/belt");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(
        config.join("config.toml"),
        "schema_version = 1\n[coordinator]\nheartbeat_seconds = 1\nstale_seconds = 3\n",
    )
    .unwrap();
    belt::service::bootstrap::write_input(&config.join("coordinator.json"), &spec).unwrap();
    let repo = root.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let jobs = |word: &str| {
        format!(
            "  build:\n    runs-on: ubuntu-latest\n    outputs:\n      word: ${{{{ steps.w.outputs.word }}}}\n    steps:\n      - id: w\n        run: echo \"word={word}\" >> \"$GITHUB_OUTPUT\"\n  test:\n    needs: build\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo \"${{{{ needs.build.outputs.word }}}}\" >> MARKS/test\n"
        )
    };
    let marks = ci_project(root.path(), &repo, &jobs("committed"));
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    git(&["init", "-q"]);
    git(&["config", "user.name", "Fixture"]);
    git(&["config", "user.email", "fixture@example.invalid"]);
    git(&["add", "."]);
    git(&["commit", "-qm", "first"]);
    // Not committed: the worktree says another word.
    ci_project(root.path(), &repo, &jobs("dirty"));

    let (code, value) = ci_output(&spec, &repo).await;
    assert_eq!(code, Some(0), "{value}");
    assert_eq!(ci_marks(&marks, "test"), ["dirty"]);
    let more = ["--snapshot", "commit", "--ref", "HEAD"];
    let (code, value) = ci_output_with(&spec, &repo, &more).await;
    assert_eq!(code, Some(0), "{value}");
    assert_eq!(ci_marks(&marks, "test"), ["dirty", "committed"]);
    let jobs = ci_jobs(&value);
    assert_eq!(jobs["build"].0, "success");
    assert_eq!(jobs["test"].0, "success");
    shutdown(&load(&spec)).await;
}

/// A32, end to end with the real binary and a fake `gh` (a script that
/// writes down how it was called; nothing here reaches GitHub): the success
/// of a dirty worktree is not posted to the original HEAD, a run of exactly
/// what the commit holds is posted to it once, and a post that fails leaves
/// the result and the exit code as they were and is shown with the run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a32_ci_posts_a_status_only_for_what_the_commit_holds_and_a_failed_post_changes_no_result()
{
    let (root, mut spec) = fixture();
    spec.env.insert(
        "PATH".into(),
        private_tool_path(root.path(), &["git", "fast-worktree"]),
    );
    let (calls, refuse) = (root.path().join("gh-calls"), root.path().join("gh-refuse"));
    let gh = root.path().join("bin/gh");
    std::fs::write(
        &gh,
        format!(
            "#!/bin/sh\nprintf \x27%s\\n\x27 \"$*\" >> {calls:?}\nif [ -e {refuse:?} ]; then echo \x27gh: Bad credentials (HTTP 401)\x27 >&2; exit 1; fi\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&gh, std::fs::Permissions::from_mode(0o755)).unwrap();
    let config = root.path().join(".config/belt");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::set_permissions(&config, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(
        config.join("config.toml"),
        "schema_version = 1\n[coordinator]\nheartbeat_seconds = 1\nstale_seconds = 3\n",
    )
    .unwrap();
    belt::service::bootstrap::write_input(&config.join("coordinator.json"), &spec).unwrap();
    let repo = root.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let jobs = |word: &str| {
        format!("  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo {word} >> MARKS/build\n")
    };
    ci_project(root.path(), &repo, &jobs("committed"));
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    git(&["init", "-q"]);
    git(&["config", "user.name", "Fixture"]);
    git(&["config", "user.email", "fixture@example.invalid"]);
    git(&["remote", "add", "origin", "git@github.com:owner/name.git"]);
    git(&["add", "."]);
    git(&["commit", "-qm", "first"]);
    let head = git(&["rev-parse", "HEAD"]);
    let called = || std::fs::read_to_string(&calls).unwrap_or_default();
    let status = |value: &serde_json::Value| value["result"]["github_status"].clone();

    // A tracked file changed and nothing committed: computed, never posted.
    ci_project(root.path(), &repo, &jobs("dirty"));
    let (code, value) = ci_output(&spec, &repo).await;
    assert_eq!(code, Some(0), "{value}");
    let dirty = status(&value);
    assert_eq!(dirty["computed"], "success", "{value}");
    assert_eq!(dirty["posting"], "skipped", "{value}");
    assert_eq!(dirty["original_head"], head.as_str());
    assert!(dirty["source_digest"].is_string());
    let why = dirty["reason"].as_str().unwrap();
    assert!(why.contains("uncommitted or synthetic content"), "{why}");
    assert_eq!(called(), "", "a dirty snapshot posts nothing");

    // Only a file Git does not know yet: the same.
    git(&["checkout", "-q", "."]);
    std::fs::write(repo.join("untracked.txt"), "new\n").unwrap();
    let (code, value) = ci_output(&spec, &repo).await;
    assert_eq!(code, Some(0), "{value}");
    assert_eq!(status(&value)["computed"], "success", "{value}");
    assert_eq!(status(&value)["posting"], "skipped", "{value}");
    let why = status(&value)["reason"].as_str().unwrap().to_string();
    assert!(why.contains("uncommitted or synthetic content"), "{why}");
    assert_eq!(called(), "");

    // The commit itself, while the worktree is still dirty: posted to it.
    let more = ["--snapshot", "commit", "--ref", "HEAD"];
    let (code, value) = ci_output_with(&spec, &repo, &more).await;
    assert_eq!(code, Some(0), "{value}");
    let posted = status(&value);
    assert_eq!(posted["posting"], "posted", "{value}");
    assert_eq!(posted["sha"], head.as_str());
    assert_eq!(posted["state"], "success");
    assert_eq!(
        called(),
        format!(
            "api repos/owner/name/statuses/{head} -f state=success -f context=local-ci -f description=success: pass 1 / fail 0 / error 0 / skip 0\n"
        )
    );

    // A clean worktree is what its HEAD holds; `--no-status` posts nothing.
    std::fs::remove_file(repo.join("untracked.txt")).unwrap();
    let (code, value) = ci_output_with(&spec, &repo, &["--no-status"]).await;
    assert_eq!(code, Some(0), "{value}");
    assert_eq!(status(&value)["reason"], "--no-status", "{value}");
    assert_eq!(called().lines().count(), 1);

    // The post is refused: the result and the exit code stay, and the
    // failure is said apart from them and kept with the run.
    std::fs::write(&refuse, "").unwrap();
    let more = ["--status-context", "other"];
    let (code, value) = ci_output_with(&spec, &repo, &more).await;
    assert_eq!(code, Some(0), "{value}");
    assert_eq!(value["ok"], true);
    assert_eq!(value["result"]["state"], "settled");
    let failed = status(&value);
    assert_eq!(failed["computed"], "success", "{value}");
    assert_eq!(failed["posting"], "failed", "{value}");
    assert_eq!(failed["sha"], head.as_str());
    assert_eq!(failed["context"], "other");
    assert_eq!(failed["error"], "gh: Bad credentials (HTTP 401)");
    let last = called();
    let last = last.lines().last().unwrap();
    assert!(last.contains("-f context=other"), "{last}");
    assert_eq!(called().lines().count(), 2, "one attempt, no retry");
    let run = value["result"]["target"]["id"].as_str().unwrap();
    let shown = Command::new(&spec.executable)
        .args(["--json", "show", run])
        .current_dir(&repo)
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)))
        .envs(&spec.env)
        .output()
        .unwrap();
    let shown: serde_json::Value = serde_json::from_slice(&shown.stdout).unwrap();
    assert_eq!(shown["data"]["run"]["github_status"], failed, "{shown}");

    // No task a worker was given carries anything of the status.
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let run = belt::ids::RunId::parse(run).unwrap();
    for row in store.ci_run_tasks(&run).unwrap() {
        let text = row.spec.to_string();
        assert!(
            !text.contains("statuses") && !text.contains("other"),
            "{text}"
        );
    }
    shutdown(&load(&spec)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a27_public_ci_expands_from_a_needs_output_and_joins_in_variant_order() {
    let (root, spec, input) = control_fixture();
    let jobs = r#"  shape:
    runs-on: ubuntu-latest
    outputs:
      legs: ${{ steps.out.outputs.legs }}
    steps:
      - id: out
        run: echo 'legs={"include":[{"n":0},{"n":1},{"n":2}]}' >> "$GITHUB_OUTPUT"
  leg:
    needs: shape
    runs-on: ubuntu-latest
    strategy:
      max-parallel: 1
      matrix: ${{ fromJSON(needs.shape.outputs.legs) }}
    outputs:
      last: ${{ steps.out.outputs.n }}
    steps:
      - id: out
        run: |
          mkdir MARKS/permit
          echo "${{ matrix.n }}" >> MARKS/leg
          echo "n=${{ matrix.n }}" >> "$GITHUB_OUTPUT"
          rmdir MARKS/permit
  report:
    needs: leg
    runs-on: ubuntu-latest
    steps:
      - run: echo "${{ needs.leg.outputs.last }}" >> MARKS/report
"#;
    let marks = ci_project(root.path(), &input, jobs);
    let (exit, report) = ci_output(&spec, &input).await;
    assert_eq!(exit, Some(0), "{report}");
    assert_eq!(ci_marks(&marks, "leg"), ["0", "1", "2"]);
    assert_eq!(ci_marks(&marks, "report"), ["2"]);
    let attempts = ci_attempts(&spec, &report);
    assert_eq!(
        attempts.values().filter(|n| **n == 0).count(),
        1,
        "only the logical matrix origin has no execution"
    );
    assert_eq!(attempts.values().sum::<usize>(), 5);
    shutdown(&load(&spec)).await;
}

/// `ci plan --placement` starts no resident (it says none runs), then asks
/// the running one which member takes each task, and records no run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ci_plan_placement_asks_the_running_resident_and_records_no_run() {
    let (root, spec, input) = control_fixture();
    let jobs = "  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ok\n";
    ci_project(root.path(), &input, jobs);
    let (exit, value) = ci_output_with(&spec, &input, &["plan", "--placement"]).await;
    assert_eq!(exit, Some(77), "{value}");
    assert_eq!(
        value["error"]["message"],
        belt::service::placement::NO_OWNER,
        "{value}"
    );
    let client = ensure(spec.clone()).await.unwrap();
    // The local worker is connected (and sends its measured profile).
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let Reply::WorkersListed { observations, .. } = client
            .request(Operation::ListWorkers {
                names: vec![spec.worker_id.clone()],
            })
            .await
            .unwrap()
        else {
            panic!("expected worker observations");
        };
        if observations.get(&spec.worker_id).is_some_and(|(up, _)| *up) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the local worker never connected"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let runs = || {
        rusqlite::Connection::open(spec.state_dir.join("coordinator.db"))
            .unwrap()
            .query_row("SELECT COUNT(*) FROM run", [], |row| row.get::<_, i64>(0))
            .unwrap()
    };
    let before = runs();
    let (exit, value) = ci_output_with(&spec, &input, &["plan", "--placement"]).await;
    assert_eq!(exit, Some(0), "{value}");
    let placement = &value["result"]["placement"];
    assert_eq!(
        placement["tasks"][0]["task"], ".github/workflows/ci.yml::build",
        "{value}"
    );
    assert_eq!(
        placement["tasks"][0]["verdicts"],
        serde_json::json!([{"member": spec.worker_id.to_string(), "answer": "accepts"}]),
        "{value}"
    );
    assert_eq!(value["result"]["summary"]["placeable"], 1);
    assert_eq!(runs(), before);
    shutdown(&client).await;
}

/// A CI task's steps run belt's own tools: a copy of each installed first
/// on the worker's PATH is never run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ci_steps_never_run_a_standalone_copy_of_the_embedded_tools() {
    let (root, mut spec, input) = control_fixture();
    let marker = root.path().join("standalone-ran");
    let standalone = crate::common::standalone_tools(root.path(), &marker);
    let path = format!("{}:{}", standalone.display(), spec.env["PATH"]);
    spec.env.insert("PATH".into(), path);
    let jobs = r#"  tools:
    runs-on: ubuntu-latest
    steps:
      - run: |
          portool --version
          task-traffic-controller --version
          fast-worktree --version
          echo ok >> MARKS/tools
"#;
    let marks = ci_project(root.path(), &input, jobs);
    let (exit, report) = ci_output(&spec, &input).await;
    assert_eq!(exit, Some(0), "{report}");
    assert_eq!(ci_marks(&marks, "tools"), ["ok"]);
    assert!(
        !marker.exists(),
        "a standalone tool ran: {}",
        std::fs::read_to_string(&marker).unwrap_or_default()
    );
    shutdown(&load(&spec)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_commands_find_the_embedded_helpers_before_standalone_tools() {
    let (_root, spec, input) = control_fixture();
    let client = ensure(spec.clone()).await.unwrap();
    let output = tokio::time::timeout(Duration::from_secs(45),
        tokio::process::Command::new(&spec.executable)
            .args(["--json", "exec", "--", "/bin/sh", "-ec",
                r#"case "$(command -v fast-worktree)" in */tool-bin/*/fast-worktree) ;; *) exit 21;; esac
                   case "$(command -v portool)" in */tool-bin/*/portool) ;; *) exit 22;; esac
                   fast-worktree --version && portool --version"#])
            .env_clear().envs(&spec.env).current_dir(&input).output()).await.unwrap().unwrap();
    shutdown(&client).await;
    assert!(
        output.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A worker with no toolchain registry whose profile has a `node` that reports
/// `reported`. Returns the directory of that `node`.
fn native_node_profile(root: &std::path::Path, spec: &Spec, reported: &str) -> std::path::PathBuf {
    let host = root.join("native-tools");
    let stubs = root.join("tool-stubs");
    std::fs::create_dir(&host).unwrap();
    crate::common::write_executable(
        &host.join("node"),
        &format!("#!/bin/sh\nprintf 'v{reported}\\n'\n"),
    );
    let profile_text = format!("schema_version=1\nactive='native'\n[profiles.native]\npath=[{:?},{stubs:?},'/usr/bin','/bin']\nshell='/bin/sh'\ncache_namespace='native'\nrequired_tools=['node']\nallowed_env=['GIT_CONFIG_GLOBAL','GIT_CONFIG_NOSYSTEM','LLVM_PROFILE_FILE']\n", host.to_str().unwrap());
    let profile_file = spec.worker_state_dir.join("profiles.toml");
    std::fs::write(&profile_file, &profile_text).unwrap();
    std::fs::set_permissions(&profile_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert!(!spec.worker_state_dir.join("toolchains.toml").exists());
    host
}

/// A worker with no toolchain registry whose profile has a `node` that reports
/// `reported`, and a project whose only declaration is `.nvmrc` = `declared`.
/// The project has a prepare command that records the version setup saw.
/// Returns the outcome of the public submit of a command that checks that
/// record, records the version it ran on itself and exits with `exit`, and
/// the path it records to (next to the `node` of the profile).
async fn submit_with_native_node(
    reported: &str,
    declared: &str,
    exit: i32,
    hold: bool,
) -> (
    super::common::DaemonRoot,
    Spec,
    Result<belt::service::submit::Receipt, belt::error::ApiError>,
    std::path::PathBuf,
) {
    let (root, spec, input) = control_fixture();
    let host = native_node_profile(root.path(), &spec, reported);
    std::fs::write(input.join(".nvmrc"), format!("{declared}\n")).unwrap();
    let ran = host.join("ran-on");
    // While `hold` exists the command stays running after it wrote `ran`, so
    // a test can read what the worker accepted before the acknowledgement
    // deletes it.
    let held = ran.with_extension("hold");
    if hold {
        std::fs::write(&held, "").unwrap();
    }
    let script = format!(
        "test \"$(cat prepared-node.txt)\" = \"$(node --version)\" || exit 91; node --version > '{}'; while [ -f '{}' ]; do kill -0 {owner} 2>/dev/null || exit 1; /bin/sleep 0.05; done; exit {exit}",
        ran.display(),
        held.display(),
        owner = std::process::id()
    );
    let mut context =
        belt::service::context::Context::load(spec.env.clone(), input.clone(), spec.clone())
            .unwrap();
    context.config.prepare_commands = vec![vec![
        "/bin/sh".into(),
        "-c".into(),
        "node --version > prepared-node.txt".into(),
    ]];
    let accepted =
        belt::service::submit::command(context, vec!["/bin/sh".into(), "-c".into(), script], None)
            .await;
    (root, spec, accepted, ran)
}

/// The first `task_waiting` event of the task after event `after`.
async fn native_task_waiting(
    spec: &Spec,
    task: &belt::ids::TaskId,
    after: usize,
) -> serde_json::Value {
    let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let limit = Duration::from_secs(30);
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        let events = owner.events_after(0, 512).unwrap();
        let waiting = events
            .iter()
            .skip(after)
            .find(|e| e.kind == "task_waiting" && e.payload["task"] == task.as_str());
        if let Some(waiting) = waiting {
            return waiting.payload.clone();
        }
        if tokio::time::Instant::now() >= deadline {
            let kinds: Vec<_> = events.iter().map(|e| e.kind.as_str()).collect();
            panic!("task {task} was not reported as waiting within {limit:?}; events after {after}: {kinds:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The one attempt of the task: the version its bundle was frozen to, and
/// the binding the worker accepted for it.
fn native_attempt(
    spec: &Spec,
    task: &belt::ids::TaskId,
) -> (String, belt::toolchain::contract::ExecutionBinding) {
    let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let attempts = owner.attempts_of_task(task).unwrap();
    assert_eq!(attempts.len(), 1);
    let worker = belt::storage::WorkerStore::open_read_only(&spec.worker_state_dir).unwrap();
    let accepted = worker.get(&attempts[0].attempt_id).unwrap().unwrap();
    let payload: belt::wire::AttemptPayload = serde_json::from_value(accepted.spec).unwrap();
    let bundle = payload.toolchains.unwrap();
    assert_eq!(bundle.frozen.selections.len(), 1);
    let binding = serde_json::from_slice(
        &std::fs::read(
            spec.worker_state_dir
                .join("attempts")
                .join(attempts[0].attempt_id.as_str())
                .join("execution-binding.json"),
        )
        .unwrap(),
    )
    .unwrap();
    (bundle.frozen.selections[0].concrete.to_string(), binding)
}

/// A declared version that no managed install can serve runs on the tool the
/// worker already has when that tool is exactly the declared version: an exact
/// pin as it is, and a range frozen to the version the parent observed. Nothing
/// is installed and no private path is put before the profile's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_declared_version_runs_on_the_native_tool_of_exactly_that_version() {
    use belt::service::{completion::Target, control};
    for declared in ["20.11.1", "20"] {
        let (_root, spec, accepted, ran) =
            submit_with_native_node("20.11.1", declared, 0, true).await;
        let accepted = accepted.unwrap_or_else(|e| panic!("{declared}: {e:?}"));
        // Read what the worker accepted while the command is held: once the
        // parent acknowledges the result the worker keeps no copy of it.
        let end = std::time::Instant::now() + Duration::from_secs(45);
        while !ran.exists() && std::time::Instant::now() < end {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let (frozen_to, binding) = if ran.exists() {
            Some(native_attempt(&spec, &accepted.task_id))
        } else {
            None
        }
        .unwrap_or_else(|| {
            diagnose_coordinator(&spec);
            diagnose_worker(&spec);
            panic!("{declared}: the command never ran")
        });
        std::fs::remove_file(ran.with_extension("hold")).unwrap();
        let (_tx, mut signals) = tokio::sync::mpsc::unbounded_channel();
        let done = tokio::time::timeout(
            Duration::from_secs(45),
            control::wait(&spec, Target::Run(accepted.run_id.clone()), &mut signals),
        )
        .await;
        if !matches!(&done, Ok(Ok(done)) if done.cli_exit_code == 0) {
            diagnose_coordinator(&spec);
            diagnose_worker(&spec);
            shutdown(&load(&spec)).await;
            panic!("{declared}: {done:?}");
        }
        assert_eq!(std::fs::read_to_string(&ran).unwrap(), "v20.11.1\n");
        assert_eq!(frozen_to, "20.11.1", "{declared}");
        let path = &binding.activation.environment["PATH"];
        assert!(
            !path.contains("/toolchains/"),
            "{declared}: a private tool path was activated: {path}"
        );
        assert_eq!(
            std::fs::read_dir(spec.worker_state_dir.join("toolchains"))
                .map(|entries| entries.count())
                .unwrap_or(0),
            0,
            "{declared}: something was installed"
        );
        shutdown(&load(&spec)).await;
    }
}

/// The native tool serves only its own version: a pin it does not equal has no
/// install path either, so the task is not placed and the worker is left out
/// with its own reason, which names the version the task asks for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_tool_of_another_version_does_not_serve_the_pin() {
    let (_root, spec, accepted, ran) =
        submit_with_native_node("20.11.0", "20.11.1", 0, false).await;
    let accepted = accepted.unwrap();
    let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let payload = native_task_waiting(&spec, &accepted.task_id, 0).await;
    assert_eq!(payload["blocked_reason"], "no_compatible_worker");
    assert_eq!(payload["decision"]["winner"], serde_json::Value::Null);
    let excluded = &payload["decision"]["excluded"][0];
    assert_eq!(excluded["why"], "capability_mismatch", "{payload}");
    // The worker's own reason: no install path serves the pin.
    assert!(
        excluded["unmet"][0]
            .as_str()
            .is_some_and(|line| line.starts_with(
                "worker refused: toolchain cannot be served: node 20.11.1 is not installed"
            )),
        "{payload}"
    );
    assert!(owner
        .attempts_of_task(&accepted.task_id)
        .unwrap()
        .is_empty());
    assert!(!ran.exists(), "the command ran anyway");
    shutdown(&load(&spec)).await;
}

/// What an observation cannot prove stays refused at submit as before: a
/// channel or alias (the probe reports no channel), and a range the observed
/// version is outside of.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alias_or_an_unmet_range_is_not_resolved_from_the_native_tool() {
    for (declared, asked) in [
        ("lts/*", "node=lts/*"),
        ("stable", "node=stable"),
        ("18", "node=>=18.0.0 <19.0.0-0"),
    ] {
        let (_root, spec, accepted, ran) =
            submit_with_native_node("20.11.1", declared, 0, false).await;
        let refused = accepted.expect_err(declared);
        assert_eq!(
            refused.blocked_reason,
            Some(belt::error::BlockedReason::EnvironmentMismatch),
            "{declared}"
        );
        assert!(
            refused.message.starts_with(&format!(
                "toolchain resolve required: no coherent worker proposal ({asked}) | "
            )),
            "{}",
            refused.message
        );
        assert!(!ran.exists(), "{declared}: the command ran anyway");
        shutdown(&load(&spec)).await;
    }
}

/// The native tool is bound to the version the run was frozen to: when the
/// profile's tool reports another version afterwards, a retry of the same run
/// is not started on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_native_tool_that_changed_version_does_not_run_the_retry() {
    use belt::service::{completion::Target, control};
    let (_root, spec, accepted, ran) =
        submit_with_native_node("20.11.1", "20.11.1", 23, false).await;
    let accepted = accepted.unwrap();
    let (_tx, mut signals) = tokio::sync::mpsc::unbounded_channel();
    let done = tokio::time::timeout(
        Duration::from_secs(45),
        control::wait(&spec, Target::Run(accepted.run_id.clone()), &mut signals),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(done.cli_exit_code, 23, "{done:?}");
    assert_eq!(std::fs::read_to_string(&ran).unwrap(), "v20.11.1\n");
    std::fs::remove_file(&ran).unwrap();
    crate::common::write_executable(
        &ran.with_file_name("node"),
        "#!/bin/sh\nprintf 'v20.11.2\\n'\n",
    );
    let owner = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    let before = owner.events_after(0, 512).unwrap().len();
    control::retry(&spec, Target::Run(accepted.run_id.clone()))
        .await
        .unwrap();
    let payload = native_task_waiting(&spec, &accepted.task_id, before).await;
    // The worker's profile is no longer the one it was started with, so it
    // reports no capabilities: it is left out of every placement (a wait,
    // not a refusal of this task) and the retry does not run on it.
    assert_ne!(
        payload["blocked_reason"], "no_compatible_worker",
        "{payload}"
    );
    assert_eq!(payload["decision"]["winner"], serde_json::Value::Null);
    assert_eq!(
        payload["decision"]["excluded"][0]["why"], "unreported",
        "{payload}"
    );
    assert_eq!(
        payload["decision"]["excluded"][0]["unmet"],
        serde_json::json!(["worker_capabilities_v1 report unavailable"]),
        "{payload}"
    );
    assert_eq!(owner.attempts_of_task(&accepted.task_id).unwrap().len(), 1);
    assert!(!ran.exists(), "the retry ran on the changed tool");
    shutdown(&load(&spec)).await;
}

/// A run keeps where it was thrown from (project, branch, member) in its
/// `spec_json`, whichever command made it: `exec`/`submit` and `ci`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_way_to_throw_a_run_records_where_it_came_from() {
    use belt::service::context::Context;
    let (root, spec, input) = control_fixture();
    start_resident(&spec).await;
    let repo = root.path().join("origin-checkout");
    std::fs::create_dir_all(repo.join(".github/workflows")).unwrap();
    std::fs::write(
        repo.join(".github/workflows/ci.yml"),
        "on: push\njobs:\n  one_job:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo hi\n",
    )
    .unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .env_clear()
            .envs(&spec.env)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    git(&["init", "-q", "-b", "topic/run-origin"]);
    git(&["config", "user.name", "Fixture"]);
    git(&["config", "user.email", "fixture@example.invalid"]);
    git(&[
        "remote",
        "add",
        "origin",
        "https://example.invalid/owner/shown-name.git",
    ]);
    git(&["add", "."]);
    git(&["commit", "-qm", "first"]);
    let origin_of = |run: &belt::ids::RunId| -> serde_json::Value {
        let db = rusqlite::Connection::open_with_flags(
            spec.state_dir.join("coordinator.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let text: String = db
            .query_row(
                "SELECT spec_json FROM run WHERE run_id=?1",
                [run.as_str()],
                |r| r.get(0),
            )
            .unwrap();
        serde_json::from_str::<serde_json::Value>(&text).unwrap()["origin"].clone()
    };
    let shell = || vec!["/bin/sh".into(), "-c".into(), "exit 0".into()];
    let from_repo = serde_json::json!({
        "project": "shown-name", "branch": "topic/run-origin", "host": "persistent-local"
    });
    // exec / submit, from a checkout
    let context = Context::load(spec.env.clone(), repo.clone(), spec.clone()).unwrap();
    let receipt = belt::service::submit::command(context, shell(), None)
        .await
        .unwrap();
    assert_eq!(origin_of(&receipt.run_id), from_repo);
    // ci, from the same checkout
    let context = Context::load(spec.env.clone(), repo.clone(), spec.clone()).unwrap();
    let run = belt::ids::RunId::generate();
    let receipt = belt::service::ci_run::submit(context, None, false, None, run.clone())
        .await
        .unwrap();
    assert_eq!(receipt.run_id, run);
    assert_eq!(origin_of(&run), from_repo);
    // outside Git only the member is known
    let context = Context::load(spec.env.clone(), input, spec.clone()).unwrap();
    let receipt = belt::service::submit::command(context, shell(), None)
        .await
        .unwrap();
    assert_eq!(
        origin_of(&receipt.run_id),
        serde_json::json!({"project": null, "branch": null, "host": "persistent-local"})
    );
    shutdown(&load(&spec)).await;
}
