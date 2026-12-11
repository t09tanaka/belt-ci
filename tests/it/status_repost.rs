//! `belt ci status <run> [--post]` with the real binary, a resident and a
//! fake `gh` (a script that writes down how it was called; nothing here
//! reaches GitHub).
use belt::service::bootstrap::Spec;
use belt::service::resident::{Client, Operation, Reply};
use belt::storage::CoordinatorStore;
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;
use std::time::Duration;

struct Project {
    _root: super::common::DaemonRoot,
    spec: Spec,
    repo: std::path::PathBuf,
    calls: std::path::PathBuf,
    refuse: std::path::PathBuf,
    /// While this file exists, `gh` writes its pid next to it and hangs.
    hang: std::path::PathBuf,
    head: String,
}

fn tool_path(root: &std::path::Path, names: &[&str]) -> String {
    let bin = root.join("bin");
    std::fs::create_dir(&bin).unwrap();
    for name in names {
        let tool = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .map(|dir| dir.join(name))
            .find(|path| path.is_file())
            .unwrap_or_else(|| panic!("{name} must be installed for this fixture"));
        std::os::unix::fs::symlink(std::fs::canonicalize(tool).unwrap(), bin.join(name)).unwrap();
    }
    format!("{}:/bin", bin.display())
}

/// A committed repository with a GitHub origin, one job (`step` is its
/// command) and a fake `gh` that fails while the `refuse` file exists.
fn project(step: &str) -> Project {
    let root = crate::test_tmp::prefixed("belt-repost-").unwrap();
    std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let (state, worker) = (root.path().join("parent"), root.path().join("worker"));
    for dir in [&state, &worker] {
        std::fs::create_dir(dir).unwrap();
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let key = root.path().join("key");
    belt::secrets::key::init(&key).unwrap();
    let mut spec = Spec {
        state_dir: state,
        worker_state_dir: worker,
        worker_id: belt::ids::WorkerId::parse("persistent-local").unwrap(),
        cluster_key_path: key,
        executable: env!("CARGO_BIN_EXE_belt").into(),
        env: BTreeMap::from([
            ("HOME".into(), root.path().display().to_string()),
            ("PATH".into(), String::new()),
            ("TOKIO_WORKER_THREADS".into(), "2".into()),
            ("GIT_CONFIG_GLOBAL".into(), "/dev/null".into()),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
        ]),
        repo_root: None,
        expected_cluster: None,
        managed_service: None,
    };
    if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
        spec.env.insert(
            "LLVM_PROFILE_FILE".into(),
            profile
                .into_string()
                .expect("coverage profile path is UTF-8"),
        );
    }
    let root = super::common::DaemonRoot::new(root, &spec.state_dir);
    spec.env
        .insert("PATH".into(), tool_path(root.path(), &["git"]));
    let (calls, refuse) = (root.path().join("gh-calls"), root.path().join("gh-refuse"));
    let hang = root.path().join("gh-hang");
    let gh = root.path().join("bin/gh");
    std::fs::write(
        &gh,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> {calls:?}\nif [ -e {refuse:?} ]; then echo 'gh: Bad credentials (HTTP 401)' >&2; exit 1; fi\nif [ -e {hang:?} ]; then echo $$ > {hang_pid:?}; exec /bin/sleep 120; fi\n",
            hang_pid = hang.with_extension("pid"),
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
    super::bootstrap::ci_project(
        root.path(),
        &repo,
        &format!("  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: {step}\n"),
    );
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
    Project {
        _root: root,
        spec,
        repo,
        calls,
        refuse,
        hang,
        head,
    }
}

impl Project {
    fn belt(&self, args: &[&str]) -> std::process::Command {
        let mut command = Command::new(&self.spec.executable);
        command
            .args(args)
            .current_dir(&self.repo)
            .env_clear()
            .envs(
                std::env::var_os("LLVM_PROFILE_FILE").map(|profile| ("LLVM_PROFILE_FILE", profile)),
            )
            .envs(&self.spec.env);
        command
    }

    /// `belt --json <args>`: the exit code and the one JSON value on stdout.
    fn json(&self, args: &[&str]) -> (Option<i32>, serde_json::Value) {
        let mut all = vec!["--json"];
        all.extend_from_slice(args);
        let output = self.belt(&all).output().unwrap();
        let value = serde_json::from_slice(&output.stdout).unwrap_or_else(|e| {
            panic!(
                "{e}: {} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            )
        });
        (output.status.code(), value)
    }

    fn calls(&self) -> Vec<String> {
        let text = std::fs::read_to_string(&self.calls).unwrap_or_default();
        text.lines().map(str::to_string).collect()
    }

    /// `ci --snapshot commit --ref HEAD` with `more`: the run and the result.
    fn ci(&self, more: &[&str]) -> (String, serde_json::Value) {
        let mut args = vec!["ci", "--snapshot", "commit", "--ref", "HEAD"];
        args.extend_from_slice(more);
        let (code, value) = self.json(&args);
        assert_eq!(code, Some(0), "{value}");
        let run = value["result"]["target"]["id"]
            .as_str()
            .unwrap()
            .to_string();
        (run, value["result"]["github_status"].clone())
    }
}

/// Every file under `dir` with its size and a hash of its content.
fn tree(dir: &std::path::Path) -> BTreeMap<String, (u64, u64)> {
    use std::hash::{Hash, Hasher};
    let mut out = BTreeMap::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(next) = todo.pop() {
        for entry in std::fs::read_dir(&next).unwrap().flatten() {
            let path = entry.path();
            let name = path.strip_prefix(dir).unwrap().display().to_string();
            // A reader of the database maps its shared memory: not a write.
            if name.ends_with("-shm") {
                continue;
            }
            let meta = std::fs::symlink_metadata(&path).unwrap();
            if meta.is_dir() {
                out.insert(name, (0, 0));
                todo.push(path);
            } else if meta.is_file() {
                let mut hasher = std::collections::hash_map::DefaultHasher::new();
                std::fs::read(&path).unwrap().hash(&mut hasher);
                out.insert(name, (meta.len(), hasher.finish()));
            }
        }
    }
    out
}

async fn shutdown(spec: &Spec) {
    let store = CoordinatorStore::open_read_only(&spec.state_dir).unwrap();
    // Already stopped is as good.
    let Ok(client) = Client::load(&spec.state_dir, store.cluster_id().clone()) else {
        return;
    };
    assert!(matches!(
        client.request(Operation::Shutdown).await.unwrap(),
        Reply::Stopping
    ));
    crate::common::wait_owner_released(&spec.state_dir).await;
}

/// A post that failed, and one skipped by `--no-status`, are posted again
/// with the same payload the automatic post sent; every attempt is kept with
/// the run and shown by `show` and `logs`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_status_that_failed_or_was_skipped_is_posted_again_as_it_was_first_sent() {
    let p = project("true");
    std::fs::write(&p.refuse, "").unwrap();
    let (run, first) = p.ci(&[]);
    assert_eq!(first["posting"], "failed", "{first}");
    let sent = p.calls();
    assert_eq!(sent.len(), 1);
    let line = &sent[0];
    assert!(
        line.contains("-f description=success: pass 1 / fail 0 / error 0 / skip 0"),
        "{line}"
    );

    // Showing reads only: with no resident, and nothing is posted.
    shutdown(&p.spec).await;
    let before = tree(&p.spec.state_dir);
    let (code, shown) = p.json(&["ci", "status", &run]);
    assert_eq!(code, Some(0), "{shown}");
    let after = tree(&p.spec.state_dir);
    let changed: Vec<_> = after
        .iter()
        .filter(|(name, entry)| before.get(*name) != Some(*entry))
        .map(|(name, _)| name)
        .collect();
    assert!(
        changed.is_empty() && after.len() == before.len(),
        "showing writes nothing: {changed:?}"
    );
    let result = &shown["result"];
    assert_eq!(result["post"], false);
    assert_eq!(result["previous"], first);
    assert_eq!(result["computed"], "success");
    assert_eq!(result["send"]["sha"], p.head.as_str());
    assert_eq!(result["send"]["repository"], "owner/name");
    assert_eq!(result["send"]["context"], "local-ci");
    assert!(result.get("github_status").is_none());
    assert_eq!(p.calls(), sent, "showing posts nothing");
    let text = p.belt(&["ci", "status", &run]).output().unwrap();
    let text = String::from_utf8_lossy(&text.stdout).into_owned();
    assert!(
        text.contains("previous: status: local-ci=success could not be posted"),
        "{text}"
    );
    assert!(text.contains("would post: local-ci=success to"), "{text}");

    // Still refused by GitHub: the attempt fails the command and is recorded.
    let (code, again) = p.json(&["ci", "status", &run, "--post"]);
    assert_eq!(code, Some(1), "{again}");
    assert_eq!(again["ok"], false);
    let status = &again["result"]["github_status"];
    assert_eq!(status["posting"], "failed", "{again}");
    assert_eq!(status["error"], "gh: Bad credentials (HTTP 401)");
    assert_eq!(p.calls().len(), 2);

    // Accepted now: byte-identical to the automatic post, and kept.
    std::fs::remove_file(&p.refuse).unwrap();
    let (code, posted) = p.json(&["ci", "status", &run, "--post"]);
    assert_eq!(code, Some(0), "{posted}");
    let status = &posted["result"]["github_status"];
    assert_eq!(status["posting"], "posted", "{posted}");
    assert_eq!(status["sha"], p.head.as_str());
    assert_eq!(status["source_digest"], first["source_digest"]);
    assert_eq!(status["original_head"], first["original_head"]);
    let sent_now = p.calls();
    assert_eq!(sent_now.len(), 3);
    assert_eq!(&sent_now[1], line);
    assert_eq!(&sent_now[2], line);
    let (_, run_view) = p.json(&["show", &run]);
    assert_eq!(
        run_view["data"]["run"]["github_status"], *status,
        "{run_view}"
    );
    let logs = p.belt(&["--json", "logs", &run]).output().unwrap();
    let logs = String::from_utf8_lossy(&logs.stdout).into_owned();
    let record = logs
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .find(|v| v["data"]["kind"] == "github_status")
        .unwrap_or_else(|| panic!("no github_status record: {logs}"));
    assert_eq!(record["data"]["github_status"]["posting"], "posted");

    // A skipped one (`--no-status`) is posted too, under the context asked.
    // `--no-cache`: a new run, not the one that passed being reported again.
    let (run, skipped) = p.ci(&["--no-status", "--no-cache"]);
    assert_eq!(skipped["reason"], "--no-status");
    assert_eq!(p.calls().len(), 3);
    let (code, posted) = p.json(&["ci", "status", &run, "--post", "--status-context", "mine"]);
    assert_eq!(code, Some(0), "{posted}");
    assert_eq!(posted["result"]["previous"], skipped);
    assert_eq!(posted["result"]["github_status"]["context"], "mine");
    let calls = p.calls();
    assert_eq!(calls.len(), 4);
    assert_eq!(calls[3], line.replace("context=local-ci", "context=mine"));
    let calls_before = p.calls().len();
    // Without a context asked for, the one last posted under is kept.
    let (_, kept) = p.json(&["ci", "status", &run]);
    assert_eq!(kept["result"]["send"]["context"], "mine");

    // Skipped for a reason of this call (run from another checkout): shown,
    // not kept, so the last real attempt and its context stay.
    let other = p.repo.parent().unwrap().join("other");
    std::fs::create_dir(&other).unwrap();
    let git_in_other = |args: &[&str]| {
        let status = Command::new("git")
            .args(args)
            .current_dir(&other)
            .env_clear()
            .envs(&p.spec.env)
            .status()
            .unwrap();
        assert!(status.success());
    };
    git_in_other(&["init", "-q"]);
    git_in_other(&["remote", "add", "origin", "git@github.com:someone/else.git"]);
    let mut command = p.belt(&["--json", "ci", "status", &run, "--post"]);
    command.current_dir(&other);
    let output = command.output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        value["result"]["github_status"]["posting"], "skipped",
        "{value}"
    );
    assert_eq!(value["result"]["recorded"], false);
    assert_eq!(p.calls().len(), calls_before);
    let (_, view) = p.json(&["show", &run]);
    assert_eq!(
        view["data"]["run"]["github_status"]["posting"], "posted",
        "{view}"
    );
    assert_eq!(view["data"]["run"]["github_status"]["context"], "mine");
    let (_, kept) = p.json(&["ci", "status", &run]);
    assert_eq!(kept["result"]["send"]["context"], "mine");
    assert_eq!(kept["result"]["previous"]["posting"], "posted");

    // No source store on this host: nothing is created to look.
    shutdown(&p.spec).await;
    std::fs::remove_dir_all(p.spec.state_dir.join("sources")).unwrap();
    let (code, value) = p.json(&["ci", "status", &run]);
    assert_eq!(code, Some(0), "{value}");
    assert_eq!(
        value["result"]["reason"],
        "the input of the run cannot be read: this host holds no captured input"
    );
    assert!(!p.spec.state_dir.join("sources").exists());

    // What the run collected is gone: nothing is guessed from what is left
    // (that would post `error` over the success GitHub holds).
    let calls = p.calls().len();
    std::fs::remove_dir_all(p.spec.state_dir.join("results")).unwrap();
    for post in [
        &["ci", "status", &run][..],
        &["ci", "status", &run, "--post"][..],
    ] {
        let (code, gone) = p.json(post);
        assert_eq!(code, Some(2), "{gone}");
        let message = gone["error"]["message"].as_str().unwrap();
        assert!(message.contains("cannot be decided"), "{message}");
        assert!(message.contains("cannot be read"), "{message}");
    }
    assert_eq!(p.calls().len(), calls);

    shutdown(&p.spec).await;
}

/// A run that is still running or was cancelled has no state to post; a run
/// that is not a run of `ci` has none either. Nothing is posted or recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_that_is_running_cancelled_or_not_a_ci_run_is_refused_and_posts_nothing() {
    let p = project("sleep 120");
    let mut child = p
        .belt(&["--json", "ci", "--snapshot", "commit", "--ref", "HEAD"])
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    let run = loop {
        let (_, listed) = p.json(&["ls"]);
        if let Some(id) = listed
            .to_string()
            .split('"')
            .find(|s| s.starts_with("run_") && s.len() > 20)
        {
            break id.to_string();
        }
        assert!(std::time::Instant::now() < deadline, "no run: {listed}");
        std::thread::sleep(Duration::from_millis(200));
    };
    let refused = |args: &[&str], needle: &str| {
        let (code, value) = p.json(args);
        assert_eq!(code, Some(2), "{value}");
        assert_eq!(value["ok"], false);
        let message = value["error"]["message"].as_str().unwrap();
        assert!(
            message.contains(needle),
            "{message} (run {run:?}, {args:?})"
        );
    };
    refused(&["ci", "status", &run, "--post"], "has not finished yet");
    refused(&["ci", "status", &run], "has not finished yet");
    let (code, value) = p.json(&["cancel", &run]);
    assert_eq!(code, Some(0), "{value}");
    // The cancel says it reached the task of the run that had not ended.
    let active = value["result"]["active_tasks"].as_u64().unwrap();
    assert!(active >= 1, "{value}");
    child.wait().unwrap();
    // Cancelling the run again reaches nothing, and says so.
    let (code, value) = p.json(&["cancel", &run]);
    assert_eq!(code, Some(0), "{value}");
    assert_eq!(value["result"]["state"], "cancel_requested");
    assert_eq!(value["result"]["active_tasks"], 0, "{value}");
    let again = p.belt(&["cancel", &run]).output().unwrap();
    let text = String::from_utf8_lossy(&again.stdout);
    assert!(text.contains("no active tasks in this run"), "{text}");
    refused(&["ci", "status", &run, "--post"], "was cancelled");
    let unknown = belt::ids::RunId::generate().to_string();
    let (code, value) = p.json(&["ci", "status", &unknown, "--post"]);
    assert_eq!(
        code,
        Some(belt::error::ErrorCode::NotFound.exit_code()),
        "{value}"
    );
    assert!(p.calls().is_empty(), "nothing was posted");
    let (_, view) = p.json(&["show", &run]);
    // Only the record the automatic post made when the run was cancelled.
    let kept = &view["data"]["run"]["github_status"];
    assert_eq!(kept["reason"], "the run is cancelled", "{view}");
    shutdown(&p.spec).await;
}

/// Spec 25.3 (b). A run that carries the mark of a pruned run (written here
/// directly: nothing writes it yet) is not found by any command, with all
/// its rows and with a part of them deleted; it is not listed, nothing is
/// written to it, and no status of it is posted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_that_is_being_pruned_is_not_found_by_any_command_and_posts_nothing() {
    let p = project("true");
    let (run, _) = p.ci(&[]);
    let out = p.repo.parent().unwrap().join("exported");
    let out = out.to_str().unwrap();
    // Without the mark every command finds the run.
    for args in [
        &["show", &run][..],
        &["logs", &run],
        &["outputs", &run, "--dir", out],
        &["ci", "status", &run],
        &["ci", "status", &run, "--post"],
    ] {
        let mut all = vec!["--json"];
        all.extend_from_slice(args);
        let output = p.belt(&all).output().unwrap();
        assert_eq!(output.status.code(), Some(0), "{args:?} {output:?}");
    }
    let (_, listed) = p.json(&["ls"]);
    assert!(listed.to_string().contains(&run), "{listed}");
    let posted = p.calls().len();
    let files = tree(&p.spec.state_dir.join("results"));

    let db = rusqlite::Connection::open(p.spec.state_dir.join("coordinator.db")).unwrap();
    db.busy_timeout(Duration::from_secs(10)).unwrap();
    let marked = db
        .execute("UPDATE run SET pruning_at_ms=1 WHERE run_id=?1", [&run])
        .unwrap();
    assert_eq!(marked, 1);
    let not_found = belt::error::ErrorCode::NotFound.exit_code();
    for half in [false, true] {
        if half {
            // The rows that name the task stay: a run of which a part is gone.
            db.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
            let gone = db
                .execute(
                    "DELETE FROM task WHERE task_id=(SELECT task_id FROM task WHERE run_id=?1 ORDER BY rowid DESC LIMIT 1)",
                    [&run],
                )
                .unwrap();
            assert_eq!(gone, 1);
        }
        for args in [
            &["show", &run][..],
            &["logs", &run],
            &["outputs", &run, "--dir", out],
            &["ci", "status", &run],
            &["ci", "status", &run, "--post"],
            &["cancel", &run],
            &["retry", &run],
        ] {
            let mut all = vec!["--json"];
            all.extend_from_slice(args);
            let output = p.belt(&all).output().unwrap();
            let text = String::from_utf8_lossy(&output.stdout);
            assert_eq!(
                output.status.code(),
                Some(not_found),
                "{args:?} (half deleted: {half}) {output:?}"
            );
            assert!(text.contains("NOT_FOUND"), "{args:?} {text}");
        }
        let (code, listed) = p.json(&["ls"]);
        assert_eq!(code, Some(0), "{listed}");
        assert!(!listed.to_string().contains(&run), "{listed}");
        assert_eq!(p.calls().len(), posted, "nothing was posted");
    }
    assert_eq!(
        tree(&p.spec.state_dir.join("results")),
        files,
        "no command touched the results"
    );
    let revision: i64 = db
        .query_row(
            "SELECT control_revision FROM run WHERE run_id=?1",
            [&run],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(revision, 0, "neither the cancel nor the retry was accepted");
    drop(db);
    shutdown(&p.spec).await;
}

/// Once the run has ended, `ci` no longer cancels anything: a SIGTERM while
/// the GitHub status is being posted ends it at once, as SIGTERM ends a
/// process without a handler, instead of waiting for a `gh` that hangs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sigterm_while_the_status_is_posted_ends_ci_at_once() {
    use std::os::unix::process::ExitStatusExt;
    let p = project("true");
    std::fs::write(&p.hang, "").unwrap();
    let mut child = p
        .belt(&["--json", "ci", "--snapshot", "commit", "--ref", "HEAD"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let pid = child.id();
    assert!(pid > 1);
    let identity = belt::platform::process_start_identity(pid);
    assert!(identity.identity().is_some());
    // `gh` says it hangs by writing its pid: the run has ended by then.
    let pid_file = p.hang.with_extension("pid");
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    let gh = loop {
        let text = std::fs::read_to_string(&pid_file).unwrap_or_default();
        if let Ok(gh) = text.trim().parse::<u32>() {
            break gh;
        }
        assert!(child.try_wait().unwrap().is_none(), "ci ended before gh");
        assert!(std::time::Instant::now() < deadline, "gh was not run");
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(gh > 1);
    let gh_identity = belt::platform::process_start_identity(gh);
    assert_eq!(belt::platform::process_start_identity(pid), identity);
    assert!(belt::platform::signal_pid(pid, libc::SIGTERM));
    let status = child.wait().unwrap();
    // The hung `gh` is in a group of its own; end it here.
    if gh_identity.identity().is_some() && belt::platform::process_start_identity(gh) == gh_identity
    {
        belt::platform::signal_pid(gh, libc::SIGKILL);
    }
    // Ended by the signal, not by `gh` timing out and the status failing.
    assert_eq!(status.signal(), Some(libc::SIGTERM), "{status:?}");
    shutdown(&p.spec).await;
}

impl Project {
    /// `ci --snapshot commit --ref HEAD` with `more`, whatever it ends with:
    /// the exit code, the result and stderr.
    fn ci_any(&self, more: &[&str]) -> (Option<i32>, serde_json::Value, String) {
        let mut args = vec!["--json", "ci", "--snapshot", "commit", "--ref", "HEAD"];
        args.extend_from_slice(more);
        let output = self.belt(&args).output().unwrap();
        let value: serde_json::Value = serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|e| panic!("{e}: {}", String::from_utf8_lossy(&output.stderr)));
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        (output.status.code(), value["result"].clone(), stderr)
    }

    /// How many runs the parent has.
    fn runs(&self) -> i64 {
        let db = rusqlite::Connection::open(self.spec.state_dir.join("coordinator.db")).unwrap();
        db.busy_timeout(Duration::from_secs(10)).unwrap();
        db.query_row("SELECT count(*) FROM run", [], |r| r.get(0))
            .unwrap()
    }
}

/// The id of the run in a result of `ci`.
fn run_of(result: &serde_json::Value) -> String {
    result["target"]["id"].as_str().unwrap().to_string()
}

/// Spec 第8章「計算結果のreuse」. A `ci` of the source and plan of a run that
/// passed reports that run, names it on stderr and runs nothing; its status
/// is posted as asked. `--no-cache`, a `[ci] no_cache` entry, another plan,
/// another commit, and a run that is being pruned run again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_that_passed_is_reported_again_for_the_same_source_and_plan() {
    let p = project("true");
    let (first, status) = p.ci(&[]);
    assert_eq!(status["posting"], "posted", "{status}");
    assert_eq!((p.runs(), p.calls().len()), (1, 1));

    let (code, again, stderr) = p.ci_any(&[]);
    assert_eq!(code, Some(0), "{again} {stderr}");
    assert_eq!(run_of(&again), first);
    assert_eq!(again["reused"], true);
    assert_eq!(again["state"], "settled");
    assert_eq!(again["jobs"][0]["status"], "success", "{again}");
    assert!(
        stderr.contains(&format!("belt ci: reusing run {first}")),
        "{stderr}"
    );
    assert_eq!(p.runs(), 1, "nothing ran");
    // The status of the run is posted again, byte-identical, and kept.
    assert_eq!(again["github_status"]["posting"], "posted", "{again}");
    let calls = p.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0], calls[1]);
    // `--no-status`: shown as skipped and not kept over the posted one.
    let (code, quiet, _) = p.ci_any(&["--no-status"]);
    assert_eq!((code, run_of(&quiet)), (Some(0), first.clone()));
    assert_eq!(quiet["github_status"]["reason"], "--no-status", "{quiet}");
    assert_eq!(p.calls().len(), 2);
    let (_, shown) = p.json(&["show", &first]);
    assert_eq!(shown["data"]["run"]["github_status"]["posting"], "posted");
    // The text output says the same on stderr.
    let text = p
        .belt(&["ci", "--snapshot", "commit", "--ref", "HEAD", "--no-status"])
        .output()
        .unwrap();
    assert_eq!(text.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&text.stdout).contains(&format!("{first} settled")));
    assert!(String::from_utf8_lossy(&text.stderr).contains(&format!("reusing run {first}")));
    assert_eq!(p.runs(), 1);

    // `--no-cache` runs again; the later run that passed is reused next.
    let (code, fresh, stderr) = p.ci_any(&["--no-cache", "--no-status"]);
    assert_eq!(code, Some(0), "{fresh}");
    let second = run_of(&fresh);
    assert_ne!(second, first);
    assert!(fresh.get("reused").is_none(), "{fresh}");
    assert!(!stderr.contains("reusing"), "{stderr}");
    assert_eq!(p.runs(), 2);
    let (_, newest, _) = p.ci_any(&["--no-status"]);
    assert_eq!(run_of(&newest), second);

    // `[ci] no_cache` that names the workflow, or a job of it, runs again.
    for entry in ["ci.yml", "ci.yml:build"] {
        let file = p.repo.join(".belt.toml");
        std::fs::write(
            &file,
            format!("schema_version = 1\n[ci]\nno_cache = [\"{entry}\"]\n"),
        )
        .unwrap();
        let before = p.runs();
        let (code, listed, _) = p.ci_any(&["--no-status"]);
        assert_eq!(code, Some(0), "{listed}");
        assert!(listed.get("reused").is_none(), "{entry}: {listed}");
        assert_eq!(p.runs(), before + 1, "{entry}");
        std::fs::remove_file(&file).unwrap();
    }
    // An entry for another job leaves the reuse alone.
    std::fs::write(
        p.repo.join(".belt.toml"),
        "schema_version = 1\n[ci]\nno_cache = [\"ci.yml:other\", \"other.yml\"]\n",
    )
    .unwrap();
    let (_, kept, _) = p.ci_any(&["--no-status"]);
    assert_eq!(kept["reused"], true, "{kept}");
    std::fs::remove_file(p.repo.join(".belt.toml")).unwrap();

    // Another plan (every workflow, whatever changed) is not the same run,
    // but its one job is the same job with the same inputs: it is reported
    // from the newest run that passed it, by unit.
    let before = p.runs();
    let (_, newest, _) = p.ci_any(&["--no-status"]);
    let (code, all, stderr) = p.ci_any(&["--no-status", "--all"]);
    assert_eq!(code, Some(0), "{all}");
    assert_eq!(all["reused"], true, "{all}");
    assert_eq!(all["jobs"][0]["reused_from"], run_of(&newest), "{all}");
    assert!(
        stderr.contains("belt ci: reusing .github/workflows/ci.yml::build from run"),
        "{stderr}"
    );
    assert_eq!(p.runs(), before);

    // A run that is being pruned is not reused (the mark is written here
    // directly, on every run that passed).
    let (_, latest, _) = p.ci_any(&["--no-status"]);
    assert_eq!(latest["reused"], true, "{latest}");
    let db = rusqlite::Connection::open(p.spec.state_dir.join("coordinator.db")).unwrap();
    db.busy_timeout(Duration::from_secs(10)).unwrap();
    db.execute("UPDATE run SET pruning_at_ms=1", []).unwrap();
    let before = p.runs();
    let (code, unpruned, _) = p.ci_any(&["--no-status"]);
    assert_eq!(code, Some(0), "{unpruned}");
    assert!(unpruned.get("reused").is_none(), "{unpruned}");
    assert_eq!(p.runs(), before + 1);

    // Another commit runs again.
    std::fs::write(p.repo.join("more.txt"), "more\n").unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&p.repo)
            .env_clear()
            .envs(&p.spec.env)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    };
    git(&["add", "more.txt"]);
    git(&["commit", "-qm", "more"]);
    let before = p.runs();
    let (_, changed, _) = p.ci_any(&["--no-status"]);
    assert!(changed.get("reused").is_none(), "{changed}");
    assert_eq!(p.runs(), before + 1);
    shutdown(&p.spec).await;
}

/// The default capture takes the working tree: the same tree is reused, and
/// a file changed and not committed runs again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_changed_in_the_working_tree_runs_again() {
    let p = project("true");
    let ci = || {
        let output = p.belt(&["--json", "ci", "--no-status"]).output().unwrap();
        assert_eq!(output.status.code(), Some(0), "{output:?}");
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        value["result"].clone()
    };
    std::fs::write(p.repo.join("notes.txt"), "one\n").unwrap();
    let first = ci();
    let again = ci();
    assert_eq!(run_of(&again), run_of(&first));
    assert_eq!(again["reused"], true, "{again}");
    std::fs::write(p.repo.join("notes.txt"), "two\n").unwrap();
    let changed = ci();
    assert_ne!(run_of(&changed), run_of(&first));
    assert!(changed.get("reused").is_none(), "{changed}");
    assert_eq!(p.runs(), 2);
    shutdown(&p.spec).await;
}

/// A run that failed is never reported again: each `ci` runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_that_failed_is_not_reused() {
    let p = project("false");
    let (code, first, _) = p.ci_any(&["--no-status"]);
    assert_ne!(code, Some(0), "{first}");
    let (code, second, stderr) = p.ci_any(&["--no-status"]);
    assert_ne!(code, Some(0), "{second}");
    assert_ne!(run_of(&first), run_of(&second));
    assert!(second.get("reused").is_none(), "{second}");
    assert!(!stderr.contains("reusing"), "{stderr}");
    assert_eq!(p.runs(), 2);
    shutdown(&p.spec).await;
}

/// A run of the same inputs that failed after one passed stops the reuse:
/// the newest result is a failure, so the older pass is not reported, and
/// the next `ci` runs. Once a newer run passes, it is reused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_newer_failure_of_the_same_inputs_is_not_hidden_by_an_older_pass() {
    // The step fails while a file outside the source exists.
    let flag = crate::test_tmp::prefixed("belt-reuse-flag-").unwrap();
    let fail = flag.path().join("fail");
    let p = project(&format!("test ! -e {}", fail.display()));
    let (code, passed, _) = p.ci_any(&["--no-status"]);
    assert_eq!(code, Some(0), "{passed}");
    std::fs::write(&fail, "").unwrap();
    let (code, failed, _) = p.ci_any(&["--no-status", "--no-cache"]);
    assert_ne!(code, Some(0), "{failed}");
    let (code, next, stderr) = p.ci_any(&["--no-status"]);
    assert_ne!(code, Some(0), "the newest result is a failure: {next}");
    assert!(next.get("reused").is_none(), "{next}");
    assert!(!stderr.contains("reusing"), "{stderr}");
    assert_ne!(run_of(&next), run_of(&passed));
    assert_eq!(p.runs(), 3);
    // The failures can no longer be read (their results are gone): they may
    // still be failures, so the older pass is not taken over them either.
    let db = rusqlite::Connection::open(p.spec.state_dir.join("coordinator.db")).unwrap();
    db.busy_timeout(Duration::from_secs(10)).unwrap();
    for run in [run_of(&failed), run_of(&next)] {
        let mut query = db
            .prepare("SELECT a.attempt_id FROM attempt a JOIN task t ON t.task_id=a.task_id WHERE t.run_id=?1")
            .unwrap();
        let attempts: Vec<String> = query
            .query_map([&run], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(!attempts.is_empty());
        for attempt in attempts {
            std::fs::remove_dir_all(p.spec.state_dir.join("results").join(attempt)).unwrap();
        }
    }
    std::fs::remove_file(&fail).unwrap();
    let (code, _) = p.json(&["ci", "status", &run_of(&next)]);
    assert_ne!(code, Some(0), "the failure cannot be read");
    let (code, unread, stderr) = p.ci_any(&["--no-status"]);
    assert_eq!(code, Some(0), "{unread}");
    assert!(unread.get("reused").is_none(), "{unread} {stderr}");
    assert_eq!(p.runs(), 4);
    // The run that passed now is the newest, and is reused.
    let (_, again, _) = p.ci_any(&["--no-status"]);
    assert_eq!(run_of(&again), run_of(&unread));
    assert_eq!(again["reused"], true, "{again}");
    assert_eq!(p.runs(), 4);
    shutdown(&p.spec).await;
}

impl Project {
    /// Write `files` (relative to the repository) and commit them.
    fn commit(&self, files: &[(&str, &str)]) {
        for (path, content) in files {
            let path = self.repo.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        }
        for args in [&["add", "-A"][..], &["commit", "-qm", "change"][..]] {
            let output = Command::new("git")
                .args(args)
                .current_dir(&self.repo)
                .env_clear()
                .envs(&self.spec.env)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
        }
    }

    /// How many tasks `run` has.
    fn tasks_of(&self, run: &str) -> i64 {
        let db = rusqlite::Connection::open(self.spec.state_dir.join("coordinator.db")).unwrap();
        db.busy_timeout(Duration::from_secs(10)).unwrap();
        db.query_row("SELECT count(*) FROM task WHERE run_id=?1", [run], |r| {
            r.get(0)
        })
        .unwrap()
    }
}

/// The run each job of a result was reused from (`None`: it ran), by its
/// task of the plan.
fn reused_from(result: &serde_json::Value) -> BTreeMap<String, Option<String>> {
    result["jobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|line| {
            assert!(
                matches!(line["status"].as_str(), Some("success")),
                "{result}"
            );
            (
                line["plan_task"].as_str().unwrap().to_string(),
                line["reused_from"].as_str().map(str::to_string),
            )
        })
        .collect()
}

const FRONT: &str = ".github/workflows/front.yml::web";
const FRONT_E2E: &str = ".github/workflows/front.yml::e2e";
const BACK: &str = ".github/workflows/back.yml::api";
const BUILD: &str = ".github/workflows/ci.yml::build";

/// A project with two more workflows, each reading only its own directory
/// (`on.push.paths`): `front.yml` with `web` and `e2e` that needs it, and
/// `back.yml` with `api`, whose command is `back`.
fn scoped_project(back: &str) -> Project {
    let p = project("true");
    let scoped = |dir: &str, jobs: &str| {
        format!("on:\n  push:\n    paths:\n      - '{dir}/**'\njobs:\n{jobs}")
    };
    p.commit(&[
        (
            ".github/workflows/front.yml",
            &scoped(
                "front",
                "  web:\n    runs-on: ubuntu-latest\n    steps:\n      - run: test -f front/a.txt\n  e2e:\n    needs: web\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n",
            ),
        ),
        (
            ".github/workflows/back.yml",
            &scoped(
                "back",
                &format!("  api:\n    runs-on: ubuntu-latest\n    steps:\n      - run: {back}\n"),
            ),
        ),
        ("front/a.txt", "one\n"),
        ("back/b.txt", "one\n"),
    ]);
    p
}

/// Spec 第8章「計算結果のreuse」, by unit. A change to the files of one
/// workflow runs that workflow (a job and the job that needs it together)
/// and the workflow that reads the whole source; the other workflow is
/// reported from the run that passed it, and the GitHub status covers every
/// job. The same source again is reported whole from those runs, and
/// `--no-cache` runs everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_whose_inputs_did_not_change_is_reported_from_the_run_that_passed_it() {
    let p = scoped_project("true");
    let (code, first, _) = p.ci_any(&["--all"]);
    assert_eq!(code, Some(0), "{first}");
    let first_run = run_of(&first);
    assert!(reused_from(&first).values().all(Option::is_none), "{first}");
    assert_eq!(p.tasks_of(&first_run), 4);

    // Only the front changes.
    p.commit(&[("front/a.txt", "two\n")]);
    let (code, second, stderr) = p.ci_any(&["--all"]);
    assert_eq!(code, Some(0), "{second} {stderr}");
    let second_run = run_of(&second);
    assert_ne!(second_run, first_run);
    assert!(second.get("reused").is_none(), "{second}");
    assert_eq!(
        reused_from(&second),
        BTreeMap::from([
            (BUILD.to_string(), None),
            (FRONT.to_string(), None),
            (FRONT_E2E.to_string(), None),
            (BACK.to_string(), Some(first_run.clone())),
        ]),
        "{second}"
    );
    assert!(
        stderr.contains(&format!("belt ci: reusing {BACK} from run {first_run}")),
        "{stderr}"
    );
    // Only what changed was queued; the status covers every job.
    assert_eq!(p.tasks_of(&second_run), 3);
    assert_eq!(second["github_status"]["state"], "success", "{second}");
    assert_eq!(p.runs(), 2);

    // The same source again: every job passed in one of the two runs.
    let (code, third, stderr) = p.ci_any(&["--all"]);
    assert_eq!(code, Some(0), "{third} {stderr}");
    assert_eq!(third["reused"], true, "{third}");
    assert_eq!(p.runs(), 2, "nothing ran");
    assert_eq!(
        reused_from(&third),
        BTreeMap::from([
            (BUILD.to_string(), Some(second_run.clone())),
            (FRONT.to_string(), Some(second_run.clone())),
            (FRONT_E2E.to_string(), Some(second_run.clone())),
            (BACK.to_string(), Some(first_run.clone())),
        ]),
        "{third}"
    );
    assert_eq!(run_of(&third), second_run);
    assert_eq!(third["github_status"]["state"], "success", "{third}");

    // `--no-cache` runs every job.
    let (code, fresh, stderr) = p.ci_any(&["--all", "--no-cache"]);
    assert_eq!(code, Some(0), "{fresh}");
    assert!(reused_from(&fresh).values().all(Option::is_none), "{fresh}");
    assert!(!stderr.contains("reusing"), "{stderr}");
    assert_eq!(p.tasks_of(&run_of(&fresh)), 4);
    shutdown(&p.spec).await;
}

/// A `[ci] no_cache` entry for one job runs that job (and the jobs of its
/// unit) again; the other jobs of the same workflow are reused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_named_by_no_cache_runs_again_and_the_others_are_reused() {
    let p = project("true");
    let job = |name: &str| {
        format!("  {name}:\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n")
    };
    p.commit(&[(
        ".github/workflows/ci.yml",
        &format!("on: push\njobs:\n{}{}", job("job_a"), job("job_b")),
    )]);
    let (code, first, _) = p.ci_any(&["--no-status"]);
    assert_eq!(code, Some(0), "{first}");
    // Not committed: the source stays the same.
    std::fs::write(
        p.repo.join(".belt.toml"),
        "schema_version = 1\n[ci]\nno_cache = [\"ci.yml:job_a\"]\n",
    )
    .unwrap();
    let (code, second, stderr) = p.ci_any(&["--no-status"]);
    assert_eq!(code, Some(0), "{second} {stderr}");
    assert!(second.get("reused").is_none(), "{second}");
    assert_eq!(
        reused_from(&second),
        BTreeMap::from([
            (".github/workflows/ci.yml::job_a".to_string(), None),
            (
                ".github/workflows/ci.yml::job_b".to_string(),
                Some(run_of(&first))
            ),
        ]),
        "{second}"
    );
    assert_eq!(p.tasks_of(&run_of(&second)), 1);
    shutdown(&p.spec).await;
}

/// The newest result of a unit decides: a unit that failed after it passed
/// runs again, even when the rest of the source changed meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_newer_failure_of_a_unit_is_not_hidden_by_an_older_pass() {
    let flag = crate::test_tmp::prefixed("belt-unit-flag-").unwrap();
    let fail = flag.path().join("fail");
    let p = scoped_project(&format!("test ! -e {}", fail.display()));
    let (code, passed, _) = p.ci_any(&["--all", "--no-status"]);
    assert_eq!(code, Some(0), "{passed}");
    std::fs::write(&fail, "").unwrap();
    let (code, failed, _) = p.ci_any(&["--all", "--no-status", "--no-cache"]);
    assert_ne!(code, Some(0), "{failed}");
    std::fs::remove_file(&fail).unwrap();
    // The front changes; the back's newest result is the failure.
    p.commit(&[("front/a.txt", "two\n")]);
    let (code, next, stderr) = p.ci_any(&["--all", "--no-status"]);
    assert_eq!(code, Some(0), "{next} {stderr}");
    assert!(reused_from(&next).values().all(Option::is_none), "{next}");
    assert!(!stderr.contains("reusing"), "{stderr}");
    assert_eq!(p.tasks_of(&run_of(&next)), 4);
    shutdown(&p.spec).await;
}

impl Project {
    /// The commit `HEAD` is now.
    fn head_now(&self) -> String {
        let output = Command::new("git")
            .args(["rev-parse", "HEAD"])
            .current_dir(&self.repo)
            .env_clear()
            .envs(&self.spec.env)
            .output()
            .unwrap();
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    /// The GitHub status kept with `run`.
    fn kept_status(&self, run: &str) -> serde_json::Value {
        let (_, shown) = self.json(&["show", run]);
        shown["data"]["run"]["github_status"].clone()
    }
}

/// Every unit of the plan passed in earlier runs of other commits: nothing
/// runs, the status of every job is posted for the commit at hand (not for
/// the commit of a run reused, whose own status is left as it is). A file at
/// the root is read by every unit, whatever its paths.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn units_reused_from_other_commits_post_their_status_for_the_commit_at_hand() {
    let p = scoped_project("true");
    p.commit(&[(
        ".github/workflows/ci.yml",
        "on:\n  push:\n    paths:\n      - 'src/**'\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - run: true\n",
    )]);
    let (code, first, _) = p.ci_any(&["--all"]);
    assert_eq!(code, Some(0), "{first}");
    let first_run = run_of(&first);
    p.commit(&[("front/a.txt", "two\n")]);
    let (code, second, _) = p.ci_any(&["--all"]);
    assert_eq!(code, Some(0), "{second}");
    let second_run = run_of(&second);
    assert_eq!(p.tasks_of(&second_run), 2, "{second}");
    let kept = (p.kept_status(&first_run), p.kept_status(&second_run));
    assert_eq!(kept.1["sha"], second["github_status"]["sha"], "{second}");

    // A file no unit reads: every unit is reused, from two runs.
    p.commit(&[("docs/notes.md", "notes\n")]);
    let head = p.head_now();
    let (code, third, stderr) = p.ci_any(&["--all"]);
    assert_eq!(code, Some(0), "{third} {stderr}");
    assert_eq!(third["reused"], true, "{third}");
    assert_eq!(p.runs(), 2, "nothing ran");
    assert_eq!(
        reused_from(&third),
        BTreeMap::from([
            (BUILD.to_string(), Some(first_run.clone())),
            (FRONT.to_string(), Some(second_run.clone())),
            (FRONT_E2E.to_string(), Some(second_run.clone())),
            (BACK.to_string(), Some(first_run.clone())),
        ]),
        "{third}"
    );
    let status = &third["github_status"];
    assert_eq!(status["posting"], "posted", "{third}");
    assert_eq!(status["computed"], "success", "{third}");
    assert_eq!(status["sha"], head.as_str(), "{third}");
    assert!(p.calls().last().unwrap().contains(&head), "{:?}", p.calls());
    assert_eq!(
        (p.kept_status(&first_run), p.kept_status(&second_run)),
        kept,
        "the runs reused keep the status of their own commits"
    );

    // A file at the root: every unit runs.
    p.commit(&[("Cargo.lock", "# changed\n")]);
    let (code, fourth, _) = p.ci_any(&["--all"]);
    assert_eq!(code, Some(0), "{fourth}");
    assert!(
        reused_from(&fourth).values().all(Option::is_none),
        "{fourth}"
    );
    assert_eq!(p.tasks_of(&run_of(&fourth)), 4);
    shutdown(&p.spec).await;
}
