//! Fixed inputs are planned without a Git checkout or an execution context.
#![allow(clippy::disallowed_methods)]
mod common;
use local_ci::frozen::Filters;
use local_ci::source::{self, CaptureOptions, ObjectStore, SourceManifest};
use local_ci::{build_frozen_plan_from_source as build, ExecContext, PinnedPlanOptions};
use std::path::{Path, PathBuf};

const WORKFLOW: &str = "name: fixed\non: push\njobs:\n  check:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo captured\n";
fn options() -> PinnedPlanOptions {
    PinnedPlanOptions {
        workflow_dirs_override: None,
        filters: Filters {
            all: false,
            include_disabled: true,
            workflows_dirs: vec![],
            workflows: vec![],
            jobs: vec![],
        },
        disabled: vec![],
        base_branch: None,
        changed_files: None,
    }
}
struct Fixture {
    _tmp: common::Tmp,
    root: PathBuf,
    store: ObjectStore,
    ctx: ExecContext,
}
impl Fixture {
    fn new(workflow: &str) -> Self {
        let tmp = common::tempdir().unwrap();
        let root = tmp.path().join("input");
        std::fs::create_dir_all(root.join(".github/workflows")).unwrap();
        std::fs::write(root.join(".github/workflows/ci.yml"), workflow).unwrap();
        let store = ObjectStore::open(tmp.path().join("objects")).unwrap();
        let ctx = ExecContext::new(
            [
                ("PATH".into(), String::new()),
                ("GITHUB_SHA".into(), "live-host-sha-must-not-leak".into()),
                ("HOME".into(), tmp.path().display().to_string()),
            ]
            .into(),
        );
        Self {
            _tmp: tmp,
            root,
            store,
            ctx,
        }
    }
    fn capture(&self) -> SourceManifest {
        source::capture_directory(
            &self.ctx,
            &self.root,
            &CaptureOptions {
                store: Some(self.store.root().into()),
                ..Default::default()
            },
        )
        .unwrap()
        .manifest
    }
}

use local_ci::exec::{Exit, Opts, Workspace};
use local_ci::source_execute::{
    execute_pinned_setup, execute_pinned_task, PinnedExecution, RefusePinnedForks,
};
use std::sync::{Arc, Mutex};
type RecordedStep = (PathBuf, Vec<(String, String)>);
#[derive(Default)]
struct Recorder(Mutex<Vec<RecordedStep>>);
impl local_ci::StepExecutor for Recorder {
    fn run(&self, req: &local_ci::StepRequest) -> anyhow::Result<local_ci::StepExit> {
        assert_eq!(
            std::fs::read_to_string(req.cwd.join("payload")).unwrap(),
            "captured"
        );
        if req.cwd.join("secret").exists() {
            assert_eq!(
                std::fs::read_to_string(req.cwd.join("secret")).unwrap(),
                "restored by host"
            );
            assert!(!req.cwd.join("mutable-marker").exists());
            std::fs::write(req.cwd.join("mutable-marker"), "independent").unwrap();
        }
        self.0
            .lock()
            .unwrap()
            .push((req.cwd.clone(), req.env.clone()));
        Ok(local_ci::StepExit {
            exit: Exit::Code(0),
            run_secs: 0.,
            queue_wait_secs: None,
        })
    }
}
fn ws(f: &Fixture, name: &str) -> Workspace {
    let area = f._tmp.path().join(name);
    Workspace {
        root: area.join("root"),
        repo_root: area.join("no-live-repo"),
        run_dir: area.join("run"),
        tools: area.join("tools"),
        lock_file: area.join("lock"),
        shared_locks: area.to_path_buf(),
        repository_lock: None,
    }
}
fn opts(f: &Fixture, recorder: Arc<Recorder>) -> Opts {
    Opts {
        all_os_legs: false,
        container_labels: Vec::new(),
        parallel: 2,
        traffic_controller: None,
        executor: Some(recorder),
        portool: None,
        containers: 1,
        job_timeout_min: 1.,
        keep: false,
        trash: f._tmp.path().join("trash"),
    }
}
#[test]
fn directory_setup_and_task_use_only_materialized_bytes_without_fake_sha() {
    let f = Fixture::new(&WORKFLOW.replace("echo captured", "npm ci"));
    std::fs::write(f.root.join("payload"), "captured").unwrap();
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let workspace = input.materialize_workspace(ws(&f, "attempt")).unwrap();
    std::fs::write(f.root.join("payload"), "changed live input").unwrap();
    let recorder = Arc::new(Recorder::default());
    let recipe = local_ci::setup::derive_setup_recipe(&p, &p.tasks[0].id).unwrap();
    let context = local_ci::setup::TemplateContext::local(&p, "attempt");
    let setup = execute_pinned_setup(
        &f.ctx,
        &input,
        &recipe,
        &recipe.template_key(&context),
        &workspace,
        opts(&f, recorder.clone()),
        &RefusePinnedForks,
    )
    .unwrap();
    assert_eq!(
        setup.receipt.source,
        format!("manifest:{}", m.manifest_digest)
    );
    let result = execute_pinned_task(
        &f.ctx,
        &input,
        &p.tasks[0].id,
        &Default::default(),
        Some((&setup.receipt, &context)),
        &workspace,
        opts(&f, recorder.clone()),
        &RefusePinnedForks,
    )
    .unwrap();
    assert!(
        result.receipt_ignored.is_none(),
        "{:?}",
        result.receipt_ignored
    );
    let calls = recorder.0.lock().unwrap();
    assert!(!calls.is_empty());
    assert!(calls
        .iter()
        .all(|(_, env)| !env.iter().any(|(k, _)| k == "GITHUB_SHA")));
    drop(calls);
    let mut wrong = setup.receipt.clone();
    wrong.source = "other".into();
    let result = execute_pinned_task(
        &f.ctx,
        &input,
        &p.tasks[0].id,
        &Default::default(),
        Some((&wrong, &context)),
        &workspace,
        opts(&f, recorder.clone()),
        &RefusePinnedForks,
    )
    .unwrap();
    assert!(result.receipt_ignored.is_some());
}
type Env = Vec<(String, String)>;
type Seen = Vec<(Env, Option<usize>)>;
/// Records the steps; its own share for the next step is the number of steps
/// it ran so far plus `share_from`, when that is given.
struct WeightRecorder(Mutex<Seen>, Option<usize>);
impl local_ci::StepExecutor for WeightRecorder {
    fn run(&self, req: &local_ci::StepRequest) -> anyhow::Result<local_ci::StepExit> {
        self.0.lock().unwrap().push((req.env.clone(), req.weight));
        Ok(local_ci::StepExit {
            exit: Exit::Code(0),
            run_secs: 0.,
            queue_wait_secs: None,
        })
    }
    fn job_threads(&self) -> Option<usize> {
        self.1.map(|from| from + self.0.lock().unwrap().len())
    }
}
/// The steps of a pinned task as `(env, weight)`, for jobs given `threads`.
fn pinned_steps(workflow: &str, threads: Option<usize>) -> Seen {
    pinned_steps_shared(workflow, threads, None)
}
/// [`pinned_steps`] with an executor that gives its own share, from
/// `share_from` up by one at each step.
fn pinned_steps_shared(workflow: &str, threads: Option<usize>, share_from: Option<usize>) -> Seen {
    let f = Fixture::new(workflow);
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store)
        .unwrap()
        .with_job_threads(threads);
    let workspace = input.materialize_workspace(ws(&f, "attempt")).unwrap();
    let rec = Arc::new(WeightRecorder(Mutex::new(vec![]), share_from));
    let mut o = opts(&f, Arc::new(Recorder::default()));
    o.executor = Some(rec.clone());
    execute_pinned_task(
        &f.ctx,
        &input,
        &p.tasks[0].id,
        &Default::default(),
        None,
        &workspace,
        o,
        &RefusePinnedForks,
    )
    .unwrap();
    let seen = rec.0.lock().unwrap().clone();
    seen
}
fn env_of(env: &[(String, String)], name: &str) -> Option<String> {
    env.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone())
}
#[test]
fn a_pinned_job_with_threads_gets_them_in_its_env_and_as_the_weight_of_its_steps() {
    let seen = pinned_steps(WORKFLOW, Some(3));
    assert!(!seen.is_empty());
    for (env, weight) in &seen {
        assert_eq!(*weight, Some(3));
        for k in local_ci::cpu::JOB_THREAD_ENV {
            assert_eq!(env_of(env, k).as_deref(), Some("3"), "{k}");
        }
    }
    // a value the workflow sets stays, the others are given
    let wf = WORKFLOW.replace("jobs:", "env:\n  CARGO_BUILD_JOBS: '9'\njobs:");
    for (env, weight) in &pinned_steps(&wf, Some(3)) {
        assert_eq!(*weight, Some(3));
        assert_eq!(env_of(env, "CARGO_BUILD_JOBS").as_deref(), Some("9"));
        assert_eq!(env_of(env, "RUST_TEST_THREADS").as_deref(), Some("3"));
    }
}
const THREE_STEPS: &str = "name: fixed\non: push\njobs:\n  check:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo one\n      - run: echo two\n      - run: echo three\n";
#[test]
fn the_executor_gives_each_step_the_share_it_has_when_the_step_starts() {
    let seen = pinned_steps_shared(THREE_STEPS, None, Some(2));
    assert_eq!(seen.len(), 3);
    for (n, (env, weight)) in seen.iter().enumerate() {
        let share = (2 + n).to_string();
        assert_eq!(*weight, Some(2 + n));
        for k in local_ci::cpu::JOB_THREAD_ENV {
            assert_eq!(env_of(env, k).as_deref(), Some(share.as_str()), "{k}");
        }
    }
    // the runner's own share wins over the executor's
    for (env, weight) in &pinned_steps_shared(THREE_STEPS, Some(5), Some(2)) {
        assert_eq!(*weight, Some(5));
        assert_eq!(env_of(env, "CARGO_BUILD_JOBS").as_deref(), Some("5"));
    }
    // a value the workflow sets stays
    let wf = THREE_STEPS.replace("jobs:", "env:\n  NEXTEST_TEST_THREADS: '7'\njobs:");
    for (env, _) in &pinned_steps_shared(&wf, None, Some(2)) {
        assert_eq!(env_of(env, "NEXTEST_TEST_THREADS").as_deref(), Some("7"));
    }
}
#[test]
fn a_pinned_job_without_threads_has_neither_the_env_nor_a_weight() {
    let seen = pinned_steps(WORKFLOW, None);
    assert!(!seen.is_empty());
    for (env, weight) in &seen {
        assert_eq!(*weight, None);
        for k in local_ci::cpu::JOB_THREAD_ENV {
            assert_eq!(env_of(env, k), None, "{k}");
        }
    }
}
/// The build cache of a pinned run of a Rust workspace, when one is given.
/// The toolchain is two scripts on `PATH`; the steps are not run.
fn pinned_build_cache(cache: Option<local_ci::build_cache::Settings>) -> Option<String> {
    let f = Fixture::new(WORKFLOW);
    std::fs::write(f.root.join("Cargo.toml"), "[package]\nname = \"x\"\n").unwrap();
    std::fs::write(f.root.join("Cargo.lock"), "# lock\n").unwrap();
    let bin = f._tmp.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    for (name, out) in [
        ("rustc", "rustc 1.0.0 (test)"),
        ("cargo", "cargo 1.0.0 (test)"),
    ] {
        let p = bin.join(name);
        std::fs::write(&p, format!("#!/bin/sh\necho '{out}'\n")).unwrap();
        std::fs::set_permissions(&p, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    }
    let ctx = ExecContext::new(
        [
            ("PATH".into(), bin.display().to_string()),
            ("HOME".into(), f._tmp.path().display().to_string()),
        ]
        .into(),
    );
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store)
        .unwrap()
        .with_build_cache(cache);
    let workspace = input.materialize_workspace(ws(&f, "attempt")).unwrap();
    let mut o = opts(&f, Arc::new(Recorder::default()));
    o.executor = Some(Arc::new(WeightRecorder(Mutex::new(vec![]), None)));
    let result = execute_pinned_task(
        &ctx,
        &input,
        &p.tasks[0].id,
        &Default::default(),
        None,
        &workspace,
        o,
        &RefusePinnedForks,
    )
    .unwrap();
    result.jobs[0].build_cache.as_ref().map(|b| b.key.clone())
}
#[test]
fn a_pinned_run_uses_the_build_cache_it_is_given_and_none_otherwise() {
    let dir = common::tempdir().unwrap();
    let ctx = ExecContext::new(Default::default());
    let settings = local_ci::build_cache::Settings::at(&ctx, dir.path()).for_repo("repo-test");
    assert!(pinned_build_cache(Some(settings)).is_some());
    assert!(pinned_build_cache(None).is_none());
}
/// Runs every step as `npm ci` would, counting: a `node_modules` in the
/// step's directory.
#[derive(Default)]
struct FakeInstall(Mutex<usize>);
impl local_ci::StepExecutor for FakeInstall {
    fn run(&self, req: &local_ci::StepRequest) -> anyhow::Result<local_ci::StepExit> {
        *self.0.lock().unwrap() += 1;
        std::fs::create_dir_all(req.cwd.join("node_modules/fx")).unwrap();
        std::fs::write(req.cwd.join("node_modules/fx/index.js"), "x").unwrap();
        Ok(local_ci::StepExit {
            exit: Exit::Code(0),
            run_secs: 0.,
            queue_wait_secs: None,
        })
    }
}
/// A pinned task whose step is `npm ci`, run twice in two workspaces with
/// one node_modules cache: the install runs once, and the second run gets
/// what it made.
#[test]
fn a_pinned_install_is_restored_from_the_node_modules_cache_the_second_time() {
    let f = Fixture::new(
        "name: fixed\non: push\njobs:\n  check:\n    runs-on: ubuntu-latest\n    steps:\n      - run: npm ci\n",
    );
    std::fs::write(f.root.join("package.json"), "{\"name\": \"x\"}\n").unwrap();
    std::fs::write(
        f.root.join("package-lock.json"),
        "{\"lockfileVersion\": 3}\n",
    )
    .unwrap();
    let bin = f._tmp.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    for (name, out) in [("node", "v22.1.0 x64 abi127"), ("npm", "10.8.0")] {
        common::fake_exec::write_executable(
            &bin.join(name),
            format!("#!/bin/sh\necho '{out}'\n"),
            0o755,
        );
    }
    let ctx = ExecContext::new(
        [
            ("PATH".into(), format!("{}:/usr/bin:/bin", bin.display())),
            ("HOME".into(), f._tmp.path().display().to_string()),
        ]
        .into(),
    );
    let cache =
        local_ci::node_cache::settings_at(&ctx, &f._tmp.path().join("cache")).for_repo("repo-test");
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let installs = Arc::new(FakeInstall::default());
    let mut notes = Vec::new();
    for attempt in ["first", "second"] {
        let input = PinnedExecution::new(&p, &m, &f.store)
            .unwrap()
            .with_node_cache(Some(cache.clone()));
        let workspace = input.materialize_workspace(ws(&f, attempt)).unwrap();
        let mut o = opts(&f, Arc::new(Recorder::default()));
        o.executor = Some(installs.clone());
        let result = execute_pinned_task(
            &ctx,
            &input,
            &p.tasks[0].id,
            &Default::default(),
            None,
            &workspace,
            o,
            &RefusePinnedForks,
        )
        .unwrap();
        let job = &result.jobs[0];
        assert!(
            matches!(job.outcome, local_ci::exec::Outcome::Pass),
            "{job:?}"
        );
        assert!(ws(&f, attempt)
            .root
            .join("node_modules/fx/index.js")
            .is_file());
        notes.push(
            job.steps
                .iter()
                .filter_map(|s| s.note.clone())
                .collect::<Vec<_>>()
                .join("; "),
        );
    }
    assert_eq!(*installs.0.lock().unwrap(), 1, "{notes:?}");
    assert!(notes[0].contains("node_modules cache: saved"), "{notes:?}");
    assert!(
        notes[1].contains("node_modules cache: restored"),
        "{notes:?}"
    );
}
/// `npm ci` as a step does it, by the step's `FX`: `ci` empties
/// `node_modules` and installs (and notes whether the preparation's was
/// there), `touch` puts another `node_modules` in its place, as a step
/// before an install might (a restore of `actions/cache`).
#[derive(Default)]
struct PreparedInstall(Mutex<Vec<String>>);
impl local_ci::StepExecutor for PreparedInstall {
    fn run(&self, req: &local_ci::StepRequest) -> anyhow::Result<local_ci::StepExit> {
        let fx = req
            .env
            .iter()
            .rev()
            .find(|(k, _)| k == "FX")
            .map(|(_, v)| v.clone())
            .unwrap_or_default();
        let nm = req.cwd.join("node_modules");
        match fx.as_str() {
            "ci" => {
                let was = if nm.join("prepared").exists() {
                    "prepared"
                } else if nm.exists() {
                    "other"
                } else {
                    "none"
                };
                self.0.lock().unwrap().push(format!("ci over {was}"));
                for e in std::fs::read_dir(&nm).into_iter().flatten().flatten() {
                    std::fs::remove_dir_all(e.path()).unwrap();
                }
                std::fs::create_dir_all(nm.join("fx")).unwrap();
                std::fs::write(nm.join("fx/index.js"), "installed").unwrap();
            }
            "touch" => {
                std::fs::remove_dir_all(&nm).unwrap();
                std::fs::create_dir_all(nm.join("from-a-step")).unwrap();
            }
            _ => {}
        }
        Ok(local_ci::StepExit {
            exit: Exit::Code(0),
            run_secs: 0.,
            queue_wait_secs: None,
        })
    }
}
/// A pinned task whose `npm ci` finds the `node_modules` the host's
/// preparation put in the workspace, declared in its overlay: the first
/// attempt installs over it and saves what it made, the second puts the
/// entry in its place without running the install. A `node_modules` that a
/// step before the install changed, one the overlay does not declare, or an
/// install that is not `npm ci`, is left to the install.
#[test]
fn a_prepared_node_modules_gives_way_to_the_node_modules_cache_for_npm_ci() {
    use local_ci::source_execute::WorkspaceOverlay;
    let ci = "      - run: npm ci\n        env:\n          FX: ci\n";
    let touch = "      - run: echo touch\n        env:\n          FX: touch\n";
    let pnpm = "      - run: pnpm install --frozen-lockfile\n        env:\n          FX: ci\n";
    for (steps, declared, second, why) in [
        (ci.to_string(), true, None, ""),
        (
            format!("{touch}{ci}"),
            true,
            Some("ci over other"),
            "node_modules cache: not used (a step changed the prepared node_modules)",
        ),
        (ci.to_string(), false, Some("ci over prepared"), ""),
        (
            pnpm.to_string(),
            true,
            Some("ci over prepared"),
            "node_modules cache: not used (only `npm ci` replaces the prepared node_modules)",
        ),
    ] {
        let f = Fixture::new(&format!(
            "name: fixed\non: push\njobs:\n  check:\n    runs-on: ubuntu-latest\n    steps:\n{steps}"
        ));
        std::fs::write(f.root.join("package.json"), "{\"name\": \"x\"}\n").unwrap();
        for lock in ["package-lock.json", "pnpm-lock.yaml"] {
            std::fs::write(f.root.join(lock), "{\"lockfileVersion\": 3}\n").unwrap();
        }
        let bin = f._tmp.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        for (name, out) in [
            ("node", "v22.1.0 x64 abi127"),
            ("npm", "10.8.0"),
            ("pnpm", "9.0.0"),
        ] {
            common::fake_exec::write_executable(
                &bin.join(name),
                format!("#!/bin/sh\necho '{out}'\n"),
                0o755,
            );
        }
        let ctx = ExecContext::new(
            [
                ("PATH".into(), format!("{}:/usr/bin:/bin", bin.display())),
                ("HOME".into(), f._tmp.path().display().to_string()),
            ]
            .into(),
        );
        let cache = local_ci::node_cache::settings_at(&ctx, &f._tmp.path().join("cache"))
            .for_repo("repo-test");
        let m = f.capture();
        let p = build(&f.store, &m, &options()).unwrap();
        let installs = Arc::new(PreparedInstall::default());
        let mut notes = Vec::new();
        for attempt in ["first", "second"] {
            let input = PinnedExecution::new(&p, &m, &f.store)
                .unwrap()
                .with_node_cache(Some(cache.clone()));
            let workspace = ws(&f, attempt);
            local_ci::source::materialize_from(&f.store, &m, &workspace.root).unwrap();
            // what the preparation of the workspace installs
            let nm = workspace.root.join("node_modules");
            std::fs::create_dir_all(nm.join("prepared")).unwrap();
            std::fs::write(nm.join("prepared/index.js"), "prepared").unwrap();
            let overlay = WorkspaceOverlay {
                paths: if declared {
                    vec![local_ci::source::RelPath::new("node_modules")]
                } else {
                    vec![local_ci::source::RelPath::new("node_modules/prepared")]
                },
                secret_files: Vec::new(),
            };
            let bound = input
                .verify_workspace_with_overlay(&ctx, workspace.clone(), &overlay)
                .unwrap();
            let mut o = opts(&f, Arc::new(Recorder::default()));
            o.executor = Some(installs.clone());
            let result = execute_pinned_task(
                &ctx,
                &input,
                &p.tasks[0].id,
                &Default::default(),
                None,
                &bound,
                o,
                &RefusePinnedForks,
            )
            .unwrap();
            let job = &result.jobs[0];
            assert!(
                matches!(job.outcome, local_ci::exec::Outcome::Pass),
                "{steps}: {job:?}"
            );
            // what the install makes is there, and nothing the preparation put
            assert_eq!(
                std::fs::read_to_string(nm.join("fx/index.js")).unwrap(),
                "installed",
                "{steps}"
            );
            assert!(!nm.join("prepared").exists(), "{steps}");
            notes.push(
                job.steps
                    .iter()
                    .filter_map(|s| s.note.clone())
                    .collect::<Vec<_>>()
                    .join("; "),
            );
        }
        let ran = installs.0.lock().unwrap().clone();
        match second {
            None => {
                assert_eq!(ran, ["ci over prepared"], "{steps}: {notes:?}");
                assert!(notes[0].contains("node_modules cache: saved"), "{notes:?}");
                assert!(
                    notes[1].contains("node_modules cache: restored")
                        && notes[1]
                            .contains("(skipped npm ci, in place of the prepared node_modules)"),
                    "{notes:?}"
                );
            }
            Some(again) => {
                assert_eq!(ran, [again, again], "{steps}: {notes:?}");
                // said where the preparation's node_modules is in the way
                for n in &notes {
                    if why.is_empty() {
                        assert!(!n.contains("node_modules cache: "), "{notes:?}");
                    } else {
                        assert_eq!(n.matches("node_modules cache: ").count(), 1, "{notes:?}");
                        assert!(n.contains(why), "{notes:?}");
                    }
                }
            }
        }
    }
}
#[test]
fn forged_manifest_and_replaced_root_are_rejected_before_executor() {
    let f = Fixture::new(WORKFLOW);
    std::fs::write(f.root.join("payload"), "captured").unwrap();
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let mut bad = m.clone();
    bad.repository_id = Some("github:example/forged".into());
    assert!(PinnedExecution::new(&p, &bad, &f.store).is_err());
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let workspace = input.materialize_workspace(ws(&f, "attempt")).unwrap();
    assert!(input
        .materialize_workspace(workspace.workspace().clone())
        .is_err());
    let recorder = Arc::new(Recorder::default());
    let mut recipe = local_ci::setup::derive_setup_recipe(&p, &p.tasks[0].id).unwrap();
    recipe.left_in_place.clear();
    recipe.task = "forged-task".into();
    let context = local_ci::setup::TemplateContext::local(&p, "attempt");
    assert!(execute_pinned_setup(
        &f.ctx,
        &input,
        &recipe,
        &recipe.template_key(&context),
        &workspace,
        opts(&f, recorder.clone()),
        &RefusePinnedForks
    )
    .is_err());
    assert!(recorder.0.lock().unwrap().is_empty());
    let root = &workspace.workspace().root;
    std::fs::rename(root, root.with_file_name("saved-root")).unwrap();
    std::fs::create_dir(root).unwrap();
    let recorder = Arc::new(Recorder::default());
    assert!(execute_pinned_task(
        &f.ctx,
        &input,
        &p.tasks[0].id,
        &Default::default(),
        None,
        &workspace,
        opts(&f, recorder.clone()),
        &RefusePinnedForks
    )
    .is_err());
    assert!(recorder.0.lock().unwrap().is_empty());
}
fn git(dir: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .args([
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().into()
}

#[test]
fn dirty_git_capture_executes_after_live_checkout_changes() {
    let f = Fixture::new(WORKFLOW);
    std::fs::write(f.root.join("payload"), "base").unwrap();
    git(&f.root, &["init", "-q", "-b", "main"]);
    git(&f.root, &["add", "."]);
    git(&f.root, &["commit", "-qm", "initial"]);
    let base = git(&f.root, &["rev-parse", "HEAD"]);
    std::fs::write(f.root.join("payload"), "captured").unwrap();
    let ctx = ExecContext::new(
        [
            ("PATH".into(), "/usr/bin:/bin".into()),
            ("HOME".into(), f._tmp.path().display().to_string()),
        ]
        .into(),
    );
    let m = source::capture_source(
        &ctx,
        &f.root,
        &CaptureOptions {
            store: Some(f.store.root().into()),
            base: Some(base),
            ..Default::default()
        },
    )
    .unwrap()
    .manifest;
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    std::fs::write(f.root.join("payload"), "live changed again").unwrap();
    let owned = imported_workspace(&f, &m, "attempt", &ctx);
    let workspace = input.materialize_git_workspace(&ctx, owned).unwrap();
    assert_eq!(
        git(&workspace.workspace().root, &["rev-parse", "HEAD"]),
        m.execution_commit.as_deref().unwrap()
    );
    assert!(git(&workspace.workspace().root, &["status", "--porcelain"]).is_empty());
    let recorder = Arc::new(Recorder::default());
    execute_pinned_task(
        &f.ctx,
        &input,
        &p.tasks[0].id,
        &Default::default(),
        None,
        &workspace,
        opts(&f, recorder.clone()),
        &RefusePinnedForks,
    )
    .unwrap();
    let seen = recorder.0.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert!(seen[0]
        .1
        .iter()
        .any(|(k, v)| k == "GITHUB_SHA" && Some(v) == m.execution_commit.as_ref()));
}
const MATRIX: &str = "name: fixed\non: push\njobs:\n  check:\n    runs-on: ubuntu-latest\n    strategy:\n      fail-fast: false\n      max-parallel: 2\n      matrix: ${{ fromJSON('{\"leg\":[1,2]}') }}\n    steps:\n      - run: echo matrix\n";
struct Forks {
    store: ObjectStore,
    manifest: SourceManifest,
    removed: Mutex<Vec<PathBuf>>,
}
impl local_ci::source_execute::PinnedWorkspaceProvider for Forks {
    fn fork(&self, _: &Path, child: &Path) -> anyhow::Result<()> {
        source::materialize_from(&self.store, &self.manifest, child)?;
        // A host restores each child's secret after validating its source.
        std::fs::write(child.join("secret"), "restored by host")?;
        Ok(())
    }
    fn remove(&self, child: &Path) -> anyhow::Result<()> {
        self.removed.lock().unwrap().push(child.into());
        std::fs::remove_dir_all(child)?;
        Ok(())
    }
}
#[test]
fn internal_matrix_uses_independent_host_forks_and_cleans_them() {
    let f = Fixture::new(MATRIX);
    std::fs::write(f.root.join("payload"), "captured").unwrap();
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    assert!(p.tasks[0].dynamic_matrix);
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let workspace = input.materialize_workspace(ws(&f, "attempt")).unwrap();
    let recorder = Arc::new(Recorder::default());
    let provider = Forks {
        store: f.store.clone(),
        manifest: m.clone(),
        removed: Mutex::new(vec![]),
    };
    execute_pinned_task(
        &f.ctx,
        &input,
        &p.tasks[0].id,
        &Default::default(),
        None,
        &workspace,
        opts(&f, recorder.clone()),
        &provider,
    )
    .unwrap();
    let seen = recorder.0.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_ne!(seen[0].0, seen[1].0);
    assert!(seen.iter().all(|(path, _)| !path.exists()));
    assert_eq!(provider.removed.lock().unwrap().len(), 2);
    assert!(!workspace.workspace().root.join("secret").exists());
}
#[test]
fn secret_source_is_not_restored_and_default_matrix_fork_is_refused() {
    let f = Fixture::new(MATRIX);
    std::fs::write(f.root.join("payload"), "captured").unwrap();
    std::fs::write(f.root.join("secret"), "private").unwrap();
    let m = source::capture_directory(
        &f.ctx,
        &f.root,
        &CaptureOptions {
            store: Some(f.store.root().into()),
            secret_files: vec![source::SecretSpec {
                glob: "secret".into(),
                required: true,
            }],
            secret_key: vec![3; 32],
            ..Default::default()
        },
    )
    .unwrap()
    .manifest;
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let workspace = input.materialize_workspace(ws(&f, "attempt")).unwrap();
    assert!(!workspace.workspace().root.join("secret").exists());
    let recorder = Arc::new(Recorder::default());
    let result = execute_pinned_task(
        &f.ctx,
        &input,
        &p.tasks[0].id,
        &Default::default(),
        None,
        &workspace,
        opts(&f, recorder.clone()),
        &RefusePinnedForks,
    )
    .unwrap();
    assert!(recorder.0.lock().unwrap().is_empty());
    assert!(result
        .jobs
        .iter()
        .all(|j| matches!(j.outcome, local_ci::exec::Outcome::Error(_))));
}

#[test]
fn materialized_capability_does_not_read_source_objects_on_execution_guards() {
    let f = Fixture::new(&WORKFLOW.replace("echo captured", "npm ci"));
    std::fs::write(f.root.join("payload"), "captured").unwrap();
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let workspace = input.materialize_workspace(ws(&f, "attempt")).unwrap();
    std::fs::rename(
        f.store.root().join("objects"),
        f.store.root().join("unavailable-objects"),
    )
    .unwrap();
    let recorder = Arc::new(Recorder::default());
    let recipe = local_ci::setup::derive_setup_recipe(&p, &p.tasks[0].id).unwrap();
    let context = local_ci::setup::TemplateContext::local(&p, "attempt");
    let setup = execute_pinned_setup(
        &f.ctx,
        &input,
        &recipe,
        &recipe.template_key(&context),
        &workspace,
        opts(&f, recorder.clone()),
        &RefusePinnedForks,
    )
    .unwrap();
    let result = execute_pinned_task(
        &f.ctx,
        &input,
        &p.tasks[0].id,
        &Default::default(),
        Some((&setup.receipt, &context)),
        &workspace,
        opts(&f, recorder.clone()),
        &RefusePinnedForks,
    )
    .unwrap();
    assert!(result.receipt_ignored.is_none());
    assert!(!recorder.0.lock().unwrap().is_empty());
    assert!(input.materialize_workspace(ws(&f, "another-root")).is_err());
}

#[derive(Default)]
struct NamespaceRecorder(Mutex<Vec<(PathBuf, PathBuf, String)>>);
impl local_ci::StepExecutor for NamespaceRecorder {
    fn run(&self, req: &local_ci::StepRequest) -> anyhow::Result<local_ci::StepExit> {
        let script = PathBuf::from(req.argv.last().unwrap());
        assert!(script.is_file());
        let project = req
            .env
            .iter()
            .find(|(k, _)| k == "COMPOSE_PROJECT_NAME")
            .unwrap()
            .1
            .clone();
        self.0
            .lock()
            .unwrap()
            .push((req.cwd.clone(), script, project));
        Ok(local_ci::StepExit {
            exit: Exit::Code(0),
            run_secs: 0.,
            queue_wait_secs: None,
        })
    }
}

#[test]
fn simultaneous_captured_matrix_invocations_isolate_workspace_tools_and_compose_names() {
    for real_git in [false, true] {
        let f = Fixture::new(MATRIX);
        std::fs::write(f.root.join("payload"), "captured").unwrap();
        let m = if real_git {
            git(&f.root, &["init", "-q", "-b", "main"]);
            git(&f.root, &["add", "."]);
            git(&f.root, &["commit", "-qm", "initial"]);
            let ctx = ExecContext::new(
                [
                    ("PATH".into(), "/usr/bin:/bin".into()),
                    ("HOME".into(), f._tmp.path().display().to_string()),
                ]
                .into(),
            );
            source::capture_source(
                &ctx,
                &f.root,
                &CaptureOptions {
                    store: Some(f.store.root().into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .manifest
        } else {
            f.capture()
        };
        let p = build(&f.store, &m, &options()).unwrap();
        let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
        let mut a = ws(&f, "attempt-a");
        let mut b = ws(&f, "attempt-b");
        a.root = f._tmp.path().join("siblings/a");
        b.root = f._tmp.path().join("siblings/b");
        a.tools = f._tmp.path().join("shared-tools");
        b.tools = a.tools.clone();
        let (a, b) = if real_git {
            let ctx = git_context(&f);
            let imported = imported_workspace(&f, &m, "matrix-repo", &ctx);
            a.repo_root = imported.repo_root.clone();
            b.repo_root = imported.repo_root;
            (
                input.materialize_git_workspace(&ctx, a).unwrap(),
                input.materialize_git_workspace(&ctx, b).unwrap(),
            )
        } else {
            (
                input.materialize_workspace(a).unwrap(),
                input.materialize_workspace(b).unwrap(),
            )
        };
        assert_ne!(a.workspace().tools, b.workspace().tools);
        let recorder = Arc::new(NamespaceRecorder::default());
        let provider = Forks {
            store: f.store.clone(),
            manifest: m.clone(),
            removed: Mutex::new(vec![]),
        };
        std::thread::scope(|scope| {
            let mut handles = vec![];
            for workspace in [&a, &b, &a] {
                let recorder = recorder.clone();
                let input = &input;
                let p = &p;
                let provider = &provider;
                let f = &f;
                handles.push(scope.spawn(move || {
                    let mut options = opts(f, Arc::new(Recorder::default()));
                    options.executor = Some(recorder);
                    execute_pinned_task(
                        &f.ctx.fresh_attempt(),
                        input,
                        &p.tasks[0].id,
                        &Default::default(),
                        None,
                        workspace,
                        options,
                        provider,
                    )
                    .unwrap()
                }));
            }
            for handle in handles {
                assert_eq!(handle.join().unwrap().jobs.len(), 2);
            }
        });
        let seen = recorder.0.lock().unwrap();
        assert_eq!(seen.len(), 6);
        for index in 0..3 {
            let values: std::collections::HashSet<_> = seen
                .iter()
                .map(|(cwd, script, project)| match index {
                    0 => cwd.display().to_string(),
                    1 => script.display().to_string(),
                    _ => project.clone(),
                })
                .collect();
            assert_eq!(
                values.len(),
                6,
                "namespace collision (kind {index}): {seen:?}"
            );
        }
        assert!(seen.iter().all(|(_, _, project)| project
            .bytes()
            .all(|byte| byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || b"-_".contains(&byte))));
        let removed = provider.removed.lock().unwrap();
        assert_eq!(removed.len(), 6);
        assert!(removed.iter().all(|path| !path.exists()));
        assert!(a.workspace().root.is_dir() && b.workspace().root.is_dir());
    }
}

#[test]
fn actual_materialization_still_verifies_every_used_object() {
    let f = Fixture::new(WORKFLOW);
    std::fs::write(f.root.join("payload"), "captured").unwrap();
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let entry = m
        .object_manifest
        .entries
        .iter()
        .find(|entry| entry.path.to_path() == Path::new("payload"))
        .unwrap();
    std::fs::write(f.store.object_path(&entry.hash), "modified").unwrap();
    assert!(input.materialize_workspace(ws(&f, "attempt")).is_err());
}

fn git_context(f: &Fixture) -> ExecContext {
    ExecContext::new(
        [
            ("PATH".into(), "/usr/bin:/bin".into()),
            ("HOME".into(), f._tmp.path().display().to_string()),
            ("GIT_CONFIG_GLOBAL".into(), "/dev/null".into()),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
        ]
        .into(),
    )
}
fn imported_workspace(f: &Fixture, m: &SourceManifest, name: &str, ctx: &ExecContext) -> Workspace {
    let workspace = ws(f, name);
    std::fs::create_dir_all(&workspace.repo_root).unwrap();
    git(&workspace.repo_root, &["init", "-q"]);
    let bundle = source::export_with_basis(ctx, &f.store, m, &[]).unwrap();
    source::import_objects_for(ctx, &workspace.repo_root, &bundle, m, &[]).unwrap();
    workspace
}

#[test]
fn host_verified_git_workspace_preserves_original_head_staged_index_and_dirty_payload() {
    let f = Fixture::new(&WORKFLOW.replace(
        "echo captured",
        "git rev-parse HEAD; git status --porcelain",
    ));
    let ctx = git_context(&f);
    std::fs::write(f.root.join("payload"), "base").unwrap();
    git(&f.root, &["init", "-q", "-b", "main"]);
    git(&f.root, &["add", "."]);
    git(&f.root, &["commit", "-qm", "initial"]);
    let original = git(&f.root, &["rev-parse", "HEAD"]);
    std::fs::write(f.root.join("payload"), "staged").unwrap();
    git(&f.root, &["add", "payload"]);
    std::fs::write(f.root.join("payload"), "captured").unwrap();
    let expected_status = git(&f.root, &["status", "--porcelain"]);
    let m = source::capture_source(
        &ctx,
        &f.root,
        &CaptureOptions {
            store: Some(f.store.root().into()),
            ..Default::default()
        },
    )
    .unwrap()
    .manifest;
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let workspace = imported_workspace(&f, &m, "owned", &ctx);
    source::add_worktree(&ctx, &f.store, &workspace.repo_root, &workspace.root, &m).unwrap();
    // RTR owns this existing lifecycle: restore original HEAD and captured index.
    git(&workspace.root, &["reset", "--soft", &original]);
    git(
        &workspace.root,
        &["read-tree", m.index_tree.as_deref().unwrap()],
    );
    let root = workspace.root.clone();
    let index_before = git(&root, &["write-tree"]);
    let verified = input.verify_workspace(&ctx, workspace.clone()).unwrap();
    assert_eq!(git(&root, &["rev-parse", "HEAD"]), original);
    assert_eq!(git(&root, &["status", "--porcelain"]), expected_status);
    assert_eq!(git(&root, &["write-tree"]), index_before);
    let mut options = opts(&f, Arc::new(Recorder::default()));
    options.executor = None;
    let result = execute_pinned_task(
        &ctx,
        &input,
        &p.tasks[0].id,
        &Default::default(),
        None,
        &verified,
        options,
        &RefusePinnedForks,
    )
    .unwrap();
    assert!(matches!(
        result.jobs[0].outcome,
        local_ci::exec::Outcome::Pass
    ));
    let output = std::fs::read_to_string(result.jobs[0].steps[0].log.as_ref().unwrap()).unwrap();
    assert!(output.contains(&original), "{output}");
    assert!(output.contains("MM payload"), "{output}");
    git(&root, &["read-tree", "HEAD"]);
    assert!(input.verify_workspace(&ctx, workspace).is_err());
    assert_eq!(git(&f.root, &["rev-parse", "HEAD"]), original);
    assert_eq!(git(&f.root, &["status", "--porcelain"]), expected_status);
}

fn private_state(f: &Fixture) -> (std::fs::File, PathBuf) {
    use std::os::unix::fs::DirBuilderExt;
    let root = f._tmp.path().join("worker-state");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .unwrap();
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("attempts"))
        .unwrap();
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join("attempts/a"))
        .unwrap();
    (std::fs::File::open(&root).unwrap(), root)
}

#[test]
fn private_worker_receipt_restores_setup_marks_and_rejects_identity_or_path_retargeting() {
    use local_ci::source_execute::{AttemptBinding, PrivateReceiptDirectory};
    let f = Fixture::new(&WORKFLOW.replace("echo captured", "npm ci\n      - run: echo consumer"));
    std::fs::write(f.root.join("payload"), "captured").unwrap();
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let workspace = input.materialize_workspace(ws(&f, "attempt")).unwrap();
    let (state, _) = private_state(&f);
    let directory = PrivateReceiptDirectory::open(&state, Path::new("attempts/a")).unwrap();
    let binding = AttemptBinding {
        attempt: "a".into(),
        generation: 3,
    };
    workspace
        .write_receipt(&input, &directory, &binding)
        .unwrap();
    workspace
        .write_receipt(&input, &directory, &binding)
        .unwrap();
    let recorder = Arc::new(Recorder::default());
    let recipe = local_ci::setup::derive_setup_recipe(&p, &p.tasks[0].id).unwrap();
    let context = local_ci::setup::TemplateContext::local(&p, "attempt");
    let setup = execute_pinned_setup(
        &f.ctx,
        &input,
        &recipe,
        &recipe.template_key(&context),
        &workspace,
        opts(&f, recorder.clone()),
        &RefusePinnedForks,
    )
    .unwrap();
    let marks = workspace
        .workspace()
        .tools
        .join("installed")
        .join(workspace.workspace().root.file_name().unwrap());
    std::fs::create_dir_all(&marks).unwrap();
    std::fs::write(marks.join("npm-verified-setup"), "preserved").unwrap();
    std::fs::write(workspace.workspace().root.join("setup-created"), "allowed").unwrap();
    std::fs::rename(
        f.store.root().join("objects"),
        f.store.root().join("unavailable-objects"),
    )
    .unwrap();
    let restored = input
        .restore_workspace(workspace.workspace().clone(), &directory, &binding)
        .unwrap();
    assert_eq!(restored.workspace().tools, workspace.workspace().tools);
    assert_eq!(
        std::fs::read_to_string(marks.join("npm-verified-setup")).unwrap(),
        "preserved"
    );
    let result = execute_pinned_task(
        &f.ctx.fresh_attempt(),
        &input,
        &p.tasks[0].id,
        &Default::default(),
        Some((&setup.receipt, &context)),
        &restored,
        opts(&f, recorder.clone()),
        &RefusePinnedForks,
    )
    .unwrap();
    assert!(result.receipt_ignored.is_none());
    let calls = recorder.0.lock().unwrap();
    assert!(calls.iter().all(|(_, env)| env
        .iter()
        .any(|(name, value)| name == "LOCAL_CI_MARKS" && Path::new(value) == marks)));
    drop(calls);
    assert!(input
        .restore_workspace(
            workspace.workspace().clone(),
            &directory,
            &AttemptBinding {
                attempt: "a".into(),
                generation: 4
            }
        )
        .is_err());
    let mut retargeted = workspace.workspace().clone();
    retargeted.tools = f._tmp.path().join("other-tools");
    assert!(input
        .restore_workspace(retargeted, &directory, &binding)
        .is_err());
    let root = &workspace.workspace().root;
    std::fs::rename(root, root.with_file_name("original-root")).unwrap();
    std::fs::create_dir(root).unwrap();
    assert!(input
        .restore_workspace(workspace.workspace().clone(), &directory, &binding)
        .is_err());
}

/// A receipt written before `shared_locks` and `repository_lock` were kept in
/// it restores a workspace whose shared locks are where they were then
/// (beside `lock_file`) and that names no repository lock, and nothing else.
#[test]
fn a_receipt_without_the_lock_directories_restores_the_layout_it_was_written_for() {
    use local_ci::source_execute::{AttemptBinding, PrivateReceiptDirectory};
    let f = Fixture::new(WORKFLOW);
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let workspace = input.materialize_workspace(ws(&f, "attempt")).unwrap();
    let (state, root) = private_state(&f);
    let directory = PrivateReceiptDirectory::open(&state, Path::new("attempts/a")).unwrap();
    let binding = AttemptBinding {
        attempt: "a".into(),
        generation: 1,
    };
    workspace
        .write_receipt(&input, &directory, &binding)
        .unwrap();
    let path = root.join("attempts/a/.local-ci-captured/workspace.json");
    let mut json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert!(json.get("repository_lock").is_none());
    let object = json.as_object_mut().unwrap();
    assert!(object.remove("shared_locks").is_some());
    std::fs::write(&path, serde_json::to_vec(&json).unwrap()).unwrap();

    let current = workspace.workspace().clone();
    assert_eq!(
        Some(current.shared_locks.as_path()),
        current.lock_file.parent()
    );
    input
        .restore_workspace(current.clone(), &directory, &binding)
        .unwrap();
    let mut moved = current.clone();
    moved.shared_locks = f._tmp.path().join("elsewhere");
    assert!(input
        .restore_workspace(moved, &directory, &binding)
        .is_err());
    let mut named = current;
    named.repository_lock = Some(f._tmp.path().join("repository.lock"));
    assert!(input
        .restore_workspace(named, &directory, &binding)
        .is_err());
}

#[test]
fn worker_receipt_rejects_symlink_public_ancestor_and_linked_receipt() {
    use local_ci::source_execute::{AttemptBinding, PrivateReceiptDirectory};
    use std::os::unix::fs::PermissionsExt;
    let f = Fixture::new(WORKFLOW);
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let workspace = input.materialize_workspace(ws(&f, "attempt")).unwrap();
    let (state, root) = private_state(&f);
    assert!(PrivateReceiptDirectory::open(&state, Path::new("../outside")).is_err());
    std::os::unix::fs::symlink("a", root.join("attempts/link")).unwrap();
    assert!(PrivateReceiptDirectory::open(&state, Path::new("attempts/link")).is_err());
    std::fs::set_permissions(
        root.join("attempts/a"),
        std::fs::Permissions::from_mode(0o755),
    )
    .unwrap();
    assert!(PrivateReceiptDirectory::open(&state, Path::new("attempts/a")).is_err());
    std::fs::set_permissions(
        root.join("attempts/a"),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    let directory = PrivateReceiptDirectory::open(&state, Path::new("attempts/a")).unwrap();
    let binding = AttemptBinding {
        attempt: "a".into(),
        generation: 1,
    };
    workspace
        .write_receipt(&input, &directory, &binding)
        .unwrap();
    let receipt = root.join("attempts/a/.local-ci-captured/workspace.json");
    std::fs::hard_link(&receipt, root.join("linked")).unwrap();
    assert!(input
        .restore_workspace(workspace.workspace().clone(), &directory, &binding)
        .is_err());
    std::fs::remove_file(root.join("linked")).unwrap();
    std::fs::set_permissions(&receipt, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(input
        .restore_workspace(workspace.workspace().clone(), &directory, &binding)
        .is_err());
}

#[test]
fn verified_host_provider_runs_fixed_dirty_submodule_payload_and_rejects_nested_corruption() {
    let f = Fixture::new(&WORKFLOW.replace("echo captured", "cat deps/sub/payload"));
    let ctx = git_context(&f);
    let sub = f._tmp.path().join("sub-source");
    std::fs::create_dir(&sub).unwrap();
    std::fs::write(sub.join("payload"), "sub-base").unwrap();
    git(&sub, &["init", "-q", "-b", "main"]);
    git(&sub, &["add", "."]);
    git(&sub, &["commit", "-qm", "submodule initial"]);
    let revision = git(&sub, &["rev-parse", "HEAD"]);
    git(&f.root, &["init", "-q", "-b", "main"]);
    git(
        &f.root,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-q",
            sub.to_str().unwrap(),
            "deps/sub",
        ],
    );
    git(&f.root, &["add", "."]);
    git(&f.root, &["commit", "-qm", "parent initial"]);
    std::fs::write(f.root.join("deps/sub/payload"), "sub-dirty").unwrap();
    let m = source::capture_source(
        &ctx,
        &f.root,
        &CaptureOptions {
            store: Some(f.store.root().into()),
            ..Default::default()
        },
    )
    .unwrap()
    .manifest;
    assert_eq!(m.submodules.len(), 1);
    assert_eq!(m.submodules[0].revision, revision);
    let nested = f
        .store
        .load_manifest(m.submodules[0].source_id.as_ref().unwrap())
        .unwrap()
        .unwrap();
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let workspace = ws(&f, "owned");
    std::fs::create_dir_all(&workspace.repo_root).unwrap();
    git(&workspace.repo_root, &["init", "-q"]);
    let bundle = source::export_with_basis(&ctx, &f.store, &m, &[]).unwrap();
    source::import_objects_for(&ctx, &workspace.repo_root, &bundle, &m, &[nested]).unwrap();
    git(
        &workspace.repo_root,
        &[
            "worktree",
            "add",
            "-q",
            "--no-checkout",
            "--detach",
            workspace.root.to_str().unwrap(),
            m.execution_commit.as_deref().unwrap(),
        ],
    );
    source::materialize_from(&f.store, &m, &workspace.root).unwrap();
    git(
        &workspace.root,
        &["update-ref", "HEAD", m.original_head.as_deref().unwrap()],
    );
    git(
        &workspace.root,
        &["read-tree", m.index_tree.as_deref().unwrap()],
    );
    let verified = input.verify_workspace(&ctx, workspace.clone()).unwrap();
    let mut options = opts(&f, Arc::new(Recorder::default()));
    options.executor = None;
    let result = execute_pinned_task(
        &ctx,
        &input,
        &p.tasks[0].id,
        &Default::default(),
        None,
        &verified,
        options,
        &RefusePinnedForks,
    )
    .unwrap();
    assert!(matches!(
        result.jobs[0].outcome,
        local_ci::exec::Outcome::Pass
    ));
    let output = std::fs::read_to_string(result.jobs[0].steps[0].log.as_ref().unwrap()).unwrap();
    assert!(output.contains("sub-dirty"), "{output}");
    assert!(!workspace.root.join("deps/sub/.git").exists());
    std::fs::write(workspace.root.join("deps/sub/payload"), "corrupt").unwrap();
    assert!(input.verify_workspace(&ctx, workspace).is_err());
}

#[test]
fn plain_directory_provider_accepts_a_git_ancestor_but_rejects_its_own_git_metadata() {
    let f = Fixture::new(WORKFLOW);
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    git(f._tmp.path(), &["init", "-q"]);
    let workspace = ws(&f, "provided");
    source::materialize_from(&f.store, &m, &workspace.root).unwrap();
    input
        .verify_workspace(&git_context(&f), workspace.clone())
        .unwrap();
    std::fs::write(workspace.root.join(".git"), "gitdir: elsewhere").unwrap();
    assert!(input.verify_workspace(&git_context(&f), workspace).is_err());
}

#[test]
fn a_workspace_binds_with_declared_overlays_and_everything_else_is_compared() {
    use local_ci::source::RelPath;
    use local_ci::source_execute::WorkspaceOverlay;
    let rel = |paths: &[&str]| -> Vec<RelPath> { paths.iter().map(RelPath::new).collect() };
    let f = Fixture::new(WORKFLOW);
    std::fs::write(f.root.join("payload"), "captured").unwrap();
    std::fs::create_dir_all(f.root.join("pkg")).unwrap();
    std::fs::write(f.root.join("pkg/lib"), "captured").unwrap();
    std::fs::write(f.root.join("secret"), "private").unwrap();
    let m = source::capture_directory(
        &f.ctx,
        &f.root,
        &CaptureOptions {
            store: Some(f.store.root().into()),
            secret_files: vec![source::SecretSpec {
                glob: "secret".into(),
                required: true,
            }],
            secret_key: vec![3; 32],
            ..Default::default()
        },
    )
    .unwrap()
    .manifest;
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let ctx = git_context(&f);
    let workspace = ws(&f, "provided");
    source::materialize_from(&f.store, &m, &workspace.root).unwrap();
    let root = workspace.root.clone();
    let none = WorkspaceOverlay::default();
    assert!(input
        .verify_workspace_with_overlay(&ctx, workspace.clone(), &none)
        .unwrap()
        .unverified_paths()
        .is_empty());

    // what a host places before it binds: a secret, dependencies, setup output
    std::fs::write(root.join("secret"), "private").unwrap();
    std::fs::create_dir_all(root.join("node_modules/dep")).unwrap();
    std::fs::write(root.join("node_modules/dep/index.js"), "dep").unwrap();
    std::fs::create_dir_all(root.join("pkg/out")).unwrap();
    std::fs::write(root.join("pkg/out/built"), "built").unwrap();
    assert!(input.verify_workspace(&ctx, workspace.clone()).is_err());
    assert!(input
        .verify_workspace_with_overlay(&ctx, workspace.clone(), &none)
        .is_err());
    let overlay = WorkspaceOverlay {
        paths: rel(&["pkg/out", "node_modules", "pkg/out"]),
        secret_files: rel(&["secret"]),
    };
    let verify = |overlay: &WorkspaceOverlay| {
        input.verify_workspace_with_overlay(&ctx, workspace.clone(), overlay)
    };
    let bound = verify(&overlay).unwrap();
    let recorded: Vec<String> = bound
        .unverified_paths()
        .iter()
        .map(|p| p.display())
        .collect();
    assert_eq!(recorded, ["node_modules", "pkg/out", "secret"]);
    // each declaration is needed
    for missing in 0..3 {
        let mut part = overlay.clone();
        match missing {
            0 => part.paths.retain(|p| p.display() != "node_modules"),
            1 => part.paths.retain(|p| p.display() != "pkg/out"),
            _ => part.secret_files.clear(),
        }
        assert!(verify(&part).is_err(), "{missing}");
    }

    // one byte outside the declared paths
    std::fs::write(root.join("payload"), "capturee").unwrap();
    assert!(verify(&overlay).is_err());
    std::fs::write(root.join("payload"), "captured").unwrap();
    std::fs::write(root.join("pkg/lib"), "capturee").unwrap();
    assert!(verify(&overlay).is_err());
    // a captured file below a declared directory is the host's to change
    let mut wide = overlay.clone();
    wide.paths = rel(&["pkg", "node_modules"]);
    assert_eq!(verify(&wide).unwrap().unverified_paths().len(), 3);
    std::fs::write(root.join("pkg/lib"), "captured").unwrap();
    verify(&overlay).unwrap();
    // a file nobody declared, and a captured file that is gone
    std::fs::write(root.join("extra"), "x").unwrap();
    assert!(verify(&overlay).is_err());
    std::fs::remove_file(root.join("extra")).unwrap();
    std::fs::remove_file(root.join("payload")).unwrap();
    assert!(verify(&overlay).is_err());
    std::fs::write(root.join("payload"), "captured").unwrap();
    verify(&overlay).unwrap();

    // declarations that are not normalized relative paths
    for bad in [
        "../outside",
        "..",
        "pkg/../payload",
        "./pkg",
        ".",
        "pkg/",
        "pkg//out",
        "",
        ".git",
        ".git/hooks",
    ] {
        let mut o = overlay.clone();
        o.paths.push(RelPath::new(bad));
        assert!(verify(&o).is_err(), "{bad:?}");
        let mut o = overlay.clone();
        o.secret_files.push(RelPath::new(bad));
        assert!(verify(&o).is_err(), "secret {bad:?}");
    }
    let mut o = overlay.clone();
    o.paths.push(RelPath::new(root.join("payload")));
    assert!(verify(&o).is_err(), "absolute");
    // only the secret files of the manifest
    for not_secret in ["payload", "node_modules/dep/index.js", "other-secret"] {
        let mut o = overlay.clone();
        o.secret_files.push(RelPath::new(not_secret));
        assert!(verify(&o).is_err(), "{not_secret}");
    }
    // a path through a file
    let mut o = overlay.clone();
    o.paths.push(RelPath::new("payload/below"));
    assert!(verify(&o).is_err());

    // symbolic links: the declared path itself, a directory on the way, a secret
    let outside = f._tmp.path().join("outside");
    std::fs::create_dir_all(outside.join("dep")).unwrap();
    std::fs::rename(root.join("node_modules"), f._tmp.path().join("moved")).unwrap();
    std::os::unix::fs::symlink(&outside, root.join("node_modules")).unwrap();
    assert!(verify(&overlay).is_err());
    let mut o = overlay.clone();
    o.paths = rel(&["pkg/out", "node_modules/dep"]);
    assert!(verify(&o).is_err());
    std::fs::remove_file(root.join("node_modules")).unwrap();
    std::fs::rename(f._tmp.path().join("moved"), root.join("node_modules")).unwrap();
    verify(&overlay).unwrap();
    std::fs::remove_file(root.join("secret")).unwrap();
    std::os::unix::fs::symlink(outside.join("secret"), root.join("secret")).unwrap();
    assert!(verify(&overlay).is_err());
    std::fs::remove_file(root.join("secret")).unwrap();
    std::fs::create_dir(root.join("secret")).unwrap();
    assert!(verify(&overlay).is_err());
    std::fs::remove_dir(root.join("secret")).unwrap();
    // a declared path with nothing there is still recorded
    assert_eq!(verify(&overlay).unwrap().unverified_paths().len(), 3);

    // the whole verification is as it was
    assert!(input.verify_workspace(&ctx, workspace.clone()).is_err());
    std::fs::remove_dir_all(root.join("node_modules")).unwrap();
    std::fs::remove_dir_all(root.join("pkg/out")).unwrap();
    assert!(input
        .verify_workspace(&ctx, workspace.clone())
        .unwrap()
        .unverified_paths()
        .is_empty());
}

/// A forked child keeps every open description of the parent, the receipt
/// lock included, until it reaches exec, so another thread spawning a process
/// can hold `receipt.lock` for a moment. A writer then waits for the lock
/// instead of failing with EAGAIN.
#[test]
fn receipt_write_waits_for_a_transient_holder_of_the_writer_lock() {
    use local_ci::source_execute::{AttemptBinding, PrivateReceiptDirectory};
    let f = Fixture::new(WORKFLOW);
    std::fs::write(f.root.join("payload"), "captured").unwrap();
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    let workspace = input.materialize_workspace(ws(&f, "attempt")).unwrap();
    let (state, root) = private_state(&f);
    let directory = PrivateReceiptDirectory::open(&state, Path::new("attempts/a")).unwrap();
    let binding = AttemptBinding {
        attempt: "a".into(),
        generation: 1,
    };
    use std::os::unix::fs::OpenOptionsExt;
    let holder = std::fs::OpenOptions::new()
        .mode(0o600)
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("attempts/a/.local-ci-captured/receipt.lock"))
        .unwrap();
    fs2::FileExt::lock_exclusive(&holder).unwrap();
    let release = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(200));
        drop(holder);
    });
    workspace
        .write_receipt(&input, &directory, &binding)
        .unwrap();
    release.join().unwrap();
    workspace
        .write_receipt(&input, &directory, &binding)
        .unwrap();
}

/// Records the script each step runs.
#[derive(Default)]
struct ScriptRecorder(Mutex<Vec<String>>);
impl local_ci::StepExecutor for ScriptRecorder {
    fn run(&self, req: &local_ci::StepRequest) -> anyhow::Result<local_ci::StepExit> {
        let script = req
            .argv
            .last()
            .and_then(|p| std::fs::read_to_string(p).ok())
            .unwrap_or_default();
        self.0.lock().unwrap().push(script);
        Ok(local_ci::StepExit {
            exit: Exit::Code(0),
            run_secs: 0.,
            queue_wait_secs: None,
        })
    }
}

#[test]
fn a_pinned_plan_with_local_actions_and_calls_is_verified_and_run_as_planned() {
    let wf = "on: push\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: ./.github/actions/hello\n        with:\n          who: pinned\n  call:\n    uses: ./.github/workflows/called.yml\n";
    let f = Fixture::new(wf);
    std::fs::create_dir_all(f.root.join(".github/actions/hello")).unwrap();
    std::fs::write(
        f.root.join(".github/actions/hello/action.yml"),
        "inputs:\n  who: {}\nruns:\n  using: composite\n  steps:\n    - shell: bash\n      run: echo hello-${{ inputs.who }}\n",
    )
    .unwrap();
    std::fs::write(
        f.root.join(".github/workflows/called.yml"),
        "on: workflow_call\njobs:\n  b:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo called\n",
    )
    .unwrap();
    let m = f.capture();
    let p = build(&f.store, &m, &options()).unwrap();
    let ci = p
        .workflows
        .iter()
        .find(|w| w.file.ends_with("ci.yml"))
        .unwrap();
    let ids: Vec<&str> = ci.jobs.iter().map(|j| j.id.as_str()).collect();
    assert_eq!(ids, ["a", "call--b", "call"]);
    assert_eq!(ci.jobs[0].steps.len(), 1);
    assert_eq!(ci.jobs[0].steps[0].frames.len(), 1);
    let input = PinnedExecution::new(&p, &m, &f.store).unwrap();
    // the worker reads the same files and gets the same jobs
    let record = input.evaluation_source().unwrap();
    input.verify_evaluation_source(record.record()).unwrap();
    let task = p
        .tasks
        .iter()
        .find(|t| t.jobs.iter().any(|j| j == "a"))
        .unwrap();
    let workspace = input.materialize_workspace(ws(&f, "attempt")).unwrap();
    let rec = Arc::new(ScriptRecorder::default());
    let mut o = opts(&f, Arc::new(Recorder::default()));
    o.executor = Some(rec.clone());
    let result = execute_pinned_task(
        &f.ctx,
        &input,
        &task.id,
        &Default::default(),
        None,
        &workspace,
        o,
        &RefusePinnedForks,
    )
    .unwrap();
    assert!(!result.jobs.is_empty());
    let scripts = rec.0.lock().unwrap().clone();
    assert!(
        scripts.iter().any(|s| s.contains("echo hello-pinned")),
        "{scripts:?}"
    );
    // a changed action is a changed plan: the recorded source no longer verifies
    std::fs::write(
        f.root.join(".github/actions/hello/action.yml"),
        "runs:\n  using: composite\n  steps:\n    - shell: bash\n      run: echo changed\n",
    )
    .unwrap();
    let m2 = f.capture();
    assert_ne!(m2.manifest_digest, m.manifest_digest);
    let p2 = build(&f.store, &m2, &options()).unwrap();
    assert_ne!(p2.digest, p.digest);
}
