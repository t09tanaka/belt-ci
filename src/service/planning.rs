//! Private, owned planning drafts. No resident, coordinator or demand is opened.
use super::context::Context;
use crate::{
    ci::CiPlan,
    error::{ApiError, ErrorCode},
    ids::RunId,
    source::SourceStore,
};
use local_ci::{frozen::Filters, source::SourceManifest, PinnedPlanOptions};

/// Which workflows and jobs a plan takes, as `local-ci` selects them: only
/// the workflows named (file name or `name:`), only the jobs named and what
/// they need, workflows that are disabled on GitHub too, and more workflow
/// directories. The default takes every workflow the event triggers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Selection {
    pub workflows: Vec<String>,
    pub jobs: Vec<String>,
    pub include_disabled: bool,
    pub workflows_dirs: Vec<String>,
}

impl Selection {
    /// Only part of the plan is taken: a run of it checks only that part.
    pub fn narrowed(&self) -> bool {
        !self.workflows.is_empty() || !self.jobs.is_empty()
    }
}

/// One capture and one exact core plan, retained together for a future executor.
/// Dropping the object removes only its owned private draft, including vault data.
/// There is deliberately no Debug/Serialize implementation for captured inputs.
pub struct Prepared {
    plan: CiPlan,
    manifest: SourceManifest,
    store: SourceStore,
    run: RunId,
    draft: crate::platform::owned_temp::OwnedTemp,
}
impl Prepared {
    pub fn plan(&self) -> &CiPlan {
        &self.plan
    }
    pub fn manifest(&self) -> &SourceManifest {
        &self.manifest
    }
    pub fn source_store(&self) -> &SourceStore {
        &self.store
    }
    pub fn run_id(&self) -> &RunId {
        &self.run
    }
    /// The private directory that holds the captured source.
    pub fn draft_dir(&self) -> &std::path::Path {
        self.draft.path()
    }
    /// Explicit cleanup permits the CLI to report cleanup failure safely.
    pub fn close(self) -> Result<(), ApiError> {
        self.draft
            .close()
            .map_err(|_| failure("cannot remove private planning draft"))
    }
}
const DRAFT_PREFIX: &str = "ci-plan-";
fn failure(message: &'static str) -> ApiError {
    ApiError::new(ErrorCode::InvalidInput, message)
}

// Read only manifest-listed regular configuration blobs. Never reopen the
// original project, follow links or parse a declared secret as configuration.
fn captured_text(
    store: &SourceStore,
    manifest: &SourceManifest,
    path: &str,
) -> Result<Option<String>, ApiError> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    crate::ci::summary::validate_path(path)
        .map_err(|_| failure("captured planning configuration path is invalid"))?;
    if manifest
        .secret_files
        .iter()
        .any(|e| e.path.0 == path.as_bytes())
    {
        return Err(failure(
            "captured planning configuration is unavailable or secret",
        ));
    }
    let Some(entry) = manifest
        .object_manifest
        .entries
        .iter()
        .find(|e| e.path.0 == path.as_bytes())
    else {
        return Ok(None);
    };
    if !matches!(entry.mode, 0o100644 | 0o100755) || entry.size > 1_048_576 {
        return Err(failure(
            "captured planning configuration is unavailable or too large",
        ));
    }
    let verified = store
        .open_blob_verified(&entry.hash)
        .map_err(|_| failure("captured planning configuration is invalid"))?;
    let mut text = String::new();
    verified
        .file
        .take(1_048_577)
        .read_to_string(&mut text)
        .map_err(|_| failure("captured planning configuration is invalid"))?;
    if text.len() > 1_048_576
        || text.len() as u64 != entry.size
        || format!("{:x}", Sha256::digest(text.as_bytes())) != entry.hash
    {
        return Err(failure("captured planning configuration is too large"));
    }
    Ok(Some(text))
}
fn captured_ci_config(
    store: &SourceStore,
    manifest: &SourceManifest,
) -> Result<(Vec<String>, Vec<crate::config::model::ShardPolicy>), ApiError> {
    use crate::config::{self, resolve::Loaded, Inputs, Overlay};
    let project = captured_text(store, manifest, ".belt.toml")?
        .map(|text| {
            config::parse::parse_project(".belt.toml", &text).map(|value| Loaded {
                path: ".belt.toml".into(),
                value,
            })
        })
        .transpose()
        .map_err(|_| failure("captured project configuration is invalid"))?;
    let legacy = captured_text(store, manifest, ".local-ci.toml")?
        .map(|text| config::legacy::from_text(".local-ci.toml", &text))
        .transpose()
        .map_err(|_| failure("captured legacy configuration is invalid"))?;
    let policies = project
        .as_ref()
        .and_then(|p| p.value.ci.as_ref())
        .map(|ci| ci.sharding.clone())
        .unwrap_or_default();
    config::resolve(&Inputs {
        overlay: &Overlay::default(),
        project: project.as_ref(),
        legacy: legacy.as_ref(),
        user: None,
    })
    .map(|resolved| (resolved.workflows_dirs.value, policies))
    .map_err(|_| failure("captured planning configuration is invalid"))
}

/// Read the exact plan currently bound to this run. A run still discovering
/// its tests shows its initial plan; once applied it shows the partition.
pub fn stored(
    spec: &super::bootstrap::Spec,
    run: &RunId,
) -> Result<crate::ci::summary::PlanSummary, ApiError> {
    let ci = CiPlan::from_frozen(stored_frozen(spec, run)?)
        .map_err(|_| failure("stored CI plan cannot be summarized safely"))?;
    Ok(ci.summary().clone())
}

/// The frozen plan [`stored`] summarizes.
pub fn stored_frozen(
    spec: &super::bootstrap::Spec,
    run: &RunId,
) -> Result<local_ci::FrozenPlan, ApiError> {
    let store = super::bootstrap::read_only_store(spec)
        .map_err(|_| failure("coordinator state is unavailable"))?;
    let rows = store.ci_run_tasks(run).map_err(|e| match e {
        // A run that is being pruned (spec 25.3 (b)).
        crate::storage::StorageError::NotFound { .. } => {
            ApiError::new(ErrorCode::NotFound, e.to_string())
        }
        _ => failure("cannot read the stored run"),
    })?;
    let digest = crate::ci::discovery::active_plan(&rows)
        .or_else(|| {
            rows.iter()
                .filter(|r| r.spec.pointer("/ci/task/inputs/belt_discovery").is_none())
                .find_map(|r| {
                    r.spec
                        .pointer("/ci/task/plan_digest")
                        .and_then(|v| v.as_str())
                })
        })
        .ok_or_else(|| ApiError::new(ErrorCode::NotFound, "no stored CI plan for this run"))?;
    let digest =
        crate::ids::Digest::parse(digest).map_err(|_| failure("invalid stored plan digest"))?;
    let bytes = crate::ci::advance::read_plan(&spec.state_dir, &digest)
        .map_err(|_| failure("stored CI plan is unavailable"))?;
    serde_json::from_slice(&bytes).map_err(|_| failure("stored CI plan is invalid"))
}

/// The plan was frozen with `-w` or `-j`: it holds only part of what the
/// event triggers, so a run of it does not speak for the commit.
pub fn frozen_narrowed(plan: &local_ci::FrozenPlan) -> bool {
    !plan.filters.workflows.is_empty() || !plan.filters.jobs.is_empty()
}

/// The short branch name a `git symbolic-ref refs/remotes/origin/HEAD` answer
/// names (`refs/remotes/origin/main` is `main`). Anything else, including the
/// remote itself or an empty name, is not a base branch.
pub(crate) fn base_of_origin_head(answer: &str) -> Option<String> {
    let name = answer
        .trim_end_matches('\n')
        .strip_prefix("refs/remotes/origin/")?;
    (!name.is_empty() && name != "HEAD").then(|| name.to_owned())
}

/// The pull request target branch the plan is evaluated against: the explicit
/// `--base`, else the default branch of the submitting checkout's `origin`.
/// `None` when neither is known; the planner then refuses base-branch
/// filters rather than guessing a branch.
pub fn resolve_base(context: &Context, explicit: Option<&str>) -> Result<Option<String>, ApiError> {
    if let Some(base) = explicit {
        let base = base.trim();
        if base.is_empty() {
            return Err(ApiError::new(
                ErrorCode::InvalidInput,
                "--base needs a branch name",
            ));
        }
        return Ok(Some(base.to_owned()));
    }
    let Some(root) = context.repo_root.as_deref() else {
        return Ok(None);
    };
    let output = std::process::Command::new("git")
        .args(["symbolic-ref", "-q", "refs/remotes/origin/HEAD"])
        .current_dir(root)
        .env_clear()
        .envs(&context.env)
        .env("LC_ALL", "C")
        .output();
    Ok(output
        .ok()
        .filter(|o| o.status.success())
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .and_then(|answer| base_of_origin_head(&answer)))
}

/// Capture once. The core reads only verified objects and owns its secret-free view.
/// Missing filter metadata is rejected by core rather than inferred from live Git.
pub fn prepare(
    context: Context,
    revision: Option<&str>,
    all: bool,
    base: Option<&str>,
) -> Result<Prepared, ApiError> {
    // What a planning that was killed left (spec 25.4 (a)): one `readdir`.
    crate::platform::owned_temp::sweep(context.state_dir(), DRAFT_PREFIX);
    let draft = crate::platform::owned_temp::OwnedTemp::new_in(context.state_dir(), DRAFT_PREFIX)
        .map_err(|_| failure("cannot create private planning draft"))?;
    let run = RunId::generate();
    let captured = super::input::capture_into(&context, &run, revision, base, draft.path())
        .map_err(|error| ApiError::new(error.code, "cannot capture planning source"))?;
    let store = SourceStore::open(draft.path())
        .map_err(|_| failure("captured planning input is unavailable"))?;
    let manifest = super::input::source_manifest_in(draft.path(), &run)
        .map_err(|_| failure("captured planning input is unavailable"))?;
    let (frozen, _) = freeze_selected(
        &store,
        &manifest,
        all,
        base,
        captured.changed_files,
        &context.ci_selection,
    )?;
    let plan = CiPlan::from_frozen(frozen)
        .map_err(|_| failure("captured plan cannot be summarized safely"))?;
    Ok(Prepared {
        plan,
        manifest,
        store,
        run,
        draft,
    })
}

/// [`freeze_selected`] of every workflow and job.
#[cfg(test)]
pub(super) fn freeze_with_policies(
    store: &SourceStore,
    manifest: &SourceManifest,
    all: bool,
    base: Option<&str>,
    changed_files: Option<Vec<String>>,
) -> Result<(local_ci::FrozenPlan, Vec<crate::config::model::ShardPolicy>), ApiError> {
    freeze_selected(
        store,
        manifest,
        all,
        base,
        changed_files,
        &Selection::default(),
    )
}

/// Freeze the plan of a captured source, once: the workflows its own
/// captured configuration selects, read from verified objects only. `ci
/// plan` shows this plan and `ci` runs it.
///
/// `changed_files` are those of the capture ([`crate::source::Captured`]):
/// the source against its merge base with `origin/<base>`. `None` (unknown)
/// makes a `paths` filter refuse the plan rather than guess. `all` ignores
/// the filters, so it plans without them, as before.
///
/// `selection` narrows it to the workflows and jobs named (`-w`, `-j`).
pub(super) fn freeze_selected(
    store: &SourceStore,
    manifest: &SourceManifest,
    all: bool,
    base: Option<&str>,
    changed_files: Option<Vec<String>>,
    selection: &Selection,
) -> Result<(local_ci::FrozenPlan, Vec<crate::config::model::ShardPolicy>), ApiError> {
    let (workflow_dirs, policies) = captured_ci_config(store, manifest)?;

    let options = PinnedPlanOptions {
        workflow_dirs_override: Some(workflow_dirs),
        filters: Filters {
            all,
            include_disabled: all || selection.include_disabled,
            workflows_dirs: selection.workflows_dirs.clone(),
            workflows: selection.workflows.clone(),
            jobs: selection.jobs.clone(),
        },
        disabled: vec![],
        base_branch: base.map(str::to_owned),
        changed_files: changed_files.filter(|_| !all),
    };
    store
        .object_store()
        .and_then(|view| {
            view.with_sdk(|objects| {
                Ok(local_ci::build_frozen_plan_from_source(
                    objects, manifest, &options,
                ))
            })
        })
        .map_err(|_| failure("captured planning input is unavailable"))?
        .map(|plan| (plan, policies))
        .map_err(|error| ApiError::new(ErrorCode::InvalidInput, error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{capture, CaptureParams, SourceRequest};

    #[test]
    fn captured_configuration_verifies_used_bytes_and_never_reads_live_source() {
        let root = crate::test_tmp::tempdir().unwrap();
        let project = root.path().join("project");
        std::fs::create_dir(&project).unwrap();
        let path = ".local-ci.toml";
        std::fs::write(project.join(path), "captured").unwrap();
        let store = SourceStore::open(&root.path().join("state")).unwrap();
        let env = std::env::vars().collect();
        let captured = capture(
            &env,
            &store,
            &SourceRequest::Directory {
                dir: project.clone(),
            },
            &CaptureParams::default(),
        )
        .unwrap();
        let manifest = store
            .manifest(&captured.manifest.ci_source_id)
            .unwrap()
            .unwrap();
        std::fs::write(project.join(path), "live private value").unwrap();
        assert_eq!(
            captured_text(&store, &manifest, path).unwrap().as_deref(),
            Some("captured")
        );
        assert!(captured_text(&store, &manifest, "../.local-ci.toml").is_err());
        assert_eq!(captured_text(&store, &manifest, "absent").unwrap(), None);
        let mut bad = manifest.clone();
        bad.object_manifest.entries[0].size += 1;
        assert!(captured_text(&store, &bad, path).is_err());
        bad = manifest.clone();
        bad.object_manifest.entries[0].mode = 0o120000;
        assert!(captured_text(&store, &bad, path).is_err());
        bad = manifest.clone();
        bad.secret_files.push(local_ci::source::SecretEntry {
            path: local_ci::source::RelPath::new(path),
            hmac: "private hmac".into(),
        });
        assert!(captured_text(&store, &bad, path).is_err());
        let hash = &manifest.object_manifest.entries[0].hash;
        std::fs::write(store.object_store().unwrap().object_path(hash), "corrupt!").unwrap();
        assert!(captured_text(&store, &manifest, path).is_err());
    }
    #[test]
    fn origin_head_answer_names_the_base_branch() {
        let name = |s| base_of_origin_head(s);
        assert_eq!(name("refs/remotes/origin/main\n").as_deref(), Some("main"));
        assert_eq!(
            name("refs/remotes/origin/release/1.x\n").as_deref(),
            Some("release/1.x")
        );
        assert_eq!(
            name("refs/remotes/origin/development").as_deref(),
            Some("development")
        );
        assert_eq!(name("refs/remotes/origin/\n"), None);
        assert_eq!(name("refs/remotes/origin/HEAD\n"), None);
        assert_eq!(name("refs/remotes/upstream/main\n"), None);
        assert_eq!(name("main\n"), None);
        assert_eq!(name(""), None);
    }
    fn git_in(dir: &std::path::Path, args: &[&str]) {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(dir)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .output()
            .unwrap();
        assert!(out.status.success(), "{args:?}: {out:?}");
    }
    fn context_in(dir: &std::path::Path) -> Context {
        let env: std::collections::BTreeMap<String, String> = std::env::vars().collect();
        let spec = crate::service::bootstrap::Spec {
            state_dir: dir.join("state"),
            worker_state_dir: dir.join("worker"),
            worker_id: crate::ids::WorkerId::parse("local").unwrap(),
            cluster_key_path: dir.join("key"),
            executable: "belt".into(),
            env: env.clone(),
            repo_root: None,
            expected_cluster: None,
            managed_service: None,
        };
        Context::load(env, dir.to_path_buf(), spec).unwrap()
    }
    #[test]
    fn base_resolves_from_explicit_value_then_origin_head_else_none() {
        let root = crate::test_tmp::tempdir().unwrap();
        let repo = root.path().join("repo");
        std::fs::create_dir(&repo).unwrap();
        git_in(&repo, &["init", "-q"]);
        let context = context_in(&repo);
        // No origin/HEAD: nothing is invented.
        assert_eq!(resolve_base(&context, None).unwrap(), None);
        git_in(
            &repo,
            &[
                "symbolic-ref",
                "refs/remotes/origin/HEAD",
                "refs/remotes/origin/trunk",
            ],
        );
        assert_eq!(
            resolve_base(&context, None).unwrap().as_deref(),
            Some("trunk")
        );
        assert_eq!(
            resolve_base(&context, Some(" topic ")).unwrap().as_deref(),
            Some("topic")
        );
        assert!(resolve_base(&context, Some("  ")).is_err());
        // Outside a Git checkout there is no origin to ask.
        let plain = root.path().join("plain");
        std::fs::create_dir(&plain).unwrap();
        assert_eq!(resolve_base(&context_in(&plain), None).unwrap(), None);
    }
    #[test]
    fn base_branch_filter_needs_a_base_and_uses_it() {
        let root = crate::test_tmp::tempdir().unwrap();
        let project = root.path().join("project");
        std::fs::create_dir_all(project.join(".github/workflows")).unwrap();
        let workflow = |branch: &str| {
            format!("on:\n  pull_request:\n    branches: ['{branch}']\njobs:\n  check:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo ${{{{ github.base_ref }}}}\n")
        };
        std::fs::write(project.join(".github/workflows/ci.yml"), workflow("main")).unwrap();
        let store = SourceStore::open(&root.path().join("state")).unwrap();
        let captured = capture(
            &std::env::vars().collect(),
            &store,
            &SourceRequest::Directory { dir: project },
            &CaptureParams::default(),
        )
        .unwrap();
        let manifest = store
            .manifest(&captured.manifest.ci_source_id)
            .unwrap()
            .unwrap();
        let refused = freeze_with_policies(&store, &manifest, false, None, None)
            .err()
            .unwrap();
        assert_eq!(refused.code, ErrorCode::InvalidInput);
        let (matching, _) =
            freeze_with_policies(&store, &manifest, false, Some("main"), None).unwrap();
        let (other, _) = freeze_with_policies(&store, &manifest, false, Some("dev"), None).unwrap();
        let jobs =
            |plan: local_ci::FrozenPlan| CiPlan::from_frozen(plan).unwrap().summary().clone();
        assert_ne!(
            serde_json::to_string(&jobs(matching)).unwrap(),
            serde_json::to_string(&jobs(other)).unwrap()
        );
    }
    #[test]
    fn paths_filters_plan_from_the_captured_changes_against_origin_base() {
        let root = crate::test_tmp::tempdir().unwrap();
        let repo = root.path().join("repo");
        for dir in [".github/workflows", "src", "docs"] {
            std::fs::create_dir_all(repo.join(dir)).unwrap();
        }
        let workflow = |filter: &str| {
            format!("on:\n  pull_request:\n    {filter}\njobs:\n  check:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo checked\n")
        };
        for (file, filter) in [
            ("code", "paths-ignore: ['docs/**']"),
            ("docs", "paths: ['docs/**']"),
            ("src", "paths: ['src/**']"),
        ] {
            std::fs::write(
                repo.join(format!(".github/workflows/{file}.yml")),
                workflow(filter),
            )
            .unwrap();
        }
        std::fs::write(repo.join("src/lib.rs"), "one\n").unwrap();
        std::fs::write(repo.join("docs/guide.md"), "one\n").unwrap();
        git_in(&repo, &["init", "-q", "-b", "main"]);
        git_in(&repo, &["config", "user.name", "Fixture"]);
        git_in(&repo, &["config", "user.email", "fixture@example.invalid"]);
        git_in(&repo, &["add", "."]);
        git_in(&repo, &["commit", "-qm", "base"]);
        git_in(&repo, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
        git_in(&repo, &["checkout", "-qb", "topic"]);
        std::fs::write(repo.join("docs/guide.md"), "two\n").unwrap();
        git_in(&repo, &["commit", "-qam", "docs"]);
        // not committed, not even added: a worktree capture still has it
        std::fs::write(repo.join("src/new.rs"), "untracked\n").unwrap();

        let store = SourceStore::open(&root.path().join("state")).unwrap();
        let env = std::env::vars().collect();
        let capture_of = |request: SourceRequest, origin_base: Option<&str>| {
            let params = CaptureParams {
                origin_base: origin_base.map(str::to_string),
                ..Default::default()
            };
            capture(&env, &store, &request, &params).unwrap()
        };
        let plan = |captured: crate::source::Captured, all: bool| {
            let manifest = store
                .manifest(&captured.manifest.ci_source_id)
                .unwrap()
                .unwrap();
            let known = captured.changed_files.clone();
            freeze_with_policies(&store, &manifest, all, Some("main"), captured.changed_files).map(
                |(plan, _)| {
                    // `--all` plans without the changes, as before; otherwise
                    // the plan keeps them and execution takes such a plan.
                    let kept = known.filter(|_| !all);
                    assert_eq!(plan.changed_files, kept.clone().unwrap_or_default());
                    let pinned = plan.source.pinned.as_ref().unwrap();
                    assert_eq!(pinned.changed_files_known, kept.is_some());
                    store
                        .object_store()
                        .unwrap()
                        .with_sdk(|objects| {
                            local_ci::source_execute::PinnedExecution::new(
                                &plan, &manifest, objects,
                            )
                            .map(|_| ())
                        })
                        .unwrap();
                    let mut files: Vec<_> = plan.workflows.into_iter().map(|w| w.file).collect();
                    files.sort();
                    files
                },
            )
        };
        let every = [
            ".github/workflows/code.yml",
            ".github/workflows/docs.yml",
            ".github/workflows/src.yml",
        ];

        // The worktree: the committed and the untracked change both count.
        let worktree = || SourceRequest::Worktree { dir: repo.clone() };
        let captured = capture_of(worktree(), Some("main"));
        assert_eq!(
            captured.changed_files.as_deref(),
            Some(&["docs/guide.md".to_string(), "src/new.rs".to_string()][..])
        );
        assert_eq!(plan(captured, false).unwrap(), every);
        assert_eq!(
            plan(capture_of(worktree(), Some("main")), true).unwrap(),
            every
        );

        // `--ref`: the commit alone, against the same `origin/main`.
        let commit = SourceRequest::Commit {
            dir: repo.clone(),
            rev: "topic".into(),
        };
        let captured = capture_of(commit, Some("main"));
        assert_eq!(
            captured.changed_files.as_deref(),
            Some(&["docs/guide.md".to_string()][..])
        );
        assert_eq!(
            plan(captured, false).unwrap(),
            [".github/workflows/docs.yml"]
        );

        // No `origin/<base>` to diff against: unknown, never empty. The
        // filters refuse the plan, and `--all` still plans everything.
        for origin_base in [None, Some("absent")] {
            let captured = capture_of(worktree(), origin_base);
            assert_eq!(captured.changed_files, None);
            let refused = plan(captured, false).unwrap_err();
            assert!(refused.message.contains("changed files"), "{refused:?}");
            assert_eq!(
                plan(capture_of(worktree(), origin_base), true).unwrap(),
                every
            );
        }

        // An `origin/<base>` with no history in common: unknown too.
        git_in(&repo, &["checkout", "-q", "--orphan", "unrelated"]);
        git_in(&repo, &["commit", "-qm", "unrelated"]);
        git_in(&repo, &["update-ref", "refs/remotes/origin/other", "HEAD"]);
        git_in(&repo, &["checkout", "-q", "topic"]);
        let captured = capture_of(worktree(), Some("other"));
        let recorded = store
            .manifest(&captured.manifest.ci_source_id)
            .unwrap()
            .unwrap();
        assert!(recorded.origin_base.is_some());
        assert_eq!(captured.changed_files, None);
        assert!(plan(captured, false).is_err());
    }
    #[test]
    fn captured_plan_keeps_missing_filter_metadata_typed() {
        let root = crate::test_tmp::tempdir().unwrap();
        let project = root.path().join("project");
        std::fs::create_dir_all(project.join(".github/workflows")).unwrap();
        std::fs::write(project.join(".github/workflows/ci.yml"),
            "on:\n  push:\n    paths: ['src/**']\njobs:\n  check:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo private\n").unwrap();
        let store = SourceStore::open(&root.path().join("state")).unwrap();
        let captured = capture(
            &std::env::vars().collect(),
            &store,
            &SourceRequest::Directory { dir: project },
            &CaptureParams::default(),
        )
        .unwrap();
        let manifest = store
            .manifest(&captured.manifest.ci_source_id)
            .unwrap()
            .unwrap();
        let options = PinnedPlanOptions {
            workflow_dirs_override: None,
            filters: Filters {
                all: false,
                include_disabled: false,
                workflows_dirs: vec![],
                workflows: vec![],
                jobs: vec![],
            },
            disabled: vec![],
            base_branch: None,
            changed_files: None,
        };
        assert!(matches!(
            store
                .object_store()
                .unwrap()
                .with_sdk(|objects| {
                    Ok(local_ci::build_frozen_plan_from_source(
                        objects, &manifest, &options,
                    ))
                })
                .unwrap(),
            Err(local_ci::PinnedPlanError::MissingChangedFiles)
        ));
    }

    /// `-w` and `-j` take the workflows and jobs named (and the jobs these
    /// need), `--workflows-dir` reads another directory too; nothing named
    /// takes everything the event triggers.
    #[test]
    fn a_selection_narrows_the_frozen_plan() {
        let root = crate::test_tmp::tempdir().unwrap();
        let project = root.path().join("project");
        std::fs::create_dir_all(project.join(".github/workflows")).unwrap();
        std::fs::create_dir_all(project.join("extra")).unwrap();
        let job = |name: &str, needs: &str| {
            format!("  {name}:\n    runs-on: ubuntu-latest\n{needs}    steps:\n      - run: echo {name}\n")
        };
        std::fs::write(
            project.join(".github/workflows/ci.yml"),
            format!(
                "name: Main\non: push\njobs:\n{}{}{}",
                job("build", ""),
                job("test", "    needs: build\n"),
                job("lint", "")
            ),
        )
        .unwrap();
        std::fs::write(
            project.join(".github/workflows/docs.yml"),
            format!("on: push\njobs:\n{}", job("docs", "")),
        )
        .unwrap();
        std::fs::write(
            project.join("extra/more.yml"),
            format!("on: push\njobs:\n{}", job("more", "")),
        )
        .unwrap();
        let store = SourceStore::open(&root.path().join("state")).unwrap();
        let captured = capture(
            &std::env::vars().collect(),
            &store,
            &SourceRequest::Directory { dir: project },
            &CaptureParams::default(),
        )
        .unwrap();
        let manifest = store
            .manifest(&captured.manifest.ci_source_id)
            .unwrap()
            .unwrap();
        let jobs = |selection: Selection| {
            let (plan, _) =
                freeze_selected(&store, &manifest, true, None, None, &selection).unwrap();
            let mut jobs: Vec<String> = CiPlan::from_frozen(plan)
                .unwrap()
                .summary()
                .nodes
                .iter()
                .map(|node| node.job.clone())
                .collect();
            jobs.sort();
            jobs
        };
        assert_eq!(
            jobs(Selection::default()),
            ["build", "docs", "lint", "test"]
        );
        let by_name = Selection {
            workflows: vec!["Main".into()],
            ..Default::default()
        };
        assert!(by_name.narrowed());
        assert_eq!(jobs(by_name), ["build", "lint", "test"]);
        let by_file = Selection {
            workflows: vec!["docs.yml".into()],
            ..Default::default()
        };
        assert_eq!(jobs(by_file), ["docs"]);
        let needed = Selection {
            jobs: vec!["test".into()],
            ..Default::default()
        };
        assert_eq!(jobs(needed), ["build", "test"]);
        let extra = Selection {
            workflows_dirs: vec!["./extra/".into()],
            ..Default::default()
        };
        assert!(!extra.narrowed());
        assert_eq!(jobs(extra), ["build", "docs", "lint", "more", "test"]);
        let outside = Selection {
            workflows_dirs: vec!["/elsewhere".into()],
            ..Default::default()
        };
        assert!(freeze_selected(&store, &manifest, true, None, None, &outside).is_err());
        let up = Selection {
            workflows_dirs: vec!["../elsewhere".into()],
            ..Default::default()
        };
        assert!(freeze_selected(&store, &manifest, true, None, None, &up).is_err());
    }
}
