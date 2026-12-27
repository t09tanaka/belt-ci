//! Execute an individual frozen task from immutable captured input.
use crate::{
    context::ExecContext,
    exec::{Opts, Runner, Workspace},
    frozen::FrozenPlan,
    setup::{PreparedReceipt, PreparedSetup, SetupRecipe, TemplateContext, TemplateKey},
    source::{ObjectStore, SourceManifest},
    task::{TaskInputs, TaskResult},
};
use anyhow::{bail, Context, Result};
mod evaluation;
pub(crate) use evaluation::GitWorkflowReader;
pub use evaluation::{
    git_evaluation_source, verify_git_evaluation_source, EvaluationBinding, EvaluationSource,
    JobScheduling, VerifiedEvaluationSource, WorkflowScheduling,
};
mod receipt;
pub use receipt::{AttemptBinding, PrivateReceiptDirectory};
use std::path::Path;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
static WORKSPACE_SEQUENCE: AtomicUsize = AtomicUsize::new(0);

fn new_namespace() -> Result<String> {
    let nonce = tempfile::Builder::new().prefix("pinned-").tempdir()?;
    Ok(format!(
        "{}-{}-{}",
        nonce
            .path()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .to_ascii_lowercase(),
        std::process::id(),
        WORKSPACE_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ))
}

/// Host-owned independent matrix workspaces. Implementations restore secrets
/// separately, preserve validated setup contents, and remove only owned children.
/// They must never clone a live caller checkout or share mutable installs.
pub trait PinnedWorkspaceProvider: Sync {
    fn fork(&self, parent: &Path, child: &Path) -> Result<()>;
    fn remove(&self, child: &Path) -> Result<()>;
}

/// An owned source materialization. Its root cannot be retargeted through this API.
/// Hosts may restore secrets only after materialization, before executing setup.
pub struct PinnedWorkspace {
    workspace: Workspace,
    plan_digest: String,
    root: std::path::PathBuf,
    /// Recorded in receipts, never compared: `st_dev` is assigned again at
    /// each boot.
    device: u64,
    inode: u64,
    pub(crate) namespace: String,
    pub(crate) sequence: Arc<AtomicUsize>,
    unverified: Vec<crate::source::RelPath>,
}

/// What a host placed in a workspace before binding it, and so asks
/// [`PinnedExecution::verify_workspace_with_overlay`] not to compare with the
/// captured source. Paths are relative to the workspace root.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkspaceOverlay {
    /// Files or directories: the output of a prepared setup, dependency
    /// directories copied in. Everything below a directory is left out.
    pub paths: Vec<crate::source::RelPath>,
    /// Restored secret files. Each must be one the manifest declares.
    pub secret_files: Vec<crate::source::RelPath>,
}

impl PinnedWorkspace {
    pub fn workspace(&self) -> &Workspace {
        &self.workspace
    }
    /// The paths that were left out when this workspace was verified, sorted:
    /// what [`WorkspaceOverlay`] declared. Empty for a workspace that was
    /// materialized, verified whole, or restored from a receipt.
    pub fn unverified_paths(&self) -> &[crate::source::RelPath] {
        &self.unverified
    }
    pub(crate) fn validate(&self, input: &PinnedExecution<'_>) -> Result<()> {
        use std::os::unix::fs::MetadataExt;
        let root = std::fs::canonicalize(&self.workspace.root)?;
        let metadata = std::fs::metadata(&root)?;
        if self.plan_digest != input.plan.digest
            || root != self.root
            || metadata.ino() != self.inode
        {
            bail!("captured workspace binding mismatch");
        }
        Ok(())
    }
}

/// Capability binding a frozen plan to its verified captured source objects.
pub struct PinnedExecution<'a> {
    pub(crate) plan: &'a FrozenPlan,
    manifest: &'a SourceManifest,
    store: &'a ObjectStore,
    pub(crate) actions_cache: Option<crate::action_cache::Settings>,
    pub(crate) build_cache: Option<crate::build_cache::Settings>,
    pub(crate) node_cache: Option<crate::build_cache::Settings>,
    pub(crate) job_threads: Option<usize>,
}
impl<'a> PinnedExecution<'a> {
    /// Run the `actions/cache` steps of the jobs for real with these settings
    /// (see [`crate::action_cache`]); without them they are skipped. The
    /// caller names the scope: it must tell repositories apart.
    pub fn with_actions_cache(mut self, settings: Option<crate::action_cache::Settings>) -> Self {
        self.actions_cache = settings;
        self
    }

    /// Restore and save the `target/` of the Rust jobs with these settings
    /// (see [`crate::build_cache`]); without them the jobs build from
    /// scratch. The caller names the repository in the settings
    /// ([`crate::build_cache::Settings::for_repo`]): it must tell repositories
    /// apart.
    pub fn with_build_cache(mut self, settings: Option<crate::build_cache::Settings>) -> Self {
        self.build_cache = settings;
        self
    }

    /// Restore and save the `node_modules` of the install steps with these
    /// settings (see [`crate::node_cache`]); without them the installs run as
    /// they are. The caller names the repository in the settings
    /// ([`crate::build_cache::Settings::for_repo`]): it must tell repositories
    /// apart.
    pub fn with_node_cache(mut self, settings: Option<crate::build_cache::Settings>) -> Self {
        self.node_cache = settings;
        self
    }

    /// Give each job this many threads: the variables in
    /// [`crate::cpu::JOB_THREAD_ENV`] (unless the caller, the workflow, the
    /// job or the step sets them) and the weight of its steps. `None` leaves
    /// the jobs alone.
    pub fn with_job_threads(mut self, threads: Option<usize>) -> Self {
        self.job_threads = threads;
        self
    }

    pub fn new(
        plan: &'a FrozenPlan,
        manifest: &'a SourceManifest,
        store: &'a ObjectStore,
    ) -> Result<Self> {
        let input = Self {
            plan,
            manifest,
            store,
            actions_cache: None,
            build_cache: None,
            node_cache: None,
            job_threads: None,
        };
        input.validate_binding(plan)?;
        crate::source::check_manifest_digest(manifest)?;
        crate::source::check_materialization_graph(store, manifest)?;
        Ok(input)
    }
    /// Materialize into a fresh host-owned root. No secret files are restored.
    /// Root ownership and lifecycle remain with the host; setup mutations are
    /// allowed, but replacing the root directory invalidates this capability.
    pub fn materialize_workspace(&self, workspace: Workspace) -> Result<PinnedWorkspace> {
        self.validate(self.plan)?;
        if !matches!(
            self.manifest.source_kind,
            crate::source::SourceKind::Directory
        ) {
            bail!("Git source requires source-aware Git materialization");
        }
        if workspace.root.exists() {
            bail!("captured workspace root must be fresh")
        }
        use std::os::unix::fs::DirBuilderExt;
        if let Some(parent) = workspace.root.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&workspace.root)?;
        crate::source::materialize_from(self.store, self.manifest, &workspace.root)?;
        self.bind_verified_workspace(workspace)
    }

    /// Bind a workspace provided by the trusted host lifecycle, before secrets
    /// or setup. HEAD/index semantics come from the source kind, not a caller
    /// assertion: worktree captures preserve original HEAD and captured index.
    pub fn verify_workspace(
        &self,
        ctx: &ExecContext,
        workspace: Workspace,
    ) -> Result<PinnedWorkspace> {
        self.validate(self.plan)?;
        crate::source::verify_materialized_from(self.store, self.manifest, &workspace.root)?;
        self.verify_git(ctx, &workspace.root, false)?;
        self.bind_verified_workspace(workspace)
    }

    /// [`Self::verify_workspace`] for a workspace the host has already put
    /// secrets, setup output or dependencies into. Only what `overlay`
    /// declares, and what lies below it, is left out; every other byte must
    /// match the captured source, and the Git HEAD and index are checked as
    /// before. The declared paths are refused when they are not normalized
    /// relative paths, are or lead through a symbolic link, touch a submodule,
    /// or name a secret file the manifest does not declare. The bound
    /// workspace records them ([`PinnedWorkspace::unverified_paths`]).
    ///
    /// The content of the declared paths is the host's word: nothing here
    /// checks it, and steps run with it.
    pub fn verify_workspace_with_overlay(
        &self,
        ctx: &ExecContext,
        workspace: Workspace,
        overlay: &WorkspaceOverlay,
    ) -> Result<PinnedWorkspace> {
        self.validate(self.plan)?;
        let unverified = crate::source::check_unverified_paths(
            self.manifest,
            &workspace.root,
            &overlay.paths,
            &overlay.secret_files,
        )?;
        crate::source::verify_materialized_except(
            self.store,
            self.manifest,
            &workspace.root,
            &unverified,
        )?;
        self.verify_git(ctx, &workspace.root, false)?;
        let mut bound = self.bind_verified_workspace(workspace)?;
        bound.unverified = unverified;
        Ok(bound)
    }

    /// SDK-owned legacy Git materialization: HEAD is the execution commit and
    /// the index is its tree, matching ordinary local-ci worktree execution.
    /// `workspace.repo_root` must already contain the imported captured commit.
    pub fn materialize_git_workspace(
        &self,
        ctx: &ExecContext,
        workspace: Workspace,
    ) -> Result<PinnedWorkspace> {
        self.validate(self.plan)?;
        if matches!(
            self.manifest.source_kind,
            crate::source::SourceKind::Directory
        ) {
            bail!("directory source has no Git materialization");
        }
        if std::fs::symlink_metadata(&workspace.root).is_ok() {
            bail!("captured workspace root must be fresh");
        }
        crate::source::add_worktree(
            ctx,
            self.store,
            &workspace.repo_root,
            &workspace.root,
            self.manifest,
        )?;
        crate::source::verify_materialized_from(self.store, self.manifest, &workspace.root)?;
        self.verify_git(ctx, &workspace.root, true)?;
        self.bind_verified_workspace(workspace)
    }

    fn verify_git(&self, ctx: &ExecContext, root: &Path, execution_snapshot: bool) -> Result<()> {
        use crate::source::SourceKind;
        let m = self.manifest;
        if matches!(m.source_kind, SourceKind::Directory) {
            if std::fs::symlink_metadata(root.join(".git")).is_ok() {
                bail!("directory input cannot claim a Git checkout");
            }
            return Ok(());
        }
        let oid = |value: Option<&str>| -> Result<String> {
            let value = value.context("captured Git source lacks required HEAD/index identity")?;
            if value.len() != 40 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                bail!("invalid captured Git object identity");
            }
            Ok(value.to_string())
        };
        let head = if execution_snapshot || matches!(m.source_kind, SourceKind::Commit) {
            oid(m.execution_commit.as_deref())?
        } else {
            oid(m.original_head.as_deref())?
        };
        let tree = if execution_snapshot || matches!(m.source_kind, SourceKind::Commit) {
            format!("{head}^{{tree}}")
        } else {
            oid(m.index_tree.as_deref())?
        };
        if std::fs::canonicalize(crate::git::toplevel(ctx, root)?)? != std::fs::canonicalize(root)?
            || crate::git::git(ctx, root, &["rev-parse", "--verify", "HEAD"])? != head
        {
            bail!("captured workspace Git HEAD/root mismatch");
        }
        crate::git::git(
            ctx,
            root,
            &["diff-index", "--cached", "--quiet", &tree, "--"],
        )?;
        Ok(())
    }

    fn bind_verified_workspace(&self, mut workspace: Workspace) -> Result<PinnedWorkspace> {
        use std::os::unix::fs::MetadataExt;
        let root = std::fs::canonicalize(&workspace.root)?;
        let metadata = std::fs::metadata(&root)?;
        if !metadata.is_dir() {
            bail!("captured workspace root is not a directory");
        }
        if [
            &workspace.root,
            &workspace.repo_root,
            &workspace.run_dir,
            &workspace.tools,
            &workspace.lock_file,
            &workspace.shared_locks,
        ]
        .iter()
        .any(|path| !path.is_absolute())
            || workspace
                .repository_lock
                .as_ref()
                .is_some_and(|path| !path.is_absolute())
        {
            bail!("captured workspace paths must be absolute");
        }
        let namespace = new_namespace()?;
        workspace.tools = workspace.tools.join(&namespace);
        Ok(PinnedWorkspace {
            namespace,
            sequence: Arc::new(AtomicUsize::new(0)),
            workspace,
            plan_digest: self.plan.digest.clone(),
            root,
            device: metadata.dev(),
            inode: metadata.ino(),
            unverified: vec![],
        })
    }

    pub(crate) fn validate(&self, plan: &FrozenPlan) -> Result<()> {
        plan.verify()?;
        if plan.digest != self.plan.digest {
            bail!("captured execution plan mismatch");
        }
        Ok(())
    }

    fn validate_binding(&self, plan: &FrozenPlan) -> Result<()> {
        self.validate(plan)?;
        let Some(p) = &plan.source.pinned else {
            bail!("captured execution requires a pinned plan")
        };
        let m = self.manifest;
        if plan.digest != self.plan.digest
            || plan.source.source_id != m.source_id
            || p.manifest_digest != m.manifest_digest
            || p.kind != m.source_kind
            || p.repository_id != m.repository_id
            || p.cwd_relative != m.cwd_relative
            || plan.source.execution_commit != m.execution_commit
            || plan.source.base != m.base
            || plan.branch != m.branch
            || m.secret_files
                .iter()
                .any(|s| m.object_manifest.entries.iter().any(|e| e.path == s.path))
        {
            bail!("captured execution identity mismatch");
        }
        // Blob/tree verification belongs to actual materialization, once per root.
        Ok(())
    }
}

/// Refuse nested workspaces unless a host supplies an explicit lifecycle.
/// This also prevents accidental secret-bearing recursive copies.
pub struct RefusePinnedForks;
impl PinnedWorkspaceProvider for RefusePinnedForks {
    fn fork(&self, _: &Path, _: &Path) -> Result<()> {
        bail!("captured matrix fork requires a host workspace and secret provider")
    }
    fn remove(&self, _: &Path) -> Result<()> {
        Ok(())
    }
}

pub fn execute_pinned_setup(
    ctx: &ExecContext,
    input: &PinnedExecution<'_>,
    recipe: &SetupRecipe,
    key: &TemplateKey,
    ws: &PinnedWorkspace,
    opts: Opts,
    workspaces: &dyn PinnedWorkspaceProvider,
) -> Result<PreparedSetup> {
    input.validate(input.plan)?;
    ws.validate(input)?;
    crate::wire::check_version("setup recipe", recipe.schema_version)?;
    if crate::setup::derive_setup_recipe(input.plan, &recipe.task)? != *recipe {
        bail!("setup recipe does not belong to the frozen plan");
    }
    let runner = Runner::new_pinned(ctx, input, ws, opts, workspaces)?;
    let result = (|| {
        runner.prepare_tools()?;
        runner.run_recipe(recipe, key.digest())
    })();
    ctx.cancel.remove_containers(ctx);
    result
}

#[allow(clippy::too_many_arguments)]
pub fn execute_pinned_task(
    ctx: &ExecContext,
    input: &PinnedExecution<'_>,
    task_id: &str,
    inputs: &TaskInputs,
    prepared: Option<(&PreparedReceipt, &TemplateContext)>,
    ws: &PinnedWorkspace,
    opts: Opts,
    workspaces: &dyn PinnedWorkspaceProvider,
) -> Result<TaskResult> {
    input.validate(input.plan)?;
    ws.validate(input)?;
    let runner = Runner::new_pinned(ctx, input, ws, opts, workspaces)?;
    crate::task::execute_with_runner(
        ctx,
        input.plan,
        task_id,
        inputs,
        prepared,
        ws.workspace(),
        runner,
    )
}

/// Execute only a recomputed member of the original captured dynamic task.
/// Host must bind dispatch/inputs/facts to its committed readiness/attempt.
#[allow(clippy::too_many_arguments)]
pub fn execute_pinned_dispatch(
    ctx: &ExecContext,
    input: &PinnedExecution<'_>,
    dispatch: &crate::driver::DerivedDispatch,
    inputs: &TaskInputs,
    facts: &crate::driver::PortableFacts,
    prepared: Option<(&PreparedReceipt, &TemplateContext)>,
    ws: &PinnedWorkspace,
    opts: Opts,
    workspaces: &dyn PinnedWorkspaceProvider,
) -> Result<TaskResult> {
    input.validate(input.plan)?;
    ws.validate(input)?;
    let source = input.evaluation_source()?;
    let selection =
        crate::driver::dispatch::validate(input.plan, &source, facts, dispatch, inputs)?;
    let task = selection.task.clone();
    let runner = Runner::new_pinned(ctx, input, ws, opts, workspaces)?
        .select_derived(selection, facts.clone());
    crate::task::execute_resolved_with_runner(ctx, &task, inputs, prepared, ws.workspace(), runner)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retained_proof_rejects_public_runner_plan_retargeting_at_every_entry() {
        let area = tempfile::tempdir().unwrap();
        let source = area.path().join("source");
        std::fs::create_dir_all(source.join(".github/workflows")).unwrap();
        std::fs::write(
            source.join(".github/workflows/ci.yml"),
            "on: push\njobs:\n  test:\n    runs-on: x\n    steps:\n      - run: npm ci\n",
        )
        .unwrap();
        let store = ObjectStore::open(area.path().join("store")).unwrap();
        let ctx = ExecContext::new(Default::default());
        let manifest = crate::source::capture_directory(
            &ctx,
            &source,
            &crate::source::CaptureOptions {
                store: Some(store.root().into()),
                ..Default::default()
            },
        )
        .unwrap()
        .manifest;
        let plan = crate::build_frozen_plan_from_source(
            &store,
            &manifest,
            &crate::PinnedPlanOptions {
                filters: crate::frozen::Filters {
                    all: false,
                    include_disabled: true,
                    workflows_dirs: vec![],
                    workflows: vec![],
                    jobs: vec![],
                },
                workflow_dirs_override: None,
                disabled: vec![],
                base_branch: None,
                changed_files: None,
            },
        )
        .unwrap();
        let input = PinnedExecution::new(&plan, &manifest, &store).unwrap();
        let workspace = input
            .materialize_workspace(Workspace {
                root: area.path().join("root"),
                repo_root: area.path().join("no-repo"),
                run_dir: area.path().join("run"),
                tools: area.path().join("tools"),
                lock_file: area.path().join("lock"),
                shared_locks: area.path().to_path_buf(),
                repository_lock: None,
            })
            .unwrap();
        let mut legacy = plan.clone();
        legacy.schema_version = 6;
        legacy.source.pinned = None;
        legacy.source.execution_commit = Some("a".repeat(40));
        legacy.source.base = Some("main".into());
        let opts = Opts {
            parallel: 1,
            traffic_controller: None,
            executor: None,
            portool: None,
            containers: 1,
            job_timeout_min: 1.,
            keep: false,
            trash: area.path().join("trash"),
            all_os_legs: false,
            container_labels: Vec::new(),
        };
        let provider = RefusePinnedForks;
        let mut runner = Runner::new_pinned(&ctx, &input, &workspace, opts, &provider).unwrap();
        runner.fp = &legacy;
        let recipe = crate::setup::derive_setup_recipe(&plan, &plan.tasks[0].id).unwrap();
        assert!(runner.prepare_tools().is_err());
        assert!(runner.run_recipe(&recipe, "key").is_err());
        assert!(runner.run_units().is_err());
        assert!(runner.release_ports(&workspace.workspace().root).is_err());
        assert!(runner
            .run_task(
                &workspace.workspace().root,
                &plan.tasks[0],
                &Default::default(),
                None,
                true,
                false,
                false
            )
            .is_err());
        assert!(!workspace.workspace().tools.exists());
    }
    #[test]
    fn replaced_workspace_at_final_cleanup_retains_actual_result_and_port_reference() {
        struct ReplaceRoot;
        impl crate::StepExecutor for ReplaceRoot {
            fn run(&self, req: &crate::StepRequest) -> Result<crate::StepExit> {
                std::fs::rename(&req.cwd, req.cwd.with_extension("original"))?;
                std::fs::create_dir(&req.cwd)?;
                Ok(crate::StepExit {
                    exit: crate::exec::Exit::Code(0),
                    run_secs: 0.,
                    queue_wait_secs: None,
                })
            }
        }
        let area = tempfile::tempdir().unwrap();
        let source = area.path().join("source");
        std::fs::create_dir_all(source.join(".github/workflows")).unwrap();
        std::fs::write(
            source.join(".github/workflows/ci.yml"),
            "on: push\njobs:\n  test:\n    runs-on: x\n    steps:\n      - run: echo completed\n",
        )
        .unwrap();
        let store = ObjectStore::open(area.path().join("store")).unwrap();
        let ctx = ExecContext::new(Default::default());
        let manifest = crate::source::capture_directory(
            &ctx,
            &source,
            &crate::source::CaptureOptions {
                store: Some(store.root().into()),
                ..Default::default()
            },
        )
        .unwrap()
        .manifest;
        let plan = crate::build_frozen_plan_from_source(
            &store,
            &manifest,
            &crate::PinnedPlanOptions {
                filters: crate::frozen::Filters {
                    all: false,
                    include_disabled: true,
                    workflows_dirs: vec![],
                    workflows: vec![],
                    jobs: vec![],
                },
                workflow_dirs_override: None,
                disabled: vec![],
                base_branch: None,
                changed_files: None,
            },
        )
        .unwrap();
        let input = PinnedExecution::new(&plan, &manifest, &store).unwrap();
        let workspace = input
            .materialize_workspace(Workspace {
                root: area.path().join("root"),
                repo_root: area.path().join("no-repo"),
                run_dir: area.path().join("run"),
                tools: area.path().join("tools"),
                lock_file: area.path().join("lock"),
                repository_lock: None,
                shared_locks: area.path().to_path_buf(),
            })
            .unwrap();
        let opts = Opts {
            parallel: 1,
            traffic_controller: None,
            executor: Some(Arc::new(ReplaceRoot)),
            portool: Some(area.path().join("never-invoked-portool")),
            containers: 1,
            job_timeout_min: 1.,
            keep: false,
            trash: area.path().join("trash"),
            all_os_legs: false,
            container_labels: Vec::new(),
        };
        let provider = RefusePinnedForks;
        let runner = Runner::new_pinned(&ctx, &input, &workspace, opts, &provider).unwrap();
        let outcome = crate::task::execute_resolved_outcome(
            &ctx,
            &plan.tasks[0],
            &TaskInputs::default(),
            None,
            workspace.workspace(),
            runner,
        );
        assert_eq!(
            outcome.execution.as_ref().unwrap().outcomes[0].status,
            crate::JobStatus::Success
        );
        assert!(outcome.final_error.is_some());
        assert_eq!(
            outcome.cleanup.pending.port_paths,
            vec![workspace.workspace().root.clone()]
        );
        assert!(
            crate::execution_outcome::retained_result(&outcome.legacy_result().unwrap_err())
                .is_some()
        );
    }
    /// `st_dev` is assigned again at each boot: a workspace and a receipt
    /// that record another one still bind, while another inode does not.
    #[test]
    fn a_changed_device_number_keeps_the_workspace_and_its_receipt() {
        use std::os::unix::fs::DirBuilderExt;
        let area = tempfile::tempdir().unwrap();
        let source = area.path().join("source");
        std::fs::create_dir_all(source.join(".github/workflows")).unwrap();
        std::fs::write(
            source.join(".github/workflows/ci.yml"),
            "on: push\njobs:\n  test:\n    runs-on: x\n    steps:\n      - run: echo a\n",
        )
        .unwrap();
        let store = ObjectStore::open(area.path().join("store")).unwrap();
        let ctx = ExecContext::new(Default::default());
        let manifest = crate::source::capture_directory(
            &ctx,
            &source,
            &crate::source::CaptureOptions {
                store: Some(store.root().into()),
                ..Default::default()
            },
        )
        .unwrap()
        .manifest;
        let plan = crate::build_frozen_plan_from_source(
            &store,
            &manifest,
            &crate::PinnedPlanOptions {
                filters: crate::frozen::Filters {
                    all: false,
                    include_disabled: true,
                    workflows_dirs: vec![],
                    workflows: vec![],
                    jobs: vec![],
                },
                workflow_dirs_override: None,
                disabled: vec![],
                base_branch: None,
                changed_files: None,
            },
        )
        .unwrap();
        let input = PinnedExecution::new(&plan, &manifest, &store).unwrap();
        let mut workspace = input
            .materialize_workspace(Workspace {
                root: area.path().join("root"),
                repo_root: area.path().join("no-repo"),
                run_dir: area.path().join("run"),
                tools: area.path().join("tools"),
                lock_file: area.path().join("lock"),
                shared_locks: area.path().to_path_buf(),
                repository_lock: None,
            })
            .unwrap();
        let state = area.path().join("state");
        for dir in [state.clone(), state.join("a")] {
            std::fs::DirBuilder::new().mode(0o700).create(dir).unwrap();
        }
        let directory = PrivateReceiptDirectory::open(
            &std::fs::File::open(&state).unwrap(),
            std::path::Path::new("a"),
        )
        .unwrap();
        let binding = AttemptBinding {
            attempt: "a".into(),
            generation: 1,
        };
        let device = workspace.device;
        // Written before a restart, with the number of that boot.
        workspace.device = device.wrapping_add(1);
        workspace.validate(&input).unwrap();
        workspace
            .write_receipt(&input, &directory, &binding)
            .unwrap();
        input
            .restore_workspace(workspace.workspace().clone(), &directory, &binding)
            .unwrap();
        workspace.device = device;
        workspace
            .write_receipt(&input, &directory, &binding)
            .unwrap();
        workspace.inode = workspace.inode.wrapping_add(1);
        assert!(workspace.validate(&input).is_err());
        assert!(workspace
            .write_receipt(&input, &directory, &binding)
            .is_err());
    }
}
