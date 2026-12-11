//! Explicit command context shared by submission and read-only commands.
use super::bootstrap::Spec;
use crate::config::{Overlay, ResolvedConfig};
use crate::error::{ApiError, ErrorCode};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Clone)]
pub struct Context {
    pub env: BTreeMap<String, String>,
    pub cwd: PathBuf,
    pub config: ResolvedConfig,
    pub repo_root: Option<PathBuf>,
    pub bootstrap: Spec,
    /// Which workflows and jobs of the project `ci` and `ci plan` take
    /// (`-w`, `-j`, `--include-disabled`, `--workflows-dir`); all by default.
    pub ci_selection: super::planning::Selection,
    existing_resident: bool,
}
impl Context {
    /// Loading never creates configuration, identities, keys or coordinator epochs.
    pub fn load(
        env: BTreeMap<String, String>,
        cwd: PathBuf,
        bootstrap: Spec,
    ) -> Result<Self, ApiError> {
        Self::load_with_overlay(env, cwd, bootstrap, &Overlay::default())
    }
    /// Apply explicit CLI values through the existing configuration resolver.
    pub fn load_with_overlay(
        env: BTreeMap<String, String>,
        cwd: PathBuf,
        bootstrap: Spec,
        overlay: &Overlay,
    ) -> Result<Self, ApiError> {
        if !cwd.is_absolute() {
            return Err(ApiError::new(
                ErrorCode::InvalidInput,
                "command directory must be absolute",
            ));
        }
        let output = std::process::Command::new("git")
            .args(["rev-parse", "--show-toplevel"])
            .current_dir(&cwd)
            .env_clear()
            .envs(&env)
            .env("LC_ALL", "C")
            .output()
            .map_err(|e| ApiError::new(ErrorCode::InvalidInput, format!("Git preflight: {e}")))?;
        let root = if output.status.success() {
            Some(PathBuf::from(
                String::from_utf8(output.stdout)
                    .map_err(|e| ApiError::new(ErrorCode::InvalidInput, e.to_string()))?
                    .strip_suffix('\n')
                    .ok_or_else(|| {
                        ApiError::new(ErrorCode::InvalidInput, "Git root response missing newline")
                    })?,
            ))
        } else if not_a_repository(output.status.code(), &output.stderr) {
            None
        } else {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let stderr = stderr.trim();
            return Err(ApiError::new(
                ErrorCode::InvalidInput,
                if stderr.is_empty() {
                    format!(
                        "cannot determine the source repository; Git preflight failed ({})",
                        output.status
                    )
                } else {
                    format!(
                        "cannot determine the source repository; Git preflight failed: {stderr}"
                    )
                },
            ));
        };
        // Directory snapshots have project configuration too. Keep their
        // source identity non-Git, but resolve policy from the capture root.
        let project = root.as_deref().unwrap_or(&cwd);
        let config = crate::config::load::load(&env, Some(project), overlay)
            .map_err(|e| ApiError::new(ErrorCode::InvalidInput, e.to_string()))?;
        Ok(Self {
            ci_selection: Default::default(),
            existing_resident: false,
            env,
            cwd,
            config,
            repo_root: root,
            bootstrap,
        })
    }
    pub fn discover(env: BTreeMap<String, String>, cwd: PathBuf) -> Result<Self, ApiError> {
        let spec = runtime_spec(&env)?;
        Self::load(env, cwd, spec)
    }
    /// Estimate tolerates unavailable Git; absent identity remains unknown.
    /// Configuration and bootstrap are read without creating any state.
    pub fn discover_estimate(
        env: BTreeMap<String, String>,
        cwd: PathBuf,
    ) -> Result<Self, ApiError> {
        let invalid = |e: String| ApiError::new(ErrorCode::InvalidInput, e);
        if !cwd.is_absolute() {
            return Err(invalid("command directory must be absolute".into()));
        }
        let file =
            crate::config::paths::user_config_path(&env).map_err(|e| invalid(e.to_string()))?;
        let input = file
            .parent()
            .expect("config parent")
            .join("coordinator.json");
        let bootstrap = super::bootstrap::read_input(&input).map_err(|e| invalid(e.to_string()))?;
        let repo_root = std::process::Command::new("git")
            .args(["rev-parse", "--show-toplevel"])
            .current_dir(&cwd)
            .env_clear()
            .envs(&env)
            .env("LC_ALL", "C")
            .output()
            .ok()
            .filter(|o| o.status.success())
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .and_then(|s| s.strip_suffix('\n').map(PathBuf::from));
        let config = crate::config::load::load(
            &env,
            Some(repo_root.as_deref().unwrap_or(&cwd)),
            &Overlay::default(),
        )
        .map_err(|e| invalid(e.to_string()))?;
        Ok(Self {
            ci_selection: Default::default(),
            existing_resident: false,
            env,
            cwd,
            config,
            repo_root,
            bootstrap,
        })
    }
    pub fn state_dir(&self) -> &Path {
        &self.bootstrap.state_dir
    }
    pub async fn readonly(&self) -> Result<super::query::Reader, super::query::Error> {
        super::query::Reader::open(self.bootstrap.clone()).await
    }
    /// Foreground exec and submit must not relaunch a resident that exited
    /// between mode selection and durable submission.
    pub(crate) fn require_existing_resident(mut self) -> Self {
        self.existing_resident = true;
        self
    }
    pub async fn owner(&self) -> anyhow::Result<super::resident::Client> {
        if self.existing_resident {
            return super::bootstrap::load_client(&self.bootstrap);
        }
        super::bootstrap::ensure(self.bootstrap.clone()).await
    }
}

/// Discover only authenticated runtime input; metadata/control do not need Git or project config.
pub fn runtime_spec(env: &BTreeMap<String, String>) -> Result<Spec, ApiError> {
    let file = crate::config::paths::user_config_path(env)
        .map_err(|e| ApiError::new(ErrorCode::InvalidInput, e.to_string()))?;
    let input = file
        .parent()
        .expect("configuration parent")
        .join("coordinator.json");
    if !input
        .try_exists()
        .map_err(|e| ApiError::new(ErrorCode::InvalidInput, e.to_string()))?
    {
        return Err(ApiError::new(
            ErrorCode::NotFound,
            "coordinator is not initialized; run belt init",
        ));
    }
    let spec = super::bootstrap::read_input(&input).map_err(|e| {
        ApiError::new(
            if super::init::is_unconfirmed(&e) {
                ErrorCode::CommunicationUnknown
            } else {
                ErrorCode::InvalidInput
            },
            e.to_string(),
        )
    })?;
    Ok(spec)
}

/// Did `git rev-parse` fail only because the directory is in no repository?
/// Git says so with exit status 128 and a `fatal: not a git repository (or any ...` line (a bad `GIT_DIR` says `not a git repository: <path>` and is an error);
/// what follows it differs by version and mount (`(or any of the parent
/// directories)`, `(or any parent up to mount point /)`), so only the lead is
/// matched. The caller runs git with `LC_ALL=C`.
fn not_a_repository(code: Option<i32>, stderr: &[u8]) -> bool {
    code == Some(128)
        && String::from_utf8_lossy(stderr)
            .lines()
            .any(|line| line.starts_with("fatal: not a git repository (or any"))
}

#[cfg(test)]
mod not_a_repository_tests {
    use super::not_a_repository;

    #[test]
    fn both_wordings_and_only_with_status_128() {
        let parents = b"fatal: not a git repository (or any of the parent directories): .git\n";
        let mount = b"fatal: not a git repository (or any parent up to mount point /)\nStopping at filesystem boundary (GIT_DISCOVERY_ACROSS_FILESYSTEM not set).\n";
        assert!(not_a_repository(Some(128), parents));
        assert!(not_a_repository(Some(128), mount));
        assert!(!not_a_repository(Some(1), parents));
        assert!(!not_a_repository(None, parents));
        assert!(!not_a_repository(
            Some(128),
            b"fatal: detected dubious ownership in repository at '/x'\n"
        ));
        assert!(!not_a_repository(
            Some(128),
            b"fatal: not a git repository: '/x/absent-git-dir'\n"
        ));
    }
}
