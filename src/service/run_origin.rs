//! Where a run was thrown from: the project, the branch and the member. The
//! submitting command works it out (the resident does not know the caller's
//! directory) and the run keeps it in its `spec_json` under `origin`, for
//! `belt top` to read. It only describes the run and never decides anything.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The longest a recorded value is, in characters.
pub const MAX_CHARS: usize = 128;

/// `project` and `branch` are `None` outside a Git checkout (or where Git
/// does not tell); `host` is the member that threw the run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunOrigin {
    pub project: Option<String>,
    pub branch: Option<String>,
    pub host: Option<String>,
}

impl RunOrigin {
    /// The origin of a run thrown from `cwd` by the member `host`. Git is
    /// run with `env` only; every failure leaves a value `None`.
    pub fn detect(env: &BTreeMap<String, String>, cwd: &Path, host: &str) -> Self {
        let git = |args: &[&str]| git_line(env, cwd, args);
        let project = git(&["config", "--get", "remote.origin.url"])
            .and_then(|url| project_of_url(&url))
            .or_else(|| {
                let common = git(&["rev-parse", "--path-format=absolute", "--git-common-dir"])?;
                project_of_common_dir(Path::new(&common))
            });
        let branch = git(&["symbolic-ref", "--short", "-q", "HEAD"]).or_else(|| {
            // Detached: the directory the checkout is in.
            let top = git(&["rev-parse", "--show-toplevel"])?;
            PathBuf::from(top)
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
        });
        Self {
            project: project.map(|v| clip(&v)),
            branch: branch.map(|v| clip(&v)),
            host: Some(host).filter(|h| !h.is_empty()).map(clip),
        }
    }

    /// The origin of a run `context` throws (Git is asked off the runtime).
    pub async fn of_context(context: &super::context::Context) -> Self {
        let (env, cwd) = (context.env.clone(), context.cwd.clone());
        let host = context.bootstrap.worker_id.to_string();
        let fallback = Self {
            project: None,
            branch: None,
            host: Some(clip(&host)).filter(|h| !h.is_empty()),
        };
        tokio::task::spawn_blocking(move || Self::detect(&env, &cwd, &host))
            .await
            .unwrap_or(fallback)
    }

    /// The `spec_json` of the run.
    pub fn run_spec(origin: Option<&Self>) -> Value {
        match origin {
            Some(origin) => json!({ "origin": origin }),
            None => json!({}),
        }
    }
}

/// The first `MAX_CHARS` characters of `value`.
pub fn clip(value: &str) -> String {
    value.chars().take(MAX_CHARS).collect()
}

/// The last element of a remote URL (`https://host/a/b.git`,
/// `git@host:a/b.git`, `/path/b/`) without `.git`. `None`: nothing is left.
pub fn project_of_url(url: &str) -> Option<String> {
    let url = url.trim().trim_end_matches('/');
    let last = url.rsplit(['/', ':']).next()?;
    let name = last.strip_suffix(".git").unwrap_or(last);
    (!name.is_empty()).then(|| name.to_string())
}

/// The name of the repository a Git common directory (`<repo>/.git`) is in,
/// the same from any worktree of it. A bare repository's own name.
pub fn project_of_common_dir(common: &Path) -> Option<String> {
    let name = |p: &Path| p.file_name().map(|n| n.to_string_lossy().into_owned());
    if common.file_name().is_some_and(|n| n == ".git") {
        name(common.parent()?)
    } else {
        name(common).map(|n| n.strip_suffix(".git").unwrap_or(&n).to_string())
    }
}

fn git_line(env: &BTreeMap<String, String>, cwd: &Path, args: &[&str]) -> Option<String> {
    let out = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env_clear()
        .envs(env)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout)
        .trim_end_matches(['\n', '\r'])
        .to_string();
    (!text.is_empty()).then_some(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn git(dir: &Path, args: &[&str]) {
        let st = Command::new("git")
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(args)
            .current_dir(dir)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_SYSTEM", "/dev/null")
            .status()
            .unwrap();
        assert!(st.success(), "git {args:?}");
    }
    fn env() -> BTreeMap<String, String> {
        let mut env = BTreeMap::new();
        env.insert("PATH".into(), std::env::var("PATH").unwrap());
        env.insert("GIT_CONFIG_GLOBAL".into(), "/dev/null".into());
        env.insert("GIT_CONFIG_SYSTEM".into(), "/dev/null".into());
        env
    }
    fn repo(root: &Path, name: &str) -> PathBuf {
        let dir = root.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        git(&dir, &["init", "-q", "-b", "main"]);
        git(&dir, &["commit", "-q", "--allow-empty", "-m", "one"]);
        dir
    }
    fn scratch() -> Scratch {
        let dir = crate::test_tmp::tempdir().unwrap();
        // macOS reports the real path of /var and friends from Git.
        let path = std::fs::canonicalize(dir.path()).unwrap();
        Scratch(path, dir)
    }
    struct Scratch(PathBuf, #[allow(dead_code)] tempfile::TempDir);

    #[test]
    fn url_forms_give_the_last_element_without_git() {
        for (url, want) in [
            ("https://example.com/a/belt-ci.git", Some("belt-ci")),
            ("https://example.com/a/belt-ci", Some("belt-ci")),
            ("git@example.com:a/belt-ci.git", Some("belt-ci")),
            ("git@example.com:belt-ci.git", Some("belt-ci")),
            ("/srv/git/belt-ci/", Some("belt-ci")),
            ("  ssh://h/x/y.git/\n", Some("y")),
            (".git", None),
            ("", None),
            ("/", None),
        ] {
            assert_eq!(project_of_url(url).as_deref(), want, "{url:?}");
        }
    }

    #[test]
    fn common_dir_names_the_main_repository() {
        assert_eq!(
            project_of_common_dir(Path::new("/w/main-repo/.git")).as_deref(),
            Some("main-repo")
        );
        assert_eq!(
            project_of_common_dir(Path::new("/w/bare.git")).as_deref(),
            Some("bare")
        );
        assert_eq!(project_of_common_dir(Path::new("/")), None);
    }

    #[test]
    fn clip_counts_characters() {
        let long = "あ".repeat(MAX_CHARS + 5);
        assert_eq!(clip(&long).chars().count(), MAX_CHARS);
        assert_eq!(clip("short"), "short");
        let exact = "x".repeat(MAX_CHARS);
        assert_eq!(clip(&exact), exact);
    }

    #[test]
    fn outside_git_only_the_host_is_known() {
        let tmp = scratch();
        let origin = RunOrigin::detect(&env(), &tmp.0, "m1");
        assert_eq!(
            origin,
            RunOrigin {
                project: None,
                branch: None,
                host: Some("m1".into())
            }
        );
    }

    #[test]
    fn a_remote_names_the_project_and_the_branch_is_read() {
        let tmp = scratch();
        let dir = repo(&tmp.0, "checkout-dir");
        git(
            &dir,
            &[
                "remote",
                "add",
                "origin",
                "https://example.com/o/belt-ci.git",
            ],
        );
        git(&dir, &["checkout", "-q", "-b", "feature/x"]);
        let origin = RunOrigin::detect(&env(), &dir, "m1");
        assert_eq!(origin.project.as_deref(), Some("belt-ci"));
        assert_eq!(origin.branch.as_deref(), Some("feature/x"));
        assert_eq!(origin.host.as_deref(), Some("m1"));
    }

    #[test]
    fn without_a_remote_the_repository_directory_names_the_project() {
        let tmp = scratch();
        let dir = repo(&tmp.0, "plain-repo");
        let sub = dir.join("src");
        std::fs::create_dir_all(&sub).unwrap();
        let origin = RunOrigin::detect(&env(), &sub, "m1");
        assert_eq!(origin.project.as_deref(), Some("plain-repo"));
        assert_eq!(origin.branch.as_deref(), Some("main"));
    }

    #[test]
    fn a_detached_head_gives_the_checkout_directory() {
        let tmp = scratch();
        let dir = repo(&tmp.0, "detached-repo");
        git(&dir, &["checkout", "-q", "--detach"]);
        let origin = RunOrigin::detect(&env(), &dir, "m1");
        assert_eq!(origin.branch.as_deref(), Some("detached-repo"));
        assert_eq!(origin.project.as_deref(), Some("detached-repo"));
    }

    #[test]
    fn inside_a_worktree_the_main_repository_names_the_project() {
        let tmp = scratch();
        let dir = repo(&tmp.0, "main-repo");
        let wt = tmp.0.join("elsewhere").join("wt-dir");
        git(
            &dir,
            &["worktree", "add", "-q", "-b", "topic", wt.to_str().unwrap()],
        );
        let origin = RunOrigin::detect(&env(), &wt, "m1");
        assert_eq!(origin.project.as_deref(), Some("main-repo"));
        assert_eq!(origin.branch.as_deref(), Some("topic"));
        // detached in a worktree: the worktree's directory
        git(&wt, &["checkout", "-q", "--detach"]);
        let origin = RunOrigin::detect(&env(), &wt, "m1");
        assert_eq!(origin.project.as_deref(), Some("main-repo"));
        assert_eq!(origin.branch.as_deref(), Some("wt-dir"));
    }

    #[test]
    fn values_are_clipped_and_the_spec_has_the_three_keys() {
        let tmp = scratch();
        let dir = repo(&tmp.0, "clip-repo");
        let long = "b".repeat(200);
        git(&dir, &["checkout", "-q", "-b", &long]);
        let origin = RunOrigin::detect(&env(), &dir, &"h".repeat(300));
        assert_eq!(origin.branch.as_ref().unwrap().len(), MAX_CHARS);
        assert_eq!(origin.host.as_ref().unwrap().len(), MAX_CHARS);
        let spec = RunOrigin::run_spec(Some(&RunOrigin {
            project: None,
            branch: Some("b".into()),
            host: Some("h".into()),
        }));
        assert_eq!(
            spec,
            json!({"origin": {"project": null, "branch": "b", "host": "h"}})
        );
        assert_eq!(RunOrigin::run_spec(None), json!({}));
    }
}
