//! Library calls through `Context::from_env_exact` and the ledger upkeep
//! they exercise: git runs with the context's environment only, `release`
//! drops a project left without worktrees, and the hook advice can be left
//! out of an allocation. No process environment is touched, so these can
//! share one test binary.

use portool::{Context, Released, Worktree};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;

const GIT_ENV: [(&str, &str); 3] = [
    ("GIT_CONFIG_GLOBAL", "/dev/null"),
    ("GIT_CONFIG_SYSTEM", "/dev/null"),
    ("GIT_CONFIG_NOSYSTEM", "1"),
];

fn git(dir: &Path, args: &[&str]) {
    let ok = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .envs(GIT_ENV)
        .status()
        .unwrap()
        .success();
    assert!(ok, "git {args:?}");
}

struct Fixture {
    _tmp: TempDir,
    repo: PathBuf,
    linked: PathBuf,
    state: PathBuf,
    env: Vec<(String, String)>,
}

fn fixture() -> Fixture {
    let tmp = TempDir::new().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let (home, state, config) = (root.join("home"), root.join("state"), root.join("config"));
    let repo = root.join("repo");
    let linked = root.join("linked");
    for d in [&home, &state, &config, &repo] {
        fs::create_dir_all(d).unwrap();
    }
    git(&repo, &["init", "-q", "-b", "main"]);
    fs::write(repo.join("a"), "a\n").unwrap();
    git(&repo, &["add", "."]);
    git(
        &repo,
        &[
            "-c",
            "user.email=t@example.com",
            "-c",
            "user.name=t",
            "commit",
            "-q",
            "-m",
            "i",
        ],
    );
    git(
        &repo,
        &["worktree", "add", "-q", "-b", "f", linked.to_str().unwrap()],
    );
    let mut env: Vec<(String, String)> = GIT_ENV
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    env.push(("HOME".into(), home.display().to_string()));
    env.push(("XDG_STATE_HOME".into(), state.display().to_string()));
    env.push(("XDG_CONFIG_HOME".into(), config.display().to_string()));
    env.push((
        "PATH".into(),
        std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".into()),
    ));
    Fixture {
        _tmp: tmp,
        repo,
        linked,
        state,
        env,
    }
}

fn projects(state: &Path) -> serde_json::Map<String, serde_json::Value> {
    let text = fs::read_to_string(state.join("portool/registry.json")).unwrap();
    let json: serde_json::Value = serde_json::from_str(&text).unwrap();
    json["projects"].as_object().unwrap().clone()
}

fn worktree_count(projects: &serde_json::Map<String, serde_json::Value>) -> usize {
    projects
        .values()
        .map(|p| p["worktrees"].as_object().unwrap().len())
        .sum()
}

#[test]
fn release_drops_a_project_only_when_its_last_worktree_goes() {
    let f = fixture();
    let ctx = Context::from_env_exact(f.env.clone());
    let main = Worktree::open_in(&ctx, &f.repo).unwrap();
    let linked = Worktree::open_in(&ctx, &f.linked).unwrap();
    main.allocate().unwrap();
    linked.allocate().unwrap();
    let all = projects(&f.state);
    assert_eq!(all.len(), 1, "both worktrees belong to one project");
    assert_eq!(worktree_count(&all), 2);

    assert_eq!(linked.release().unwrap().released, Released::Freed);
    let kept = projects(&f.state);
    assert_eq!(kept.len(), 1, "a project with a worktree left stays");
    assert_eq!(worktree_count(&kept), 1);

    assert_eq!(main.release().unwrap().released, Released::Freed);
    assert!(
        projects(&f.state).is_empty(),
        "the emptied project is removed with its last worktree"
    );
    assert_eq!(
        main.release().unwrap().released,
        Released::NothingToRelease,
        "releasing again is still a no-op"
    );

    // The next allocation makes the project entry again.
    main.allocate().unwrap();
    assert_eq!(projects(&f.state).len(), 1);
}

#[test]
fn the_hook_advice_can_be_left_out_and_nothing_else_changes() {
    let f = fixture();
    let ctx = Context::from_env_exact(f.env.clone());
    let wt = Worktree::open_in(&ctx, &f.repo).unwrap();
    let hint = "hint: run 'portool init' to install the post-checkout hook";

    let without = wt.allocate_without_hook_advice().unwrap();
    assert!(!without.warnings.iter().any(|w| w.message == hint));
    let env_file = fs::read(&without.env_file).unwrap();

    let with = wt.allocate().unwrap();
    assert!(with.warnings.iter().any(|w| w.message == hint));
    assert_eq!(with.block, without.block);
    assert_eq!(with.vars, without.vars);
    assert_eq!(fs::read(&with.env_file).unwrap(), env_file);
}

#[test]
fn an_exact_context_runs_git_with_its_own_environment() {
    let f = fixture();
    let sub = f.repo.join("sub");
    fs::create_dir(&sub).unwrap();
    // With the repository root as the ceiling, git does not go up from `sub`
    // into it: a context that carries the variable cannot open `sub`.
    let mut env = f.env.clone();
    env.push((
        "GIT_CEILING_DIRECTORIES".into(),
        f.repo.display().to_string(),
    ));
    assert!(Worktree::open_in(&Context::from_env_exact(env.clone()), &sub).is_err());
    // `from_env` reads three variables only; git keeps the process's.
    assert!(Worktree::open_in(&Context::from_env(env), &sub).is_ok());
    assert!(Worktree::open_in(&Context::from_env_exact(f.env.clone()), &sub).is_ok());
}
