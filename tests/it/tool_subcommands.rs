//! `belt worktree`, `belt port` and `belt traffic` run the embedded tools
//! exactly as their own commands: every argument goes to the tool unchanged.
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

fn belt(home: &Path, cwd: &Path, args: &[&str], stdin: &str) -> Output {
    belt_at(
        Path::new(env!("CARGO_BIN_EXE_belt")),
        home,
        cwd,
        args,
        stdin,
    )
}

fn belt_at(exe: &Path, home: &Path, cwd: &Path, args: &[&str], stdin: &str) -> Output {
    let mut child = Command::new(exe)
        .args(args)
        .current_dir(cwd)
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|p| ("LLVM_PROFILE_FILE", p)))
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn home() -> tempfile::TempDir {
    let home = crate::test_tmp::tempdir().unwrap();
    std::fs::create_dir(home.path().join("w")).unwrap();
    home
}

#[test]
fn version_and_help_flags_reach_each_tool_unchanged() {
    let home = home();
    for (sub, program, version) in [
        (
            "worktree",
            "fast-worktree",
            env!("BELT_FAST_WORKTREE_VERSION"),
        ),
        ("port", "portool", env!("BELT_PORTOOL_VERSION")),
        (
            "traffic",
            "task-traffic-controller",
            env!("BELT_TTC_VERSION"),
        ),
    ] {
        let out = belt(home.path(), home.path(), &[sub, "--version"], "");
        assert_eq!(out.status.code(), Some(0), "{sub}: {}", text(&out.stderr));
        assert_eq!(text(&out.stdout), format!("{program} {version}\n"), "{sub}");
        for flag in ["--help", "-h"] {
            let out = belt(home.path(), home.path(), &[sub, flag], "");
            let shown = text(&out.stdout) + &text(&out.stderr);
            assert_eq!(out.status.code(), Some(0), "{sub} {flag}: {shown}");
            assert!(shown.contains(program), "{sub} {flag}: {shown}");
            assert!(!shown.contains("belt "), "{sub} {flag} shows belt: {shown}");
        }
    }
}

#[test]
fn a_belt_option_after_the_subcommand_belongs_to_the_tool() {
    let home = home();
    let out = belt(
        home.path(),
        home.path(),
        &["port", "--json", "no-such-subcommand"],
        "",
    );
    let shown = text(&out.stderr);
    assert_ne!(out.status.code(), Some(0), "{shown}");
    assert!(
        shown.contains("portool") && !shown.contains("belt"),
        "{shown}"
    );
}

#[test]
fn the_tools_exit_code_is_the_commands_exit_code() {
    let home = home();
    // The usage-error codes of the standalone commands.
    for (sub, code) in [("traffic", 2), ("worktree", 2), ("port", 64)] {
        let out = belt(home.path(), home.path(), &[sub, "no-such-subcommand"], "");
        assert_eq!(
            out.status.code(),
            Some(code),
            "{sub}: {}",
            text(&out.stderr)
        );
    }
}

#[test]
fn belt_traffic_says_belt_and_the_tool_by_its_own_name_says_its_own() {
    let home = home();
    let out = belt(home.path(), home.path(), &["traffic", "submit", "true"], "");
    let shown = text(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{shown}");
    assert!(shown.starts_with("belt: `submit` was removed"), "{shown}");
    // Run as `task-traffic-controller` (a link named after the tool), its
    // lines keep the tool's name: what reads them (local-ci) looks for it.
    let link = home.path().join("task-traffic-controller");
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_belt"), &link).unwrap();
    let out = belt_at(&link, home.path(), home.path(), &["submit", "true"], "");
    let shown = text(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{shown}");
    assert!(
        shown.starts_with("task-traffic-controller: `submit` was removed"),
        "{shown}"
    );
}

fn git(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}: {}", text(&out.stderr));
    text(&out.stdout)
}

#[test]
fn the_claude_code_hooks_create_and_remove_a_worktree() {
    let home = home();
    let root = home.path().canonicalize().unwrap();
    let origin = root.join("origin.git");
    let main = root.join("main");
    git(&root, &["init", "--bare", "-b", "main", "origin.git"]);
    git(&root, &["clone", "origin.git", "main"]);
    std::fs::write(main.join("a.txt"), "a\n").unwrap();
    git(&main, &["add", "a.txt"]);
    git(&main, &["commit", "-m", "init"]);
    git(&main, &["push", "origin", "HEAD:main"]);
    git(&main, &["remote", "set-head", "origin", "main"]);
    assert!(origin.exists());

    let input = format!(r#"{{"name":"feat","cwd":"{}"}}"#, main.display());
    let out = belt(&root, &main, &["worktree", "hook", "create"], &input);
    let shown = text(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "{shown}");
    let created = text(&out.stdout);
    let path = Path::new(created.lines().last().unwrap());
    assert_eq!(path, main.join(".claude/worktrees/feat"));
    assert!(path.join("a.txt").exists());
    assert_eq!(
        git(path, &["rev-parse", "--abbrev-ref", "HEAD"]).trim(),
        "worktree-feat"
    );
    // Pool helpers re-execute fast-worktree through a link, which `belt
    // worktree` creates under the private state directory.
    assert!(root.join(".belt/tool-bin").is_dir());

    let input = format!(r#"{{"worktree_path":"{}"}}"#, path.display());
    let out = belt(&root, &main, &["worktree", "hook", "remove"], &input);
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    assert!(!path.exists());
}

/// The `PORTOOL_BIN` the Git hook that `portool init` wrote in `repo` runs.
fn hook_bin(repo: &Path) -> String {
    let hook = std::fs::read_to_string(repo.join(".git/hooks/post-checkout")).unwrap();
    hook.lines()
        .find_map(|l| l.strip_prefix("PORTOOL_BIN=\""))
        .and_then(|l| l.strip_suffix('"'))
        .unwrap_or_else(|| panic!("no PORTOOL_BIN in {hook}"))
        .to_string()
}

/// Run the hook as Git would, with a PATH whose `portool` is a separately
/// installed copy that must not run. Returns the hook's standard error.
fn run_hook(home: &Path, repo: &Path) -> String {
    let marker = home.join("standalone-ran");
    let standalone = crate::common::standalone_tools(home, &marker);
    let out = Command::new("/bin/sh")
        .args([".git/hooks/post-checkout", "0", "0", "1"])
        .current_dir(repo)
        .env_clear()
        .env("HOME", home)
        .env("PATH", format!("{}:/usr/bin:/bin", standalone.display()))
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    assert!(!marker.exists(), "the standalone portool ran");
    text(&out.stderr)
}

fn portool_repo(home: &Path, name: &str) -> std::path::PathBuf {
    let repo = home.join(name);
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "-q"]);
    std::fs::write(repo.join(".portool.toml"), "[ports]\nweb = 0\n").unwrap();
    git(&repo, &["commit", "-q", "--allow-empty", "-m", "init"]);
    repo
}

/// `belt port init` writes hooks that run belt as portool through
/// `~/.belt/bin/portool`, a link that names no version of belt.
#[test]
fn the_hooks_of_belt_port_init_run_belt_as_portool() {
    let home = home();
    let repo = portool_repo(home.path(), "repo");
    let out = belt(home.path(), &repo, &["port", "init"], "");
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    let bin = hook_bin(&repo);
    assert_eq!(bin, home.path().join(".belt/bin/portool").to_str().unwrap());
    assert_eq!(
        std::fs::canonicalize(&bin).unwrap(),
        std::fs::canonicalize(env!("CARGO_BIN_EXE_belt")).unwrap()
    );
    let stderr = run_hook(home.path(), &repo);
    assert!(!stderr.contains("sync failed"), "{stderr}");
}

/// After the belt that wrote the hook is gone, the hook does not run a
/// `portool` found on PATH: it says the link is missing until another belt
/// refreshes the link, and then runs that belt.
#[test]
fn the_hooks_of_belt_port_init_survive_the_removal_of_that_belt() {
    let home = home();
    let repo = portool_repo(home.path(), "repo");
    let old = home.path().join("old");
    std::fs::create_dir(&old).unwrap();
    let old = old.join("belt");
    if std::fs::hard_link(env!("CARGO_BIN_EXE_belt"), &old).is_err() {
        std::fs::copy(env!("CARGO_BIN_EXE_belt"), &old).unwrap();
    }
    let out = belt_at(&old, home.path(), &repo, &["port", "init"], "");
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    let bin = hook_bin(&repo);
    assert_eq!(bin, home.path().join(".belt/bin/portool").to_str().unwrap());
    assert_eq!(std::fs::read_link(&bin).unwrap(), old);
    std::fs::remove_file(&old).unwrap();
    let stderr = run_hook(home.path(), &repo);
    assert!(stderr.contains("is missing"), "{stderr}");
    // Any belt run refreshes the link; the hook written before runs it.
    let out = belt(home.path(), &repo, &["port", "--version"], "");
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    assert_eq!(hook_bin(&repo), bin);
    let stderr = run_hook(home.path(), &repo);
    assert!(!stderr.contains("is missing"), "{stderr}");
    assert!(!stderr.contains("sync failed"), "{stderr}");
}

/// Through a link named `portool`, the hooks name the stable link too, not
/// the link they were run through, which may go with its version.
#[test]
fn the_hooks_of_portool_run_through_a_link_name_the_stable_link() {
    let home = home();
    let repo = portool_repo(home.path(), "repo");
    let links = home.path().join("links");
    std::fs::create_dir(&links).unwrap();
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_belt"), links.join("portool")).unwrap();
    let out = Command::new(links.join("portool"))
        .arg("init")
        .current_dir(&repo)
        .env_clear()
        .env("HOME", home.path())
        .env("PATH", "/usr/bin:/bin")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    assert_eq!(
        hook_bin(&repo),
        home.path().join(".belt/bin/portool").to_str().unwrap()
    );
    let stderr = run_hook(home.path(), &repo);
    assert!(!stderr.contains("sync failed"), "{stderr}");
}
