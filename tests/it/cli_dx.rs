//! The everyday command line: what `ls` and `show` print for a person,
//! `belt ci` on a machine that never ran `belt init`, and `belt hook`.
use super::workers_lifecycle::{json, Fx};
use std::process::Output;

const BIN: &str = env!("CARGO_BIN_EXE_belt");

/// `belt <args>` (no `--json` unless given) in the fixture's directory.
fn text(fx: &Fx, args: &[&str]) -> Output {
    std::process::Command::new(BIN)
        .args(args)
        .current_dir(fx.path(""))
        .env_clear()
        .env("HOME", fx.path("home"))
        .env("PATH", "/usr/bin:/bin")
        .output()
        .unwrap()
}

#[test]
fn ls_and_show_print_text_for_a_person_and_json_unchanged() {
    let fx = Fx::new();
    fx.init();
    let out = text(&fx, &["ls"]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(String::from_utf8_lossy(&out.stdout), "no runs\n");
    let listed = json(&fx.run(&["ls"]));
    assert_eq!(listed["schema_version"], 1, "{listed}");
    assert_eq!(listed["ok"], true, "{listed}");
    assert_eq!(listed["data"]["result"], "runs", "{listed}");
    assert_eq!(listed["data"]["page"]["items"], serde_json::json!([]));
    assert!(listed["data"]["page"]
        .as_object()
        .unwrap()
        .contains_key("next_cursor"));
    let run = belt::ids::RunId::generate();
    let out = text(&fx, &["show", run.as_str()]);
    assert!(!out.status.success(), "{out:?}");
    assert!(out.stdout.is_empty(), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stderr).starts_with("error: "));
    let shown = json(&fx.run(&["show", run.as_str()]));
    assert_eq!(shown["ok"], false, "{shown}");
}

/// A repository of one commit with a workflow of a job that fails and one
/// that passes, in `dir`.
fn repository(dir: &std::path::Path) -> std::path::PathBuf {
    let repo = dir.join("repo");
    std::fs::create_dir_all(repo.join(".github/workflows")).unwrap();
    std::fs::write(
        repo.join(".github/workflows/ci.yml"),
        "on: push\njobs:\n  build:\n    runs-on: ubuntu-latest\n    steps:\n      - name: compile\n        run: echo compiling; echo 'boom <x>' >&2; exit 3\n  lint:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo linted\n",
    )
    .unwrap();
    for args in [
        &["init", "-q", "-b", "main"][..],
        &["add", "-A"],
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "commit",
            "-qm",
            "one",
        ],
    ] {
        let out = std::process::Command::new("git")
            .args(args)
            .current_dir(&repo)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .output()
            .unwrap();
        assert!(out.status.success(), "{args:?}: {out:?}");
    }
    repo
}

fn in_repo(fx: &Fx, repo: &std::path::Path, args: &[&str]) -> Output {
    std::process::Command::new(BIN)
        .args(args)
        .current_dir(repo)
        .env_clear()
        .env("HOME", fx.path("home"))
        .env("PATH", "/usr/bin:/bin")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .unwrap()
}

/// Without `belt init`, `ci plan` and `ci` run on the embedded local-ci
/// here (saying so on stderr) and leave no state of belt's own; what needs
/// a coordinator still asks for `belt init`.
#[test]
fn ci_without_init_runs_here_on_the_embedded_local_ci() {
    let fx = Fx::new();
    let repo = repository(&fx.path(""));
    let notice = belt::service::ci_run::direct::NOTICE;

    let out = in_repo(&fx, &repo, &["ci", "plan", "--all"]);
    assert!(out.status.success(), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains(notice),
        "{out:?}"
    );
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("1 workflows, 2 tasks"), "{text}");

    let out = in_repo(&fx, &repo, &["--json", "ci", "plan", "--all", "-j", "lint"]);
    assert!(out.status.success(), "{out:?}");
    let plan: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(plan["ok"], true, "{plan}");
    let nodes = plan["result"]["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 1, "{plan}");
    assert_eq!(nodes[0]["job"], "lint", "{plan}");

    let report = fx.path("report.xml");
    let out = in_repo(
        &fx,
        &repo,
        &[
            "ci",
            "--all",
            "--no-status",
            "--tail",
            "5",
            "--junit",
            report.to_str().unwrap(),
        ],
    );
    assert_eq!(out.status.code(), Some(1), "{out:?}");
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        text.contains("FAIL   ci.yml › build › compile (exit 3)"),
        "{text}"
    );
    assert!(text.contains("boom <x>"), "{text}");
    assert!(text.contains("status: not posted (--no-status)"), "{text}");
    let xml = std::fs::read_to_string(&report).unwrap();
    assert!(xml.contains("tests=\"2\" failures=\"1\""), "{xml}");
    assert!(xml.contains("boom &lt;x&gt;"), "{xml}");

    let out = in_repo(&fx, &repo, &["--json", "ci", "--all", "-j", "lint"]);
    assert!(out.status.success(), "{out:?}");
    let run: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(run["ok"], true, "{run}");
    assert_eq!(run["result"]["mode"], "direct", "{run}");
    assert_eq!(run["result"]["local_ci"]["state"], "success", "{run}");
    assert!(String::from_utf8_lossy(&out.stderr)
        .contains("status: not posted (-w/-j run only part of the plan)"));

    let out = in_repo(&fx, &repo, &["--json", "ci", "--snapshot", "worktree"]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let refused: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(refused["error"]["code"], "INVALID_INPUT", "{refused}");

    // What reads a coordinator is not run here.
    let run_id = belt::ids::RunId::generate();
    for args in [
        &["ci", "plan", "--run", run_id.as_str()][..],
        &["ci", "status", run_id.as_str()],
    ] {
        let out = in_repo(&fx, &repo, args);
        assert!(!out.status.success(), "{args:?}: {out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("belt init"),
            "{args:?}: {out:?}"
        );
    }
    assert!(!fx.path("home/.config/belt").exists());
    assert!(!fx.path("home/.belt").exists());
}

fn git_in(dir: &std::path::Path, path: &str, args: &[&str]) -> Output {
    std::process::Command::new("git")
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(args)
        .current_dir(dir)
        .env_clear()
        .env("HOME", dir.join("../home"))
        .env("PATH", path)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .unwrap()
}

/// `belt hook install` puts a pre-push hook that runs `belt ci` in front of
/// the hook that was there: a push whose CI fails stops before that hook,
/// one that passes runs it too; a linked worktree shares the hook; and
/// `uninstall` leaves the hook that was there as it was.
#[test]
fn a_pre_push_hook_runs_belt_ci_before_the_hook_that_was_there() {
    let fx = Fx::new();
    let repo = repository(&fx.path(""));
    let bin = std::path::Path::new(BIN).parent().unwrap();
    let path = format!("{}:/usr/bin:/bin", bin.display());
    let ok = |out: &Output| {
        assert!(out.status.success(), "{out:?}");
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    ok(&git_in(
        &fx.path(""),
        &path,
        &["init", "-q", "--bare", "remote.git"],
    ));
    ok(&git_in(
        &repo,
        &path,
        &["remote", "add", "origin", "../remote.git"],
    ));
    let hooks = repo.join(".git/hooks");
    std::fs::create_dir_all(&hooks).unwrap();
    let marks = fx.path("marks");
    let mine = format!("#!/bin/sh\necho mine >> '{}'\nexit 0\n", marks.display());
    std::fs::write(hooks.join("pre-push"), &mine).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            hooks.join("pre-push"),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
    }

    let out = in_repo(&fx, &repo, &["hook", "install", "--all"]);
    assert!(
        ok(&out).contains("pre-push: installed at ")
            && ok(&out).contains("before the hook that was there"),
        "{out:?}"
    );
    let installed = std::fs::read_to_string(hooks.join("pre-push")).unwrap();
    assert!(installed.starts_with("#!/bin/sh\n# >>> managed-by: belt hook >>>\n"));
    assert!(installed.ends_with(&mine[10..]), "{installed}");
    let again = in_repo(&fx, &repo, &["--json", "hook", "install", "--all"]);
    let again: serde_json::Value = serde_json::from_slice(&again.stdout).unwrap();
    assert_eq!(again["result"]["state"], "unchanged", "{again}");
    assert_eq!(again["result"]["keeps_existing"], true, "{again}");

    // The build job fails: the push stops, the hook that was there did not run.
    let out = git_in(&repo, &path, &["push", "-q", "origin", "main"]);
    assert!(!out.status.success(), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("belt hook: belt ci --all failed"),
        "{out:?}"
    );
    assert!(!marks.exists());

    // Fixed: the push goes, after both hooks.
    let workflow = repo.join(".github/workflows/ci.yml");
    let text = std::fs::read_to_string(&workflow).unwrap();
    std::fs::write(&workflow, text.replace("exit 3", "exit 0")).unwrap();
    ok(&git_in(&repo, &path, &["commit", "-qam", "fix"]));
    ok(&git_in(&repo, &path, &["push", "-q", "origin", "main"]));
    assert_eq!(std::fs::read_to_string(&marks).unwrap(), "mine\n");

    // A linked worktree has the same hooks.
    ok(&git_in(
        &repo,
        &path,
        &["worktree", "add", "-q", "-b", "topic", "../linked"],
    ));
    let linked = fx.path("linked");
    let status = in_repo(&fx, &linked, &["--json", "hook", "status"]);
    let status: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status["result"]["state"], "installed", "{status}");
    ok(&git_in(&linked, &path, &["push", "-q", "origin", "topic"]));
    assert_eq!(std::fs::read_to_string(&marks).unwrap(), "mine\nmine\n");

    let out = in_repo(&fx, &repo, &["hook", "uninstall"]);
    assert!(ok(&out).contains("the rest of the hook stays"), "{out:?}");
    assert_eq!(
        std::fs::read_to_string(hooks.join("pre-push")).unwrap(),
        mine
    );
    let status = in_repo(&fx, &repo, &["hook", "status"]);
    assert!(ok(&status).contains("not installed"), "{status:?}");
}

/// A `core.hooksPath` that leads out of the repository or to Husky is not
/// written to; the reason says what to do instead.
#[test]
fn a_hooks_path_outside_the_repository_or_of_husky_is_left_alone() {
    let fx = Fx::new();
    let repo = repository(&fx.path(""));
    let path = "/usr/bin:/bin";
    for (configured, says) in [
        (
            fx.path("global-hooks").display().to_string(),
            "outside this repository",
        ),
        // Unexpanded in the configuration; git expands it to the home.
        ("~/ghooks".to_string(), "outside this repository"),
        (".husky/_".to_string(), ".husky/pre-push"),
    ] {
        let out = git_in(&repo, path, &["config", "core.hooksPath", &configured]);
        assert!(out.status.success(), "{out:?}");
        let out = in_repo(&fx, &repo, &["hook", "install"]);
        assert!(!out.status.success(), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr).contains(says),
            "{out:?}"
        );
    }
    assert!(!fx.path("global-hooks").exists());
    assert!(!fx.path("home/ghooks").exists());
    assert!(!repo.join("~").exists());
    assert!(!repo.join(".husky").exists());
    // A hooks directory of the repository itself is written to.
    let out = git_in(&repo, path, &["config", "core.hooksPath", "githooks"]);
    assert!(out.status.success(), "{out:?}");
    // From a subdirectory too: the hooks directory is the repository's.
    std::fs::create_dir_all(repo.join("sub")).unwrap();
    let out = in_repo(&fx, &repo.join("sub"), &["hook", "install"]);
    assert!(out.status.success(), "{out:?}");
    assert!(repo.join("githooks/pre-push").exists());
    assert!(!repo.join("sub/githooks").exists());
    assert!(
        !String::from_utf8_lossy(&out.stdout).contains("/sub/"),
        "{out:?}"
    );
    let out = in_repo(&fx, &fx.path(""), &["hook", "status"]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
}
