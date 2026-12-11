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
