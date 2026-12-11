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
