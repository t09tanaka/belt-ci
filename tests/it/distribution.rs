//! `belt completions` and the offline half of `belt self-update`: what they
//! print and refuse without the network or a configured belt.
use std::path::Path;
use std::process::{Command, Output, Stdio};

fn belt(args: &[&str], path: &str) -> Output {
    let home = crate::test_tmp::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_belt"))
        .args(args)
        .current_dir(home.path())
        .env_clear()
        .envs(std::env::var_os("LLVM_PROFILE_FILE").map(|p| ("LLVM_PROFILE_FILE", p)))
        .env("HOME", home.path())
        .env("PATH", path)
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn completions_are_printed_for_each_shell() {
    let markers = [
        ("bash", "complete -F _belt"),
        ("zsh", "#compdef belt"),
        ("fish", "complete -c belt"),
        ("powershell", "Register-ArgumentCompleter"),
        ("elvish", "edit:completion:arg-completer[belt]"),
    ];
    for (shell, marker) in markers {
        let out = belt(&["completions", shell], "/usr/bin:/bin");
        assert!(out.status.success(), "{shell}: {}", text(&out.stderr));
        let script = text(&out.stdout);
        assert!(script.contains(marker), "{shell}: no {marker:?}");
        // Every subcommand is offered, the new ones included.
        for sub in ["self-update", "completions", "ci", "worktree", "hook"] {
            assert!(script.contains(sub), "{shell}: no {sub}");
        }
        assert!(out.stderr.is_empty(), "{shell}: {}", text(&out.stderr));
    }
}

#[test]
fn completion_scripts_parse_in_their_shell() {
    for (shell, program) in [("bash", "/bin/bash"), ("zsh", "/bin/zsh")] {
        if !Path::new(program).exists() {
            continue;
        }
        let out = belt(&["completions", shell], "/usr/bin:/bin");
        let dir = crate::test_tmp::tempdir().unwrap();
        let script = dir.path().join(shell);
        std::fs::write(&script, &out.stdout).unwrap();
        let check = Command::new(program)
            .arg("-n")
            .arg(&script)
            .output()
            .unwrap();
        assert!(check.status.success(), "{shell}: {}", text(&check.stderr));
    }
}

#[test]
fn completions_need_a_known_shell() {
    let out = belt(&["completions", "tcsh"], "/usr/bin:/bin");
    assert_eq!(out.status.code(), Some(2));
    assert!(text(&out.stderr).contains("invalid value 'tcsh'"));
    assert!(out.stdout.is_empty());
}

#[test]
fn self_update_lists_its_options() {
    let out = belt(&["self-update", "--help"], "/usr/bin:/bin");
    assert!(out.status.success());
    let help = text(&out.stdout);
    for option in ["--check", "--version <VERSION>", "--yes", "--json"] {
        assert!(help.contains(option), "{option}: {help}");
    }
    // `belt --version` stays the version of belt.
    let out = belt(&["--version"], "/usr/bin:/bin");
    assert_eq!(
        text(&out.stdout),
        format!("belt {}\n", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn self_update_without_a_terminal_needs_yes_before_any_download() {
    let dir = crate::test_tmp::tempdir().unwrap();
    // A curl that would record being run.
    let bin = dir.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let ran = dir.path().join("ran");
    std::fs::write(
        bin.join("curl"),
        format!("#!/bin/sh\ntouch '{}'\nexit 7\n", ran.display()),
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(bin.join("curl"), std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!("{}:/usr/bin:/bin", bin.display());

    let out = belt(&["self-update"], &path);
    assert_eq!(out.status.code(), Some(belt::cli::exit::INPUT_ERROR));
    assert!(
        text(&out.stderr).contains("pass --yes"),
        "{}",
        text(&out.stderr)
    );
    assert!(!ran.exists());

    let out = belt(&["--json", "self-update", "--version", "9.9.9"], &path);
    assert_eq!(out.status.code(), Some(belt::cli::exit::INPUT_ERROR));
    let envelope: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(envelope["ok"], false);
    assert_eq!(envelope["error"]["code"], "INVALID_INPUT");
    assert!(!ran.exists());

    // With --yes (or --check) it goes to the network, here a failing curl.
    let out = belt(&["self-update", "--yes"], &path);
    assert_eq!(out.status.code(), Some(belt::cli::exit::FAILURE));
    assert!(ran.exists());
    assert!(text(&out.stderr).contains("could not download https://api.github.com/"));
}

#[test]
fn self_update_needs_curl() {
    let out = belt(&["self-update", "--check"], "/nonexistent");
    assert_eq!(out.status.code(), Some(belt::cli::exit::FAILURE));
    assert!(text(&out.stderr).contains("curl is required"));
}
