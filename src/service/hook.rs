//! `belt hook install | status | uninstall`: a Git hook (`pre-push` by
//! default) that runs `belt ci` first. A run that already passed with the
//! same source and plan is reported again at once, so a push of what was
//! checked waits for nothing.
//!
//! The hook is a block between two marker lines in the repository's hook
//! file. A hook that is there already is kept: the block goes right after
//! its `#!` line (before anything that could `exit` or `exec`), and
//! `uninstall` takes out the block alone. A hook that is not a shell script
//! is left alone unless `--force`, which moves it aside and runs it after
//! the block; `uninstall` moves it back.

use crate::error::{ApiError, ErrorCode};
use serde::Serialize;
use std::path::{Path, PathBuf};

/// The first line of the block.
pub const BEGIN: &str = "# >>> managed-by: belt hook >>>";
/// The last line of the block.
pub const END: &str = "# <<< managed-by: belt hook <<<";
/// The name the hook that was there is kept under, with `--force`.
const ASIDE: &str = ".belt-original";

/// The hooks `belt hook` can install.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Hook {
    PrePush,
    PreCommit,
}

impl Hook {
    pub fn file_name(self) -> &'static str {
        match self {
            Hook::PrePush => "pre-push",
            Hook::PreCommit => "pre-commit",
        }
    }
}

/// The block for `hook`; `all` makes it run `belt ci --all`.
pub fn block(hook: Hook, all: bool) -> String {
    let ci = if all { "belt ci --all" } else { "belt ci" };
    format!(
        "{BEGIN}
# Runs {ci} before the {name} goes on; remove with `belt hook uninstall`.
if command -v belt >/dev/null 2>&1; then
  {ci} </dev/null || {{
    echo \"belt hook: {ci} failed; the {name} stops here (git --no-verify skips this hook)\" >&2
    exit 1
  }}
else
  echo \"belt hook: belt is not on PATH, so {ci} did not run\" >&2
fi
{END}
",
        name = match hook {
            Hook::PrePush => "push",
            Hook::PreCommit => "commit",
        }
    )
}

fn invalid(message: impl Into<String>) -> ApiError {
    ApiError::new(ErrorCode::InvalidInput, message)
}

fn conflict(message: impl Into<String>) -> ApiError {
    ApiError::new(ErrorCode::Conflict, message)
}

/// The range of lines of the block in `text`, end exclusive.
fn find_block(lines: &[&str]) -> Result<Option<(usize, usize)>, ApiError> {
    let begin = lines.iter().position(|l| l.trim_end() == BEGIN);
    let end = lines.iter().position(|l| l.trim_end() == END);
    match (begin, end) {
        (None, None) => Ok(None),
        (Some(b), Some(e)) if b < e => {
            let more = lines[e + 1..]
                .iter()
                .any(|l| l.trim_end() == BEGIN || l.trim_end() == END);
            if more {
                Err(conflict("the hook holds more than one belt hook block; fix it by hand"))
            } else {
                Ok(Some((b, e + 1)))
            }
        }
        _ => Err(conflict(
            "the hook holds half a belt hook block (one marker line without the other); fix it by hand",
        )),
    }
}

/// The interpreter of a `#!` line runs POSIX shell, so a block of shell can
/// go into it.
fn shell_script(first: &str) -> bool {
    let Some(rest) = first.strip_prefix("#!") else {
        return false;
    };
    let mut words = rest.split_whitespace();
    let Some(program) = words.next() else {
        return false;
    };
    let program = if program.ends_with("/env") {
        match words.find(|w| !w.starts_with('-')) {
            Some(p) => p,
            None => return false,
        }
    } else {
        program
    };
    let name = program.rsplit('/').next().unwrap_or(program);
    matches!(name, "sh" | "bash" | "zsh" | "dash" | "ksh" | "ash")
}

/// What installing does to the text of a hook file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan {
    /// Write this text (a new hook, the block into a shell script, or the
    /// block brought up to date).
    Write(String),
    /// The hook holds this block already.
    Unchanged,
    /// The hook is not a shell script: move it aside, write this text that
    /// runs the block and then it.
    Aside(String),
}

/// What installing the block into a hook whose text is `existing` does.
pub fn plan_install(
    existing: Option<&[u8]>,
    block: &str,
    force: bool,
    aside: &str,
) -> Result<Plan, ApiError> {
    let Some(bytes) = existing else {
        return Ok(Plan::Write(format!("#!/bin/sh\n{block}")));
    };
    let text = std::str::from_utf8(bytes)
        .ok()
        .filter(|t| !t.contains('\0'));
    let Some(text) = text else {
        return chain(force, block, aside, "is not a text file");
    };
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    let plain: Vec<&str> = lines
        .iter()
        .map(|l| l.trim_end_matches(['\n', '\r']))
        .collect();
    if let Some((begin, end)) = find_block(&plain)? {
        let current: String = lines[begin..end].concat();
        if current == block {
            return Ok(Plan::Unchanged);
        }
        let mut out: String = lines[..begin].concat();
        out.push_str(block);
        out.push_str(&lines[end..].concat());
        return Ok(Plan::Write(out));
    }
    if !plain.first().is_some_and(|first| shell_script(first)) {
        return chain(force, block, aside, "is not a POSIX shell script");
    }
    let mut out = lines[0].to_string();
    if !out.ends_with('\n') {
        out.push('\n');
    }
    out.push_str(block);
    out.push_str(&lines[1..].concat());
    Ok(Plan::Write(out))
}

fn chain(force: bool, block: &str, aside: &str, why: &str) -> Result<Plan, ApiError> {
    if !force {
        return Err(conflict(format!(
            "the hook there {why}, so belt hook cannot add to it; run `belt ci` from it yourself, or use --force to move it to {aside} and run it after belt ci"
        )));
    }
    Ok(Plan::Aside(format!(
        "#!/bin/sh\n{block}exec \"$(dirname \"$0\")/{aside}\" \"$@\"\n"
    )))
}

/// What uninstalling leaves of the text of a hook file: `None` when nothing
/// is left but a `#!` line (the file goes), and whether the hook was moved
/// aside by `--force` (it comes back).
pub fn plan_uninstall(text: &str, aside: &str) -> Result<Option<(Option<String>, bool)>, ApiError> {
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    let plain: Vec<&str> = lines
        .iter()
        .map(|l| l.trim_end_matches(['\n', '\r']))
        .collect();
    let Some((begin, end)) = find_block(&plain)? else {
        return Ok(None);
    };
    let mut rest: Vec<&str> = lines[..begin].to_vec();
    rest.extend_from_slice(&lines[end..]);
    let exec_aside = format!("exec \"$(dirname \"$0\")/{aside}\" \"$@\"");
    let moved = rest
        .iter()
        .any(|l| l.trim_end_matches(['\n', '\r']) == exec_aside);
    let substantive = rest
        .iter()
        .skip(usize::from(
            rest.first().is_some_and(|l| l.starts_with("#!")),
        ))
        .any(|l| !l.trim().is_empty());
    if moved {
        return Ok(Some((None, true)));
    }
    Ok(Some((substantive.then(|| rest.concat()), false)))
}

/// `path` with its symbolic links resolved: its nearest ancestor that
/// exists, resolved, with the rest of the path under it. `None` when no
/// part of it can be resolved, or it goes up (`..`) below that ancestor.
fn resolved(path: &Path) -> Option<PathBuf> {
    let mut existing = path.to_path_buf();
    let mut rest = Vec::new();
    loop {
        if let Ok(real) = std::fs::canonicalize(&existing) {
            if rest
                .iter()
                .any(|c: &std::ffi::OsString| c == ".." || c == ".")
            {
                return None;
            }
            return Some(rest.iter().rev().fold(real, |p, c| p.join(c)));
        }
        rest.push(existing.file_name()?.to_os_string());
        existing = existing.parent()?.to_path_buf();
    }
}

/// Where the hooks of the repository at `cwd` are, or why `belt hook` does
/// not write there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Place {
    pub dir: PathBuf,
}

fn git(
    cwd: &Path,
    env: &std::collections::BTreeMap<String, String>,
    args: &[&str],
) -> Result<String, ApiError> {
    let out = std::process::Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env_clear()
        .envs(env)
        .env("LC_ALL", "C")
        .output()
        .map_err(|e| invalid(format!("git: {e}")))?;
    if !out.status.success() {
        return Err(invalid(format!(
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&out.stdout)
        .trim_end_matches('\n')
        .to_string())
}

/// The hooks directory of the repository at `cwd`: `git rev-parse
/// --git-path hooks`, which follows `core.hooksPath` and a linked
/// worktree's common directory. Refused when `core.hooksPath` leads out of
/// the repository (a global setting: every repository would get the hook)
/// or to Husky's directory (its hooks are files of the repository, to be
/// changed there).
pub fn place(
    cwd: &Path,
    env: &std::collections::BTreeMap<String, String>,
) -> Result<Place, ApiError> {
    let top = git(cwd, env, &["rev-parse", "--show-toplevel"])
        .map_err(|_| invalid("belt hook needs a Git repository with a working tree"))?;
    let top = PathBuf::from(top);
    // From the top of the working tree, so that a relative answer is
    // relative to it whatever directory the command was run in.
    let hooks_path = git(
        &top,
        env,
        &["config", "--type=path", "--get", "core.hooksPath"],
    )
    .ok();
    let dir = PathBuf::from(git(&top, env, &["rev-parse", "--git-path", "hooks"])?);
    let dir = if dir.is_absolute() {
        dir
    } else {
        top.join(dir)
    };
    if let Some(configured) = hooks_path.filter(|p| !p.is_empty()) {
        if dir.components().any(|c| c.as_os_str() == ".husky") {
            return Err(conflict(format!(
                "core.hooksPath is Husky's ({configured}): add the line `belt ci` to .husky/pre-push (a file of the repository) instead"
            )));
        }
        let top = std::fs::canonicalize(&top).unwrap_or(top);
        if !resolved(&dir).is_some_and(|dir| dir.starts_with(&top)) {
            return Err(conflict(format!(
                "core.hooksPath ({configured}) is outside this repository, so a hook there runs for other repositories too: add `belt ci` to the hook there yourself"
            )));
        }
    }
    Ok(Place { dir })
}

/// What `belt hook` did or found, for one hook.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Report {
    pub hook: Hook,
    pub path: PathBuf,
    /// `installed`, `updated`, `unchanged`, `chained`, `not_installed`,
    /// `removed`, `restored`.
    pub state: &'static str,
    /// Another hook runs after the block (it was there, or moved aside).
    pub keeps_existing: bool,
}

fn io(path: &Path, e: std::io::Error) -> ApiError {
    ApiError::new(ErrorCode::Internal, format!("{}: {e}", path.display()))
}

/// Write `text` to `path` through a file beside it renamed over it, with
/// the mode the hook had (a hook that was not executable stays so, and
/// so stays off), or 0755 for a new one.
fn write_hook(path: &Path, text: &[u8]) -> Result<(), ApiError> {
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    let dir = path.parent().expect("a hook is in a directory");
    std::fs::create_dir_all(dir).map_err(|e| io(dir, e))?;
    let mode = std::fs::metadata(path)
        .map(|m| m.permissions().mode() & 0o7777)
        .unwrap_or(0o755);
    let temporary = dir.join(format!(
        ".{}.{}.{}.belt-hook",
        path.file_name().unwrap_or_default().to_string_lossy(),
        std::process::id(),
        ulid::Ulid::new()
    ));
    let written = (|| {
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        file.write_all(text)?;
        file.set_permissions(std::fs::Permissions::from_mode(mode))?;
        file.sync_all()?;
        std::fs::rename(&temporary, path)
    })();
    if let Err(e) = written {
        let _ = std::fs::remove_file(&temporary);
        return Err(io(path, e));
    }
    Ok(())
}

fn read(path: &Path) -> Result<Option<Vec<u8>>, ApiError> {
    match std::fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io(path, e)),
        Ok(meta) if meta.file_type().is_symlink() => Err(conflict(format!(
            "{} is a symbolic link; belt hook does not write through it",
            path.display()
        ))),
        Ok(_) => std::fs::read(path).map(Some).map_err(|e| io(path, e)),
    }
}

/// `belt hook install`.
pub fn install(place: &Place, hook: Hook, all: bool, force: bool) -> Result<Report, ApiError> {
    let path = place.dir.join(hook.file_name());
    let aside_name = format!("{}{ASIDE}", hook.file_name());
    let aside = place.dir.join(&aside_name);
    let existing = read(&path)?;
    let had = existing.is_some();
    let block = block(hook, all);
    let report = |state, keeps_existing| Report {
        hook,
        path: path.clone(),
        state,
        keeps_existing,
    };
    match plan_install(existing.as_deref(), &block, force, &aside_name)? {
        Plan::Unchanged => {
            let text = String::from_utf8_lossy(existing.as_deref().unwrap_or_default());
            let others = plan_uninstall(&text, &aside_name)?
                .is_some_and(|(left, moved)| moved || left.is_some());
            Ok(report("unchanged", others))
        }
        Plan::Write(text) => {
            let updated = existing
                .as_deref()
                .is_some_and(|b| String::from_utf8_lossy(b).contains(BEGIN));
            let state = match (had, updated) {
                (false, _) => "installed",
                (true, true) => "updated",
                (true, false) => "chained",
            };
            let others = plan_uninstall(&text, &aside_name)?
                .is_some_and(|(left, moved)| moved || left.is_some());
            write_hook(&path, text.as_bytes())?;
            Ok(report(state, others))
        }
        Plan::Aside(text) => {
            if read(&aside)?.is_some() {
                return Err(conflict(format!(
                    "{} is there already; move it away first",
                    aside.display()
                )));
            }
            std::fs::rename(&path, &aside).map_err(|e| io(&aside, e))?;
            if let Err(e) = write_hook(&path, text.as_bytes()) {
                let _ = std::fs::rename(&aside, &path);
                return Err(e);
            }
            Ok(report("chained", true))
        }
    }
}

/// `belt hook status`.
pub fn status(place: &Place, hook: Hook) -> Result<Report, ApiError> {
    let path = place.dir.join(hook.file_name());
    let aside_name = format!("{}{ASIDE}", hook.file_name());
    let Some(bytes) = read(&path)? else {
        return Ok(Report {
            hook,
            path,
            state: "not_installed",
            keeps_existing: false,
        });
    };
    let text = String::from_utf8_lossy(&bytes);
    Ok(match plan_uninstall(&text, &aside_name)? {
        None => Report {
            hook,
            path,
            state: "not_installed",
            keeps_existing: true,
        },
        Some((left, moved)) => Report {
            hook,
            path,
            state: "installed",
            keeps_existing: moved || left.is_some(),
        },
    })
}

/// `belt hook uninstall`: the block goes, what else the hook held stays.
pub fn uninstall(place: &Place, hook: Hook) -> Result<Report, ApiError> {
    let path = place.dir.join(hook.file_name());
    let aside_name = format!("{}{ASIDE}", hook.file_name());
    let aside = place.dir.join(&aside_name);
    let report = |state, keeps_existing| Report {
        hook,
        path: path.clone(),
        state,
        keeps_existing,
    };
    let Some(bytes) = read(&path)? else {
        return Ok(report("not_installed", false));
    };
    let Ok(text) = String::from_utf8(bytes) else {
        return Err(conflict(format!(
            "{} is not UTF-8 text; take out the lines from `{BEGIN}` to `{END}` by hand",
            path.display()
        )));
    };
    match plan_uninstall(&text, &aside_name)? {
        None => Ok(report("not_installed", true)),
        Some((_, true)) => {
            if read(&aside)?.is_none() {
                return Err(conflict(format!(
                    "{} is gone, so the hook it ran cannot come back; remove {} by hand",
                    aside.display(),
                    path.display()
                )));
            }
            std::fs::rename(&aside, &path).map_err(|e| io(&path, e))?;
            Ok(report("restored", true))
        }
        Some((None, false)) => {
            std::fs::remove_file(&path).map_err(|e| io(&path, e))?;
            Ok(report("removed", false))
        }
        Some((Some(left), false)) => {
            write_hook(&path, left.as_bytes())?;
            Ok(report("removed", true))
        }
    }
}

/// One line for a person.
pub fn render(report: &Report) -> String {
    let name = report.hook.file_name();
    let path = report.path.display();
    match report.state {
        "installed" => format!("{name}: installed at {path}"),
        "updated" => format!("{name}: updated at {path}"),
        "unchanged" => format!("{name}: already installed at {path}"),
        "chained" => format!("{name}: installed at {path}, before the hook that was there"),
        "removed" if report.keeps_existing => {
            format!("{name}: removed from {path}; the rest of the hook stays")
        }
        "removed" => format!("{name}: removed ({path})"),
        "restored" => format!("{name}: removed; the hook that was there is back at {path}"),
        "not_installed" if report.keeps_existing => {
            format!("{name}: not installed ({path} is another hook)")
        }
        "not_installed" => format!("{name}: not installed"),
        other => format!("{name}: {other} ({path})"),
    }
}

/// `belt hook <sub>` from the command line.
pub fn command(sub: &crate::cli::HookSub, json: bool) -> i32 {
    use crate::cli::HookSub;
    let env: std::collections::BTreeMap<String, String> = std::env::vars_os()
        .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
        .collect();
    let result = (|| {
        let cwd = std::env::current_dir().map_err(|e| invalid(e.to_string()))?;
        let place = place(&cwd, &env)?;
        match sub {
            HookSub::Install { hook, all, force } => install(&place, *hook, *all, *force),
            HookSub::Status { hook } => status(&place, *hook),
            HookSub::Uninstall { hook } => uninstall(&place, *hook),
        }
    })();
    match result {
        Ok(report) => {
            if json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":true,"result":report})
                );
            } else {
                println!("{}", render(&report));
            }
            crate::error::exit::SUCCESS
        }
        Err(error) => {
            if json {
                println!(
                    "{}",
                    serde_json::json!({"schema_version":1,"ok":false,"error":error})
                );
            } else {
                eprintln!("error: {}", error.message);
            }
            error.code.exit_code()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ASIDE_NAME: &str = "pre-push.belt-original";

    fn block_of() -> String {
        block(Hook::PrePush, false)
    }

    #[test]
    fn a_new_hook_is_the_block_under_a_shell_line() {
        let Plan::Write(text) = plan_install(None, &block_of(), false, ASIDE_NAME).unwrap() else {
            panic!()
        };
        assert!(text.starts_with("#!/bin/sh\n# >>> managed-by: belt hook >>>\n"));
        assert!(text.contains("belt ci </dev/null"), "{text}");
        assert!(text.ends_with(&format!("{END}\n")));
        assert!(block(Hook::PrePush, true).contains("belt ci --all </dev/null"));
        assert!(block(Hook::PreCommit, false).contains("the commit stops here"));
    }

    #[test]
    fn an_existing_shell_hook_keeps_all_it_had_after_the_block() {
        let existing = "#!/usr/bin/env bash\nset -e\necho mine\nexit 0\n";
        let Plan::Write(text) =
            plan_install(Some(existing.as_bytes()), &block_of(), false, ASIDE_NAME).unwrap()
        else {
            panic!()
        };
        assert!(
            text.starts_with(&format!("#!/usr/bin/env bash\n{BEGIN}\n")),
            "{text}"
        );
        assert!(text.ends_with("set -e\necho mine\nexit 0\n"), "{text}");
        assert_eq!(text.matches(BEGIN).count(), 1);
        // Again: nothing changes.
        assert_eq!(
            plan_install(Some(text.as_bytes()), &block_of(), false, ASIDE_NAME).unwrap(),
            Plan::Unchanged
        );
        // An older block is brought up to date in place.
        let old = text.replace("belt ci </dev/null", "belt ci");
        let Plan::Write(again) =
            plan_install(Some(old.as_bytes()), &block_of(), false, ASIDE_NAME).unwrap()
        else {
            panic!()
        };
        assert_eq!(again, text);
        // Uninstall leaves the hook as it was.
        let (left, moved) = plan_uninstall(&text, ASIDE_NAME).unwrap().unwrap();
        assert!(!moved);
        assert_eq!(left.as_deref(), Some(existing));
        assert_eq!(plan_uninstall(existing, ASIDE_NAME).unwrap(), None);
    }

    #[test]
    fn a_hook_of_our_block_alone_goes_whole_on_uninstall() {
        let Plan::Write(text) = plan_install(None, &block_of(), false, ASIDE_NAME).unwrap() else {
            panic!()
        };
        assert_eq!(
            plan_uninstall(&text, ASIDE_NAME).unwrap(),
            Some((None, false))
        );
    }

    #[test]
    fn a_hook_that_is_not_shell_is_refused_unless_forced_and_then_kept_aside() {
        for existing in [
            &b"#!/usr/bin/env python3\nprint('x')\n"[..],
            b"echo no shebang\n",
            b"\x7fELF\x00\x01binary",
            b"#!/usr/bin/env node\n",
        ] {
            let refused = plan_install(Some(existing), &block_of(), false, ASIDE_NAME).unwrap_err();
            assert_eq!(refused.code, ErrorCode::Conflict);
            assert!(refused.message.contains("--force"), "{refused:?}");
            let Plan::Aside(text) =
                plan_install(Some(existing), &block_of(), true, ASIDE_NAME).unwrap()
            else {
                panic!()
            };
            assert!(text.ends_with("exec \"$(dirname \"$0\")/pre-push.belt-original\" \"$@\"\n"));
            assert_eq!(
                plan_uninstall(&text, ASIDE_NAME).unwrap(),
                Some((None, true))
            );
        }
        for shell in [
            "#!/bin/sh",
            "#!/bin/bash -e",
            "#! /bin/zsh",
            "#!/usr/bin/env -S sh -e",
            "#!/bin/dash",
        ] {
            assert!(shell_script(shell), "{shell}");
        }
        for other in ["#!/usr/bin/perl", "#!", "", "#!/usr/bin/env"] {
            assert!(!shell_script(other), "{other}");
        }
    }

    #[test]
    fn a_broken_block_is_left_for_a_person() {
        let half = format!("#!/bin/sh\n{BEGIN}\nbelt ci\n");
        assert_eq!(
            plan_install(Some(half.as_bytes()), &block_of(), false, ASIDE_NAME)
                .unwrap_err()
                .code,
            ErrorCode::Conflict
        );
        assert!(plan_uninstall(&half, ASIDE_NAME).is_err());
        let twice = format!("#!/bin/sh\n{}{}", block_of(), block_of());
        assert!(plan_uninstall(&twice, ASIDE_NAME).is_err());
    }

    #[test]
    fn install_status_and_uninstall_on_files() {
        use std::os::unix::fs::PermissionsExt;
        let dir = crate::test_tmp::tempdir().unwrap();
        let place = Place {
            dir: dir.path().join("hooks"),
        };
        let path = place.dir.join("pre-push");
        assert_eq!(
            status(&place, Hook::PrePush).unwrap().state,
            "not_installed"
        );
        assert_eq!(
            install(&place, Hook::PrePush, false, false).unwrap().state,
            "installed"
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o755
        );
        let again = install(&place, Hook::PrePush, false, false).unwrap();
        assert_eq!((again.state, again.keeps_existing), ("unchanged", false));
        assert_eq!(status(&place, Hook::PrePush).unwrap().state, "installed");
        assert_eq!(uninstall(&place, Hook::PrePush).unwrap().state, "removed");
        assert!(!path.exists());
        assert_eq!(
            uninstall(&place, Hook::PrePush).unwrap().state,
            "not_installed"
        );

        let mine = "#!/bin/sh\necho mine\n";
        std::fs::write(&path, mine).unwrap();
        // A hook that was turned off (not executable) stays off.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        install(&place, Hook::PrePush, false, false).unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o644
        );
        uninstall(&place, Hook::PrePush).unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o644
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), mine);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o750)).unwrap();
        let chained = install(&place, Hook::PrePush, false, false).unwrap();
        assert_eq!((chained.state, chained.keeps_existing), ("chained", true));
        let removed = uninstall(&place, Hook::PrePush).unwrap();
        assert_eq!((removed.state, removed.keeps_existing), ("removed", true));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), mine);
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o750
        );
        let other = status(&place, Hook::PrePush).unwrap();
        assert_eq!((other.state, other.keeps_existing), ("not_installed", true));

        let binary = b"\x7fELF\x00binary";
        std::fs::write(&path, binary).unwrap();
        assert!(install(&place, Hook::PrePush, false, false).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), binary);
        assert_eq!(
            install(&place, Hook::PrePush, false, true).unwrap().state,
            "chained"
        );
        assert_eq!(std::fs::read(place.dir.join(ASIDE_NAME)).unwrap(), binary);
        assert!(
            install(&place, Hook::PrePush, false, true)
                .unwrap()
                .keeps_existing
        );
        assert_eq!(uninstall(&place, Hook::PrePush).unwrap().state, "restored");
        assert_eq!(std::fs::read(&path).unwrap(), binary);
        assert!(!place.dir.join(ASIDE_NAME).exists());

        std::fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink(dir.path().join("elsewhere"), &path).unwrap();
        assert_eq!(
            install(&place, Hook::PrePush, false, false)
                .unwrap_err()
                .code,
            ErrorCode::Conflict
        );
        assert!(render(&chained).contains("before the hook that was there"));
    }
}
