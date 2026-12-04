//! Keeps node's `process.title` writes away from LaunchServices on macOS.
//!
//! When node sets `process.title` (npm does), libuv's `uv__set_process_title`
//! calls `_LSApplicationCheckIn`, which now and then aborts the process
//! (SIGABRT, exit 134): libuv issue #5300. libuv PR #5370 adds
//! `UV_PROCESS_TITLE_USE_LAUNCH_SERVICES=0` to skip those calls, but the node
//! releases in use do not bundle it yet. So every step on macOS gets that
//! variable (for the nodes that will read it) and a preload, through
//! `NODE_OPTIONS`, that keeps `process.title` in JavaScript: reads return the
//! last value written (at first the real title), writes never reach libuv.
//!
//! Remove this module, its file in the tools directory and its call in
//! `shell_once` once the node versions CI runs bundle a libuv with #5370.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// The variable libuv #5370 reads; `0` skips the LaunchServices calls.
pub(crate) const SKIP_LAUNCH_SERVICES: &str = "UV_PROCESS_TITLE_USE_LAUNCH_SERVICES";

/// The preload, under the run's tools directory.
const FILE: &str = "node/process-title.cjs";

/// CommonJS without dependencies, so it loads in every node version and in
/// projects that are ESM only. It prints nothing and throws nothing; when
/// `process.title` cannot be redefined it leaves it as it is.
const PRELOAD: &str = r#"// Written by local-ci: keeps process.title out of LaunchServices (libuv #5300).
'use strict';
(function () {
  try {
    var d = Object.getOwnPropertyDescriptor(process, 'title');
    if (d && !d.configurable) return;
    var title = process.title;
    Object.defineProperty(process, 'title', {
      configurable: true,
      enumerable: d ? d.enumerable : true,
      get: function () { return title; },
      set: function (v) { title = String(v); }
    });
  } catch (e) {}
})();
"#;

/// The preload's path under `tools`.
pub(crate) fn path(tools: &Path) -> PathBuf {
    tools.join(FILE)
}

/// Write the preload under `tools` on macOS (elsewhere nothing). Runners that
/// share the tools directory may be loading it: the file is replaced by a
/// rename, and left alone when it already holds this text.
pub(crate) fn write(tools: &Path) -> io::Result<()> {
    if !cfg!(target_os = "macos") {
        return Ok(());
    }
    write_to(&path(tools))
}

fn write_to(p: &Path) -> io::Result<()> {
    if fs::read_to_string(p).is_ok_and(|t| t == PRELOAD) {
        return Ok(());
    }
    let dir = p.parent().unwrap_or(Path::new("."));
    fs::create_dir_all(dir)?;
    // a name of its own: runs in other threads may write at the same time
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    io::Write::write_all(&mut tmp, PRELOAD.as_bytes())?;
    tmp.persist(p).map(|_| ()).map_err(|e| e.error)
}

/// `env` (the step's, applied over `caller`'s) with the two settings added
/// when `on_macos` and the preload exists. A `UV_PROCESS_TITLE_USE_LAUNCH_SERVICES`
/// that is set (even empty) stays; the preload is appended to the
/// `NODE_OPTIONS` in effect, once.
pub(crate) fn env<'a>(
    on_macos: bool,
    preload: &Path,
    caller: impl Fn(&str) -> Option<&'a str>,
    env: &[(String, String)],
) -> Vec<(String, String)> {
    let mut out = env.to_vec();
    if !on_macos || !preload.is_file() {
        return out;
    }
    let get = |k: &str| -> Option<String> {
        env.iter()
            .rev()
            .find(|(n, _)| n == k)
            .map(|(_, v)| v.clone())
            .or_else(|| caller(k).map(str::to_string))
    };
    if get(SKIP_LAUNCH_SERVICES).is_none() {
        out.push((SKIP_LAUNCH_SERVICES.into(), "0".into()));
    }
    let require = require_option(preload);
    let current = get("NODE_OPTIONS").unwrap_or_default();
    if !current.contains(&require) {
        let joined = match current.trim() {
            "" => require,
            c => format!("{c} {require}"),
        };
        out.push(("NODE_OPTIONS".into(), joined));
    }
    out
}

/// `--require "<path>"`, quoted the way node reads `NODE_OPTIONS` (inside
/// double quotes a backslash escapes the next character).
fn require_option(p: &Path) -> String {
    let s = p.to_string_lossy();
    let mut q = String::with_capacity(s.len() + 2);
    for c in s.chars() {
        if c == '"' || c == '\\' {
            q.push('\\');
        }
        q.push(c);
    }
    format!("--require \"{q}\"")
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests build their own commands
mod tests {
    use super::*;
    use std::process::Command;

    fn preload_in(dir: &Path) -> PathBuf {
        let p = dir.join("node/process-title.cjs");
        write_to(&p).unwrap();
        p
    }

    fn get<'a>(env: &'a [(String, String)], k: &str) -> Option<&'a str> {
        env.iter()
            .rev()
            .find(|(n, _)| n == k)
            .map(|(_, v)| v.as_str())
    }

    #[test]
    fn nothing_is_added_off_macos_or_without_the_file() {
        let tmp = tempfile::tempdir().unwrap();
        let p = preload_in(tmp.path());
        let step = vec![(
            "NODE_OPTIONS".to_string(),
            "--max-old-space-size=99".to_string(),
        )];
        assert_eq!(env(false, &p, |_| None, &step), step);
        let missing = tmp.path().join("absent.cjs");
        assert_eq!(env(true, &missing, |_| None, &step), step);
    }

    #[test]
    fn both_settings_are_added_on_macos_after_what_is_set() {
        let tmp = tempfile::tempdir().unwrap();
        let p = preload_in(tmp.path());
        // the step's value wins over the caller's, and is kept in front
        let step = vec![(
            "NODE_OPTIONS".to_string(),
            "--max-old-space-size=99".to_string(),
        )];
        let out = env(
            true,
            &p,
            |k| (k == "NODE_OPTIONS").then_some("--from-caller"),
            &step,
        );
        assert_eq!(get(&out, SKIP_LAUNCH_SERVICES), Some("0"));
        assert_eq!(
            get(&out, "NODE_OPTIONS").unwrap(),
            format!("--max-old-space-size=99 {}", require_option(&p))
        );
        // without a step value, the caller's is kept
        let out = env(true, &p, |k| (k == "NODE_OPTIONS").then_some("--x"), &[]);
        assert_eq!(
            get(&out, "NODE_OPTIONS").unwrap(),
            format!("--x {}", require_option(&p))
        );
        // nothing set at all
        let out = env(true, &p, |_| None, &[]);
        assert_eq!(get(&out, "NODE_OPTIONS").unwrap(), require_option(&p));
    }

    #[test]
    fn a_users_launch_services_setting_stays_and_the_preload_is_added_once() {
        let tmp = tempfile::tempdir().unwrap();
        let p = preload_in(tmp.path());
        let out = env(
            true,
            &p,
            |k| (k == SKIP_LAUNCH_SERVICES).then_some("1"),
            &[],
        );
        assert_eq!(get(&out, SKIP_LAUNCH_SERVICES), None);
        let step = vec![(SKIP_LAUNCH_SERVICES.to_string(), String::new())];
        let out = env(true, &p, |_| None, &step);
        assert_eq!(get(&out, SKIP_LAUNCH_SERVICES), Some(""));
        // a step that saved the value through $GITHUB_ENV does not get it twice
        let saved = format!("--a {} --b", require_option(&p));
        let step = vec![("NODE_OPTIONS".to_string(), saved.clone())];
        let out = env(true, &p, |_| None, &step);
        assert_eq!(get(&out, "NODE_OPTIONS").unwrap(), saved);
    }

    #[test]
    fn the_option_is_quoted_for_node() {
        assert_eq!(
            require_option(Path::new(r#"/a b/c"d\e.cjs"#)),
            r#"--require "/a b/c\"d\\e.cjs""#
        );
    }

    #[test]
    fn rewriting_the_same_text_keeps_the_file() {
        let tmp = tempfile::tempdir().unwrap();
        let p = preload_in(tmp.path());
        let ino = std::os::unix::fs::MetadataExt::ino(&fs::metadata(&p).unwrap());
        write_to(&p).unwrap();
        assert_eq!(
            std::os::unix::fs::MetadataExt::ino(&fs::metadata(&p).unwrap()),
            ino
        );
        assert_eq!(fs::read_dir(p.parent().unwrap()).unwrap().count(), 1);
    }

    /// Runs node (CI has it, as the npm tests do) with `NODE_OPTIONS`
    /// composed for macOS on any host: the preload is plain JavaScript.
    fn node(dir: &Path, first: Option<&str>, args: &[&str]) -> (String, String) {
        let p = preload_in(dir);
        let mut step = Vec::new();
        if let Some(js) = first {
            let f = dir.join("first.cjs");
            fs::write(&f, js).unwrap();
            step.push(("NODE_OPTIONS".to_string(), require_option(&f)));
        }
        let mut c = Command::new("node");
        c.env_remove("NODE_OPTIONS").current_dir(dir);
        for (k, v) in env(true, &p, |_| None, &step) {
            c.env(k, v);
        }
        let o = c.args(args).output().expect("node is on PATH");
        assert!(o.status.success(), "{o:?}");
        (
            String::from_utf8(o.stdout).unwrap(),
            String::from_utf8(o.stderr).unwrap(),
        )
    }

    const PROBE: &str = "process.title = 'x'; console.log(process.title, typeof Object.getOwnPropertyDescriptor(process, 'title').get, globalThis.first === 1)";

    #[test]
    fn node_keeps_the_title_in_javascript_after_an_earlier_option() {
        // a space and a quote in the path, as a checkout's may have
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("a b\"c");
        fs::create_dir_all(&dir).unwrap();
        let (out, err) = node(&dir, Some("globalThis.first = 1;"), &["-e", PROBE]);
        assert_eq!(out, "x function true\n");
        assert_eq!(err, "");
        // without the preload the title is node's own (no getter)
        let o = Command::new("node")
            .env_remove("NODE_OPTIONS")
            .args(["-e", PROBE])
            .output()
            .unwrap();
        assert_eq!(String::from_utf8(o.stdout).unwrap(), "x undefined false\n");
    }

    #[test]
    fn node_reads_the_real_title_first_and_runs_esm() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(
            tmp.path().join("m.mjs"),
            "console.log(process.title.length > 0); process.title = 'y'; console.log(process.title);",
        )
        .unwrap();
        let (out, err) = node(tmp.path(), None, &["m.mjs"]);
        assert_eq!(out, "true\ny\n");
        assert_eq!(err, "");
    }

    #[test]
    fn node_leaves_a_title_that_cannot_be_redefined() {
        let tmp = tempfile::tempdir().unwrap();
        let first = "Object.defineProperty(process, 'title', { value: 'fixed', writable: false, configurable: false }); globalThis.first = 1;";
        let (out, err) = node(
            tmp.path(),
            Some(first),
            &["-e", "console.log(process.title)"],
        );
        assert_eq!(out, "fixed\n");
        assert_eq!(err, "");
    }
}
